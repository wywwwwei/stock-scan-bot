from datetime import datetime
from typing import Dict, List, Optional, Protocol, runtime_checkable

from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext


@runtime_checkable
class StrategyPlugin(Protocol):
    """
    声明式策略插件协议 (Section 6.5 / M06 / M09 / M17)：
    - 策略只能声明数据/特征需求并执行纯计算；
    - 禁止网络、文件、邮件、全局可变状态或跨策略 import (A04 / A05)。
    """

    manifest: StrategyManifest

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        ...

    def evaluate_trigger(
        self,
        setup: StrategyDecision,
        context: IntradayStrategyContext,
    ) -> StrategyDecision:
        ...


class BaseStrategy:
    """
    所有声明式策略插件的基类。
    """

    manifest: StrategyManifest

    def get_name(self) -> str:
        return self.manifest.strategy_id

    def get_description(self) -> str:
        return self.manifest.description or self.manifest.display_name or self.manifest.strategy_id

    def get_minimum_history_days(self) -> int:
        return self.manifest.minimum_history_days

    def get_preferred_history_days(self) -> int:
        return self.manifest.preferred_history_days

    def get_warmup_days(self) -> int:
        return self.manifest.warmup_days

    def get_required_days(self) -> int:
        """向后兼容别名：返回 preferred_history_days。"""
        return self.manifest.preferred_history_days

    def get_playbook(self) -> Dict[str, str]:
        from scanner.strategy_guide import get_strategy_playbook

        return get_strategy_playbook(self.manifest.strategy_id, self.get_description())

    def _reject(
        self,
        context: DailyStrategyContext,
        reasons: List[str],
        history_quality: str = "full",
    ) -> StrategyDecision:
        return StrategyDecision(
            strategy_id=self.manifest.strategy_id,
            strategy_version=self.manifest.version,
            profile_id=self.manifest.profile_id,
            family=self.manifest.family,
            symbol=context.symbol,
            as_of_session=context.as_of_session,
            matched=False,
            history_quality="partial" if history_quality == "partial" else "full",
            rejection_reasons=tuple(reasons),
        )

    def _check_contract(
        self,
        context: DailyStrategyContext,
    ) -> Optional[StrategyDecision]:
        if context.profile_id != self.manifest.profile_id:
            return self._reject(
                context,
                [
                    f"PROFILE_MISMATCH:strategy={self.manifest.profile_id},"
                    f"context={context.profile_id}"
                ],
            )
        if context.bars is None or context.bars.empty:
            return self._reject(context, ["EMPTY_BARS"])
        if len(context.bars) < self.manifest.minimum_history_days:
            return self._reject(
                context,
                [
                    f"INSUFFICIENT_HISTORY:{len(context.bars)}<"
                    f"{self.manifest.minimum_history_days}"
                ],
                history_quality="partial",
            )
        missing_feats = [
            f
            for f in self.manifest.required_features
            if f not in context.bars and f not in context.features
        ]
        if missing_feats:
            return self._reject(
                context,
                [f"MISSING_FEATURES:{','.join(sorted(missing_feats))}"],
            )
        return None

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        raise NotImplementedError

    def evaluate_trigger(
        self,
        setup: StrategyDecision,
        context: IntradayStrategyContext,
    ) -> StrategyDecision:
        """
        默认盘中触发评估实现 (M09 / Section 3.6)：
        - 若非 matched setup 直接返回；
        - 若缺少盘中分钟快照或快照过期，返回 trigger_status='not_evaluated'（绝不回退为未完成日线）；
        - 若盘中价格已跌破 invalidation_level，标记 trigger_status='invalidated'；
        - 若盘中风控门禁收紧 (intraday_risk_tightened)，返回 trigger_status='skipped'。
        """
        if not setup.matched:
            return setup
        if context.profile_id != self.manifest.profile_id:
            return StrategyDecision(
                **{
                    **setup.__dict__,
                    "trigger_status": "skipped",
                    "trigger_timestamp": context.observed_at,
                    "rejection_reasons": setup.rejection_reasons + ("INTRADAY_PROFILE_MISMATCH",),
                }
            )
        snap = context.snapshot
        if snap is None or snap.is_stale:
            return StrategyDecision(
                **{
                    **setup.__dict__,
                    "trigger_status": "not_evaluated",
                    "trigger_timestamp": context.observed_at,
                }
            )
        if setup.invalidation_level is not None and snap.last_price < setup.invalidation_level:
            return StrategyDecision(
                **{
                    **setup.__dict__,
                    "trigger_status": "invalidated",
                    "trigger_timestamp": snap.observed_at,
                    "evidence": setup.evidence
                    + (
                        Evidence(
                            "intraday_invalidation",
                            round(snap.last_price, 4),
                            f"Price broke below invalidation {setup.invalidation_level:.2f}",
                        ),
                    ),
                }
            )
        if context.intraday_risk_tightened:
            return StrategyDecision(
                **{
                    **setup.__dict__,
                    "trigger_status": "skipped",
                    "trigger_timestamp": snap.observed_at,
                    "rejection_reasons": setup.rejection_reasons + ("INTRADAY_RISK_GATE_TIGHTENED",),
                }
            )

        triggered = self._is_intraday_triggered(setup, context)
        status = "triggered" if triggered else "waiting"
        extra_ev = (
            Evidence(
                "intraday_trigger",
                status,
                f"last={snap.last_price:.2f}, vwap={snap.vwap}, rvol={snap.rvol}",
            ),
        )
        return StrategyDecision(
            **{
                **setup.__dict__,
                "trigger_status": status,
                "trigger_timestamp": snap.observed_at,
                "evidence": setup.evidence + extra_ev,
            }
        )

    def _is_intraday_triggered(
        self,
        setup: StrategyDecision,
        context: IntradayStrategyContext,
    ) -> bool:
        snap = context.snapshot
        if snap is None:
            return False
        above_vwap = snap.vwap is None or snap.last_price >= snap.vwap
        above_entry = (
            setup.entry_reference is None or snap.last_price >= setup.entry_reference
        )
        rvol_ok = snap.rvol is None or snap.rvol >= 1.2
        return above_vwap and above_entry and rvol_ok
