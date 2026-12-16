from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from scanner.data_contract import DataError
from scanner.models.decision import StrategyDecision
from scanner.models.profile import ProfileId
from scanner.models.setup import DailyStrategyContext
from strategy.base import StrategyPlugin


@dataclass(frozen=True)
class HostRunResult:
    decisions: Tuple[StrategyDecision, ...]
    errors: Tuple[DataError, ...]


class StrategyHost:
    """
    Profile 隔离的策略执行宿主：
    1. 仅加载与宿主 profile_id 一致的策略插件，拒绝跨 Profile 混载；
    2. 单个策略抛出异常时仅隔离该 (strategy, symbol)，绝不丢失其他策略的结果；
    3. 强制校验 matched 决策必须具备 version、profile_id、evidence、entry_reference、invalidation_level 与 initial_stop。
    """

    def __init__(
        self,
        profile_id: ProfileId,
        strategies: Sequence[StrategyPlugin],
    ) -> None:
        self.profile_id: ProfileId = profile_id
        validated: List[StrategyPlugin] = []
        for s in strategies:
            if s.manifest.profile_id != profile_id:
                raise ValueError(
                    f"StrategyHost[{profile_id}] refused strategy "
                    f"'{s.manifest.strategy_id}' bound to profile '{s.manifest.profile_id}'"
                )
            validated.append(s)
        self.strategies: Tuple[StrategyPlugin, ...] = tuple(validated)

    def _validate_decision_traceability(self, decision: StrategyDecision) -> Optional[str]:
        if decision.profile_id != self.profile_id:
            return f"PROFILE_MISMATCH:{decision.profile_id}"
        if not decision.strategy_version:
            return "MISSING_STRATEGY_VERSION"
        if not decision.matched:
            return None
        if not decision.evidence:
            return "MISSING_EVIDENCE"
        if decision.entry_reference is None or decision.invalidation_level is None or decision.initial_stop is None:
            return "MISSING_STRUCTURAL_RISK_LEVELS"
        return None

    def evaluate_symbol(
        self,
        context: DailyStrategyContext,
        allowed_strategy_ids: Optional[set[str]] = None,
    ) -> HostRunResult:
        if context.profile_id != self.profile_id:
            raise ValueError(
                f"StrategyHost[{self.profile_id}] refused context with profile_id={context.profile_id}"
            )

        decisions: List[StrategyDecision] = []
        errors: List[DataError] = []

        for strategy in self.strategies:
            sid = strategy.manifest.strategy_id
            if allowed_strategy_ids is not None and sid not in allowed_strategy_ids:
                continue

            # Pipeline 只按 minimum_history_days 决定是否允许执行
            if len(context.bars) < strategy.manifest.minimum_history_days:
                continue

            try:
                decision = strategy.evaluate_setup(context)
            except Exception as exc:
                errors.append(
                    DataError(
                        symbol=context.symbol,
                        stage=f"strategy:{sid}",
                        code="STRATEGY_ERROR",
                        message=f"{type(exc).__name__}: {exc}",
                    )
                )
                continue

            trace_err = self._validate_decision_traceability(decision)
            if trace_err is not None:
                errors.append(
                    DataError(
                        symbol=context.symbol,
                        stage=f"strategy:{sid}",
                        code="DECISION_TRACEABILITY_VIOLATION",
                        message=trace_err,
                    )
                )
                continue

            decisions.append(decision)

        return HostRunResult(decisions=tuple(decisions), errors=tuple(errors))

    def evaluate_symbol_with_contexts(
        self,
        contexts_by_strategy_id: Mapping[str, DailyStrategyContext],
        allowed_strategy_ids: Optional[set[str]] = None,
    ) -> HostRunResult:
        """
        按策略独立的固定窗口上下文执行评估，保证不同策略互不污染特征窗口与预热长度。
        """
        decisions: List[StrategyDecision] = []
        errors: List[DataError] = []

        for strategy in self.strategies:
            sid = strategy.manifest.strategy_id
            if allowed_strategy_ids is not None and sid not in allowed_strategy_ids:
                continue
            context = contexts_by_strategy_id.get(sid)
            if context is None:
                continue
            if context.profile_id != self.profile_id:
                raise ValueError(
                    f"StrategyHost[{self.profile_id}] refused context with profile_id={context.profile_id}"
                )
            if len(context.bars) < strategy.manifest.minimum_history_days:
                continue

            try:
                decision = strategy.evaluate_setup(context)
            except Exception as exc:
                errors.append(
                    DataError(
                        symbol=context.symbol,
                        stage=f"strategy:{sid}",
                        code="STRATEGY_ERROR",
                        message=f"{type(exc).__name__}: {exc}",
                    )
                )
                continue

            trace_err = self._validate_decision_traceability(decision)
            if trace_err is not None:
                errors.append(
                    DataError(
                        symbol=context.symbol,
                        stage=f"strategy:{sid}",
                        code="DECISION_TRACEABILITY_VIOLATION",
                        message=trace_err,
                    )
                )
                continue

            decisions.append(decision)

        return HostRunResult(decisions=tuple(decisions), errors=tuple(errors))
