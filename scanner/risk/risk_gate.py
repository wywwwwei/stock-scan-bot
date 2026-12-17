from datetime import date
from typing import Dict, List, Mapping, Optional, Set, Tuple

from scanner.models.decision import StrategyDecision
from scanner.models.market_context import MarketContext, RegimeId
from scanner.models.profile import EQUITY_PROFILES
from scanner.models.setup import EventSnapshot, FundamentalSnapshot
from scanner.session_calendar import CompletedSessionResolver


# 受财报/公司事件隔夜跳空风险影响的策略族
EVENT_SENSITIVE_FAMILIES: frozenset[str] = frozenset(
    {
        "volatility_expansion",
        "momentum_breakout",
        "midcap_vcp",
        "midcap_stage2_breakout",
    }
)


# 按 Regime 定义允许放行的主权益策略族：
# - 大市值低价区（large_cap_value / large_cap_divergence）与中市值超级成长（midcap_vcp / midcap_stage2_breakout）
#   默认全周期开放，中市值策略同时受财报事件黑窗保护。
ALLOWED_FAMILIES_BY_REGIME: Dict[RegimeId, frozenset[str]] = {
    "bull_attack": frozenset(
        {
            "large_cap_value",
            "large_cap_divergence",
            "midcap_vcp",
            "midcap_stage2_breakout",
            "quality_growth",
            "momentum_breakout",
            "trend_continuation",
            "volatility_expansion",
            "mean_reversion",
        }
    ),
    "overbought_caution": frozenset(
        {
            "large_cap_value",
            "large_cap_divergence",
            "midcap_vcp",
            "midcap_stage2_breakout",
            "quality_growth",
            "momentum_breakout",
            "trend_continuation",
            "mean_reversion",
        }
    ),
    "pullback_accumulation": frozenset(
        {
            "large_cap_value",
            "large_cap_divergence",
            "midcap_vcp",
            "midcap_stage2_breakout",
            "quality_growth",
            "trend_continuation",
            "mean_reversion",
        }
    ),
    # 熊市/恐慌防守期：旧版标准股仅留均值回归；三层级主池大市值低价区与中市值成长均默认开放（弱势期提示控仓）
    "bear_defensive": frozenset(
        {
            "large_cap_value",
            "large_cap_divergence",
            "midcap_vcp",
            "midcap_stage2_breakout",
            "mean_reversion",
        }
    ),
    "unknown": frozenset(
        {
            "large_cap_value",
            "large_cap_divergence",
            "midcap_vcp",
            "midcap_stage2_breakout",
            "quality_growth",
            "trend_continuation",
            "mean_reversion",
        }
    ),
}


class StandardRiskGate:
    """
    standard-equity 专属 Regime 与事件风控门禁：
    1. 拒绝非 standard-equity 的 Decision；
    2. 按 MarketContext.regime_id 强制门禁不允许运行的策略族；
    3. 独立校验财报事件风险（按交易日历距离计算 blackout，区分 checked_clear / upcoming / unknown）；
    4. 不改写原策略的 evidence，被拦截时以结构化 rejection_reasons 返回。
    """

    def __init__(
        self,
        earnings_blackout_days: int = 2,
        allowed_map: Optional[Mapping[RegimeId, frozenset[str]]] = None,
        session_resolver: Optional[CompletedSessionResolver] = None,
    ) -> None:
        self.earnings_blackout_days = earnings_blackout_days
        self.allowed_map = allowed_map or ALLOWED_FAMILIES_BY_REGIME
        self.session_resolver = session_resolver or CompletedSessionResolver()

    def allowed_families(self, market_context: Optional[MarketContext]) -> frozenset[str]:
        regime_id: RegimeId = market_context.regime_id if market_context else "unknown"
        return self.allowed_map.get(regime_id, self.allowed_map["unknown"])

    def _resolve_event_for_decision(
        self,
        d: StrategyDecision,
        events: Optional[Mapping[str, EventSnapshot]],
        fundamentals: Optional[Mapping[str, FundamentalSnapshot]],
    ) -> Optional[EventSnapshot]:
        if events is not None and d.symbol in events:
            return events[d.symbol]
        if fundamentals is not None and d.symbol in fundamentals:
            next_earn = fundamentals[d.symbol].next_earnings_date
            if next_earn is not None:
                return EventSnapshot(
                    symbol=d.symbol,
                    status="upcoming",
                    next_earnings_date=next_earn,
                    session_timing="unknown",
                    observed_at=fundamentals[d.symbol].observed_at,
                    available_at=fundamentals[d.symbol].available_at,
                    is_point_in_time=fundamentals[d.symbol].is_point_in_time,
                    source=f"fundamental:{fundamentals[d.symbol].source}",
                )
        return None

    def filter_decisions(
        self,
        decisions: List[StrategyDecision],
        market_context: Optional[MarketContext],
        fundamentals: Optional[Mapping[str, FundamentalSnapshot]] = None,
        events: Optional[Mapping[str, EventSnapshot]] = None,
    ) -> Tuple[List[StrategyDecision], List[StrategyDecision]]:
        """
        返回 (passed_decisions, gated_out_decisions)。
        """
        allowed = self.allowed_families(market_context)
        regime_id = market_context.regime_id if market_context else "unknown"
        passed: List[StrategyDecision] = []
        rejected: List[StrategyDecision] = []

        for d in decisions:
            if d.profile_id not in EQUITY_PROFILES:
                raise ValueError(
                    f"StandardRiskGate refused decision with profile_id={d.profile_id}"
                )
            if not d.matched:
                continue

            reasons: List[str] = []
            if d.family not in allowed:
                reasons.append(f"REGIME_GATED:{regime_id}_blocks_{d.family}")

            event_status = d.event_status
            event_note = d.event_note

            # 事件风险检查：按交易会话距离评估临近财报，清晰区分 checked_clear / upcoming / unknown
            if d.family in EVENT_SENSITIVE_FAMILIES:
                ev = self._resolve_event_for_decision(d, events, fundamentals)
                if ev is None or ev.status == "unknown":
                    event_status = "unknown"
                    reason_detail = ev.reason if (ev and ev.reason) else "NO_EVENT_SNAPSHOT"
                    event_note = f"EVENT_UNVERIFIED:{reason_detail}"
                elif ev.status == "checked_clear":
                    if ev.next_earnings_date is not None:
                        td = self.session_resolver.trading_days_between(
                            d.as_of_session, ev.next_earnings_date
                        )
                        if (
                            td == 0
                            and ev.session_timing != "pre_market"
                        ) or (0 < td <= self.earnings_blackout_days):
                            event_status = "upcoming"
                            event_note = f"next={ev.next_earnings_date} ({td} trading sessions)"
                            reasons.append(
                                f"EARNINGS_EVENT_BLACKOUT:next={ev.next_earnings_date},td={td}"
                            )
                        else:
                            event_status = "checked_clear"
                            event_note = f"clear(next={ev.next_earnings_date})"
                    else:
                        event_status = "checked_clear"
                        event_note = "clear"
                elif ev.status == "upcoming":
                    if ev.next_earnings_date is None:
                        event_status = "upcoming"
                        event_note = "upcoming(date_unspecified)"
                        reasons.append("EARNINGS_EVENT_BLACKOUT:upcoming")
                    else:
                        td = self.session_resolver.trading_days_between(
                            d.as_of_session, ev.next_earnings_date
                        )
                        if td == 0 and ev.session_timing == "pre_market":
                            # 当日盘前已发布，收盘后入场不再面临该次财报隔夜跳空
                            event_status = "checked_clear"
                            event_note = f"clear(pre_market_passed={ev.next_earnings_date})"
                        elif 0 <= td <= self.earnings_blackout_days:
                            event_status = "upcoming"
                            event_note = f"next={ev.next_earnings_date} ({td} trading sessions)"
                            reasons.append(
                                f"EARNINGS_EVENT_BLACKOUT:next={ev.next_earnings_date},td={td}"
                            )
                        else:
                            event_status = "checked_clear"
                            event_note = f"clear(next={ev.next_earnings_date},td={td})"

            if reasons:
                rejected.append(
                    StrategyDecision(
                        **{
                            **d.__dict__,
                            "matched": False,
                            "event_status": event_status,
                            "event_note": event_note,
                            "rejection_reasons": d.rejection_reasons + tuple(reasons),
                        }
                    )
                )
            else:
                if event_status != d.event_status or event_note != d.event_note:
                    passed.append(
                        StrategyDecision(
                            **{
                                **d.__dict__,
                                "event_status": event_status,
                                "event_note": event_note,
                            }
                        )
                    )
                else:
                    passed.append(d)

        return passed, rejected
