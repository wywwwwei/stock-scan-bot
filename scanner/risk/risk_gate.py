from datetime import date
from typing import Dict, List, Mapping, Optional, Set, Tuple

from scanner.models.decision import StrategyDecision
from scanner.models.market_context import MarketContext, RegimeId
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.setup import FundamentalSnapshot


# 按 Regime 定义允许放行的 standard-equity 策略族 (B08 / M10)
ALLOWED_FAMILIES_BY_REGIME: Dict[RegimeId, frozenset[str]] = {
    "bull_attack": frozenset(
        {
            "quality_growth",
            "momentum_breakout",
            "trend_continuation",
            "volatility_expansion",
            "mean_reversion",
        }
    ),
    "overbought_caution": frozenset(
        {
            "quality_growth",
            "trend_continuation",
            "volatility_expansion",
            "mean_reversion",
        }
    ),
    "pullback_accumulation": frozenset(
        {
            "quality_growth",
            "trend_continuation",
            "volatility_expansion",
            "mean_reversion",
            "momentum_breakout",
        }
    ),
    # 熊市/恐慌防守期：严格关闭突破与进攻策略，仅允许高流动性超跌均值回归 (M10)
    "bear_defensive": frozenset({"mean_reversion"}),
    "unknown": frozenset(
        {
            "quality_growth",
            "trend_continuation",
            "mean_reversion",
        }
    ),
}


class StandardRiskGate:
    """
    normal equity (standard-equity) 专属 Regime 与事件风控门禁 (M10 / A14)：
    1. 拒绝非 standard-equity 的 Decision；
    2. 按 MarketContext.regime_id 强制门禁不允许运行的策略族；
    3. 检查财报窗口事件风险（若已知次日/2日内财报，屏蔽隔夜波动风险型策略）；
    4. 不改写原策略的 evidence，被拦截时以结构化 rejection_reasons 返回。
    """

    def __init__(
        self,
        earnings_blackout_days: int = 2,
        allowed_map: Optional[Mapping[RegimeId, frozenset[str]]] = None,
    ) -> None:
        self.earnings_blackout_days = earnings_blackout_days
        self.allowed_map = allowed_map or ALLOWED_FAMILIES_BY_REGIME

    def allowed_families(self, market_context: Optional[MarketContext]) -> frozenset[str]:
        regime_id: RegimeId = market_context.regime_id if market_context else "unknown"
        return self.allowed_map.get(regime_id, self.allowed_map["unknown"])

    def filter_decisions(
        self,
        decisions: List[StrategyDecision],
        market_context: Optional[MarketContext],
        fundamentals: Optional[Mapping[str, FundamentalSnapshot]] = None,
    ) -> Tuple[List[StrategyDecision], List[StrategyDecision]]:
        """
        返回 (passed_decisions, gated_out_decisions)。
        """
        allowed = self.allowed_families(market_context)
        regime_id = market_context.regime_id if market_context else "unknown"
        passed: List[StrategyDecision] = []
        rejected: List[StrategyDecision] = []

        for d in decisions:
            if d.profile_id != STANDARD_EQUITY_PROFILE:
                raise ValueError(
                    f"StandardRiskGate refused decision with profile_id={d.profile_id} (A14)"
                )
            if not d.matched:
                continue

            reasons: List[str] = []
            if d.family not in allowed:
                reasons.append(f"REGIME_GATED:{regime_id}_blocks_{d.family}")

            # 事件风险检查：若已知临近财报（<= earnings_blackout_days 天），拦截波动率扩张/突破类信号
            if fundamentals and d.symbol in fundamentals and d.family in (
                "volatility_expansion",
                "momentum_breakout",
            ):
                next_earn: Optional[date] = fundamentals[d.symbol].next_earnings_date
                if next_earn is not None:
                    delta_days = (next_earn - d.as_of_session).days
                    if 0 <= delta_days <= self.earnings_blackout_days:
                        reasons.append(f"EARNINGS_EVENT_BLACKOUT:next={next_earn}")

            if reasons:
                rejected.append(
                    StrategyDecision(
                        **{
                            **d.__dict__,
                            "matched": False,
                            "rejection_reasons": d.rejection_reasons + tuple(reasons),
                        }
                    )
                )
            else:
                passed.append(d)

        return passed, rejected
