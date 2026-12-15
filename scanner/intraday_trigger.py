from datetime import datetime
from typing import Dict, List, Mapping, Optional, Sequence

from scanner.models.decision import StrategyDecision
from scanner.models.market_context import MarketContext
from scanner.models.profile import MICROCAP_EXPERIMENTAL_PROFILE, ProfileId
from scanner.models.setup import (
    IntradaySnapshot,
    IntradayStrategyContext,
    MicrocapRiskSnapshot,
)
from scanner.risk.risk_gate import StandardRiskGate
from strategy.base import StrategyPlugin


def should_tighten_intraday_risk(
    benchmark_intraday: Optional[IntradaySnapshot],
    max_intraday_drop_pct: float = -1.5,
) -> bool:
    """
    盘中风险门禁 (Section 3.6)：
    - 当日 QQQ/SPY 跌破 VWAP 或盘中大幅下挫时收紧风险；
    - 只能收紧风险，绝对不能把被 daily_regime 禁止的策略重新放开。
    """
    if benchmark_intraday is None or benchmark_intraday.is_stale:
        return False
    if benchmark_intraday.vwap is not None and benchmark_intraday.last_price < benchmark_intraday.vwap * 0.99:
        return True
    if (
        benchmark_intraday.opening_range_low is not None
        and benchmark_intraday.opening_range_low > 0
        and benchmark_intraday.last_price < benchmark_intraday.opening_range_low * (1.0 + max_intraday_drop_pct / 100.0)
    ):
        return True
    return False


def evaluate_intraday_triggers(
    setups: Sequence[StrategyDecision],
    strategies_by_id: Mapping[str, StrategyPlugin],
    intraday_snapshots: Mapping[str, IntradaySnapshot],
    observed_at: datetime,
    profile_id: ProfileId,
    daily_market_context: Optional[MarketContext] = None,
    benchmark_intraday: Optional[IntradaySnapshot] = None,
    microcap_risks: Optional[Mapping[str, MicrocapRiskSnapshot]] = None,
) -> List[StrategyDecision]:
    """
    D 日盘中触发评估阶段 (M09 / Section 3.6 / Section 6.6)：
    - 输入为截至 D-1 的 Daily Setup 列表；
    - 缺失分钟快照时输出 trigger_status='not_evaluated'，绝不回退为使用未完成日线；
    - 盘中门禁只能收紧风险，绝不放开被 daily_regime 拦截的策略族。
    """
    tightened = should_tighten_intraday_risk(benchmark_intraday)
    allowed_families = (
        StandardRiskGate().allowed_families(daily_market_context)
        if profile_id != MICROCAP_EXPERIMENTAL_PROFILE
        else None
    )
    daily_regime_id = daily_market_context.regime_id if daily_market_context else "unknown"

    evaluated: List[StrategyDecision] = []
    for setup in setups:
        if setup.profile_id != profile_id:
            raise ValueError(
                f"Intraday trigger profile mismatch: expected {profile_id}, got {setup.profile_id}"
            )
        if not setup.matched:
            continue

        # 确认盘中绝不放开被 daily_regime 禁止的策略族
        if allowed_families is not None and setup.family not in allowed_families:
            evaluated.append(
                StrategyDecision(
                    **{
                        **setup.__dict__,
                        "matched": False,
                        "trigger_status": "skipped",
                        "trigger_timestamp": observed_at,
                        "rejection_reasons": setup.rejection_reasons
                        + (f"DAILY_REGIME_LOCKED:{daily_regime_id}",),
                    }
                )
            )
            continue

        plugin = strategies_by_id.get(setup.strategy_id)
        if plugin is None:
            evaluated.append(
                StrategyDecision(
                    **{
                        **setup.__dict__,
                        "trigger_status": "not_evaluated",
                        "trigger_timestamp": observed_at,
                    }
                )
            )
            continue

        ctx = IntradayStrategyContext(
            profile_id=profile_id,
            symbol=setup.symbol,
            observed_at=observed_at,
            snapshot=intraday_snapshots.get(setup.symbol),
            daily_regime_id=daily_regime_id,
            intraday_risk_tightened=tightened,
            microcap_risk=(microcap_risks.get(setup.symbol) if microcap_risks else None),
        )
        evaluated.append(plugin.evaluate_trigger(setup, ctx))

    return evaluated
