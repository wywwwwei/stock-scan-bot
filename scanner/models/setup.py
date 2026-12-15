from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Literal, Mapping, Optional

from scanner.models.profile import ProfileId


@dataclass(frozen=True)
class FundamentalSnapshot:
    """
    结构化基本面快照，带时间戳语义，支持回测时的 point-in-time 校验。
    """

    symbol: str
    market_cap: float
    rev_growth: float
    eps_growth: float
    roe: float
    op_margin: float
    fcf: float
    sector: str = "Unknown"
    reported_at: Optional[date] = None
    period_end: Optional[date] = None
    available_at: Optional[date] = None
    next_earnings_date: Optional[date] = None
    is_point_in_time: bool = False
    source: str = "yfinance"


@dataclass(frozen=True)
class MicrocapRiskSnapshot:
    """
    仙股实验分支的强制风险数据快照。
    任意强制字段缺失时 data_complete 为 False，触发 Fail Closed (A15)。
    """

    symbol: str
    bid_ask_spread_pct: Optional[float] = None
    free_float: Optional[float] = None
    has_recent_dilution: Optional[bool] = None
    has_recent_reverse_split: Optional[bool] = None
    is_halted: Optional[bool] = None
    upcoming_event: Optional[bool] = None
    observed_at: Optional[datetime] = None
    source: str = "unavailable"

    @property
    def missing_fields(self) -> tuple[str, ...]:
        required = (
            "bid_ask_spread_pct",
            "free_float",
            "has_recent_dilution",
            "has_recent_reverse_split",
            "is_halted",
            "upcoming_event",
        )
        return tuple(f for f in required if getattr(self, f) is None)

    @property
    def data_complete(self) -> bool:
        return len(self.missing_fields) == 0


@dataclass(frozen=True)
class IntradaySnapshot:
    """
    D 日盘中实时/分钟级快照，仅用于 Intraday Trigger 阶段。
    不能与 D-1 完成日线混算日线技术指标。
    """

    symbol: str
    observed_at: datetime
    last_price: float
    vwap: Optional[float] = None
    opening_range_high: Optional[float] = None
    opening_range_low: Optional[float] = None
    cumulative_volume: Optional[float] = None
    avg_same_time_volume: Optional[float] = None
    intraday_high: Optional[float] = None
    intraday_low: Optional[float] = None
    minute_higher_low: bool = False
    is_stale: bool = False

    @property
    def rvol(self) -> Optional[float]:
        if (
            self.cumulative_volume is None
            or self.avg_same_time_volume is None
            or self.avg_same_time_volume <= 0
        ):
            return None
        return self.cumulative_volume / self.avg_same_time_volume


@dataclass(frozen=True)
class DailyStrategyContext:
    """
    传给 StrategyPlugin.evaluate_setup 的只读日线上下文。
    """

    profile_id: ProfileId
    symbol: str
    as_of_session: date
    bars: Any  # ReadOnlyBarView
    features: Mapping[str, Any] = field(default_factory=dict)
    market_context: Optional[Any] = None
    fundamentals: Optional[FundamentalSnapshot] = None
    microcap_risk: Optional[MicrocapRiskSnapshot] = None


@dataclass(frozen=True)
class IntradayStrategyContext:
    """
    传给 StrategyPlugin.evaluate_trigger 的只读盘中上下文。
    """

    profile_id: ProfileId
    symbol: str
    observed_at: datetime
    snapshot: Optional[IntradaySnapshot] = None
    daily_regime_id: str = "unknown"
    intraday_risk_tightened: bool = False
    microcap_risk: Optional[MicrocapRiskSnapshot] = None
