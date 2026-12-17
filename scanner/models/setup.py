from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
import math
from typing import Any, Literal, Mapping, Optional, Union

from scanner.models.profile import ProfileId


EventStatus = Literal["checked_clear", "upcoming", "unknown"]
EventTiming = Literal["pre_market", "after_hours", "intraday", "unknown"]


@dataclass(frozen=True)
class EventSnapshot:
    """
    独立公司事件/财报日历快照，与基本面增长因子解耦。
    显式区分已核验无临近事件 (checked_clear)、已知临近事件 (upcoming) 与未知 (unknown)。
    """

    symbol: str
    status: EventStatus = "unknown"
    next_earnings_date: Optional[date] = None
    session_timing: EventTiming = "unknown"
    observed_at: Optional[datetime] = None
    available_at: Optional[Union[date, datetime]] = None
    is_point_in_time: bool = False
    source: str = "unavailable"
    reason: str = ""


@dataclass(frozen=True)
class FundamentalSnapshot:
    """
    结构化基本面快照，带观测时间与历史可用时间语义，支持回测时的 point-in-time 校验。
    缺失字段保留为 None，不伪造为 0.0。
    """

    symbol: str
    market_cap: Optional[float] = None
    rev_growth: Optional[float] = None
    eps_growth: Optional[float] = None
    roe: Optional[float] = None
    op_margin: Optional[float] = None
    fcf: Optional[float] = None
    sector: str = "Unknown"
    reported_at: Optional[date] = None
    period_end: Optional[date] = None
    available_at: Optional[Union[date, datetime]] = None
    next_earnings_date: Optional[date] = None
    is_point_in_time: bool = False
    source: str = "yfinance"
    observed_at: Optional[datetime] = None
    forward_eps: Optional[float] = None
    trailing_eps: Optional[float] = None
    earnings_quarterly_growth: Optional[float] = None
    forward_pe: Optional[float] = None


def _is_valid_finite_number(val: object) -> bool:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return False
    return math.isfinite(float(val))


def _to_utc_datetime(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


@dataclass(frozen=True)
class MicrocapRiskSnapshot:
    """
    仙股实验分支的强制风险数据快照。
    任意强制字段缺失、非法（NaN/inf/越界）或快照过期/未来时，严格模式触发 Fail Closed。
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
    def invalid_fields(self) -> tuple[str, ...]:
        invalid: list[str] = []
        if self.bid_ask_spread_pct is not None:
            if not _is_valid_finite_number(self.bid_ask_spread_pct) or float(self.bid_ask_spread_pct) < 0.0:
                invalid.append("bid_ask_spread_pct")
        if self.free_float is not None:
            if not _is_valid_finite_number(self.free_float) or float(self.free_float) <= 0.0:
                invalid.append("free_float")
        for bfield in (
            "has_recent_dilution",
            "has_recent_reverse_split",
            "is_halted",
            "upcoming_event",
        ):
            val = getattr(self, bfield)
            if val is not None and not isinstance(val, bool):
                invalid.append(bfield)
        return tuple(invalid)

    def freshness_error(
        self,
        reference_time: Optional[datetime] = None,
        max_age_hours: float = 24.0,
    ) -> Optional[str]:
        if self.observed_at is None:
            return "MISSING_OBSERVED_AT"
        ref_utc = _to_utc_datetime(reference_time or datetime.now(tz=timezone.utc))
        obs_utc = _to_utc_datetime(self.observed_at)
        if obs_utc > ref_utc + timedelta(minutes=5):
            return "FUTURE_OBSERVED_AT"
        if (ref_utc - obs_utc).total_seconds() > max_age_hours * 3600.0:
            return "STALE_OBSERVED_AT"
        return None

    @property
    def data_complete(self) -> bool:
        return len(self.missing_fields) == 0 and len(self.invalid_fields) == 0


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
    is_premarket: bool = False
    is_incomplete_bar: bool = False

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
