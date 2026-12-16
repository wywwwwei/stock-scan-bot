from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Literal, Mapping, Optional

from scanner.models.profile import ProfileId


@dataclass(frozen=True)
class Evidence:
    """
    可审计、可追溯的策略决策依据条目。
    """

    name: str
    value: Any
    detail: str = ""


@dataclass(frozen=True)
class StrategyManifest:
    """
    声明式策略契约元数据。
    """

    strategy_id: str
    version: str
    profile_id: ProfileId
    family: str
    minimum_history_days: int
    preferred_history_days: int
    warmup_days: int = 20
    required_features: frozenset[str] = field(default_factory=frozenset)
    required_datasets: frozenset[str] = field(default_factory=lambda: frozenset({"ohlcv"}))
    display_name: str = ""
    description: str = ""


@dataclass(frozen=True)
class StrategyDecision:
    """
    策略插件返回的强类型不可变决策对象。
    包含真实的结构化入场、失效位、初始止损与证据，不由 Formatter 猜测。
    """

    strategy_id: str
    strategy_version: str
    profile_id: ProfileId
    family: str
    symbol: str
    as_of_session: date
    matched: bool
    score_components: Mapping[str, float] = field(default_factory=dict)
    total_score: float = 0.0
    entry_reference: Optional[float] = None
    invalidation_level: Optional[float] = None
    initial_stop: Optional[float] = None
    target_price: Optional[float] = None
    risk_per_share: Optional[float] = None
    stop_basis: str = ""
    history_quality: Literal["full", "partial"] = "full"
    setup_type: str = ""
    evidence: tuple[Evidence, ...] = field(default_factory=tuple)
    rejection_reasons: tuple[str, ...] = field(default_factory=tuple)
    display_fields: Mapping[str, Any] = field(default_factory=dict)
    trigger_status: Literal[
        "eod_setup",
        "waiting",
        "triggered",
        "invalidated",
        "skipped",
        "not_evaluated",
    ] = "eod_setup"
    trigger_timestamp: Optional[datetime] = None
    event_status: Literal["not_required", "checked_clear", "upcoming", "unknown"] = "not_required"
    event_note: str = ""
