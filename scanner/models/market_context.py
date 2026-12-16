from dataclasses import dataclass, field
from datetime import date
from typing import Dict, Literal, Optional, Tuple


RegimeId = Literal[
    "bull_attack",
    "overbought_caution",
    "pullback_accumulation",
    "bear_defensive",
    "unknown",
]


@dataclass(frozen=True)
class MarketContext:
    """
    结构化市场环境上下文，作为策略执行前门禁、展示层与 AI 解读的唯一有效真源。
    综合 QQQ、SPY 及具有代表性的市场宽度，输出有效 regime_id、规则证据等级与降级原因。
    """

    as_of_session: Optional[date]
    regime_id: RegimeId
    regime_name: str
    confidence: float  # 0.0 ~ 1.0（规则证据等级，非统计胜率）
    conflict_reasons: tuple[str, ...] = field(default_factory=tuple)
    breadth_above_ma20_pct: Optional[float] = None
    breadth_above_ma50_pct: Optional[float] = None
    benchmark_returns: Dict[str, float] = field(default_factory=dict)
    benchmark_window_dates: Dict[str, Tuple[date, date]] = field(default_factory=dict)
    benchmark_source: str = "unknown"
    qqq_above_ma20: Optional[bool] = None
    qqq_above_ma50: Optional[bool] = None
    spy_above_ma20: Optional[bool] = None
    spy_above_ma50: Optional[bool] = None
    raw_regime: Optional[object] = None
    raw_index_regime_id: Optional[RegimeId] = None
    raw_index_regime_name: Optional[str] = None
    breadth_above_ma20_ratio: Optional[float] = None
    breadth_above_ma50_ratio: Optional[float] = None
    breadth_sample_size: int = 0
    breadth_coverage_ratio: Optional[float] = None
    breadth_is_watchlist_only: bool = False
