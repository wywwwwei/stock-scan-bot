from dataclasses import dataclass, field
from datetime import date
from typing import Dict, Literal, Optional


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
    结构化市场环境上下文，作为策略执行前门禁的强类型输入 (B08 / M10)。
    综合 QQQ、SPY 及市场宽度，输出 regime_id、置信度与冲突原因。
    """

    as_of_session: Optional[date]
    regime_id: RegimeId
    regime_name: str
    confidence: float  # 0.0 ~ 1.0
    conflict_reasons: tuple[str, ...] = field(default_factory=tuple)
    breadth_above_ma20_pct: Optional[float] = None
    breadth_above_ma50_pct: Optional[float] = None
    benchmark_returns: Dict[str, float] = field(default_factory=dict)  # e.g. {"60d": 0.08, "120d": 0.15, "250d": 0.25}
    qqq_above_ma20: Optional[bool] = None
    qqq_above_ma50: Optional[bool] = None
    spy_above_ma20: Optional[bool] = None
    spy_above_ma50: Optional[bool] = None
    raw_regime: Optional[object] = None
