from dataclasses import dataclass
from typing import Optional, Tuple

from scanner.models.profile import (
    LARGE_CAP_VALUE_PROFILE,
    MICROCAP_EXPERIMENTAL_PROFILE,
    MICROCAP_FLAG_PROFILE,
    MIDCAP_GROWTH_PROFILE,
    ProfileId,
    STANDARD_EQUITY_PROFILE,
)


@dataclass(frozen=True)
class UniverseProfileConfig:
    profile_id: ProfileId
    enabled: bool
    min_close_price: float
    max_close_price: Optional[float]
    min_dollar_volume: float
    stage_b_history_days: int
    stage_c_history_days: int
    max_per_family: int = 5
    max_candidates_top_n: int = 15
    advisory_mode: bool = False
    min_market_cap: Optional[float] = None
    max_market_cap: Optional[float] = None
    exchanges: Tuple[str, ...] = ("nasdaq", "nyse")


# Profile 1：大市值核心资产 · 合理低价区配置（>= $20B，NASDAQ + NYSE）
LARGE_CAP_VALUE_CONFIG = UniverseProfileConfig(
    profile_id=LARGE_CAP_VALUE_PROFILE,
    enabled=True,
    min_close_price=10.0,
    max_close_price=None,
    min_dollar_volume=20_000_000.0,
    stage_b_history_days=65,
    stage_c_history_days=265,
    max_per_family=5,
    max_candidates_top_n=10,
    min_market_cap=20_000_000_000.0,
    max_market_cap=None,
    exchanges=("nasdaq", "nyse"),
)

# Profile 2：中市值超级成长 · 业绩与波动收缩主升期（$2B ~ $15B，NASDAQ + NYSE）
MIDCAP_GROWTH_CONFIG = UniverseProfileConfig(
    profile_id=MIDCAP_GROWTH_PROFILE,
    enabled=True,
    min_close_price=5.0,
    max_close_price=None,
    min_dollar_volume=10_000_000.0,
    stage_b_history_days=65,
    stage_c_history_days=265,
    max_per_family=5,
    max_candidates_top_n=10,
    min_market_cap=2_000_000_000.0,
    max_market_cap=15_000_000_000.0,
    exchanges=("nasdaq", "nyse"),
)

# Profile 3：微盘仙股强势旗形观察区（$50M ~ $300M，独立隔离高危附录）
MICROCAP_FLAG_CONFIG = UniverseProfileConfig(
    profile_id=MICROCAP_FLAG_PROFILE,
    enabled=False,
    min_close_price=0.20,
    max_close_price=5.00,
    min_dollar_volume=200_000.0,
    stage_b_history_days=35,
    stage_c_history_days=75,
    max_per_family=5,
    max_candidates_top_n=8,
    min_market_cap=50_000_000.0,
    max_market_cap=300_000_000.0,
    exchanges=("nasdaq",),
)

# 向后兼容旧 Profile 配置
STANDARD_EQUITY_CONFIG = UniverseProfileConfig(
    profile_id=STANDARD_EQUITY_PROFILE,
    enabled=True,
    min_close_price=2.0,
    max_close_price=None,
    min_dollar_volume=2_000_000.0,
    stage_b_history_days=65,
    stage_c_history_days=265,
    max_per_family=5,
    max_candidates_top_n=15,
)

# 仙股实验分支默认关闭，仅当显式开启且风险数据完备时才允许进入策略
MICROCAP_EXPERIMENTAL_CONFIG = UniverseProfileConfig(
    profile_id=MICROCAP_EXPERIMENTAL_PROFILE,
    enabled=False,
    min_close_price=0.20,
    max_close_price=5.00,
    min_dollar_volume=200_000.0,
    stage_b_history_days=35,
    stage_c_history_days=75,
    max_per_family=5,
    max_candidates_top_n=10,
)
