from dataclasses import dataclass
from scanner.models.profile import (
    MICROCAP_EXPERIMENTAL_PROFILE,
    ProfileId,
    STANDARD_EQUITY_PROFILE,
)


@dataclass(frozen=True)
class UniverseProfileConfig:
    profile_id: ProfileId
    enabled: bool
    min_close_price: float
    max_close_price: float | None
    min_dollar_volume: float
    stage_b_history_days: int
    stage_c_history_days: int
    max_per_family: int = 5
    max_candidates_top_n: int = 15
    advisory_mode: bool = False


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
