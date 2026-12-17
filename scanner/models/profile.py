from typing import Literal

ProfileId = Literal[
    "large-cap-value",
    "midcap-growth",
    "microcap-flag",
    "standard-equity",
    "microcap-experimental",
]

# 三套主扫描 Profile（按市值区间与交易逻辑严格互斥隔离）
LARGE_CAP_VALUE_PROFILE: ProfileId = "large-cap-value"
MIDCAP_GROWTH_PROFILE: ProfileId = "midcap-growth"
MICROCAP_FLAG_PROFILE: ProfileId = "microcap-flag"

# 向后兼容保留旧 Profile ID
STANDARD_EQUITY_PROFILE: ProfileId = "standard-equity"
MICROCAP_EXPERIMENTAL_PROFILE: ProfileId = "microcap-experimental"

PRIMARY_PROFILES: tuple[ProfileId, ...] = (
    LARGE_CAP_VALUE_PROFILE,
    MIDCAP_GROWTH_PROFILE,
    MICROCAP_FLAG_PROFILE,
)

EQUITY_PROFILES: frozenset[ProfileId] = frozenset(
    {
        LARGE_CAP_VALUE_PROFILE,
        MIDCAP_GROWTH_PROFILE,
        STANDARD_EQUITY_PROFILE,
    }
)

MICROCAP_PROFILES: frozenset[ProfileId] = frozenset(
    {
        MICROCAP_FLAG_PROFILE,
        MICROCAP_EXPERIMENTAL_PROFILE,
    }
)

ALL_PROFILES: tuple[ProfileId, ...] = (
    LARGE_CAP_VALUE_PROFILE,
    MIDCAP_GROWTH_PROFILE,
    MICROCAP_FLAG_PROFILE,
    STANDARD_EQUITY_PROFILE,
    MICROCAP_EXPERIMENTAL_PROFILE,
)
