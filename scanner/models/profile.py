from typing import Literal

ProfileId = Literal["standard-equity", "microcap-experimental"]

STANDARD_EQUITY_PROFILE: ProfileId = "standard-equity"
MICROCAP_EXPERIMENTAL_PROFILE: ProfileId = "microcap-experimental"

ALL_PROFILES: tuple[ProfileId, ...] = (
    STANDARD_EQUITY_PROFILE,
    MICROCAP_EXPERIMENTAL_PROFILE,
)
