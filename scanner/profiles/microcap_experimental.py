from dataclasses import dataclass
from typing import Optional

from scanner.config.universe_profiles import (
    MICROCAP_EXPERIMENTAL_CONFIG,
    UniverseProfileConfig,
)
from scanner.data_contract import ReadOnlyBarView
from scanner.models.profile import MICROCAP_EXPERIMENTAL_PROFILE, ProfileId


@dataclass(frozen=True)
class MicrocapExperimentalProfile:
    """
    仙股实验 Profile 规则（默认关闭）：
    - 仅在显式启用且不落入 standard-equity 时接管
    - 价格位于 [0.20, 5.00]，且单日成交额 >= $200K
    - 后续还必须经过 MicrocapEligibilityGate 的 Fail-Closed 风险校验 (A15)
    """

    config: UniverseProfileConfig = MICROCAP_EXPERIMENTAL_CONFIG

    @property
    def profile_id(self) -> ProfileId:
        return MICROCAP_EXPERIMENTAL_PROFILE

    def matches(self, bar_view: ReadOnlyBarView) -> tuple[bool, Optional[str]]:
        if not self.config.enabled:
            return False, "MICROCAP_PROFILE_DISABLED"
        if bar_view.empty:
            return False, "EMPTY_BARS"
        last = bar_view.last_row()
        close = float(last["Close"])
        volume = float(last["Volume"])
        dollar_vol = close * volume
        if close < self.config.min_close_price:
            return False, "BELOW_MICROCAP_MIN_PRICE"
        if self.config.max_close_price is not None and close > self.config.max_close_price:
            return False, "ABOVE_MICROCAP_MAX_PRICE"
        if dollar_vol < self.config.min_dollar_volume:
            return False, "BELOW_MICROCAP_MIN_DOLLAR_VOL"
        return True, None
