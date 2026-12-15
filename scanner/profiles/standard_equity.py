from dataclasses import dataclass
from typing import Optional

from scanner.config.universe_profiles import (
    STANDARD_EQUITY_CONFIG,
    UniverseProfileConfig,
)
from scanner.data_contract import ReadOnlyBarView
from scanner.models.profile import ProfileId, STANDARD_EQUITY_PROFILE


@dataclass(frozen=True)
class StandardEquityProfile:
    """
    正常股 Profile 规则：
    - 默认启用
    - 要求 Close >= min_close_price 且 Dollar Volume >= min_dollar_volume
    """

    config: UniverseProfileConfig = STANDARD_EQUITY_CONFIG

    @property
    def profile_id(self) -> ProfileId:
        return STANDARD_EQUITY_PROFILE

    def matches(self, bar_view: ReadOnlyBarView) -> tuple[bool, Optional[str]]:
        if not self.config.enabled:
            return False, "STANDARD_PROFILE_DISABLED"
        if bar_view.empty:
            return False, "EMPTY_BARS"
        last = bar_view.last_row()
        close = float(last["Close"])
        volume = float(last["Volume"])
        dollar_vol = close * volume
        if close < self.config.min_close_price:
            return False, "BELOW_STANDARD_MIN_PRICE"
        if dollar_vol < self.config.min_dollar_volume:
            return False, "BELOW_STANDARD_MIN_DOLLAR_VOL"
        return True, None
