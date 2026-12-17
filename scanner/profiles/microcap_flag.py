from dataclasses import dataclass
from typing import Mapping, Optional

from scanner.config.universe_profiles import (
    MICROCAP_FLAG_CONFIG,
    UniverseProfileConfig,
)
from scanner.data_contract import ReadOnlyBarView
from scanner.models.profile import MICROCAP_FLAG_PROFILE, ProfileId
from scanner.profiles.large_cap_value import _extract_market_cap


@dataclass(frozen=True)
class MicrocapFlagProfile:
    """
    Profile 3：微盘仙股强势旗形观察区（$50M ~ $300M，独立隔离高危附录）。
    - 剔除 <$50M 壳股与 >=$300M 小盘区；
    - 股价位于 [$0.20, $5.00]，日成交额 >= $200K；
    - 严格模式须通过 MicrocapEligibilityGate 的完整风险核验（Fail Closed）。
    """

    config: UniverseProfileConfig = MICROCAP_FLAG_CONFIG

    @property
    def profile_id(self) -> ProfileId:
        return MICROCAP_FLAG_PROFILE

    def matches(
        self,
        bar_view: ReadOnlyBarView,
        metadata: Optional[Mapping[str, str]] = None,
    ) -> tuple[bool, Optional[str]]:
        if not self.config.enabled:
            return False, "MICROCAP_FLAG_PROFILE_DISABLED"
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

        if metadata:
            exch = str(metadata.get("exchange", "")).strip().lower()
            if exch and exch not in tuple(e.lower() for e in self.config.exchanges):
                return False, "EXCHANGE_NOT_IN_MICROCAP"

        mcap = _extract_market_cap(metadata)
        if mcap is not None:
            if self.config.min_market_cap is not None and mcap < self.config.min_market_cap:
                return False, "BELOW_MICROCAP_MIN_MCAP"
            if self.config.max_market_cap is not None and mcap >= self.config.max_market_cap:
                return False, "ABOVE_MICROCAP_MAX_MCAP"

        return True, None
