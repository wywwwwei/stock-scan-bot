from dataclasses import dataclass
from typing import Mapping, Optional

from scanner.config.universe_profiles import (
    MIDCAP_GROWTH_CONFIG,
    UniverseProfileConfig,
)
from scanner.data_contract import ReadOnlyBarView
from scanner.models.profile import MIDCAP_GROWTH_PROFILE, ProfileId
from scanner.profiles.large_cap_value import _extract_market_cap


@dataclass(frozen=True)
class MidcapGrowthProfile:
    """
    Profile 2：中市值超级成长 · 业绩与波动收缩主升期。
    - 市值严格位于 [$2B, $15B)（与 >=$20B 大盘及 <=$300M 仙股严格互斥，留白无人区）
    - 股价 >= $5，日成交额 >= $10M
    """

    config: UniverseProfileConfig = MIDCAP_GROWTH_CONFIG

    @property
    def profile_id(self) -> ProfileId:
        return MIDCAP_GROWTH_PROFILE

    def matches(
        self,
        bar_view: ReadOnlyBarView,
        metadata: Optional[Mapping[str, str]] = None,
    ) -> tuple[bool, Optional[str]]:
        if not self.config.enabled:
            return False, "MIDCAP_PROFILE_DISABLED"
        if bar_view.empty:
            return False, "EMPTY_BARS"
        last = bar_view.last_row()
        close = float(last["Close"])
        volume = float(last["Volume"])
        dollar_vol = close * volume

        if close < self.config.min_close_price:
            return False, "BELOW_MIDCAP_MIN_PRICE"
        if self.config.max_close_price is not None and close > self.config.max_close_price:
            return False, "ABOVE_MIDCAP_MAX_PRICE"
        if dollar_vol < self.config.min_dollar_volume:
            return False, "BELOW_MIDCAP_MIN_DOLLAR_VOL"

        if metadata:
            exch = str(metadata.get("exchange", "")).strip().lower()
            if exch and exch not in tuple(e.lower() for e in self.config.exchanges):
                return False, "EXCHANGE_NOT_IN_MIDCAP"

        mcap = _extract_market_cap(metadata)
        if mcap is not None:
            if self.config.min_market_cap is not None and mcap < self.config.min_market_cap:
                return False, "BELOW_MIDCAP_MIN_MCAP"
            if self.config.max_market_cap is not None and mcap >= self.config.max_market_cap:
                return False, "ABOVE_MIDCAP_MAX_MCAP"

        return True, None
