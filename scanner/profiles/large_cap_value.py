from dataclasses import dataclass
from typing import Mapping, Optional

from scanner.config.universe_profiles import (
    LARGE_CAP_VALUE_CONFIG,
    UniverseProfileConfig,
)
from scanner.data_contract import ReadOnlyBarView
from scanner.models.profile import LARGE_CAP_VALUE_PROFILE, ProfileId


def _extract_market_cap(meta: Optional[Mapping[str, str]]) -> Optional[float]:
    if not meta:
        return None
    raw = meta.get("market_cap")
    if raw is None or raw == "":
        return None
    try:
        val = float(raw)
        return val if val > 0 else None
    except ValueError:
        return None


@dataclass(frozen=True)
class LargeCapValueProfile:
    """
    Profile 1：大市值核心资产 · 合理低价区长线布局。
    - 市值 >= $20B（当 Screener 元数据存在时硬约束；缺失时按流动性代理进入并由 Stage D 硬核验）
    - 股价 >= $10，日成交额 >= $20M
    """

    config: UniverseProfileConfig = LARGE_CAP_VALUE_CONFIG

    @property
    def profile_id(self) -> ProfileId:
        return LARGE_CAP_VALUE_PROFILE

    def matches(
        self,
        bar_view: ReadOnlyBarView,
        metadata: Optional[Mapping[str, str]] = None,
    ) -> tuple[bool, Optional[str]]:
        if not self.config.enabled:
            return False, "LARGE_CAP_PROFILE_DISABLED"
        if bar_view.empty:
            return False, "EMPTY_BARS"
        last = bar_view.last_row()
        close = float(last["Close"])
        volume = float(last["Volume"])
        dollar_vol = close * volume

        if close < self.config.min_close_price:
            return False, "BELOW_LARGE_CAP_MIN_PRICE"
        if dollar_vol < self.config.min_dollar_volume:
            return False, "BELOW_LARGE_CAP_MIN_DOLLAR_VOL"

        if metadata:
            exch = str(metadata.get("exchange", "")).strip().lower()
            if exch and exch not in tuple(e.lower() for e in self.config.exchanges):
                return False, "EXCHANGE_NOT_IN_LARGE_CAP"

        mcap = _extract_market_cap(metadata)
        if mcap is not None:
            if self.config.min_market_cap is not None and mcap < self.config.min_market_cap:
                return False, "BELOW_LARGE_CAP_MIN_MCAP"
            if self.config.max_market_cap is not None and mcap >= self.config.max_market_cap:
                return False, "ABOVE_LARGE_CAP_MAX_MCAP"
        else:
            # 无市值元数据时采用更高流动性代理进入，后续由 Stage D 复核真实市值
            if dollar_vol < max(self.config.min_dollar_volume, 50_000_000.0):
                return False, "BELOW_LARGE_CAP_PROXY_DOLLAR_VOL"

        return True, None
