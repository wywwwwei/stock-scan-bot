from datetime import date, timedelta
from typing import Dict, List, Optional, Sequence, Set, Tuple
import numpy as np
import pandas as pd

from scanner.data_contract import AdjustmentMode, DataError
from scanner.datasource import YahooFinanceDataSource
from scanner.models.run_manifest import RequestBudget
from scanner.session_calendar import CompletedSessionResolver


def trading_dates_ending_at(as_of: date, count: int) -> List[date]:
    resolver = CompletedSessionResolver()
    out: List[date] = []
    cur = as_of
    while len(out) < count:
        if resolver.is_trading_day(cur):
            out.append(cur)
        cur -= timedelta(days=1)
    out.reverse()
    return out


def make_ohlcv_df(
    dates: Sequence[date],
    closes: Sequence[float],
    *,
    opens: Optional[Sequence[float]] = None,
    highs: Optional[Sequence[float]] = None,
    lows: Optional[Sequence[float]] = None,
    volumes: Optional[Sequence[float]] = None,
    adjustment_mode: AdjustmentMode = "auto_adjusted",
    provider: str = "fixture",
) -> pd.DataFrame:
    c = np.asarray(closes, dtype=float)
    n = len(c)
    o = np.asarray(opens, dtype=float) if opens is not None else c * 0.995
    h = np.asarray(highs, dtype=float) if highs is not None else np.maximum(o, c) * 1.01
    l = np.asarray(lows, dtype=float) if lows is not None else np.minimum(o, c) * 0.99
    v = np.asarray(volumes, dtype=float) if volumes is not None else np.full(n, 500_000.0)
    idx = pd.DatetimeIndex([pd.Timestamp(d) for d in dates])
    df = pd.DataFrame(
        {"Open": o, "High": h, "Low": l, "Close": c, "Volume": v},
        index=idx,
    )
    df.attrs = {
        "provider": provider,
        "adjustment_mode": adjustment_mode,
        "interval": "1d",
        "timezone": "America/New_York",
    }
    return df


def make_breakout_fixture(
    as_of: date,
    n_days: int = 260,
    base_price: float = 50.0,
    adjustment_mode: AdjustmentMode = "auto_adjusted",
) -> pd.DataFrame:
    """生成突破前期区间的强势放量阳线（既可用于 260d 52-Week High，也可用于 90d 次新股 ATH）。"""
    dates = trading_dates_ending_at(as_of, n_days)
    # 稳步缓涨至平台顶部，再在最后一天放量突破
    closes = [base_price + (i / n_days) * 20.0 + np.sin(i / 5.0) * 0.8 for i in range(n_days - 1)]
    prev_max = max(closes)
    # 保证最后一天前一天接近平台顶部
    closes[-1] = prev_max * 0.99
    today_close = prev_max * 1.05
    closes.append(today_close)

    opens = [c * 0.995 for c in closes]
    highs = [max(o, c) * 1.005 for o, c in zip(opens, closes)]
    lows = [min(o, c) * 0.992 for o, c in zip(opens, closes)]
    volumes = [400_000.0] * (n_days - 1) + [1_200_000.0]

    opens[-1] = closes[-2] * 1.005
    lows[-1] = opens[-1] * 0.995
    highs[-1] = today_close * 1.003

    return make_ohlcv_df(
        dates,
        closes,
        opens=opens,
        highs=highs,
        lows=lows,
        volumes=volumes,
        adjustment_mode=adjustment_mode,
    )


def make_pullback_fixture(
    as_of: date,
    n_days: int = 220,
    close_offset_from_ma20: float = 0.001,
    adjustment_mode: AdjustmentMode = "auto_adjusted",
) -> pd.DataFrame:
    """生成处于多头趋势且缩量精准回踩 MA20 的 K 线（支持自定义偏离 MA20 比例）。"""
    dates = trading_dates_ending_at(as_of, n_days)
    # 前 n_days-11 天稳健上涨，随后冲高再回踩到 MA20 附近
    closes = [40.0 + i * 0.30 for i in range(n_days - 1)]
    # 过去 10 天内有冲高脱离 MA20 >= 4%
    for k in range(n_days - 10, n_days - 3):
        closes[k] = closes[k] * 1.05
    # 先估测 MA20
    prev_19_sum = sum(closes[-19:])
    # 令 today_close = ma20 * (1 + offset)
    # today_close = (prev_19_sum + today_close)/20 * (1 + offset)
    factor = (1.0 + close_offset_from_ma20) / 20.0
    today_close = (prev_19_sum * factor) / (1.0 - factor)
    closes.append(today_close)

    opens = [c * 0.995 for c in closes]
    highs = [max(o, c) * 1.01 for o, c in zip(opens, closes)]
    lows = [min(o, c) * 0.99 for o, c in zip(opens, closes)]
    volumes = [300_000.0] * (n_days - 1) + [100_000.0]  # 极度缩量 (33%)

    # 令最后一天收阳且最低价触及 MA20
    ma20_actual = sum(closes[-20:]) / 20.0
    opens[-1] = today_close * 0.997
    lows[-1] = min(opens[-1], ma20_actual * 0.998)
    highs[-1] = today_close * 1.005

    return make_ohlcv_df(
        dates,
        closes,
        opens=opens,
        highs=highs,
        lows=lows,
        volumes=volumes,
        adjustment_mode=adjustment_mode,
    )


def make_squeeze_fixture(
    as_of: date,
    n_days: int = 65,
    positive_momentum: bool = True,
    adjustment_mode: AdjustmentMode = "auto_adjusted",
) -> pd.DataFrame:
    """生成布林带收缩进肯特纳通道后放量释放的 TTM Squeeze 样本。"""
    dates = trading_dates_ending_at(as_of, n_days)
    # 先用温和波动构建合理 KC 通道宽度，近 12 天极窄横盘触发 Squeeze_On，
    # 最后一天放量收阳突破，使 BB 上轨向外刺破 KC 上轨触发 Squeeze Fired！
    closes = []
    opens = []
    highs = []
    lows = []
    volumes = []
    for i in range(n_days - 1):
        if i < n_days - 15:
            c = 100.0 + (0.6 if i % 2 == 0 else -0.6)
            o = c - 0.1
            h = c + 1.0
            l = c - 1.0
        else:
            c = 100.0 + 0.03 * (i - (n_days - 15))
            o = c - 0.01
            h = c + 0.35
            l = c - 0.35
        closes.append(c)
        opens.append(o)
        highs.append(h)
        lows.append(l)
        volumes.append(300_000.0)

    if positive_momentum:
        c_last = closes[-1] * 1.045  # +4.5% 温和放量突破，BB_Upper > KC_Upper 触发释放
        o_last = closes[-1] * 1.005
        h_last = c_last * 1.003
        l_last = o_last * 0.998
    else:
        c_last = closes[-1] * 0.96
        o_last = closes[-1] * 0.99
        h_last = o_last * 1.002
        l_last = c_last * 0.995

    closes.append(c_last)
    opens.append(o_last)
    highs.append(h_last)
    lows.append(l_last)
    volumes.append(550_000.0)  # 放量 > 1.8x

    return make_ohlcv_df(
        dates,
        closes,
        opens=opens,
        highs=highs,
        lows=lows,
        volumes=volumes,
        adjustment_mode=adjustment_mode,
    )


def make_microcap_ignition_fixture(
    as_of: date,
    n_days: int = 70,
    adjustment_mode: AdjustmentMode = "auto_adjusted",
) -> pd.DataFrame:
    """生成符合 PennyBaseIgnition 的微盘窄箱放量起爆 K 线（$1.20 -> $1.38）。"""
    dates = trading_dates_ending_at(as_of, n_days)
    closes = [1.20 + np.sin(i / 3.0) * 0.02 for i in range(n_days - 1)]
    opens = [c - 0.005 for c in closes]
    highs = [c + 0.02 for c in closes]
    lows = [c - 0.02 for c in closes]
    volumes = [200_000.0] * (n_days - 1)

    # 点火日：+12% 光头阳线，5倍放量
    prev_c = closes[-1]
    today_c = round(prev_c * 1.12, 4)
    closes.append(today_c)
    opens.append(round(prev_c * 1.01, 4))
    highs.append(round(today_c * 1.01, 4))
    lows.append(round(prev_c * 1.00, 4))
    volumes.append(1_100_000.0)

    return make_ohlcv_df(
        dates,
        closes,
        opens=opens,
        highs=highs,
        lows=lows,
        volumes=volumes,
        adjustment_mode=adjustment_mode,
    )


def make_split_dividend_golden_fixture(
    as_of: date,
    n_days: int = 80,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    构造 2:1 拆股场景的 raw vs auto_adjusted 双口径 golden fixture。
    """
    dates = trading_dates_ending_at(as_of, n_days)
    split_idx = n_days // 2

    raw_closes = [200.0 + i * 0.5 for i in range(split_idx)] + [
        (200.0 + i * 0.5) / 2.0 for i in range(split_idx, n_days)
    ]
    adj_closes = [(200.0 + i * 0.5) / 2.0 for i in range(n_days)]

    raw_df = make_ohlcv_df(dates, raw_closes, adjustment_mode="raw")
    adj_df = make_ohlcv_df(dates, adj_closes, adjustment_mode="auto_adjusted")
    return raw_df, adj_df


class FixtureDataSource(YahooFinanceDataSource):
    """
    完全离线、可控故障注入的 DataSource，供确定性、隔离性与 Benchmark 测试使用。
    支持模拟：
    - 1% / 指定 symbol 缺失；
    - 整批 timeout；
    - 连续 429 限流；
    - 复权模式污染（用于负向测试）。
    """

    def __init__(
        self,
        data_map: Dict[str, pd.DataFrame],
        *,
        adjustment_mode: AdjustmentMode = "auto_adjusted",
        budget: Optional[RequestBudget] = None,
        fail_symbols: Optional[Set[str]] = None,
        timeout_batch_indices: Optional[Set[int]] = None,
        rate_limit_batch_indices: Optional[Set[int]] = None,
        fallback_wrong_adjustment: bool = False,
        monotonic_clock=None,
        sleeper=None,
    ) -> None:
        kwargs = {}
        if monotonic_clock is not None:
            kwargs["monotonic_clock"] = monotonic_clock
        if sleeper is not None:
            kwargs["sleeper"] = sleeper
        super().__init__(
            max_calls_per_sec=1000,
            adjustment_mode=adjustment_mode,
            provider_name="fixture_offline",
            budget=budget or RequestBudget(),
            max_batch_concurrency=2,
            enable_sleep_on_backoff=False,
            **kwargs,
        )
        self.data_map = data_map
        self.fail_symbols = set(fail_symbols or set())
        self.timeout_batch_indices = set(timeout_batch_indices or set())
        self.rate_limit_batch_indices = set(rate_limit_batch_indices or set())
        self.fallback_wrong_adjustment = fallback_wrong_adjustment
        self.call_log: List[Tuple[str, Tuple[str, ...], int]] = []
        self._batch_call_counter = 0

    def history(
        self,
        ticker: str,
        days: int,
        *,
        is_benchmark: bool = False,
        is_fallback: bool = False,
        deadline: Optional[float] = None,
    ) -> pd.DataFrame:
        if self._is_past_deadline(deadline):
            return pd.DataFrame()
        self.call_log.append(("single", (ticker,), days))
        if is_fallback and not self._consume_fallback_budget():
            return pd.DataFrame()
        if ticker in self.fail_symbols or ticker not in self.data_map:
            self.stats.record(False, 0.0, 0.001, 0.001, is_fallback=is_fallback)
            return pd.DataFrame()

        df = self.data_map[ticker].tail(days).copy()
        adj = (
            ("raw" if self.adjustment_mode == "auto_adjusted" else "auto_adjusted")
            if self.fallback_wrong_adjustment
            else self.adjustment_mode
        )
        df.attrs = {
            "provider": self.provider_name,
            "adjustment_mode": adj,
            "interval": "1d",
            "timezone": "America/New_York",
        }
        self.stats.record(True, 0.0, 0.001, 0.001, is_fallback=is_fallback)
        return df

    def _raw_download_batch(
        self,
        tickers: Sequence[str],
        days: int,
        timeout_sec: float,
        *,
        is_benchmark: bool = False,
        deadline: Optional[float] = None,
    ) -> Tuple[Dict[str, pd.DataFrame], Optional[Exception]]:
        if self._is_past_deadline(deadline):
            return {}, TimeoutError("Deadline exceeded")
        self._batch_call_counter += 1
        call_idx = self._batch_call_counter
        self.call_log.append(("batch", tuple(tickers), days))

        if call_idx in self.timeout_batch_indices:
            exc = TimeoutError("Simulated batch timeout")
            self._limiter.on_rate_limit()
            self.stats.record(False, 0.0, 0.005, 0.005, is_timeout=True)
            return {}, exc

        if call_idx in self.rate_limit_batch_indices:
            exc = RuntimeError("HTTP 429 Too Many Requests")
            self._limiter.on_rate_limit()
            self.stats.record(False, 0.0, 0.005, 0.005, is_rate_limit=True)
            return {}, exc

        out: Dict[str, pd.DataFrame] = {}
        for t in tickers:
            if t in self.fail_symbols or t not in self.data_map:
                continue
            df = self.data_map[t].tail(days).copy()
            df.attrs = {
                "provider": self.provider_name,
                "adjustment_mode": self.adjustment_mode,
                "interval": "1d",
                "timezone": "America/New_York",
            }
            out[t] = df

        self.stats.record(bool(out), 0.0, 0.002, 0.002)
        return out, None
