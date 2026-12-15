from datetime import date
import unittest
import numpy as np
import pandas as pd

from scanner.fields import FieldKey
from scanner.indicators import compute_wilder_rsi, preprocess_data
from tests.fixtures.market_data.generators import (
    make_ohlcv_df,
    make_split_dividend_golden_fixture,
    make_squeeze_fixture,
    trading_dates_ending_at,
)


def _reference_wilder_rsi(values: np.ndarray, period: int = 14) -> np.ndarray:
    """独立实现的纯标量 Wilder RSI 参考实现，用于交叉验证 (M04)。"""
    n = len(values)
    out = np.full(n, np.nan, dtype=float)
    alpha = 1.0 / period
    avg_g = None
    avg_l = None
    for i in range(1, n):
        if np.isnan(values[i]) or np.isnan(values[i - 1]):
            continue
        delta = values[i] - values[i - 1]
        g = max(delta, 0.0)
        l = max(-delta, 0.0)
        if avg_g is None:
            avg_g = g
            avg_l = l
        else:
            avg_g = alpha * g + (1.0 - alpha) * avg_g
            avg_l = alpha * l + (1.0 - alpha) * avg_l

        if avg_g > 0 and avg_l == 0:
            out[i] = 100.0
        elif avg_g == 0 and avg_l > 0:
            out[i] = 0.0
        elif avg_g == 0 and avg_l == 0:
            out[i] = 50.0
        else:
            rs = avg_g / avg_l
            out[i] = 100.0 - (100.0 / (1.0 + rs))
    return out


class TestIndicators(unittest.TestCase):
    def test_rsi_five_required_scenarios(self):
        """M04 / B06: 全涨=100、全跌=0、横盘=50、含NaN保持NaN、普通波动与参考实现完全一致，拆股平滑校验。"""
        # 1. 全涨 -> 100.0
        up = pd.Series([10.0 + i for i in range(30)])
        rsi_up = compute_wilder_rsi(up)
        self.assertAlmostEqual(float(rsi_up.iloc[-1]), 100.0, places=6)

        # 2. 全跌 -> 0.0
        down = pd.Series([100.0 - i for i in range(30)])
        rsi_down = compute_wilder_rsi(down)
        self.assertAlmostEqual(float(rsi_down.iloc[-1]), 0.0, places=6)

        # 3. 完全横盘 -> 50.0
        flat = pd.Series([50.0] * 30)
        rsi_flat = compute_wilder_rsi(flat)
        self.assertAlmostEqual(float(rsi_flat.iloc[-1]), 50.0, places=6)

        # 4. 包含 NaN -> NaN 位置保持 NaN
        with_nan = pd.Series([10.0, 11.0, 12.0, np.nan, 13.0, 14.0])
        rsi_nan = compute_wilder_rsi(with_nan)
        self.assertTrue(np.isnan(rsi_nan.iloc[0]))
        self.assertTrue(np.isnan(rsi_nan.iloc[3]))

        # 5. 普通波动：与独立参考实现交叉校验误差 < 1e-9
        rng = np.random.default_rng(42)
        prices = 100.0 + np.cumsum(rng.normal(0.1, 2.0, size=60))
        got = compute_wilder_rsi(pd.Series(prices)).to_numpy()
        expected = _reference_wilder_rsi(prices)
        np.testing.assert_allclose(got[1:], expected[1:], atol=1e-9)

        # 6. 拆股附近（auto_adjusted 平滑序列全涨仍为 100）
        _, adj_df = make_split_dividend_golden_fixture(date(2026, 12, 14))
        self.assertAlmostEqual(float(compute_wilder_rsi(adj_df["Close"]).iloc[-1]), 100.0, places=6)

    def test_squeeze_momentum_and_slope_computed(self):
        df = make_squeeze_fixture(date(2026, 12, 14), positive_momentum=True)
        out = preprocess_data(
            df.copy(),
            [
                FieldKey.SQUEEZE_ON,
                FieldKey.SQUEEZE_MOMENTUM,
                FieldKey.SQUEEZE_MOMENTUM_SLOPE,
                FieldKey.ATR14,
                FieldKey.VOL_RATIO_20,
            ],
        )
        self.assertGreater(float(out[FieldKey.SQUEEZE_MOMENTUM.value].iloc[-1]), 0.0)
        self.assertGreater(float(out[FieldKey.SQUEEZE_MOMENTUM_SLOPE.value].iloc[-1]), 0.0)
        self.assertGreater(float(out[FieldKey.ATR14.value].iloc[-1]), 0.0)
        self.assertGreater(float(out[FieldKey.VOL_RATIO_20.value].iloc[-1]), 1.5)

    def test_preprocess_only_computes_declared_ma_features(self):
        """A06: 声明 MA20 时不得计算 MA200。"""
        dates = trading_dates_ending_at(date(2026, 12, 14), 30)
        df = make_ohlcv_df(dates, [50.0 + i for i in range(30)])
        out = preprocess_data(df.copy(), [FieldKey.MA20])
        self.assertIn(FieldKey.MA20.value, out.columns)
        self.assertNotIn(FieldKey.MA200.value, out.columns)


if __name__ == "__main__":
    unittest.main()
