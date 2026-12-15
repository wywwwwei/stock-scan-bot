from datetime import date
import unittest
import numpy as np

from scanner.data_contract import ReadOnlyBarView
from scanner.data_quality import DataQualityGate
from tests.fixtures.market_data.generators import make_ohlcv_df, trading_dates_ending_at


class TestDataQualityAndReadOnlyView(unittest.TestCase):
    def test_stale_symbol_rejected_when_last_session_differs(self):
        """A01: 任一股票最后 session 与 as_of_session 不一致时必须被标记为 STALE_SESSION 并拒绝。"""
        as_of = date(2026, 12, 14)
        stale_dates = trading_dates_ending_at(date(2026, 12, 11), 25)
        df = make_ohlcv_df(stale_dates, [50.0 + i for i in range(25)])

        gate = DataQualityGate()
        snap = gate.validate_batch(
            {"STALE": df},
            expected_symbols=["STALE"],
            as_of_session=as_of,
            expected_adjustment_mode="auto_adjusted",
        )
        self.assertNotIn("STALE", snap.bars)
        self.assertIn("STALE", snap.stale_symbols)
        self.assertTrue(any(e.code == "STALE_SESSION" for e in snap.errors))

    def test_nan_or_invalid_latest_bar_rejected_without_imputation(self):
        """DataQualityGate 不得自动填补关键行情字段，NaN 或负成交量必须明确拒绝。"""
        as_of = date(2026, 12, 14)
        dates = trading_dates_ending_at(as_of, 25)
        df = make_ohlcv_df(dates, [50.0 + i for i in range(25)])
        df.iloc[-1, df.columns.get_loc("Volume")] = np.nan

        gate = DataQualityGate()
        view, err = gate.validate_single("BADVOL", df, as_of, "auto_adjusted")
        self.assertIsNone(view)
        self.assertIsNotNone(err)
        self.assertEqual(err.code, "NAN_LATEST_BAR")

    def test_readonly_bar_view_blocks_mutation(self):
        """A05: 尝试写入 ReadOnlyBarView 的 Close/Volume 或底层 NumPy 缓冲区必须抛出异常。"""
        as_of = date(2026, 12, 14)
        dates = trading_dates_ending_at(as_of, 10)
        df = make_ohlcv_df(dates, [100.0 + i for i in range(10)])
        view = ReadOnlyBarView(df, symbol="AAPL", as_of_session=as_of)

        with self.assertRaises(TypeError):
            view["Close"] = 0.0  # type: ignore[index]

        with self.assertRaises(TypeError):
            view.foo = 1  # type: ignore[attr-defined]

        close_arr = view.to_numpy("Close")
        with self.assertRaises(ValueError):
            close_arr[-1] = -999.0

        # 验证原始数据丝毫未受影响
        self.assertEqual(float(view.last_row()["Close"]), 109.0)


if __name__ == "__main__":
    unittest.main()
