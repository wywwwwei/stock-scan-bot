from datetime import date, datetime
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pandas as pd

from scanner.data_quality import DataQualityGate
from scanner.datasource import YahooFinanceDataSource
from scanner.indicators import compute_wilder_rsi
from scanner.session_calendar import CompletedSessionResolver
from tests.fixtures.market_data.generators import (
    make_ohlcv_df,
    make_split_dividend_golden_fixture,
    trading_dates_ending_at,
)

ET = ZoneInfo("America/New_York")


class TestDataContract(unittest.TestCase):
    def test_completed_session_resolver_intraday_1559_excludes_today(self):
        """A03 / M01: 美东 15:59 运行时 D 日尚未收盘，必须返回 D-1，D 日未完成 bar 被排除。"""
        resolver = CompletedSessionResolver()
        # 2026-12-15 (周二) 美东 15:59
        obs = datetime(2026, 12, 15, 15, 59, tzinfo=ET)
        res = resolver.resolve(obs)
        self.assertEqual(res.as_of_session, date(2026, 12, 14))
        self.assertEqual(res.mode, "intraday")
        self.assertTrue(res.is_market_open)

        # 验证 DataQualityGate 同步排除 D 日 (2026-12-15) 的未完成 K 线
        dates = trading_dates_ending_at(date(2026, 12, 15), 25)
        df = make_ohlcv_df(dates, [100.0 + i for i in range(25)])
        gate = DataQualityGate()
        view, err = gate.validate_single("AAPL", df, res.as_of_session, "auto_adjusted")
        self.assertIsNone(err)
        self.assertIsNotNone(view)
        self.assertEqual(view.session_dates()[-1], date(2026, 12, 14))
        self.assertEqual(len(view), 24)

    def test_completed_session_resolver_post_close_weekend_and_holiday(self):
        """M01: 收盘后、周末、节假日（感恩节）与提前收盘日（黑色星期五 13:00）均选对 session。"""
        resolver = CompletedSessionResolver()

        # 收盘后 16:05 ET -> 当日
        post_close = datetime(2026, 12, 15, 16, 5, tzinfo=ET)
        self.assertEqual(resolver.resolve(post_close).as_of_session, date(2026, 12, 15))

        # 周六 -> 周五 (2026-12-12 是周六，周五是 2026-12-11)
        saturday = datetime(2026, 12, 12, 12, 0, tzinfo=ET)
        self.assertEqual(resolver.resolve(saturday).as_of_session, date(2026, 12, 11))

        # 2026-11-26 感恩节（周四休市）-> 回退到周三 2026-11-25
        thanksgiving = datetime(2026, 11, 26, 18, 0, tzinfo=ET)
        self.assertFalse(resolver.is_trading_day(date(2026, 11, 26)))
        self.assertEqual(resolver.resolve(thanksgiving).as_of_session, date(2026, 11, 25))

        # 2026-11-27 黑色星期五（13:00 ET 提前收盘）：12:55 仍未收盘 -> 2026-11-25；13:05 已收盘 -> 2026-11-27
        bf_before = datetime(2026, 11, 27, 12, 55, tzinfo=ET)
        bf_after = datetime(2026, 11, 27, 13, 5, tzinfo=ET)
        self.assertEqual(resolver.resolve(bf_before).as_of_session, date(2026, 11, 25))
        self.assertEqual(resolver.resolve(bf_after).as_of_session, date(2026, 11, 27))

    def test_batch_and_single_fallback_pass_identical_auto_adjust(self):
        """B02 / M02 / A02: 批量与单股回退必须向 yfinance 显式传递完全一致的 auto_adjust 参数。"""
        dates = trading_dates_ending_at(date(2026, 12, 14), 10)
        sample_df = make_ohlcv_df(dates, [100.0 + i for i in range(10)], adjustment_mode="auto_adjusted")

        for mode, expected_flag in (("auto_adjusted", True), ("raw", False)):
            ds = YahooFinanceDataSource(max_calls_per_sec=100, adjustment_mode=mode)
            with patch("scanner.datasource.yf.download", return_value=sample_df) as mock_dl, \
                 patch("scanner.datasource.yf.Ticker") as mock_tkr:
                mock_tkr.return_value.history.return_value = sample_df

                b_res = ds.history_batch(["AAPL"], days=10)
                s_res = ds.history("AAPL", days=10)

                self.assertEqual(mock_dl.call_args.kwargs["auto_adjust"], expected_flag)
                self.assertEqual(mock_tkr.return_value.history.call_args.kwargs["auto_adjust"], expected_flag)
                self.assertEqual(b_res["AAPL"].attrs["adjustment_mode"], mode)
                self.assertEqual(s_res.attrs["adjustment_mode"], mode)

    def test_split_dividend_golden_fixture_consistency(self):
        """M02: 拆股场景下，auto_adjusted 曲线平滑无假跳空，而混合 raw 与 auto_adjusted 被 DataQualityGate 拒绝 (A02)。"""
        as_of = date(2026, 12, 14)
        raw_df, adj_df = make_split_dividend_golden_fixture(as_of, n_days=80)

        # auto_adjusted 拆股日无虚假 -50% 暴跌，RSI 保持高多头区
        adj_rsi = compute_wilder_rsi(adj_df["Close"]).iloc[-1]
        self.assertGreater(adj_rsi, 90.0)

        # DataQualityGate 严格拒绝把 raw DataFrame 混入 auto_adjusted Run (A02)
        gate = DataQualityGate()
        view, err = gate.validate_single("SPLIT", raw_df, as_of, expected_adjustment_mode="auto_adjusted")
        self.assertIsNone(view)
        self.assertIsNotNone(err)
        self.assertEqual(err.code, "ADJUSTMENT_MISMATCH")


if __name__ == "__main__":
    unittest.main()
