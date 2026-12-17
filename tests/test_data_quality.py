from datetime import date
import unittest
import numpy as np

from scanner.data_contract import ReadOnlyBarView
from scanner.data_quality import DataQualityGate
from tests.fixtures.market_data.generators import make_ohlcv_df, trading_dates_ending_at


class TestDataQualityAndReadOnlyView(unittest.TestCase):
    def test_stale_symbol_rejected_when_last_session_differs(self):
        """任一股票最后 session 与 as_of_session 不一致时必须被标记为 STALE_SESSION 并拒绝。"""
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
        """尝试写入 ReadOnlyBarView 的 Close/Volume 或底层 NumPy 缓冲区必须抛出异常。"""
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

    def test_full_bar_ohlcv_integrity_gaps_and_clean_peer_isolation(self):
        """历史任意行出现负价、无穷值、负量、冲突重复日期或非停牌内部缺口均须报错且不污染干净标的。"""
        import pandas as pd

        as_of = date(2026, 12, 14)
        dates = trading_dates_ending_at(as_of, 25)
        clean_df = make_ohlcv_df(dates, [50.0 + 0.5 * i for i in range(25)])

        # 1. 前一日负 Low
        neg_low = clean_df.copy()
        neg_low.iloc[-2, neg_low.columns.get_loc("Low")] = -100.0
        # 2. 历史无穷 High
        inf_high = clean_df.copy()
        inf_high.iloc[5, inf_high.columns.get_loc("High")] = np.inf
        # 3. 历史负成交量
        neg_vol = clean_df.copy()
        neg_vol.iloc[10, neg_vol.columns.get_loc("Volume")] = -500.0
        # 4. 冲突重复日期
        dup_conflict = pd.concat([clean_df, clean_df.iloc[[-3]].assign(Close=999.0)])
        # 5. 内部交易日缺口（删除第 12 根）
        gap_df = clean_df.drop(clean_df.index[12])
        halted_day = dates[12]

        gate = DataQualityGate()
        snap = gate.validate_batch(
            {
                "CLEAN": clean_df,
                "NEG_LOW": neg_low,
                "INF_HIGH": inf_high,
                "NEG_VOL": neg_vol,
                "DUP_CONF": dup_conflict,
                "GAP_RAW": gap_df,
                "GAP_HALT": gap_df,
            },
            expected_symbols=["CLEAN", "NEG_LOW", "INF_HIGH", "NEG_VOL", "DUP_CONF", "GAP_RAW", "GAP_HALT"],
            as_of_session=as_of,
            expected_adjustment_mode="auto_adjusted",
            halted_dates_by_symbol={"GAP_HALT": {halted_day}},
            stage="stage_b",
        )

        self.assertIn("CLEAN", snap.bars)
        self.assertIn("GAP_HALT", snap.bars)
        self.assertEqual(len(snap.bars["GAP_HALT"]), len(gap_df))  # 停牌日不插值伪造 K 线
        for bad_sym in ("NEG_LOW", "INF_HIGH", "NEG_VOL", "DUP_CONF", "GAP_RAW"):
            self.assertNotIn(bad_sym, snap.bars)

        err_by_sym = {e.symbol: e for e in snap.errors}
        self.assertEqual(err_by_sym["NEG_LOW"].field, "Low")
        self.assertEqual(err_by_sym["NEG_LOW"].bar_date, dates[-2])
        self.assertEqual(err_by_sym["NEG_LOW"].stage, "stage_b")
        self.assertEqual(err_by_sym["INF_HIGH"].field, "High")
        self.assertEqual(err_by_sym["INF_HIGH"].bar_date, dates[5])
        self.assertEqual(err_by_sym["NEG_VOL"].field, "Volume")
        self.assertEqual(err_by_sym["DUP_CONF"].code, "DUPLICATE_SESSION_CONFLICT")
        self.assertEqual(err_by_sym["GAP_RAW"].code, "INTERNAL_SESSION_GAP")
        self.assertEqual(err_by_sym["GAP_RAW"].bar_date, halted_day)

        # 覆盖率对账与状态核验
        self.assertEqual(snap.status, "partial")
        self.assertIsNotNone(snap.coverage)
        self.assertTrue(snap.coverage.reconciled)
        self.assertEqual(snap.coverage.expected, 7)
        self.assertEqual(snap.coverage.valid, 2)
        self.assertEqual(snap.coverage.data_failed, 5)

    def test_coverage_status_distinguishes_complete_partial_and_failed(self):
        """10/10 过期返回 failed；9/10 有效返回 partial；10/10 有效返回 complete。"""
        as_of = date(2026, 12, 14)
        fresh_dates = trading_dates_ending_at(as_of, 10)
        stale_dates = trading_dates_ending_at(date(2026, 12, 11), 10)
        gate = DataQualityGate()
        syms = [f"S{i}" for i in range(10)]

        # 全过期 -> failed
        all_stale = {s: make_ohlcv_df(stale_dates, [20.0] * 10) for s in syms}
        snap_failed = gate.validate_batch(all_stale, syms, as_of, "auto_adjusted")
        self.assertEqual(snap_failed.status, "failed")
        self.assertTrue(snap_failed.partial)
        self.assertEqual(snap_failed.coverage.expected, 10)
        self.assertEqual(snap_failed.coverage.valid, 0)
        self.assertTrue(snap_failed.coverage.reconciled)

        # 缺 1/10 -> partial
        nine_ok = {s: make_ohlcv_df(fresh_dates, [20.0] * 10) for s in syms[:-1]}
        snap_partial = gate.validate_batch(nine_ok, syms, as_of, "auto_adjusted")
        self.assertEqual(snap_partial.status, "partial")
        self.assertTrue(snap_partial.partial)
        self.assertEqual(snap_partial.coverage.expected, 10)
        self.assertEqual(snap_partial.coverage.valid, 9)
        self.assertTrue(snap_partial.coverage.reconciled)

        # 10/10 有效 -> complete
        ten_ok = {s: make_ohlcv_df(fresh_dates, [20.0] * 10) for s in syms}
        snap_ok = gate.validate_batch(ten_ok, syms, as_of, "auto_adjusted")
        self.assertEqual(snap_ok.status, "complete")
        self.assertFalse(snap_ok.partial)
        self.assertEqual(snap_ok.coverage.valid, 10)
        self.assertTrue(snap_ok.coverage.reconciled)

    def test_coverage_threshold_distinguishes_minor_data_cleaning_vs_budget_skip(self):
        """0 预算未处理且覆盖率 >= 98% 时仅记入 data_failed 对账不误报 partial；任意预算未处理或 < 98% 必报 partial。"""
        from scanner.data_contract import StageCoverage

        # 1197/1200（99.75% >= 98%，预算未处理 0）-> complete，同时保留 data_failed=3 对账
        cov_clean = StageCoverage(
            stage="stage_b", expected=1200, valid=1197, data_failed=3, budget_unprocessed=0
        )
        self.assertTrue(cov_clean.reconciled)
        self.assertEqual(cov_clean.status, "complete")

        # 1199/1200 但有 1 只预算/时限未处理 -> 必须报 partial
        cov_budget = StageCoverage(
            stage="stage_b", expected=1200, valid=1199, data_failed=0, budget_unprocessed=1
        )
        self.assertTrue(cov_budget.reconciled)
        self.assertEqual(cov_budget.status, "partial")

        # 97/100（97% < 98%，即使预算未处理 0）-> 必须报 partial
        cov_low = StageCoverage(
            stage="stage_b", expected=100, valid=97, data_failed=3, budget_unprocessed=0
        )
        self.assertTrue(cov_low.reconciled)
        self.assertEqual(cov_low.status, "partial")

        # 灾难级低覆盖率 3/2189（0.14% < 20%）-> 必须直接报 failed
        cov_catastrophic = StageCoverage(
            stage="stage_a", expected=2189, valid=3, data_failed=2186, budget_unprocessed=0
        )
        self.assertTrue(cov_catastrophic.reconciled)
        self.assertEqual(cov_catastrophic.status, "failed")

    def test_summarize_data_errors_aggregates_counts_and_samples(self):
        from scanner.data_contract import DataError
        from scanner.data_quality import summarize_data_errors

        errs = [
            DataError(symbol="AAA", stage="stage_a", code="NAN_LATEST_BAR", message="nan"),
            DataError(symbol="BBB", stage="stage_a", code="NAN_LATEST_BAR", message="nan"),
            DataError(symbol="CCC", stage="stage_a", code="STALE_SESSION", message="stale"),
        ]
        counts, summary = summarize_data_errors(errs, sample_limit=2)
        self.assertEqual(counts, {"NAN_LATEST_BAR": 2, "STALE_SESSION": 1})
        self.assertIn("NAN_LATEST_BAR=2(样本:AAA,BBB)", summary)
        self.assertIn("STALE_SESSION=1(样本:CCC)", summary)


if __name__ == "__main__":
    unittest.main()
