from datetime import date, datetime
import unittest
from zoneinfo import ZoneInfo
import numpy as np

from scanner.data_contract import ReadOnlyBarView
from scanner.feature_registry import FeatureRegistry
from scanner.fields import FieldKey
from scanner.intraday_trigger import evaluate_intraday_triggers
from scanner.market_regime import _calc_snapshot, _synthesize_qqq_spy_regime
from scanner.models.decision import StrategyDecision
from scanner.models.market_context import MarketContext
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.setup import DailyStrategyContext, FundamentalSnapshot, IntradaySnapshot
from scanner.ranking import CandidateRanker
from scanner.risk.risk_gate import StandardRiskGate
from strategy.standard.growth_compounder import QualityGrowthTrendStrategy
from strategy.standard.mean_reversion_exhaustion import MeanReversionExhaustionStrategy
from strategy.standard.new_high_breakout import MomentumBreakoutStrategy
from strategy.standard.trend_continuation import TrendContinuationStrategy
from strategy.standard.ttm_squeeze import VolatilityExpansionStrategy
from tests.fixtures.market_data.generators import (
    make_breakout_fixture,
    make_ohlcv_df,
    make_pullback_fixture,
    make_squeeze_fixture,
    trading_dates_ending_at,
)

ET = ZoneInfo("America/New_York")


class TestStrategiesAndRiskGates(unittest.TestCase):
    def _build_ctx(self, sym: str, df, strategy, as_of: date, fundamentals=None):
        reg = FeatureRegistry(STANDARD_EQUITY_PROFILE)
        feats = reg.compile_required_features([strategy.manifest])
        view = ReadOnlyBarView(df, symbol=sym, as_of_session=as_of)
        enriched, summary = reg.compute_for_symbol(view, feats)
        return DailyStrategyContext(
            profile_id=STANDARD_EQUITY_PROFILE,
            symbol=sym,
            as_of_session=as_of,
            bars=enriched,
            features=summary,
            fundamentals=fundamentals,
        )

    def test_young_stock_enters_newhigh_ath_and_growth_partial_branches(self):
        """60~250 日次新股可正常进入 MomentumBreakout ATH 分支与 GrowthCompounder 年轻股票分支，且 history_quality='partial'。"""
        as_of = date(2026, 12, 14)
        df_90 = make_breakout_fixture(as_of, n_days=90, base_price=40.0)

        brk = MomentumBreakoutStrategy()
        ctx_brk = self._build_ctx("IPO1", df_90, brk, as_of)
        dec_brk = brk.evaluate_setup(ctx_brk)
        self.assertTrue(dec_brk.matched, f"Expected match, rejections={dec_brk.rejection_reasons}")
        self.assertEqual(dec_brk.history_quality, "partial")
        self.assertEqual(dec_brk.setup_type, "ath_young_breakout")
        self.assertIn("ATH", dec_brk.display_fields["Breakout Type"])
        self.assertIsNotNone(dec_brk.initial_stop)
        self.assertLess(dec_brk.initial_stop, dec_brk.entry_reference)

        # GrowthCompounder 90 天年轻股票分支（无 MA200，走 MA20 > MA50，不伪造 MA200）
        growth = QualityGrowthTrendStrategy()
        fund = FundamentalSnapshot(
            symbol="IPO1",
            market_cap=8_000_000_000.0,
            rev_growth=0.35,
            eps_growth=0.40,
            roe=0.22,
            op_margin=0.18,
            fcf=250_000_000.0,
            sector="Technology",
            reported_at=as_of,
            period_end=as_of,
            available_at=as_of,
            is_point_in_time=True,
        )
        ctx_g = self._build_ctx("IPO1", df_90, growth, as_of, fundamentals=fund)
        dec_g = growth.evaluate_setup(ctx_g)
        self.assertTrue(dec_g.matched, f"Expected match, rejections={dec_g.rejection_reasons}")
        self.assertEqual(dec_g.history_quality, "partial")

    def test_rsi_v2_window_strictly_within_last_7_bars(self):
        """RSI V2 严格限定在最近 7 根 K 线，超过 7 根的旧 V2 必须被拒绝，并输出 V1/V2 日期。"""
        as_of = date(2026, 12, 14)
        dates = tuple(trading_dates_ending_at(as_of, 25))

        # 场景 1: V1 在 idx=4，旧 V2 在 idx=10（距末尾 14 根 > 7），末尾单调回升 -> 必须拒绝！
        lows_old = np.full(25, 100.0)
        rsis_old = np.full(25, 48.0)
        lows_old[4], rsis_old[4] = 80.0, 22.0
        rsis_old[7] = 38.0
        lows_old[10], rsis_old[10] = 79.0, 31.0  # 旧 V2（idx=10 < n-7=18）
        ok_old, _ = MeanReversionExhaustionStrategy.find_rsi_divergence(lows_old, rsis_old, dates)
        self.assertFalse(ok_old)

        # 场景 2: V1 在 idx=6，V2 在 idx=21（位于最后 7 根 [18..24] 且为局部低点）-> 命中且返回准确日期！
        lows_ok = np.full(25, 100.0)
        rsis_ok = np.full(25, 45.0)
        lows_ok[6], rsis_ok[6] = 80.0, 22.0
        rsis_ok[14] = 42.0
        lows_ok[21], rsis_ok[21] = 79.5, 31.0
        ok_new, info = MeanReversionExhaustionStrategy.find_rsi_divergence(lows_ok, rsis_ok, dates)
        self.assertTrue(ok_new)
        self.assertEqual(info["v1_date"], dates[6])
        self.assertEqual(info["v2_date"], dates[21])

    def test_trend_pullback_ranked_by_absolute_ma20_distance(self):
        """回踩按 abs(close/ma20 - 1) 绝对贴合度评分排序，+0.1% 必须排在 -0.9% 前面。"""
        as_of = date(2026, 12, 14)
        df_tight = make_pullback_fixture(as_of, close_offset_from_ma20=+0.001)
        df_loose = make_pullback_fixture(as_of, close_offset_from_ma20=-0.009)

        strat = TrendContinuationStrategy()
        dec_tight = strat.evaluate_setup(self._build_ctx("TIGHT", df_tight, strat, as_of))
        dec_loose = strat.evaluate_setup(self._build_ctx("LOOSE", df_loose, strat, as_of))

        self.assertTrue(dec_tight.matched, f"TIGHT rejected: {dec_tight.rejection_reasons}")
        self.assertTrue(dec_loose.matched, f"LOOSE rejected: {dec_loose.rejection_reasons}")
        self.assertGreater(dec_tight.total_score, dec_loose.total_score)

        ranked = CandidateRanker(STANDARD_EQUITY_PROFILE).rank([dec_loose, dec_tight])
        self.assertEqual(ranked[0].symbol, "TIGHT")

    def test_ttm_squeeze_requires_positive_momentum_acceleration(self):
        """TTM Squeeze 必须同时满足动量正向与斜率为正。"""
        as_of = date(2026, 12, 14)
        df_pos = make_squeeze_fixture(as_of, positive_momentum=True)
        df_neg = make_squeeze_fixture(as_of, positive_momentum=False)

        strat = VolatilityExpansionStrategy()
        dec_pos = strat.evaluate_setup(self._build_ctx("SQZ_OK", df_pos, strat, as_of))
        dec_neg = strat.evaluate_setup(self._build_ctx("SQZ_BAD", df_neg, strat, as_of))

        self.assertTrue(dec_pos.matched, f"Expected match: {dec_pos.rejection_reasons}")
        self.assertFalse(dec_neg.matched)

    def test_regime_gating_blocks_breakouts_in_bear_defensive_and_detects_qqq_spy_conflict(self):
        """防守 regime 关闭突破策略；QQQ 与 SPY 分歧时显式输出冲突原因并降低置信度。"""
        as_of = date(2026, 12, 14)
        dates = trading_dates_ending_at(as_of, 60)
        df_bull = make_ohlcv_df(dates, [400.0 + i * 0.6 for i in range(60)])
        df_bear = make_ohlcv_df(dates, [500.0 - i * 1.2 for i in range(60)])

        qqq_bull = _calc_snapshot("QQQ", df_bull, as_of_session=as_of)
        spy_bear = _calc_snapshot("SPY", df_bear, as_of_session=as_of)
        regime_id, conf, conflicts = _synthesize_qqq_spy_regime(qqq_bull, spy_bear)
        self.assertNotEqual(regime_id, "bull_attack")
        self.assertLess(conf, 0.8)
        self.assertTrue(any("QQQ_SPY_DIVERGENCE" in c for c in conflicts))

        # 熊市防守期门禁关闭 momentum_breakout，放行 mean_reversion
        bear_ctx = MarketContext(
            as_of_session=as_of,
            regime_id="bear_defensive",
            regime_name="弱势破位防守期",
            confidence=0.9,
        )
        df_brk = make_breakout_fixture(as_of, n_days=260)
        brk_strat = MomentumBreakoutStrategy()
        dec_brk = brk_strat.evaluate_setup(self._build_ctx("BRK1", df_brk, brk_strat, as_of))
        self.assertTrue(dec_brk.matched)

        gate = StandardRiskGate()
        passed, gated_out = gate.filter_decisions([dec_brk], bear_ctx)
        self.assertEqual(len(passed), 0)
        self.assertEqual(len(gated_out), 1)
        self.assertTrue(any("REGIME_GATED" in r for r in gated_out[0].rejection_reasons))

    def test_intraday_trigger_semantics_and_daily_regime_lock(self):
        """缺少分钟快照返回 not_evaluated；盘中不能解禁被 daily_regime 拦截的策略。"""
        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 15, 11, 0, tzinfo=ET)
        df_brk = make_breakout_fixture(as_of, n_days=260)
        brk = MomentumBreakoutStrategy()
        setup = brk.evaluate_setup(self._build_ctx("NVDA", df_brk, brk, as_of))
        self.assertTrue(setup.matched)

        # 1. 缺少分钟快照 -> not_evaluated（绝不回退为未完成日线）
        res_missing = evaluate_intraday_triggers(
            [setup],
            {brk.manifest.strategy_id: brk},
            intraday_snapshots={},
            observed_at=obs,
            profile_id=STANDARD_EQUITY_PROFILE,
            daily_market_context=MarketContext(as_of, "bull_attack", "Bull", 0.9),
        )
        self.assertEqual(res_missing[0].trigger_status, "not_evaluated")

        # 2. 盘中达标 -> triggered
        good_snap = IntradaySnapshot(
            symbol="NVDA",
            observed_at=obs,
            last_price=(setup.entry_reference or 70.0) + 1.0,
            vwap=(setup.entry_reference or 70.0),
            opening_range_high=(setup.entry_reference or 70.0) + 0.5,
            cumulative_volume=2_000_000.0,
            avg_same_time_volume=1_000_000.0,
        )
        res_trig = evaluate_intraday_triggers(
            [setup],
            {brk.manifest.strategy_id: brk},
            intraday_snapshots={"NVDA": good_snap},
            observed_at=obs,
            profile_id=STANDARD_EQUITY_PROFILE,
            daily_market_context=MarketContext(as_of, "bull_attack", "Bull", 0.9),
        )
        self.assertEqual(res_trig[0].trigger_status, "triggered")

        # 3. daily_regime 为 bear_defensive 时，即便盘中突破也绝对不能放开
        res_locked = evaluate_intraday_triggers(
            [setup],
            {brk.manifest.strategy_id: brk},
            intraday_snapshots={"NVDA": good_snap},
            observed_at=obs,
            profile_id=STANDARD_EQUITY_PROFILE,
            daily_market_context=MarketContext(as_of, "bear_defensive", "Bear", 0.9),
        )
        self.assertFalse(res_locked[0].matched)
        self.assertEqual(res_locked[0].trigger_status, "skipped")

    def test_mean_reversion_rsi_score_separates_large_spreads_and_lower_low(self):
        """RSI 背离评分曲线在 spread > 10 时保持区分度，且经典价格新低（V2 <= V1）得分更高。"""
        as_of = date(2026, 12, 14)
        dates = trading_dates_ending_at(as_of, 60)
        base_df = make_ohlcv_df(dates, [50.0] * 60, volumes=[300_000.0] * 60)
        strat = MeanReversionExhaustionStrategy()

        def _eval_with_mock(v1_low: float, v2_low: float, v1_rsi: float, v2_rsi: float):
            ctx = self._build_ctx("TEST", base_df, strat, as_of)
            fake_rsi_info = {
                "v1_idx": 10,
                "v2_idx": 22,
                "v1_date": dates[-15],
                "v2_date": dates[-3],
                "v1_low": v1_low,
                "v1_rsi": v1_rsi,
                "v2_low": v2_low,
                "v2_rsi": v2_rsi,
                "rsi_spread": v2_rsi - v1_rsi,
            }
            orig_rsi = strat.find_rsi_divergence
            orig_macd = strat.find_macd_divergence
            try:
                strat.find_rsi_divergence = lambda *a, **kw: (True, fake_rsi_info)
                strat.find_macd_divergence = lambda *a, **kw: (False, {})
                return strat.evaluate_setup(ctx)
            finally:
                strat.find_rsi_divergence = orig_rsi
                strat.find_macd_divergence = orig_macd

        d_strong_ll = _eval_with_mock(v1_low=50.0, v2_low=48.5, v1_rsi=16.0, v2_rsi=39.0)  # spread=23, lower-low
        d_mid_ll = _eval_with_mock(v1_low=50.0, v2_low=48.5, v1_rsi=26.0, v2_rsi=40.0)     # spread=14, lower-low
        d_mid_hl = _eval_with_mock(v1_low=50.0, v2_low=50.5, v1_rsi=26.0, v2_rsi=40.0)     # spread=14, higher-low

        self.assertTrue(d_strong_ll.matched and d_mid_ll.matched and d_mid_hl.matched)
        self.assertGreater(d_strong_ll.total_score, d_mid_ll.total_score)
        self.assertGreater(d_mid_ll.total_score, d_mid_hl.total_score)
        self.assertEqual(d_mid_ll.score_components["lower_low_structure"], 5.0)
        self.assertEqual(d_mid_hl.score_components["lower_low_structure"], 0.0)

    def test_mean_reversion_rejects_flat_macd_and_wide_stop_risk(self):
        """MACD 底背离必须要求 DIF 严格抬高（拒绝 0.0 持平），且结构失效位超 -12% 时拒绝以保证 initial_stop <= invalidation。"""
        as_of = date(2026, 12, 14)
        dates = trading_dates_ending_at(as_of, 60)
        n = 25
        lows = np.full(n, 10.0)
        highs = np.full(n, 10.5)
        lows[5] = 7.84
        highs[10] = 9.0
        lows[20] = 6.91
        difs = np.full(n, -0.5)
        deas = np.full(n, -0.4)
        hists = np.full(n, -0.1)
        difs[5] = -0.87
        difs[20] = -0.87  # 完全持平 -> 必须拒绝
        difs[-2], deas[-2] = -0.30, -0.25
        difs[-1], deas[-1] = -0.20, -0.22
        hists[-3], hists[-2], hists[-1] = -0.12, -0.05, 0.02

        ok_flat, _ = MeanReversionExhaustionStrategy.find_macd_divergence(
            lows, highs, difs, deas, hists, dates[-n:]
        )
        self.assertFalse(ok_flat)

        # DIF 严格抬高 -> 正常通过
        difs_ok = difs.copy()
        difs_ok[20] = -0.60
        ok_lift, info = MeanReversionExhaustionStrategy.find_macd_divergence(
            lows, highs, difs_ok, deas, hists, dates[-n:]
        )
        self.assertTrue(ok_lift)
        self.assertGreater(info["l2_dif"] - info["l1_dif"], 0.0)

        # 结构失效位距离现价超过 -12%（如 $8.57 vs $6.91）-> 拒绝，绝不出现 Stop > Invalidation
        base_df = make_ohlcv_df(dates, [8.57] * 60, volumes=[1_000_000.0] * 60)
        strat = MeanReversionExhaustionStrategy()
        ctx = self._build_ctx("XE", base_df, strat, as_of)
        orig_rsi = strat.find_rsi_divergence
        orig_macd = strat.find_macd_divergence
        try:
            strat.find_rsi_divergence = lambda *a, **kw: (False, {})
            strat.find_macd_divergence = lambda *a, **kw: (
                True,
                {
                    "l1_date": dates[-15],
                    "l2_date": dates[-5],
                    "l1_low": 7.84,
                    "l1_dif": -0.87,
                    "l2_low": 6.91,
                    "l2_dif": -0.60,
                },
            )
            dec = strat.evaluate_setup(ctx)
        finally:
            strat.find_rsi_divergence = orig_rsi
            strat.find_macd_divergence = orig_macd

        self.assertFalse(dec.matched)
        self.assertIn("STOP_RISK_TOO_WIDE", dec.rejection_reasons)

    def test_tuned_regime_gate_and_strategy_filters(self):
        """验证调优后的 Regime 门禁映射、防守期仅放行 MACD 背离、MA20 上升斜率与止损缓冲。"""
        as_of = date(2026, 12, 14)
        gate = StandardRiskGate()

        # 1. Regime 门禁映射：breakout 仅在 bull_attack / overbought_caution；volatility 仅在 bull_attack
        self.assertIn("momentum_breakout", gate.allowed_families(MarketContext(as_of, "bull_attack", "Bull", 0.9)))
        self.assertIn("momentum_breakout", gate.allowed_families(MarketContext(as_of, "overbought_caution", "Hot", 0.9)))
        self.assertNotIn("momentum_breakout", gate.allowed_families(MarketContext(as_of, "pullback_accumulation", "Pullback", 0.9)))
        self.assertNotIn("momentum_breakout", gate.allowed_families(MarketContext(as_of, "bear_defensive", "Bear", 0.9)))

        self.assertIn("volatility_expansion", gate.allowed_families(MarketContext(as_of, "bull_attack", "Bull", 0.9)))
        self.assertNotIn("volatility_expansion", gate.allowed_families(MarketContext(as_of, "overbought_caution", "Hot", 0.9)))
        self.assertNotIn("volatility_expansion", gate.allowed_families(MarketContext(as_of, "pullback_accumulation", "Pullback", 0.9)))

        # 2. bear_defensive 下 MeanReversion 屏蔽纯 RSI_DIV，保留 MACD_DIV
        dates = trading_dates_ending_at(as_of, 60)
        base_df = make_ohlcv_df(dates, [50.0] * 60, volumes=[300_000.0] * 60)
        mr = MeanReversionExhaustionStrategy()
        bear_ctx = self._build_ctx("TEST", base_df, mr, as_of)
        bear_ctx = DailyStrategyContext(
            **{**bear_ctx.__dict__, "market_context": MarketContext(as_of, "bear_defensive", "Bear", 0.85)}
        )
        orig_rsi, orig_macd = mr.find_rsi_divergence, mr.find_macd_divergence
        try:
            mr.find_rsi_divergence = lambda *a, **kw: (
                True,
                {
                    "v1_idx": 10,
                    "v2_idx": 22,
                    "v1_date": dates[-15],
                    "v2_date": dates[-3],
                    "v1_low": 49.0,
                    "v1_rsi": 18.0,
                    "v2_low": 48.0,
                    "v2_rsi": 36.0,
                    "rsi_spread": 18.0,
                },
            )
            mr.find_macd_divergence = lambda *a, **kw: (False, {})
            dec_bear_rsi = mr.evaluate_setup(bear_ctx)
            self.assertFalse(dec_bear_rsi.matched)
            self.assertIn("BEAR_DEFENSIVE_REQUIRES_MACD_DIV", dec_bear_rsi.rejection_reasons)

            mr.find_macd_divergence = lambda *a, **kw: (
                True,
                {
                    "l1_date": dates[-15],
                    "l2_date": dates[-3],
                    "l1_low": 49.0,
                    "l1_dif": -0.90,
                    "l2_low": 48.0,
                    "l2_dif": -0.50,
                },
            )
            dec_bear_macd = mr.evaluate_setup(bear_ctx)
            self.assertTrue(dec_bear_macd.matched)
        finally:
            mr.find_rsi_divergence, mr.find_macd_divergence = orig_rsi, orig_macd

        # 3. TrendContinuation 默认关闭 pocket_pivot，且要求 MA20 向上与 1.0*ATR14 止损
        tc = TrendContinuationStrategy()
        self.assertFalse(tc.enable_pocket_pivot)
        df_plb = make_pullback_fixture(as_of, n_days=220, close_offset_from_ma20=0.002)
        dec_plb = tc.evaluate_setup(self._build_ctx("PLB", df_plb, tc, as_of))
        self.assertTrue(dec_plb.matched)
        self.assertIn("1.0*ATR14", dec_plb.stop_basis)

        # 4. Breakout 与 Squeeze 止损使用 0.75*ATR14
        df_brk = make_breakout_fixture(as_of, n_days=260)
        dec_brk = MomentumBreakoutStrategy().evaluate_setup(
            self._build_ctx("BRK", df_brk, MomentumBreakoutStrategy(), as_of)
        )
        self.assertTrue(dec_brk.matched)
        self.assertIn("0.75*ATR14", dec_brk.stop_basis)


if __name__ == "__main__":
    unittest.main()
