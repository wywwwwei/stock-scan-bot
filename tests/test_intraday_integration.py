from datetime import date, datetime, timezone
import unittest

from scanner.formatter import format_report_html, format_report_text
from scanner.intraday_trigger import evaluate_intraday_triggers
from scanner.market_regime import MarketRegimeResult
from scanner.models.decision import Evidence, StrategyDecision
from scanner.models.market_context import MarketContext
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.setup import IntradaySnapshot
from scanner.orchestrator import ScanOrchestrator
from strategy.standard.new_high_breakout import MomentumBreakoutStrategy
from strategy.standard.trend_continuation import TrendContinuationStrategy
from tests.fixtures.market_data.generators import FixtureDataSource, make_breakout_fixture


class TestIntradaySeparationAndProductionNotice(unittest.TestCase):
    def _make_setup(self, strategy_id: str, family: str, setup_type: str) -> StrategyDecision:
        return StrategyDecision(
            strategy_id=strategy_id,
            strategy_version="2.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family=family,
            symbol="NVDA",
            as_of_session=date(2026, 12, 11),
            matched=True,
            total_score=82.5,
            entry_reference=100.0,
            invalidation_level=96.0,
            initial_stop=94.5,
            target_price=113.75,
            risk_per_share=5.5,
            stop_basis="Breakout pivot - 0.75*ATR14",
            setup_type=setup_type,
            evidence=(Evidence("breakout_type", "52-Week High", "lookback=250d"),),
        )

    def test_d_minus_1_setup_with_intraday_snapshot_states_and_regime_lock(self):
        """同一 D-1 Setup 搭配不同 D 日分钟状态，D-1 证据不变，缺失/过期/盘前/未完成均返回 not_evaluated，日线拦截绝不复活。"""
        obs = datetime(2026, 12, 14, 15, 30, tzinfo=timezone.utc)
        brk_setup = self._make_setup("momentum_breakout", "momentum_breakout", "52w_high_breakout")
        pullback_setup = self._make_setup("trend_continuation", "trend_continuation", "ma20_pullback")
        strategies = {
            "momentum_breakout": MomentumBreakoutStrategy(),
            "trend_continuation": TrendContinuationStrategy(),
        }
        bull_ctx = MarketContext(
            as_of_session=date(2026, 12, 11),
            regime_id="bull_attack",
            regime_name="顺风多头进攻期",
            confidence=0.95,
        )
        bear_ctx = MarketContext(
            as_of_session=date(2026, 12, 11),
            regime_id="bear_defensive",
            regime_name="弱势破位防守期",
            confidence=0.85,
        )

        # 1. 缺失快照 / 过期快照 / 盘前快照 / 未完成分钟柱 -> not_evaluated
        for snap_map in (
            {},
            {"NVDA": IntradaySnapshot("NVDA", obs, last_price=102.0, vwap=100.5, is_stale=True)},
            {"NVDA": IntradaySnapshot("NVDA", obs, last_price=102.0, vwap=100.5, is_premarket=True)},
            {"NVDA": IntradaySnapshot("NVDA", obs, last_price=102.0, vwap=100.5, is_incomplete_bar=True)},
        ):
            res = evaluate_intraday_triggers(
                [brk_setup],
                strategies,
                snap_map,
                obs,
                STANDARD_EQUITY_PROFILE,
                daily_market_context=bull_ctx,
            )
            self.assertEqual(res[0].trigger_status, "not_evaluated")
            self.assertEqual(res[0].evidence, brk_setup.evidence)

        # 2. 有效分钟突破触发 -> triggered（保留原 D-1 证据）
        valid_snap = IntradaySnapshot(
            symbol="NVDA",
            observed_at=obs,
            last_price=101.5,
            vwap=100.2,
            opening_range_high=101.0,
            cumulative_volume=2_000_000.0,
            avg_same_time_volume=1_000_000.0,
        )
        res_trig = evaluate_intraday_triggers(
            [brk_setup],
            strategies,
            {"NVDA": valid_snap},
            obs,
            STANDARD_EQUITY_PROFILE,
            daily_market_context=bull_ctx,
        )
        self.assertEqual(res_trig[0].trigger_status, "triggered")
        self.assertEqual(res_trig[0].evidence[: len(brk_setup.evidence)], brk_setup.evidence)

        # 3. 盘中跌破失效位 -> invalidated
        inval_snap = IntradaySnapshot(
            symbol="NVDA",
            observed_at=obs,
            last_price=95.5,
            vwap=98.0,
            cumulative_volume=2_000_000.0,
            avg_same_time_volume=1_000_000.0,
        )
        res_inval = evaluate_intraday_triggers(
            [brk_setup],
            strategies,
            {"NVDA": inval_snap},
            obs,
            STANDARD_EQUITY_PROFILE,
            daily_market_context=bull_ctx,
        )
        self.assertEqual(res_inval[0].trigger_status, "invalidated")

        # 4. 基准盘中跌破 VWAP -> 盘中收紧风控，输出 skipped
        weak_bench = IntradaySnapshot(symbol="QQQ", observed_at=obs, last_price=480.0, vwap=495.0)
        res_tight = evaluate_intraday_triggers(
            [brk_setup],
            strategies,
            {"NVDA": valid_snap},
            obs,
            STANDARD_EQUITY_PROFILE,
            daily_market_context=bull_ctx,
            benchmark_intraday=weak_bench,
        )
        self.assertEqual(res_tight[0].trigger_status, "skipped")
        self.assertIn("INTRADAY_RISK_GATE_TIGHTENED", res_tight[0].rejection_reasons)

        # 5. 已被日线 Regime 拦截的策略（bear_defensive 下禁止 breakout / trend）绝不能因盘中强反弹而复活
        res_locked = evaluate_intraday_triggers(
            [brk_setup, pullback_setup],
            strategies,
            {"NVDA": valid_snap},
            obs,
            STANDARD_EQUITY_PROFILE,
            daily_market_context=bear_ctx,
        )
        for dec in res_locked:
            self.assertFalse(dec.matched)
            self.assertEqual(dec.trigger_status, "skipped")
            self.assertTrue(any("DAILY_REGIME_LOCKED" in r for r in dec.rejection_reasons))

    def test_production_intraday_run_without_minute_provider_outputs_d_minus_1_notice(self):
        """未接入分钟源时，生产入口在盘中模式自动锚定 D-1 并在 HTML/Text 报告显式标注仅提供日线观察。"""
        # 美东 2026-12-14 11:00 AM（周一盘中），已完成交易日应为周五 2026-12-11
        intraday_obs_utc = datetime(2026, 12, 14, 16, 0, tzinfo=timezone.utc)
        d_minus_1 = date(2026, 12, 11)
        bull = MarketRegimeResult(
            regime_id="bull_attack",
            regime_name="顺风多头进攻期",
            regime_badge="🚀 多头进攻",
            temperature="72°C",
            bias_color="#10b981",
            tactical_guidance="Bull",
            confidence=0.95,
            as_of_session=d_minus_1,
        )
        ds = FixtureDataSource({"BRK1": make_breakout_fixture(d_minus_1, n_days=260)})
        orch = ScanOrchestrator(
            datasource=ds,
            standard_strategies=[MomentumBreakoutStrategy()],
            skip_market_regime=True,
        )
        rep = orch.run(
            target_stocks=["BRK1"],
            observed_at=intraday_obs_utc,
            mode="intraday",
            market_regime_override=bull,
        )

        self.assertEqual(rep.manifest.mode, "intraday")
        self.assertEqual(rep.manifest.as_of_session, d_minus_1)
        self.assertFalse(rep.intraday_triggers_evaluated)

        html = format_report_html(rep)
        text = format_report_text(rep)
        self.assertIn("当前未接入分钟行情源", html)
        self.assertIn("D-1", html)
        self.assertIn("当前未接入分钟行情源", text)


if __name__ == "__main__":
    unittest.main()
