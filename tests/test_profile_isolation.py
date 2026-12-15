from dataclasses import replace
from datetime import date, datetime, timezone
import unittest

from scanner.config.universe_profiles import (
    MICROCAP_EXPERIMENTAL_CONFIG,
    STANDARD_EQUITY_CONFIG,
)
from scanner.data_contract import ReadOnlyBarView
from scanner.feature_registry import FeatureRegistry
from scanner.formatter import format_report_html
from scanner.market_regime import MarketRegimeResult
from scanner.models.decision import Evidence, StrategyDecision
from scanner.models.profile import (
    MICROCAP_EXPERIMENTAL_PROFILE,
    STANDARD_EQUITY_PROFILE,
)
from scanner.models.setup import DailyStrategyContext, MicrocapRiskSnapshot
from scanner.orchestrator import ScanOrchestrator
from scanner.providers.microcap_risk_data import MicrocapRiskDataProvider
from scanner.ranking import CandidateRanker
from scanner.risk.microcap_gate import MicrocapEligibilityGate
from scanner.strategy_host import StrategyHost
from strategy.microcap.penny_base_ignition import PennyBaseIgnitionStrategy
from strategy.standard.new_high_breakout import MomentumBreakoutStrategy
from tests.fixtures.market_data.generators import (
    FixtureDataSource,
    make_breakout_fixture,
    make_microcap_ignition_fixture,
)


class TestProfileIsolation(unittest.TestCase):
    def test_a14_standard_and_microcap_cannot_mix_in_host_or_ranker(self):
        """A14: StrategyHost 与 CandidateRanker 严格隔离 Profile，跨 Profile 混入必须抛出 ValueError。"""
        with self.assertRaises(ValueError):
            StrategyHost(STANDARD_EQUITY_PROFILE, [PennyBaseIgnitionStrategy()])

        with self.assertRaises(ValueError):
            StrategyHost(MICROCAP_EXPERIMENTAL_PROFILE, [MomentumBreakoutStrategy()])

        as_of = date(2026, 12, 14)
        mc_decision = StrategyDecision(
            strategy_id="penny_base_ignition",
            strategy_version="2.0.0-exp",
            profile_id=MICROCAP_EXPERIMENTAL_PROFILE,
            family="microcap_ignition",
            symbol="PNNY",
            as_of_session=as_of,
            matched=True,
            total_score=88.0,
            entry_reference=1.35,
            invalidation_level=1.22,
            initial_stop=1.20,
            risk_per_share=0.15,
            stop_basis="open",
            evidence=(Evidence("vol_spike", 5.0, "5x"),),
        )
        with self.assertRaises(ValueError):
            CandidateRanker(STANDARD_EQUITY_PROFILE).rank([mc_decision])

    def test_a15_microcap_fail_closed_when_any_risk_field_missing(self):
        """A15: 仙股缺少 spread / float / 公司行动 / 停牌任意强制字段时必须 Fail Closed。"""
        as_of = date(2026, 12, 14)
        df_mc = make_microcap_ignition_fixture(as_of, n_days=70)
        strat = PennyBaseIgnitionStrategy()
        reg = FeatureRegistry(MICROCAP_EXPERIMENTAL_PROFILE)
        feats = reg.compile_required_features([strat.manifest])
        enriched, summary = reg.compute_for_symbol(
            ReadOnlyBarView(df_mc, symbol="PNNY", as_of_session=as_of),
            feats,
        )

        # 1. 缺失 bid_ask_spread_pct -> Gate 与 Strategy 双重拒绝
        incomplete_risk = MicrocapRiskSnapshot(
            symbol="PNNY",
            bid_ask_spread_pct=None,
            free_float=2_000_000.0,
            has_recent_dilution=False,
            has_recent_reverse_split=False,
            is_halted=False,
            upcoming_event=False,
        )
        ok_gate, reasons = MicrocapEligibilityGate().evaluate_symbol("PNNY", incomplete_risk)
        self.assertFalse(ok_gate)
        self.assertTrue(any("FAIL_CLOSED" in r for r in reasons))

        dec_fail = strat.evaluate_setup(
            DailyStrategyContext(
                profile_id=MICROCAP_EXPERIMENTAL_PROFILE,
                symbol="PNNY",
                as_of_session=as_of,
                bars=enriched,
                features=summary,
                microcap_risk=incomplete_risk,
            )
        )
        self.assertFalse(dec_fail.matched)

        # 2. 风险数据完整且合规 -> 成功命中
        complete_risk = MicrocapRiskSnapshot(
            symbol="PNNY",
            bid_ask_spread_pct=0.8,
            free_float=2_500_000.0,
            has_recent_dilution=False,
            has_recent_reverse_split=False,
            is_halted=False,
            upcoming_event=False,
        )
        ok_gate2, _ = MicrocapEligibilityGate().evaluate_symbol("PNNY", complete_risk)
        self.assertTrue(ok_gate2)

        dec_ok = strat.evaluate_setup(
            DailyStrategyContext(
                profile_id=MICROCAP_EXPERIMENTAL_PROFILE,
                symbol="PNNY",
                as_of_session=as_of,
                bars=enriched,
                features=summary,
                microcap_risk=complete_risk,
            )
        )
        self.assertTrue(dec_ok.matched, f"Unexpected reject: {dec_ok.rejection_reasons}")

    def test_microcap_disabled_leaves_standard_requests_and_results_identical(self):
        """M07 / M15 / M26: 关闭 microcap 时不触发任何 microcap 请求，且正常股结果与开启 microcap 时完全一致且不混排。"""
        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)  # 17:00 ET (EOD)
        data = {
            "STD1": make_breakout_fixture(as_of, n_days=260, base_price=60.0),
            "PNNY": make_microcap_ignition_fixture(as_of, n_days=70),
        }

        bull_regime = MarketRegimeResult(
            regime_id="bull_attack",
            regime_name="顺风多头进攻期",
            regime_badge="🚀 多头进攻",
            temperature="75°C",
            bias_color="#10b981",
            tactical_guidance="Bullish",
            confidence=0.95,
            as_of_session=as_of,
        )

        # Run 1: microcap disabled (default)
        ds1 = FixtureDataSource(data)
        mc_prov1 = MicrocapRiskDataProvider(offline_snapshots={})
        orch1 = ScanOrchestrator(
            datasource=ds1,
            standard_strategies=[MomentumBreakoutStrategy()],
            microcap_strategies=[PennyBaseIgnitionStrategy()],
            microcap_risk_provider=mc_prov1,
            standard_profile_config=STANDARD_EQUITY_CONFIG,
            microcap_profile_config=MICROCAP_EXPERIMENTAL_CONFIG,
            skip_market_regime=True,
        )
        rep1 = orch1.run(
            target_stocks=["STD1", "PNNY"],
            observed_at=obs,
            mode="eod",
            market_regime_override=bull_regime,
        )
        self.assertIsNone(rep1.microcap_result)
        self.assertEqual(mc_prov1.requests_used, 0)
        self.assertEqual([c.symbol for c in rep1.standard_candidates], ["STD1"])
        # 确认未为 PNNY 请求 260 日数据
        for _, syms, days in ds1.call_log:
            if days > 5:
                self.assertNotIn("PNNY", syms)

        # Run 2: microcap enabled with complete risk data
        ds2 = FixtureDataSource(data)
        good_risk = {
            "PNNY": MicrocapRiskSnapshot(
                symbol="PNNY",
                bid_ask_spread_pct=0.7,
                free_float=2_000_000.0,
                has_recent_dilution=False,
                has_recent_reverse_split=False,
                is_halted=False,
                upcoming_event=False,
            )
        }
        mc_prov2 = MicrocapRiskDataProvider(offline_snapshots=good_risk)
        orch2 = ScanOrchestrator(
            datasource=ds2,
            standard_strategies=[MomentumBreakoutStrategy()],
            microcap_strategies=[PennyBaseIgnitionStrategy()],
            microcap_risk_provider=mc_prov2,
            standard_profile_config=STANDARD_EQUITY_CONFIG,
            microcap_profile_config=replace(MICROCAP_EXPERIMENTAL_CONFIG, enabled=True),
            skip_market_regime=True,
        )
        rep2 = orch2.run(
            target_stocks=["STD1", "PNNY"],
            observed_at=obs,
            mode="eod",
            market_regime_override=bull_regime,
        )
        # 正常股结果完全不受影响，PNNY 只出现在独立 microcap 实验区
        self.assertEqual([c.symbol for c in rep2.standard_candidates], ["STD1"])
        self.assertEqual([c.symbol for c in rep2.microcap_candidates], ["PNNY"])
        # 确认 microcap 从未请求 260 日历史
        for _, syms, days in ds2.call_log:
            if "PNNY" in syms:
                self.assertLessEqual(days, 85)

        html = format_report_html(rep2)
        self.assertIn("Microcap Experimental Appendix", html)


if __name__ == "__main__":
    unittest.main()
