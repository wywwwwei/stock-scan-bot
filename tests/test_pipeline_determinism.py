from datetime import date, datetime, timezone
import random
import unittest
from unittest.mock import patch

from scanner.ai_advisor import build_system_prompt, format_context_for_ai, generate_ai_advice
from scanner.formatter import format_report_html, format_report_text
from scanner.market_regime import MarketRegimeResult
from scanner.models.decision import Evidence, StrategyDecision
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.run_manifest import RequestBudget
from scanner.orchestrator import ScanOrchestrator
from scanner.ranking import CandidateRanker
from scanner.request_planner import RequestPlanner
from strategy.standard.ttm_squeeze import VolatilityExpansionStrategy
from tests.fixtures.market_data.generators import (
    FixtureDataSource,
    make_breakout_fixture,
    make_squeeze_fixture,
)


class TestPipelineDeterminismAndInvariants(unittest.TestCase):
    def test_a06_request_planner_skips_260d_when_no_strategy_declares_long_features(self):
        """A06: 若只启用 60 日策略（如 VolatilityExpansionStrategy，未声明 MA200），绝不触发 260 日请求。"""
        plan = RequestPlanner().compile_profile_plan(
            STANDARD_EQUITY_PROFILE,
            [VolatilityExpansionStrategy().manifest],
        )
        self.assertIsNone(plan.stage_c_days)
        self.assertFalse(plan.needs_fundamentals)

        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)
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
        ds = FixtureDataSource({"SQZ1": make_squeeze_fixture(as_of, n_days=65)})
        orch = ScanOrchestrator(
            datasource=ds,
            standard_strategies=[VolatilityExpansionStrategy()],
            skip_market_regime=True,
        )
        rep = orch.run(
            target_stocks=["SQZ1"],
            observed_at=obs,
            mode="eod",
            market_regime_override=bull_regime,
        )
        self.assertEqual([c.symbol for c in rep.standard_candidates], ["SQZ1"])
        for _, _, days in ds.call_log:
            self.assertLessEqual(days, 70)

    def test_a07_a08_fallback_budget_stops_storm_and_reports_incomplete_not_zero_hits(self):
        """A07 / A08: 整批超时或 fallback 超预算后停止并标记 partial=True，报告显式提示 INCOMPLETE 而不伪装成完整 0 命中。"""
        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)
        data = {f"SYM{i}": make_breakout_fixture(as_of, n_days=90) for i in range(6)}

        # 模拟整批超时，且请求预算极小
        budget = RequestBudget(max_batch_requests=2, max_fallback_requests=1)
        ds = FixtureDataSource(
            data,
            budget=budget,
            timeout_batch_indices={1, 2, 3},
        )
        orch = ScanOrchestrator(
            datasource=ds,
            standard_strategies=[VolatilityExpansionStrategy()],
            budget=budget,
            skip_market_regime=True,
        )
        rep = orch.run(target_stocks=list(data.keys()), observed_at=obs, mode="eod")
        self.assertTrue(rep.is_partial)
        self.assertLessEqual(ds.fallback_requests_used, budget.max_fallback_requests)

        html = format_report_html(rep)
        text = format_report_text(rep)
        self.assertIn("INCOMPLETE / PARTIAL SCAN WARNING", html)
        self.assertIn("INCOMPLETE / PARTIAL SCAN", text)

    def test_a09_candidate_ranking_independent_of_thread_completion_order(self):
        """A09 / B10: 随机打乱 Decision 到达顺序（模拟并发线程完成顺序），Top N 与顺序必须 100% 一致。"""
        as_of = date(2026, 12, 14)
        base_decisions = [
            StrategyDecision(
                strategy_id="momentum_breakout",
                strategy_version="2.0.0",
                profile_id=STANDARD_EQUITY_PROFILE,
                family="momentum_breakout",
                symbol=sym,
                as_of_session=as_of,
                matched=True,
                total_score=score,
                entry_reference=100.0,
                invalidation_level=95.0,
                initial_stop=94.0,
                risk_per_share=6.0,
                stop_basis="pivot",
                evidence=(Evidence("score", score, "ok"),),
            )
            for sym, score in [
                ("NVDA", 85.0),
                ("AAPL", 85.0),  # 同分按 symbol ASC 排在 NVDA 前
                ("MSFT", 92.0),
                ("META", 77.5),
                ("GOOGL", 88.0),
            ]
        ]

        ranker = CandidateRanker(STANDARD_EQUITY_PROFILE, top_n=5)
        baseline = [c.symbol for c in ranker.rank(base_decisions)]
        self.assertEqual(baseline, ["MSFT", "GOOGL", "AAPL", "NVDA", "META"])

        rng = random.Random(123)
        for _ in range(20):
            shuffled = list(base_decisions)
            rng.shuffle(shuffled)
            got = [c.symbol for c in ranker.rank(shuffled)]
            self.assertEqual(got, baseline)

    def test_a10_and_b11_ai_does_not_own_ranking_and_prompt_forbids_fabricating_yields(self):
        """A10 / B11: 关闭 AI 不改变候选与排序；Prompt 明确禁止在只有债券 ETF 价格时编造收益率买入锚点。"""
        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)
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
        ds = FixtureDataSource({"SQZ1": make_squeeze_fixture(as_of, n_days=65)})
        orch = ScanOrchestrator(
            datasource=ds,
            standard_strategies=[VolatilityExpansionStrategy()],
            skip_market_regime=True,
        )
        rep = orch.run(
            target_stocks=["SQZ1"],
            observed_at=obs,
            mode="eod",
            market_regime_override=bull_regime,
        )

        with patch("scanner.ai_advisor.AI_ENABLED", False):
            adv = generate_ai_advice(rep.standard_candidates, market_regime=None)
            self.assertIsNone(adv)

        # 候选与分数完全不变
        self.assertEqual(len(rep.standard_candidates), 1)
        self.assertEqual(rep.standard_candidates[0].symbol, "SQZ1")

        # 验证 Prompt 边界与确定性上下文 (B11)
        prompt = build_system_prompt()
        self.assertIn("数据不足", prompt)
        self.assertIn("绝不允许编造具体收益率", prompt)
        ctx1 = format_context_for_ai(rep.standard_candidates)
        ctx2 = format_context_for_ai(rep.standard_candidates)
        self.assertEqual(ctx1, ctx2)


if __name__ == "__main__":
    unittest.main()
