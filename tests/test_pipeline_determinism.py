from datetime import date, datetime, timezone
import random
import unittest
from unittest.mock import patch

from scanner.ai_advisor import (
    AIAdvisorResult,
    _markdown_to_html,
    build_system_prompt,
    format_context_for_ai,
    generate_ai_advice,
)
from scanner.formatter import format_report_html, format_report_text
from scanner.market_regime import IndexSnapshot, MarketRegimeResult, format_conflict_reason_cn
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
    def test_request_planner_skips_260d_when_no_strategy_declares_long_features(self):
        """若只启用 60 日策略（如 VolatilityExpansionStrategy，未声明 MA200），绝不触发 260 日请求。"""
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

    def test_fallback_budget_stops_storm_and_reports_incomplete_not_zero_hits(self):
        """整批超时或 fallback 超预算后停止并标记 partial=True，报告显式提示 INCOMPLETE 而不伪装成完整 0 命中。"""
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
        self.assertTrue(rep.is_failed)
        self.assertEqual(rep.run_status, "failed")
        self.assertLessEqual(ds.fallback_requests_used, budget.max_fallback_requests)

        html = format_report_html(rep)
        text = format_report_text(rep)
        self.assertIn("SCAN FAILED", html)
        self.assertIn("SCAN FAILED", text)
        self.assertNotIn("无通过全部活跃策略与大盘风控门禁", html)

    def test_candidate_ranking_independent_of_thread_completion_order(self):
        """随机打乱 Decision 到达顺序（模拟并发线程完成顺序），Top N 与顺序必须 100% 一致。"""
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

    def test_ai_does_not_own_ranking_and_prompt_forbids_fabricating_yields(self):
        """关闭 AI 不改变候选与排序；Prompt 明确禁止在只有债券 ETF 价格时编造收益率买入锚点。"""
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

        # 验证 Prompt 边界与确定性上下文
        prompt = build_system_prompt()
        self.assertIn("数据不足", prompt)
        self.assertIn("绝不允许编造具体收益率", prompt)
        ctx1 = format_context_for_ai(rep.standard_candidates)
        ctx2 = format_context_for_ai(rep.standard_candidates)
        self.assertEqual(ctx1, ctx2)

    def test_html_email_rendering_tables_and_human_readable_labels(self):
        """AI Markdown 表格必须转为标准 HTML <table>，且邮件正文不泄露 raw snake_case 内部标识。"""
        md = (
            "### 3. ⭐【确定性排名 Top 候选结构解读】\n\n"
            "| 排名 | 标的 | 评分 | 参考入场 | 止损依据 |\n"
            "|---|---|---|---|---|\n"
            "| 1 | **WRLD** | 48.5 | $127.81 | 低点 - 0.5*ATR14 与 0.5*ATR14 缓冲 |\n"
            "| 2 | **STRA** | 45.5 | $51.50 | 双底低点 |\n\n"
            "> 提示：严格遵守止损纪律。\n\n"
            "---\n"
            "1. 控制仓位\n"
            "2. 严守风控\n"
        )
        rendered = _markdown_to_html(md)
        self.assertIn("<table", rendered)
        self.assertIn("<thead>", rendered)
        self.assertIn("<tbody>", rendered)
        self.assertIn("<th", rendered)
        self.assertIn("<td", rendered)
        self.assertIn("WRLD", rendered)
        self.assertIn("0.5*ATR14", rendered)
        self.assertNotIn("<p style=\"margin:4px 0 6px 0;line-height:1.6;color:#374151;\">| 1", rendered)
        self.assertNotIn("<p><h4", rendered)
        self.assertIn("<blockquote", rendered)
        self.assertIn("<hr", rendered)
        self.assertIn("<ol", rendered)

        # 验证冲突原因中文翻译与报告 HTML 不暴露 auto_adjusted / QQQ=pullback_accumulation
        cn_conflict = format_conflict_reason_cn(
            "QQQ_SPY_DIVERGENCE:QQQ=pullback_accumulation,SPY=bear_defensive"
        )
        self.assertIn("逆风蓄力期", cn_conflict)
        self.assertIn("弱势防守期", cn_conflict)
        self.assertNotIn("pullback_accumulation", cn_conflict)

        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)
        cgb_snap = IndexSnapshot(
            symbol="511090.SS",
            close=123.90,
            change_1d_pct=-0.03,
            change_5d_pct=1.72,
            ma20=121.80,
            ma50=120.50,
            dist_ma20_pct=1.74,
            dist_ma50_pct=2.82,
            rsi14=69.9,
            is_above_ma20=True,
            is_above_ma50=True,
        )
        regime = MarketRegimeResult(
            regime_id="bull_attack",
            regime_name="顺风多头进攻期",
            regime_badge="🚀 多头进攻",
            temperature="75°C",
            bias_color="#10b981",
            tactical_guidance="Bullish",
            confidence=0.80,
            conflict_reasons=("QQQ_SPY_DIVERGENCE:QQQ=pullback_accumulation,SPY=bear_defensive",),
            cgb_30y=cgb_snap,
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
            market_regime_override=regime,
        )
        html_out = format_report_html(rep, ai_advice=AIAdvisorResult(content=md))
        self.assertNotIn("auto_adjusted", html_out)
        self.assertNotIn("QQQ=pullback_accumulation", html_out)
        self.assertNotIn("QQQ_SPY_DIVERGENCE", html_out)
        self.assertIn("前复权", html_out)
        self.assertIn("¥123.90", html_out)
        self.assertIn("<table", html_out)

    def test_concurrent_batch_strict_symbol_attribution_and_coverage_states(self):
        """并发交错批次归属不串；漏 1/10 报告 partial；10/10 过期报告 failed；全有效被业务淘汰报告 complete。"""
        import threading
        from scanner.datasource import YahooFinanceDataSource
        from tests.fixtures.market_data.generators import make_ohlcv_df, trading_dates_ending_at

        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)
        fresh_dates = trading_dates_ending_at(as_of, 10)
        stale_dates = trading_dates_ending_at(date(2026, 12, 11), 10)

        # 1. 两个并发批次使用屏障强行交错，同时在单批返回中掺入他批标的，验证严格请求归属过滤
        barrier = threading.Barrier(2, timeout=3.0)

        class _InterleavedDS(YahooFinanceDataSource):
            def _raw_download_batch(self, tickers, days, timeout_sec, deadline=None):
                tset = list(tickers)
                try:
                    barrier.wait()
                except Exception:
                    pass
                out = {
                    s: make_ohlcv_df(fresh_dates, [30.0] * 10)
                    for s in tset
                }
                # 故意混入非本批标的，检验归属隔离
                out["FOREIGN_LEAK"] = make_ohlcv_df(fresh_dates, [99.0] * 10)
                return out, None

        ds_inter = _InterleavedDS(max_calls_per_sec=100, max_batch_concurrency=2)
        res_map, errs, part = ds_inter.fetch_histories_governed(
            ["AAA", "AAB", "BBB", "BBC"],
            days=5,
            batch_size=2,
            allow_fallback=False,
        )
        self.assertFalse(part)
        self.assertEqual(set(res_map.keys()), {"AAA", "AAB", "BBB", "BBC"})
        self.assertNotIn("FOREIGN_LEAK", res_map)

        # 2. 10 只标的中 1 只缺失且回退为空 -> partial，分母 10
        ten_syms = [f"P{i:02d}" for i in range(10)]
        nine_data = {s: make_ohlcv_df(fresh_dates, [25.0] * 10, volumes=[200_000.0] * 10) for s in ten_syms[:-1]}
        rep_partial = ScanOrchestrator(
            datasource=FixtureDataSource(nine_data),
            standard_strategies=[VolatilityExpansionStrategy()],
            skip_market_regime=True,
        ).run(target_stocks=ten_syms, observed_at=obs, mode="eod")
        self.assertEqual(rep_partial.run_status, "partial")
        self.assertEqual(rep_partial.common_coverage.expected, 10)
        self.assertEqual(rep_partial.common_coverage.valid, 9)
        self.assertIn("INCOMPLETE / PARTIAL SCAN WARNING", format_report_html(rep_partial))

        # 3. 10/10 过期 -> failed，不输出正常零命中文案
        stale_data = {s: make_ohlcv_df(stale_dates, [25.0] * 10, volumes=[200_000.0] * 10) for s in ten_syms}
        rep_failed = ScanOrchestrator(
            datasource=FixtureDataSource(stale_data),
            standard_strategies=[VolatilityExpansionStrategy()],
            skip_market_regime=True,
        ).run(target_stocks=ten_syms, observed_at=obs, mode="eod")
        self.assertEqual(rep_failed.run_status, "failed")
        self.assertTrue(rep_failed.is_failed)
        html_failed = format_report_html(rep_failed)
        self.assertIn("SCAN FAILED", html_failed)
        self.assertNotIn("无通过全部活跃策略与大盘风控门禁", html_failed)

        # 4. 10/10 有效但全部不满足高价/放量业务条件 -> complete 零候选
        all_ok_flat = {
            s: make_ohlcv_df(trading_dates_ending_at(as_of, 70), [25.0] * 70, volumes=[200_000.0] * 70)
            for s in ten_syms
        }
        rep_complete = ScanOrchestrator(
            datasource=FixtureDataSource(all_ok_flat),
            standard_strategies=[VolatilityExpansionStrategy()],
            skip_market_regime=True,
        ).run(target_stocks=ten_syms, observed_at=obs, mode="eod")
        self.assertEqual(rep_complete.run_status, "complete")
        self.assertFalse(rep_complete.is_partial)
        self.assertEqual(rep_complete.standard_candidates, ())
        self.assertIn("无通过全部活跃策略与大盘风控门禁", format_report_html(rep_complete))

    def test_fixed_strategy_window_isolation_and_pregate_fidelity(self):
        """短策略单跑/并跑/Stage C 超时结果完全一致；成熟股 ADV20 低但 ADV50 达标不被预筛误杀且缺长窗不伪装 ATH。"""
        from scanner.market_regime import IndexSnapshot, MarketRegimeResult
        from strategy.standard.new_high_breakout import MomentumBreakoutStrategy
        from tests.fixtures.market_data.generators import make_ohlcv_df, trading_dates_ending_at

        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)
        qqq_snap = IndexSnapshot(
            symbol="QQQ",
            close=500.0,
            change_1d_pct=0.5,
            change_5d_pct=2.0,
            ma20=490.0,
            ma50=480.0,
            dist_ma20_pct=2.0,
            dist_ma50_pct=4.1,
            rsi14=60.0,
            is_above_ma20=True,
            is_above_ma50=True,
            return_60d=0.05,
            return_120d=0.12,
            return_250d=0.25,
            as_of_date=as_of,
            window_start_dates={
                "60d": trading_dates_ending_at(as_of, 61)[0],
                "120d": trading_dates_ending_at(as_of, 121)[0],
                "250d": trading_dates_ending_at(as_of, 251)[0],
            },
        )
        bull_regime = MarketRegimeResult(
            regime_id="bull_attack",
            regime_name="顺风多头进攻期",
            regime_badge="🚀 多头进攻",
            temperature="72°C",
            bias_color="#10b981",
            tactical_guidance="Bull",
            confidence=0.95,
            qqq=qqq_snap,
            spy=qqq_snap,
            as_of_session=as_of,
        )

        # A. 同一 265 日 TTM 标的分别在：(1) 仅 TTM、(2) TTM + Momentum、(3) TTM + Momentum 且 Stage C 超时 下运行
        sqz_265 = make_squeeze_fixture(as_of, n_days=265)
        rep_solo = ScanOrchestrator(
            datasource=FixtureDataSource({"SQZ": sqz_265}),
            standard_strategies=[VolatilityExpansionStrategy()],
            skip_market_regime=True,
        ).run(target_stocks=["SQZ"], observed_at=obs, mode="eod", market_regime_override=bull_regime)

        rep_combo = ScanOrchestrator(
            datasource=FixtureDataSource({"SQZ": sqz_265}),
            standard_strategies=[VolatilityExpansionStrategy(), MomentumBreakoutStrategy()],
            skip_market_regime=True,
        ).run(target_stocks=["SQZ"], observed_at=obs, mode="eod", market_regime_override=bull_regime)

        class _StageCFailDS(FixtureDataSource):
            def _raw_download_batch(self, tickers, days, timeout_sec, deadline=None):
                if days > 100:
                    return {}, TimeoutError("forced stage C timeout")
                return super()._raw_download_batch(tickers, days, timeout_sec, deadline=deadline)

            def _raw_download_single(self, symbol, days, timeout_sec, deadline=None):
                if days > 100:
                    return None, TimeoutError("forced stage C single timeout")
                return super()._raw_download_single(symbol, days, timeout_sec, deadline=deadline)

        rep_c_timeout = ScanOrchestrator(
            datasource=_StageCFailDS({"SQZ": sqz_265}),
            standard_strategies=[VolatilityExpansionStrategy(), MomentumBreakoutStrategy()],
            skip_market_regime=True,
        ).run(target_stocks=["SQZ"], observed_at=obs, mode="eod", market_regime_override=bull_regime)

        ttm_solo = [d for d in rep_solo.standard_result.all_matched_decisions if d.strategy_id == "volatility_expansion"][0]
        ttm_combo = [d for d in rep_combo.standard_result.all_matched_decisions if d.strategy_id == "volatility_expansion"][0]
        ttm_timeout = [d for d in rep_c_timeout.standard_result.all_matched_decisions if d.strategy_id == "volatility_expansion"][0]
        self.assertEqual(ttm_solo.total_score, ttm_combo.total_score)
        self.assertEqual(ttm_solo.total_score, ttm_timeout.total_score)
        self.assertEqual(ttm_solo.score_components, ttm_combo.score_components)
        self.assertEqual(ttm_solo.score_components, ttm_timeout.score_components)
        self.assertEqual(ttm_solo.initial_stop, ttm_combo.initial_stop)
        self.assertEqual(ttm_solo.evidence, ttm_combo.evidence)

        # B. 265 根成熟股：前 244 根量 1,000,000、随后 20 根量 100,000 (ADV20=$2M, ADV50=$12.8M)、末日收盘 21 量 1,000,000
        dates_265 = trading_dates_ending_at(as_of, 265)
        opens = [19.9] * 264 + [20.2]
        highs = [20.2] * 264 + [21.1]
        lows = [19.8] * 264 + [20.0]
        closes = [20.0] * 264 + [21.0]
        vols = [1_000_000.0] * 244 + [100_000.0] * 20 + [1_000_000.0]
        df_brk_clean = make_ohlcv_df(dates_265, closes, opens=opens, highs=highs, lows=lows, volumes=vols)

        rep_brk_ok = ScanOrchestrator(
            datasource=FixtureDataSource({"MATURE": df_brk_clean}),
            standard_strategies=[MomentumBreakoutStrategy()],
            skip_market_regime=True,
        ).run(target_stocks=["MATURE"], observed_at=obs, mode="eod", market_regime_override=bull_regime)
        self.assertEqual([c.symbol for c in rep_brk_ok.standard_candidates], ["MATURE"])
        self.assertEqual(rep_brk_ok.standard_candidates[0].primary_setup_type, "52w_high_breakout")

        # 倒数第 101 根插入 $30 历史高点 -> 生产分阶段流水线必须拉取长窗并拒绝 NOT_NEW_HIGH，不得伪装 ATH
        opens_hi = list(opens)
        highs_hi = list(highs)
        lows_hi = list(lows)
        closes_hi = list(closes)
        opens_hi[-101], highs_hi[-101], lows_hi[-101], closes_hi[-101] = 28.0, 30.0, 27.0, 29.0
        df_old_high = make_ohlcv_df(dates_265, closes_hi, opens=opens_hi, highs=highs_hi, lows=lows_hi, volumes=vols)

        rep_old_high = ScanOrchestrator(
            datasource=FixtureDataSource({"MATURE": df_old_high}),
            standard_strategies=[MomentumBreakoutStrategy()],
            skip_market_regime=True,
        ).run(target_stocks=["MATURE"], observed_at=obs, mode="eod", market_regime_override=bull_regime)
        self.assertEqual(rep_old_high.standard_candidates, ())

        # Stage C 强制失败 -> 成熟股缺长窗不得伪装 ath_young_breakout
        rep_unverified = ScanOrchestrator(
            datasource=_StageCFailDS({"MATURE": df_brk_clean}),
            standard_strategies=[MomentumBreakoutStrategy()],
            skip_market_regime=True,
        ).run(target_stocks=["MATURE"], observed_at=obs, mode="eod", market_regime_override=bull_regime)
        self.assertEqual(rep_unverified.standard_candidates, ())

        # 真实 90 根次新股（Stage C 正常返回全部 90 根）-> 合法命中 ath_young_breakout 且 history_quality='partial'
        dates_90 = trading_dates_ending_at(as_of, 90)
        df_ipo = make_ohlcv_df(
            dates_90,
            [20.0] * 89 + [21.0],
            opens=[19.9] * 89 + [20.2],
            highs=[20.2] * 89 + [21.1],
            lows=[19.8] * 89 + [20.0],
            volumes=[1_000_000.0] * 89 + [2_000_000.0],
        )
        rep_ipo = ScanOrchestrator(
            datasource=FixtureDataSource({"NEWIPO": df_ipo}),
            standard_strategies=[MomentumBreakoutStrategy()],
            skip_market_regime=True,
        ).run(target_stocks=["NEWIPO"], observed_at=obs, mode="eod", market_regime_override=bull_regime)
        self.assertEqual([c.symbol for c in rep_ipo.standard_candidates], ["NEWIPO"])
        self.assertEqual(rep_ipo.standard_candidates[0].primary_setup_type, "ath_young_breakout")
        self.assertEqual(rep_ipo.standard_candidates[0].history_quality, "partial")

    def test_ranker_tie_stability_and_cross_family_bonus_toggle(self):
        """同分标的按确定性字典序稳定排序，且关闭跨族加分时名次变化可精确复算。"""
        as_of = date(2026, 12, 14)
        ev = (Evidence("metric", 1.0, "ok"),)
        d_a1 = StrategyDecision(
            strategy_id="momentum_breakout",
            strategy_version="2.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="momentum_breakout",
            symbol="BETA",
            as_of_session=as_of,
            matched=True,
            total_score=78.0,
            entry_reference=50.0,
            invalidation_level=47.0,
            initial_stop=46.0,
            risk_per_share=4.0,
            evidence=ev,
        )
        d_a2 = StrategyDecision(
            strategy_id="volatility_expansion",
            strategy_version="2.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="volatility_expansion",
            symbol="BETA",
            as_of_session=as_of,
            matched=True,
            total_score=72.0,
            entry_reference=50.0,
            invalidation_level=47.0,
            initial_stop=46.0,
            risk_per_share=4.0,
            evidence=ev,
        )
        d_b = StrategyDecision(
            strategy_id="trend_continuation",
            strategy_version="2.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="trend_continuation",
            symbol="ALFA",
            as_of_session=as_of,
            matched=True,
            total_score=80.0,
            entry_reference=60.0,
            invalidation_level=57.0,
            initial_stop=56.0,
            risk_per_share=4.0,
            evidence=ev,
        )
        d_c = StrategyDecision(
            strategy_id="trend_continuation",
            strategy_version="2.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="trend_continuation",
            symbol="CHARLIE",
            as_of_session=as_of,
            matched=True,
            total_score=80.0,
            entry_reference=60.0,
            invalidation_level=57.0,
            initial_stop=56.0,
            risk_per_share=4.0,
            evidence=ev,
        )

        # 开启跨族加分：BETA = 78 + 5 = 83 > ALFA(80) == CHARLIE(80)
        r_with = CandidateRanker(STANDARD_EQUITY_PROFILE, enable_cross_family_bonus=True)
        out1 = r_with.rank([d_c, d_a2, d_b, d_a1])
        out2 = r_with.rank([d_a1, d_b, d_a2, d_c])
        self.assertEqual([c.symbol for c in out1], ["BETA", "ALFA", "CHARLIE"])
        self.assertEqual([c.symbol for c in out2], ["BETA", "ALFA", "CHARLIE"])
        self.assertEqual(out1[0].total_score, 83.0)

        # 关闭跨族加分：ALFA(80) == CHARLIE(80) > BETA(78)
        r_no = CandidateRanker(STANDARD_EQUITY_PROFILE, enable_cross_family_bonus=False)
        out_no = r_no.rank([d_c, d_a2, d_b, d_a1])
        self.assertEqual([c.symbol for c in out_no], ["ALFA", "CHARLIE", "BETA"])
        self.assertEqual(out_no[2].total_score, 78.0)


if __name__ == "__main__":
    unittest.main()
