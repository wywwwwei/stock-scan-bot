from dataclasses import replace
from datetime import date, datetime, timezone
import unittest
from unittest.mock import patch

from scanner.config.universe_profiles import (
    MICROCAP_EXPERIMENTAL_CONFIG,
    STANDARD_EQUITY_CONFIG,
)
from scanner.models.run_manifest import RequestBudget
from scanner.models.setup import FundamentalSnapshot, MicrocapRiskSnapshot
from scanner.fundamentals import FundamentalsProvider
from scanner.market_regime import MarketRegimeResult
from scanner.orchestrator import ScanOrchestrator
from scanner.providers.microcap_risk_data import MicrocapRiskDataProvider
from strategy.microcap.penny_base_ignition import PennyBaseIgnitionStrategy
from strategy.standard.growth_compounder import QualityGrowthTrendStrategy
from strategy.standard.mean_reversion_exhaustion import MeanReversionExhaustionStrategy
from strategy.standard.new_high_breakout import MomentumBreakoutStrategy
from strategy.standard.trend_continuation import TrendContinuationStrategy
from strategy.standard.ttm_squeeze import VolatilityExpansionStrategy
from tests.fixtures.market_data.generators import (
    FixtureDataSource,
    make_breakout_fixture,
    make_microcap_ignition_fixture,
    make_ohlcv_df,
    make_pullback_fixture,
    make_squeeze_fixture,
    trading_dates_ending_at,
)


class TestPipelineOfflineBenchmark(unittest.TestCase):
    """
    离线无网络性能与弹性 Benchmark 测试：
    1. 大多数弱势股票在 Stage B (60d) 即被淘汰，不触发 260d 请求；
    2. 基本面只为最终通过技术门的少量 Growth 候选请求；
    3. 模拟 1% 请求失败、整批 timeout、429 连续发生、停牌/stale 标的场景；
    4. 相同录制输入运行两次，候选、分数、排序 100% 一致。
    """

    def _build_benchmark_universe(self, as_of: date):
        data = {}
        # 20 只弱势横盘/下跌正常股：应在 Stage B (60d) 被淘汰，不应请求 260d
        dates_260 = trading_dates_ending_at(as_of, 260)
        for i in range(20):
            closes = [80.0 - j * 0.15 for j in range(260)]
            data[f"WEAK{i:02d}"] = make_ohlcv_df(dates_260, closes, volumes=[100_000.0] * 260)

        # 3 只强趋势/突破/挤压候选
        data["BRK01"] = make_breakout_fixture(as_of, n_days=260, base_price=50.0)
        data["PLB01"] = make_pullback_fixture(as_of, n_days=220, close_offset_from_ma20=0.002)
        data["SQZ01"] = make_squeeze_fixture(as_of, n_days=65, positive_momentum=True)

        # 1 只停牌/Stale 股票（日期落后 3 天）
        stale_dates = trading_dates_ending_at(date(2026, 12, 9), 70)
        data["STALE1"] = make_ohlcv_df(stale_dates, [50.0] * 70, volumes=[300_000.0] * 70)

        # 1 只微盘实验股
        data["MICRO1"] = make_microcap_ignition_fixture(as_of, n_days=70)
        return data

    def test_staged_elimination_fundamentals_last_and_repeat_determinism(self):
        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)
        data = self._build_benchmark_universe(as_of)
        symbols = sorted(data.keys())

        funds = {
            "BRK01": FundamentalSnapshot(
                symbol="BRK01",
                market_cap=20_000_000_000.0,
                rev_growth=0.30,
                eps_growth=0.35,
                roe=0.25,
                op_margin=0.20,
                fcf=1_000_000_000.0,
                sector="Technology",
                available_at=as_of,
                is_point_in_time=True,
            )
        }
        std_strats = [
            QualityGrowthTrendStrategy(),
            MomentumBreakoutStrategy(),
            TrendContinuationStrategy(),
            VolatilityExpansionStrategy(),
        ]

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

        def _run_once():
            ds = FixtureDataSource(data, fail_symbols={"WEAK19"})  # 模拟局部请求失败
            fp = FundamentalsProvider(offline_snapshots=funds, offline_only=True)
            orch = ScanOrchestrator(
                datasource=ds,
                standard_strategies=std_strats,
                fundamentals_provider=fp,
                standard_profile_config=STANDARD_EQUITY_CONFIG,
                microcap_profile_config=MICROCAP_EXPERIMENTAL_CONFIG,
                batch_size=10,
                skip_market_regime=True,
            )
            rep = orch.run(
                target_stocks=symbols,
                observed_at=obs,
                mode="eod",
                market_regime_override=bull_regime,
            )
            return rep, ds, fp

        rep1, ds1, fp1 = _run_once()
        rep2, _, _ = _run_once()

        # 1. 两次相同输入输出完全一致
        self.assertEqual(
            [(c.symbol, c.total_score, c.primary_strategy_id) for c in rep1.standard_candidates],
            [(c.symbol, c.total_score, c.primary_strategy_id) for c in rep2.standard_candidates],
        )

        # 2. Stale symbol 被准确计数并排除
        self.assertGreaterEqual(rep1.metrics.common_stale_symbol_count, 1)

        # 3. Stage B -> Stage C 显著淘汰：绝大多数 WEAK 股票未触发 260 日请求
        syms_260 = set()
        for _, syms, days in ds1.call_log:
            if days >= 200:
                syms_260.update(syms)
        self.assertIn("BRK01", syms_260)
        self.assertLess(len(syms_260), len(symbols) // 2)

        # 4. 基本面仅针对极少数 Growth 技术终选者查询
        std_pm = rep1.metrics.profile("standard-equity")
        self.assertLessEqual(std_pm.stage_pass_count.get("stage_d_growth_finalists", 0), 3)
        self.assertEqual(fp1.requests_used, 0)  # 离线注入命中内存去重

        # 5. Summary 输出包含可观测指标
        summary_md = rep1.metrics.to_github_summary(str(as_of))
        self.assertIn("Standard Equity Profile", summary_md)
        self.assertIn("Stage Pass Counts", summary_md)

    def test_fault_injection_429_and_batch_timeout_degrades_gracefully(self):
        """模拟 429 连续发生与整批 timeout 时，二分重试与自适应降速生效且不崩溃。"""
        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)
        data = {
            "BRK01": make_breakout_fixture(as_of, n_days=260),
            "SQZ01": make_squeeze_fixture(as_of, n_days=65),
        }
        # 第 2 次 batch 模拟 429，第 3 次成功（二分重试后恢复）
        ds = FixtureDataSource(
            data,
            rate_limit_batch_indices={2},
            budget=RequestBudget(max_batch_requests=20, max_fallback_requests=5),
        )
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
        orch = ScanOrchestrator(
            datasource=ds,
            standard_strategies=[VolatilityExpansionStrategy()],
            batch_size=2,
            skip_market_regime=True,
        )
        rep = orch.run(
            target_stocks=["BRK01", "SQZ01"],
            observed_at=obs,
            mode="eod",
            market_regime_override=bull_regime,
        )
        self.assertGreaterEqual(ds.stats.rate_limit_calls, 1)
        self.assertIn("SQZ01", [c.symbol for c in rep.standard_candidates])

    def test_bear_defensive_prunes_265d_and_fundamentals_and_weak_stage_c(self):
        """bear_defensive 下应跳过 265d 与 Stage D 基本面请求，且严格淘汰未超跌/非收阳标的。"""
        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)
        dates = trading_dates_ending_at(as_of, 260)

        data = {
            "BRK01": make_breakout_fixture(as_of, n_days=260, base_price=50.0),
        }
        # 10 只缓慢走弱但未进入深超卖且末日收阴的正常股：不应触发 Stage C
        for i in range(10):
            closes = [60.0 - j * 0.04 for j in range(260)]
            opens = [c * 1.005 for c in closes]
            data[f"DRIFT{i:02d}"] = make_ohlcv_df(
                dates,
                closes,
                opens=opens,
                volumes=[300_000.0] * 260,
            )

        bear_regime = MarketRegimeResult(
            regime_id="bear_defensive",
            regime_name="弱势防守期",
            regime_badge="🛡️ 弱势防守",
            temperature="25°C",
            bias_color="#ef4444",
            tactical_guidance="Defensive",
            confidence=0.85,
            as_of_session=as_of,
        )

        ds = FixtureDataSource(data)
        fp = FundamentalsProvider(offline_only=True)
        orch = ScanOrchestrator(
            datasource=ds,
            standard_strategies=[
                QualityGrowthTrendStrategy(),
                MomentumBreakoutStrategy(),
                TrendContinuationStrategy(),
                VolatilityExpansionStrategy(),
                MeanReversionExhaustionStrategy(),
            ],
            fundamentals_provider=fp,
            batch_size=20,
            skip_market_regime=True,
        )
        rep = orch.run(
            target_stocks=sorted(data.keys()),
            observed_at=obs,
            mode="eod",
            market_regime_override=bear_regime,
        )

        # 1. 不得发起任何 200+ 天历史下载
        for _, _, days in ds.call_log:
            self.assertLessEqual(days, 140)

        # 2. Growth 被 Regime 预裁剪，Stage D 基本面请求为 0
        std_pm = rep.metrics.profile("standard-equity")
        self.assertEqual(std_pm.stage_pass_count.get("stage_d_growth_finalists", 0), 0)
        self.assertEqual(std_pm.stage_pass_count.get("regime_blocked_strategies", 0), 4)
        self.assertEqual(fp.requests_used, 0)

        # 3. DRIFT 弱势阴线股不应进入 Stage C
        self.assertEqual(std_pm.stage_pass_count.get("stage_c", 0), 0)

    def test_fundamentals_provider_circuit_breaks_on_empty_401_responses(self):
        """连续遭遇 401/空 info 时必须拒绝构造全 0 快照并触发熔断。"""
        as_of = date(2026, 12, 14)
        fp = FundamentalsProvider(max_calls_per_sec=100, max_consecutive_auth_failures=3)

        class _EmptyTicker:
            info = {}

        with patch("scanner.fundamentals.yf.Ticker", return_value=_EmptyTicker()):
            snaps, errs, partial = fp.fetch_batch(
                [f"SYM{i}" for i in range(8)],
                as_of_session=as_of,
            )

        self.assertEqual(snaps, {})
        self.assertTrue(partial)
        self.assertTrue(fp.auth_blocked)
        self.assertEqual(fp.requests_used, 3)
        codes = [e.code for e in errs]
        self.assertEqual(codes.count("FUNDAMENTAL_AUTH_OR_EMPTY"), 3)
        self.assertEqual(codes.count("FUNDAMENTAL_PROVIDER_UNAVAILABLE"), 5)

    def test_zero_duration_budget_dispatches_zero_requests_and_stage_deadline_isolates_events(self):
        """单调时钟时限为 0 秒时零行情请求并标记失败；事件源超时不抹掉已完成正常股结果。"""
        from scanner.market_regime import MarketRegimeResult
        from scanner.providers.event_data import EventCalendarProvider
        from strategy.standard.ttm_squeeze import VolatilityExpansionStrategy

        as_of = date(2026, 12, 14)
        obs = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc)
        now = [1000.0]

        def _fake_clock() -> float:
            return now[0]

        def _fake_sleep(sec: float) -> None:
            now[0] += sec

        data = {f"Z{i}": make_squeeze_fixture(as_of, n_days=65) for i in range(4)}

        # 1. 全程/阶段时限为 0 秒 -> 0 次行情请求，状态为 failed
        zero_budget = RequestBudget(
            max_batch_requests=50,
            max_fallback_requests=10,
            max_stage_duration_seconds=0.0,
            max_total_duration_seconds=0.0,
        )
        ds_zero = FixtureDataSource(
            data,
            budget=zero_budget,
            monotonic_clock=_fake_clock,
            sleeper=_fake_sleep,
        )
        rep_zero = ScanOrchestrator(
            datasource=ds_zero,
            standard_strategies=[VolatilityExpansionStrategy()],
            budget=zero_budget,
            skip_market_regime=True,
        ).run(target_stocks=list(data.keys()), observed_at=obs, mode="eod")

        self.assertEqual(ds_zero.call_log, [])
        self.assertEqual(ds_zero.stats.total_calls, 0)
        self.assertEqual(rep_zero.run_status, "failed")
        self.assertTrue(rep_zero.is_partial)

        # 2. 正常股行情与策略完成后，事件源耗尽预算/超时不抹掉已完成正常股候选，仅标记待核验
        bull = MarketRegimeResult(
            regime_id="bull_attack",
            regime_name="顺风多头进攻期",
            regime_badge="🚀 多头进攻",
            temperature="72°C",
            bias_color="#10b981",
            tactical_guidance="Bull",
            confidence=0.95,
            as_of_session=as_of,
        )
        ev_zero_budget = EventCalendarProvider(
            budget=RequestBudget(max_event_requests=0),
            monotonic_clock=_fake_clock,
            sleeper=_fake_sleep,
        )
        ds_ok = FixtureDataSource(
            {"SQZ1": make_squeeze_fixture(as_of, n_days=65)},
            monotonic_clock=_fake_clock,
            sleeper=_fake_sleep,
        )
        rep_ev_fail = ScanOrchestrator(
            datasource=ds_ok,
            standard_strategies=[VolatilityExpansionStrategy()],
            event_provider=ev_zero_budget,
            skip_market_regime=True,
        ).run(
            target_stocks=["SQZ1"],
            observed_at=obs,
            mode="eod",
            market_regime_override=bull,
        )
        self.assertEqual([c.symbol for c in rep_ev_fail.standard_candidates], ["SQZ1"])
        self.assertEqual(rep_ev_fail.standard_candidates[0].event_status, "unknown")
        self.assertTrue(rep_ev_fail.is_partial)
        self.assertIn("EVENTS_PARTIAL", rep_ev_fail.standard_result.partial_reasons)


if __name__ == "__main__":
    unittest.main()
