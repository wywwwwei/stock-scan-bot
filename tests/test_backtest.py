from datetime import date, timedelta
import unittest

from backtest.engine import BacktestCostModel, BacktestEngine, WalkForwardSplit
from backtest.report import summarize_trades
from scanner.models.market_context import MarketContext
from scanner.models.setup import FundamentalSnapshot
from strategy.standard.growth_compounder import QualityGrowthTrendStrategy
from strategy.standard.new_high_breakout import MomentumBreakoutStrategy
from tests.fixtures.market_data.generators import (
    make_breakout_fixture,
    make_ohlcv_df,
    trading_dates_ending_at,
)


class TestBacktestEngineAndAuditReport(unittest.TestCase):
    def test_backtest_zero_lookahead_costs_delisted_and_auditable_summary(self):
        """信号次日开盘成交、计入成本、处理退市样本，并能从逐笔清单精确复算统计指标。"""
        dates = trading_dates_ending_at(date(2026, 12, 14), 130)
        # 构造第 80 天突破后先涨再遭遇退市的走势
        base_df = make_breakout_fixture(dates[79], n_days=80, base_price=40.0)
        last_close = float(base_df["Close"].iloc[-1])

        extra_dates = dates[80:]
        extra_closes = [last_close * (1.01 + 0.005 * i) for i in range(len(extra_dates))]
        full_closes = list(base_df["Close"].to_numpy()) + extra_closes
        full_opens = list(base_df["Open"].to_numpy()) + [c * 0.998 for c in extra_closes]
        full_highs = list(base_df["High"].to_numpy()) + [c * 1.01 for c in extra_closes]
        full_lows = list(base_df["Low"].to_numpy()) + [c * 0.99 for c in extra_closes]
        full_vols = list(base_df["Volume"].to_numpy()) + [500_000.0] * len(extra_dates)

        df_norm = make_ohlcv_df(
            dates,
            full_closes,
            opens=full_opens,
            highs=full_highs,
            lows=full_lows,
            volumes=full_vols,
        )
        df_delist = df_norm.copy()

        engine = BacktestEngine(
            cost_model=BacktestCostModel(commission_bps=2.0, half_spread_bps=5.0, slippage_bps=5.0),
            max_holding_days=10,
        )
        bull_map = {
            d: MarketContext(as_of_session=d, regime_id="bull_attack", regime_name="Bull", confidence=0.9)
            for d in dates
        }

        trades = engine.run_single_split(
            [MomentumBreakoutStrategy()],
            {"GOOD": df_norm, "DELISTME": df_delist},
            start_date=dates[75],
            end_date=dates[-1],
            delisted_dates={"DELISTME": dates[82]},
            market_contexts_by_date=bull_map,
        )

        self.assertGreaterEqual(len(trades), 2)
        # 确认零前视：每笔 entry_date 严格晚于 signal_date，且净收益 < 毛收益（已扣成本）
        for t in trades:
            self.assertGreater(t.entry_date, t.signal_date)
            self.assertLess(t.net_return, t.gross_return)

        delist_trades = [t for t in trades if t.symbol == "DELISTME" and t.exit_reason == "DELISTED"]
        self.assertGreaterEqual(len(delist_trades), 1)

        # 验证从逐笔清单精确复算汇总指标
        summary = summarize_trades(trades)
        self.assertEqual(summary.trade_count, len(trades))
        self.assertEqual(summary.delisted_trade_count, len(delist_trades))
        expected_win_rate = round(sum(1 for t in trades if t.net_return > 0) / len(trades), 4)
        self.assertEqual(summary.win_rate, expected_win_rate)
        self.assertIn("bull_attack", summary.by_regime)

    def test_backtest_rejects_non_point_in_time_fundamentals(self):
        """回测严禁使用非 point-in-time 的基本面快照。"""
        dates = trading_dates_ending_at(date(2026, 12, 14), 85)
        df = make_breakout_fixture(dates[-1], n_days=85)
        non_pit = FundamentalSnapshot(
            symbol="GROW1",
            market_cap=10e9,
            rev_growth=0.3,
            eps_growth=0.3,
            roe=0.2,
            op_margin=0.15,
            fcf=1e8,
            is_point_in_time=False,
        )
        engine = BacktestEngine()
        with self.assertRaises(ValueError):
            engine.run_single_split(
                [QualityGrowthTrendStrategy()],
                {"GROW1": df},
                start_date=dates[70],
                end_date=dates[-1],
                pit_fundamentals={"GROW1": [non_pit]},
            )

    def test_walk_forward_splits(self):
        dates = trading_dates_ending_at(date(2026, 12, 14), 120)
        df = make_breakout_fixture(dates[-1], n_days=120)
        splits = [
            WalkForwardSplit("train", dates[65], dates[90]),
            WalkForwardSplit("oos_final", dates[91], dates[-1]),
        ]
        res = BacktestEngine().run_walk_forward(
            [MomentumBreakoutStrategy()],
            {"WF1": df},
            splits,
        )
        self.assertIn("train", res)
        self.assertIn("oos_final", res)

    def test_backtest_end_date_boundary_isolation_against_oos_mutation(self):
        """任意修改样本外（> end_date）价格，训练分段的逐笔交易、跳过清单与汇总指标必须完全不变。"""
        dates = trading_dates_ending_at(date(2026, 12, 14), 120)
        base_df = make_breakout_fixture(dates[89], n_days=90, base_price=40.0)
        last_close = float(base_df["Close"].iloc[-1])

        extra_dates = dates[90:]
        df_a = make_ohlcv_df(
            dates,
            list(base_df["Close"].to_numpy()) + [last_close * (1.0 + 0.01 * i) for i in range(1, len(extra_dates) + 1)],
            opens=list(base_df["Open"].to_numpy()) + [last_close * (1.0 + 0.008 * i) for i in range(1, len(extra_dates) + 1)],
            highs=list(base_df["High"].to_numpy()) + [last_close * (1.0 + 0.015 * i) for i in range(1, len(extra_dates) + 1)],
            lows=list(base_df["Low"].to_numpy()) + [last_close * (1.0 + 0.005 * i) for i in range(1, len(extra_dates) + 1)],
            volumes=list(base_df["Volume"].to_numpy()) + [600_000.0] * len(extra_dates),
        )
        # 在 train_end (dates[93]) 之后剧烈篡改价格（暴跌 90%）
        train_end = dates[93]
        df_b = df_a.copy()
        df_b.iloc[94:, df_b.columns.get_loc("Open")] = 1.0
        df_b.iloc[94:, df_b.columns.get_loc("High")] = 1.5
        df_b.iloc[94:, df_b.columns.get_loc("Low")] = 0.5
        df_b.iloc[94:, df_b.columns.get_loc("Close")] = 1.0

        bull_map = {
            d: MarketContext(as_of_session=d, regime_id="bull_attack", regime_name="Bull", confidence=0.9)
            for d in dates
        }

        for policy in ("close_at_boundary", "exclude_crossing"):
            eng_a = BacktestEngine(max_holding_days=15, boundary_policy=policy)
            eng_b = BacktestEngine(max_holding_days=15, boundary_policy=policy)
            trades_a = eng_a.run_single_split(
                [MomentumBreakoutStrategy()],
                {"ISO1": df_a},
                start_date=dates[85],
                end_date=train_end,
                market_contexts_by_date=bull_map,
            )
            trades_b = eng_b.run_single_split(
                [MomentumBreakoutStrategy()],
                {"ISO1": df_b},
                start_date=dates[85],
                end_date=train_end,
                market_contexts_by_date=bull_map,
            )
            self.assertEqual(trades_a, trades_b)
            self.assertEqual(eng_a.last_skipped_trades, eng_b.last_skipped_trades)
            self.assertEqual(summarize_trades(trades_a), summarize_trades(trades_b))
            for t in trades_a:
                self.assertLessEqual(t.exit_date, train_end)
            if policy == "close_at_boundary":
                self.assertTrue(any(t.exit_reason == "BOUNDARY_CLOSE" for t in trades_a))
            else:
                self.assertTrue(any(s.reason == "CROSSES_SPLIT_BOUNDARY" for s in eng_a.last_skipped_trades))

    def test_backtest_pretrade_open_validation_same_bar_priority_and_overnight_gap_exit(self):
        """校验次日开盘低于止损/失效位、越过目标、净 R/R 不足、缺失次日会话、同日触碰优先级及持仓隔夜跳空。"""
        from scanner.models.decision import Evidence, StrategyDecision
        from scanner.models.profile import STANDARD_EQUITY_PROFILE
        from strategy.base import BaseStrategy
        from scanner.models.decision import StrategyManifest

        class _FixedSignalStrategy(BaseStrategy):
            def __init__(self, target_sig_date: date, inval: float, stop: float, target: float) -> None:
                self._sig_date = target_sig_date
                self._inval = inval
                self._stop = stop
                self._target = target
                self.manifest = StrategyManifest(
                    strategy_id="fixed_test",
                    version="1.0.0",
                    profile_id=STANDARD_EQUITY_PROFILE,
                    family="momentum_breakout",
                    minimum_history_days=5,
                    preferred_history_days=10,
                )

            def evaluate_setup(self, context):
                if context.as_of_session != self._sig_date:
                    return self._reject(context, ["NOT_SIGNAL_DAY"])
                close = float(context.bars.last_row()["Close"])
                return StrategyDecision(
                    strategy_id="fixed_test",
                    strategy_version="1.0.0",
                    profile_id=STANDARD_EQUITY_PROFILE,
                    family="momentum_breakout",
                    symbol=context.symbol,
                    as_of_session=context.as_of_session,
                    matched=True,
                    total_score=80.0,
                    entry_reference=close,
                    invalidation_level=self._inval,
                    initial_stop=self._stop,
                    target_price=self._target,
                    risk_per_share=round(close - self._stop, 2),
                    stop_basis="fixed_test",
                    evidence=(Evidence("test", 1.0, "ok"),),
                )

        dates = trading_dates_ending_at(date(2026, 12, 14), 12)
        sig_date = dates[6]
        bull_map = {
            d: MarketContext(as_of_session=d, regime_id="bull_attack", regime_name="Bull", confidence=0.9)
            for d in dates
        }

        def _make_bars_with_next_day(next_o, next_h, next_l, next_c, day2_o=None, day2_h=None, day2_l=None, day2_c=None):
            closes = [60.0] * 12
            opens = [60.0] * 12
            highs = [61.0] * 12
            lows = [59.0] * 12
            opens[7], highs[7], lows[7], closes[7] = next_o, next_h, next_l, next_c
            if day2_o is not None:
                opens[8], highs[8], lows[8], closes[8] = day2_o, day2_h, day2_l, day2_c
            return make_ohlcv_df(dates, closes, opens=opens, highs=highs, lows=lows, volumes=[500_000.0] * 12)

        # 1. 开盘 58.06 低于止损 58.07 -> 跳过 OPEN_BELOW_STOP
        strat = _FixedSignalStrategy(sig_date, inval=58.5, stop=58.07, target=66.0)
        eng = BacktestEngine(cost_model=BacktestCostModel(max_entry_gap_pct=0.20, min_net_rr=0.5))
        t1 = eng.run_single_split([strat], {"S": _make_bars_with_next_day(58.06, 61.0, 57.5, 60.0)}, start_date=dates[5], end_date=dates[-1], market_contexts_by_date=bull_map)
        self.assertEqual(t1, [])
        self.assertEqual(eng.last_skipped_trades[0].reason, "OPEN_BELOW_STOP")

        # 2. 开盘 58.30 高于止损但低于失效位 58.50 -> 跳过 OPEN_BELOW_INVALIDATION
        t2 = eng.run_single_split([strat], {"S": _make_bars_with_next_day(58.30, 61.0, 58.1, 60.0)}, start_date=dates[5], end_date=dates[-1], market_contexts_by_date=bull_map)
        self.assertEqual(t2, [])
        self.assertEqual(eng.last_skipped_trades[0].reason, "OPEN_BELOW_INVALIDATION")

        # 3. 开盘 66.50 越过目标 66.00 -> 跳过 OPEN_BEYOND_TARGET
        t3 = eng.run_single_split([strat], {"S": _make_bars_with_next_day(66.50, 67.0, 65.5, 66.0)}, start_date=dates[5], end_date=dates[-1], market_contexts_by_date=bull_map)
        self.assertEqual(t3, [])
        self.assertEqual(eng.last_skipped_trades[0].reason, "OPEN_BEYOND_TARGET")

        # 4. 开盘 64.50 导致净 R/R < 0.5 -> 跳过 INSUFFICIENT_NET_RR
        t4 = eng.run_single_split([strat], {"S": _make_bars_with_next_day(64.50, 65.0, 64.0, 64.8)}, start_date=dates[5], end_date=dates[-1], market_contexts_by_date=bull_map)
        self.assertEqual(t4, [])
        self.assertEqual(eng.last_skipped_trades[0].reason, "INSUFFICIENT_NET_RR")

        # 5. D+1 停牌缺失报价（直接跳到 D+2）-> 跳过 MISSING_NEXT_SESSION_QUOTE
        df_missing_d1 = _make_bars_with_next_day(60.0, 61.0, 59.5, 60.5).drop(index=dates[7])
        t5 = eng.run_single_split([strat], {"S": df_missing_d1}, start_date=dates[5], end_date=dates[-1], market_contexts_by_date=bull_map)
        self.assertEqual(t5, [])
        self.assertEqual(eng.last_skipped_trades[0].reason, "MISSING_NEXT_SESSION_QUOTE")

        # 6. 同日同时触及止损与目标：遵守声明的撮合优先级
        df_both = _make_bars_with_next_day(60.0, 67.0, 57.0, 62.0)
        t_stop_first = BacktestEngine(same_bar_priority="stop_first").run_single_split([strat], {"S": df_both}, start_date=dates[5], end_date=dates[-1], market_contexts_by_date=bull_map)
        t_tgt_first = BacktestEngine(same_bar_priority="target_first").run_single_split([strat], {"S": df_both}, start_date=dates[5], end_date=dates[-1], market_contexts_by_date=bull_map)
        self.assertEqual(t_stop_first[0].exit_reason, "STOP_LOSS")
        self.assertEqual(t_tgt_first[0].exit_reason, "TARGET")

        # 7. 已持仓隔夜跳空破止损（D+2 开盘 55.00 < 止损 58.07）-> 按跳空开盘价出场
        df_gap_dn = _make_bars_with_next_day(60.0, 61.0, 59.5, 60.5, day2_o=55.0, day2_h=56.0, day2_l=54.5, day2_c=55.5)
        t_gap = BacktestEngine(cost_model=BacktestCostModel(commission_bps=0, half_spread_bps=0, slippage_bps=0)).run_single_split([strat], {"S": df_gap_dn}, start_date=dates[5], end_date=dates[-1], market_contexts_by_date=bull_map)
        self.assertEqual(t_gap[0].exit_reason, "STOP_LOSS")
        self.assertEqual(t_gap[0].exit_price, 55.0)

    def test_backtest_production_gate_equivalence_and_pit_timezone_cutoff(self):
        """回测执行与生产一致的财报事件门禁，且盘后 16:30 ET 公布的财报/基本面不会泄露到当日 16:00 ET 评估。"""
        from datetime import datetime, timezone
        from zoneinfo import ZoneInfo
        from scanner.models.setup import EventSnapshot
        from strategy.standard.ttm_squeeze import VolatilityExpansionStrategy
        from tests.fixtures.market_data.generators import make_squeeze_fixture

        et = ZoneInfo("America/New_York")
        as_of = date(2026, 12, 11)
        monday = date(2026, 12, 14)
        df = make_squeeze_fixture(as_of, n_days=65)
        bull = MarketContext(as_of_session=as_of, regime_id="bull_attack", regime_name="Bull", confidence=0.95)
        eng = BacktestEngine()

        # 1. 已知 PIT 财报在周一 -> 回测必须通过 StandardRiskGate 拦截
        ev_known = EventSnapshot(
            symbol="SQZ",
            status="upcoming",
            next_earnings_date=monday,
            available_at=datetime(2026, 12, 1, 12, 0, tzinfo=et),
            is_point_in_time=True,
            source="pit_calendar",
        )
        passed_ev, gated_ev = eng.evaluate_symbol_at_session(
            "SQZ", as_of, df, [VolatilityExpansionStrategy()], market_context=bull, event=ev_known
        )
        self.assertEqual(passed_ev, [])
        self.assertTrue(any("EARNINGS_EVENT_BLACKOUT" in r for r in gated_ev[0].rejection_reasons))

        # 2. 当日 16:30 ET 盘后才公布的基本面快照不可在当日 16:00 ET 收盘评估中被读取
        after_hours_fund = FundamentalSnapshot(
            symbol="GROW",
            market_cap=10e9,
            rev_growth=0.35,
            eps_growth=0.30,
            roe=0.25,
            op_margin=0.20,
            fcf=5e8,
            available_at=datetime(2026, 12, 11, 16, 30, tzinfo=et),
            is_point_in_time=True,
            source="pit_sec",
        )
        selected = eng._select_pit_fundamental("GROW", as_of, {"GROW": [after_hours_fund]})
        self.assertIsNone(selected)

    def test_portfolio_equity_ledger_concurrent_vs_sequential_and_unrealized_drawdown(self):
        """同期两笔各半仓 +10% 末期净值必为 1.10；顺序两笔满仓 +10% 为 1.21；每日盯市准确捕获未实现回撤。"""
        from backtest.engine import TradeRecord
        from backtest.report import simulate_portfolio_equity
        from scanner.models.profile import STANDARD_EQUITY_PROFILE

        dates = trading_dates_ending_at(date(2026, 12, 14), 10)

        def _tr(sym: str, d_in: date, d_out: date, p_in: float, p_out: float) -> TradeRecord:
            ret = (p_out - p_in) / p_in
            return TradeRecord(
                symbol=sym,
                profile_id=STANDARD_EQUITY_PROFILE,
                strategy_id="momentum_breakout",
                strategy_version="2.0.0",
                family="momentum_breakout",
                regime_id="bull_attack",
                signal_date=dates[0],
                entry_date=d_in,
                entry_price=p_in,
                exit_date=d_out,
                exit_price=p_out,
                stop_price=p_in * 0.95,
                target_price=p_in * 1.15,
                holding_days=2,
                exit_reason="TARGET",
                gross_return=ret,
                net_return=ret,
                r_multiple=2.0,
            )

        # 1. 同期两笔各占 50% 本金、均赚 +10% -> 末期净值 1.10（绝非 1.21）
        t_c1 = _tr("A", dates[1], dates[3], 100.0, 110.0)
        t_c2 = _tr("B", dates[1], dates[3], 50.0, 55.0)
        port_conc = simulate_portfolio_equity(
            [t_c1, t_c2],
            initial_capital=1.0,
            max_concurrent_positions=2,
        )
        self.assertAlmostEqual(port_conc.terminal_equity, 1.10, places=6)
        self.assertAlmostEqual(port_conc.total_return, 0.10, places=6)
        self.assertEqual(port_conc.peak_concurrent_positions, 2)
        self.assertTrue(port_conc.reconciled)

        # 2. 顺序两笔满仓各赚 +10% -> 末期净值 1.21
        t_s1 = _tr("A", dates[1], dates[3], 100.0, 110.0)
        t_s2 = _tr("B", dates[5], dates[7], 50.0, 55.0)
        port_seq = simulate_portfolio_equity(
            [t_s1, t_s2],
            initial_capital=1.0,
            max_concurrent_positions=1,
        )
        self.assertAlmostEqual(port_seq.terminal_equity, 1.21, places=6)
        self.assertAlmostEqual(port_seq.total_return, 0.21, places=6)
        self.assertTrue(port_seq.reconciled)

        # 3. 持仓中途未实现回撤：入场 100，次日收盘跌至 88，第三日反抽至 110 止盈 -> 每日盯市捕获 12% 未实现回撤
        df_dip = make_ohlcv_df(
            dates[:6],
            [100.0, 100.0, 88.0, 110.0, 110.0, 110.0],
        )
        t_dip = _tr("DIP", dates[1], dates[3], 100.0, 110.0)
        port_dip = simulate_portfolio_equity(
            [t_dip],
            bars_by_symbol={"DIP": df_dip},
            initial_capital=1.0,
            max_concurrent_positions=1,
        )
        self.assertAlmostEqual(port_dip.terminal_equity, 1.10, places=6)
        self.assertAlmostEqual(port_dip.max_drawdown, 0.12, places=4)
        self.assertTrue(port_dip.reconciled)


if __name__ == "__main__":
    unittest.main()
