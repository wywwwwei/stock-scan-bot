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
        """M08 / Section 5.3: 信号次日开盘成交、计入成本、处理退市样本，并能从逐笔清单精确复算统计指标。"""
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
        """B09 / Section 5.3: 回测严禁使用非 point-in-time 的基本面快照。"""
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


if __name__ == "__main__":
    unittest.main()
