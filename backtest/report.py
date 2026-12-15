from dataclasses import dataclass, field
from typing import Dict, Sequence
import numpy as np

from backtest.engine import TradeRecord


@dataclass(frozen=True)
class BacktestSummary:
    trade_count: int
    win_rate: float
    expectancy: float
    avg_r_multiple: float
    profit_factor: float
    max_drawdown: float
    total_compounded_return: float
    avg_holding_days: float
    delisted_trade_count: int
    by_regime: Dict[str, Dict[str, float]] = field(default_factory=dict)
    by_strategy: Dict[str, Dict[str, float]] = field(default_factory=dict)


def _compute_group_metrics(trades: Sequence[TradeRecord]) -> Dict[str, float]:
    n = len(trades)
    if n == 0:
        return {
            "trade_count": 0,
            "win_rate": 0.0,
            "expectancy": 0.0,
            "profit_factor": 0.0,
        }
    rets = np.array([t.net_return for t in trades], dtype=float)
    wins = rets[rets > 0]
    losses = rets[rets <= 0]
    gross_profit = float(np.sum(wins))
    gross_loss = abs(float(np.sum(losses)))
    pf = (gross_profit / gross_loss) if gross_loss > 0 else (float("inf") if gross_profit > 0 else 0.0)
    return {
        "trade_count": n,
        "win_rate": round(float(len(wins) / n), 4),
        "expectancy": round(float(np.mean(rets)), 6),
        "profit_factor": round(pf, 4) if np.isfinite(pf) else 999.0,
    }


def summarize_trades(trades: Sequence[TradeRecord]) -> BacktestSummary:
    """
    严格从逐笔 TradeRecord 列表复算全部绩效统计指标 (B14 / M08 / Section 5.3)。
    """
    ordered = sorted(trades, key=lambda t: (t.entry_date, t.exit_date, t.symbol))
    n = len(ordered)
    if n == 0:
        return BacktestSummary(
            trade_count=0,
            win_rate=0.0,
            expectancy=0.0,
            avg_r_multiple=0.0,
            profit_factor=0.0,
            max_drawdown=0.0,
            total_compounded_return=0.0,
            avg_holding_days=0.0,
            delisted_trade_count=0,
        )

    rets = np.array([t.net_return for t in ordered], dtype=float)
    r_mults = np.array([t.r_multiple for t in ordered], dtype=float)
    holds = np.array([t.holding_days for t in ordered], dtype=float)

    wins = rets[rets > 0]
    losses = rets[rets <= 0]
    gross_profit = float(np.sum(wins))
    gross_loss = abs(float(np.sum(losses)))
    profit_factor = (
        gross_profit / gross_loss
        if gross_loss > 0
        else (999.0 if gross_profit > 0 else 0.0)
    )

    # 等权逐笔复利净值曲线与最大回撤
    equity = np.cumprod(1.0 + rets)
    running_peak = np.maximum.accumulate(np.concatenate([[1.0], equity]))[1:]
    drawdowns = (equity - running_peak) / running_peak
    max_dd = abs(float(np.min(drawdowns))) if len(drawdowns) > 0 else 0.0
    total_ret = float(equity[-1] - 1.0)

    by_regime_raw: Dict[str, list[TradeRecord]] = {}
    by_strat_raw: Dict[str, list[TradeRecord]] = {}
    for t in ordered:
        by_regime_raw.setdefault(t.regime_id, []).append(t)
        by_strat_raw.setdefault(t.strategy_id, []).append(t)

    return BacktestSummary(
        trade_count=n,
        win_rate=round(float(len(wins) / n), 4),
        expectancy=round(float(np.mean(rets)), 6),
        avg_r_multiple=round(float(np.mean(r_mults)), 4),
        profit_factor=round(float(profit_factor), 4),
        max_drawdown=round(max_dd, 4),
        total_compounded_return=round(total_ret, 4),
        avg_holding_days=round(float(np.mean(holds)), 2),
        delisted_trade_count=sum(1 for t in ordered if t.exit_reason == "DELISTED"),
        by_regime={k: _compute_group_metrics(v) for k, v in sorted(by_regime_raw.items())},
        by_strategy={k: _compute_group_metrics(v) for k, v in sorted(by_strat_raw.items())},
    )
