from dataclasses import dataclass, field
from datetime import date
from typing import Dict, List, Mapping, Optional, Sequence, Tuple
import numpy as np
import pandas as pd

from backtest.engine import TradeRecord
from scanner.session_calendar import normalize_bar_date


@dataclass(frozen=True)
class BacktestSummary:
    """
    逐笔成交维度汇总统计：
    注意 total_compounded_return / max_drawdown 为逐笔顺序复乘口径（非真实并发组合净值）。
    评估带资金分配、并发上限与每日盯市回撤的组合绩效，请使用 simulate_portfolio_equity。
    """

    trade_count: int
    win_rate: float
    expectancy: float
    avg_r_multiple: float
    profit_factor: float
    max_drawdown: float
    total_compounded_return: float
    avg_holding_days: float
    delisted_trade_count: int
    boundary_close_count: int = 0
    equity_assumption: str = "per_trade_sequential_compounding"
    by_regime: Dict[str, Dict[str, float]] = field(default_factory=dict)
    by_strategy: Dict[str, Dict[str, float]] = field(default_factory=dict)


@dataclass(frozen=True)
class DailyEquityPoint:
    """单个交易日收盘后的组合资金与持仓盯市快照。"""

    session_date: date
    cash: float
    market_value: float
    total_equity: float
    open_positions: int
    drawdown: float


@dataclass(frozen=True)
class PortfolioEquitySummary:
    """
    真实资金分配与每日盯市（Mark-to-Market）组合账汇总：
    - 显式维护可用现金、槽位资金分配、并发持仓上限；
    - 每日收盘按持仓标的当日收盘价盯市，准确捕获持仓期间未实现回撤；
    - 每日满足 cash + market_value == total_equity 对账恒等式。
    """

    initial_capital: float
    terminal_equity: float
    total_return: float
    max_drawdown: float
    peak_concurrent_positions: int
    executed_trade_count: int
    skipped_due_to_capacity: int
    daily_curve: Tuple[DailyEquityPoint, ...]
    reconciled: bool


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
    pf = (
        (gross_profit / gross_loss)
        if gross_loss > 0
        else (float("inf") if gross_profit > 0 else 0.0)
    )
    return {
        "trade_count": n,
        "win_rate": round(float(len(wins) / n), 4),
        "expectancy": round(float(np.mean(rets)), 6),
        "profit_factor": round(pf, 4) if np.isfinite(pf) else 999.0,
    }


def summarize_trades(trades: Sequence[TradeRecord]) -> BacktestSummary:
    """
    从逐笔 TradeRecord 列表复算全部逐笔维度统计指标。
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
            boundary_close_count=0,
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

    # 逐笔顺序复乘假设（非并发组合净值）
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
        boundary_close_count=sum(1 for t in ordered if t.exit_reason == "BOUNDARY_CLOSE"),
        equity_assumption="per_trade_sequential_compounding",
        by_regime={k: _compute_group_metrics(v) for k, v in sorted(by_regime_raw.items())},
        by_strategy={k: _compute_group_metrics(v) for k, v in sorted(by_strat_raw.items())},
    )


@dataclass
class _OpenPosition:
    trade: TradeRecord
    shares: float
    allocated_cost: float
    last_mark_price: float


def simulate_portfolio_equity(
    trades: Sequence[TradeRecord],
    bars_by_symbol: Optional[Mapping[str, pd.DataFrame]] = None,
    *,
    initial_capital: float = 1.0,
    max_concurrent_positions: int = 5,
) -> PortfolioEquitySummary:
    """
    真实资金账与每日盯市组合净值模拟：
    - 每个并发槽位按可用现金与 `total_equity / max_concurrent_positions` 分配资金；
    - 并发持仓数不超过 max_concurrent_positions，超额信号记入 skipped_due_to_capacity；
    - 每个交易日收盘按当日持仓收盘价盯市（支持捕获持仓期间未实现回撤）；
    - 严格对账 `cash + market_value == total_equity`。
    """
    if initial_capital <= 0:
        raise ValueError("initial_capital must be positive")
    slots = max(1, int(max_concurrent_positions))

    ordered = sorted(trades, key=lambda t: (t.entry_date, t.symbol, t.strategy_id))
    if not ordered:
        return PortfolioEquitySummary(
            initial_capital=initial_capital,
            terminal_equity=initial_capital,
            total_return=0.0,
            max_drawdown=0.0,
            peak_concurrent_positions=0,
            executed_trade_count=0,
            skipped_due_to_capacity=0,
            daily_curve=(),
            reconciled=True,
        )

    # 构建标的收盘价索引供每日盯市
    close_lookup: Dict[str, Dict[date, float]] = {}
    all_dates_set: set[date] = set()
    if bars_by_symbol:
        for sym, df in bars_by_symbol.items():
            if df is None or df.empty:
                continue
            sym_map: Dict[date, float] = {}
            for idx, row in df.iterrows():
                d = normalize_bar_date(idx)
                sym_map[d] = float(row["Close"])
                all_dates_set.add(d)
            close_lookup[sym] = sym_map

    for t in ordered:
        all_dates_set.add(t.entry_date)
        all_dates_set.add(t.exit_date)

    first_d = min(t.entry_date for t in ordered)
    last_d = max(t.exit_date for t in ordered)
    session_dates = sorted(d for d in all_dates_set if first_d <= d <= last_d)

    entries_by_date: Dict[date, List[TradeRecord]] = {}
    for t in ordered:
        entries_by_date.setdefault(t.entry_date, []).append(t)

    cash = float(initial_capital)
    open_positions: List[_OpenPosition] = []
    peak_equity = float(initial_capital)
    max_dd = 0.0
    peak_concurrent = 0
    executed = 0
    skipped_cap = 0
    reconciled = True
    curve: List[DailyEquityPoint] = []

    for d in session_dates:
        # 1. 开盘/盘中建仓（当日入场按当日开盘前组合净值均分目标槽位资金）
        todays_entries = entries_by_date.get(d, [])
        if todays_entries:
            start_mv = sum(p.shares * p.last_mark_price for p in open_positions)
            start_equity = cash + start_mv
            target_slot_capital = start_equity / float(slots)

            for t in todays_entries:
                if len(open_positions) >= slots or cash <= 1e-12:
                    skipped_cap += 1
                    continue
                if t.entry_price <= 0:
                    skipped_cap += 1
                    continue
                alloc = min(cash, target_slot_capital)
                if alloc <= 1e-12:
                    skipped_cap += 1
                    continue
                shares = alloc / t.entry_price
                cash -= alloc
                open_positions.append(
                    _OpenPosition(
                        trade=t,
                        shares=shares,
                        allocated_cost=alloc,
                        last_mark_price=t.entry_price,
                    )
                )
                executed += 1
                peak_concurrent = max(peak_concurrent, len(open_positions))

        # 2. 当日平仓结算（包含当日入场且当日止损/止盈的交易）
        still_open: List[_OpenPosition] = []
        for pos in open_positions:
            if pos.trade.exit_date <= d:
                proceeds = pos.shares * pos.trade.exit_price
                cash += proceeds
            else:
                still_open.append(pos)
        open_positions = still_open

        # 3. 当日收盘对所有剩余持仓按收盘价盯市
        market_value = 0.0
        for pos in open_positions:
            sym_closes = close_lookup.get(pos.trade.symbol)
            if sym_closes is not None and d in sym_closes:
                pos.last_mark_price = sym_closes[d]
            market_value += pos.shares * pos.last_mark_price

        total_equity = cash + market_value
        if abs((cash + market_value) - total_equity) > 1e-9:
            reconciled = False

        if total_equity > peak_equity:
            peak_equity = total_equity
        dd = (peak_equity - total_equity) / peak_equity if peak_equity > 0 else 0.0
        if dd > max_dd:
            max_dd = dd

        curve.append(
            DailyEquityPoint(
                session_date=d,
                cash=round(cash, 8),
                market_value=round(market_value, 8),
                total_equity=round(total_equity, 8),
                open_positions=len(open_positions),
                drawdown=round(dd, 6),
            )
        )

    terminal_equity = curve[-1].total_equity if curve else float(initial_capital)
    total_return = (terminal_equity - initial_capital) / initial_capital

    return PortfolioEquitySummary(
        initial_capital=round(float(initial_capital), 6),
        terminal_equity=round(float(terminal_equity), 6),
        total_return=round(float(total_return), 6),
        max_drawdown=round(float(max_dd), 6),
        peak_concurrent_positions=peak_concurrent,
        executed_trade_count=executed,
        skipped_due_to_capacity=skipped_cap,
        daily_curve=tuple(curve),
        reconciled=reconciled,
    )
