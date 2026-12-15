from dataclasses import dataclass, field
from datetime import date
from typing import Dict, List, Literal, Mapping, Optional, Sequence, Tuple
import numpy as np
import pandas as pd

from scanner.data_contract import AdjustmentMode, ReadOnlyBarView
from scanner.feature_registry import FeatureRegistry, compute_relative_strength_features
from scanner.models.decision import StrategyDecision
from scanner.models.market_context import MarketContext
from scanner.models.profile import ProfileId, STANDARD_EQUITY_PROFILE
from scanner.models.setup import DailyStrategyContext, FundamentalSnapshot
from scanner.risk.risk_gate import StandardRiskGate
from scanner.session_calendar import normalize_bar_date
from strategy.base import StrategyPlugin


@dataclass(frozen=True)
class BacktestCostModel:
    """
    统一交易成本与可成交性模型 (Section 3.5 / 5.3)：
    包含佣金、半边点差、冲击滑点以及最大隔夜跳空拒单阈值。
    """

    commission_bps: float = 1.0  # 单边 1 bp
    half_spread_bps: float = 5.0  # 单边 5 bps
    slippage_bps: float = 5.0  # 单边 5 bps
    max_entry_gap_pct: float = 0.08  # 次日开盘跳空超过 8% 则放弃追入
    delist_haircut_pct: float = 0.10  # 退市强平折价模拟

    @property
    def total_one_way_cost_rate(self) -> float:
        return (self.commission_bps + self.half_spread_bps + self.slippage_bps) / 10_000.0


@dataclass(frozen=True)
class TradeRecord:
    """
    可审计逐笔成交记录，所有汇总统计数字必须可由此清单复算 (B14 / M08)。
    """

    symbol: str
    profile_id: ProfileId
    strategy_id: str
    strategy_version: str
    family: str
    regime_id: str
    signal_date: date
    entry_date: date
    entry_price: float
    exit_date: date
    exit_price: float
    stop_price: float
    target_price: Optional[float]
    holding_days: int
    exit_reason: Literal["STOP_LOSS", "TARGET", "TIME_EXIT", "DELISTED", "END_OF_DATA"]
    gross_return: float
    net_return: float
    r_multiple: float
    split_name: str = "in_sample"


@dataclass(frozen=True)
class WalkForwardSplit:
    name: str
    start_date: date
    end_date: date


class BacktestEngine:
    """
    无前视偏差逐日回测引擎 (Section 3.5 / M08)：
    1. 信号在 D 日收盘后产生，最早成交时间为 D+1 日开盘价（施加成本、滑点与跳空规则）；
    2. 强制校验基本面快照的 is_point_in_time=True 且 available_at <= D；
    3. 显式处理中途退市股票（DELISTED 强平）；
    4. 支持 Walk-Forward 与完全隔离的 final out-of-sample 区间。
    """

    def __init__(
        self,
        profile_id: ProfileId = STANDARD_EQUITY_PROFILE,
        cost_model: Optional[BacktestCostModel] = None,
        max_holding_days: int = 15,
        adjustment_mode: AdjustmentMode = "auto_adjusted",
    ) -> None:
        self.profile_id = profile_id
        self.cost_model = cost_model or BacktestCostModel()
        self.max_holding_days = max_holding_days
        self.adjustment_mode = adjustment_mode
        self.risk_gate = StandardRiskGate()

    def _select_pit_fundamental(
        self,
        symbol: str,
        as_of: date,
        pit_fundamentals: Optional[Mapping[str, Sequence[FundamentalSnapshot]]],
    ) -> Optional[FundamentalSnapshot]:
        if not pit_fundamentals or symbol not in pit_fundamentals:
            return None
        valid = []
        for snap in pit_fundamentals[symbol]:
            if not snap.is_point_in_time or snap.available_at is None:
                raise ValueError(
                    f"Non-point-in-time fundamental rejected in backtest for {symbol} (B09)"
                )
            if snap.available_at <= as_of:
                valid.append(snap)
        if not valid:
            return None
        valid.sort(key=lambda s: s.available_at)  # type: ignore[arg-type]
        return valid[-1]

    def run_single_split(
        self,
        strategies: Sequence[StrategyPlugin],
        bars_by_symbol: Mapping[str, pd.DataFrame],
        *,
        start_date: date,
        end_date: date,
        delisted_dates: Optional[Mapping[str, date]] = None,
        pit_fundamentals: Optional[Mapping[str, Sequence[FundamentalSnapshot]]] = None,
        market_contexts_by_date: Optional[Mapping[date, MarketContext]] = None,
        split_name: str = "in_sample",
    ) -> List[TradeRecord]:
        registry = FeatureRegistry(self.profile_id)
        required_features = registry.compile_required_features([s.manifest for s in strategies])

        trades: List[TradeRecord] = []
        delisted_map = delisted_dates or {}

        for sym in sorted(bars_by_symbol.keys()):
            raw_df = bars_by_symbol[sym].copy()
            if raw_df.empty:
                continue
            raw_df = raw_df.sort_index()
            dates = [normalize_bar_date(idx) for idx in raw_df.index]
            n = len(raw_df)

            # 预计算整段因果指标（rolling/ewm 均为纯向后因果，无未来泄露）
            full_view = ReadOnlyBarView(
                raw_df,
                symbol=sym,
                as_of_session=dates[-1],
                adjustment_mode=self.adjustment_mode,
            )
            enriched_full, _ = registry.compute_for_symbol(full_view, required_features)
            enriched_df = enriched_full.to_dataframe_copy()

            next_free_idx = 0
            for i in range(n - 1):
                sig_date = dates[i]
                if sig_date < start_date or sig_date > end_date or i < next_free_idx:
                    continue

                # 严格截断至 D 日，保证零前视
                slice_df = enriched_df.iloc[: i + 1]
                bar_view = ReadOnlyBarView(
                    slice_df,
                    symbol=sym,
                    as_of_session=sig_date,
                    adjustment_mode=self.adjustment_mode,
                )
                mctx = market_contexts_by_date.get(sig_date) if market_contexts_by_date else None
                fund = self._select_pit_fundamental(sym, sig_date, pit_fundamentals)

                step_features = {"history_len": len(bar_view)}
                step_features.update(compute_relative_strength_features(slice_df, mctx))

                ctx = DailyStrategyContext(
                    profile_id=self.profile_id,
                    symbol=sym,
                    as_of_session=sig_date,
                    bars=bar_view,
                    features=step_features,
                    market_context=mctx,
                    fundamentals=fund,
                )

                matched_decisions: List[StrategyDecision] = []
                for strat in strategies:
                    if len(bar_view) < strat.manifest.minimum_history_days:
                        continue
                    dec = strat.evaluate_setup(ctx)
                    if dec.matched:
                        matched_decisions.append(dec)

                if not matched_decisions:
                    continue

                if self.profile_id == STANDARD_EQUITY_PROFILE:
                    passed, _ = self.risk_gate.filter_decisions(matched_decisions, mctx)
                else:
                    passed = matched_decisions

                if not passed:
                    continue

                # 确定性选取最高分策略信号
                passed.sort(key=lambda d: (-round(d.total_score, 6), d.strategy_id))
                best = passed[0]

                # 最早成交时间：D+1 日开盘 (Section 3.5)
                entry_idx = i + 1
                entry_date = dates[entry_idx]
                if entry_date > end_date:
                    break

                signal_close = float(raw_df.iloc[i]["Close"])
                raw_open = float(raw_df.iloc[entry_idx]["Open"])
                if signal_close <= 0 or raw_open <= 0:
                    continue

                # 跳空风控规则：开盘跳空过大则放弃入场
                gap = (raw_open - signal_close) / signal_close
                if abs(gap) > self.cost_model.max_entry_gap_pct:
                    continue

                c_rate = self.cost_model.total_one_way_cost_rate
                entry_price = raw_open * (1.0 + c_rate)
                stop_price = float(best.initial_stop or (entry_price * 0.95))
                target_price = best.target_price
                risk = max(0.01, entry_price - stop_price)

                # 模拟持仓推进
                exit_idx = min(n - 1, entry_idx + self.max_holding_days)
                exit_reason: Literal["STOP_LOSS", "TARGET", "TIME_EXIT", "DELISTED", "END_OF_DATA"] = "TIME_EXIT"
                raw_exit_price = float(raw_df.iloc[exit_idx]["Close"])

                sym_delist_date = delisted_map.get(sym)

                for j in range(entry_idx, min(n, entry_idx + self.max_holding_days + 1)):
                    bar_j = raw_df.iloc[j]
                    d_j = dates[j]
                    if sym_delist_date is not None and d_j >= sym_delist_date:
                        exit_idx = j
                        raw_exit_price = float(bar_j["Close"]) * (1.0 - self.cost_model.delist_haircut_pct)
                        exit_reason = "DELISTED"
                        break

                    low_j = float(bar_j["Low"])
                    high_j = float(bar_j["High"])
                    open_j = float(bar_j["Open"])

                    # 保守假设：同日先检验止损，再检验止盈
                    if low_j <= stop_price:
                        exit_idx = j
                        raw_exit_price = min(open_j, stop_price)
                        exit_reason = "STOP_LOSS"
                        break
                    if target_price is not None and high_j >= target_price:
                        exit_idx = j
                        raw_exit_price = max(open_j, target_price)
                        exit_reason = "TARGET"
                        break
                    if j == n - 1:
                        exit_idx = j
                        raw_exit_price = float(bar_j["Close"])
                        exit_reason = "END_OF_DATA"
                        break

                exit_price = max(0.0001, raw_exit_price * (1.0 - c_rate))
                gross_ret = (raw_exit_price - raw_open) / raw_open
                net_ret = (exit_price - entry_price) / entry_price
                r_mult = (exit_price - entry_price) / risk
                hold_days = max(1, exit_idx - entry_idx)

                trades.append(
                    TradeRecord(
                        symbol=sym,
                        profile_id=self.profile_id,
                        strategy_id=best.strategy_id,
                        strategy_version=best.strategy_version,
                        family=best.family,
                        regime_id=mctx.regime_id if mctx else "unknown",
                        signal_date=sig_date,
                        entry_date=entry_date,
                        entry_price=round(entry_price, 4),
                        exit_date=dates[exit_idx],
                        exit_price=round(exit_price, 4),
                        stop_price=round(stop_price, 4),
                        target_price=round(target_price, 4) if target_price is not None else None,
                        holding_days=hold_days,
                        exit_reason=exit_reason,
                        gross_return=round(gross_ret, 6),
                        net_return=round(net_ret, 6),
                        r_multiple=round(r_mult, 4),
                        split_name=split_name,
                    )
                )
                next_free_idx = exit_idx + 1

        return trades

    def run_walk_forward(
        self,
        strategies: Sequence[StrategyPlugin],
        bars_by_symbol: Mapping[str, pd.DataFrame],
        splits: Sequence[WalkForwardSplit],
        *,
        delisted_dates: Optional[Mapping[str, date]] = None,
        pit_fundamentals: Optional[Mapping[str, Sequence[FundamentalSnapshot]]] = None,
        market_contexts_by_date: Optional[Mapping[date, MarketContext]] = None,
    ) -> Dict[str, List[TradeRecord]]:
        """执行多段 Walk-Forward / Out-of-Sample 回测并按 split_name 分组返回逐笔清单。"""
        out: Dict[str, List[TradeRecord]] = {}
        for sp in splits:
            out[sp.name] = self.run_single_split(
                strategies,
                bars_by_symbol,
                start_date=sp.start_date,
                end_date=sp.end_date,
                delisted_dates=delisted_dates,
                pit_fundamentals=pit_fundamentals,
                market_contexts_by_date=market_contexts_by_date,
                split_name=sp.name,
            )
        return out
