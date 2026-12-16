from dataclasses import dataclass
from datetime import date, datetime, time as dtime, timezone
import math
from typing import Dict, List, Literal, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo
import pandas as pd

from scanner.data_contract import AdjustmentMode, ReadOnlyBarView
from scanner.feature_registry import FeatureRegistry
from scanner.models.decision import StrategyDecision
from scanner.models.market_context import MarketContext
from scanner.models.profile import ProfileId, STANDARD_EQUITY_PROFILE
from scanner.models.setup import DailyStrategyContext, EventSnapshot, FundamentalSnapshot
from scanner.request_planner import canonical_strategy_window_bars
from scanner.risk.risk_gate import StandardRiskGate
from scanner.session_calendar import CompletedSessionResolver, normalize_bar_date
from scanner.strategy_host import StrategyHost
from strategy.base import StrategyPlugin


US_EASTERN = ZoneInfo("America/New_York")


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _pit_available_at_cutoff(
    available_at: Optional[date | datetime],
    as_of: date,
    eval_cutoff_utc: datetime,
) -> bool:
    if available_at is None:
        return False
    if isinstance(available_at, datetime):
        return _to_utc(available_at) <= eval_cutoff_utc
    return available_at <= as_of


def _pit_sort_key(available_at: date | datetime) -> datetime:
    if isinstance(available_at, datetime):
        return _to_utc(available_at)
    return datetime(available_at.year, available_at.month, available_at.day, tzinfo=timezone.utc)


@dataclass(frozen=True)
class BacktestCostModel:
    """
    统一交易成本与可成交性模型：
    包含佣金、半边点差、冲击滑点、最大隔夜跳空拒单阈值以及最低净收益风险比下限。
    """

    commission_bps: float = 1.0  # 单边 1 bp
    half_spread_bps: float = 5.0  # 单边 5 bps
    slippage_bps: float = 5.0  # 单边 5 bps
    max_entry_gap_pct: float = 0.08  # 次日开盘跳空超过 8% 则放弃追入
    delist_haircut_pct: float = 0.10  # 退市强平折价模拟
    min_net_rr: float = 0.5  # 扣费后最低净收益风险比下限

    @property
    def total_one_way_cost_rate(self) -> float:
        return (self.commission_bps + self.half_spread_bps + self.slippage_bps) / 10_000.0


ExitReason = Literal[
    "STOP_LOSS",
    "TARGET",
    "TIME_EXIT",
    "DELISTED",
    "BOUNDARY_CLOSE",
    "END_OF_DATA",
]


@dataclass(frozen=True)
class TradeRecord:
    """
    可审计逐笔成交记录，所有汇总统计数字均可由此清单复算。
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
    exit_reason: ExitReason
    gross_return: float
    net_return: float
    r_multiple: float
    split_name: str = "in_sample"


@dataclass(frozen=True)
class SkippedTrade:
    """
    因次日开盘不可成交、跳空越过止损/目标、净 R/R 不足或跨越分段边界而放弃的候选日志。
    """

    symbol: str
    strategy_id: str
    signal_date: date
    expected_entry_date: Optional[date]
    actual_next_date: Optional[date]
    raw_open: Optional[float]
    entry_price: Optional[float]
    invalidation_level: Optional[float]
    stop_price: Optional[float]
    target_price: Optional[float]
    reason: str
    split_name: str = "in_sample"


@dataclass(frozen=True)
class WalkForwardSplit:
    name: str
    start_date: date
    end_date: date


class BacktestEngine:
    """
    无前视偏差逐日回测引擎：
    1. 严格截断至 split 的 end_date，绝不读取样本外价格；
    2. 按策略固定窗口与 StrategyHost/StandardRiskGate 与生产共用同一信号与门禁口径；
    3. 信号在 D 日收盘后产生，校验 D 后首个应交易会话报价及开盘/含费成交价与失效位/止损/目标/净 R/R 约束；
    4. 强制校验基本面与事件快照的 point-in-time 时区时间戳（available_at <= eval_cutoff）；
    5. 显式区分已有持仓隔夜跳空止损/止盈与同日触碰优先级，并完整记录跳过交易日志。
    """

    def __init__(
        self,
        profile_id: ProfileId = STANDARD_EQUITY_PROFILE,
        cost_model: Optional[BacktestCostModel] = None,
        max_holding_days: int = 15,
        adjustment_mode: AdjustmentMode = "auto_adjusted",
        boundary_policy: Literal["close_at_boundary", "exclude_crossing"] = "close_at_boundary",
        same_bar_priority: Literal["stop_first", "target_first"] = "stop_first",
        session_resolver: Optional[CompletedSessionResolver] = None,
        eval_cutoff_et: Tuple[int, int] = (16, 0),
    ) -> None:
        self.profile_id = profile_id
        self.cost_model = cost_model or BacktestCostModel()
        self.max_holding_days = max_holding_days
        self.adjustment_mode = adjustment_mode
        self.boundary_policy = boundary_policy
        self.same_bar_priority = same_bar_priority
        self.session_resolver = session_resolver or CompletedSessionResolver()
        self.eval_cutoff_et = eval_cutoff_et
        self.risk_gate = StandardRiskGate(session_resolver=self.session_resolver)
        self.last_skipped_trades: List[SkippedTrade] = []

    def _eval_cutoff_utc(self, sig_date: date) -> datetime:
        hh, mm = self.eval_cutoff_et
        local_dt = datetime.combine(sig_date, dtime(hh, mm), tzinfo=US_EASTERN)
        return local_dt.astimezone(timezone.utc)

    def _select_pit_fundamental(
        self,
        symbol: str,
        as_of: date,
        pit_fundamentals: Optional[Mapping[str, Sequence[FundamentalSnapshot]]],
        eval_cutoff_utc: Optional[datetime] = None,
    ) -> Optional[FundamentalSnapshot]:
        if not pit_fundamentals or symbol not in pit_fundamentals:
            return None
        cutoff = eval_cutoff_utc or self._eval_cutoff_utc(as_of)
        valid = []
        for snap in pit_fundamentals[symbol]:
            if not snap.is_point_in_time or snap.available_at is None:
                raise ValueError(
                    f"Non-point-in-time fundamental rejected in backtest for {symbol}"
                )
            if _pit_available_at_cutoff(snap.available_at, as_of, cutoff):
                valid.append(snap)
        if not valid:
            return None
        valid.sort(key=lambda s: _pit_sort_key(s.available_at))  # type: ignore[arg-type]
        return valid[-1]

    def _select_pit_event(
        self,
        symbol: str,
        as_of: date,
        pit_events: Optional[Mapping[str, Sequence[EventSnapshot]]],
        eval_cutoff_utc: Optional[datetime] = None,
    ) -> Optional[EventSnapshot]:
        if not pit_events or symbol not in pit_events:
            return None
        cutoff = eval_cutoff_utc or self._eval_cutoff_utc(as_of)
        valid = []
        for snap in pit_events[symbol]:
            if not snap.is_point_in_time or snap.available_at is None:
                raise ValueError(
                    f"Non-point-in-time event snapshot rejected in backtest for {symbol}"
                )
            if _pit_available_at_cutoff(snap.available_at, as_of, cutoff):
                valid.append(snap)
        if not valid:
            return None
        valid.sort(key=lambda s: _pit_sort_key(s.available_at))  # type: ignore[arg-type]
        return valid[-1]

    def evaluate_symbol_at_session(
        self,
        sym: str,
        sig_date: date,
        raw_prefix_df: pd.DataFrame,
        strategies: Sequence[StrategyPlugin],
        *,
        market_context: Optional[MarketContext] = None,
        fundamental: Optional[FundamentalSnapshot] = None,
        event: Optional[EventSnapshot] = None,
    ) -> Tuple[List[StrategyDecision], List[StrategyDecision]]:
        """
        与生产流水线保持同一“固定策略窗口 -> FeatureRegistry -> StrategyHost -> StandardRiskGate”口径，
        便于单日回放直接对比成交前候选与门禁结论。
        """
        registry = FeatureRegistry(self.profile_id)
        host = StrategyHost(self.profile_id, strategies)

        raw_prefix_view = ReadOnlyBarView(
            raw_prefix_df,
            symbol=sym,
            as_of_session=sig_date,
            adjustment_mode=self.adjustment_mode,
        )

        # 按策略固定窗口切分并复用同一窗口的计算结果
        by_window: Dict[int, set[str]] = {}
        strat_win: Dict[str, int] = {}
        for s in strategies:
            wb = canonical_strategy_window_bars(s.manifest)
            strat_win[s.manifest.strategy_id] = wb
            by_window.setdefault(wb, set()).update(s.manifest.required_features)

        computed: Dict[int, Tuple[ReadOnlyBarView, Dict[str, object]]] = {}
        for wb, feats_req in by_window.items():
            sliced = raw_prefix_view.tail(wb) if len(raw_prefix_view) > wb else raw_prefix_view
            enriched, summary = registry.compute_for_symbol(
                sliced,
                set(feats_req),
                market_context=market_context,
            )
            summary = dict(summary)
            summary["long_history_verified"] = True
            computed[wb] = (enriched, summary)

        contexts: Dict[str, DailyStrategyContext] = {}
        for s in strategies:
            sid = s.manifest.strategy_id
            v_s, f_s = computed[strat_win[sid]]
            contexts[sid] = DailyStrategyContext(
                profile_id=self.profile_id,
                symbol=sym,
                as_of_session=sig_date,
                bars=v_s,
                features=f_s,
                market_context=market_context,
                fundamentals=fundamental,
            )

        host_res = host.evaluate_symbol_with_contexts(contexts)
        matched = [d for d in host_res.decisions if d.matched]
        if not matched:
            return [], []

        if self.profile_id == STANDARD_EQUITY_PROFILE:
            fund_map = {sym: fundamental} if fundamental is not None else None
            ev_map = {sym: event} if event is not None else None
            passed, gated = self.risk_gate.filter_decisions(
                matched,
                market_context=market_context,
                fundamentals=fund_map,
                events=ev_map,
            )
            return passed, gated

        return matched, []

    def run_single_split(
        self,
        strategies: Sequence[StrategyPlugin],
        bars_by_symbol: Mapping[str, pd.DataFrame],
        *,
        start_date: date,
        end_date: date,
        delisted_dates: Optional[Mapping[str, date]] = None,
        pit_fundamentals: Optional[Mapping[str, Sequence[FundamentalSnapshot]]] = None,
        pit_events: Optional[Mapping[str, Sequence[EventSnapshot]]] = None,
        market_contexts_by_date: Optional[Mapping[date, MarketContext]] = None,
        split_name: str = "in_sample",
        boundary_policy: Optional[Literal["close_at_boundary", "exclude_crossing"]] = None,
    ) -> List[TradeRecord]:
        policy = boundary_policy or self.boundary_policy
        trades: List[TradeRecord] = []
        skipped: List[SkippedTrade] = []
        delisted_map = delisted_dates or {}

        for sym in sorted(bars_by_symbol.keys()):
            full_raw = bars_by_symbol[sym].copy()
            if full_raw.empty:
                continue
            full_raw = full_raw.sort_index()
            all_dates = [normalize_bar_date(idx) for idx in full_raw.index]
            has_bars_after_end = any(d > end_date for d in all_dates)

            # 严格截断至 end_date，确保任何样本外价格变更绝不影响本分段逐笔账与指标
            in_split_mask = [d <= end_date for d in all_dates]
            raw_df = full_raw.loc[in_split_mask]
            dates = [d for d in all_dates if d <= end_date]
            n = len(raw_df)
            if n < 2:
                continue

            next_free_idx = 0
            for i in range(n - 1):
                sig_date = dates[i]
                if sig_date < start_date or sig_date > end_date or i < next_free_idx:
                    continue

                eval_cutoff_utc = self._eval_cutoff_utc(sig_date)
                mctx = market_contexts_by_date.get(sig_date) if market_contexts_by_date else None
                fund = self._select_pit_fundamental(
                    sym, sig_date, pit_fundamentals, eval_cutoff_utc=eval_cutoff_utc
                )
                ev = self._select_pit_event(
                    sym, sig_date, pit_events, eval_cutoff_utc=eval_cutoff_utc
                )

                raw_prefix = raw_df.iloc[: i + 1]
                passed, _ = self.evaluate_symbol_at_session(
                    sym,
                    sig_date,
                    raw_prefix,
                    strategies,
                    market_context=mctx,
                    fundamental=fund,
                    event=ev,
                )
                if not passed:
                    continue

                # 确定性选取最高分策略信号
                passed.sort(key=lambda d: (-round(d.total_score, 6), d.strategy_id))
                best = passed[0]

                # 校验 D 后首个应交易会话是否存在可成交报价
                expected_next_session = self.session_resolver.next_trading_day(sig_date)
                entry_idx = i + 1
                entry_date = dates[entry_idx]
                if entry_date > end_date:
                    break

                if entry_date != expected_next_session:
                    skipped.append(
                        SkippedTrade(
                            symbol=sym,
                            strategy_id=best.strategy_id,
                            signal_date=sig_date,
                            expected_entry_date=expected_next_session,
                            actual_next_date=entry_date,
                            raw_open=None,
                            entry_price=None,
                            invalidation_level=best.invalidation_level,
                            stop_price=best.initial_stop,
                            target_price=best.target_price,
                            reason="MISSING_NEXT_SESSION_QUOTE",
                            split_name=split_name,
                        )
                    )
                    continue

                # 若策略要求排除可能跨越 end_date 边界的入场（用于严格训练隔离）
                if policy == "exclude_crossing":
                    remaining_sessions = self.session_resolver.trading_days_between(
                        entry_date, end_date
                    )
                    if remaining_sessions < self.max_holding_days:
                        skipped.append(
                            SkippedTrade(
                                symbol=sym,
                                strategy_id=best.strategy_id,
                                signal_date=sig_date,
                                expected_entry_date=expected_next_session,
                                actual_next_date=entry_date,
                                raw_open=float(raw_df.iloc[entry_idx]["Open"]),
                                entry_price=None,
                                invalidation_level=best.invalidation_level,
                                stop_price=best.initial_stop,
                                target_price=best.target_price,
                                reason="CROSSES_SPLIT_BOUNDARY",
                                split_name=split_name,
                            )
                        )
                        continue

                signal_close = float(raw_df.iloc[i]["Close"])
                raw_open = float(raw_df.iloc[entry_idx]["Open"])
                if (
                    not math.isfinite(signal_close)
                    or not math.isfinite(raw_open)
                    or signal_close <= 0
                    or raw_open <= 0
                ):
                    skipped.append(
                        SkippedTrade(
                            symbol=sym,
                            strategy_id=best.strategy_id,
                            signal_date=sig_date,
                            expected_entry_date=expected_next_session,
                            actual_next_date=entry_date,
                            raw_open=raw_open if math.isfinite(raw_open) else None,
                            entry_price=None,
                            invalidation_level=best.invalidation_level,
                            stop_price=best.initial_stop,
                            target_price=best.target_price,
                            reason="INVALID_OPEN_PRICE",
                            split_name=split_name,
                        )
                    )
                    continue

                c_rate = self.cost_model.total_one_way_cost_rate
                entry_price = raw_open * (1.0 + c_rate)
                stop_price = float(
                    best.initial_stop if best.initial_stop is not None else entry_price * 0.95
                )
                inval_price = best.invalidation_level
                target_price = best.target_price

                # 成交前规则校验：开盘及含费成交价与止损、失效位、目标、跳空和净 R/R 核验
                skip_reason: Optional[str] = None
                gap = (raw_open - signal_close) / signal_close
                if raw_open <= stop_price or entry_price <= stop_price:
                    skip_reason = "OPEN_BELOW_STOP"
                elif inval_price is not None and raw_open < float(inval_price):
                    skip_reason = "OPEN_BELOW_INVALIDATION"
                elif target_price is not None and (
                    raw_open >= float(target_price) or entry_price >= float(target_price)
                ):
                    skip_reason = "OPEN_BEYOND_TARGET"
                elif abs(gap) > self.cost_model.max_entry_gap_pct:
                    skip_reason = "EXCESSIVE_ENTRY_GAP"
                else:
                    risk_check = entry_price - stop_price
                    if risk_check <= 0:
                        skip_reason = "OPEN_BELOW_STOP"
                    elif target_price is not None:
                        net_target_exit = float(target_price) * (1.0 - c_rate)
                        net_rr = (net_target_exit - entry_price) / risk_check
                        if net_rr < self.cost_model.min_net_rr:
                            skip_reason = "INSUFFICIENT_NET_RR"

                if skip_reason is not None:
                    skipped.append(
                        SkippedTrade(
                            symbol=sym,
                            strategy_id=best.strategy_id,
                            signal_date=sig_date,
                            expected_entry_date=expected_next_session,
                            actual_next_date=entry_date,
                            raw_open=round(raw_open, 4),
                            entry_price=round(entry_price, 4),
                            invalidation_level=inval_price,
                            stop_price=round(stop_price, 4),
                            target_price=target_price,
                            reason=skip_reason,
                            split_name=split_name,
                        )
                    )
                    continue

                risk = entry_price - stop_price

                # 模拟持仓推进（严格限定在 <= end_date 的 n 根样本内）
                max_exit_idx = min(n - 1, entry_idx + self.max_holding_days)
                exit_idx = max_exit_idx
                exit_reason: ExitReason = "TIME_EXIT"
                raw_exit_price = float(raw_df.iloc[exit_idx]["Close"])

                sym_delist_date = delisted_map.get(sym)

                for j in range(entry_idx, max_exit_idx + 1):
                    bar_j = raw_df.iloc[j]
                    d_j = dates[j]
                    if sym_delist_date is not None and d_j >= sym_delist_date:
                        exit_idx = j
                        raw_exit_price = float(bar_j["Close"]) * (
                            1.0 - self.cost_model.delist_haircut_pct
                        )
                        exit_reason = "DELISTED"
                        break

                    low_j = float(bar_j["Low"])
                    high_j = float(bar_j["High"])
                    open_j = float(bar_j["Open"])

                    # 已有持仓遇隔夜跳空（j > entry_idx）按独立开盘跳空规则出场
                    if j > entry_idx:
                        if open_j <= stop_price:
                            exit_idx = j
                            raw_exit_price = open_j
                            exit_reason = "STOP_LOSS"
                            break
                        if target_price is not None and open_j >= float(target_price):
                            exit_idx = j
                            raw_exit_price = open_j
                            exit_reason = "TARGET"
                            break

                    # 同日盘中触碰按显式声明的撮合优先级处理
                    hit_stop = low_j <= stop_price
                    hit_target = target_price is not None and high_j >= float(target_price)
                    if self.same_bar_priority == "target_first":
                        if hit_target:
                            exit_idx = j
                            raw_exit_price = float(target_price)  # type: ignore[arg-type]
                            exit_reason = "TARGET"
                            break
                        if hit_stop:
                            exit_idx = j
                            raw_exit_price = stop_price
                            exit_reason = "STOP_LOSS"
                            break
                    else:
                        if hit_stop:
                            exit_idx = j
                            raw_exit_price = stop_price
                            exit_reason = "STOP_LOSS"
                            break
                        if hit_target:
                            exit_idx = j
                            raw_exit_price = float(target_price)  # type: ignore[arg-type]
                            exit_reason = "TARGET"
                            break

                    if j == max_exit_idx:
                        exit_idx = j
                        raw_exit_price = float(bar_j["Close"])
                        if j < entry_idx + self.max_holding_days:
                            exit_reason = (
                                "BOUNDARY_CLOSE" if has_bars_after_end else "END_OF_DATA"
                            )
                        else:
                            exit_reason = "TIME_EXIT"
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

        self.last_skipped_trades = skipped
        return trades

    def run_walk_forward(
        self,
        strategies: Sequence[StrategyPlugin],
        bars_by_symbol: Mapping[str, pd.DataFrame],
        splits: Sequence[WalkForwardSplit],
        *,
        delisted_dates: Optional[Mapping[str, date]] = None,
        pit_fundamentals: Optional[Mapping[str, Sequence[FundamentalSnapshot]]] = None,
        pit_events: Optional[Mapping[str, Sequence[EventSnapshot]]] = None,
        market_contexts_by_date: Optional[Mapping[date, MarketContext]] = None,
        boundary_policy: Optional[Literal["close_at_boundary", "exclude_crossing"]] = None,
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
                pit_events=pit_events,
                market_contexts_by_date=market_contexts_by_date,
                split_name=sp.name,
                boundary_policy=boundary_policy,
            )
        return out
