from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
import time
from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple
import numpy as np
import pandas as pd

from scanner.data_contract import (
    DataError,
    ReadOnlyBarView,
    SnapshotStatus,
    StageCoverage,
)
from scanner.data_quality import DataQualityGate, summarize_data_errors
from scanner.datasource import YahooFinanceDataSource
from scanner.feature_registry import FeatureRegistry
from scanner.fields import FieldKey
from scanner.fundamentals import FundamentalsProvider
from scanner.models.decision import StrategyDecision
from scanner.models.market_context import MarketContext
from scanner.models.profile import (
    EQUITY_PROFILES,
    MICROCAP_PROFILES,
    ProfileId,
)
from scanner.models.run_manifest import RunManifest
from scanner.models.setup import DailyStrategyContext
from scanner.providers.event_data import EventCalendarProvider
from scanner.providers.microcap_risk_data import MicrocapRiskDataProvider
from scanner.ranking import CandidateRanker, CandidateScore
from scanner.request_planner import RequestPlanner, canonical_strategy_window_bars
from scanner.risk.microcap_gate import MicrocapEligibilityGate
from scanner.risk.risk_gate import EVENT_SENSITIVE_FAMILIES, StandardRiskGate
from scanner.run_data_context import RunDataContext
from scanner.run_metrics import RunMetrics
from strategy.base import StrategyPlugin


@dataclass(frozen=True)
class ProfileExecutionResult:
    profile_id: ProfileId
    candidates: Tuple[CandidateScore, ...]
    all_matched_decisions: Tuple[StrategyDecision, ...]
    gated_out_decisions: Tuple[StrategyDecision, ...]
    errors: Tuple[DataError, ...]
    partial: bool
    partial_reasons: Tuple[str, ...] = field(default_factory=tuple)
    breadth_above_ma20_pct: Optional[float] = None
    breadth_above_ma50_pct: Optional[float] = None
    status: SnapshotStatus = "complete"
    coverage: Optional[StageCoverage] = None
    effective_market_context: Optional[MarketContext] = None
    breadth_above_ma20_ratio: Optional[float] = None
    breadth_above_ma50_ratio: Optional[float] = None
    breadth_sample_size: int = 0
    breadth_coverage_ratio: Optional[float] = None


def _cheap_gate_momentum_breakout(view: ReadOnlyBarView) -> bool:
    """
    MomentumBreakoutStrategy 的保守低成本前置门禁：
    仅检验策略自身必须满足且 65d 窗口即可确证的必要条件，避免误杀长窗候选。
    未知/NaN 字段一律放行，不把未知当作失败。
    """
    if len(view) < 2:
        return False
    last = view.last_row()
    prev = view.row(-2)
    close = float(last.get(FieldKey.CLOSE.value, 0.0))
    open_px = float(last.get(FieldKey.OPEN.value, 0.0))
    high = float(last.get(FieldKey.HIGH.value, 0.0))
    low = float(last.get(FieldKey.LOW.value, 0.0))
    prev_close = float(prev.get(FieldKey.CLOSE.value, 0.0))
    if prev_close <= 0 or close <= open_px:
        return False

    change_pct = (close - prev_close) / prev_close * 100.0
    gap_pct = (open_px - prev_close) / prev_close * 100.0
    if change_pct < 2.0 or gap_pct > 10.0:
        return False

    candle_range = high - low
    if candle_range > 0 and close < low + candle_range * 0.75:
        return False

    avg_dv_50 = last.get(FieldKey.AVG_DOLLAR_VOL_50.value)
    if avg_dv_50 is not None and not pd.isna(avg_dv_50) and float(avg_dv_50) < 10_000_000.0:
        return False

    vol_ratio_50 = last.get(FieldKey.VOL_RATIO_50.value)
    if vol_ratio_50 is not None and not pd.isna(vol_ratio_50) and float(vol_ratio_50) < 1.5:
        return False

    # 若今日收盘甚至未超过近 60 日历史最高收盘价，则绝无可能创 52 周或历史收盘新高
    closes = view.to_numpy(FieldKey.CLOSE.value)
    if len(closes) >= 2:
        prior_max_close = float(np.nanmax(closes[:-1]))
        if not np.isnan(prior_max_close) and close <= prior_max_close:
            return False

    return True


def _cheap_gate_growth_or_trend(view: ReadOnlyBarView, strategy_id: str) -> bool:
    """
    QualityGrowthTrend / TrendContinuation 的保守低成本前置门禁：
    使用各策略自身必需的 20 日均成交额与 MA50 站上条件；未知字段放行。
    """
    last = view.last_row()
    close = float(last.get(FieldKey.CLOSE.value, 0.0))
    open_px = float(last.get(FieldKey.OPEN.value, 0.0))
    ma20 = last.get(FieldKey.MA20.value)
    ma50 = last.get(FieldKey.MA50.value)
    avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)

    if avg_dv_20 is not None and not pd.isna(avg_dv_20) and float(avg_dv_20) < 5_000_000.0:
        return False
    if ma50 is not None and not pd.isna(ma50) and close <= float(ma50):
        return False

    if strategy_id == "trend_continuation":
        if close < 3.0:
            return False
        if ma20 is not None and not pd.isna(ma20) and ma50 is not None and not pd.isna(ma50):
            if float(ma20) < float(ma50):
                return False
        if close < open_px:
            return False

    return True


def _cheap_gate_mean_reversion(view: ReadOnlyBarView) -> bool:
    """
    MeanReversionExhaustionStrategy 的保守低成本前置门禁：
    检验价格、流动性、当日收阳、RSI 上限，以及近 25 日超卖或水下 MACD 收敛。
    """
    last = view.last_row()
    close = float(last.get(FieldKey.CLOSE.value, 0.0))
    open_px = float(last.get(FieldKey.OPEN.value, 0.0))
    ma5 = last.get(FieldKey.MA5.value)
    avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
    rsi_now = last.get(FieldKey.RSI14.value)

    if close < 3.0 or close < open_px:
        return False
    if avg_dv_20 is not None and not pd.isna(avg_dv_20) and float(avg_dv_20) < 5_000_000.0:
        return False
    if rsi_now is not None and not pd.isna(rsi_now) and float(rsi_now) > 60.0:
        return False

    # 1) RSI 底背离预筛选（留出短窗口预热容差）
    if (
        (ma5 is None or pd.isna(ma5) or close >= float(ma5) * 0.99)
        and FieldKey.RSI14.value in view.columns
    ):
        rsis = view.to_numpy(FieldKey.RSI14.value)[-min(25, len(view)) :]
        valid_rsis = rsis[~np.isnan(rsis)]
        if len(valid_rsis) > 0 and float(np.min(valid_rsis)) <= 32.0:
            return True

    # 2) 水下 MACD 底背离预筛选
    if (
        FieldKey.MACD_DIF.value in view.columns
        and FieldKey.MACD_DEA.value in view.columns
        and FieldKey.MACD_HISTOGRAM.value in view.columns
        and len(view) >= 3
    ):
        difs = view.to_numpy(FieldKey.MACD_DIF.value)[-3:]
        deas = view.to_numpy(FieldKey.MACD_DEA.value)[-3:]
        hists = view.to_numpy(FieldKey.MACD_HISTOGRAM.value)[-3:]
        if not (np.isnan(difs).any() or np.isnan(deas).any() or np.isnan(hists).any()):
            underwater = float(deas[-1]) < 0.05
            shrinking_or_cross = float(hists[-2]) < 0.0 and float(hists[-1]) > float(hists[-2])
            near_cross = float(difs[-1]) >= float(deas[-1]) - abs(float(deas[-1])) * 0.15
            if underwater and shrinking_or_cross and near_cross:
                return True

    return False


def _cheap_gate_large_cap_deep_value(view: ReadOnlyBarView) -> bool:
    """
    LargeCapDeepValueStrategy 保守低成本前置门禁：
    要求 Close >= $10、ADV20 >= $20M（未知放行）、当日收阳且接近/站上 MA5、近 10 日存在 RSI <= 34 超卖读数（含 2pt 预热容差）。
    """
    last = view.last_row()
    close = float(last.get(FieldKey.CLOSE.value, 0.0))
    open_px = float(last.get(FieldKey.OPEN.value, 0.0))
    ma5 = last.get(FieldKey.MA5.value)
    avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)

    if close < 10.0 or close <= open_px:
        return False
    if avg_dv_20 is not None and not pd.isna(avg_dv_20) and float(avg_dv_20) < 20_000_000.0:
        return False
    if ma5 is not None and not pd.isna(ma5) and close < float(ma5) * 0.995:
        return False
    if FieldKey.RSI14.value in view.columns:
        rsis = view.to_numpy(FieldKey.RSI14.value)[-min(10, len(view)) :]
        valid_rsis = rsis[~np.isnan(rsis)]
        if len(valid_rsis) > 0 and float(np.min(valid_rsis)) > 34.0:
            return False
    return True


def _cheap_gate_large_cap_macd_div(view: ReadOnlyBarView) -> bool:
    """
    LargeCapMacdDivergenceStrategy 保守低成本前置门禁：
    要求 Close >= $10、ADV20 >= $20M（未知放行）、当日不收阴、RSI <= 58，且水下 MACD 柱体收敛或金叉。
    """
    last = view.last_row()
    close = float(last.get(FieldKey.CLOSE.value, 0.0))
    open_px = float(last.get(FieldKey.OPEN.value, 0.0))
    avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
    rsi_now = last.get(FieldKey.RSI14.value)

    if close < 10.0 or close < open_px:
        return False
    if avg_dv_20 is not None and not pd.isna(avg_dv_20) and float(avg_dv_20) < 20_000_000.0:
        return False
    if rsi_now is not None and not pd.isna(rsi_now) and float(rsi_now) > 58.0:
        return False
    if (
        FieldKey.MACD_DIF.value in view.columns
        and FieldKey.MACD_DEA.value in view.columns
        and FieldKey.MACD_HISTOGRAM.value in view.columns
        and len(view) >= 3
    ):
        difs = view.to_numpy(FieldKey.MACD_DIF.value)[-3:]
        deas = view.to_numpy(FieldKey.MACD_DEA.value)[-3:]
        hists = view.to_numpy(FieldKey.MACD_HISTOGRAM.value)[-3:]
        if not (np.isnan(difs).any() or np.isnan(deas).any() or np.isnan(hists).any()):
            underwater = float(deas[-1]) < 0.05
            shrinking_or_cross = float(hists[-2]) < 0.0 and float(hists[-1]) > float(hists[-2])
            near_cross = float(difs[-1]) >= float(deas[-1]) - abs(float(deas[-1])) * 0.15
            return underwater and shrinking_or_cross and near_cross
    return True


def _cheap_gate_midcap_breakout(view: ReadOnlyBarView) -> bool:
    """
    MidcapVcpBreakoutStrategy / MidcapRsStage2BreakoutStrategy 保守低成本前置门禁：
    要求 Close >= $5、ADV20 >= $10M（未知放行）、站上 MA50、当日放量阳线突破近 20 日收盘平台。
    """
    if len(view) < 21:
        return False
    last = view.last_row()
    close = float(last.get(FieldKey.CLOSE.value, 0.0))
    open_px = float(last.get(FieldKey.OPEN.value, 0.0))
    ma50 = last.get(FieldKey.MA50.value)
    avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
    vol_ratio_20 = last.get(FieldKey.VOL_RATIO_20.value)

    if close < 5.0 or close <= open_px:
        return False
    if avg_dv_20 is not None and not pd.isna(avg_dv_20) and float(avg_dv_20) < 10_000_000.0:
        return False
    if ma50 is not None and not pd.isna(ma50) and close <= float(ma50):
        return False
    if vol_ratio_20 is not None and not pd.isna(vol_ratio_20) and float(vol_ratio_20) < 1.2:
        return False

    closes = view.to_numpy(FieldKey.CLOSE.value)
    prev_20_max = float(np.nanmax(closes[-21:-1]))
    if not np.isnan(prev_20_max) and close <= prev_20_max:
        return False
    return True


def _cheap_gate_needs_long_history(
    view: ReadOnlyBarView,
    strategy_ids: Tuple[str, ...],
) -> bool:
    """
    Stage B (65d) 分策略保守低成本门禁：
    只要任一活跃长周期策略无法在 65d 窗口中被确证淘汰，即放行补取长周期历史。
    """
    if view.empty or len(view) < 20 or not strategy_ids:
        return False

    for sid in strategy_ids:
        if sid == "momentum_breakout":
            if _cheap_gate_momentum_breakout(view):
                return True
        elif sid in ("quality_growth_trend", "trend_continuation"):
            if _cheap_gate_growth_or_trend(view, sid):
                return True
        elif sid == "mean_reversion_exhaustion":
            if _cheap_gate_mean_reversion(view):
                return True
        elif sid == "large_cap_deep_value":
            if _cheap_gate_large_cap_deep_value(view):
                return True
        elif sid == "large_cap_macd_div":
            if _cheap_gate_large_cap_macd_div(view):
                return True
        elif sid in ("midcap_vcp_breakout", "midcap_rs_stage2_breakout"):
            if _cheap_gate_midcap_breakout(view):
                return True
        else:
            # 未知自定义长周期策略保守放行
            return True

    return False


def _cheap_gate_microcap_stage_c(
    view: ReadOnlyBarView,
    strategy_ids: Tuple[str, ...] = (),
) -> bool:
    """
    Microcap Stage B (35d) 低成本预筛：
    - 兼容微盘旗形策略（温和收阳 0%~9% + 近 12 日存在 >=22% 脉冲幅度 + 成交额 >= $150K）；
    - 默认/传统低位起爆策略：当日收阳且涨幅 >= 4%、成交额 >= $200K。
    """
    if view.empty or len(view) < 2:
        return False
    last = view.last_row()
    prev = view.row(-2)
    close = float(last.get(FieldKey.CLOSE.value, 0.0))
    open_px = float(last.get(FieldKey.OPEN.value, 0.0))
    prev_close = float(prev.get(FieldKey.CLOSE.value, 0.0))
    dv = float(last.get(FieldKey.DOLLAR_VOLUME.value, 0.0))
    if prev_close <= 0 or close <= open_px:
        return False
    chg = (close - prev_close) / prev_close

    if "microcap_post_surge_flag" in strategy_ids:
        if 0.0 <= chg <= 0.09 and dv >= 150_000.0 and len(view) >= 12:
            highs = view.to_numpy(FieldKey.HIGH.value)[-12:]
            lows = view.to_numpy(FieldKey.LOW.value)[-12:]
            min_l = float(np.nanmin(lows))
            max_h = float(np.nanmax(highs))
            if min_l > 0 and (max_h - min_l) / min_l >= 0.22:
                return True

    if dv >= 200_000.0 and chg >= 0.04:
        return True
    return False


class StagedProfilePipeline:
    """
    单个 Profile 的分阶段扫描流水线：
    - standard-equity: 65d Stage B -> 宽度升级 & 活跃策略收敛 -> 265d Stage C (按策略保守预筛) ->
      Stage D 基本面 (仅 Growth 技术终选) -> 策略固定窗口独立评估 -> 独立事件日历补齐 ->
      StandardRiskGate -> CandidateRanker；
    - microcap-experimental: 风险数据补齐 (严格模式 Fail Closed) -> 35d/75d ->
      StrategyHost -> MicrocapEligibilityGate -> CandidateRanker。
    """

    def __init__(
        self,
        profile_id: ProfileId,
        strategies: Sequence[StrategyPlugin],
        datasource: YahooFinanceDataSource,
        quality_gate: DataQualityGate,
        run_context: RunDataContext,
        metrics: RunMetrics,
        *,
        fundamentals_provider: Optional[FundamentalsProvider] = None,
        event_provider: Optional[EventCalendarProvider] = None,
        microcap_risk_provider: Optional[MicrocapRiskDataProvider] = None,
        max_workers: int = 8,
        batch_size: int = 40,
        timeout_sec: float = 30.0,
        max_per_family: int = 5,
        top_n: int = 15,
        microcap_advisory_mode: bool = False,
        min_breadth_sample_size: int = 50,
        min_breadth_coverage: float = 0.70,
        enable_cross_family_bonus: bool = True,
        update_market_breadth: bool = True,
    ) -> None:
        self.profile_id: ProfileId = profile_id
        self.strategies = tuple(strategies)
        self.datasource = datasource
        self.quality_gate = quality_gate
        self.run_context = run_context
        self.metrics = metrics
        self.fundamentals_provider = fundamentals_provider
        self.event_provider = event_provider
        self.microcap_risk_provider = microcap_risk_provider
        self.max_workers = max(1, int(max_workers))
        self.batch_size = batch_size
        self.timeout_sec = timeout_sec
        self.microcap_advisory_mode = microcap_advisory_mode
        self.min_breadth_sample_size = min_breadth_sample_size
        self.min_breadth_coverage = min_breadth_coverage
        self.update_market_breadth = update_market_breadth

        from scanner.strategy_host import StrategyHost

        self.host = StrategyHost(profile_id, self.strategies)
        self.planner = RequestPlanner()
        self.feature_registry = FeatureRegistry(profile_id)
        self.standard_risk_gate = StandardRiskGate()
        self.microcap_gate = MicrocapEligibilityGate(advisory_mode=microcap_advisory_mode)
        self.ranker = CandidateRanker(
            profile_id=profile_id,
            max_per_family=max_per_family,
            top_n=top_n,
            enable_cross_family_bonus=enable_cross_family_bonus,
        )

    def _compute_stage_deadline(
        self,
        manifest: RunManifest,
        run_deadline: Optional[float],
    ) -> Optional[float]:
        clock = getattr(self.datasource, "_clock", time.monotonic)
        stage_dur = manifest.request_budget.max_stage_duration_seconds
        total_dur = manifest.request_budget.max_total_duration_seconds
        candidates: List[float] = []
        if run_deadline is not None:
            candidates.append(run_deadline)
        elif total_dur <= 0:
            return clock()
        if stage_dur <= 0:
            return clock()
        if stage_dur > 0:
            candidates.append(clock() + stage_dur)
        return min(candidates) if candidates else None

    def run(
        self,
        symbols: Sequence[str],
        manifest: RunManifest,
        market_context: Optional[MarketContext] = None,
        *,
        is_custom_watchlist: bool = False,
        run_deadline: Optional[float] = None,
    ) -> ProfileExecutionResult:
        pm = self.metrics.profile(self.profile_id)
        symbol_list = sorted(dict.fromkeys(symbols))
        pm.stage_pass_count["input"] = len(symbol_list)

        if not symbol_list or not self.strategies:
            return ProfileExecutionResult(
                profile_id=self.profile_id,
                candidates=(),
                all_matched_decisions=(),
                gated_out_decisions=(),
                errors=(),
                partial=False,
                status="complete",
                coverage=StageCoverage(
                    stage=f"{self.profile_id}:input",
                    expected=len(symbol_list),
                    valid=len(symbol_list),
                    data_failed=0,
                    budget_unprocessed=0,
                ),
                effective_market_context=market_context,
            )

        plan = self.planner.compile_profile_plan(
            self.profile_id,
            [s.manifest for s in self.strategies],
        )

        errors: List[DataError] = []
        partial = False
        partial_reasons: List[str] = []

        # ===== Microcap 前置风控：严格模式 Fail-Closed 拦截；观察模式跳过风控桩并标注待人工核查 =====
        active_symbols = list(symbol_list)
        if self.profile_id in MICROCAP_PROFILES:
            if self.microcap_advisory_mode:
                pm.stage_pass_count["microcap_eligible"] = len(active_symbols)
            else:
                t_m0 = time.perf_counter()
                if self.microcap_risk_provider is None:
                    pm.stage_pass_count["microcap_eligible"] = 0
                    pm.partial_scan = True
                    pm.partial_reasons.append("NO_MICROCAP_RISK_PROVIDER")
                    return ProfileExecutionResult(
                        profile_id=self.profile_id,
                        candidates=(),
                        all_matched_decisions=(),
                        gated_out_decisions=(),
                        errors=(
                            DataError(
                                symbol="*",
                                stage="microcap_risk",
                                code="NO_MICROCAP_RISK_PROVIDER",
                                message="Microcap risk provider not configured (Fail Closed)",
                            ),
                        ),
                        partial=True,
                        partial_reasons=("NO_MICROCAP_RISK_PROVIDER",),
                        status="failed",
                        coverage=StageCoverage(
                            stage=f"{self.profile_id}:microcap_risk",
                            expected=len(active_symbols),
                            valid=0,
                            data_failed=len(active_symbols),
                            budget_unprocessed=0,
                        ),
                        effective_market_context=market_context,
                    )

                m0_deadline = self._compute_stage_deadline(manifest, run_deadline)
                risk_snaps, risk_errs, risk_partial = self.microcap_risk_provider.fetch_risk_snapshots(
                    active_symbols,
                    deadline=m0_deadline,
                )
                for snap in risk_snaps.values():
                    self.run_context.put_microcap_risk(snap)
                errors.extend(risk_errs)
                pm.request_count["microcap_risk"] = self.microcap_risk_provider.requests_used
                if risk_partial:
                    partial = True
                    partial_reasons.append("MICROCAP_RISK_BUDGET_EXHAUSTED")

                eligible_syms, rejected_map = self.microcap_gate.filter_eligible_symbols(
                    active_symbols,
                    risk_snaps,
                    reference_time=manifest.observed_at,
                )
                for sym, reasons in rejected_map.items():
                    errors.append(
                        DataError(
                            symbol=sym,
                            stage="microcap_gate",
                            code="MICROCAP_INELIGIBLE",
                            message=";".join(reasons),
                        )
                    )
                active_symbols = eligible_syms
                pm.stage_pass_count["microcap_eligible"] = len(active_symbols)
                pm.record_latency("stage_m0_risk", (time.perf_counter() - t_m0) * 1000.0)

                if not active_symbols:
                    pm.partial_scan = partial
                    pm.partial_reasons.extend(partial_reasons)
                    return ProfileExecutionResult(
                        profile_id=self.profile_id,
                        candidates=(),
                        all_matched_decisions=(),
                        gated_out_decisions=(),
                        errors=tuple(errors),
                        partial=partial,
                        partial_reasons=tuple(partial_reasons),
                        status="partial" if partial else "complete",
                        coverage=StageCoverage(
                            stage=f"{self.profile_id}:microcap_gate",
                            expected=len(symbol_list),
                            valid=len(symbol_list) if not partial else 0,
                            data_failed=0,
                            budget_unprocessed=len(symbol_list) if partial else 0,
                            business_rejected=len(rejected_map),
                        ),
                        effective_market_context=market_context,
                    )

        # ===== Stage B: 中短周期历史 (standard=65d, microcap=35d) =====
        t_b = time.perf_counter()
        stage_b_deadline = self._compute_stage_deadline(manifest, run_deadline)
        need_b = self.run_context.symbols_needing_history(
            self.profile_id, active_symbols, plan.stage_b_days
        )
        before_calls = self.datasource.stats.total_calls
        before_fb = self.datasource.stats.fallback_calls
        before_429 = self.datasource.stats.rate_limit_calls
        stage_b_coverage: Optional[StageCoverage] = None
        stage_b_status: SnapshotStatus = "complete"

        if need_b:
            raw_b, err_b, part_b = self.datasource.fetch_histories_governed(
                need_b,
                days=plan.stage_b_days,
                batch_size=self.batch_size,
                timeout_sec=self.timeout_sec,
                stage=f"{self.profile_id}:stage_b_{plan.stage_b_days}d",
                allow_fallback=True,
                run_deadline=stage_b_deadline,
            )
            snap_b = self.quality_gate.validate_batch(
                raw_bars=raw_b,
                expected_symbols=need_b,
                as_of_session=manifest.as_of_session,
                expected_adjustment_mode=manifest.adjustment_mode,
                provider=self.datasource.provider_name,
                stage=f"{self.profile_id}:stage_b",
                partial=part_b,
                upstream_errors=err_b,
            )
            for sym, view in snap_b.bars.items():
                self.run_context.put_history(self.profile_id, sym, plan.stage_b_days, view)
            errors.extend(snap_b.errors)
            if snap_b.errors:
                b_err_counts, b_err_summary = summarize_data_errors(snap_b.errors)
                for code, cnt in b_err_counts.items():
                    pm.error_counts[code] = pm.error_counts.get(code, 0) + cnt
                print(f"[INFO] {self.profile_id} Stage B 数据质量明细: {b_err_summary}")
            pm.stale_symbol_count += len(snap_b.stale_symbols)
            stage_b_coverage = snap_b.coverage
            stage_b_status = snap_b.status
            if snap_b.partial or snap_b.status != "complete":
                partial = True
                if snap_b.status == "failed":
                    partial_reasons.append("STAGE_B_FAILED")
                else:
                    partial_reasons.append("STAGE_B_PARTIAL")

        pm.request_count[f"stage_b_{plan.stage_b_days}d"] = (
            self.datasource.stats.total_calls - before_calls
        )
        pm.fallback_count += self.datasource.stats.fallback_calls - before_fb
        pm.rate_limit_count += self.datasource.stats.rate_limit_calls - before_429

        # 计算 Stage B 固定窗口视图与特征，并用独立分母统计 MA20 / MA50 市场宽度
        stage_b_raw_views: Dict[str, ReadOnlyBarView] = {}
        stage_b_views: Dict[str, ReadOnlyBarView] = {}
        stage_b_features_map: Dict[str, Dict[str, object]] = {}
        above_ma20_cnt = 0
        valid_ma20_cnt = 0
        above_ma50_cnt = 0
        valid_ma50_cnt = 0

        for sym in active_symbols:
            raw_view = self.run_context.get_history(self.profile_id, sym, plan.stage_b_days)
            if raw_view is None:
                continue
            # 固定 Stage B 窗口上限，避免预缓存长视图干扰短周期指标预热
            fixed_b_raw = (
                raw_view.tail(plan.stage_b_days)
                if len(raw_view) > plan.stage_b_days
                else raw_view
            )
            stage_b_raw_views[sym] = fixed_b_raw
            enriched, feat_summary = self.feature_registry.compute_for_symbol(
                fixed_b_raw,
                set(plan.stage_b_features),
                market_context=market_context,
            )
            stage_b_views[sym] = enriched
            stage_b_features_map[sym] = feat_summary

            if self.profile_id in EQUITY_PROFILES:
                last = enriched.last_row()
                c = last.get(FieldKey.CLOSE.value)
                m20 = last.get(FieldKey.MA20.value)
                m50 = last.get(FieldKey.MA50.value)
                if c is not None and not pd.isna(c):
                    c_f = float(c)
                    if m20 is not None and not pd.isna(m20):
                        valid_ma20_cnt += 1
                        if c_f > float(m20):
                            above_ma20_cnt += 1
                    if m50 is not None and not pd.isna(m50):
                        valid_ma50_cnt += 1
                        if c_f > float(m50):
                            above_ma50_cnt += 1

        pm.stage_pass_count["stage_b"] = len(stage_b_views)
        pm.record_latency("stage_b", (time.perf_counter() - t_b) * 1000.0)

        breadth_ma20_ratio = (
            above_ma20_cnt / valid_ma20_cnt if valid_ma20_cnt > 0 else None
        )
        breadth_ma50_ratio = (
            above_ma50_cnt / valid_ma50_cnt if valid_ma50_cnt > 0 else None
        )
        breadth_ma20 = (
            round(breadth_ma20_ratio * 100.0, 1) if breadth_ma20_ratio is not None else None
        )
        breadth_ma50 = (
            round(breadth_ma50_ratio * 100.0, 1) if breadth_ma50_ratio is not None else None
        )
        breadth_cov_ratio = (
            valid_ma50_cnt / len(active_symbols) if active_symbols else None
        )

        # 若 Stage B 全部预期标的均无有效行情，直接上报 failed 状态
        if active_symbols and not stage_b_views:
            pm.partial_scan = True
            if "STAGE_B_FAILED" not in partial_reasons:
                partial_reasons.append("STAGE_B_FAILED")
            pm.partial_reasons.extend(partial_reasons)
            return ProfileExecutionResult(
                profile_id=self.profile_id,
                candidates=(),
                all_matched_decisions=(),
                gated_out_decisions=(),
                errors=tuple(errors),
                partial=True,
                partial_reasons=tuple(dict.fromkeys(partial_reasons)),
                status="failed",
                coverage=stage_b_coverage
                or StageCoverage(
                    stage=f"{self.profile_id}:stage_b",
                    expected=len(active_symbols),
                    valid=0,
                    data_failed=len(active_symbols),
                    budget_unprocessed=0,
                ),
                effective_market_context=market_context,
            )

        # 若主权益 Profile 计算出有效市场宽度且启用宽度升级，按代表性规则更新唯一真源 effective_market_ctx
        effective_market_ctx = market_context
        if (
            self.profile_id in EQUITY_PROFILES
            and self.update_market_breadth
            and market_context is not None
            and market_context.raw_regime is not None
            and hasattr(market_context.raw_regime, "to_market_context")
        ):
            effective_market_ctx = market_context.raw_regime.to_market_context(
                above_ma20_count=above_ma20_cnt,
                valid_ma20_count=valid_ma20_cnt,
                above_ma50_count=above_ma50_cnt,
                valid_ma50_count=valid_ma50_cnt,
                expected_breadth_count=len(active_symbols),
                min_breadth_sample_size=self.min_breadth_sample_size,
                min_breadth_coverage=self.min_breadth_coverage,
                is_custom_watchlist=is_custom_watchlist,
            )

        # 按当前有效 Regime 预裁剪被门禁拦截的策略族，避免发起无效长周期与基本面请求
        if self.profile_id in EQUITY_PROFILES and effective_market_ctx is not None:
            allowed_families = self.standard_risk_gate.allowed_families(effective_market_ctx)
            active_strategies = tuple(
                s for s in self.strategies if s.manifest.family in allowed_families
            )
            blocked_strategy_count = len(self.strategies) - len(active_strategies)
            if blocked_strategy_count > 0:
                pm.stage_pass_count["regime_blocked_strategies"] = blocked_strategy_count
            active_plan = self.planner.compile_profile_plan(
                self.profile_id,
                [s.manifest for s in active_strategies],
            )
        else:
            active_strategies = self.strategies
            active_plan = plan

        # ===== Stage C: 长周期历史按需补取（独立存储，不覆盖 Stage B 短周期视图）=====
        stage_c_raw_views: Dict[str, ReadOnlyBarView] = {}
        stage_c_verified_symbols: Set[str] = set()

        if active_plan.stage_c_days is not None and active_plan.long_strategy_ids:
            t_c = time.perf_counter()
            stage_c_deadline = self._compute_stage_deadline(manifest, run_deadline)
            if self.profile_id in EQUITY_PROFILES:
                stage_c_candidates = [
                    sym
                    for sym, v in stage_b_views.items()
                    if _cheap_gate_needs_long_history(v, active_plan.long_strategy_ids)
                ]
            else:
                stage_c_candidates = [
                    sym
                    for sym, v in stage_b_views.items()
                    if _cheap_gate_microcap_stage_c(v, active_plan.long_strategy_ids)
                ]

            need_c = self.run_context.symbols_needing_history(
                self.profile_id, stage_c_candidates, active_plan.stage_c_days
            )

            c_before_calls = self.datasource.stats.total_calls
            c_before_fb = self.datasource.stats.fallback_calls
            c_before_429 = self.datasource.stats.rate_limit_calls

            if need_c:
                raw_c, err_c, part_c = self.datasource.fetch_histories_governed(
                    need_c,
                    days=active_plan.stage_c_days,
                    batch_size=self.batch_size,
                    timeout_sec=self.timeout_sec,
                    stage=f"{self.profile_id}:stage_c_{active_plan.stage_c_days}d",
                    allow_fallback=True,
                    run_deadline=stage_c_deadline,
                )
                snap_c = self.quality_gate.validate_batch(
                    raw_bars=raw_c,
                    expected_symbols=need_c,
                    as_of_session=manifest.as_of_session,
                    expected_adjustment_mode=manifest.adjustment_mode,
                    provider=self.datasource.provider_name,
                    stage=f"{self.profile_id}:stage_c",
                    partial=part_c,
                    upstream_errors=err_c,
                )
                for sym, view in snap_c.bars.items():
                    self.run_context.put_history(
                        self.profile_id, sym, active_plan.stage_c_days, view
                    )
                    stage_c_raw_views[sym] = view
                    stage_c_verified_symbols.add(sym)
                errors.extend(snap_c.errors)
                pm.stale_symbol_count += len(snap_c.stale_symbols)
                if snap_c.partial or snap_c.status != "complete":
                    partial = True
                    partial_reasons.append("STAGE_C_PARTIAL")

            pm.request_count[f"stage_c_{active_plan.stage_c_days}d"] = (
                self.datasource.stats.total_calls - c_before_calls
            )
            pm.fallback_count += self.datasource.stats.fallback_calls - c_before_fb
            pm.rate_limit_count += self.datasource.stats.rate_limit_calls - c_before_429

            # 复用此前已在 RunDataContext 中具备 >= stage_c_days 的长视图
            for sym in stage_c_candidates:
                if sym not in stage_c_raw_views:
                    existing_c = self.run_context.get_history(
                        self.profile_id, sym, active_plan.stage_c_days
                    )
                    if existing_c is not None:
                        stage_c_raw_views[sym] = existing_c
                        stage_c_verified_symbols.add(sym)

            pm.stage_pass_count["stage_c"] = len(stage_c_raw_views)
            pm.record_latency("stage_c", (time.perf_counter() - t_c) * 1000.0)
        else:
            pm.stage_pass_count["stage_c"] = 0

        # 为每个活跃策略按固定窗口长度准备特征视图（按 (symbol, window_bars) 复用，互不污染）
        strategy_windows: Dict[str, int] = {
            s.manifest.strategy_id: canonical_strategy_window_bars(s.manifest)
            for s in active_strategies
        }
        window_features_needed: Dict[int, Set[str]] = {}
        for s in active_strategies:
            wb = strategy_windows[s.manifest.strategy_id]
            window_features_needed.setdefault(wb, set()).update(s.manifest.required_features)

        def _build_strategy_view_and_features(
            sym: str,
            win_bars: int,
            cache: Dict[Tuple[str, int], Tuple[ReadOnlyBarView, Dict[str, object]]],
        ) -> Tuple[ReadOnlyBarView, Dict[str, object]]:
            key = (sym, win_bars)
            if key in cache:
                return cache[key]

            is_short_win = win_bars <= plan.stage_b_days
            if is_short_win:
                if win_bars == plan.stage_b_days and sym in stage_b_views:
                    feats = dict(stage_b_features_map.get(sym, {}))
                    feats["long_history_verified"] = True
                    res = (stage_b_views[sym], feats)
                    cache[key] = res
                    return res
                base_raw = stage_b_raw_views[sym]
                sliced = base_raw.tail(win_bars) if len(base_raw) > win_bars else base_raw
                enriched, feats = self.feature_registry.compute_for_symbol(
                    sliced,
                    set(window_features_needed[win_bars]),
                    market_context=effective_market_ctx,
                )
                feats = dict(feats)
                feats["long_history_verified"] = True
                res = (enriched, feats)
                cache[key] = res
                return res

            # 长窗口策略：仅使用已核验的 Stage C 原始行情；缺失时明确标记 long_history_verified=False
            if sym in stage_c_raw_views:
                base_raw = stage_c_raw_views[sym]
                sliced = base_raw.tail(win_bars) if len(base_raw) > win_bars else base_raw
                enriched, feats = self.feature_registry.compute_for_symbol(
                    sliced,
                    set(window_features_needed[win_bars]),
                    market_context=effective_market_ctx,
                )
                feats = dict(feats)
                feats["long_history_verified"] = True
                res = (enriched, feats)
                cache[key] = res
                return res

            # 长历史未取到或未通过前置预筛：返回 Stage B 视图并明确标注 long_history_verified=False
            base_raw = stage_b_raw_views[sym]
            enriched, feats = self.feature_registry.compute_for_symbol(
                base_raw,
                set(window_features_needed[win_bars]),
                market_context=effective_market_ctx,
            )
            feats = dict(feats)
            feats["long_history_verified"] = False
            res = (enriched, feats)
            cache[key] = res
            return res

        window_cache: Dict[Tuple[str, int], Tuple[ReadOnlyBarView, Dict[str, object]]] = {}

        # ===== Stage D: 昂贵数据后置——仅对活跃放行且通过技术面门禁的候选请求基本面 =====
        if (
            self.profile_id in EQUITY_PROFILES
            and active_plan.needs_fundamentals
            and self.fundamentals_provider is not None
        ):
            t_d = time.perf_counter()
            stage_d_deadline = self._compute_stage_deadline(manifest, run_deadline)
            growth_plugins = [
                s
                for s in active_strategies
                if s.manifest.strategy_id in active_plan.fundamental_strategy_ids
            ]
            growth_finalists: List[str] = []
            for sym in sorted(stage_b_raw_views.keys()):
                for gp in growth_plugins:
                    win_b = strategy_windows[gp.manifest.strategy_id]
                    view_g, feats_g = _build_strategy_view_and_features(
                        sym, win_b, window_cache
                    )
                    ctx_tech = DailyStrategyContext(
                        profile_id=self.profile_id,
                        symbol=sym,
                        as_of_session=manifest.as_of_session,
                        bars=view_g,
                        features=feats_g,
                        market_context=effective_market_ctx,
                    )
                    if hasattr(gp, "passes_technical_gate"):
                        ok, _, _ = gp.passes_technical_gate(ctx_tech)
                        if ok:
                            growth_finalists.append(sym)
                            break
                    else:
                        growth_finalists.append(sym)
                        break

            pm.stage_pass_count["stage_d_growth_finalists"] = len(growth_finalists)
            if growth_finalists:
                snaps, f_errs, f_partial = self.fundamentals_provider.fetch_batch(
                    growth_finalists,
                    as_of_session=manifest.as_of_session,
                    require_point_in_time=False,
                    deadline=stage_d_deadline,
                )
                for snap in snaps.values():
                    self.run_context.put_fundamental(snap)
                errors.extend(f_errs)
                if f_partial:
                    partial = True
                    if getattr(self.fundamentals_provider, "auth_blocked", False):
                        partial_reasons.append("FUNDAMENTALS_AUTH_BLOCKED")
                    else:
                        partial_reasons.append("FUNDAMENTALS_BUDGET_EXHAUSTED")
                pm.request_count["fundamentals"] = self.fundamentals_provider.requests_used
            pm.record_latency("stage_d_fundamentals", (time.perf_counter() - t_d) * 1000.0)
        elif self.profile_id in EQUITY_PROFILES and plan.needs_fundamentals:
            pm.stage_pass_count["stage_d_growth_finalists"] = 0

        # ===== 策略执行阶段 (StrategyHost 异常隔离 + 每策略独立固定窗口) =====
        t_eval = time.perf_counter()
        all_decisions: List[StrategyDecision] = []
        if len(active_strategies) == len(self.strategies):
            eval_host = self.host
        else:
            from scanner.strategy_host import StrategyHost

            eval_host = StrategyHost(self.profile_id, active_strategies)

        eval_symbols = sorted(stage_b_raw_views.keys())

        def _eval_one(sym: str) -> Tuple[Tuple[StrategyDecision, ...], Tuple[DataError, ...]]:
            local_cache: Dict[Tuple[str, int], Tuple[ReadOnlyBarView, Dict[str, object]]] = {}
            contexts_by_sid: Dict[str, DailyStrategyContext] = {}
            fund_snap = (
                self.run_context.get_fundamental(sym, profile_id=self.profile_id)
                if self.profile_id in EQUITY_PROFILES
                else None
            )
            mc_risk = (
                self.run_context.get_microcap_risk(sym, profile_id=self.profile_id)
                if self.profile_id in MICROCAP_PROFILES
                else None
            )
            for s in active_strategies:
                sid = s.manifest.strategy_id
                wb = strategy_windows[sid]
                if (sym, wb) in window_cache:
                    view_s, feats_s = window_cache[(sym, wb)]
                else:
                    view_s, feats_s = _build_strategy_view_and_features(sym, wb, local_cache)
                contexts_by_sid[sid] = DailyStrategyContext(
                    profile_id=self.profile_id,
                    symbol=sym,
                    as_of_session=manifest.as_of_session,
                    bars=view_s,
                    features=feats_s,
                    market_context=effective_market_ctx,
                    fundamentals=fund_snap,
                    microcap_risk=mc_risk,
                )
            host_res = eval_host.evaluate_symbol_with_contexts(contexts_by_sid)
            return host_res.decisions, host_res.errors

        if self.max_workers <= 1 or len(eval_symbols) <= 1:
            for sym in eval_symbols:
                decs, errs = _eval_one(sym)
                all_decisions.extend(decs)
                errors.extend(errs)
        else:
            with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
                futures = [executor.submit(_eval_one, sym) for sym in eval_symbols]
                for fut in as_completed(futures):
                    decs, errs = fut.result()
                    all_decisions.extend(decs)
                    errors.extend(errs)

        pm.strategy_error_count = sum(1 for e in errors if e.code == "STRATEGY_ERROR")
        pm.record_latency("strategy_eval", (time.perf_counter() - t_eval) * 1000.0)

        # ===== 独立事件/财报日历补齐（在 Top N 排序之前，不依赖 Growth 开关）=====
        matched_raw = [d for d in all_decisions if d.matched]
        if (
            self.profile_id in EQUITY_PROFILES
            and self.event_provider is not None
            and matched_raw
        ):
            event_syms = sorted(
                {
                    d.symbol
                    for d in matched_raw
                    if d.family in EVENT_SENSITIVE_FAMILIES
                }
            )
            if event_syms:
                t_ev = time.perf_counter()
                ev_deadline = self._compute_stage_deadline(manifest, run_deadline)
                ev_snaps, ev_errs, ev_partial = self.event_provider.fetch_batch(
                    event_syms,
                    as_of_session=manifest.as_of_session,
                    require_point_in_time=False,
                    existing_fundamentals=self.run_context.fundamentals,
                    deadline=ev_deadline,
                )
                for ev_snap in ev_snaps.values():
                    self.run_context.put_event(ev_snap)
                errors.extend(ev_errs)
                pm.request_count["events"] = self.event_provider.requests_used
                pm.stage_pass_count["event_checked_candidates"] = len(event_syms)
                if ev_partial:
                    partial = True
                    partial_reasons.append("EVENTS_PARTIAL")
                pm.record_latency("stage_events", (time.perf_counter() - t_ev) * 1000.0)

        # ===== Risk Gate + Deterministic Ranker =====
        if self.profile_id in EQUITY_PROFILES:
            passed_decisions, gated_out = self.standard_risk_gate.filter_decisions(
                matched_raw,
                market_context=effective_market_ctx,
                fundamentals=self.run_context.fundamentals,
                events=self.run_context.events,
            )
        else:
            passed_decisions, gated_out = self.microcap_gate.filter_decisions(
                matched_raw,
                risk_snapshots=self.run_context.microcap_risk,
                reference_time=manifest.observed_at,
            )

        sectors: Dict[str, str] = {}
        for sym, meta in self.run_context.universe_metadata.items():
            sec = str(meta.get("sector", "")).strip()
            if sec:
                sectors[sym] = sec
        for sym, snap in self.run_context.fundamentals.items():
            if snap.sector:
                sectors[sym] = snap.sector
        ranked_candidates = self.ranker.rank(passed_decisions, sectors_by_symbol=sectors)

        for cand in ranked_candidates:
            pm.candidate_count_by_family[cand.primary_family] = (
                pm.candidate_count_by_family.get(cand.primary_family, 0) + 1
            )

        reuse_map = self.run_context.reuse_summary().get(self.profile_id, {})
        pm.in_run_reuse_count.update(reuse_map)
        dedup_reasons = tuple(dict.fromkeys(partial_reasons))
        pm.partial_scan = partial
        pm.partial_reasons.extend(dedup_reasons)

        final_status: SnapshotStatus
        if stage_b_status == "failed":
            final_status = "failed"
        elif partial:
            final_status = "partial"
        else:
            final_status = "complete"

        final_coverage = stage_b_coverage or StageCoverage(
            stage=f"{self.profile_id}:stage_b",
            expected=len(active_symbols),
            valid=len(stage_b_views),
            data_failed=max(0, len(active_symbols) - len(stage_b_views)),
            budget_unprocessed=0,
        )

        return ProfileExecutionResult(
            profile_id=self.profile_id,
            candidates=ranked_candidates,
            all_matched_decisions=tuple(passed_decisions),
            gated_out_decisions=tuple(gated_out),
            errors=tuple(errors),
            partial=partial,
            partial_reasons=dedup_reasons,
            breadth_above_ma20_pct=breadth_ma20,
            breadth_above_ma50_pct=breadth_ma50,
            status=final_status,
            coverage=final_coverage,
            effective_market_context=effective_market_ctx,
            breadth_above_ma20_ratio=breadth_ma20_ratio,
            breadth_above_ma50_ratio=breadth_ma50_ratio,
            breadth_sample_size=valid_ma50_cnt,
            breadth_coverage_ratio=breadth_cov_ratio,
        )
