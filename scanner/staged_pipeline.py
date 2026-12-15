from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
import time
from typing import Dict, List, Mapping, Optional, Sequence, Tuple
import numpy as np
import pandas as pd

from scanner.data_contract import DataError, ReadOnlyBarView
from scanner.data_quality import DataQualityGate
from scanner.datasource import YahooFinanceDataSource
from scanner.feature_registry import FeatureRegistry
from scanner.fields import FieldKey
from scanner.fundamentals import FundamentalsProvider
from scanner.models.decision import StrategyDecision
from scanner.models.market_context import MarketContext
from scanner.models.profile import (
    MICROCAP_EXPERIMENTAL_PROFILE,
    ProfileId,
    STANDARD_EQUITY_PROFILE,
)
from scanner.models.run_manifest import RunManifest
from scanner.models.setup import DailyStrategyContext
from scanner.providers.microcap_risk_data import MicrocapRiskDataProvider
from scanner.ranking import CandidateRanker, CandidateScore
from scanner.request_planner import RequestPlanner
from scanner.risk.microcap_gate import MicrocapEligibilityGate
from scanner.risk.risk_gate import StandardRiskGate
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


def _cheap_gate_needs_long_history(
    view: ReadOnlyBarView,
    strategy_ids: Tuple[str, ...],
) -> bool:
    """
    Stage B (60d) 低成本门禁：
    判断是否值得为该股票发起更长周期的历史请求。
    绝大多数弱势/低流动性股票在 60 日阶段即被淘汰，大幅减少长周期下载量。
    """
    if view.empty or len(view) < 20 or not strategy_ids:
        return False
    last = view.last_row()
    close = float(last.get(FieldKey.CLOSE.value, 0.0))
    open_px = float(last.get(FieldKey.OPEN.value, 0.0))
    ma5 = last.get(FieldKey.MA5.value)
    ma50 = last.get(FieldKey.MA50.value)
    avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
    if pd.isna(avg_dv_20) or float(avg_dv_20) < 3_000_000.0:
        return False

    has_mean_rev = "mean_reversion_exhaustion" in strategy_ids
    has_trend_long = any(sid != "mean_reversion_exhaustion" for sid in strategy_ids)

    # 超跌背离策略（120d）收紧预筛选：仅放行当日收阳且近期出现过深度超卖或水下 MACD 转强的标的
    if has_mean_rev:
        rsi_now = last.get(FieldKey.RSI14.value)
        if (
            close >= 3.0
            and float(avg_dv_20) >= 5_000_000.0
            and close >= open_px
            and rsi_now is not None
            and not pd.isna(rsi_now)
            and float(rsi_now) <= 60.0
        ):
            # 1) RSI 底背离预筛选：收复 MA5 附近且近 25 日内曾进入超卖区（留出短窗口 Wilder 预热容差）
            if (
                ma5 is not None
                and not pd.isna(ma5)
                and close >= float(ma5) * 0.99
                and FieldKey.RSI14.value in view.columns
            ):
                rsis = view.to_numpy(FieldKey.RSI14.value)[-min(25, len(view)) :]
                valid_rsis = rsis[~np.isnan(rsis)]
                if len(valid_rsis) > 0 and float(np.min(valid_rsis)) <= 32.0:
                    return True

            # 2) 水下 MACD 底背离预筛选：DEA 位于零轴下方附近且柱体收敛/即将金叉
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

    # 趋势/突破/成长类长周期策略（260d）：仅当有非超跌类长周期策略启用时才放行
    if has_trend_long:
        if ma50 is not None and not pd.isna(ma50) and close >= float(ma50) * 0.97:
            return True

        highs = view.to_numpy(FieldKey.HIGH.value)
        if len(highs) >= 20:
            recent_high = float(highs[-min(60, len(highs)) :].max())
            if recent_high > 0 and close >= recent_high * 0.85:
                return True

    return False


def _cheap_gate_microcap_stage_c(view: ReadOnlyBarView) -> bool:
    """
    Microcap Stage B (35d) 低成本预筛：
    仅对当日收阳且涨幅 >= 4%、成交额 >= $200,000 的微盘异动候选补取 75d 历史，
    将绝大多数死寂/下跌微盘挡在 Stage C 之外。
    """
    if view.empty or len(view) < 2:
        return False
    last = view.last_row()
    prev = view.row(-2)
    close = float(last.get(FieldKey.CLOSE.value, 0.0))
    open_px = float(last.get(FieldKey.OPEN.value, 0.0))
    prev_close = float(prev.get(FieldKey.CLOSE.value, 0.0))
    dv = float(last.get(FieldKey.DOLLAR_VOLUME.value, 0.0))
    if prev_close <= 0 or close <= open_px or dv < 200_000.0:
        return False
    return (close - prev_close) / prev_close >= 0.04


class StagedProfilePipeline:
    """
    单个 Profile 的分阶段扫描流水线：
    - standard-equity: 60d Stage B -> 淘汰筛选 + 短周期策略 -> 260d Stage C (仅长期幸存者) ->
      Stage D 基本面 (仅 Growth 技术面终选者) -> StrategyHost -> StandardRiskGate -> CandidateRanker；
    - microcap-experimental: 风险数据补齐 -> MicrocapEligibilityGate (Fail Closed) ->
      30d/70d -> StrategyHost -> MicrocapEligibilityGate -> CandidateRanker。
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
        microcap_risk_provider: Optional[MicrocapRiskDataProvider] = None,
        max_workers: int = 8,
        batch_size: int = 40,
        timeout_sec: float = 30.0,
        max_per_family: int = 5,
        top_n: int = 15,
        microcap_advisory_mode: bool = False,
    ) -> None:
        self.profile_id: ProfileId = profile_id
        self.strategies = tuple(strategies)
        self.datasource = datasource
        self.quality_gate = quality_gate
        self.run_context = run_context
        self.metrics = metrics
        self.fundamentals_provider = fundamentals_provider
        self.microcap_risk_provider = microcap_risk_provider
        self.max_workers = max(1, int(max_workers))
        self.batch_size = batch_size
        self.timeout_sec = timeout_sec
        self.microcap_advisory_mode = microcap_advisory_mode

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
        )

    def run(
        self,
        symbols: Sequence[str],
        manifest: RunManifest,
        market_context: Optional[MarketContext] = None,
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
            )

        plan = self.planner.compile_profile_plan(
            self.profile_id,
            [s.manifest for s in self.strategies],
        )

        errors: List[DataError] = []
        partial = False
        partial_reasons: List[str] = []

        # ===== Microcap 前置风控：严格模式 Fail-Closed 拦截；观察模式跳过未配置风控桩并标注待人工核查 =====
        active_symbols = list(symbol_list)
        if self.profile_id == MICROCAP_EXPERIMENTAL_PROFILE:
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
                    )

                risk_snaps, risk_errs, risk_partial = self.microcap_risk_provider.fetch_risk_snapshots(active_symbols)
                for snap in risk_snaps.values():
                    self.run_context.put_microcap_risk(snap)
                errors.extend(risk_errs)
                pm.request_count["microcap_risk"] = self.microcap_risk_provider.requests_used
                if risk_partial:
                    partial = True
                    partial_reasons.append("MICROCAP_RISK_BUDGET_EXHAUSTED")

                eligible_syms, rejected_map = self.microcap_gate.filter_eligible_symbols(
                    active_symbols, risk_snaps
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
                    )

        # ===== Stage B: 中短周期历史 (standard=65d, microcap=35d) =====
        t_b = time.perf_counter()
        need_b = self.run_context.symbols_needing_history(
            self.profile_id, active_symbols, plan.stage_b_days
        )
        before_calls = self.datasource.stats.total_calls
        before_fb = self.datasource.stats.fallback_calls
        before_429 = self.datasource.stats.rate_limit_calls

        if need_b:
            raw_b, err_b, part_b = self.datasource.fetch_histories_governed(
                need_b,
                days=plan.stage_b_days,
                batch_size=self.batch_size,
                timeout_sec=self.timeout_sec,
                stage=f"{self.profile_id}:stage_b_{plan.stage_b_days}d",
                allow_fallback=True,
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
            pm.stale_symbol_count += len(snap_b.stale_symbols)
            if snap_b.partial:
                partial = True
                partial_reasons.append("STAGE_B_PARTIAL")

        pm.request_count[f"stage_b_{plan.stage_b_days}d"] = (
            self.datasource.stats.total_calls - before_calls
        )
        pm.fallback_count += self.datasource.stats.fallback_calls - before_fb
        pm.rate_limit_count += self.datasource.stats.rate_limit_calls - before_429

        # 计算 Stage B 特征并顺带统计市场宽度 (standard-equity)
        stage_b_views: Dict[str, ReadOnlyBarView] = {}
        stage_b_features_map: Dict[str, Dict[str, object]] = {}
        above_ma20_cnt = 0
        above_ma50_cnt = 0
        breadth_total = 0

        for sym in active_symbols:
            view = self.run_context.get_history(self.profile_id, sym, plan.stage_b_days)
            if view is None:
                continue
            enriched, feat_summary = self.feature_registry.compute_for_symbol(
                view,
                set(plan.stage_b_features),
                market_context=market_context,
            )
            stage_b_views[sym] = enriched
            stage_b_features_map[sym] = feat_summary

            if self.profile_id == STANDARD_EQUITY_PROFILE:
                last = enriched.last_row()
                c = last.get(FieldKey.CLOSE.value)
                m20 = last.get(FieldKey.MA20.value)
                m50 = last.get(FieldKey.MA50.value)
                if c is not None and m20 is not None and not pd.isna(m20):
                    breadth_total += 1
                    if float(c) > float(m20):
                        above_ma20_cnt += 1
                    if m50 is not None and not pd.isna(m50) and float(c) > float(m50):
                        above_ma50_cnt += 1

        pm.stage_pass_count["stage_b"] = len(stage_b_views)
        pm.record_latency("stage_b", (time.perf_counter() - t_b) * 1000.0)

        breadth_ma20 = round(above_ma20_cnt / breadth_total * 100.0, 1) if breadth_total > 0 else None
        breadth_ma50 = round(above_ma50_cnt / breadth_total * 100.0, 1) if breadth_total > 0 else None

        # 若 standard-equity 计算出真实市场宽度，升级 MarketContext
        effective_market_ctx = market_context
        if (
            self.profile_id == STANDARD_EQUITY_PROFILE
            and market_context is not None
            and market_context.raw_regime is not None
            and breadth_ma50 is not None
            and hasattr(market_context.raw_regime, "to_market_context")
        ):
            effective_market_ctx = market_context.raw_regime.to_market_context(
                breadth_above_ma20_pct=breadth_ma20,
                breadth_above_ma50_pct=breadth_ma50,
            )

        # 按当前 Regime 预裁剪被门禁拦截的策略族，避免在防守期对被禁用策略发起无效的 Stage C (265d) 与 Stage D 基本面请求
        if self.profile_id == STANDARD_EQUITY_PROFILE and effective_market_ctx is not None:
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

        # ===== Stage C: 长周期历史按需补取 (按活跃放行策略动态收敛窗口与候选集) =====
        final_views: Dict[str, ReadOnlyBarView] = dict(stage_b_views)
        final_features: Dict[str, Dict[str, object]] = dict(stage_b_features_map)

        if active_plan.stage_c_days is not None and active_plan.long_strategy_ids:
            t_c = time.perf_counter()
            if self.profile_id == STANDARD_EQUITY_PROFILE:
                stage_c_candidates = [
                    sym
                    for sym, v in stage_b_views.items()
                    if _cheap_gate_needs_long_history(v, active_plan.long_strategy_ids)
                ]
            else:
                stage_c_candidates = [
                    sym
                    for sym, v in stage_b_views.items()
                    if _cheap_gate_microcap_stage_c(v)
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
                    self.run_context.put_history(self.profile_id, sym, active_plan.stage_c_days, view)
                errors.extend(snap_c.errors)
                pm.stale_symbol_count += len(snap_c.stale_symbols)
                if snap_c.partial:
                    partial = True
                    partial_reasons.append("STAGE_C_PARTIAL")

            pm.request_count[f"stage_c_{active_plan.stage_c_days}d"] = (
                self.datasource.stats.total_calls - c_before_calls
            )
            pm.fallback_count += self.datasource.stats.fallback_calls - c_before_fb
            pm.rate_limit_count += self.datasource.stats.rate_limit_calls - c_before_429

            c_ready = 0
            for sym in stage_c_candidates:
                view_c = self.run_context.get_history(self.profile_id, sym, active_plan.stage_c_days)
                if view_c is not None:
                    enriched_c, feat_c = self.feature_registry.compute_for_symbol(
                        view_c,
                        set(active_plan.stage_c_features),
                        market_context=effective_market_ctx,
                    )
                    final_views[sym] = enriched_c
                    final_features[sym] = feat_c
                    c_ready += 1

            pm.stage_pass_count["stage_c"] = c_ready
            pm.record_latency("stage_c", (time.perf_counter() - t_c) * 1000.0)
        else:
            pm.stage_pass_count["stage_c"] = 0

        # ===== Stage D: 昂贵数据后置——仅对活跃放行且通过技术面门禁的 Growth 候选请求基本面 =====
        if (
            self.profile_id == STANDARD_EQUITY_PROFILE
            and active_plan.needs_fundamentals
            and self.fundamentals_provider is not None
        ):
            t_d = time.perf_counter()
            growth_plugins = [
                s
                for s in active_strategies
                if s.manifest.strategy_id in active_plan.fundamental_strategy_ids
            ]
            growth_finalists: List[str] = []
            for sym in sorted(final_views.keys()):
                view = final_views[sym]
                # 仅对有足够历史且通过纯技术门禁者请求基本面
                ctx_tech = DailyStrategyContext(
                    profile_id=self.profile_id,
                    symbol=sym,
                    as_of_session=manifest.as_of_session,
                    bars=view,
                    features=final_features.get(sym, {}),
                    market_context=effective_market_ctx,
                )
                for gp in growth_plugins:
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
        elif self.profile_id == STANDARD_EQUITY_PROFILE and plan.needs_fundamentals:
            pm.stage_pass_count["stage_d_growth_finalists"] = 0

        # ===== 策略执行阶段 (StrategyHost 异常隔离) =====
        t_eval = time.perf_counter()
        all_decisions: List[StrategyDecision] = []
        if len(active_strategies) == len(self.strategies):
            eval_host = self.host
        else:
            from scanner.strategy_host import StrategyHost

            eval_host = StrategyHost(self.profile_id, active_strategies)

        def _eval_one(sym: str) -> Tuple[Tuple[StrategyDecision, ...], Tuple[DataError, ...]]:
            view = final_views[sym]
            ctx = DailyStrategyContext(
                profile_id=self.profile_id,
                symbol=sym,
                as_of_session=manifest.as_of_session,
                bars=view,
                features=final_features.get(sym, {}),
                market_context=effective_market_ctx,
                fundamentals=(
                    self.run_context.get_fundamental(sym)
                    if self.profile_id == STANDARD_EQUITY_PROFILE
                    else None
                ),
                microcap_risk=(
                    self.run_context.get_microcap_risk(sym)
                    if self.profile_id == MICROCAP_EXPERIMENTAL_PROFILE
                    else None
                ),
            )
            host_res = eval_host.evaluate_symbol(ctx)
            return host_res.decisions, host_res.errors

        eval_symbols = sorted(final_views.keys())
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

        # ===== Risk Gate + Deterministic Ranker =====
        matched_raw = [d for d in all_decisions if d.matched]
        if self.profile_id == STANDARD_EQUITY_PROFILE:
            passed_decisions, gated_out = self.standard_risk_gate.filter_decisions(
                matched_raw,
                market_context=effective_market_ctx,
                fundamentals=self.run_context.fundamentals,
            )
        else:
            passed_decisions, gated_out = self.microcap_gate.filter_decisions(
                matched_raw,
                risk_snapshots=self.run_context.microcap_risk,
            )

        sectors = {
            sym: snap.sector
            for sym, snap in self.run_context.fundamentals.items()
            if snap.sector
        }
        ranked_candidates = self.ranker.rank(passed_decisions, sectors_by_symbol=sectors)

        for cand in ranked_candidates:
            pm.candidate_count_by_family[cand.primary_family] = (
                pm.candidate_count_by_family.get(cand.primary_family, 0) + 1
            )

        reuse_map = self.run_context.reuse_summary().get(self.profile_id, {})
        pm.in_run_reuse_count.update(reuse_map)
        pm.partial_scan = partial
        pm.partial_reasons.extend(partial_reasons)

        return ProfileExecutionResult(
            profile_id=self.profile_id,
            candidates=ranked_candidates,
            all_matched_decisions=tuple(passed_decisions),
            gated_out_decisions=tuple(gated_out),
            errors=tuple(errors),
            partial=partial,
            partial_reasons=tuple(partial_reasons),
            breadth_above_ma20_pct=breadth_ma20,
            breadth_above_ma50_pct=breadth_ma50,
        )
