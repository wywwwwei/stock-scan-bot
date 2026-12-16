from dataclasses import dataclass, field
from datetime import datetime, timezone
import subprocess
import time
from typing import Callable, Dict, List, Literal, Optional, Sequence, Tuple
import uuid

from scanner.config.universe_profiles import (
    MICROCAP_EXPERIMENTAL_CONFIG,
    STANDARD_EQUITY_CONFIG,
    UniverseProfileConfig,
)
from scanner.data_contract import (
    AdjustmentMode,
    DataError,
    SnapshotStatus,
    StageCoverage,
)
from scanner.data_quality import DataQualityGate
from scanner.datasource import YahooFinanceDataSource
from scanner.fundamentals import FundamentalsProvider
from scanner.market_regime import MarketRegimeResult, detect_market_regime
from scanner.models.market_context import MarketContext
from scanner.models.profile import (
    MICROCAP_EXPERIMENTAL_PROFILE,
    ProfileId,
    STANDARD_EQUITY_PROFILE,
)
from scanner.models.run_manifest import RequestBudget, RunManifest
from scanner.prefilter_datasource import YahooBatchPrefilterDataSource
from scanner.profiles.microcap_experimental import MicrocapExperimentalProfile
from scanner.profiles.standard_equity import StandardEquityProfile
from scanner.providers.event_data import EventCalendarProvider
from scanner.providers.microcap_risk_data import MicrocapRiskDataProvider
from scanner.ranking import CandidateScore
from scanner.run_data_context import RunDataContext
from scanner.run_metrics import RunMetrics
from scanner.session_calendar import CompletedSessionResolver
from scanner.staged_pipeline import ProfileExecutionResult, StagedProfilePipeline
from scanner.stock_universe import UniverseCleanReport, fetch_nasdaq_universe_report
from scanner.universe_classifier import ClassificationResult, UniverseClassifier
from strategy.base import StrategyPlugin


def _detect_git_commit_sha() -> str:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        return out or "unknown"
    except Exception:
        return "unknown"


@dataclass(frozen=True)
class ScanRunReport:
    manifest: RunManifest
    market_regime: Optional[MarketRegimeResult]
    market_context: Optional[MarketContext]
    classification: Optional[ClassificationResult]
    standard_result: ProfileExecutionResult
    microcap_result: Optional[ProfileExecutionResult]
    metrics: RunMetrics
    strategy_metadata: Dict[str, str]
    common_partial: bool = False
    common_errors: Tuple[DataError, ...] = field(default_factory=tuple)
    microcap_advisory_mode: bool = False
    common_status: SnapshotStatus = "complete"
    common_coverage: Optional[StageCoverage] = None
    intraday_triggers_evaluated: bool = False

    @property
    def standard_candidates(self) -> Tuple[CandidateScore, ...]:
        return self.standard_result.candidates

    @property
    def microcap_candidates(self) -> Tuple[CandidateScore, ...]:
        return self.microcap_result.candidates if self.microcap_result else ()

    @property
    def is_failed(self) -> bool:
        return (
            self.common_status == "failed"
            or self.standard_result.status == "failed"
        )

    @property
    def is_partial(self) -> bool:
        return (
            self.is_failed
            or self.common_partial
            or self.common_status != "complete"
            or self.standard_result.partial
            or self.standard_result.status != "complete"
            or (
                self.microcap_result is not None
                and (
                    self.microcap_result.partial
                    or self.microcap_result.status != "complete"
                )
            )
        )

    @property
    def run_status(self) -> SnapshotStatus:
        if self.is_failed:
            return "failed"
        if self.is_partial:
            return "partial"
        return "complete"


class ScanOrchestrator:
    """
    扫描流程编排器：
    1. 通过 CompletedSessionResolver 固定唯一 RunManifest (as_of_session + adjustment_mode)；
    2. 评估 MarketRegime -> MarketContext；
    3. Common Stage A (5d) + DataQualityGate + UniverseClassifier 互斥分流；
    4. 运行 standard-equity 分阶段流水线；
    5. 仅当显式启用时，独立运行 microcap-experimental 分阶段流水线（绝不混排/不共享风险阈值）；
    6. 返回强类型 ScanRunReport 供 OutputAdapters (Formatter / AI / Notifier / Summary) 消费。
    """

    def __init__(
        self,
        datasource: YahooFinanceDataSource,
        standard_strategies: Sequence[StrategyPlugin],
        *,
        microcap_strategies: Sequence[StrategyPlugin] = (),
        prefilter_datasource: Optional[YahooBatchPrefilterDataSource] = None,
        fundamentals_provider: Optional[FundamentalsProvider] = None,
        event_provider: Optional[EventCalendarProvider] = None,
        microcap_risk_provider: Optional[MicrocapRiskDataProvider] = None,
        session_resolver: Optional[CompletedSessionResolver] = None,
        quality_gate: Optional[DataQualityGate] = None,
        universe_fetcher: Optional[Callable[[], UniverseCleanReport]] = None,
        standard_profile_config: UniverseProfileConfig = STANDARD_EQUITY_CONFIG,
        microcap_profile_config: UniverseProfileConfig = MICROCAP_EXPERIMENTAL_CONFIG,
        budget: Optional[RequestBudget] = None,
        max_workers: int = 8,
        batch_size: int = 40,
        timeout_sec: float = 30.0,
        skip_market_regime: bool = False,
        min_breadth_sample_size: int = 50,
        min_breadth_coverage: float = 0.70,
        enable_cross_family_bonus: bool = True,
    ) -> None:
        self.datasource = datasource
        self.standard_strategies = tuple(standard_strategies)
        self.microcap_strategies = tuple(microcap_strategies)
        self.prefilter_datasource = prefilter_datasource or YahooBatchPrefilterDataSource(
            adjustment_mode=datasource.adjustment_mode,
            datasource=datasource,
        )
        self.fundamentals_provider = fundamentals_provider or FundamentalsProvider(
            budget=budget or datasource.budget
        )
        self.event_provider = event_provider
        self.microcap_risk_provider = microcap_risk_provider or MicrocapRiskDataProvider(
            budget=budget or datasource.budget
        )
        self.session_resolver = session_resolver or CompletedSessionResolver()
        self.quality_gate = quality_gate or DataQualityGate()
        self.universe_fetcher = universe_fetcher or fetch_nasdaq_universe_report
        self.standard_profile_config = standard_profile_config
        self.microcap_profile_config = microcap_profile_config
        self.budget = budget or datasource.budget
        self.max_workers = max_workers
        self.batch_size = batch_size
        self.timeout_sec = timeout_sec
        self.skip_market_regime = skip_market_regime
        self.min_breadth_sample_size = min_breadth_sample_size
        self.min_breadth_coverage = min_breadth_coverage
        self.enable_cross_family_bonus = enable_cross_family_bonus

    def run(
        self,
        *,
        target_stocks: Sequence[str] = (),
        observed_at: Optional[datetime] = None,
        mode: Optional[Literal["eod", "intraday"]] = None,
        market_regime_override: Optional[MarketRegimeResult] = None,
    ) -> ScanRunReport:
        t_start = time.perf_counter()
        clock = getattr(self.datasource, "_clock", time.monotonic)
        now_mono = clock()
        if self.budget.max_total_duration_seconds <= 0:
            run_deadline: Optional[float] = now_mono
        else:
            run_deadline = now_mono + self.budget.max_total_duration_seconds

        def _stage_deadline() -> Optional[float]:
            cur = clock()
            if self.budget.max_stage_duration_seconds <= 0:
                return cur
            stage_dl = cur + self.budget.max_stage_duration_seconds
            return min(run_deadline, stage_dl) if run_deadline is not None else stage_dl

        obs = observed_at or datetime.now(tz=timezone.utc)
        resolution = self.session_resolver.resolve(observed_at=obs, requested_mode=mode)
        is_custom_watchlist = bool(target_stocks)

        enabled_profiles: List[ProfileId] = []
        active_strat_versions: List[str] = []
        strategy_metadata: Dict[str, str] = {}

        if self.standard_profile_config.enabled:
            enabled_profiles.append(STANDARD_EQUITY_PROFILE)
            for s in self.standard_strategies:
                active_strat_versions.append(f"{s.manifest.strategy_id}@{s.manifest.version}")
                strategy_metadata[s.manifest.strategy_id] = s.get_description()

        if self.microcap_profile_config.enabled:
            enabled_profiles.append(MICROCAP_EXPERIMENTAL_PROFILE)
            for s in self.microcap_strategies:
                active_strat_versions.append(f"{s.manifest.strategy_id}@{s.manifest.version}")
                strategy_metadata[s.manifest.strategy_id] = s.get_description()

        manifest = RunManifest(
            run_id=uuid.uuid4().hex[:12],
            commit_sha=_detect_git_commit_sha(),
            mode=resolution.mode,
            observed_at=resolution.observed_at_et,
            as_of_session=resolution.as_of_session,
            adjustment_mode=self.datasource.adjustment_mode,
            enabled_profiles=tuple(enabled_profiles),
            enabled_strategy_versions=tuple(active_strat_versions),
            request_budget=self.budget,
        )

        metrics = RunMetrics()
        run_context = RunDataContext(
            as_of_session=manifest.as_of_session,
            adjustment_mode=manifest.adjustment_mode,
        )

        # 1. 市场环境感知
        if market_regime_override is not None:
            market_regime = market_regime_override
            market_context = market_regime.to_market_context()
        elif not self.skip_market_regime:
            t_reg = time.perf_counter()
            market_regime = detect_market_regime(
                self.datasource,
                as_of_session=manifest.as_of_session,
            )
            market_context = market_regime.to_market_context()
            metrics.record_common_latency("market_regime", (time.perf_counter() - t_reg) * 1000.0)
        else:
            market_regime = None
            market_context = None

        # 2. Universe Snapshot
        if target_stocks:
            universe_symbols = sorted(dict.fromkeys(s.strip().upper() for s in target_stocks if s.strip()))
            metrics.universe_count = len(universe_symbols)
        else:
            report = self.universe_fetcher()
            universe_symbols = list(report.symbols)
            run_context.universe_metadata.update(report.metadata)
            metrics.universe_count = len(universe_symbols)

        if not universe_symbols:
            empty_std = ProfileExecutionResult(
                profile_id=STANDARD_EQUITY_PROFILE,
                candidates=(),
                all_matched_decisions=(),
                gated_out_decisions=(),
                errors=(),
                partial=True,
                partial_reasons=("EMPTY_UNIVERSE",),
                status="failed",
                coverage=StageCoverage(
                    stage="universe",
                    expected=0,
                    valid=0,
                    data_failed=0,
                    budget_unprocessed=0,
                ),
                effective_market_context=market_context,
            )
            return ScanRunReport(
                manifest=manifest,
                market_regime=market_regime,
                market_context=market_context,
                classification=None,
                standard_result=empty_std,
                microcap_result=None,
                metrics=metrics,
                strategy_metadata=strategy_metadata,
                common_partial=True,
                common_status="failed",
                common_coverage=StageCoverage(
                    stage="universe",
                    expected=0,
                    valid=0,
                    data_failed=0,
                    budget_unprocessed=0,
                ),
                common_errors=(
                    DataError(
                        symbol="*",
                        stage="universe",
                        code="EMPTY_UNIVERSE",
                        message="Failed to resolve universe symbols",
                    ),
                ),
            )

        # 3. Common Stage A (5d) + DataQualityGate + 复用存入 RunDataContext
        t_a = time.perf_counter()
        before_a_calls = self.datasource.stats.total_calls
        before_a_429 = self.datasource.stats.rate_limit_calls
        stage_a_snapshot = self.prefilter_datasource.fetch_stage_a_snapshot(
            universe_symbols,
            as_of_session=manifest.as_of_session,
            quality_gate=self.quality_gate,
            run_deadline=_stage_deadline(),
        )
        run_context.put_stage_a_bars(stage_a_snapshot.bars)
        run_context.record_errors(list(stage_a_snapshot.errors))

        metrics.common_stage_pass_count["stage_a_valid"] = len(stage_a_snapshot.bars)
        metrics.common_request_count["stage_a_5d"] = self.datasource.stats.total_calls - before_a_calls
        metrics.common_stale_symbol_count = len(stage_a_snapshot.stale_symbols)
        metrics.common_rate_limit_count = self.datasource.stats.rate_limit_calls - before_a_429
        metrics.record_common_latency("stage_a", (time.perf_counter() - t_a) * 1000.0)

        # 4. 共同质量校验之后，互斥分流 Profile
        classifier = UniverseClassifier(
            standard_profile=StandardEquityProfile(self.standard_profile_config),
            microcap_profile=MicrocapExperimentalProfile(self.microcap_profile_config),
        )
        classification = classifier.classify(stage_a_snapshot)
        metrics.common_stage_pass_count["standard_profile"] = len(classification.standard_symbols)
        metrics.common_stage_pass_count["microcap_profile"] = len(classification.microcap_symbols)
        metrics.common_stage_pass_count["rejected"] = len(classification.rejected)

        # 若 Stage A 对非空预期股票池未能产出任何有效行情，直接上报 FAILED，绝不伪装正常零命中
        if stage_a_snapshot.status == "failed":
            failed_std = ProfileExecutionResult(
                profile_id=STANDARD_EQUITY_PROFILE,
                candidates=(),
                all_matched_decisions=(),
                gated_out_decisions=(),
                errors=stage_a_snapshot.errors,
                partial=True,
                partial_reasons=("STAGE_A_FAILED",),
                status="failed",
                coverage=stage_a_snapshot.coverage,
                effective_market_context=market_context,
            )
            metrics.record_common_latency("total_run", (time.perf_counter() - t_start) * 1000.0)
            return ScanRunReport(
                manifest=manifest,
                market_regime=market_regime,
                market_context=market_context,
                classification=classification,
                standard_result=failed_std,
                microcap_result=None,
                metrics=metrics,
                strategy_metadata=strategy_metadata,
                common_partial=True,
                common_status="failed",
                common_coverage=stage_a_snapshot.coverage,
                common_errors=stage_a_snapshot.errors,
                microcap_advisory_mode=self.microcap_profile_config.advisory_mode,
            )

        # 5. Standard Equity Staged Pipeline
        std_pipeline = StagedProfilePipeline(
            profile_id=STANDARD_EQUITY_PROFILE,
            strategies=self.standard_strategies if self.standard_profile_config.enabled else (),
            datasource=self.datasource,
            quality_gate=self.quality_gate,
            run_context=run_context,
            metrics=metrics,
            fundamentals_provider=self.fundamentals_provider,
            event_provider=self.event_provider,
            max_workers=self.max_workers,
            batch_size=self.batch_size,
            timeout_sec=self.timeout_sec,
            max_per_family=self.standard_profile_config.max_per_family,
            top_n=self.standard_profile_config.max_candidates_top_n,
            min_breadth_sample_size=self.min_breadth_sample_size,
            min_breadth_coverage=self.min_breadth_coverage,
            enable_cross_family_bonus=self.enable_cross_family_bonus,
        )
        standard_result = std_pipeline.run(
            classification.standard_symbols,
            manifest=manifest,
            market_context=market_context,
            is_custom_watchlist=is_custom_watchlist,
            run_deadline=run_deadline,
        )

        # 同步下游唯一权威 effective_market_context 到 market_regime（确保 HTML / Text / AI / 策略门禁完全一致）
        if standard_result.effective_market_context is not None:
            market_context = standard_result.effective_market_context
        if market_regime is not None and market_context is not None:
            market_regime = market_regime.with_effective_context(market_context)

        # 6. Microcap Experimental Staged Pipeline（仅在显式开启时执行）
        microcap_result: Optional[ProfileExecutionResult] = None
        if self.microcap_profile_config.enabled:
            mc_pipeline = StagedProfilePipeline(
                profile_id=MICROCAP_EXPERIMENTAL_PROFILE,
                strategies=self.microcap_strategies,
                datasource=self.datasource,
                quality_gate=self.quality_gate,
                run_context=run_context,
                metrics=metrics,
                microcap_risk_provider=self.microcap_risk_provider,
                max_workers=self.max_workers,
                batch_size=self.batch_size,
                timeout_sec=self.timeout_sec,
                max_per_family=self.microcap_profile_config.max_per_family,
                top_n=self.microcap_profile_config.max_candidates_top_n,
                microcap_advisory_mode=self.microcap_profile_config.advisory_mode,
            )
            microcap_result = mc_pipeline.run(
                classification.microcap_symbols,
                manifest=manifest,
                market_context=None,  # 仙股使用独立风险门禁，不共用正常股 Regime 阈值
                is_custom_watchlist=is_custom_watchlist,
                run_deadline=run_deadline,
            )

        metrics.record_common_latency("total_run", (time.perf_counter() - t_start) * 1000.0)

        return ScanRunReport(
            manifest=manifest,
            market_regime=market_regime,
            market_context=market_context,
            classification=classification,
            standard_result=standard_result,
            microcap_result=microcap_result,
            metrics=metrics,
            strategy_metadata=strategy_metadata,
            common_partial=stage_a_snapshot.partial,
            common_status=stage_a_snapshot.status,
            common_coverage=stage_a_snapshot.coverage,
            common_errors=stage_a_snapshot.errors,
            microcap_advisory_mode=self.microcap_profile_config.advisory_mode,
            intraday_triggers_evaluated=False,
        )
