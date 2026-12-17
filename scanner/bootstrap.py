from dataclasses import replace
import os
from typing import Optional

from scanner.ai_advisor import generate_ai_advice
from scanner.config.mail import (
    EMAIL_ENABLED,
    RECIPIENT_EMAIL,
    SENDER_EMAIL,
    SENDER_PASSWORD,
    SMTP_PORT,
    SMTP_SERVER,
)
from scanner.config.scan import (
    ADJUSTMENT_MODE,
    DEFAULT_REQUEST_BUDGET,
    ENABLE_MICROCAP_FLAG,
    HISTORY_BATCH_SIZE,
    HISTORY_TIMEOUT_SEC,
    LARGE_CAP_STRATEGIES,
    MAX_BATCH_CONCURRENCY,
    MICROCAP_ADVISORY_MODE,
    MICROCAP_FLAG_STRATEGIES,
    MIDCAP_STRATEGIES,
    MIN_BREADTH_COVERAGE_RATIO,
    MIN_BREADTH_SAMPLE_SIZE,
    PREFILTER_BATCH_SIZE,
    SCAN_MAX_WORKERS,
    TARGET_STOCKS,
    YF_MAX_CALLS_PER_SEC,
)
from scanner.config.universe_profiles import (
    LARGE_CAP_VALUE_CONFIG,
    MICROCAP_FLAG_CONFIG,
    MIDCAP_GROWTH_CONFIG,
)
from scanner.datasource import YahooFinanceDataSource
from scanner.formatter import format_report_html, format_report_text
from scanner.fundamentals import FundamentalsProvider
from scanner.notifier import EmailNotifier
from scanner.orchestrator import ScanOrchestrator, ScanRunReport
from scanner.prefilter_datasource import YahooBatchPrefilterDataSource
from scanner.providers.event_data import EventCalendarProvider
from scanner.providers.microcap_risk_data import MicrocapRiskDataProvider
from scanner.stock_universe import fetch_us_screener_universe_report


def create_orchestrator() -> ScanOrchestrator:
    """
    Composition Root：装配所有 Provider、配置与 Orchestrator。
    """
    budget = DEFAULT_REQUEST_BUDGET
    datasource = YahooFinanceDataSource(
        max_calls_per_sec=YF_MAX_CALLS_PER_SEC,
        adjustment_mode=ADJUSTMENT_MODE,
        budget=budget,
        max_batch_concurrency=MAX_BATCH_CONCURRENCY,
    )
    prefilter_ds = YahooBatchPrefilterDataSource(
        batch_size=PREFILTER_BATCH_SIZE,
        adjustment_mode=ADJUSTMENT_MODE,
        datasource=datasource,
    )
    fundamentals_provider = FundamentalsProvider(
        max_calls_per_sec=2,
        budget=budget,
    )
    event_provider = EventCalendarProvider(
        max_calls_per_sec=2,
        budget=budget,
    )
    microcap_risk_provider = MicrocapRiskDataProvider(
        max_calls_per_sec=2,
        budget=budget,
    )

    microcap_flag_cfg = replace(
        MICROCAP_FLAG_CONFIG,
        enabled=ENABLE_MICROCAP_FLAG,
        advisory_mode=MICROCAP_ADVISORY_MODE,
    )
    active_profile_configs = (
        LARGE_CAP_VALUE_CONFIG,
        MIDCAP_GROWTH_CONFIG,
        microcap_flag_cfg,
    )

    return ScanOrchestrator(
        datasource=datasource,
        large_cap_strategies=LARGE_CAP_STRATEGIES,
        midcap_strategies=MIDCAP_STRATEGIES,
        microcap_flag_strategies=MICROCAP_FLAG_STRATEGIES,
        prefilter_datasource=prefilter_ds,
        fundamentals_provider=fundamentals_provider,
        event_provider=event_provider,
        microcap_risk_provider=microcap_risk_provider,
        universe_fetcher=lambda: fetch_us_screener_universe_report(
            exchanges=("nasdaq", "nyse"),
            profile_configs=active_profile_configs,
            fallback_to_nasdaq_listed=True,
        ),
        large_cap_profile_config=LARGE_CAP_VALUE_CONFIG,
        midcap_profile_config=MIDCAP_GROWTH_CONFIG,
        microcap_flag_profile_config=microcap_flag_cfg,
        budget=budget,
        max_workers=SCAN_MAX_WORKERS,
        batch_size=HISTORY_BATCH_SIZE,
        timeout_sec=HISTORY_TIMEOUT_SEC,
        min_breadth_sample_size=MIN_BREADTH_SAMPLE_SIZE,
        min_breadth_coverage=MIN_BREADTH_COVERAGE_RATIO,
    )


def _write_github_step_summary(report: ScanRunReport) -> None:
    summary_path = os.getenv("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    try:
        md = report.metrics.to_github_summary(str(report.manifest.as_of_session))
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write(md + "\n")
    except Exception as e:
        print(f"[WARN] 写入 GITHUB_STEP_SUMMARY 失败: {e}")


def run_application() -> Optional[ScanRunReport]:
    orchestrator = create_orchestrator()
    report = orchestrator.run(target_stocks=TARGET_STOCKS)

    orchestrator.datasource.stats.print_summary("Market Data")
    _write_github_step_summary(report)

    # AI 仅解释已经由代码确定性排名的 Standard Equity Top N
    ai_advice = generate_ai_advice(
        report.standard_candidates,
        market_regime=report.market_regime,
        market_context=report.market_context,
        is_partial=report.is_partial,
        run_status=report.run_status,
    )

    text_output = format_report_text(report, ai_advice=ai_advice)
    print(text_output)

    html_output = format_report_html(report, ai_advice=ai_advice)
    if EMAIL_ENABLED:
        if not SENDER_EMAIL or not SENDER_PASSWORD:
            print("[WARN] 邮件未配置完整，跳过发送")
            return report

        if report.is_failed:
            subject_prefix = "❌ [Failed] "
        elif report.is_partial:
            subject_prefix = "⚠️ [Partial] "
        else:
            subject_prefix = "📈 "
        subject = f"{subject_prefix}美股盘后扫描结果 ({report.manifest.as_of_session})"

        notifier = EmailNotifier(
            SMTP_SERVER,
            SMTP_PORT,
            SENDER_EMAIL,
            SENDER_PASSWORD,
            RECIPIENT_EMAIL,
        )
        notifier.send(subject, html_output, "html")

    return report
