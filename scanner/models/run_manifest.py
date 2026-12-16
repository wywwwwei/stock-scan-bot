from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Literal

from scanner.models.profile import ProfileId


@dataclass(frozen=True)
class RequestBudget:
    """
    单次 Workflow Run 的硬请求与耗时预算。
    任一预算耗尽时停止扩大请求范围，保留已有证据并标记 PARTIAL。
    """

    max_batch_requests: int = 200
    max_fallback_requests: int = 40
    max_fundamental_requests: int = 40
    max_event_requests: int = 40
    max_microcap_enrichment_requests: int = 30
    max_stage_duration_seconds: float = 300.0
    max_total_duration_seconds: float = 900.0


@dataclass(frozen=True)
class RunManifest:
    """
    固化单次扫描运行的时间截面、复权口径、启用 Profile 与策略版本。
    创建后不可修改。
    """

    run_id: str
    commit_sha: str
    mode: Literal["eod", "intraday"]
    observed_at: datetime
    as_of_session: date
    adjustment_mode: Literal["raw", "auto_adjusted"]
    enabled_profiles: tuple[ProfileId, ...]
    enabled_strategy_versions: tuple[str, ...]
    request_budget: RequestBudget = field(default_factory=RequestBudget)
