from dataclasses import dataclass, field
from typing import Dict, List, Optional
import numpy as np


@dataclass
class ProfileMetrics:
    profile_id: str
    stage_pass_count: Dict[str, int] = field(default_factory=dict)
    request_count: Dict[str, int] = field(default_factory=dict)
    in_run_reuse_count: Dict[str, int] = field(default_factory=dict)
    stage_latencies_ms: Dict[str, List[float]] = field(default_factory=dict)
    fallback_count: int = 0
    rate_limit_count: int = 0
    stale_symbol_count: int = 0
    strategy_error_count: int = 0
    partial_scan: bool = False
    partial_reasons: List[str] = field(default_factory=list)
    candidate_count_by_family: Dict[str, int] = field(default_factory=dict)
    error_counts: Dict[str, int] = field(default_factory=dict)

    def record_latency(self, stage: str, ms: float) -> None:
        self.stage_latencies_ms.setdefault(stage, []).append(float(ms))

    def latency_percentiles(self, stage: str) -> Dict[str, float]:
        vals = self.stage_latencies_ms.get(stage, [])
        if not vals:
            return {"p50": 0.0, "p95": 0.0, "total": 0.0}
        arr = np.asarray(vals, dtype=float)
        return {
            "p50": round(float(np.percentile(arr, 50)), 2),
            "p95": round(float(np.percentile(arr, 95)), 2),
            "total": round(float(np.sum(arr)), 2),
        }


class RunMetrics:
    """
    单次扫描全链路可观测性指标收集器。
    按 profile_id 独立记录阶段耗时、输入/输出、淘汰率、请求成本、429、fallback、单轮复用与 partial 状态。
    """

    def __init__(self) -> None:
        self.universe_count: int = 0
        self.common_stage_pass_count: Dict[str, int] = {}
        self.common_request_count: Dict[str, int] = {}
        self.common_stale_symbol_count: int = 0
        self.common_rate_limit_count: int = 0
        self.common_fallback_count: int = 0
        self.common_error_counts: Dict[str, int] = {}
        self.common_latencies_ms: Dict[str, List[float]] = {}
        self.profiles: Dict[str, ProfileMetrics] = {}

    def profile(self, profile_id: str) -> ProfileMetrics:
        if profile_id not in self.profiles:
            self.profiles[profile_id] = ProfileMetrics(profile_id=profile_id)
        return self.profiles[profile_id]

    def record_common_latency(self, stage: str, ms: float) -> None:
        self.common_latencies_ms.setdefault(stage, []).append(float(ms))

    def to_dict(self) -> Dict[str, object]:
        prof_out = {}
        for pid, pm in self.profiles.items():
            prof_out[pid] = {
                "stage_pass_count": dict(pm.stage_pass_count),
                "request_count": dict(pm.request_count),
                "in_run_reuse_count": dict(pm.in_run_reuse_count),
                "latency_ms": {
                    st: pm.latency_percentiles(st) for st in pm.stage_latencies_ms
                },
                "fallback_count": pm.fallback_count,
                "rate_limit_count": pm.rate_limit_count,
                "stale_symbol_count": pm.stale_symbol_count,
                "strategy_error_count": pm.strategy_error_count,
                "partial_scan": pm.partial_scan,
                "partial_reasons": list(pm.partial_reasons),
                "candidate_count_by_family": dict(pm.candidate_count_by_family),
                "error_counts": dict(pm.error_counts),
            }
        return {
            "universe_count": self.universe_count,
            "common_stage_pass_count": dict(self.common_stage_pass_count),
            "common_request_count": dict(self.common_request_count),
            "common_stale_symbol_count": self.common_stale_symbol_count,
            "common_rate_limit_count": self.common_rate_limit_count,
            "common_fallback_count": self.common_fallback_count,
            "common_error_counts": dict(self.common_error_counts),
            "profiles": prof_out,
        }

    def to_github_summary(self, as_of_session: Optional[str] = None) -> str:
        """
        生成 GitHub Actions Step Summary Markdown，明确拆分 Common / Standard / Microcap Experimental。
        """
        lines = [
            f"## Stock Scan Bot Run Summary ({as_of_session or 'N/A'})",
            "",
            "### Common Stage A",
            f"- Universe Count: `{self.universe_count}`",
            f"- Stage Pass Counts: `{self.common_stage_pass_count}`",
            f"- Requests: `{self.common_request_count}`",
            f"- Stale Symbols: `{self.common_stale_symbol_count}` | Rate Limits (429): `{self.common_rate_limit_count}` | Fallbacks: `{self.common_fallback_count}`",
        ]
        if self.common_error_counts:
            lines.append(f"- Error Breakdown: `{self.common_error_counts}`")
        lines.append("")
        title_map = {
            "large-cap-value": "Large-Cap Value Profile",
            "midcap-growth": "Mid-Cap Growth Profile",
            "microcap-flag": "Microcap Flag Profile",
            "standard-equity": "Standard Equity Profile",
            "microcap-experimental": "Microcap Experimental Profile",
        }
        for pid, pm in self.profiles.items():
            title = title_map.get(pid, pid)
            lines.append(f"### {title} (`{pid}`)")
            lines.append(f"- Partial Scan: `{pm.partial_scan}` {pm.partial_reasons if pm.partial_reasons else ''}")
            lines.append(f"- Stage Pass Counts: `{pm.stage_pass_count}`")
            lines.append(f"- Requests: `{pm.request_count}` | Fallbacks: `{pm.fallback_count}` | 429s: `{pm.rate_limit_count}`")
            lines.append(f"- In-Run Reuse: `{pm.in_run_reuse_count}`")
            lines.append(f"- Candidates by Family: `{pm.candidate_count_by_family}`")
            if pm.error_counts:
                lines.append(f"- Error Breakdown: `{pm.error_counts}`")
            lat_str = {st: pm.latency_percentiles(st) for st in pm.stage_latencies_ms}
            lines.append(f"- Stage Latency (ms): `{lat_str}`")
            lines.append("")
        return "\n".join(lines)
