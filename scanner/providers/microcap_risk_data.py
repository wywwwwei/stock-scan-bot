from datetime import datetime, timezone
import threading
import time
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from scanner.data_contract import DataError
from scanner.models.run_manifest import RequestBudget
from scanner.models.setup import MicrocapRiskSnapshot
from utils.rate_limiter import RateLimiter
from utils.request_stat import RequestStats


class MicrocapRiskDataProvider:
    """
    仙股实验分支专属风险数据提供器：
    - 负责获取 bid/ask spread、free float、增发、反向拆股、停牌与事件状态；
    - 拥有独立限流桶与 max_microcap_enrichment_requests 独立预算，耗尽绝不拖垮 standard 扫描；
    - 严禁在缺少字段时推断为“低风险”，缺任意字段均返回 None 交由 MicrocapEligibilityGate Fail Closed。
    """

    def __init__(
        self,
        max_calls_per_sec: int = 2,
        budget: Optional[RequestBudget] = None,
        offline_snapshots: Optional[Dict[str, MicrocapRiskSnapshot]] = None,
        monotonic_clock: Optional[Callable[[], float]] = None,
        sleeper: Optional[Callable[[float], None]] = None,
    ) -> None:
        self._clock = monotonic_clock or time.monotonic
        self._limiter = RateLimiter(
            1,
            1.0 / max(1, max_calls_per_sec),
            monotonic_clock=self._clock,
            sleeper=sleeper,
        )
        self.budget = budget or RequestBudget()
        self.stats = RequestStats()
        self._lock = threading.Lock()
        self._memory_cache: Dict[str, MicrocapRiskSnapshot] = dict(offline_snapshots or {})
        self.requests_used: int = 0
        self.in_run_reuses: int = 0
        self.budget_exhausted: bool = False

    def _consume_budget(self) -> bool:
        with self._lock:
            if self.requests_used >= self.budget.max_microcap_enrichment_requests:
                self.budget_exhausted = True
                return False
            self.requests_used += 1
            return True

    def fetch_risk_snapshots(
        self,
        symbols: Iterable[str],
        *,
        deadline: Optional[float] = None,
    ) -> Tuple[Dict[str, MicrocapRiskSnapshot], List[DataError], bool]:
        """
        为显式启用的 microcap-experimental 候选获取强制风险数据。
        免费 Yahoo 接口通常缺乏精确增发/停牌/实时盘口价差数据，因此缺字段时保持 None（Fail Closed）。
        """
        results: Dict[str, MicrocapRiskSnapshot] = {}
        errors: List[DataError] = []
        partial = False

        for sym in dict.fromkeys(symbols):
            with self._lock:
                cached = self._memory_cache.get(sym)
                if cached is not None:
                    self.in_run_reuses += 1
                    results[sym] = cached
                    continue

            if deadline is not None and self._clock() >= deadline:
                partial = True
                errors.append(
                    DataError(
                        symbol=sym,
                        stage="microcap_risk",
                        code="STAGE_DURATION_BUDGET_EXHAUSTED",
                        message="Microcap risk fetch skipped due to duration deadline",
                    )
                )
                continue

            if not self._consume_budget():
                partial = True
                errors.append(
                    DataError(
                        symbol=sym,
                        stage="microcap_risk",
                        code="MICROCAP_ENRICHMENT_BUDGET_EXHAUSTED",
                        message="Microcap enrichment budget exhausted",
                    )
                )
                continue

            t0 = time.perf_counter()
            acquired, _ = self._limiter.acquire_before(deadline=deadline)
            if not acquired:
                partial = True
                errors.append(
                    DataError(
                        symbol=sym,
                        stage="microcap_risk",
                        code="STAGE_DURATION_BUDGET_EXHAUSTED",
                        message="Microcap risk rate-limiter wait exceeded duration deadline",
                    )
                )
                continue
            t1 = time.perf_counter()

            # 在未接入专业微盘公司行动/盘口供应商时，显式返回缺失字段快照，确保 Fail Closed
            snap = MicrocapRiskSnapshot(
                symbol=sym,
                bid_ask_spread_pct=None,
                free_float=None,
                has_recent_dilution=None,
                has_recent_reverse_split=None,
                is_halted=None,
                upcoming_event=None,
                observed_at=datetime.now(tz=timezone.utc),
                source="unconfigured_provider",
            )
            t2 = time.perf_counter()

            with self._lock:
                self._memory_cache[sym] = snap

            self.stats.record(
                success=False,
                wait_time=t1 - t0,
                request_time=t2 - t1,
                total_time=t2 - t0,
            )
            results[sym] = snap
            errors.append(
                DataError(
                    symbol=sym,
                    stage="microcap_risk",
                    code="INCOMPLETE_MICROCAP_RISK_DATA",
                    message=f"Missing mandatory microcap risk fields: {snap.missing_fields}",
                )
            )

        return results, errors, partial
