from datetime import date, datetime, timezone
import threading
import time
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Tuple
import yfinance as yf

from scanner.data_contract import DataError
from scanner.models.run_manifest import RequestBudget
from scanner.models.setup import EventSnapshot, EventTiming, FundamentalSnapshot
from utils.rate_limiter import RateLimiter
from utils.request_stat import RequestStats


def _parse_date_safe(val: object) -> Optional[date]:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    if isinstance(val, (int, float)) and val > 0:
        try:
            return datetime.fromtimestamp(float(val), tz=timezone.utc).date()
        except Exception:
            return None
    try:
        return datetime.fromisoformat(str(val)[:10]).date()
    except Exception:
        return None


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _is_pit_available(
    available_at: Optional[date | datetime],
    as_of_session: Optional[date],
    eval_cutoff: Optional[datetime],
) -> bool:
    if available_at is None:
        return False
    if isinstance(available_at, datetime):
        if eval_cutoff is not None:
            return _to_utc(available_at) <= _to_utc(eval_cutoff)
        if as_of_session is not None:
            return _to_utc(available_at).date() <= as_of_session
        return True
    if as_of_session is not None:
        return available_at <= as_of_session
    if eval_cutoff is not None:
        return available_at <= _to_utc(eval_cutoff).date()
    return True


def _extract_earnings_from_calendar(cal: object) -> Tuple[Optional[date], EventTiming, bool]:
    """
    从 yfinance Ticker.calendar 解析财报日期与盘前/盘后时点。
    返回 (next_earnings_date, session_timing, calendar_parsed_ok)。
    """
    if cal is None:
        return None, "unknown", False

    if isinstance(cal, dict):
        if not cal:
            return None, "unknown", False
        raw = cal.get("Earnings Date")
        dates: List[date] = []
        if isinstance(raw, (list, tuple)):
            for item in raw:
                d = _parse_date_safe(item)
                if d is not None:
                    dates.append(d)
        else:
            d = _parse_date_safe(raw)
            if d is not None:
                dates.append(d)
        if dates:
            return min(dates), "unknown", True
        # 日历字典非空但无 Earnings Date 键（如 ETF/无计划财报）
        return None, "unknown", True

    # 兼容 DataFrame 形态
    try:
        if hasattr(cal, "empty") and not cal.empty:
            if "Earnings Date" in getattr(cal, "index", ()):
                row = cal.loc["Earnings Date"]
                vals = list(row.values) if hasattr(row, "values") else [row]
                dates = [d for d in (_parse_date_safe(v) for v in vals) if d is not None]
                if dates:
                    return min(dates), "unknown", True
            return None, "unknown", True
    except Exception:
        return None, "unknown", False

    return None, "unknown", False


class EventCalendarProvider:
    """
    独立公司事件/财报日历提供器：
    - 与 QualityGrowthTrendStrategy 基本面开关完全解耦；
    - 拥有独立限流器、独立 RequestBudget.max_event_requests 与截止时间约束；
    - 优先复用同标的可靠基本面快照中已有的 next_earnings_date；
    - 严格区分 checked_clear / upcoming / unknown，绝不把上游超时、401 或空响应误判为无事件。
    """

    def __init__(
        self,
        max_calls_per_sec: int = 2,
        budget: Optional[RequestBudget] = None,
        offline_snapshots: Optional[Dict[str, EventSnapshot]] = None,
        offline_only: bool = False,
        max_consecutive_auth_failures: int = 5,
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
        self._memory_cache: Dict[str, EventSnapshot] = dict(offline_snapshots or {})
        self.offline_only = offline_only
        self.max_consecutive_auth_failures = max(1, int(max_consecutive_auth_failures))
        self.requests_used: int = 0
        self.in_run_reuses: int = 0
        self.budget_exhausted: bool = False
        self.auth_blocked: bool = False
        self._consecutive_auth_failures: int = 0

    def _record_auth_failure(self) -> bool:
        with self._lock:
            self._consecutive_auth_failures += 1
            if (
                not self.auth_blocked
                and self._consecutive_auth_failures >= self.max_consecutive_auth_failures
            ):
                self.auth_blocked = True
                return True
            return self.auth_blocked

    def _reset_auth_failures(self) -> None:
        with self._lock:
            self._consecutive_auth_failures = 0

    def _consume_budget(self) -> bool:
        with self._lock:
            if self.requests_used >= self.budget.max_event_requests:
                self.budget_exhausted = True
                return False
            self.requests_used += 1
            return True

    def get_snapshot(
        self,
        symbol: str,
        *,
        as_of_session: Optional[date] = None,
        eval_cutoff: Optional[datetime] = None,
        require_point_in_time: bool = False,
        existing_fundamental: Optional[FundamentalSnapshot] = None,
        deadline: Optional[float] = None,
    ) -> Tuple[EventSnapshot, Optional[DataError]]:
        now_utc = datetime.now(tz=timezone.utc)

        with self._lock:
            cached = self._memory_cache.get(symbol)
            if cached is not None:
                self.in_run_reuses += 1
                if require_point_in_time:
                    if not cached.is_point_in_time or not _is_pit_available(
                        cached.available_at, as_of_session, eval_cutoff
                    ):
                        return (
                            EventSnapshot(
                                symbol=symbol,
                                status="unknown",
                                observed_at=now_utc,
                                source=cached.source,
                                reason="EVENT_NOT_AVAILABLE_AT_CUTOFF",
                            ),
                            DataError(
                                symbol=symbol,
                                stage="events",
                                code="EVENT_NOT_AVAILABLE_AT_CUTOFF",
                                message="Event snapshot unavailable or published after evaluation cutoff",
                            ),
                        )
                return cached, None

        # 复用已有基本面快照中的可靠财报日期（不依赖 Growth 是否开启，仅作为已有结果复用）
        if (
            existing_fundamental is not None
            and existing_fundamental.next_earnings_date is not None
        ):
            can_reuse = (not require_point_in_time) or (
                existing_fundamental.is_point_in_time
                and _is_pit_available(
                    existing_fundamental.available_at, as_of_session, eval_cutoff
                )
            )
            if can_reuse:
                reused = EventSnapshot(
                    symbol=symbol,
                    status="upcoming",
                    next_earnings_date=existing_fundamental.next_earnings_date,
                    session_timing="unknown",
                    observed_at=existing_fundamental.observed_at or now_utc,
                    available_at=existing_fundamental.available_at,
                    is_point_in_time=existing_fundamental.is_point_in_time,
                    source=f"reused:{existing_fundamental.source}",
                )
                with self._lock:
                    self._memory_cache[symbol] = reused
                self.in_run_reuses += 1
                return reused, None

        if require_point_in_time:
            return (
                EventSnapshot(
                    symbol=symbol,
                    status="unknown",
                    observed_at=now_utc,
                    source="unavailable",
                    reason="MISSING_PIT_EVENTS",
                ),
                DataError(
                    symbol=symbol,
                    stage="events",
                    code="MISSING_PIT_EVENTS",
                    message="No point-in-time event snapshot available",
                ),
            )

        if self.offline_only:
            return (
                EventSnapshot(
                    symbol=symbol,
                    status="unknown",
                    observed_at=now_utc,
                    source="offline_miss",
                    reason="OFFLINE_EVENT_MISS",
                ),
                DataError(
                    symbol=symbol,
                    stage="events",
                    code="OFFLINE_EVENT_MISS",
                    message="Offline mode enabled and symbol not in offline event snapshots",
                ),
            )

        if deadline is not None and self._clock() >= deadline:
            return (
                EventSnapshot(
                    symbol=symbol,
                    status="unknown",
                    observed_at=now_utc,
                    source="deadline_exceeded",
                    reason="STAGE_DURATION_BUDGET_EXHAUSTED",
                ),
                DataError(
                    symbol=symbol,
                    stage="events",
                    code="STAGE_DURATION_BUDGET_EXHAUSTED",
                    message="Event fetch skipped due to duration deadline",
                ),
            )

        if self.auth_blocked:
            return (
                EventSnapshot(
                    symbol=symbol,
                    status="unknown",
                    observed_at=now_utc,
                    source="auth_blocked",
                    reason="EVENT_PROVIDER_UNAVAILABLE",
                ),
                DataError(
                    symbol=symbol,
                    stage="events",
                    code="EVENT_PROVIDER_UNAVAILABLE",
                    message="Event provider circuit-broken after consecutive 401/empty responses",
                ),
            )

        if not self._consume_budget():
            return (
                EventSnapshot(
                    symbol=symbol,
                    status="unknown",
                    observed_at=now_utc,
                    source="budget_exhausted",
                    reason="EVENT_BUDGET_EXHAUSTED",
                ),
                DataError(
                    symbol=symbol,
                    stage="events",
                    code="EVENT_BUDGET_EXHAUSTED",
                    message="Event request budget exhausted",
                ),
            )

        t0 = time.perf_counter()
        t1 = t0
        t2 = t0
        success = False
        is_429 = is_timeout = False

        try:
            acquired, _ = self._limiter.acquire_before(deadline=deadline)
            if not acquired:
                return (
                    EventSnapshot(
                        symbol=symbol,
                        status="unknown",
                        observed_at=now_utc,
                        source="deadline_exceeded",
                        reason="STAGE_DURATION_BUDGET_EXHAUSTED",
                    ),
                    DataError(
                        symbol=symbol,
                        stage="events",
                        code="STAGE_DURATION_BUDGET_EXHAUSTED",
                        message="Event fetch rate-limiter wait exceeded duration deadline",
                    ),
                )
            t1 = time.perf_counter()

            ticker = yf.Ticker(symbol)
            next_earn, timing, parsed_ok = _extract_earnings_from_calendar(
                getattr(ticker, "calendar", None)
            )
            t2 = time.perf_counter()

            if not parsed_ok:
                self._record_auth_failure()
                snap = EventSnapshot(
                    symbol=symbol,
                    status="unknown",
                    observed_at=now_utc,
                    source="yfinance.calendar",
                    reason="EVENT_CALENDAR_EMPTY_OR_UNAVAILABLE",
                )
                return snap, DataError(
                    symbol=symbol,
                    stage="events",
                    code="EVENT_CALENDAR_EMPTY",
                    message="Yahoo calendar payload empty or unauthorized",
                )

            if next_earn is not None and (as_of_session is None or next_earn >= as_of_session):
                snap = EventSnapshot(
                    symbol=symbol,
                    status="upcoming",
                    next_earnings_date=next_earn,
                    session_timing=timing,
                    observed_at=now_utc,
                    available_at=None,
                    is_point_in_time=False,
                    source="yfinance.calendar",
                )
            else:
                snap = EventSnapshot(
                    symbol=symbol,
                    status="checked_clear",
                    next_earnings_date=next_earn,
                    session_timing=timing,
                    observed_at=now_utc,
                    available_at=None,
                    is_point_in_time=False,
                    source="yfinance.calendar",
                )

            with self._lock:
                self._memory_cache[symbol] = snap
            success = True
            self._reset_auth_failures()
            self._limiter.on_success()
            return snap, None

        except Exception as e:
            t2 = time.perf_counter()
            msg = str(e).lower()
            is_429 = "429" in msg or "too many requests" in msg
            is_timeout = "timeout" in msg
            is_auth = (
                "401" in msg
                or "unauthorized" in msg
                or "invalid crumb" in msg
                or "unable to access this feature" in msg
            )
            if is_429 or is_timeout:
                self._limiter.on_rate_limit()
            if is_auth:
                self._record_auth_failure()
                return (
                    EventSnapshot(
                        symbol=symbol,
                        status="unknown",
                        observed_at=now_utc,
                        source="yfinance.calendar",
                        reason="EVENT_AUTH_FAILED",
                    ),
                    DataError(
                        symbol=symbol,
                        stage="events",
                        code="EVENT_AUTH_OR_EMPTY",
                        message=str(e),
                    ),
                )
            return (
                EventSnapshot(
                    symbol=symbol,
                    status="unknown",
                    observed_at=now_utc,
                    source="yfinance.calendar",
                    reason="EVENT_FETCH_FAILED",
                ),
                DataError(
                    symbol=symbol,
                    stage="events",
                    code="EVENT_FETCH_FAILED",
                    message=str(e),
                ),
            )
        finally:
            t_end = time.perf_counter()
            self.stats.record(
                success=success,
                wait_time=t1 - t0,
                request_time=t2 - t1,
                total_time=t_end - t0,
                is_rate_limit=is_429,
                is_timeout=is_timeout,
            )

    def fetch_batch(
        self,
        symbols: Iterable[str],
        *,
        as_of_session: Optional[date] = None,
        eval_cutoff: Optional[datetime] = None,
        require_point_in_time: bool = False,
        existing_fundamentals: Optional[Mapping[str, FundamentalSnapshot]] = None,
        deadline: Optional[float] = None,
    ) -> Tuple[Dict[str, EventSnapshot], List[DataError], bool]:
        out: Dict[str, EventSnapshot] = {}
        errors: List[DataError] = []
        partial = False

        for sym in dict.fromkeys(symbols):
            snap, err = self.get_snapshot(
                sym,
                as_of_session=as_of_session,
                eval_cutoff=eval_cutoff,
                require_point_in_time=require_point_in_time,
                existing_fundamental=(
                    existing_fundamentals.get(sym) if existing_fundamentals else None
                ),
                deadline=deadline,
            )
            out[sym] = snap
            if err is not None:
                errors.append(err)
                if err.code in (
                    "EVENT_BUDGET_EXHAUSTED",
                    "EVENT_PROVIDER_UNAVAILABLE",
                    "STAGE_DURATION_BUDGET_EXHAUSTED",
                ):
                    partial = True

        if self.auth_blocked:
            partial = True

        return out, errors, partial
