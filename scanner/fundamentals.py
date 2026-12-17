from datetime import date, datetime, timezone
import math
import threading
import time
from typing import Callable, Dict, Iterable, List, Optional, Tuple
import yfinance as yf

from scanner.data_contract import DataError
from scanner.models.run_manifest import RequestBudget
from scanner.models.setup import FundamentalSnapshot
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


def _opt_float(val: object) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
        return f if math.isfinite(f) else None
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


class FundamentalsProvider:
    """
    独立基本面数据提供器：
    - 仅由 Orchestrator / StagedPipeline 在 Stage D 为少量候选调用，Strategy 禁止直接触发网络请求；
    - 拥有独立 RateLimiter 与 RequestBudget.max_fundamental_requests 硬预算；
    - 仅在单轮运行内使用线程安全内存字典去重，绝不写跨 Run 伪持久 JSON 文件；
    - 显式记录 reported_at / period_end / available_at 与 is_point_in_time 语义。
    """

    def __init__(
        self,
        max_calls_per_sec: int = 2,
        budget: Optional[RequestBudget] = None,
        offline_snapshots: Optional[Dict[str, FundamentalSnapshot]] = None,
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
        self._memory_cache: Dict[str, FundamentalSnapshot] = dict(offline_snapshots or {})
        self.offline_only = offline_only
        self.max_consecutive_auth_failures = max(1, int(max_consecutive_auth_failures))
        self.requests_used: int = 0
        self.in_run_reuses: int = 0
        self.budget_exhausted: bool = False
        self.auth_blocked: bool = False
        self._consecutive_auth_failures: int = 0

    @staticmethod
    def _has_fundamental_payload(info: Dict[str, object]) -> bool:
        if not info or not isinstance(info, dict):
            return False
        mcap = info.get("marketCap")
        if mcap is not None and float(mcap or 0.0) > 0:
            return True
        for key in (
            "revenueGrowth",
            "earningsGrowth",
            "returnOnEquity",
            "operatingMargins",
            "freeCashflow",
        ):
            if info.get(key) is not None:
                return True
        return False

    def _record_auth_failure(self) -> bool:
        with self._lock:
            self._consecutive_auth_failures += 1
            if (
                not self.auth_blocked
                and self._consecutive_auth_failures >= self.max_consecutive_auth_failures
            ):
                self.auth_blocked = True
                print(
                    f"[WARN] FundamentalsProvider 连续 {self._consecutive_auth_failures} 次遭遇 "
                    f"401/空响应，已触发熔断并跳过本轮剩余基本面请求。"
                )
                return True
            return self.auth_blocked

    def _reset_auth_failures(self) -> None:
        with self._lock:
            self._consecutive_auth_failures = 0

    def _consume_budget(self) -> bool:
        with self._lock:
            if self.requests_used >= self.budget.max_fundamental_requests:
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
        deadline: Optional[float] = None,
    ) -> Tuple[Optional[FundamentalSnapshot], Optional[DataError]]:
        with self._lock:
            cached = self._memory_cache.get(symbol)
            if cached is not None:
                self.in_run_reuses += 1
                if require_point_in_time:
                    if not cached.is_point_in_time or cached.available_at is None:
                        return None, DataError(
                            symbol=symbol,
                            stage="fundamentals",
                            code="NON_POINT_IN_TIME",
                            message="Fundamental snapshot lacks point-in-time available_at",
                        )
                    if not _is_pit_available(cached.available_at, as_of_session, eval_cutoff):
                        return None, DataError(
                            symbol=symbol,
                            stage="fundamentals",
                            code="FUTURE_FUNDAMENTAL_LOOKAHEAD",
                            message=f"available_at={cached.available_at} > cutoff={eval_cutoff or as_of_session}",
                        )
                return cached, None

        if require_point_in_time:
            return None, DataError(
                symbol=symbol,
                stage="fundamentals",
                code="MISSING_PIT_FUNDAMENTALS",
                message="Live yfinance ticker.info is not point-in-time and cannot be used in historical backtest",
            )

        if self.offline_only:
            return None, DataError(
                symbol=symbol,
                stage="fundamentals",
                code="OFFLINE_FUNDAMENTAL_MISS",
                message="Offline mode enabled and symbol not in offline snapshots",
            )

        if deadline is not None and self._clock() >= deadline:
            return None, DataError(
                symbol=symbol,
                stage="fundamentals",
                code="STAGE_DURATION_BUDGET_EXHAUSTED",
                message="Fundamental fetch skipped due to duration deadline",
            )

        if self.auth_blocked:
            return None, DataError(
                symbol=symbol,
                stage="fundamentals",
                code="FUNDAMENTAL_PROVIDER_UNAVAILABLE",
                message="Fundamentals provider circuit-broken after consecutive 401/empty responses",
            )

        if not self._consume_budget():
            return None, DataError(
                symbol=symbol,
                stage="fundamentals",
                code="FUNDAMENTAL_BUDGET_EXHAUSTED",
                message="Fundamental request budget exhausted",
            )

        t0 = time.perf_counter()
        t1 = t0
        t2 = t0
        success = False
        is_429 = is_timeout = False

        try:
            acquired, _ = self._limiter.acquire_before(deadline=deadline)
            if not acquired:
                return None, DataError(
                    symbol=symbol,
                    stage="fundamentals",
                    code="STAGE_DURATION_BUDGET_EXHAUSTED",
                    message="Fundamental fetch rate-limiter wait exceeded duration deadline",
                )
            t1 = time.perf_counter()

            info = yf.Ticker(symbol).info or {}
            t2 = time.perf_counter()

            if not self._has_fundamental_payload(info):
                self._record_auth_failure()
                return None, DataError(
                    symbol=symbol,
                    stage="fundamentals",
                    code="FUNDAMENTAL_AUTH_OR_EMPTY",
                    message="Yahoo ticker.info returned empty or unauthorized payload",
                )

            mcap = _opt_float(info.get("marketCap"))
            rev_growth = _opt_float(info.get("revenueGrowth"))
            eps_growth = _opt_float(info.get("earningsGrowth"))
            roe = _opt_float(info.get("returnOnEquity"))
            op_margin = _opt_float(info.get("operatingMargins"))
            fcf = _opt_float(info.get("freeCashflow"))
            forward_eps = _opt_float(info.get("forwardEps"))
            trailing_eps = _opt_float(info.get("trailingEps"))
            earnings_q_growth = _opt_float(info.get("earningsQuarterlyGrowth"))
            forward_pe = _opt_float(info.get("forwardPE"))
            sector = str(info.get("sector") or "Unknown")

            period_end = _parse_date_safe(info.get("mostRecentQuarter"))
            reported_at = _parse_date_safe(info.get("lastFiscalYearEnd")) or period_end
            next_earnings = _parse_date_safe(info.get("earningsTimestampStart"))

            snap = FundamentalSnapshot(
                symbol=symbol,
                market_cap=mcap,
                rev_growth=rev_growth,
                eps_growth=eps_growth,
                roe=roe,
                op_margin=op_margin,
                fcf=fcf,
                sector=sector,
                reported_at=reported_at,
                period_end=period_end,
                available_at=None,  # 当前采集快照不伪造历史可用时间
                observed_at=datetime.now(tz=timezone.utc),
                next_earnings_date=next_earnings,
                is_point_in_time=False,
                source="yfinance.info",
                forward_eps=forward_eps,
                trailing_eps=trailing_eps,
                earnings_quarterly_growth=earnings_q_growth,
                forward_pe=forward_pe,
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
                return None, DataError(
                    symbol=symbol,
                    stage="fundamentals",
                    code="FUNDAMENTAL_AUTH_OR_EMPTY",
                    message=str(e),
                )
            return None, DataError(
                symbol=symbol,
                stage="fundamentals",
                code="FUNDAMENTAL_FETCH_FAILED",
                message=str(e),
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
        deadline: Optional[float] = None,
    ) -> Tuple[Dict[str, FundamentalSnapshot], List[DataError], bool]:
        out: Dict[str, FundamentalSnapshot] = {}
        errors: List[DataError] = []
        partial = False

        for sym in dict.fromkeys(symbols):
            snap, err = self.get_snapshot(
                sym,
                as_of_session=as_of_session,
                eval_cutoff=eval_cutoff,
                require_point_in_time=require_point_in_time,
                deadline=deadline,
            )
            if snap is not None:
                out[sym] = snap
            if err is not None:
                errors.append(err)
                if err.code in (
                    "FUNDAMENTAL_BUDGET_EXHAUSTED",
                    "FUNDAMENTAL_PROVIDER_UNAVAILABLE",
                    "STAGE_DURATION_BUDGET_EXHAUSTED",
                ):
                    partial = True

        if self.auth_blocked:
            partial = True

        return out, errors, partial
