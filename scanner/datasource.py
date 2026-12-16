from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import threading
import time
from typing import Callable, Dict, List, Optional, Sequence, Tuple
import pandas as pd
import yfinance as yf

from scanner.data_contract import AdjustmentMode, DataError
from scanner.models.run_manifest import RequestBudget
from utils.rate_limiter import RateLimiter, compute_jittered_backoff
from utils.request_stat import RequestStats


_LEGACY_YF_DOWNLOAD_LOCK = threading.Lock()


def _parse_version_tuple(ver_str: str) -> Tuple[int, ...]:
    parts: List[int] = []
    for token in str(ver_str).split("."):
        digits = "".join(ch for ch in token if ch.isdigit())
        if digits:
            parts.append(int(digits))
        else:
            break
    return tuple(parts)


def _needs_legacy_download_lock() -> bool:
    """旧版 yfinance (< 1.8.0) 在并发调用 yf.download 时存在共享结果字典串台风险，需串行化顶层调用。"""
    ver = _parse_version_tuple(getattr(yf, "__version__", "0.0.0"))
    return ver < (1, 8, 0)


def _classify_exception(exc: Exception) -> Tuple[bool, bool, bool]:
    """分类网络异常：(is_rate_limit_429, is_timeout, is_server_5xx)"""
    msg = str(exc).lower()
    is_429 = "429" in msg or "too many requests" in msg or "rate limit" in msg
    is_timeout = "timeout" in msg or "timed out" in msg or isinstance(exc, TimeoutError)
    is_5xx = any(code in msg for code in ("500", "502", "503", "504", "bad gateway", "service unavailable"))
    return is_429, is_timeout, is_5xx


def _clean_ohlcv_df(
    df: pd.DataFrame,
    *,
    provider: str,
    adjustment_mode: AdjustmentMode,
    interval: str = "1d",
    timezone: str = "America/New_York",
) -> pd.DataFrame:
    """
    仅移除多标的拼接产生的全空占位行（如次新股上市前），保留任何含非空值的内部损坏行交由 DataQualityGate 严格校验。
    """
    if df is None or df.empty:
        return pd.DataFrame()
    out = df.dropna(how="all").copy()
    if out.empty:
        return pd.DataFrame()
    out.attrs = {
        "provider": provider,
        "adjustment_mode": adjustment_mode,
        "interval": interval,
        "timezone": timezone,
    }
    return out


class YahooFinanceDataSource:
    """
    yfinance 统一数据访问层：
    - 强制统一复权口径 adjustment_mode ("auto_adjusted" | "raw")，批量与单股回退 100% 一致；
    - 市场基准与个股历史采用独立限流桶，支持 429/timeout 自适应降速；
    - 批量拉取支持受控并发、旧版 yfinance 顶层串行锁、返回集合归属校验、失败批次带 jitter 退避与二分重试；
    - 严格受 RequestBudget 次数预算与单调时钟阶段/全程截止时间约束，到点立即停止派发并标记 partial=True。
    """

    def __init__(
        self,
        max_calls_per_sec: int = 4,
        adjustment_mode: AdjustmentMode = "auto_adjusted",
        provider_name: str = "yfinance",
        budget: Optional[RequestBudget] = None,
        max_batch_concurrency: int = 2,
        enable_sleep_on_backoff: bool = True,
        monotonic_clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if adjustment_mode not in ("raw", "auto_adjusted"):
            raise ValueError(f"Unsupported adjustment_mode: {adjustment_mode}")

        self.adjustment_mode: AdjustmentMode = adjustment_mode
        self.auto_adjust: bool = adjustment_mode == "auto_adjusted"
        self.provider_name = provider_name
        self.budget = budget or RequestBudget()
        self.max_batch_concurrency = max(1, min(4, int(max_batch_concurrency)))
        self.enable_sleep_on_backoff = enable_sleep_on_backoff
        self._clock = monotonic_clock
        self._sleep = sleeper

        # 独立限流桶：个股行情 vs 宏观基准
        self._limiter = RateLimiter(
            1,
            1.0 / max(1, max_calls_per_sec),
            monotonic_clock=monotonic_clock,
            sleeper=sleeper,
        )
        self._benchmark_limiter = RateLimiter(
            1,
            1.0 / max(1, max_calls_per_sec),
            monotonic_clock=monotonic_clock,
            sleeper=sleeper,
        )

        self.stats = RequestStats()
        self.benchmark_stats = RequestStats()

        self._budget_lock = threading.Lock()
        self.batch_requests_used: int = 0
        self.fallback_requests_used: int = 0
        self.budget_exhausted: bool = False
        self.deadline_exceeded: bool = False

    def reset_budget_counters(self) -> None:
        with self._budget_lock:
            self.batch_requests_used = 0
            self.fallback_requests_used = 0
            self.budget_exhausted = False
            self.deadline_exceeded = False

    def _consume_batch_budget(self) -> bool:
        with self._budget_lock:
            if self.batch_requests_used >= self.budget.max_batch_requests:
                self.budget_exhausted = True
                return False
            self.batch_requests_used += 1
            return True

    def _consume_fallback_budget(self) -> bool:
        with self._budget_lock:
            if self.fallback_requests_used >= self.budget.max_fallback_requests:
                self.budget_exhausted = True
                return False
            self.fallback_requests_used += 1
            return True

    def _resolve_deadline(
        self,
        *,
        stage_deadline: Optional[float] = None,
        run_deadline: Optional[float] = None,
    ) -> Tuple[Optional[float], str]:
        """计算有效单调时钟截止时间，并返回对应的超限原因码。"""
        now = self._clock()
        candidates: List[Tuple[float, str]] = []

        if self.budget.max_total_duration_seconds <= 0:
            return now, "RUN_DEADLINE_EXCEEDED"
        if self.budget.max_stage_duration_seconds <= 0:
            return now, "STAGE_DEADLINE_EXCEEDED"

        if run_deadline is not None:
            candidates.append((run_deadline, "RUN_DEADLINE_EXCEEDED"))
        if stage_deadline is not None:
            candidates.append((stage_deadline, "STAGE_DEADLINE_EXCEEDED"))
        else:
            candidates.append((now + self.budget.max_stage_duration_seconds, "STAGE_DEADLINE_EXCEEDED"))

        eff_deadline, reason = min(candidates, key=lambda x: x[0])
        return eff_deadline, reason

    def _is_past_deadline(self, deadline: Optional[float]) -> bool:
        if deadline is None:
            return False
        if self._clock() >= deadline:
            with self._budget_lock:
                self.deadline_exceeded = True
            return True
        return False

    def history(
        self,
        ticker: str,
        days: int,
        *,
        is_benchmark: bool = False,
        is_fallback: bool = False,
        deadline: Optional[float] = None,
    ) -> pd.DataFrame:
        """
        拉取单只标的最近 N 天历史行情，显式传递与 batch 完全一致的 auto_adjust 参数。
        """
        if days <= 0:
            print(f"[WARN] {ticker} 请求天数非法: {days}")
            return pd.DataFrame()

        if self._is_past_deadline(deadline):
            return pd.DataFrame()

        if is_fallback and not self._consume_fallback_budget():
            return pd.DataFrame()

        limiter = self._benchmark_limiter if is_benchmark else self._limiter
        stats = self.benchmark_stats if is_benchmark else self.stats

        t0 = self._clock()
        t1 = t0
        t2 = t0
        success = False
        is_429 = is_timeout = is_5xx = False

        try:
            acquired, _ = limiter.acquire_before(deadline=deadline)
            if not acquired:
                with self._budget_lock:
                    self.deadline_exceeded = True
                return pd.DataFrame()
            t1 = self._clock()

            # 显式传入 auto_adjust=self.auto_adjust，保持 batch 与 fallback 复权口径一致
            df = yf.Ticker(ticker).history(
                period=f"{days}d",
                interval="1d",
                auto_adjust=self.auto_adjust,
            )
            t2 = self._clock()

            if self._is_past_deadline(deadline):
                return pd.DataFrame()

            cleaned = _clean_ohlcv_df(
                df,
                provider=self.provider_name,
                adjustment_mode=self.adjustment_mode,
            )
            if not cleaned.empty:
                success = True
                limiter.on_success()
            return cleaned

        except Exception as e:
            t2 = self._clock()
            is_429, is_timeout, is_5xx = _classify_exception(e)
            if is_429 or is_timeout:
                limiter.on_rate_limit()
            print(f"[ERROR] {ticker} 请求失败: {e}")
            return pd.DataFrame()

        finally:
            t_end = self._clock()
            stats.record(
                success=success,
                wait_time=max(0.0, t1 - t0),
                request_time=max(0.0, t2 - t1),
                total_time=max(0.0, t_end - t0),
                is_rate_limit=is_429,
                is_timeout=is_timeout,
                is_server_error=is_5xx,
            )

    def _raw_download_batch(
        self,
        tickers: List[str],
        days: int,
        timeout_sec: float,
        *,
        is_benchmark: bool = False,
        deadline: Optional[float] = None,
    ) -> Tuple[Dict[str, pd.DataFrame], Optional[Exception]]:
        limiter = self._benchmark_limiter if is_benchmark else self._limiter
        stats = self.benchmark_stats if is_benchmark else self.stats

        results: Dict[str, pd.DataFrame] = {}
        t0 = self._clock()
        t1 = t0
        t2 = t0
        success = False
        is_429 = is_timeout = is_5xx = False
        caught_exc: Optional[Exception] = None

        if self._is_past_deadline(deadline):
            return {}, TimeoutError("Deadline exceeded before batch download")

        try:
            acquired, _ = limiter.acquire_before(deadline=deadline)
            if not acquired:
                with self._budget_lock:
                    self.deadline_exceeded = True
                return {}, TimeoutError("Deadline exceeded while waiting for rate limiter")
            t1 = self._clock()

            eff_timeout = timeout_sec
            if deadline is not None:
                remaining = deadline - t1
                if remaining <= 0:
                    with self._budget_lock:
                        self.deadline_exceeded = True
                    return {}, TimeoutError("Deadline exceeded before download")
                eff_timeout = min(timeout_sec, max(0.5, remaining))

            def _do_download() -> pd.DataFrame:
                return yf.download(
                    tickers=" ".join(tickers),
                    period=f"{days}d",
                    interval="1d",
                    group_by="ticker",
                    auto_adjust=self.auto_adjust,
                    threads=False,
                    progress=False,
                    timeout=eff_timeout,
                )

            if _needs_legacy_download_lock():
                with _LEGACY_YF_DOWNLOAD_LOCK:
                    df = _do_download()
            else:
                df = _do_download()

            t2 = self._clock()

            if self._is_past_deadline(deadline):
                return {}, TimeoutError("Deadline exceeded; late batch result discarded")

            requested_set = set(tickers)
            if df is not None and not df.empty:
                if df.columns.nlevels == 2:
                    level_0_tickers = set(df.columns.get_level_values(0))
                    for ticker in tickers:
                        if ticker in level_0_tickers and ticker in requested_set:
                            cleaned = _clean_ohlcv_df(
                                df[ticker],
                                provider=self.provider_name,
                                adjustment_mode=self.adjustment_mode,
                            )
                            if not cleaned.empty:
                                results[ticker] = cleaned
                elif df.columns.nlevels == 1 and len(tickers) == 1:
                    cleaned = _clean_ohlcv_df(
                        df,
                        provider=self.provider_name,
                        adjustment_mode=self.adjustment_mode,
                    )
                    if not cleaned.empty:
                        results[tickers[0]] = cleaned

            success = bool(results)
            if success:
                limiter.on_success()

        except Exception as e:
            t2 = self._clock()
            caught_exc = e
            is_429, is_timeout, is_5xx = _classify_exception(e)
            if is_429 or is_timeout:
                limiter.on_rate_limit()
            print(f"[ERROR] yfinance 批量拉取异常 ({len(tickers)} 只股票): {e}")

        finally:
            t_end = self._clock()
            stats.record(
                success=success,
                wait_time=max(0.0, t1 - t0),
                request_time=max(0.0, t2 - t1),
                total_time=max(0.0, t_end - t0),
                is_rate_limit=is_429,
                is_timeout=is_timeout,
                is_server_error=is_5xx,
            )

        return results, caught_exc

    def history_batch(
        self,
        tickers: List[str],
        days: int,
        timeout_sec: float = 30.0,
        *,
        is_benchmark: bool = False,
        deadline: Optional[float] = None,
    ) -> Dict[str, pd.DataFrame]:
        """向后兼容单批接口：显式使用统一 adjustment_mode。"""
        if not tickers or days <= 0 or self._is_past_deadline(deadline):
            return {}
        if not is_benchmark and not self._consume_batch_budget():
            return {}
        res, _ = self._raw_download_batch(
            tickers, days, timeout_sec, is_benchmark=is_benchmark, deadline=deadline
        )
        return res

    def fetch_histories_governed(
        self,
        tickers: Sequence[str],
        days: int,
        *,
        batch_size: int = 40,
        timeout_sec: float = 30.0,
        stage: str = "history",
        allow_fallback: bool = True,
        max_split_depth: int = 2,
        stage_deadline: Optional[float] = None,
        run_deadline: Optional[float] = None,
    ) -> Tuple[Dict[str, pd.DataFrame], List[DataError], bool]:
        """
        受治理的批量拉取入口：
        1. 传播单调时钟阶段/全程截止时间，0 秒或到点时立即停止派发，不阻塞等待晚到结果；
        2. 按受控并发 (429 时自动退化为 1) 分批拉取，并严格核对每个批次的标的归属集合；
        3. 整批失败时带 jitter 退避后二分拆批重试；
        4. 单股回退严格受 RequestBudget.max_fallback_requests 与截止时间约束。
        """
        unique_tickers = list(dict.fromkeys(tickers))
        if not unique_tickers or days <= 0:
            return {}, [], False

        eff_deadline, deadline_code = self._resolve_deadline(
            stage_deadline=stage_deadline,
            run_deadline=run_deadline,
        )

        # 预算为 0 或已超时：绝不派发任何请求
        if self._is_past_deadline(eff_deadline):
            errs = [
                DataError(
                    symbol=sym,
                    stage=stage,
                    code=deadline_code,
                    message=f"Skipped before dispatch due to {deadline_code}",
                )
                for sym in unique_tickers
            ]
            return {}, errs, True

        batches = [
            unique_tickers[i : i + batch_size]
            for i in range(0, len(unique_tickers), batch_size)
        ]

        results: Dict[str, pd.DataFrame] = {}
        errors: List[DataError] = []
        partial = False

        def _process_chunk(chunk: List[str], depth: int) -> Tuple[Dict[str, pd.DataFrame], List[DataError], bool]:
            chunk_results: Dict[str, pd.DataFrame] = {}
            chunk_errors: List[DataError] = []
            chunk_partial = False
            chunk_set = set(chunk)

            if self._is_past_deadline(eff_deadline):
                chunk_partial = True
                for sym in chunk:
                    chunk_errors.append(
                        DataError(
                            symbol=sym,
                            stage=stage,
                            code=deadline_code,
                            message=f"Chunk skipped due to {deadline_code}",
                        )
                    )
                return chunk_results, chunk_errors, chunk_partial

            if not self._consume_batch_budget():
                chunk_partial = True
                for sym in chunk:
                    chunk_errors.append(
                        DataError(
                            symbol=sym,
                            stage=stage,
                            code="BATCH_BUDGET_EXHAUSTED",
                            message="Batch request budget exhausted",
                        )
                    )
                return chunk_results, chunk_errors, chunk_partial

            fetched, exc = self._raw_download_batch(
                chunk, days, timeout_sec, deadline=eff_deadline
            )
            # 严格校验返回归属：绝不接收不属于当前批次请求的标的
            for sym, df in fetched.items():
                if sym in chunk_set:
                    chunk_results[sym] = df

            if self._is_past_deadline(eff_deadline):
                chunk_partial = True
                for sym in chunk:
                    if sym not in chunk_results:
                        chunk_errors.append(
                            DataError(
                                symbol=sym,
                                stage=stage,
                                code=deadline_code,
                                message=f"Stopped after {deadline_code}",
                            )
                        )
                return chunk_results, chunk_errors, chunk_partial

            if exc is not None or not chunk_results:
                # 失败批次：先带 jitter 退避，再二分拆分定位
                if len(chunk) > 1 and depth < max_split_depth and not self._is_past_deadline(eff_deadline):
                    if self.enable_sleep_on_backoff:
                        delay = compute_jittered_backoff(depth, base_delay=0.3, max_delay=3.0)
                        if eff_deadline is None or self._clock() + delay < eff_deadline:
                            self._sleep(delay)
                    mid = len(chunk) // 2
                    left_res, left_err, left_p = _process_chunk(chunk[:mid], depth + 1)
                    right_res, right_err, right_p = _process_chunk(chunk[mid:], depth + 1)
                    chunk_results.update(left_res)
                    chunk_errors.extend(left_err)
                    chunk_results.update(right_res)
                    chunk_errors.extend(right_err)
                    chunk_partial = chunk_partial or left_p or right_p
                    return chunk_results, chunk_errors, chunk_partial

                if exc is not None:
                    chunk_partial = True
                    for sym in chunk:
                        if sym not in chunk_results:
                            chunk_errors.append(
                                DataError(
                                    symbol=sym,
                                    stage=stage,
                                    code="BATCH_FAILED",
                                    message=str(exc),
                                )
                            )
                    return chunk_results, chunk_errors, chunk_partial

            # 对批次内遗漏标的执行有上限、有截止时间的单股 fallback
            missing = [s for s in chunk if s not in chunk_results]
            if missing and allow_fallback:
                for sym in missing:
                    if self._is_past_deadline(eff_deadline):
                        chunk_partial = True
                        chunk_errors.append(
                            DataError(
                                symbol=sym,
                                stage=stage,
                                code=deadline_code,
                                message=f"Fallback skipped due to {deadline_code}",
                            )
                        )
                        continue
                    if not self._consume_fallback_budget():
                        chunk_partial = True
                        chunk_errors.append(
                            DataError(
                                symbol=sym,
                                stage=stage,
                                code="FALLBACK_BUDGET_EXHAUSTED",
                                message="Fallback request budget exhausted; marked partial",
                            )
                        )
                        continue
                    fb_df = self.history(sym, days, is_fallback=False, deadline=eff_deadline)
                    self.stats.fallback_calls += 1
                    if not fb_df.empty:
                        chunk_results[sym] = fb_df
                    else:
                        if self._is_past_deadline(eff_deadline):
                            chunk_partial = True
                            code = deadline_code
                        else:
                            # 单股补取正常完成但上游无行情（如退市股），交由 DataQualityGate 计入 data_failed 并按覆盖率阈值判定状态
                            code = "MISSING_AFTER_FALLBACK"
                        chunk_errors.append(
                            DataError(
                                symbol=sym,
                                stage=stage,
                                code=code,
                                message="No valid history returned after fallback",
                            )
                        )
            elif missing:
                chunk_partial = True
                for sym in missing:
                    chunk_errors.append(
                        DataError(
                            symbol=sym,
                            stage=stage,
                            code="MISSING_IN_BATCH",
                            message="Symbol absent from batch response",
                        )
                    )

            return chunk_results, chunk_errors, chunk_partial

        effective_workers = (
            1
            if self._limiter.rate_limit_events >= 2
            else min(self.max_batch_concurrency, len(batches))
        )

        if effective_workers <= 1:
            for chunk in batches:
                c_res, c_err, c_part = _process_chunk(chunk, depth=0)
                results.update(c_res)
                errors.extend(c_err)
                partial = partial or c_part
        else:
            executor = ThreadPoolExecutor(max_workers=effective_workers)
            fut_to_chunk = {}
            pending = set()
            next_idx = 0
            try:
                # 仅在截止时间前逐步提交批次，便于到点立即停发
                while next_idx < len(batches) and len(pending) < effective_workers:
                    if self._is_past_deadline(eff_deadline):
                        break
                    chunk = batches[next_idx]
                    fut = executor.submit(_process_chunk, chunk, 0)
                    fut_to_chunk[fut] = chunk
                    pending.add(fut)
                    next_idx += 1

                while pending:
                    remaining = (
                        max(0.0, eff_deadline - self._clock())
                        if eff_deadline is not None
                        else None
                    )
                    if remaining is not None and remaining <= 0.0:
                        partial = True
                        break
                    done, pending = wait(pending, timeout=remaining, return_when=FIRST_COMPLETED)
                    if not done:
                        partial = True
                        break
                    for fut in done:
                        if self._is_past_deadline(eff_deadline):
                            partial = True
                            continue
                        try:
                            c_res, c_err, c_part = fut.result()
                            results.update(c_res)
                            errors.extend(c_err)
                            partial = partial or c_part
                        except Exception as exc:
                            partial = True
                            for sym in fut_to_chunk[fut]:
                                errors.append(
                                    DataError(
                                        symbol=sym,
                                        stage=stage,
                                        code="BATCH_WORKER_ERROR",
                                        message=str(exc),
                                    )
                                )
                    while next_idx < len(batches) and len(pending) < effective_workers:
                        if self._is_past_deadline(eff_deadline):
                            partial = True
                            break
                        chunk = batches[next_idx]
                        fut = executor.submit(_process_chunk, chunk, 0)
                        fut_to_chunk[fut] = chunk
                        pending.add(fut)
                        next_idx += 1

                # 取消未启动或超时的任务，并为所有未归位标的记录超时原因
                for fut in pending:
                    fut.cancel()
                    partial = True
                    for sym in fut_to_chunk[fut]:
                        if sym not in results:
                            errors.append(
                                DataError(
                                    symbol=sym,
                                    stage=stage,
                                    code=deadline_code,
                                    message=f"In-flight batch exceeded {deadline_code}",
                                )
                            )
                while next_idx < len(batches):
                    partial = True
                    for sym in batches[next_idx]:
                        if sym not in results:
                            errors.append(
                                DataError(
                                    symbol=sym,
                                    stage=stage,
                                    code=deadline_code,
                                    message=f"Batch not dispatched due to {deadline_code}",
                                )
                            )
                    next_idx += 1
            finally:
                # 截止时间已触发时不阻塞等待卡死的远端线程，立刻释放控制权
                wait_on_exit = not self._is_past_deadline(eff_deadline) and not pending
                executor.shutdown(wait=wait_on_exit, cancel_futures=True)

        return results, errors, partial
