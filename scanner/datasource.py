from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
import threading
import time
from typing import Callable, Dict, List, Optional, Sequence, Tuple
import pandas as pd
import yfinance as yf

from scanner.data_contract import AdjustmentMode, DataError
from scanner.models.run_manifest import RequestBudget
from utils.rate_limiter import RateLimiter, compute_jittered_backoff
from utils.request_stat import RequestStats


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
    if df is None or df.empty:
        return pd.DataFrame()
    out = df.copy()
    if "Close" in out.columns:
        out = out.dropna(subset=["Close"])
        out = out[out["Close"] > 0]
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
    yfinance 统一数据访问层 (M02 / M22 / M23 / A02 / A07)：
    - 强制统一复权口径 adjustment_mode ("auto_adjusted" | "raw")，批量与单股回退 100% 一致；
    - 市场基准与个股历史采用独立限流桶，支持 429/timeout 自适应降速；
    - 批量拉取支持受控并发 (2~4 批次)、失败批次带 jitter 退避与二分重试；
    - 严格受 RequestBudget 硬预算约束，超预算立即停止扩张并标记 partial=True。
    """

    def __init__(
        self,
        max_calls_per_sec: int = 4,
        adjustment_mode: AdjustmentMode = "auto_adjusted",
        provider_name: str = "yfinance",
        budget: Optional[RequestBudget] = None,
        max_batch_concurrency: int = 2,
        enable_sleep_on_backoff: bool = True,
    ) -> None:
        if adjustment_mode not in ("raw", "auto_adjusted"):
            raise ValueError(f"Unsupported adjustment_mode: {adjustment_mode}")

        self.adjustment_mode: AdjustmentMode = adjustment_mode
        self.auto_adjust: bool = adjustment_mode == "auto_adjusted"
        self.provider_name = provider_name
        self.budget = budget or RequestBudget()
        self.max_batch_concurrency = max(1, min(4, int(max_batch_concurrency)))
        self.enable_sleep_on_backoff = enable_sleep_on_backoff

        # 独立限流桶：个股行情 vs 宏观基准
        self._limiter = RateLimiter(1, 1.0 / max(1, max_calls_per_sec))
        self._benchmark_limiter = RateLimiter(1, 1.0 / max(1, max_calls_per_sec))

        self.stats = RequestStats()
        self.benchmark_stats = RequestStats()

        self._budget_lock = threading.Lock()
        self.batch_requests_used: int = 0
        self.fallback_requests_used: int = 0
        self.budget_exhausted: bool = False

    def reset_budget_counters(self) -> None:
        with self._budget_lock:
            self.batch_requests_used = 0
            self.fallback_requests_used = 0
            self.budget_exhausted = False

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

    def history(
        self,
        ticker: str,
        days: int,
        *,
        is_benchmark: bool = False,
        is_fallback: bool = False,
    ) -> pd.DataFrame:
        """
        拉取单只标的最近 N 天历史行情，显式传递与 batch 完全一致的 auto_adjust 参数 (M02)。
        """
        if days <= 0:
            print(f"[WARN] {ticker} 请求天数非法: {days}")
            return pd.DataFrame()

        if is_fallback and not self._consume_fallback_budget():
            return pd.DataFrame()

        limiter = self._benchmark_limiter if is_benchmark else self._limiter
        stats = self.benchmark_stats if is_benchmark else self.stats

        t0 = time.perf_counter()
        t1 = t0
        t2 = t0
        success = False
        is_429 = is_timeout = is_5xx = False

        try:
            limiter.acquire()
            t1 = time.perf_counter()

            # 显式传入 auto_adjust=self.auto_adjust，杜绝 batch 与 fallback 复权口径分叉 (B02)
            df = yf.Ticker(ticker).history(
                period=f"{days}d",
                interval="1d",
                auto_adjust=self.auto_adjust,
            )
            t2 = time.perf_counter()

            cleaned = _clean_ohlcv_df(
                df,
                provider=self.provider_name,
                adjustment_mode=self.adjustment_mode,
            )
            if cleaned.empty:
                return pd.DataFrame()

            success = True
            limiter.on_success()
            return cleaned

        except Exception as e:
            t2 = time.perf_counter()
            is_429, is_timeout, is_5xx = _classify_exception(e)
            if is_429 or is_timeout:
                limiter.on_rate_limit()
            print(f"[ERROR] yfinance 请求失败 {ticker}: {e}")
            return pd.DataFrame()

        finally:
            t_end = time.perf_counter()
            stats.record(
                success=success,
                wait_time=t1 - t0,
                request_time=t2 - t1,
                total_time=t_end - t0,
                is_rate_limit=is_429,
                is_timeout=is_timeout,
                is_server_error=is_5xx,
                is_fallback=is_fallback,
            )

    def _raw_download_batch(
        self,
        tickers: Sequence[str],
        days: int,
        timeout_sec: float,
        *,
        is_benchmark: bool = False,
    ) -> Tuple[Dict[str, pd.DataFrame], Optional[Exception]]:
        limiter = self._benchmark_limiter if is_benchmark else self._limiter
        stats = self.benchmark_stats if is_benchmark else self.stats

        results: Dict[str, pd.DataFrame] = {}
        t0 = time.perf_counter()
        t1 = t0
        t2 = t0
        success = False
        is_429 = is_timeout = is_5xx = False
        caught_exc: Optional[Exception] = None

        try:
            limiter.acquire()
            t1 = time.perf_counter()

            df = yf.download(
                tickers=" ".join(tickers),
                period=f"{days}d",
                interval="1d",
                group_by="ticker",
                auto_adjust=self.auto_adjust,
                threads=False,
                progress=False,
                timeout=timeout_sec,
            )
            t2 = time.perf_counter()

            if df is not None and not df.empty:
                if df.columns.nlevels == 2:
                    level_0_tickers = set(df.columns.get_level_values(0))
                    for ticker in tickers:
                        if ticker in level_0_tickers:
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
            t2 = time.perf_counter()
            caught_exc = e
            is_429, is_timeout, is_5xx = _classify_exception(e)
            if is_429 or is_timeout:
                limiter.on_rate_limit()
            print(f"[ERROR] yfinance 批量拉取异常 ({len(tickers)} 只股票): {e}")

        finally:
            t_end = time.perf_counter()
            stats.record(
                success=success,
                wait_time=t1 - t0,
                request_time=t2 - t1,
                total_time=t_end - t0,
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
    ) -> Dict[str, pd.DataFrame]:
        """向后兼容单批接口：显式使用统一 adjustment_mode。"""
        if not tickers or days <= 0:
            return {}
        if not is_benchmark and not self._consume_batch_budget():
            return {}
        res, _ = self._raw_download_batch(
            tickers, days, timeout_sec, is_benchmark=is_benchmark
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
    ) -> Tuple[Dict[str, pd.DataFrame], List[DataError], bool]:
        """
        受治理的批量拉取入口 (M22 / M23 / A07)：
        1. 按受控并发 (2~4 批次，429 时自动退化为 1) 分批拉取；
        2. 整批失败时先带 jitter 指数退避，再二分拆批重试，避免立即引发单股 fallback 风暴；
        3. 单股回退严格受 RequestBudget.max_fallback_requests 限制，耗尽后停止并标记 partial=True。
        """
        unique_tickers = list(dict.fromkeys(tickers))
        if not unique_tickers or days <= 0:
            return {}, [], False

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

            fetched, exc = self._raw_download_batch(chunk, days, timeout_sec)
            chunk_results.update(fetched)

            if exc is not None or not fetched:
                # 失败批次：先带 jitter 退避，再二分拆分定位，而不是立刻拆成几十个单股请求
                if len(chunk) > 1 and depth < max_split_depth:
                    if self.enable_sleep_on_backoff:
                        time.sleep(compute_jittered_backoff(depth, base_delay=0.3, max_delay=3.0))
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

            # 对批次内遗漏标的执行有上限的单股 fallback (A07)
            missing = [s for s in chunk if s not in chunk_results]
            if missing and allow_fallback:
                for sym in missing:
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
                    fb_df = self.history(sym, days, is_fallback=False)
                    # 上面已扣除 fallback budget，因此这里记录 fallback 统计
                    self.stats.fallback_calls += 1
                    if not fb_df.empty:
                        chunk_results[sym] = fb_df
                    else:
                        chunk_errors.append(
                            DataError(
                                symbol=sym,
                                stage=stage,
                                code="MISSING_AFTER_FALLBACK",
                                message="No valid history returned after fallback",
                            )
                        )
            elif missing:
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

        # 自适应并发：若已出现大量 429 则自动降到 1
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
            with ThreadPoolExecutor(max_workers=effective_workers) as executor:
                futures = [executor.submit(_process_chunk, chunk, 0) for chunk in batches]
                for fut in as_completed(futures):
                    c_res, c_err, c_part = fut.result()
                    results.update(c_res)
                    errors.extend(c_err)
                    partial = partial or c_part

        return results, errors, partial
