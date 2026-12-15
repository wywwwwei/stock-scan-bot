import threading
from typing import Dict


class RequestStats:
    """
    线程安全的请求统计器，分开记录 429、5xx、timeout 与 fallback 次数 (M22 / M25)。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.reset()

    def reset(self) -> None:
        with self._lock:
            self.total_calls: int = 0
            self.failed_calls: int = 0
            self.rate_limit_calls: int = 0
            self.timeout_calls: int = 0
            self.server_error_calls: int = 0
            self.fallback_calls: int = 0

            self.total_wait_time: float = 0.0
            self.total_request_time: float = 0.0
            self.total_time: float = 0.0

            self.max_wait_time: float = 0.0
            self.max_request_time: float = 0.0
            self.max_total_time: float = 0.0

    def record(
        self,
        success: bool,
        wait_time: float,
        request_time: float,
        total_time: float,
        *,
        is_rate_limit: bool = False,
        is_timeout: bool = False,
        is_server_error: bool = False,
        is_fallback: bool = False,
    ) -> None:
        with self._lock:
            self.total_calls += 1

            if not success:
                self.failed_calls += 1
            if is_rate_limit:
                self.rate_limit_calls += 1
            if is_timeout:
                self.timeout_calls += 1
            if is_server_error:
                self.server_error_calls += 1
            if is_fallback:
                self.fallback_calls += 1

            self.total_wait_time += wait_time
            self.total_request_time += request_time
            self.total_time += total_time

            if wait_time > self.max_wait_time:
                self.max_wait_time = wait_time
            if request_time > self.max_request_time:
                self.max_request_time = request_time
            if total_time > self.max_total_time:
                self.max_total_time = total_time

    def summary(self) -> Dict[str, float]:
        with self._lock:
            if self.total_calls == 0:
                return {}

            return {
                "total_calls": self.total_calls,
                "failed_calls": self.failed_calls,
                "rate_limit_calls": self.rate_limit_calls,
                "timeout_calls": self.timeout_calls,
                "server_error_calls": self.server_error_calls,
                "fallback_calls": self.fallback_calls,
                "failure_rate": self.failed_calls / self.total_calls,
                "avg_wait_ms": (self.total_wait_time / self.total_calls) * 1000,
                "avg_request_ms": (self.total_request_time / self.total_calls) * 1000,
                "avg_total_ms": (self.total_time / self.total_calls) * 1000,
                "max_wait_ms": self.max_wait_time * 1000,
                "max_request_ms": self.max_request_time * 1000,
                "max_total_ms": self.max_total_time * 1000,
            }

    def print_summary(self, title: str | None = None) -> None:
        if title:
            print("\n" + "=" * 60)
            print(f"📊 {title} Request Stats")
            print("=" * 60)

        stats = self.summary()
        if not stats:
            print("[STATS] no requests recorded")
            return

        print(
            f"Total Calls      : {stats['total_calls']}\n"
            f"Failed Calls     : {stats['failed_calls']} "
            f"({stats['failure_rate'] * 100:.1f}%)\n"
            f"Rate Limit (429) : {stats['rate_limit_calls']} | "
            f"Timeouts: {stats['timeout_calls']} | "
            f"5xx: {stats['server_error_calls']} | "
            f"Fallbacks: {stats['fallback_calls']}\n"
            f"Avg Wait Time    : {stats['avg_wait_ms']:.1f} ms\n"
            f"Avg Request Time : {stats['avg_request_ms']:.1f} ms\n"
            f"Avg Total Time   : {stats['avg_total_ms']:.1f} ms\n"
            f"Max Wait Time    : {stats['max_wait_ms']:.1f} ms\n"
            f"Max Request Time : {stats['max_request_ms']:.1f} ms\n"
            f"Max Total Time   : {stats['max_total_ms']:.1f} ms"
        )
