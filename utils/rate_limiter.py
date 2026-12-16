import random
import threading
import time
from typing import Callable, Optional, Tuple


class RateLimiter:
    """
    线程安全的自适应速率限制器：
    - 支持固定令牌窗口限流；
    - 收到 429 / timeout 时动态扩大限流间隔（降速），连续成功后缓慢恢复；
    - 支持单调时钟 deadline 传播，到点立即中止等待。
    """

    def __init__(
        self,
        max_calls: int,
        period: float,
        max_backoff_multiplier: float = 8.0,
        monotonic_clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ):
        self.max_calls = max(1, int(max_calls))
        self.base_period = float(period)
        self.period = float(period)
        self.max_backoff_multiplier = max_backoff_multiplier
        self._clock = monotonic_clock or time.monotonic
        self._sleep = sleeper or time.sleep
        self.lock = threading.Lock()
        self.calls: list[float] = []
        self._consecutive_successes: int = 0
        self.rate_limit_events: int = 0

    def acquire_before(self, deadline: Optional[float] = None) -> Tuple[bool, float]:
        """
        在不超过单调时钟 deadline 的前提下获取一次调用许可，返回 (是否成功, 实际等待秒数)。
        """
        waited = 0.0
        with self.lock:
            now = self._clock()
            if deadline is not None and now >= deadline:
                return False, 0.0
            self.calls = [t for t in self.calls if now - t < self.period]

            if len(self.calls) >= self.max_calls:
                sleep_time = self.period - (now - self.calls[0])
                if sleep_time > 0:
                    if deadline is not None and now + sleep_time >= deadline:
                        return False, 0.0
                    self._sleep(sleep_time)
                    waited = sleep_time
                    now = self._clock()
                    if deadline is not None and now >= deadline:
                        return False, waited

            self.calls.append(self._clock())
        return True, waited

    def acquire(self) -> float:
        """
        获取一次调用许可，返回实际等待秒数。
        """
        _, waited = self.acquire_before(deadline=None)
        return waited

    def on_rate_limit(self) -> float:
        """收到 429 或超时时动态降速并返回当前周期。"""
        with self.lock:
            self.rate_limit_events += 1
            self._consecutive_successes = 0
            max_period = self.base_period * self.max_backoff_multiplier
            self.period = min(max_period, max(self.base_period, self.period * 1.75))
            return self.period

    def on_success(self) -> float:
        """连续稳定成功后缓慢恢复到基准速率。"""
        with self.lock:
            self._consecutive_successes += 1
            if self._consecutive_successes >= 5 and self.period > self.base_period:
                self.period = max(self.base_period, self.period * 0.85)
                self._consecutive_successes = 0
            return self.period


def compute_jittered_backoff(
    attempt: int,
    base_delay: float = 0.5,
    max_delay: float = 8.0,
) -> float:
    """带随机抖动的指数退避（秒）。"""
    exp = min(max_delay, base_delay * (2 ** max(0, attempt)))
    return exp * random.uniform(0.5, 1.0)
