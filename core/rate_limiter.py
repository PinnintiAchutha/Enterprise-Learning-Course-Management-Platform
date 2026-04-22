"""High-Precision Token Bucket & Sliding Window Rate Limiting Engine."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
import threading
import time


@dataclass
class TokenBucket:
    """Token bucket state for a single client identifier."""
    capacity: float
    refill_rate_per_second: float
    tokens: float
    last_refill_timestamp: float = field(default_factory=time.time)

    def refill(self) -> None:
        now = time.time()
        delta = now - self.last_refill_timestamp
        self.tokens = min(self.capacity, self.tokens + delta * self.refill_rate_per_second)
        self.last_refill_timestamp = now

    def consume(self, tokens: float = 1.0) -> bool:
        self.refill()
        if self.tokens >= tokens:
            self.tokens -= tokens
            return True
        return False


class SlidingWindowRateLimiter:
    """Sliding log timestamp rate limiter preventing burst attacks."""

    def __init__(self, default_limit: int = 100, default_window_seconds: int = 60):
        self.default_limit = default_limit
        self.default_window_seconds = default_window_seconds
        self._client_logs: Dict[str, List[float]] = {}
        self._lock = threading.Lock()

    def allow_request(self, client_id: str, limit: Optional[int] = None, window_seconds: Optional[int] = None) -> Tuple[bool, int, float]:
        """
        Check if client request is within rate limits.
        Returns: (is_allowed, remaining_requests, retry_after_seconds)
        """
        max_reqs = limit or self.default_limit
        window = window_seconds or self.default_window_seconds
        now = time.time()
        cutoff = now - window

        with self._lock:
            if client_id not in self._client_logs:
                self._client_logs[client_id] = []

            # Prune timestamps outside active sliding window
            log = [t for t in self._client_logs[client_id] if t > cutoff]
            self._client_logs[client_id] = log

            if len(log) < max_reqs:
                self._client_logs[client_id].append(now)
                remaining = max_reqs - len(log) - 1
                return True, remaining, 0.0
            else:
                oldest = log[0]
                retry_after = max(0.1, (oldest + window) - now)
                return False, 0, round(retry_after, 2)
