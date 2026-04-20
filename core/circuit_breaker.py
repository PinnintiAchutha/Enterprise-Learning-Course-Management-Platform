"""Fault-Tolerant Circuit Breaker State Machine.

Protects against cascading external service failures with states: CLOSED -> OPEN -> HALF_OPEN.
"""

from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, Optional, Tuple
import threading
import time


class CircuitState(str, Enum):
    CLOSED = "CLOSED"       # Normal operation
    OPEN = "OPEN"           # Failing, immediately reject calls
    HALF_OPEN = "HALF_OPEN" # Testing recovery with probe requests


class CircuitBreakerOpenException(Exception):
    """Raised when call is rejected by an OPEN circuit breaker."""
    pass


class CircuitBreaker:
    """Thread-safe circuit breaker with sliding failure count and half-open probes."""

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 30.0,
        success_threshold_half_open: int = 3,
    ):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout_seconds = recovery_timeout_seconds
        self.success_threshold_half_open = success_threshold_half_open
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.success_count_half_open = 0
        self.last_state_change = time.time()
        self._lock = threading.Lock()

    def execute(self, action: Callable[..., Any], *args: Any, fallback: Optional[Callable[..., Any]] = None, **kwargs: Any) -> Any:
        """Execute protected callable with automatic failure counting and circuit trips."""
        with self._lock:
            self._check_state_transitions()
            if self.state == CircuitState.OPEN:
                if fallback:
                    return fallback(*args, **kwargs)
                raise CircuitBreakerOpenException(f"Circuit '{self.name}' is OPEN. Call rejected.")

        try:
            result = action(*args, **kwargs)
            with self._lock:
                self._record_success()
            return result
        except Exception as e:
            with self._lock:
                self._record_failure()
            if fallback:
                return fallback(*args, **kwargs)
            raise e

    def _check_state_transitions(self) -> None:
        if self.state == CircuitState.OPEN:
            if (time.time() - self.last_state_change) >= self.recovery_timeout_seconds:
                self.state = CircuitState.HALF_OPEN
                self.success_count_half_open = 0
                self.last_state_change = time.time()

    def _record_success(self) -> None:
        if self.state == CircuitState.HALF_OPEN:
            self.success_count_half_open += 1
            if self.success_count_half_open >= self.success_threshold_half_open:
                self.state = CircuitState.CLOSED
                self.failure_count = 0
                self.last_state_change = time.time()
        elif self.state == CircuitState.CLOSED:
            self.failure_count = 0

    def _record_failure(self) -> None:
        self.failure_count += 1
        if self.state == CircuitState.HALF_OPEN or self.failure_count >= self.failure_threshold:
            self.state = CircuitState.OPEN
            self.last_state_change = time.time()
