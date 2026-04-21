"""Exponential Backoff, Full Jitter, and Transient Retry Policy Decorators."""

from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple, Type
import logging
import random
import time

logger = logging.getLogger("enterprise_lms.retry")

@dataclass
class RetryConfig:
    max_retries: int = 3
    initial_delay_seconds: float = 0.5
    max_delay_seconds: float = 10.0
    backoff_multiplier: float = 2.0
    jitter: bool = True
    retryable_exceptions: Tuple[Type[Exception], ...] = (Exception,)

class ExponentialBackoffRetry:
    def __init__(self, config: Optional[RetryConfig] = None):
        self.config = config or RetryConfig()

    def execute(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        attempt = 0
        while True:
            try:
                return fn(*args, **kwargs)
            except self.config.retryable_exceptions as e:
                attempt += 1
                if attempt > self.config.max_retries:
                    logger.error(f"Execution failed after {attempt} attempts: {e}")
                    raise e
                delay = min(
                    self.config.max_delay_seconds,
                    self.config.initial_delay_seconds * (self.config.backoff_multiplier ** (attempt - 1))
                )
                if self.config.jitter:
                    delay = random.uniform(0, delay)
                logger.warning(f"Attempt {attempt} failed ({e}). Retrying in {round(delay, 2)}s...")
                time.sleep(delay)
