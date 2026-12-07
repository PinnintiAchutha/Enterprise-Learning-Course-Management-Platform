"""Monotonic Assessment Countdown and Heartbeat Verification Guard."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple
import time


@dataclass
class QuizAttemptTimer:
    """Server-side tamper-proof attempt timer."""
    attempt_id: str
    user_id: str
    duration_seconds: int
    started_at_monotonic: float = field(default_factory=time.monotonic)
    last_heartbeat_monotonic: float = field(default_factory=time.monotonic)
    grace_period_seconds: int = 60
    is_submitted: bool = False

    @property
    def elapsed_seconds(self) -> float:
        return time.monotonic() - self.started_at_monotonic

    @property
    def remaining_seconds(self) -> float:
        rem = self.duration_seconds - self.elapsed_seconds
        return max(0.0, rem)

    @property
    def is_expired(self) -> bool:
        return self.elapsed_seconds > (self.duration_seconds + self.grace_period_seconds)


class QuizTimerGuard:
    """Manages active exam countdowns and prevents late client submissions."""

    def __init__(self):
        self._active_timers: Dict[str, QuizAttemptTimer] = {}

    def start_timer(self, attempt_id: str, user_id: str, duration_seconds: int) -> QuizAttemptTimer:
        timer = QuizAttemptTimer(attempt_id=attempt_id, user_id=user_id, duration_seconds=duration_seconds)
        self._active_timers[attempt_id] = timer
        return timer

    def record_heartbeat(self, attempt_id: str) -> Tuple[bool, float]:
        """Update client heartbeat and return remaining seconds."""
        timer = self._active_timers.get(attempt_id)
        if not timer or timer.is_submitted:
            return False, 0.0
        timer.last_heartbeat_monotonic = time.monotonic()
        if timer.is_expired:
            return False, 0.0
        return True, timer.remaining_seconds

    def validate_submission_timing(self, attempt_id: str) -> Tuple[bool, str]:
        """Verify that submission arrived before strict expiration boundary."""
        timer = self._active_timers.get(attempt_id)
        if not timer:
            return True, "Unmonitored timer"
        if timer.is_expired:
            return False, f"Submission rejected: Time limit exceeded by {round(timer.elapsed_seconds - timer.duration_seconds)}s."
        timer.is_submitted = True
        return True, "Timing valid"
