"""User Security Auditor, Login Anomalies, and Account Lockout Policy."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class LoginAttemptRecord:
    user_email: str
    ip_address: str
    user_agent: str
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    is_success: bool = True
    failure_reason: Optional[str] = None


class UserSecurityAuditor:
    """Monitors brute-force login attempts and manages temporary account lockouts."""

    def __init__(self, max_consecutive_failures: int = 5, lockout_minutes: int = 15):
        self.max_failures = max_consecutive_failures
        self.lockout_delta = timedelta(minutes=lockout_minutes)
        self._history: Dict[str, List[LoginAttemptRecord]] = {}
        self._lockouts: Dict[str, datetime] = {}

    def is_account_locked(self, email: str) -> Tuple[bool, Optional[int]]:
        lockout_time = self._lockouts.get(email)
        if not lockout_time:
            return False, None
        now = datetime.now(timezone.utc)
        if now < lockout_time:
            remaining_seconds = int((lockout_time - now).total_seconds())
            return True, remaining_seconds
        del self._lockouts[email]
        return False, None

    def record_attempt(self, email: str, ip: str, ua: str, is_success: bool, failure_reason: Optional[str] = None) -> None:
        rec = LoginAttemptRecord(email, ip, ua, datetime.now(timezone.utc), is_success, failure_reason)
        attempts = self._history.setdefault(email, [])
        attempts.append(rec)

        if is_success:
            self._history[email] = [rec]
            self._lockouts.pop(email, None)
        else:
            recent_fails = [a for a in attempts[-self.max_failures:] if not a.is_success]
            if len(recent_fails) >= self.max_failures:
                self._lockouts[email] = datetime.now(timezone.utc) + self.lockout_delta
