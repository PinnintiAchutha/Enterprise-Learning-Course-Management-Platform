"""Enterprise LMS Users: Security Boundary Interceptor.

Domain Code: USR | Module: users.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for AccountCore, LockoutGuard, and ActivityPulse.
"""

from collections import OrderedDict, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple
import hashlib
import json
import math
import re
import time
import uuid

USR_SECURITY_INTERCEPTOR_VERSION = "2.6.7"
USR_SECURITY_INTERCEPTOR_SEED = 457
USR_SECURITY_INTERCEPTOR_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_SECURITY_INTERCEPTOR_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersSecurityInterceptorDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.32
    failed_cnt: float = 1.35
    session_age: float = 17.0
    trust_score: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_security_interceptor_457"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_usr_map(self) -> Dict[str, Any]:
        """Convert AccountCore descriptor to canonical dictionary."""
        return {
            "users_uid": self.users_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "login_streak": self.login_streak,
            "failed_cnt": self.failed_cnt,
            "session_age": self.session_age,
            "trust_score": self.trust_score,
            "signature": self.signature_usr(),
        }

class UsersSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Users (USR)."""

    def __init__(self, capacity: float = 37.0, refill_per_sec: float = 4.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._users_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_account_core_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for AccountCore actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._users_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._users_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._users_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_lockout_guard_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from LockoutGuard input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class UsersSecurityInterceptorAccountCoreRecord:
    """Security Boundary Interceptor record for AccountCore in Users (USR)."""
    account_core_id: str
    users_sein_stage: str = "PENDING"
    login_streak_sein: float = 8.8
    usr_sein_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "account_core"])
    usr_sein_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_sein(self, weight: float = 1.32) -> float:
        """Evaluate sein weighted login_streak score for AccountCore."""
        usr_sein_accoun_raw = (self.login_streak_sein * weight) + 0.8
        usr_sein_accoun_clamped = max(8.0, min(57.0, usr_sein_accoun_raw))
        return round(usr_sein_accoun_clamped, 4)

    def validate_account_core_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore security_interceptor invariants and login_streak bounds [8.0, 57.0]."""
        usr_sein_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_sein_accoun_issues.append("USR-sein-01: missing account_core_id")
        if self.login_streak_sein < 8.0 or self.login_streak_sein > 57.0:
            usr_sein_accoun_issues.append(f"USR-sein-01: login_streak={self.login_streak_sein} outside [8.0, 57.0]")
        if self.users_sein_stage not in USR_SECURITY_INTERCEPTOR_STATES:
            usr_sein_accoun_issues.append(f"USR-sein-01: invalid stage {self.users_sein_stage}")
        return len(usr_sein_accoun_issues) == 0, usr_sein_accoun_issues


class UsersSecurityInterceptorAccountCoreProcessor:
    """Security Boundary Interceptor processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 57
    USR_ACCOUNT_CORE_FACTOR = 1.32

    def __init__(self):
        self._usr_sein_accoun_registry: Dict[str, UsersSecurityInterceptorAccountCoreRecord] = {}
        self._usr_sein_accoun_audit: List[str] = []

    def upsert_account_core_sein(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersSecurityInterceptorAccountCoreRecord:
        """Create or update AccountCore record with login_streak in security_interceptor."""
        usr_sein_accoun_rec = UsersSecurityInterceptorAccountCoreRecord(
            account_core_id=rec_id,
            users_sein_stage=stage,
            login_streak_sein=float(value),
        )
        self._usr_sein_accoun_registry[rec_id] = usr_sein_accoun_rec
        self._usr_sein_accoun_audit.append(f"USR:sein:AccountCore:{rec_id}={value:.2f}")
        return usr_sein_accoun_rec

    def entropy_account_core_buckets(self, usr_sein_accoun_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AccountCore."""
        if not usr_sein_accoun_points:
            return {"entity": "AccountCore", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        usr_sein_accoun_lo, usr_sein_accoun_hi = min(usr_sein_accoun_points), max(usr_sein_accoun_points)
        usr_sein_accoun_span = (usr_sein_accoun_hi - usr_sein_accoun_lo) or 1.0
        usr_sein_accoun_hist = [0] * bins
        for usr_sein_accoun_p in usr_sein_accoun_points:
            usr_sein_accoun_bi = min(bins - 1, int(((usr_sein_accoun_p - usr_sein_accoun_lo) / usr_sein_accoun_span) * bins))
            usr_sein_accoun_hist[usr_sein_accoun_bi] += 1
        usr_sein_accoun_tot = float(len(usr_sein_accoun_points))
        usr_sein_accoun_ent = -sum((c / usr_sein_accoun_tot) * math.log2(c / usr_sein_accoun_tot) for c in usr_sein_accoun_hist if c > 0)
        return {
            "entity": "AccountCore",
            "bins": usr_sein_accoun_hist,
            "entropy": round(usr_sein_accoun_ent, 4),
        }

    def filter_account_core_above_sein(self, min_login_streak: float = 8.0) -> List[UsersSecurityInterceptorAccountCoreRecord]:
        """Return AccountCore records in security_interceptor where login_streak_sein >= threshold."""
        return [r for r in self._usr_sein_accoun_registry.values() if r.login_streak_sein >= min_login_streak]

    def export_account_core_snapshot_sein(self) -> str:
        """Serialize AccountCore security_interceptor registry state as JSON snapshot."""
        usr_sein_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_sein_stage,
                "login_streak": r.login_streak_sein,
                "score": r.compute_account_core_score_sein(),
            }
            for r in self._usr_sein_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "security_interceptor", "entity": "AccountCore", "rows": usr_sein_accoun_rows}, indent=2)

@dataclass
class UsersSecurityInterceptorLockoutGuardRecord:
    """Security Boundary Interceptor record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_sein_stage: str = "ACTIVE"
    failed_cnt_sein: float = 23.2
    usr_sein_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "lockout_guard"])
    usr_sein_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_sein(self, weight: float = 1.49) -> float:
        """Evaluate sein weighted failed_cnt score for LockoutGuard."""
        usr_sein_lockou_raw = (self.failed_cnt_sein * weight) + 4.2
        usr_sein_lockou_clamped = max(19.0, min(86.0, usr_sein_lockou_raw))
        return round(usr_sein_lockou_clamped, 4)

    def validate_lockout_guard_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard security_interceptor invariants and failed_cnt bounds [19.0, 86.0]."""
        usr_sein_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_sein_lockou_issues.append("USR-sein-02: missing lockout_guard_id")
        if self.failed_cnt_sein < 19.0 or self.failed_cnt_sein > 86.0:
            usr_sein_lockou_issues.append(f"USR-sein-02: failed_cnt={self.failed_cnt_sein} outside [19.0, 86.0]")
        if self.users_sein_stage not in USR_SECURITY_INTERCEPTOR_STATES:
            usr_sein_lockou_issues.append(f"USR-sein-02: invalid stage {self.users_sein_stage}")
        return len(usr_sein_lockou_issues) == 0, usr_sein_lockou_issues


class UsersSecurityInterceptorLockoutGuardProcessor:
    """Security Boundary Interceptor processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 86
    USR_LOCKOUT_GUARD_FACTOR = 1.49

    def __init__(self):
        self._usr_sein_lockou_registry: Dict[str, UsersSecurityInterceptorLockoutGuardRecord] = {}
        self._usr_sein_lockou_audit: List[str] = []

    def upsert_lockout_guard_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersSecurityInterceptorLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in security_interceptor."""
        usr_sein_lockou_rec = UsersSecurityInterceptorLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_sein_stage=stage,
            failed_cnt_sein=float(value),
        )
        self._usr_sein_lockou_registry[rec_id] = usr_sein_lockou_rec
        self._usr_sein_lockou_audit.append(f"USR:sein:LockoutGuard:{rec_id}={value:.2f}")
        return usr_sein_lockou_rec

    def evaluate_lockout_guard_cohort(self, usr_sein_lockou_samples: List[float]) -> Dict[str, Any]:
        """Compute LockoutGuard cohort dispersion and z-score outlier count."""
        if not usr_sein_lockou_samples:
            return {"entity": "LockoutGuard", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        usr_sein_lockou_scaled = [round((v * self.USR_LOCKOUT_GUARD_FACTOR) + 4.2, 4) for v in usr_sein_lockou_samples]
        usr_sein_lockou_n = len(usr_sein_lockou_scaled)
        usr_sein_lockou_mean = sum(usr_sein_lockou_scaled) / float(usr_sein_lockou_n)
        usr_sein_lockou_var = sum((x - usr_sein_lockou_mean) ** 2 for x in usr_sein_lockou_scaled) / float(usr_sein_lockou_n)
        usr_sein_lockou_std = math.sqrt(usr_sein_lockou_var) or 1e-6
        usr_sein_lockou_outliers = sum(1 for x in usr_sein_lockou_scaled if abs(x - usr_sein_lockou_mean) > 2.0 * usr_sein_lockou_std)
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "count": usr_sein_lockou_n,
            "mean": round(usr_sein_lockou_mean, 4),
            "std_dev": round(usr_sein_lockou_std, 4),
            "outliers": usr_sein_lockou_outliers,
        }

    def filter_lockout_guard_above_sein(self, min_failed_cnt: float = 22.5) -> List[UsersSecurityInterceptorLockoutGuardRecord]:
        """Return LockoutGuard records in security_interceptor where failed_cnt_sein >= threshold."""
        return [r for r in self._usr_sein_lockou_registry.values() if r.failed_cnt_sein >= min_failed_cnt]

    def export_lockout_guard_snapshot_sein(self) -> str:
        """Serialize LockoutGuard security_interceptor registry state as JSON snapshot."""
        usr_sein_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_sein_stage,
                "failed_cnt": r.failed_cnt_sein,
                "score": r.compute_lockout_guard_score_sein(),
            }
            for r in self._usr_sein_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "security_interceptor", "entity": "LockoutGuard", "rows": usr_sein_lockou_rows}, indent=2)

@dataclass
class UsersSecurityInterceptorActivityPulseRecord:
    """Security Boundary Interceptor record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_sein_stage: str = "LOCKED"
    session_age_sein: float = 7.9
    usr_sein_activi_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "activity_pulse"])
    usr_sein_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_sein(self, weight: float = 1.66) -> float:
        """Evaluate sein weighted session_age score for ActivityPulse."""
        usr_sein_activi_raw = (self.session_age_sein * weight) + 2.9
        usr_sein_activi_clamped = max(5.0, min(115.0, usr_sein_activi_raw))
        return round(usr_sein_activi_clamped, 4)

    def validate_activity_pulse_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse security_interceptor invariants and session_age bounds [5.0, 115.0]."""
        usr_sein_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_sein_activi_issues.append("USR-sein-03: missing activity_pulse_id")
        if self.session_age_sein < 5.0 or self.session_age_sein > 115.0:
            usr_sein_activi_issues.append(f"USR-sein-03: session_age={self.session_age_sein} outside [5.0, 115.0]")
        if self.users_sein_stage not in USR_SECURITY_INTERCEPTOR_STATES:
            usr_sein_activi_issues.append(f"USR-sein-03: invalid stage {self.users_sein_stage}")
        return len(usr_sein_activi_issues) == 0, usr_sein_activi_issues


class UsersSecurityInterceptorActivityPulseProcessor:
    """Security Boundary Interceptor processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 115
    USR_ACTIVITY_PULSE_FACTOR = 1.66

    def __init__(self):
        self._usr_sein_activi_registry: Dict[str, UsersSecurityInterceptorActivityPulseRecord] = {}
        self._usr_sein_activi_audit: List[str] = []

    def upsert_activity_pulse_sein(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersSecurityInterceptorActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in security_interceptor."""
        usr_sein_activi_rec = UsersSecurityInterceptorActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_sein_stage=stage,
            session_age_sein=float(value),
        )
        self._usr_sein_activi_registry[rec_id] = usr_sein_activi_rec
        self._usr_sein_activi_audit.append(f"USR:sein:ActivityPulse:{rec_id}={value:.2f}")
        return usr_sein_activi_rec

    def smooth_activity_pulse_series(self, usr_sein_activi_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over ActivityPulse session_age time series."""
        if not usr_sein_activi_series:
            return {"entity": "ActivityPulse", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        usr_sein_activi_ema = usr_sein_activi_series[0] * self.USR_ACTIVITY_PULSE_FACTOR
        usr_sein_activi_prev = usr_sein_activi_ema
        for usr_sein_activi_pt in usr_sein_activi_series[1:]:
            usr_sein_activi_prev = usr_sein_activi_ema
            usr_sein_activi_adj = (usr_sein_activi_pt * self.USR_ACTIVITY_PULSE_FACTOR) + 2.9
            usr_sein_activi_ema = (alpha * usr_sein_activi_adj) + ((1.0 - alpha) * usr_sein_activi_ema)
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "ema": round(usr_sein_activi_ema, 4),
            "slope": round(usr_sein_activi_ema - usr_sein_activi_prev, 4),
        }

    def filter_activity_pulse_above_sein(self, min_session_age: float = 12.0) -> List[UsersSecurityInterceptorActivityPulseRecord]:
        """Return ActivityPulse records in security_interceptor where session_age_sein >= threshold."""
        return [r for r in self._usr_sein_activi_registry.values() if r.session_age_sein >= min_session_age]

    def export_activity_pulse_snapshot_sein(self) -> str:
        """Serialize ActivityPulse security_interceptor registry state as JSON snapshot."""
        usr_sein_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_sein_stage,
                "session_age": r.session_age_sein,
                "score": r.compute_activity_pulse_score_sein(),
            }
            for r in self._usr_sein_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "security_interceptor", "entity": "ActivityPulse", "rows": usr_sein_activi_rows}, indent=2)

@dataclass
class UsersSecurityInterceptorProfilePrefsRecord:
    """Security Boundary Interceptor record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_sein_stage: str = "ARCHIVED"
    trust_score_sein: float = 17.6
    usr_sein_profil_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "profile_prefs"])
    usr_sein_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_sein(self, weight: float = 1.83) -> float:
        """Evaluate sein weighted trust_score score for ProfilePrefs."""
        usr_sein_profil_raw = (self.trust_score_sein * weight) + 1.6
        usr_sein_profil_clamped = max(16.0, min(144.0, usr_sein_profil_raw))
        return round(usr_sein_profil_clamped, 4)

    def validate_profile_prefs_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs security_interceptor invariants and trust_score bounds [16.0, 144.0]."""
        usr_sein_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_sein_profil_issues.append("USR-sein-04: missing profile_prefs_id")
        if self.trust_score_sein < 16.0 or self.trust_score_sein > 144.0:
            usr_sein_profil_issues.append(f"USR-sein-04: trust_score={self.trust_score_sein} outside [16.0, 144.0]")
        if self.users_sein_stage not in USR_SECURITY_INTERCEPTOR_STATES:
            usr_sein_profil_issues.append(f"USR-sein-04: invalid stage {self.users_sein_stage}")
        return len(usr_sein_profil_issues) == 0, usr_sein_profil_issues


class UsersSecurityInterceptorProfilePrefsProcessor:
    """Security Boundary Interceptor processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 144
    USR_PROFILE_PREFS_FACTOR = 1.83

    def __init__(self):
        self._usr_sein_profil_registry: Dict[str, UsersSecurityInterceptorProfilePrefsRecord] = {}
        self._usr_sein_profil_audit: List[str] = []

    def upsert_profile_prefs_sein(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersSecurityInterceptorProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in security_interceptor."""
        usr_sein_profil_rec = UsersSecurityInterceptorProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_sein_stage=stage,
            trust_score_sein=float(value),
        )
        self._usr_sein_profil_registry[rec_id] = usr_sein_profil_rec
        self._usr_sein_profil_audit.append(f"USR:sein:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_sein_profil_rec

    def quantiles_profile_prefs_band(self, usr_sein_profil_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ProfilePrefs trust_score."""
        if not usr_sein_profil_values:
            return {"entity": "ProfilePrefs", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_sein_profil_sorted = sorted(round(v * self.USR_PROFILE_PREFS_FACTOR + 1.6, 4) for v in usr_sein_profil_values)
        usr_sein_profil_k = len(usr_sein_profil_sorted) - 1
        usr_sein_profil_p25 = usr_sein_profil_sorted[int(0.25 * usr_sein_profil_k)]
        usr_sein_profil_p50 = usr_sein_profil_sorted[int(0.50 * usr_sein_profil_k)]
        usr_sein_profil_p90 = usr_sein_profil_sorted[int(0.90 * usr_sein_profil_k)]
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "p25": usr_sein_profil_p25,
            "p50": usr_sein_profil_p50,
            "p90": usr_sein_profil_p90,
        }

    def filter_profile_prefs_above_sein(self, min_trust_score: float = 26.5) -> List[UsersSecurityInterceptorProfilePrefsRecord]:
        """Return ProfilePrefs records in security_interceptor where trust_score_sein >= threshold."""
        return [r for r in self._usr_sein_profil_registry.values() if r.trust_score_sein >= min_trust_score]

    def export_profile_prefs_snapshot_sein(self) -> str:
        """Serialize ProfilePrefs security_interceptor registry state as JSON snapshot."""
        usr_sein_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_sein_stage,
                "trust_score": r.trust_score_sein,
                "score": r.compute_profile_prefs_score_sein(),
            }
            for r in self._usr_sein_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "security_interceptor", "entity": "ProfilePrefs", "rows": usr_sein_profil_rows}, indent=2)

@dataclass
class UsersSecurityInterceptorRoleLinkRecord:
    """Security Boundary Interceptor record for RoleLink in Users (USR)."""
    role_link_id: str
    users_sein_stage: str = "PENDING"
    login_streak_sein: float = 2.3
    usr_sein_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "role_link"])
    usr_sein_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_sein(self, weight: float = 1.15) -> float:
        """Evaluate sein weighted login_streak score for RoleLink."""
        usr_sein_role_l_raw = (self.login_streak_sein * weight) + 0.3
        usr_sein_role_l_clamped = max(2.0, min(173.0, usr_sein_role_l_raw))
        return round(usr_sein_role_l_clamped, 4)

    def validate_role_link_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink security_interceptor invariants and login_streak bounds [2.0, 173.0]."""
        usr_sein_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_sein_role_l_issues.append("USR-sein-05: missing role_link_id")
        if self.login_streak_sein < 2.0 or self.login_streak_sein > 173.0:
            usr_sein_role_l_issues.append(f"USR-sein-05: login_streak={self.login_streak_sein} outside [2.0, 173.0]")
        if self.users_sein_stage not in USR_SECURITY_INTERCEPTOR_STATES:
            usr_sein_role_l_issues.append(f"USR-sein-05: invalid stage {self.users_sein_stage}")
        return len(usr_sein_role_l_issues) == 0, usr_sein_role_l_issues


class UsersSecurityInterceptorRoleLinkProcessor:
    """Security Boundary Interceptor processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 173
    USR_ROLE_LINK_FACTOR = 1.15

    def __init__(self):
        self._usr_sein_role_l_registry: Dict[str, UsersSecurityInterceptorRoleLinkRecord] = {}
        self._usr_sein_role_l_audit: List[str] = []

    def upsert_role_link_sein(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersSecurityInterceptorRoleLinkRecord:
        """Create or update RoleLink record with login_streak in security_interceptor."""
        usr_sein_role_l_rec = UsersSecurityInterceptorRoleLinkRecord(
            role_link_id=rec_id,
            users_sein_stage=stage,
            login_streak_sein=float(value),
        )
        self._usr_sein_role_l_registry[rec_id] = usr_sein_role_l_rec
        self._usr_sein_role_l_audit.append(f"USR:sein:RoleLink:{rec_id}={value:.2f}")
        return usr_sein_role_l_rec

    def audit_role_link_drift(self, usr_sein_role_l_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleLink threshold drift and integrity digest."""
        usr_sein_role_l_breaches = [x for x in usr_sein_role_l_obs if x < 2.0 or x > 173.0]
        usr_sein_role_l_digest_src = f"USR:sein:RoleLink:{len(usr_sein_role_l_obs)}:{len(usr_sein_role_l_breaches)}"
        usr_sein_role_l_digest = hashlib.sha256(usr_sein_role_l_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_sein_role_l_ratio = round(len(usr_sein_role_l_breaches) / float(len(usr_sein_role_l_obs)), 4) if usr_sein_role_l_obs else 0.0
        return {
            "entity": "RoleLink",
            "total": len(usr_sein_role_l_obs),
            "breaches": len(usr_sein_role_l_breaches),
            "breach_ratio": usr_sein_role_l_ratio,
            "digest": usr_sein_role_l_digest,
        }

    def filter_role_link_above_sein(self, min_login_streak: float = 16.0) -> List[UsersSecurityInterceptorRoleLinkRecord]:
        """Return RoleLink records in security_interceptor where login_streak_sein >= threshold."""
        return [r for r in self._usr_sein_role_l_registry.values() if r.login_streak_sein >= min_login_streak]

    def export_role_link_snapshot_sein(self) -> str:
        """Serialize RoleLink security_interceptor registry state as JSON snapshot."""
        usr_sein_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_sein_stage,
                "login_streak": r.login_streak_sein,
                "score": r.compute_role_link_score_sein(),
            }
            for r in self._usr_sein_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "security_interceptor", "entity": "RoleLink", "rows": usr_sein_role_l_rows}, indent=2)

@dataclass
class UsersSecurityInterceptorDeactivateLogRecord:
    """Security Boundary Interceptor record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_sein_stage: str = "ACTIVE"
    failed_cnt_sein: float = 16.7
    usr_sein_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "sein", "deactivate_log"])
    usr_sein_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_sein(self, weight: float = 1.32) -> float:
        """Evaluate sein weighted failed_cnt score for DeactivateLog."""
        usr_sein_deacti_raw = (self.failed_cnt_sein * weight) + 3.7
        usr_sein_deacti_clamped = max(13.0, min(52.0, usr_sein_deacti_raw))
        return round(usr_sein_deacti_clamped, 4)

    def validate_deactivate_log_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog security_interceptor invariants and failed_cnt bounds [13.0, 52.0]."""
        usr_sein_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_sein_deacti_issues.append("USR-sein-06: missing deactivate_log_id")
        if self.failed_cnt_sein < 13.0 or self.failed_cnt_sein > 52.0:
            usr_sein_deacti_issues.append(f"USR-sein-06: failed_cnt={self.failed_cnt_sein} outside [13.0, 52.0]")
        if self.users_sein_stage not in USR_SECURITY_INTERCEPTOR_STATES:
            usr_sein_deacti_issues.append(f"USR-sein-06: invalid stage {self.users_sein_stage}")
        return len(usr_sein_deacti_issues) == 0, usr_sein_deacti_issues


class UsersSecurityInterceptorDeactivateLogProcessor:
    """Security Boundary Interceptor processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 52
    USR_DEACTIVATE_LOG_FACTOR = 1.32

    def __init__(self):
        self._usr_sein_deacti_registry: Dict[str, UsersSecurityInterceptorDeactivateLogRecord] = {}
        self._usr_sein_deacti_audit: List[str] = []

    def upsert_deactivate_log_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersSecurityInterceptorDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in security_interceptor."""
        usr_sein_deacti_rec = UsersSecurityInterceptorDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_sein_stage=stage,
            failed_cnt_sein=float(value),
        )
        self._usr_sein_deacti_registry[rec_id] = usr_sein_deacti_rec
        self._usr_sein_deacti_audit.append(f"USR:sein:DeactivateLog:{rec_id}={value:.2f}")
        return usr_sein_deacti_rec

    def entropy_deactivate_log_buckets(self, usr_sein_deacti_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DeactivateLog."""
        if not usr_sein_deacti_points:
            return {"entity": "DeactivateLog", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        usr_sein_deacti_lo, usr_sein_deacti_hi = min(usr_sein_deacti_points), max(usr_sein_deacti_points)
        usr_sein_deacti_span = (usr_sein_deacti_hi - usr_sein_deacti_lo) or 1.0
        usr_sein_deacti_hist = [0] * bins
        for usr_sein_deacti_p in usr_sein_deacti_points:
            usr_sein_deacti_bi = min(bins - 1, int(((usr_sein_deacti_p - usr_sein_deacti_lo) / usr_sein_deacti_span) * bins))
            usr_sein_deacti_hist[usr_sein_deacti_bi] += 1
        usr_sein_deacti_tot = float(len(usr_sein_deacti_points))
        usr_sein_deacti_ent = -sum((c / usr_sein_deacti_tot) * math.log2(c / usr_sein_deacti_tot) for c in usr_sein_deacti_hist if c > 0)
        return {
            "entity": "DeactivateLog",
            "bins": usr_sein_deacti_hist,
            "entropy": round(usr_sein_deacti_ent, 4),
        }

    def filter_deactivate_log_above_sein(self, min_failed_cnt: float = 30.5) -> List[UsersSecurityInterceptorDeactivateLogRecord]:
        """Return DeactivateLog records in security_interceptor where failed_cnt_sein >= threshold."""
        return [r for r in self._usr_sein_deacti_registry.values() if r.failed_cnt_sein >= min_failed_cnt]

    def export_deactivate_log_snapshot_sein(self) -> str:
        """Serialize DeactivateLog security_interceptor registry state as JSON snapshot."""
        usr_sein_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_sein_stage,
                "failed_cnt": r.failed_cnt_sein,
                "score": r.compute_deactivate_log_score_sein(),
            }
            for r in self._usr_sein_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "security_interceptor", "entity": "DeactivateLog", "rows": usr_sein_deacti_rows}, indent=2)
