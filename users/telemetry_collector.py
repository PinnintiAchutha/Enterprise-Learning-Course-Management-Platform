"""Enterprise LMS Users: Performance Telemetry Collector.

Domain Code: USR | Module: users.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_TELEMETRY_COLLECTOR_VERSION = "2.6.3"
USR_TELEMETRY_COLLECTOR_SEED = 443
USR_TELEMETRY_COLLECTOR_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_TELEMETRY_COLLECTOR_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersTelemetryCollectorDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.68
    failed_cnt: float = 2.15
    session_age: float = 93.0
    trust_score: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_telemetry_collector_443"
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

class UsersTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Users (USR)."""

    def __init__(self, window_limit: int = 343):
        self.window_limit = window_limit
        self._users_samples: Dict[str, List[float]] = defaultdict(list)
        self._users_counters: Dict[str, int] = defaultdict(int)

    def record_account_core_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._users_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._users_counters[operation] += 1

    def percentiles_lockout_guard(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for LockoutGuard."""
        vals = sorted(self._users_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class UsersTelemetryCollectorAccountCoreRecord:
    """Performance Telemetry Collector record for AccountCore in Users (USR)."""
    account_core_id: str
    users_teco_stage: str = "PENDING"
    login_streak_teco: float = 20.3
    usr_teco_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "teco", "account_core"])
    usr_teco_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_teco(self, weight: float = 1.18) -> float:
        """Evaluate teco weighted login_streak score for AccountCore."""
        usr_teco_accoun_raw = (self.login_streak_teco * weight) + 1.3
        usr_teco_accoun_clamped = max(19.0, min(193.0, usr_teco_accoun_raw))
        return round(usr_teco_accoun_clamped, 4)

    def validate_account_core_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore telemetry_collector invariants and login_streak bounds [19.0, 193.0]."""
        usr_teco_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_teco_accoun_issues.append("USR-teco-01: missing account_core_id")
        if self.login_streak_teco < 19.0 or self.login_streak_teco > 193.0:
            usr_teco_accoun_issues.append(f"USR-teco-01: login_streak={self.login_streak_teco} outside [19.0, 193.0]")
        if self.users_teco_stage not in USR_TELEMETRY_COLLECTOR_STATES:
            usr_teco_accoun_issues.append(f"USR-teco-01: invalid stage {self.users_teco_stage}")
        return len(usr_teco_accoun_issues) == 0, usr_teco_accoun_issues


class UsersTelemetryCollectorAccountCoreProcessor:
    """Performance Telemetry Collector processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 193
    USR_ACCOUNT_CORE_FACTOR = 1.18

    def __init__(self):
        self._usr_teco_accoun_registry: Dict[str, UsersTelemetryCollectorAccountCoreRecord] = {}
        self._usr_teco_accoun_audit: List[str] = []

    def upsert_account_core_teco(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersTelemetryCollectorAccountCoreRecord:
        """Create or update AccountCore record with login_streak in telemetry_collector."""
        usr_teco_accoun_rec = UsersTelemetryCollectorAccountCoreRecord(
            account_core_id=rec_id,
            users_teco_stage=stage,
            login_streak_teco=float(value),
        )
        self._usr_teco_accoun_registry[rec_id] = usr_teco_accoun_rec
        self._usr_teco_accoun_audit.append(f"USR:teco:AccountCore:{rec_id}={value:.2f}")
        return usr_teco_accoun_rec

    def quantiles_account_core_band(self, usr_teco_accoun_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AccountCore login_streak."""
        if not usr_teco_accoun_values:
            return {"entity": "AccountCore", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_teco_accoun_sorted = sorted(round(v * self.USR_ACCOUNT_CORE_FACTOR + 1.3, 4) for v in usr_teco_accoun_values)
        usr_teco_accoun_k = len(usr_teco_accoun_sorted) - 1
        usr_teco_accoun_p25 = usr_teco_accoun_sorted[int(0.25 * usr_teco_accoun_k)]
        usr_teco_accoun_p50 = usr_teco_accoun_sorted[int(0.50 * usr_teco_accoun_k)]
        usr_teco_accoun_p90 = usr_teco_accoun_sorted[int(0.90 * usr_teco_accoun_k)]
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "p25": usr_teco_accoun_p25,
            "p50": usr_teco_accoun_p50,
            "p90": usr_teco_accoun_p90,
        }

    def filter_account_core_above_teco(self, min_login_streak: float = 19.0) -> List[UsersTelemetryCollectorAccountCoreRecord]:
        """Return AccountCore records in telemetry_collector where login_streak_teco >= threshold."""
        return [r for r in self._usr_teco_accoun_registry.values() if r.login_streak_teco >= min_login_streak]

    def export_account_core_snapshot_teco(self) -> str:
        """Serialize AccountCore telemetry_collector registry state as JSON snapshot."""
        usr_teco_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_teco_stage,
                "login_streak": r.login_streak_teco,
                "score": r.compute_account_core_score_teco(),
            }
            for r in self._usr_teco_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "telemetry_collector", "entity": "AccountCore", "rows": usr_teco_accoun_rows}, indent=2)

@dataclass
class UsersTelemetryCollectorLockoutGuardRecord:
    """Performance Telemetry Collector record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_teco_stage: str = "ACTIVE"
    failed_cnt_teco: float = 8.3
    usr_teco_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "teco", "lockout_guard"])
    usr_teco_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_teco(self, weight: float = 1.35) -> float:
        """Evaluate teco weighted failed_cnt score for LockoutGuard."""
        usr_teco_lockou_raw = (self.failed_cnt_teco * weight) + 3.3
        usr_teco_lockou_clamped = max(5.0, min(72.0, usr_teco_lockou_raw))
        return round(usr_teco_lockou_clamped, 4)

    def validate_lockout_guard_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard telemetry_collector invariants and failed_cnt bounds [5.0, 72.0]."""
        usr_teco_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_teco_lockou_issues.append("USR-teco-02: missing lockout_guard_id")
        if self.failed_cnt_teco < 5.0 or self.failed_cnt_teco > 72.0:
            usr_teco_lockou_issues.append(f"USR-teco-02: failed_cnt={self.failed_cnt_teco} outside [5.0, 72.0]")
        if self.users_teco_stage not in USR_TELEMETRY_COLLECTOR_STATES:
            usr_teco_lockou_issues.append(f"USR-teco-02: invalid stage {self.users_teco_stage}")
        return len(usr_teco_lockou_issues) == 0, usr_teco_lockou_issues


class UsersTelemetryCollectorLockoutGuardProcessor:
    """Performance Telemetry Collector processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 72
    USR_LOCKOUT_GUARD_FACTOR = 1.35

    def __init__(self):
        self._usr_teco_lockou_registry: Dict[str, UsersTelemetryCollectorLockoutGuardRecord] = {}
        self._usr_teco_lockou_audit: List[str] = []

    def upsert_lockout_guard_teco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersTelemetryCollectorLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in telemetry_collector."""
        usr_teco_lockou_rec = UsersTelemetryCollectorLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_teco_stage=stage,
            failed_cnt_teco=float(value),
        )
        self._usr_teco_lockou_registry[rec_id] = usr_teco_lockou_rec
        self._usr_teco_lockou_audit.append(f"USR:teco:LockoutGuard:{rec_id}={value:.2f}")
        return usr_teco_lockou_rec

    def audit_lockout_guard_drift(self, usr_teco_lockou_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LockoutGuard threshold drift and integrity digest."""
        usr_teco_lockou_breaches = [x for x in usr_teco_lockou_obs if x < 5.0 or x > 72.0]
        usr_teco_lockou_digest_src = f"USR:teco:LockoutGuard:{len(usr_teco_lockou_obs)}:{len(usr_teco_lockou_breaches)}"
        usr_teco_lockou_digest = hashlib.sha256(usr_teco_lockou_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_teco_lockou_ratio = round(len(usr_teco_lockou_breaches) / float(len(usr_teco_lockou_obs)), 4) if usr_teco_lockou_obs else 0.0
        return {
            "entity": "LockoutGuard",
            "total": len(usr_teco_lockou_obs),
            "breaches": len(usr_teco_lockou_breaches),
            "breach_ratio": usr_teco_lockou_ratio,
            "digest": usr_teco_lockou_digest,
        }

    def filter_lockout_guard_above_teco(self, min_failed_cnt: float = 8.5) -> List[UsersTelemetryCollectorLockoutGuardRecord]:
        """Return LockoutGuard records in telemetry_collector where failed_cnt_teco >= threshold."""
        return [r for r in self._usr_teco_lockou_registry.values() if r.failed_cnt_teco >= min_failed_cnt]

    def export_lockout_guard_snapshot_teco(self) -> str:
        """Serialize LockoutGuard telemetry_collector registry state as JSON snapshot."""
        usr_teco_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_teco_stage,
                "failed_cnt": r.failed_cnt_teco,
                "score": r.compute_lockout_guard_score_teco(),
            }
            for r in self._usr_teco_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "telemetry_collector", "entity": "LockoutGuard", "rows": usr_teco_lockou_rows}, indent=2)

@dataclass
class UsersTelemetryCollectorActivityPulseRecord:
    """Performance Telemetry Collector record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_teco_stage: str = "LOCKED"
    session_age_teco: float = 16.6
    usr_teco_activi_tags: List[str] = field(default_factory=lambda: ["USR", "teco", "activity_pulse"])
    usr_teco_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_teco(self, weight: float = 1.52) -> float:
        """Evaluate teco weighted session_age score for ActivityPulse."""
        usr_teco_activi_raw = (self.session_age_teco * weight) + 0.6
        usr_teco_activi_clamped = max(16.0, min(101.0, usr_teco_activi_raw))
        return round(usr_teco_activi_clamped, 4)

    def validate_activity_pulse_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse telemetry_collector invariants and session_age bounds [16.0, 101.0]."""
        usr_teco_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_teco_activi_issues.append("USR-teco-03: missing activity_pulse_id")
        if self.session_age_teco < 16.0 or self.session_age_teco > 101.0:
            usr_teco_activi_issues.append(f"USR-teco-03: session_age={self.session_age_teco} outside [16.0, 101.0]")
        if self.users_teco_stage not in USR_TELEMETRY_COLLECTOR_STATES:
            usr_teco_activi_issues.append(f"USR-teco-03: invalid stage {self.users_teco_stage}")
        return len(usr_teco_activi_issues) == 0, usr_teco_activi_issues


class UsersTelemetryCollectorActivityPulseProcessor:
    """Performance Telemetry Collector processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 101
    USR_ACTIVITY_PULSE_FACTOR = 1.52

    def __init__(self):
        self._usr_teco_activi_registry: Dict[str, UsersTelemetryCollectorActivityPulseRecord] = {}
        self._usr_teco_activi_audit: List[str] = []

    def upsert_activity_pulse_teco(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersTelemetryCollectorActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in telemetry_collector."""
        usr_teco_activi_rec = UsersTelemetryCollectorActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_teco_stage=stage,
            session_age_teco=float(value),
        )
        self._usr_teco_activi_registry[rec_id] = usr_teco_activi_rec
        self._usr_teco_activi_audit.append(f"USR:teco:ActivityPulse:{rec_id}={value:.2f}")
        return usr_teco_activi_rec

    def entropy_activity_pulse_buckets(self, usr_teco_activi_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ActivityPulse."""
        if not usr_teco_activi_points:
            return {"entity": "ActivityPulse", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        usr_teco_activi_lo, usr_teco_activi_hi = min(usr_teco_activi_points), max(usr_teco_activi_points)
        usr_teco_activi_span = (usr_teco_activi_hi - usr_teco_activi_lo) or 1.0
        usr_teco_activi_hist = [0] * bins
        for usr_teco_activi_p in usr_teco_activi_points:
            usr_teco_activi_bi = min(bins - 1, int(((usr_teco_activi_p - usr_teco_activi_lo) / usr_teco_activi_span) * bins))
            usr_teco_activi_hist[usr_teco_activi_bi] += 1
        usr_teco_activi_tot = float(len(usr_teco_activi_points))
        usr_teco_activi_ent = -sum((c / usr_teco_activi_tot) * math.log2(c / usr_teco_activi_tot) for c in usr_teco_activi_hist if c > 0)
        return {
            "entity": "ActivityPulse",
            "bins": usr_teco_activi_hist,
            "entropy": round(usr_teco_activi_ent, 4),
        }

    def filter_activity_pulse_above_teco(self, min_session_age: float = 23.0) -> List[UsersTelemetryCollectorActivityPulseRecord]:
        """Return ActivityPulse records in telemetry_collector where session_age_teco >= threshold."""
        return [r for r in self._usr_teco_activi_registry.values() if r.session_age_teco >= min_session_age]

    def export_activity_pulse_snapshot_teco(self) -> str:
        """Serialize ActivityPulse telemetry_collector registry state as JSON snapshot."""
        usr_teco_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_teco_stage,
                "session_age": r.session_age_teco,
                "score": r.compute_activity_pulse_score_teco(),
            }
            for r in self._usr_teco_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "telemetry_collector", "entity": "ActivityPulse", "rows": usr_teco_activi_rows}, indent=2)

@dataclass
class UsersTelemetryCollectorProfilePrefsRecord:
    """Performance Telemetry Collector record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_teco_stage: str = "ARCHIVED"
    trust_score_teco: float = 4.6
    usr_teco_profil_tags: List[str] = field(default_factory=lambda: ["USR", "teco", "profile_prefs"])
    usr_teco_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_teco(self, weight: float = 1.69) -> float:
        """Evaluate teco weighted trust_score score for ProfilePrefs."""
        usr_teco_profil_raw = (self.trust_score_teco * weight) + 2.6
        usr_teco_profil_clamped = max(2.0, min(130.0, usr_teco_profil_raw))
        return round(usr_teco_profil_clamped, 4)

    def validate_profile_prefs_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs telemetry_collector invariants and trust_score bounds [2.0, 130.0]."""
        usr_teco_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_teco_profil_issues.append("USR-teco-04: missing profile_prefs_id")
        if self.trust_score_teco < 2.0 or self.trust_score_teco > 130.0:
            usr_teco_profil_issues.append(f"USR-teco-04: trust_score={self.trust_score_teco} outside [2.0, 130.0]")
        if self.users_teco_stage not in USR_TELEMETRY_COLLECTOR_STATES:
            usr_teco_profil_issues.append(f"USR-teco-04: invalid stage {self.users_teco_stage}")
        return len(usr_teco_profil_issues) == 0, usr_teco_profil_issues


class UsersTelemetryCollectorProfilePrefsProcessor:
    """Performance Telemetry Collector processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 130
    USR_PROFILE_PREFS_FACTOR = 1.69

    def __init__(self):
        self._usr_teco_profil_registry: Dict[str, UsersTelemetryCollectorProfilePrefsRecord] = {}
        self._usr_teco_profil_audit: List[str] = []

    def upsert_profile_prefs_teco(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersTelemetryCollectorProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in telemetry_collector."""
        usr_teco_profil_rec = UsersTelemetryCollectorProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_teco_stage=stage,
            trust_score_teco=float(value),
        )
        self._usr_teco_profil_registry[rec_id] = usr_teco_profil_rec
        self._usr_teco_profil_audit.append(f"USR:teco:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_teco_profil_rec

    def evaluate_profile_prefs_cohort(self, usr_teco_profil_samples: List[float]) -> Dict[str, Any]:
        """Compute ProfilePrefs cohort dispersion and z-score outlier count."""
        if not usr_teco_profil_samples:
            return {"entity": "ProfilePrefs", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        usr_teco_profil_scaled = [round((v * self.USR_PROFILE_PREFS_FACTOR) + 2.6, 4) for v in usr_teco_profil_samples]
        usr_teco_profil_n = len(usr_teco_profil_scaled)
        usr_teco_profil_mean = sum(usr_teco_profil_scaled) / float(usr_teco_profil_n)
        usr_teco_profil_var = sum((x - usr_teco_profil_mean) ** 2 for x in usr_teco_profil_scaled) / float(usr_teco_profil_n)
        usr_teco_profil_std = math.sqrt(usr_teco_profil_var) or 1e-6
        usr_teco_profil_outliers = sum(1 for x in usr_teco_profil_scaled if abs(x - usr_teco_profil_mean) > 2.0 * usr_teco_profil_std)
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "count": usr_teco_profil_n,
            "mean": round(usr_teco_profil_mean, 4),
            "std_dev": round(usr_teco_profil_std, 4),
            "outliers": usr_teco_profil_outliers,
        }

    def filter_profile_prefs_above_teco(self, min_trust_score: float = 12.5) -> List[UsersTelemetryCollectorProfilePrefsRecord]:
        """Return ProfilePrefs records in telemetry_collector where trust_score_teco >= threshold."""
        return [r for r in self._usr_teco_profil_registry.values() if r.trust_score_teco >= min_trust_score]

    def export_profile_prefs_snapshot_teco(self) -> str:
        """Serialize ProfilePrefs telemetry_collector registry state as JSON snapshot."""
        usr_teco_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_teco_stage,
                "trust_score": r.trust_score_teco,
                "score": r.compute_profile_prefs_score_teco(),
            }
            for r in self._usr_teco_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "telemetry_collector", "entity": "ProfilePrefs", "rows": usr_teco_profil_rows}, indent=2)

@dataclass
class UsersTelemetryCollectorRoleLinkRecord:
    """Performance Telemetry Collector record for RoleLink in Users (USR)."""
    role_link_id: str
    users_teco_stage: str = "PENDING"
    login_streak_teco: float = 17.6
    usr_teco_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "teco", "role_link"])
    usr_teco_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_teco(self, weight: float = 1.01) -> float:
        """Evaluate teco weighted login_streak score for RoleLink."""
        usr_teco_role_l_raw = (self.login_streak_teco * weight) + 4.6
        usr_teco_role_l_clamped = max(13.0, min(159.0, usr_teco_role_l_raw))
        return round(usr_teco_role_l_clamped, 4)

    def validate_role_link_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink telemetry_collector invariants and login_streak bounds [13.0, 159.0]."""
        usr_teco_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_teco_role_l_issues.append("USR-teco-05: missing role_link_id")
        if self.login_streak_teco < 13.0 or self.login_streak_teco > 159.0:
            usr_teco_role_l_issues.append(f"USR-teco-05: login_streak={self.login_streak_teco} outside [13.0, 159.0]")
        if self.users_teco_stage not in USR_TELEMETRY_COLLECTOR_STATES:
            usr_teco_role_l_issues.append(f"USR-teco-05: invalid stage {self.users_teco_stage}")
        return len(usr_teco_role_l_issues) == 0, usr_teco_role_l_issues


class UsersTelemetryCollectorRoleLinkProcessor:
    """Performance Telemetry Collector processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 159
    USR_ROLE_LINK_FACTOR = 1.01

    def __init__(self):
        self._usr_teco_role_l_registry: Dict[str, UsersTelemetryCollectorRoleLinkRecord] = {}
        self._usr_teco_role_l_audit: List[str] = []

    def upsert_role_link_teco(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersTelemetryCollectorRoleLinkRecord:
        """Create or update RoleLink record with login_streak in telemetry_collector."""
        usr_teco_role_l_rec = UsersTelemetryCollectorRoleLinkRecord(
            role_link_id=rec_id,
            users_teco_stage=stage,
            login_streak_teco=float(value),
        )
        self._usr_teco_role_l_registry[rec_id] = usr_teco_role_l_rec
        self._usr_teco_role_l_audit.append(f"USR:teco:RoleLink:{rec_id}={value:.2f}")
        return usr_teco_role_l_rec

    def smooth_role_link_series(self, usr_teco_role_l_series: List[float], alpha: float = 0.42) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleLink login_streak time series."""
        if not usr_teco_role_l_series:
            return {"entity": "RoleLink", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        usr_teco_role_l_ema = usr_teco_role_l_series[0] * self.USR_ROLE_LINK_FACTOR
        usr_teco_role_l_prev = usr_teco_role_l_ema
        for usr_teco_role_l_pt in usr_teco_role_l_series[1:]:
            usr_teco_role_l_prev = usr_teco_role_l_ema
            usr_teco_role_l_adj = (usr_teco_role_l_pt * self.USR_ROLE_LINK_FACTOR) + 4.6
            usr_teco_role_l_ema = (alpha * usr_teco_role_l_adj) + ((1.0 - alpha) * usr_teco_role_l_ema)
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "ema": round(usr_teco_role_l_ema, 4),
            "slope": round(usr_teco_role_l_ema - usr_teco_role_l_prev, 4),
        }

    def filter_role_link_above_teco(self, min_login_streak: float = 27.0) -> List[UsersTelemetryCollectorRoleLinkRecord]:
        """Return RoleLink records in telemetry_collector where login_streak_teco >= threshold."""
        return [r for r in self._usr_teco_role_l_registry.values() if r.login_streak_teco >= min_login_streak]

    def export_role_link_snapshot_teco(self) -> str:
        """Serialize RoleLink telemetry_collector registry state as JSON snapshot."""
        usr_teco_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_teco_stage,
                "login_streak": r.login_streak_teco,
                "score": r.compute_role_link_score_teco(),
            }
            for r in self._usr_teco_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "telemetry_collector", "entity": "RoleLink", "rows": usr_teco_role_l_rows}, indent=2)

@dataclass
class UsersTelemetryCollectorDeactivateLogRecord:
    """Performance Telemetry Collector record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_teco_stage: str = "ACTIVE"
    failed_cnt_teco: float = 25.9
    usr_teco_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "teco", "deactivate_log"])
    usr_teco_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_teco(self, weight: float = 1.18) -> float:
        """Evaluate teco weighted failed_cnt score for DeactivateLog."""
        usr_teco_deacti_raw = (self.failed_cnt_teco * weight) + 1.9
        usr_teco_deacti_clamped = max(24.0, min(188.0, usr_teco_deacti_raw))
        return round(usr_teco_deacti_clamped, 4)

    def validate_deactivate_log_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog telemetry_collector invariants and failed_cnt bounds [24.0, 188.0]."""
        usr_teco_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_teco_deacti_issues.append("USR-teco-06: missing deactivate_log_id")
        if self.failed_cnt_teco < 24.0 or self.failed_cnt_teco > 188.0:
            usr_teco_deacti_issues.append(f"USR-teco-06: failed_cnt={self.failed_cnt_teco} outside [24.0, 188.0]")
        if self.users_teco_stage not in USR_TELEMETRY_COLLECTOR_STATES:
            usr_teco_deacti_issues.append(f"USR-teco-06: invalid stage {self.users_teco_stage}")
        return len(usr_teco_deacti_issues) == 0, usr_teco_deacti_issues


class UsersTelemetryCollectorDeactivateLogProcessor:
    """Performance Telemetry Collector processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 188
    USR_DEACTIVATE_LOG_FACTOR = 1.18

    def __init__(self):
        self._usr_teco_deacti_registry: Dict[str, UsersTelemetryCollectorDeactivateLogRecord] = {}
        self._usr_teco_deacti_audit: List[str] = []

    def upsert_deactivate_log_teco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersTelemetryCollectorDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in telemetry_collector."""
        usr_teco_deacti_rec = UsersTelemetryCollectorDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_teco_stage=stage,
            failed_cnt_teco=float(value),
        )
        self._usr_teco_deacti_registry[rec_id] = usr_teco_deacti_rec
        self._usr_teco_deacti_audit.append(f"USR:teco:DeactivateLog:{rec_id}={value:.2f}")
        return usr_teco_deacti_rec

    def quantiles_deactivate_log_band(self, usr_teco_deacti_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DeactivateLog failed_cnt."""
        if not usr_teco_deacti_values:
            return {"entity": "DeactivateLog", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_teco_deacti_sorted = sorted(round(v * self.USR_DEACTIVATE_LOG_FACTOR + 1.9, 4) for v in usr_teco_deacti_values)
        usr_teco_deacti_k = len(usr_teco_deacti_sorted) - 1
        usr_teco_deacti_p25 = usr_teco_deacti_sorted[int(0.25 * usr_teco_deacti_k)]
        usr_teco_deacti_p50 = usr_teco_deacti_sorted[int(0.50 * usr_teco_deacti_k)]
        usr_teco_deacti_p90 = usr_teco_deacti_sorted[int(0.90 * usr_teco_deacti_k)]
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "p25": usr_teco_deacti_p25,
            "p50": usr_teco_deacti_p50,
            "p90": usr_teco_deacti_p90,
        }

    def filter_deactivate_log_above_teco(self, min_failed_cnt: float = 41.5) -> List[UsersTelemetryCollectorDeactivateLogRecord]:
        """Return DeactivateLog records in telemetry_collector where failed_cnt_teco >= threshold."""
        return [r for r in self._usr_teco_deacti_registry.values() if r.failed_cnt_teco >= min_failed_cnt]

    def export_deactivate_log_snapshot_teco(self) -> str:
        """Serialize DeactivateLog telemetry_collector registry state as JSON snapshot."""
        usr_teco_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_teco_stage,
                "failed_cnt": r.failed_cnt_teco,
                "score": r.compute_deactivate_log_score_teco(),
            }
            for r in self._usr_teco_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "telemetry_collector", "entity": "DeactivateLog", "rows": usr_teco_deacti_rows}, indent=2)
