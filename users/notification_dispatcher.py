"""Enterprise LMS Users: Alert & Notification Dispatcher.

Domain Code: USR | Module: users.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_NOTIFICATION_DISPATCHER_VERSION = "2.6.8"
USR_NOTIFICATION_DISPATCHER_SEED = 478
USR_NOTIFICATION_DISPATCHER_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_NOTIFICATION_DISPATCHER_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersNotificationDispatcherDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.53
    failed_cnt: float = 2.4
    session_age: float = 38.0
    trust_score: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_notification_dispatcher_478"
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

class UsersNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Users (USR)."""

    def __init__(self, capacity: int = 178):
        self.capacity = capacity
        self._users_notification_dispatcher_items: Dict[str, UsersNotificationDispatcherDescriptor] = {}
        self._users_notification_dispatcher_events: List[str] = []

    def register_account_core_usr(self, item: UsersNotificationDispatcherDescriptor) -> UsersNotificationDispatcherDescriptor:
        """Register AccountCore descriptor inside Users notification_dispatcher."""
        uid = item.users_uid
        self._users_notification_dispatcher_items[uid] = item
        self._users_notification_dispatcher_events.append(f"USR:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_notification_dispatcher_items.values())
        if not items:
            return {"domain": "users", "archetype": "notification_dispatcher", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersNotificationDispatcherAccountCoreRecord:
    """Alert & Notification Dispatcher record for AccountCore in Users (USR)."""
    account_core_id: str
    users_nodi_stage: str = "PENDING"
    login_streak_nodi: float = 6.4
    usr_nodi_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "nodi", "account_core"])
    usr_nodi_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_nodi(self, weight: float = 1.53) -> float:
        """Evaluate nodi weighted login_streak score for AccountCore."""
        usr_nodi_accoun_raw = (self.login_streak_nodi * weight) + 2.4
        usr_nodi_accoun_clamped = max(4.0, min(78.0, usr_nodi_accoun_raw))
        return round(usr_nodi_accoun_clamped, 4)

    def validate_account_core_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore notification_dispatcher invariants and login_streak bounds [4.0, 78.0]."""
        usr_nodi_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_nodi_accoun_issues.append("USR-nodi-01: missing account_core_id")
        if self.login_streak_nodi < 4.0 or self.login_streak_nodi > 78.0:
            usr_nodi_accoun_issues.append(f"USR-nodi-01: login_streak={self.login_streak_nodi} outside [4.0, 78.0]")
        if self.users_nodi_stage not in USR_NOTIFICATION_DISPATCHER_STATES:
            usr_nodi_accoun_issues.append(f"USR-nodi-01: invalid stage {self.users_nodi_stage}")
        return len(usr_nodi_accoun_issues) == 0, usr_nodi_accoun_issues


class UsersNotificationDispatcherAccountCoreProcessor:
    """Alert & Notification Dispatcher processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 78
    USR_ACCOUNT_CORE_FACTOR = 1.53

    def __init__(self):
        self._usr_nodi_accoun_registry: Dict[str, UsersNotificationDispatcherAccountCoreRecord] = {}
        self._usr_nodi_accoun_audit: List[str] = []

    def upsert_account_core_nodi(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersNotificationDispatcherAccountCoreRecord:
        """Create or update AccountCore record with login_streak in notification_dispatcher."""
        usr_nodi_accoun_rec = UsersNotificationDispatcherAccountCoreRecord(
            account_core_id=rec_id,
            users_nodi_stage=stage,
            login_streak_nodi=float(value),
        )
        self._usr_nodi_accoun_registry[rec_id] = usr_nodi_accoun_rec
        self._usr_nodi_accoun_audit.append(f"USR:nodi:AccountCore:{rec_id}={value:.2f}")
        return usr_nodi_accoun_rec

    def quantiles_account_core_band(self, usr_nodi_accoun_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AccountCore login_streak."""
        if not usr_nodi_accoun_values:
            return {"entity": "AccountCore", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_nodi_accoun_sorted = sorted(round(v * self.USR_ACCOUNT_CORE_FACTOR + 2.4, 4) for v in usr_nodi_accoun_values)
        usr_nodi_accoun_k = len(usr_nodi_accoun_sorted) - 1
        usr_nodi_accoun_p25 = usr_nodi_accoun_sorted[int(0.25 * usr_nodi_accoun_k)]
        usr_nodi_accoun_p50 = usr_nodi_accoun_sorted[int(0.50 * usr_nodi_accoun_k)]
        usr_nodi_accoun_p90 = usr_nodi_accoun_sorted[int(0.90 * usr_nodi_accoun_k)]
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "p25": usr_nodi_accoun_p25,
            "p50": usr_nodi_accoun_p50,
            "p90": usr_nodi_accoun_p90,
        }

    def filter_account_core_above_nodi(self, min_login_streak: float = 4.0) -> List[UsersNotificationDispatcherAccountCoreRecord]:
        """Return AccountCore records in notification_dispatcher where login_streak_nodi >= threshold."""
        return [r for r in self._usr_nodi_accoun_registry.values() if r.login_streak_nodi >= min_login_streak]

    def export_account_core_snapshot_nodi(self) -> str:
        """Serialize AccountCore notification_dispatcher registry state as JSON snapshot."""
        usr_nodi_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_nodi_stage,
                "login_streak": r.login_streak_nodi,
                "score": r.compute_account_core_score_nodi(),
            }
            for r in self._usr_nodi_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "notification_dispatcher", "entity": "AccountCore", "rows": usr_nodi_accoun_rows}, indent=2)

@dataclass
class UsersNotificationDispatcherLockoutGuardRecord:
    """Alert & Notification Dispatcher record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_nodi_stage: str = "ACTIVE"
    failed_cnt_nodi: float = 18.2
    usr_nodi_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "nodi", "lockout_guard"])
    usr_nodi_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_nodi(self, weight: float = 1.7) -> float:
        """Evaluate nodi weighted failed_cnt score for LockoutGuard."""
        usr_nodi_lockou_raw = (self.failed_cnt_nodi * weight) + 3.2
        usr_nodi_lockou_clamped = max(15.0, min(107.0, usr_nodi_lockou_raw))
        return round(usr_nodi_lockou_clamped, 4)

    def validate_lockout_guard_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard notification_dispatcher invariants and failed_cnt bounds [15.0, 107.0]."""
        usr_nodi_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_nodi_lockou_issues.append("USR-nodi-02: missing lockout_guard_id")
        if self.failed_cnt_nodi < 15.0 or self.failed_cnt_nodi > 107.0:
            usr_nodi_lockou_issues.append(f"USR-nodi-02: failed_cnt={self.failed_cnt_nodi} outside [15.0, 107.0]")
        if self.users_nodi_stage not in USR_NOTIFICATION_DISPATCHER_STATES:
            usr_nodi_lockou_issues.append(f"USR-nodi-02: invalid stage {self.users_nodi_stage}")
        return len(usr_nodi_lockou_issues) == 0, usr_nodi_lockou_issues


class UsersNotificationDispatcherLockoutGuardProcessor:
    """Alert & Notification Dispatcher processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 107
    USR_LOCKOUT_GUARD_FACTOR = 1.7

    def __init__(self):
        self._usr_nodi_lockou_registry: Dict[str, UsersNotificationDispatcherLockoutGuardRecord] = {}
        self._usr_nodi_lockou_audit: List[str] = []

    def upsert_lockout_guard_nodi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersNotificationDispatcherLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in notification_dispatcher."""
        usr_nodi_lockou_rec = UsersNotificationDispatcherLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_nodi_stage=stage,
            failed_cnt_nodi=float(value),
        )
        self._usr_nodi_lockou_registry[rec_id] = usr_nodi_lockou_rec
        self._usr_nodi_lockou_audit.append(f"USR:nodi:LockoutGuard:{rec_id}={value:.2f}")
        return usr_nodi_lockou_rec

    def audit_lockout_guard_drift(self, usr_nodi_lockou_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LockoutGuard threshold drift and integrity digest."""
        usr_nodi_lockou_breaches = [x for x in usr_nodi_lockou_obs if x < 15.0 or x > 107.0]
        usr_nodi_lockou_digest_src = f"USR:nodi:LockoutGuard:{len(usr_nodi_lockou_obs)}:{len(usr_nodi_lockou_breaches)}"
        usr_nodi_lockou_digest = hashlib.sha256(usr_nodi_lockou_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_nodi_lockou_ratio = round(len(usr_nodi_lockou_breaches) / float(len(usr_nodi_lockou_obs)), 4) if usr_nodi_lockou_obs else 0.0
        return {
            "entity": "LockoutGuard",
            "total": len(usr_nodi_lockou_obs),
            "breaches": len(usr_nodi_lockou_breaches),
            "breach_ratio": usr_nodi_lockou_ratio,
            "digest": usr_nodi_lockou_digest,
        }

    def filter_lockout_guard_above_nodi(self, min_failed_cnt: float = 18.5) -> List[UsersNotificationDispatcherLockoutGuardRecord]:
        """Return LockoutGuard records in notification_dispatcher where failed_cnt_nodi >= threshold."""
        return [r for r in self._usr_nodi_lockou_registry.values() if r.failed_cnt_nodi >= min_failed_cnt]

    def export_lockout_guard_snapshot_nodi(self) -> str:
        """Serialize LockoutGuard notification_dispatcher registry state as JSON snapshot."""
        usr_nodi_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_nodi_stage,
                "failed_cnt": r.failed_cnt_nodi,
                "score": r.compute_lockout_guard_score_nodi(),
            }
            for r in self._usr_nodi_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "notification_dispatcher", "entity": "LockoutGuard", "rows": usr_nodi_lockou_rows}, indent=2)

@dataclass
class UsersNotificationDispatcherActivityPulseRecord:
    """Alert & Notification Dispatcher record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_nodi_stage: str = "LOCKED"
    session_age_nodi: float = 5.0
    usr_nodi_activi_tags: List[str] = field(default_factory=lambda: ["USR", "nodi", "activity_pulse"])
    usr_nodi_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_nodi(self, weight: float = 1.02) -> float:
        """Evaluate nodi weighted session_age score for ActivityPulse."""
        usr_nodi_activi_raw = (self.session_age_nodi * weight) + 4.0
        usr_nodi_activi_clamped = max(1.0, min(136.0, usr_nodi_activi_raw))
        return round(usr_nodi_activi_clamped, 4)

    def validate_activity_pulse_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse notification_dispatcher invariants and session_age bounds [1.0, 136.0]."""
        usr_nodi_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_nodi_activi_issues.append("USR-nodi-03: missing activity_pulse_id")
        if self.session_age_nodi < 1.0 or self.session_age_nodi > 136.0:
            usr_nodi_activi_issues.append(f"USR-nodi-03: session_age={self.session_age_nodi} outside [1.0, 136.0]")
        if self.users_nodi_stage not in USR_NOTIFICATION_DISPATCHER_STATES:
            usr_nodi_activi_issues.append(f"USR-nodi-03: invalid stage {self.users_nodi_stage}")
        return len(usr_nodi_activi_issues) == 0, usr_nodi_activi_issues


class UsersNotificationDispatcherActivityPulseProcessor:
    """Alert & Notification Dispatcher processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 136
    USR_ACTIVITY_PULSE_FACTOR = 1.02

    def __init__(self):
        self._usr_nodi_activi_registry: Dict[str, UsersNotificationDispatcherActivityPulseRecord] = {}
        self._usr_nodi_activi_audit: List[str] = []

    def upsert_activity_pulse_nodi(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersNotificationDispatcherActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in notification_dispatcher."""
        usr_nodi_activi_rec = UsersNotificationDispatcherActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_nodi_stage=stage,
            session_age_nodi=float(value),
        )
        self._usr_nodi_activi_registry[rec_id] = usr_nodi_activi_rec
        self._usr_nodi_activi_audit.append(f"USR:nodi:ActivityPulse:{rec_id}={value:.2f}")
        return usr_nodi_activi_rec

    def entropy_activity_pulse_buckets(self, usr_nodi_activi_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ActivityPulse."""
        if not usr_nodi_activi_points:
            return {"entity": "ActivityPulse", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        usr_nodi_activi_lo, usr_nodi_activi_hi = min(usr_nodi_activi_points), max(usr_nodi_activi_points)
        usr_nodi_activi_span = (usr_nodi_activi_hi - usr_nodi_activi_lo) or 1.0
        usr_nodi_activi_hist = [0] * bins
        for usr_nodi_activi_p in usr_nodi_activi_points:
            usr_nodi_activi_bi = min(bins - 1, int(((usr_nodi_activi_p - usr_nodi_activi_lo) / usr_nodi_activi_span) * bins))
            usr_nodi_activi_hist[usr_nodi_activi_bi] += 1
        usr_nodi_activi_tot = float(len(usr_nodi_activi_points))
        usr_nodi_activi_ent = -sum((c / usr_nodi_activi_tot) * math.log2(c / usr_nodi_activi_tot) for c in usr_nodi_activi_hist if c > 0)
        return {
            "entity": "ActivityPulse",
            "bins": usr_nodi_activi_hist,
            "entropy": round(usr_nodi_activi_ent, 4),
        }

    def filter_activity_pulse_above_nodi(self, min_session_age: float = 8.0) -> List[UsersNotificationDispatcherActivityPulseRecord]:
        """Return ActivityPulse records in notification_dispatcher where session_age_nodi >= threshold."""
        return [r for r in self._usr_nodi_activi_registry.values() if r.session_age_nodi >= min_session_age]

    def export_activity_pulse_snapshot_nodi(self) -> str:
        """Serialize ActivityPulse notification_dispatcher registry state as JSON snapshot."""
        usr_nodi_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_nodi_stage,
                "session_age": r.session_age_nodi,
                "score": r.compute_activity_pulse_score_nodi(),
            }
            for r in self._usr_nodi_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "notification_dispatcher", "entity": "ActivityPulse", "rows": usr_nodi_activi_rows}, indent=2)

@dataclass
class UsersNotificationDispatcherProfilePrefsRecord:
    """Alert & Notification Dispatcher record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_nodi_stage: str = "ARCHIVED"
    trust_score_nodi: float = 12.1
    usr_nodi_profil_tags: List[str] = field(default_factory=lambda: ["USR", "nodi", "profile_prefs"])
    usr_nodi_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_nodi(self, weight: float = 1.19) -> float:
        """Evaluate nodi weighted trust_score score for ProfilePrefs."""
        usr_nodi_profil_raw = (self.trust_score_nodi * weight) + 0.1
        usr_nodi_profil_clamped = max(12.0, min(165.0, usr_nodi_profil_raw))
        return round(usr_nodi_profil_clamped, 4)

    def validate_profile_prefs_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs notification_dispatcher invariants and trust_score bounds [12.0, 165.0]."""
        usr_nodi_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_nodi_profil_issues.append("USR-nodi-04: missing profile_prefs_id")
        if self.trust_score_nodi < 12.0 or self.trust_score_nodi > 165.0:
            usr_nodi_profil_issues.append(f"USR-nodi-04: trust_score={self.trust_score_nodi} outside [12.0, 165.0]")
        if self.users_nodi_stage not in USR_NOTIFICATION_DISPATCHER_STATES:
            usr_nodi_profil_issues.append(f"USR-nodi-04: invalid stage {self.users_nodi_stage}")
        return len(usr_nodi_profil_issues) == 0, usr_nodi_profil_issues


class UsersNotificationDispatcherProfilePrefsProcessor:
    """Alert & Notification Dispatcher processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 165
    USR_PROFILE_PREFS_FACTOR = 1.19

    def __init__(self):
        self._usr_nodi_profil_registry: Dict[str, UsersNotificationDispatcherProfilePrefsRecord] = {}
        self._usr_nodi_profil_audit: List[str] = []

    def upsert_profile_prefs_nodi(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersNotificationDispatcherProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in notification_dispatcher."""
        usr_nodi_profil_rec = UsersNotificationDispatcherProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_nodi_stage=stage,
            trust_score_nodi=float(value),
        )
        self._usr_nodi_profil_registry[rec_id] = usr_nodi_profil_rec
        self._usr_nodi_profil_audit.append(f"USR:nodi:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_nodi_profil_rec

    def evaluate_profile_prefs_cohort(self, usr_nodi_profil_samples: List[float]) -> Dict[str, Any]:
        """Compute ProfilePrefs cohort dispersion and z-score outlier count."""
        if not usr_nodi_profil_samples:
            return {"entity": "ProfilePrefs", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        usr_nodi_profil_scaled = [round((v * self.USR_PROFILE_PREFS_FACTOR) + 0.1, 4) for v in usr_nodi_profil_samples]
        usr_nodi_profil_n = len(usr_nodi_profil_scaled)
        usr_nodi_profil_mean = sum(usr_nodi_profil_scaled) / float(usr_nodi_profil_n)
        usr_nodi_profil_var = sum((x - usr_nodi_profil_mean) ** 2 for x in usr_nodi_profil_scaled) / float(usr_nodi_profil_n)
        usr_nodi_profil_std = math.sqrt(usr_nodi_profil_var) or 1e-6
        usr_nodi_profil_outliers = sum(1 for x in usr_nodi_profil_scaled if abs(x - usr_nodi_profil_mean) > 2.0 * usr_nodi_profil_std)
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "count": usr_nodi_profil_n,
            "mean": round(usr_nodi_profil_mean, 4),
            "std_dev": round(usr_nodi_profil_std, 4),
            "outliers": usr_nodi_profil_outliers,
        }

    def filter_profile_prefs_above_nodi(self, min_trust_score: float = 22.5) -> List[UsersNotificationDispatcherProfilePrefsRecord]:
        """Return ProfilePrefs records in notification_dispatcher where trust_score_nodi >= threshold."""
        return [r for r in self._usr_nodi_profil_registry.values() if r.trust_score_nodi >= min_trust_score]

    def export_profile_prefs_snapshot_nodi(self) -> str:
        """Serialize ProfilePrefs notification_dispatcher registry state as JSON snapshot."""
        usr_nodi_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_nodi_stage,
                "trust_score": r.trust_score_nodi,
                "score": r.compute_profile_prefs_score_nodi(),
            }
            for r in self._usr_nodi_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "notification_dispatcher", "entity": "ProfilePrefs", "rows": usr_nodi_profil_rows}, indent=2)

@dataclass
class UsersNotificationDispatcherRoleLinkRecord:
    """Alert & Notification Dispatcher record for RoleLink in Users (USR)."""
    role_link_id: str
    users_nodi_stage: str = "PENDING"
    login_streak_nodi: float = 23.9
    usr_nodi_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "nodi", "role_link"])
    usr_nodi_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_nodi(self, weight: float = 1.36) -> float:
        """Evaluate nodi weighted login_streak score for RoleLink."""
        usr_nodi_role_l_raw = (self.login_streak_nodi * weight) + 0.9
        usr_nodi_role_l_clamped = max(23.0, min(194.0, usr_nodi_role_l_raw))
        return round(usr_nodi_role_l_clamped, 4)

    def validate_role_link_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink notification_dispatcher invariants and login_streak bounds [23.0, 194.0]."""
        usr_nodi_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_nodi_role_l_issues.append("USR-nodi-05: missing role_link_id")
        if self.login_streak_nodi < 23.0 or self.login_streak_nodi > 194.0:
            usr_nodi_role_l_issues.append(f"USR-nodi-05: login_streak={self.login_streak_nodi} outside [23.0, 194.0]")
        if self.users_nodi_stage not in USR_NOTIFICATION_DISPATCHER_STATES:
            usr_nodi_role_l_issues.append(f"USR-nodi-05: invalid stage {self.users_nodi_stage}")
        return len(usr_nodi_role_l_issues) == 0, usr_nodi_role_l_issues


class UsersNotificationDispatcherRoleLinkProcessor:
    """Alert & Notification Dispatcher processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 194
    USR_ROLE_LINK_FACTOR = 1.36

    def __init__(self):
        self._usr_nodi_role_l_registry: Dict[str, UsersNotificationDispatcherRoleLinkRecord] = {}
        self._usr_nodi_role_l_audit: List[str] = []

    def upsert_role_link_nodi(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersNotificationDispatcherRoleLinkRecord:
        """Create or update RoleLink record with login_streak in notification_dispatcher."""
        usr_nodi_role_l_rec = UsersNotificationDispatcherRoleLinkRecord(
            role_link_id=rec_id,
            users_nodi_stage=stage,
            login_streak_nodi=float(value),
        )
        self._usr_nodi_role_l_registry[rec_id] = usr_nodi_role_l_rec
        self._usr_nodi_role_l_audit.append(f"USR:nodi:RoleLink:{rec_id}={value:.2f}")
        return usr_nodi_role_l_rec

    def smooth_role_link_series(self, usr_nodi_role_l_series: List[float], alpha: float = 0.17) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleLink login_streak time series."""
        if not usr_nodi_role_l_series:
            return {"entity": "RoleLink", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        usr_nodi_role_l_ema = usr_nodi_role_l_series[0] * self.USR_ROLE_LINK_FACTOR
        usr_nodi_role_l_prev = usr_nodi_role_l_ema
        for usr_nodi_role_l_pt in usr_nodi_role_l_series[1:]:
            usr_nodi_role_l_prev = usr_nodi_role_l_ema
            usr_nodi_role_l_adj = (usr_nodi_role_l_pt * self.USR_ROLE_LINK_FACTOR) + 0.9
            usr_nodi_role_l_ema = (alpha * usr_nodi_role_l_adj) + ((1.0 - alpha) * usr_nodi_role_l_ema)
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "ema": round(usr_nodi_role_l_ema, 4),
            "slope": round(usr_nodi_role_l_ema - usr_nodi_role_l_prev, 4),
        }

    def filter_role_link_above_nodi(self, min_login_streak: float = 37.0) -> List[UsersNotificationDispatcherRoleLinkRecord]:
        """Return RoleLink records in notification_dispatcher where login_streak_nodi >= threshold."""
        return [r for r in self._usr_nodi_role_l_registry.values() if r.login_streak_nodi >= min_login_streak]

    def export_role_link_snapshot_nodi(self) -> str:
        """Serialize RoleLink notification_dispatcher registry state as JSON snapshot."""
        usr_nodi_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_nodi_stage,
                "login_streak": r.login_streak_nodi,
                "score": r.compute_role_link_score_nodi(),
            }
            for r in self._usr_nodi_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "notification_dispatcher", "entity": "RoleLink", "rows": usr_nodi_role_l_rows}, indent=2)

@dataclass
class UsersNotificationDispatcherDeactivateLogRecord:
    """Alert & Notification Dispatcher record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_nodi_stage: str = "ACTIVE"
    failed_cnt_nodi: float = 10.7
    usr_nodi_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "nodi", "deactivate_log"])
    usr_nodi_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_nodi(self, weight: float = 1.53) -> float:
        """Evaluate nodi weighted failed_cnt score for DeactivateLog."""
        usr_nodi_deacti_raw = (self.failed_cnt_nodi * weight) + 1.7
        usr_nodi_deacti_clamped = max(9.0, min(73.0, usr_nodi_deacti_raw))
        return round(usr_nodi_deacti_clamped, 4)

    def validate_deactivate_log_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog notification_dispatcher invariants and failed_cnt bounds [9.0, 73.0]."""
        usr_nodi_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_nodi_deacti_issues.append("USR-nodi-06: missing deactivate_log_id")
        if self.failed_cnt_nodi < 9.0 or self.failed_cnt_nodi > 73.0:
            usr_nodi_deacti_issues.append(f"USR-nodi-06: failed_cnt={self.failed_cnt_nodi} outside [9.0, 73.0]")
        if self.users_nodi_stage not in USR_NOTIFICATION_DISPATCHER_STATES:
            usr_nodi_deacti_issues.append(f"USR-nodi-06: invalid stage {self.users_nodi_stage}")
        return len(usr_nodi_deacti_issues) == 0, usr_nodi_deacti_issues


class UsersNotificationDispatcherDeactivateLogProcessor:
    """Alert & Notification Dispatcher processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 73
    USR_DEACTIVATE_LOG_FACTOR = 1.53

    def __init__(self):
        self._usr_nodi_deacti_registry: Dict[str, UsersNotificationDispatcherDeactivateLogRecord] = {}
        self._usr_nodi_deacti_audit: List[str] = []

    def upsert_deactivate_log_nodi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersNotificationDispatcherDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in notification_dispatcher."""
        usr_nodi_deacti_rec = UsersNotificationDispatcherDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_nodi_stage=stage,
            failed_cnt_nodi=float(value),
        )
        self._usr_nodi_deacti_registry[rec_id] = usr_nodi_deacti_rec
        self._usr_nodi_deacti_audit.append(f"USR:nodi:DeactivateLog:{rec_id}={value:.2f}")
        return usr_nodi_deacti_rec

    def quantiles_deactivate_log_band(self, usr_nodi_deacti_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DeactivateLog failed_cnt."""
        if not usr_nodi_deacti_values:
            return {"entity": "DeactivateLog", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_nodi_deacti_sorted = sorted(round(v * self.USR_DEACTIVATE_LOG_FACTOR + 1.7, 4) for v in usr_nodi_deacti_values)
        usr_nodi_deacti_k = len(usr_nodi_deacti_sorted) - 1
        usr_nodi_deacti_p25 = usr_nodi_deacti_sorted[int(0.25 * usr_nodi_deacti_k)]
        usr_nodi_deacti_p50 = usr_nodi_deacti_sorted[int(0.50 * usr_nodi_deacti_k)]
        usr_nodi_deacti_p90 = usr_nodi_deacti_sorted[int(0.90 * usr_nodi_deacti_k)]
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "p25": usr_nodi_deacti_p25,
            "p50": usr_nodi_deacti_p50,
            "p90": usr_nodi_deacti_p90,
        }

    def filter_deactivate_log_above_nodi(self, min_failed_cnt: float = 26.5) -> List[UsersNotificationDispatcherDeactivateLogRecord]:
        """Return DeactivateLog records in notification_dispatcher where failed_cnt_nodi >= threshold."""
        return [r for r in self._usr_nodi_deacti_registry.values() if r.failed_cnt_nodi >= min_failed_cnt]

    def export_deactivate_log_snapshot_nodi(self) -> str:
        """Serialize DeactivateLog notification_dispatcher registry state as JSON snapshot."""
        usr_nodi_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_nodi_stage,
                "failed_cnt": r.failed_cnt_nodi,
                "score": r.compute_deactivate_log_score_nodi(),
            }
            for r in self._usr_nodi_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "notification_dispatcher", "entity": "DeactivateLog", "rows": usr_nodi_deacti_rows}, indent=2)
