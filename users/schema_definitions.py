"""Enterprise LMS Users: Entity Schema & Type Annotations.

Domain Code: USR | Module: users.schema_definitions
Implements dataclass schemas, field constraints, and typed JSON serialization for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_SCHEMA_DEFINITIONS_VERSION = "2.6.9"
USR_SCHEMA_DEFINITIONS_SEED = 359
USR_SCHEMA_DEFINITIONS_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_SCHEMA_DEFINITIONS_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersSchemaDefinitionsDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.34
    failed_cnt: float = 2.45
    session_age: float = 99.0
    trust_score: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "schema_definitions"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_schema_definitions_359"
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

class UsersSchemaDefinitionsService:
    """Specialized Entity Schema & Type Annotations controller for Users (USR)."""

    def __init__(self, capacity: int = 459):
        self.capacity = capacity
        self._users_schema_definitions_items: Dict[str, UsersSchemaDefinitionsDescriptor] = {}
        self._users_schema_definitions_events: List[str] = []

    def register_account_core_usr(self, item: UsersSchemaDefinitionsDescriptor) -> UsersSchemaDefinitionsDescriptor:
        """Register AccountCore descriptor inside Users schema_definitions."""
        uid = item.users_uid
        self._users_schema_definitions_items[uid] = item
        self._users_schema_definitions_events.append(f"USR:SCHEMA_DEFINITIONS:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_schema_definitions_items.values())
        if not items:
            return {"domain": "users", "archetype": "schema_definitions", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "schema_definitions",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersSchemaDefinitionsAccountCoreRecord:
    """Entity Schema & Type Annotations record for AccountCore in Users (USR)."""
    account_core_id: str
    users_scde_stage: str = "PENDING"
    login_streak_scde: float = 14.3
    usr_scde_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "scde", "account_core"])
    usr_scde_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_scde(self, weight: float = 1.19) -> float:
        """Evaluate scde weighted login_streak score for AccountCore."""
        usr_scde_accoun_raw = (self.login_streak_scde * weight) + 4.3
        usr_scde_accoun_clamped = max(10.0, min(109.0, usr_scde_accoun_raw))
        return round(usr_scde_accoun_clamped, 4)

    def validate_account_core_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore schema_definitions invariants and login_streak bounds [10.0, 109.0]."""
        usr_scde_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_scde_accoun_issues.append("USR-scde-01: missing account_core_id")
        if self.login_streak_scde < 10.0 or self.login_streak_scde > 109.0:
            usr_scde_accoun_issues.append(f"USR-scde-01: login_streak={self.login_streak_scde} outside [10.0, 109.0]")
        if self.users_scde_stage not in USR_SCHEMA_DEFINITIONS_STATES:
            usr_scde_accoun_issues.append(f"USR-scde-01: invalid stage {self.users_scde_stage}")
        return len(usr_scde_accoun_issues) == 0, usr_scde_accoun_issues


class UsersSchemaDefinitionsAccountCoreProcessor:
    """Entity Schema & Type Annotations processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 109
    USR_ACCOUNT_CORE_FACTOR = 1.19

    def __init__(self):
        self._usr_scde_accoun_registry: Dict[str, UsersSchemaDefinitionsAccountCoreRecord] = {}
        self._usr_scde_accoun_audit: List[str] = []

    def upsert_account_core_scde(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersSchemaDefinitionsAccountCoreRecord:
        """Create or update AccountCore record with login_streak in schema_definitions."""
        usr_scde_accoun_rec = UsersSchemaDefinitionsAccountCoreRecord(
            account_core_id=rec_id,
            users_scde_stage=stage,
            login_streak_scde=float(value),
        )
        self._usr_scde_accoun_registry[rec_id] = usr_scde_accoun_rec
        self._usr_scde_accoun_audit.append(f"USR:scde:AccountCore:{rec_id}={value:.2f}")
        return usr_scde_accoun_rec

    def evaluate_account_core_cohort(self, usr_scde_accoun_samples: List[float]) -> Dict[str, Any]:
        """Compute AccountCore cohort dispersion and z-score outlier count."""
        if not usr_scde_accoun_samples:
            return {"entity": "AccountCore", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        usr_scde_accoun_scaled = [round((v * self.USR_ACCOUNT_CORE_FACTOR) + 4.3, 4) for v in usr_scde_accoun_samples]
        usr_scde_accoun_n = len(usr_scde_accoun_scaled)
        usr_scde_accoun_mean = sum(usr_scde_accoun_scaled) / float(usr_scde_accoun_n)
        usr_scde_accoun_var = sum((x - usr_scde_accoun_mean) ** 2 for x in usr_scde_accoun_scaled) / float(usr_scde_accoun_n)
        usr_scde_accoun_std = math.sqrt(usr_scde_accoun_var) or 1e-6
        usr_scde_accoun_outliers = sum(1 for x in usr_scde_accoun_scaled if abs(x - usr_scde_accoun_mean) > 2.0 * usr_scde_accoun_std)
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "count": usr_scde_accoun_n,
            "mean": round(usr_scde_accoun_mean, 4),
            "std_dev": round(usr_scde_accoun_std, 4),
            "outliers": usr_scde_accoun_outliers,
        }

    def filter_account_core_above_scde(self, min_login_streak: float = 10.0) -> List[UsersSchemaDefinitionsAccountCoreRecord]:
        """Return AccountCore records in schema_definitions where login_streak_scde >= threshold."""
        return [r for r in self._usr_scde_accoun_registry.values() if r.login_streak_scde >= min_login_streak]

    def export_account_core_snapshot_scde(self) -> str:
        """Serialize AccountCore schema_definitions registry state as JSON snapshot."""
        usr_scde_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_scde_stage,
                "login_streak": r.login_streak_scde,
                "score": r.compute_account_core_score_scde(),
            }
            for r in self._usr_scde_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "schema_definitions", "entity": "AccountCore", "rows": usr_scde_accoun_rows}, indent=2)

@dataclass
class UsersSchemaDefinitionsLockoutGuardRecord:
    """Entity Schema & Type Annotations record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_scde_stage: str = "ACTIVE"
    failed_cnt_scde: float = 23.6
    usr_scde_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "scde", "lockout_guard"])
    usr_scde_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_scde(self, weight: float = 1.36) -> float:
        """Evaluate scde weighted failed_cnt score for LockoutGuard."""
        usr_scde_lockou_raw = (self.failed_cnt_scde * weight) + 2.6
        usr_scde_lockou_clamped = max(21.0, min(138.0, usr_scde_lockou_raw))
        return round(usr_scde_lockou_clamped, 4)

    def validate_lockout_guard_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard schema_definitions invariants and failed_cnt bounds [21.0, 138.0]."""
        usr_scde_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_scde_lockou_issues.append("USR-scde-02: missing lockout_guard_id")
        if self.failed_cnt_scde < 21.0 or self.failed_cnt_scde > 138.0:
            usr_scde_lockou_issues.append(f"USR-scde-02: failed_cnt={self.failed_cnt_scde} outside [21.0, 138.0]")
        if self.users_scde_stage not in USR_SCHEMA_DEFINITIONS_STATES:
            usr_scde_lockou_issues.append(f"USR-scde-02: invalid stage {self.users_scde_stage}")
        return len(usr_scde_lockou_issues) == 0, usr_scde_lockou_issues


class UsersSchemaDefinitionsLockoutGuardProcessor:
    """Entity Schema & Type Annotations processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 138
    USR_LOCKOUT_GUARD_FACTOR = 1.36

    def __init__(self):
        self._usr_scde_lockou_registry: Dict[str, UsersSchemaDefinitionsLockoutGuardRecord] = {}
        self._usr_scde_lockou_audit: List[str] = []

    def upsert_lockout_guard_scde(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersSchemaDefinitionsLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in schema_definitions."""
        usr_scde_lockou_rec = UsersSchemaDefinitionsLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_scde_stage=stage,
            failed_cnt_scde=float(value),
        )
        self._usr_scde_lockou_registry[rec_id] = usr_scde_lockou_rec
        self._usr_scde_lockou_audit.append(f"USR:scde:LockoutGuard:{rec_id}={value:.2f}")
        return usr_scde_lockou_rec

    def smooth_lockout_guard_series(self, usr_scde_lockou_series: List[float], alpha: float = 0.15) -> Dict[str, Any]:
        """Apply exponential smoothing over LockoutGuard failed_cnt time series."""
        if not usr_scde_lockou_series:
            return {"entity": "LockoutGuard", "mode": "ema_scde", "ema": 0.0, "slope": 0.0}
        usr_scde_lockou_ema = usr_scde_lockou_series[0] * self.USR_LOCKOUT_GUARD_FACTOR
        usr_scde_lockou_prev = usr_scde_lockou_ema
        for usr_scde_lockou_pt in usr_scde_lockou_series[1:]:
            usr_scde_lockou_prev = usr_scde_lockou_ema
            usr_scde_lockou_adj = (usr_scde_lockou_pt * self.USR_LOCKOUT_GUARD_FACTOR) + 2.6
            usr_scde_lockou_ema = (alpha * usr_scde_lockou_adj) + ((1.0 - alpha) * usr_scde_lockou_ema)
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "ema": round(usr_scde_lockou_ema, 4),
            "slope": round(usr_scde_lockou_ema - usr_scde_lockou_prev, 4),
        }

    def filter_lockout_guard_above_scde(self, min_failed_cnt: float = 24.5) -> List[UsersSchemaDefinitionsLockoutGuardRecord]:
        """Return LockoutGuard records in schema_definitions where failed_cnt_scde >= threshold."""
        return [r for r in self._usr_scde_lockou_registry.values() if r.failed_cnt_scde >= min_failed_cnt]

    def export_lockout_guard_snapshot_scde(self) -> str:
        """Serialize LockoutGuard schema_definitions registry state as JSON snapshot."""
        usr_scde_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_scde_stage,
                "failed_cnt": r.failed_cnt_scde,
                "score": r.compute_lockout_guard_score_scde(),
            }
            for r in self._usr_scde_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "schema_definitions", "entity": "LockoutGuard", "rows": usr_scde_lockou_rows}, indent=2)

@dataclass
class UsersSchemaDefinitionsActivityPulseRecord:
    """Entity Schema & Type Annotations record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_scde_stage: str = "LOCKED"
    session_age_scde: float = 7.9
    usr_scde_activi_tags: List[str] = field(default_factory=lambda: ["USR", "scde", "activity_pulse"])
    usr_scde_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_scde(self, weight: float = 1.53) -> float:
        """Evaluate scde weighted session_age score for ActivityPulse."""
        usr_scde_activi_raw = (self.session_age_scde * weight) + 0.9
        usr_scde_activi_clamped = max(7.0, min(167.0, usr_scde_activi_raw))
        return round(usr_scde_activi_clamped, 4)

    def validate_activity_pulse_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse schema_definitions invariants and session_age bounds [7.0, 167.0]."""
        usr_scde_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_scde_activi_issues.append("USR-scde-03: missing activity_pulse_id")
        if self.session_age_scde < 7.0 or self.session_age_scde > 167.0:
            usr_scde_activi_issues.append(f"USR-scde-03: session_age={self.session_age_scde} outside [7.0, 167.0]")
        if self.users_scde_stage not in USR_SCHEMA_DEFINITIONS_STATES:
            usr_scde_activi_issues.append(f"USR-scde-03: invalid stage {self.users_scde_stage}")
        return len(usr_scde_activi_issues) == 0, usr_scde_activi_issues


class UsersSchemaDefinitionsActivityPulseProcessor:
    """Entity Schema & Type Annotations processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 167
    USR_ACTIVITY_PULSE_FACTOR = 1.53

    def __init__(self):
        self._usr_scde_activi_registry: Dict[str, UsersSchemaDefinitionsActivityPulseRecord] = {}
        self._usr_scde_activi_audit: List[str] = []

    def upsert_activity_pulse_scde(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersSchemaDefinitionsActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in schema_definitions."""
        usr_scde_activi_rec = UsersSchemaDefinitionsActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_scde_stage=stage,
            session_age_scde=float(value),
        )
        self._usr_scde_activi_registry[rec_id] = usr_scde_activi_rec
        self._usr_scde_activi_audit.append(f"USR:scde:ActivityPulse:{rec_id}={value:.2f}")
        return usr_scde_activi_rec

    def quantiles_activity_pulse_band(self, usr_scde_activi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ActivityPulse session_age."""
        if not usr_scde_activi_values:
            return {"entity": "ActivityPulse", "mode": "quantile_scde", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_scde_activi_sorted = sorted(round(v * self.USR_ACTIVITY_PULSE_FACTOR + 0.9, 4) for v in usr_scde_activi_values)
        usr_scde_activi_k = len(usr_scde_activi_sorted) - 1
        usr_scde_activi_p25 = usr_scde_activi_sorted[int(0.25 * usr_scde_activi_k)]
        usr_scde_activi_p50 = usr_scde_activi_sorted[int(0.50 * usr_scde_activi_k)]
        usr_scde_activi_p90 = usr_scde_activi_sorted[int(0.90 * usr_scde_activi_k)]
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "p25": usr_scde_activi_p25,
            "p50": usr_scde_activi_p50,
            "p90": usr_scde_activi_p90,
        }

    def filter_activity_pulse_above_scde(self, min_session_age: float = 14.0) -> List[UsersSchemaDefinitionsActivityPulseRecord]:
        """Return ActivityPulse records in schema_definitions where session_age_scde >= threshold."""
        return [r for r in self._usr_scde_activi_registry.values() if r.session_age_scde >= min_session_age]

    def export_activity_pulse_snapshot_scde(self) -> str:
        """Serialize ActivityPulse schema_definitions registry state as JSON snapshot."""
        usr_scde_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_scde_stage,
                "session_age": r.session_age_scde,
                "score": r.compute_activity_pulse_score_scde(),
            }
            for r in self._usr_scde_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "schema_definitions", "entity": "ActivityPulse", "rows": usr_scde_activi_rows}, indent=2)

@dataclass
class UsersSchemaDefinitionsProfilePrefsRecord:
    """Entity Schema & Type Annotations record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_scde_stage: str = "ARCHIVED"
    trust_score_scde: float = 21.9
    usr_scde_profil_tags: List[str] = field(default_factory=lambda: ["USR", "scde", "profile_prefs"])
    usr_scde_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_scde(self, weight: float = 1.7) -> float:
        """Evaluate scde weighted trust_score score for ProfilePrefs."""
        usr_scde_profil_raw = (self.trust_score_scde * weight) + 3.9
        usr_scde_profil_clamped = max(18.0, min(196.0, usr_scde_profil_raw))
        return round(usr_scde_profil_clamped, 4)

    def validate_profile_prefs_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs schema_definitions invariants and trust_score bounds [18.0, 196.0]."""
        usr_scde_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_scde_profil_issues.append("USR-scde-04: missing profile_prefs_id")
        if self.trust_score_scde < 18.0 or self.trust_score_scde > 196.0:
            usr_scde_profil_issues.append(f"USR-scde-04: trust_score={self.trust_score_scde} outside [18.0, 196.0]")
        if self.users_scde_stage not in USR_SCHEMA_DEFINITIONS_STATES:
            usr_scde_profil_issues.append(f"USR-scde-04: invalid stage {self.users_scde_stage}")
        return len(usr_scde_profil_issues) == 0, usr_scde_profil_issues


class UsersSchemaDefinitionsProfilePrefsProcessor:
    """Entity Schema & Type Annotations processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 196
    USR_PROFILE_PREFS_FACTOR = 1.7

    def __init__(self):
        self._usr_scde_profil_registry: Dict[str, UsersSchemaDefinitionsProfilePrefsRecord] = {}
        self._usr_scde_profil_audit: List[str] = []

    def upsert_profile_prefs_scde(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersSchemaDefinitionsProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in schema_definitions."""
        usr_scde_profil_rec = UsersSchemaDefinitionsProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_scde_stage=stage,
            trust_score_scde=float(value),
        )
        self._usr_scde_profil_registry[rec_id] = usr_scde_profil_rec
        self._usr_scde_profil_audit.append(f"USR:scde:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_scde_profil_rec

    def audit_profile_prefs_drift(self, usr_scde_profil_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ProfilePrefs threshold drift and integrity digest."""
        usr_scde_profil_breaches = [x for x in usr_scde_profil_obs if x < 18.0 or x > 196.0]
        usr_scde_profil_digest_src = f"USR:scde:ProfilePrefs:{len(usr_scde_profil_obs)}:{len(usr_scde_profil_breaches)}"
        usr_scde_profil_digest = hashlib.sha256(usr_scde_profil_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_scde_profil_ratio = round(len(usr_scde_profil_breaches) / float(len(usr_scde_profil_obs)), 4) if usr_scde_profil_obs else 0.0
        return {
            "entity": "ProfilePrefs",
            "total": len(usr_scde_profil_obs),
            "breaches": len(usr_scde_profil_breaches),
            "breach_ratio": usr_scde_profil_ratio,
            "digest": usr_scde_profil_digest,
        }

    def filter_profile_prefs_above_scde(self, min_trust_score: float = 28.5) -> List[UsersSchemaDefinitionsProfilePrefsRecord]:
        """Return ProfilePrefs records in schema_definitions where trust_score_scde >= threshold."""
        return [r for r in self._usr_scde_profil_registry.values() if r.trust_score_scde >= min_trust_score]

    def export_profile_prefs_snapshot_scde(self) -> str:
        """Serialize ProfilePrefs schema_definitions registry state as JSON snapshot."""
        usr_scde_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_scde_stage,
                "trust_score": r.trust_score_scde,
                "score": r.compute_profile_prefs_score_scde(),
            }
            for r in self._usr_scde_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "schema_definitions", "entity": "ProfilePrefs", "rows": usr_scde_profil_rows}, indent=2)

@dataclass
class UsersSchemaDefinitionsRoleLinkRecord:
    """Entity Schema & Type Annotations record for RoleLink in Users (USR)."""
    role_link_id: str
    users_scde_stage: str = "PENDING"
    login_streak_scde: float = 6.2
    usr_scde_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "scde", "role_link"])
    usr_scde_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_scde(self, weight: float = 1.02) -> float:
        """Evaluate scde weighted login_streak score for RoleLink."""
        usr_scde_role_l_raw = (self.login_streak_scde * weight) + 2.2
        usr_scde_role_l_clamped = max(4.0, min(75.0, usr_scde_role_l_raw))
        return round(usr_scde_role_l_clamped, 4)

    def validate_role_link_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink schema_definitions invariants and login_streak bounds [4.0, 75.0]."""
        usr_scde_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_scde_role_l_issues.append("USR-scde-05: missing role_link_id")
        if self.login_streak_scde < 4.0 or self.login_streak_scde > 75.0:
            usr_scde_role_l_issues.append(f"USR-scde-05: login_streak={self.login_streak_scde} outside [4.0, 75.0]")
        if self.users_scde_stage not in USR_SCHEMA_DEFINITIONS_STATES:
            usr_scde_role_l_issues.append(f"USR-scde-05: invalid stage {self.users_scde_stage}")
        return len(usr_scde_role_l_issues) == 0, usr_scde_role_l_issues


class UsersSchemaDefinitionsRoleLinkProcessor:
    """Entity Schema & Type Annotations processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 75
    USR_ROLE_LINK_FACTOR = 1.02

    def __init__(self):
        self._usr_scde_role_l_registry: Dict[str, UsersSchemaDefinitionsRoleLinkRecord] = {}
        self._usr_scde_role_l_audit: List[str] = []

    def upsert_role_link_scde(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersSchemaDefinitionsRoleLinkRecord:
        """Create or update RoleLink record with login_streak in schema_definitions."""
        usr_scde_role_l_rec = UsersSchemaDefinitionsRoleLinkRecord(
            role_link_id=rec_id,
            users_scde_stage=stage,
            login_streak_scde=float(value),
        )
        self._usr_scde_role_l_registry[rec_id] = usr_scde_role_l_rec
        self._usr_scde_role_l_audit.append(f"USR:scde:RoleLink:{rec_id}={value:.2f}")
        return usr_scde_role_l_rec

    def entropy_role_link_buckets(self, usr_scde_role_l_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RoleLink."""
        if not usr_scde_role_l_points:
            return {"entity": "RoleLink", "mode": "entropy_scde", "entropy": 0.0, "bins": bins}
        usr_scde_role_l_lo, usr_scde_role_l_hi = min(usr_scde_role_l_points), max(usr_scde_role_l_points)
        usr_scde_role_l_span = (usr_scde_role_l_hi - usr_scde_role_l_lo) or 1.0
        usr_scde_role_l_hist = [0] * bins
        for usr_scde_role_l_p in usr_scde_role_l_points:
            usr_scde_role_l_bi = min(bins - 1, int(((usr_scde_role_l_p - usr_scde_role_l_lo) / usr_scde_role_l_span) * bins))
            usr_scde_role_l_hist[usr_scde_role_l_bi] += 1
        usr_scde_role_l_tot = float(len(usr_scde_role_l_points))
        usr_scde_role_l_ent = -sum((c / usr_scde_role_l_tot) * math.log2(c / usr_scde_role_l_tot) for c in usr_scde_role_l_hist if c > 0)
        return {
            "entity": "RoleLink",
            "bins": usr_scde_role_l_hist,
            "entropy": round(usr_scde_role_l_ent, 4),
        }

    def filter_role_link_above_scde(self, min_login_streak: float = 18.0) -> List[UsersSchemaDefinitionsRoleLinkRecord]:
        """Return RoleLink records in schema_definitions where login_streak_scde >= threshold."""
        return [r for r in self._usr_scde_role_l_registry.values() if r.login_streak_scde >= min_login_streak]

    def export_role_link_snapshot_scde(self) -> str:
        """Serialize RoleLink schema_definitions registry state as JSON snapshot."""
        usr_scde_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_scde_stage,
                "login_streak": r.login_streak_scde,
                "score": r.compute_role_link_score_scde(),
            }
            for r in self._usr_scde_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "schema_definitions", "entity": "RoleLink", "rows": usr_scde_role_l_rows}, indent=2)

@dataclass
class UsersSchemaDefinitionsDeactivateLogRecord:
    """Entity Schema & Type Annotations record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_scde_stage: str = "ACTIVE"
    failed_cnt_scde: float = 15.5
    usr_scde_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "scde", "deactivate_log"])
    usr_scde_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_scde(self, weight: float = 1.19) -> float:
        """Evaluate scde weighted failed_cnt score for DeactivateLog."""
        usr_scde_deacti_raw = (self.failed_cnt_scde * weight) + 0.5
        usr_scde_deacti_clamped = max(15.0, min(104.0, usr_scde_deacti_raw))
        return round(usr_scde_deacti_clamped, 4)

    def validate_deactivate_log_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog schema_definitions invariants and failed_cnt bounds [15.0, 104.0]."""
        usr_scde_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_scde_deacti_issues.append("USR-scde-06: missing deactivate_log_id")
        if self.failed_cnt_scde < 15.0 or self.failed_cnt_scde > 104.0:
            usr_scde_deacti_issues.append(f"USR-scde-06: failed_cnt={self.failed_cnt_scde} outside [15.0, 104.0]")
        if self.users_scde_stage not in USR_SCHEMA_DEFINITIONS_STATES:
            usr_scde_deacti_issues.append(f"USR-scde-06: invalid stage {self.users_scde_stage}")
        return len(usr_scde_deacti_issues) == 0, usr_scde_deacti_issues


class UsersSchemaDefinitionsDeactivateLogProcessor:
    """Entity Schema & Type Annotations processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 104
    USR_DEACTIVATE_LOG_FACTOR = 1.19

    def __init__(self):
        self._usr_scde_deacti_registry: Dict[str, UsersSchemaDefinitionsDeactivateLogRecord] = {}
        self._usr_scde_deacti_audit: List[str] = []

    def upsert_deactivate_log_scde(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersSchemaDefinitionsDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in schema_definitions."""
        usr_scde_deacti_rec = UsersSchemaDefinitionsDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_scde_stage=stage,
            failed_cnt_scde=float(value),
        )
        self._usr_scde_deacti_registry[rec_id] = usr_scde_deacti_rec
        self._usr_scde_deacti_audit.append(f"USR:scde:DeactivateLog:{rec_id}={value:.2f}")
        return usr_scde_deacti_rec

    def evaluate_deactivate_log_cohort(self, usr_scde_deacti_samples: List[float]) -> Dict[str, Any]:
        """Compute DeactivateLog cohort dispersion and z-score outlier count."""
        if not usr_scde_deacti_samples:
            return {"entity": "DeactivateLog", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        usr_scde_deacti_scaled = [round((v * self.USR_DEACTIVATE_LOG_FACTOR) + 0.5, 4) for v in usr_scde_deacti_samples]
        usr_scde_deacti_n = len(usr_scde_deacti_scaled)
        usr_scde_deacti_mean = sum(usr_scde_deacti_scaled) / float(usr_scde_deacti_n)
        usr_scde_deacti_var = sum((x - usr_scde_deacti_mean) ** 2 for x in usr_scde_deacti_scaled) / float(usr_scde_deacti_n)
        usr_scde_deacti_std = math.sqrt(usr_scde_deacti_var) or 1e-6
        usr_scde_deacti_outliers = sum(1 for x in usr_scde_deacti_scaled if abs(x - usr_scde_deacti_mean) > 2.0 * usr_scde_deacti_std)
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "count": usr_scde_deacti_n,
            "mean": round(usr_scde_deacti_mean, 4),
            "std_dev": round(usr_scde_deacti_std, 4),
            "outliers": usr_scde_deacti_outliers,
        }

    def filter_deactivate_log_above_scde(self, min_failed_cnt: float = 32.5) -> List[UsersSchemaDefinitionsDeactivateLogRecord]:
        """Return DeactivateLog records in schema_definitions where failed_cnt_scde >= threshold."""
        return [r for r in self._usr_scde_deacti_registry.values() if r.failed_cnt_scde >= min_failed_cnt]

    def export_deactivate_log_snapshot_scde(self) -> str:
        """Serialize DeactivateLog schema_definitions registry state as JSON snapshot."""
        usr_scde_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_scde_stage,
                "failed_cnt": r.failed_cnt_scde,
                "score": r.compute_deactivate_log_score_scde(),
            }
            for r in self._usr_scde_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "schema_definitions", "entity": "DeactivateLog", "rows": usr_scde_deacti_rows}, indent=2)
