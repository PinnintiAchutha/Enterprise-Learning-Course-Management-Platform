"""Enterprise LMS Users: Business Invariant Validator.

Domain Code: USR | Module: users.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_VALIDATION_PIPELINE_VERSION = "2.6.7"
USR_VALIDATION_PIPELINE_SEED = 387
USR_VALIDATION_PIPELINE_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_VALIDATION_PIPELINE_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersValidationPipelineDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.62
    failed_cnt: float = 2.35
    session_age: float = 37.0
    trust_score: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_validation_pipeline_387"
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

class UsersValidationPipelineService:
    """Specialized Business Invariant Validator controller for Users (USR)."""

    def __init__(self, capacity: int = 487):
        self.capacity = capacity
        self._users_validation_pipeline_items: Dict[str, UsersValidationPipelineDescriptor] = {}
        self._users_validation_pipeline_events: List[str] = []

    def register_account_core_usr(self, item: UsersValidationPipelineDescriptor) -> UsersValidationPipelineDescriptor:
        """Register AccountCore descriptor inside Users validation_pipeline."""
        uid = item.users_uid
        self._users_validation_pipeline_items[uid] = item
        self._users_validation_pipeline_events.append(f"USR:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_validation_pipeline_items.values())
        if not items:
            return {"domain": "users", "archetype": "validation_pipeline", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "validation_pipeline",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersValidationPipelineAccountCoreRecord:
    """Business Invariant Validator record for AccountCore in Users (USR)."""
    account_core_id: str
    users_vapi_stage: str = "PENDING"
    login_streak_vapi: float = 16.3
    usr_vapi_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "vapi", "account_core"])
    usr_vapi_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_vapi(self, weight: float = 1.47) -> float:
        """Evaluate vapi weighted login_streak score for AccountCore."""
        usr_vapi_accoun_raw = (self.login_streak_vapi * weight) + 3.3
        usr_vapi_accoun_clamped = max(13.0, min(137.0, usr_vapi_accoun_raw))
        return round(usr_vapi_accoun_clamped, 4)

    def validate_account_core_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore validation_pipeline invariants and login_streak bounds [13.0, 137.0]."""
        usr_vapi_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_vapi_accoun_issues.append("USR-vapi-01: missing account_core_id")
        if self.login_streak_vapi < 13.0 or self.login_streak_vapi > 137.0:
            usr_vapi_accoun_issues.append(f"USR-vapi-01: login_streak={self.login_streak_vapi} outside [13.0, 137.0]")
        if self.users_vapi_stage not in USR_VALIDATION_PIPELINE_STATES:
            usr_vapi_accoun_issues.append(f"USR-vapi-01: invalid stage {self.users_vapi_stage}")
        return len(usr_vapi_accoun_issues) == 0, usr_vapi_accoun_issues


class UsersValidationPipelineAccountCoreProcessor:
    """Business Invariant Validator processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 137
    USR_ACCOUNT_CORE_FACTOR = 1.47

    def __init__(self):
        self._usr_vapi_accoun_registry: Dict[str, UsersValidationPipelineAccountCoreRecord] = {}
        self._usr_vapi_accoun_audit: List[str] = []

    def upsert_account_core_vapi(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersValidationPipelineAccountCoreRecord:
        """Create or update AccountCore record with login_streak in validation_pipeline."""
        usr_vapi_accoun_rec = UsersValidationPipelineAccountCoreRecord(
            account_core_id=rec_id,
            users_vapi_stage=stage,
            login_streak_vapi=float(value),
        )
        self._usr_vapi_accoun_registry[rec_id] = usr_vapi_accoun_rec
        self._usr_vapi_accoun_audit.append(f"USR:vapi:AccountCore:{rec_id}={value:.2f}")
        return usr_vapi_accoun_rec

    def entropy_account_core_buckets(self, usr_vapi_accoun_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AccountCore."""
        if not usr_vapi_accoun_points:
            return {"entity": "AccountCore", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        usr_vapi_accoun_lo, usr_vapi_accoun_hi = min(usr_vapi_accoun_points), max(usr_vapi_accoun_points)
        usr_vapi_accoun_span = (usr_vapi_accoun_hi - usr_vapi_accoun_lo) or 1.0
        usr_vapi_accoun_hist = [0] * bins
        for usr_vapi_accoun_p in usr_vapi_accoun_points:
            usr_vapi_accoun_bi = min(bins - 1, int(((usr_vapi_accoun_p - usr_vapi_accoun_lo) / usr_vapi_accoun_span) * bins))
            usr_vapi_accoun_hist[usr_vapi_accoun_bi] += 1
        usr_vapi_accoun_tot = float(len(usr_vapi_accoun_points))
        usr_vapi_accoun_ent = -sum((c / usr_vapi_accoun_tot) * math.log2(c / usr_vapi_accoun_tot) for c in usr_vapi_accoun_hist if c > 0)
        return {
            "entity": "AccountCore",
            "bins": usr_vapi_accoun_hist,
            "entropy": round(usr_vapi_accoun_ent, 4),
        }

    def filter_account_core_above_vapi(self, min_login_streak: float = 13.0) -> List[UsersValidationPipelineAccountCoreRecord]:
        """Return AccountCore records in validation_pipeline where login_streak_vapi >= threshold."""
        return [r for r in self._usr_vapi_accoun_registry.values() if r.login_streak_vapi >= min_login_streak]

    def export_account_core_snapshot_vapi(self) -> str:
        """Serialize AccountCore validation_pipeline registry state as JSON snapshot."""
        usr_vapi_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_vapi_stage,
                "login_streak": r.login_streak_vapi,
                "score": r.compute_account_core_score_vapi(),
            }
            for r in self._usr_vapi_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "validation_pipeline", "entity": "AccountCore", "rows": usr_vapi_accoun_rows}, indent=2)

@dataclass
class UsersValidationPipelineLockoutGuardRecord:
    """Business Invariant Validator record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_vapi_stage: str = "ACTIVE"
    failed_cnt_vapi: float = 28.4
    usr_vapi_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "vapi", "lockout_guard"])
    usr_vapi_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_vapi(self, weight: float = 1.64) -> float:
        """Evaluate vapi weighted failed_cnt score for LockoutGuard."""
        usr_vapi_lockou_raw = (self.failed_cnt_vapi * weight) + 4.4
        usr_vapi_lockou_clamped = max(24.0, min(166.0, usr_vapi_lockou_raw))
        return round(usr_vapi_lockou_clamped, 4)

    def validate_lockout_guard_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard validation_pipeline invariants and failed_cnt bounds [24.0, 166.0]."""
        usr_vapi_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_vapi_lockou_issues.append("USR-vapi-02: missing lockout_guard_id")
        if self.failed_cnt_vapi < 24.0 or self.failed_cnt_vapi > 166.0:
            usr_vapi_lockou_issues.append(f"USR-vapi-02: failed_cnt={self.failed_cnt_vapi} outside [24.0, 166.0]")
        if self.users_vapi_stage not in USR_VALIDATION_PIPELINE_STATES:
            usr_vapi_lockou_issues.append(f"USR-vapi-02: invalid stage {self.users_vapi_stage}")
        return len(usr_vapi_lockou_issues) == 0, usr_vapi_lockou_issues


class UsersValidationPipelineLockoutGuardProcessor:
    """Business Invariant Validator processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 166
    USR_LOCKOUT_GUARD_FACTOR = 1.64

    def __init__(self):
        self._usr_vapi_lockou_registry: Dict[str, UsersValidationPipelineLockoutGuardRecord] = {}
        self._usr_vapi_lockou_audit: List[str] = []

    def upsert_lockout_guard_vapi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersValidationPipelineLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in validation_pipeline."""
        usr_vapi_lockou_rec = UsersValidationPipelineLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_vapi_stage=stage,
            failed_cnt_vapi=float(value),
        )
        self._usr_vapi_lockou_registry[rec_id] = usr_vapi_lockou_rec
        self._usr_vapi_lockou_audit.append(f"USR:vapi:LockoutGuard:{rec_id}={value:.2f}")
        return usr_vapi_lockou_rec

    def evaluate_lockout_guard_cohort(self, usr_vapi_lockou_samples: List[float]) -> Dict[str, Any]:
        """Compute LockoutGuard cohort dispersion and z-score outlier count."""
        if not usr_vapi_lockou_samples:
            return {"entity": "LockoutGuard", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        usr_vapi_lockou_scaled = [round((v * self.USR_LOCKOUT_GUARD_FACTOR) + 4.4, 4) for v in usr_vapi_lockou_samples]
        usr_vapi_lockou_n = len(usr_vapi_lockou_scaled)
        usr_vapi_lockou_mean = sum(usr_vapi_lockou_scaled) / float(usr_vapi_lockou_n)
        usr_vapi_lockou_var = sum((x - usr_vapi_lockou_mean) ** 2 for x in usr_vapi_lockou_scaled) / float(usr_vapi_lockou_n)
        usr_vapi_lockou_std = math.sqrt(usr_vapi_lockou_var) or 1e-6
        usr_vapi_lockou_outliers = sum(1 for x in usr_vapi_lockou_scaled if abs(x - usr_vapi_lockou_mean) > 2.0 * usr_vapi_lockou_std)
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "count": usr_vapi_lockou_n,
            "mean": round(usr_vapi_lockou_mean, 4),
            "std_dev": round(usr_vapi_lockou_std, 4),
            "outliers": usr_vapi_lockou_outliers,
        }

    def filter_lockout_guard_above_vapi(self, min_failed_cnt: float = 27.5) -> List[UsersValidationPipelineLockoutGuardRecord]:
        """Return LockoutGuard records in validation_pipeline where failed_cnt_vapi >= threshold."""
        return [r for r in self._usr_vapi_lockou_registry.values() if r.failed_cnt_vapi >= min_failed_cnt]

    def export_lockout_guard_snapshot_vapi(self) -> str:
        """Serialize LockoutGuard validation_pipeline registry state as JSON snapshot."""
        usr_vapi_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_vapi_stage,
                "failed_cnt": r.failed_cnt_vapi,
                "score": r.compute_lockout_guard_score_vapi(),
            }
            for r in self._usr_vapi_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "validation_pipeline", "entity": "LockoutGuard", "rows": usr_vapi_lockou_rows}, indent=2)

@dataclass
class UsersValidationPipelineActivityPulseRecord:
    """Business Invariant Validator record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_vapi_stage: str = "LOCKED"
    session_age_vapi: float = 10.8
    usr_vapi_activi_tags: List[str] = field(default_factory=lambda: ["USR", "vapi", "activity_pulse"])
    usr_vapi_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_vapi(self, weight: float = 1.81) -> float:
        """Evaluate vapi weighted session_age score for ActivityPulse."""
        usr_vapi_activi_raw = (self.session_age_vapi * weight) + 0.8
        usr_vapi_activi_clamped = max(10.0, min(195.0, usr_vapi_activi_raw))
        return round(usr_vapi_activi_clamped, 4)

    def validate_activity_pulse_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse validation_pipeline invariants and session_age bounds [10.0, 195.0]."""
        usr_vapi_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_vapi_activi_issues.append("USR-vapi-03: missing activity_pulse_id")
        if self.session_age_vapi < 10.0 or self.session_age_vapi > 195.0:
            usr_vapi_activi_issues.append(f"USR-vapi-03: session_age={self.session_age_vapi} outside [10.0, 195.0]")
        if self.users_vapi_stage not in USR_VALIDATION_PIPELINE_STATES:
            usr_vapi_activi_issues.append(f"USR-vapi-03: invalid stage {self.users_vapi_stage}")
        return len(usr_vapi_activi_issues) == 0, usr_vapi_activi_issues


class UsersValidationPipelineActivityPulseProcessor:
    """Business Invariant Validator processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 195
    USR_ACTIVITY_PULSE_FACTOR = 1.81

    def __init__(self):
        self._usr_vapi_activi_registry: Dict[str, UsersValidationPipelineActivityPulseRecord] = {}
        self._usr_vapi_activi_audit: List[str] = []

    def upsert_activity_pulse_vapi(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersValidationPipelineActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in validation_pipeline."""
        usr_vapi_activi_rec = UsersValidationPipelineActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_vapi_stage=stage,
            session_age_vapi=float(value),
        )
        self._usr_vapi_activi_registry[rec_id] = usr_vapi_activi_rec
        self._usr_vapi_activi_audit.append(f"USR:vapi:ActivityPulse:{rec_id}={value:.2f}")
        return usr_vapi_activi_rec

    def smooth_activity_pulse_series(self, usr_vapi_activi_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over ActivityPulse session_age time series."""
        if not usr_vapi_activi_series:
            return {"entity": "ActivityPulse", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        usr_vapi_activi_ema = usr_vapi_activi_series[0] * self.USR_ACTIVITY_PULSE_FACTOR
        usr_vapi_activi_prev = usr_vapi_activi_ema
        for usr_vapi_activi_pt in usr_vapi_activi_series[1:]:
            usr_vapi_activi_prev = usr_vapi_activi_ema
            usr_vapi_activi_adj = (usr_vapi_activi_pt * self.USR_ACTIVITY_PULSE_FACTOR) + 0.8
            usr_vapi_activi_ema = (alpha * usr_vapi_activi_adj) + ((1.0 - alpha) * usr_vapi_activi_ema)
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "ema": round(usr_vapi_activi_ema, 4),
            "slope": round(usr_vapi_activi_ema - usr_vapi_activi_prev, 4),
        }

    def filter_activity_pulse_above_vapi(self, min_session_age: float = 17.0) -> List[UsersValidationPipelineActivityPulseRecord]:
        """Return ActivityPulse records in validation_pipeline where session_age_vapi >= threshold."""
        return [r for r in self._usr_vapi_activi_registry.values() if r.session_age_vapi >= min_session_age]

    def export_activity_pulse_snapshot_vapi(self) -> str:
        """Serialize ActivityPulse validation_pipeline registry state as JSON snapshot."""
        usr_vapi_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_vapi_stage,
                "session_age": r.session_age_vapi,
                "score": r.compute_activity_pulse_score_vapi(),
            }
            for r in self._usr_vapi_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "validation_pipeline", "entity": "ActivityPulse", "rows": usr_vapi_activi_rows}, indent=2)

@dataclass
class UsersValidationPipelineProfilePrefsRecord:
    """Business Invariant Validator record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_vapi_stage: str = "ARCHIVED"
    trust_score_vapi: float = 22.9
    usr_vapi_profil_tags: List[str] = field(default_factory=lambda: ["USR", "vapi", "profile_prefs"])
    usr_vapi_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_vapi(self, weight: float = 1.13) -> float:
        """Evaluate vapi weighted trust_score score for ProfilePrefs."""
        usr_vapi_profil_raw = (self.trust_score_vapi * weight) + 1.9
        usr_vapi_profil_clamped = max(21.0, min(74.0, usr_vapi_profil_raw))
        return round(usr_vapi_profil_clamped, 4)

    def validate_profile_prefs_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs validation_pipeline invariants and trust_score bounds [21.0, 74.0]."""
        usr_vapi_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_vapi_profil_issues.append("USR-vapi-04: missing profile_prefs_id")
        if self.trust_score_vapi < 21.0 or self.trust_score_vapi > 74.0:
            usr_vapi_profil_issues.append(f"USR-vapi-04: trust_score={self.trust_score_vapi} outside [21.0, 74.0]")
        if self.users_vapi_stage not in USR_VALIDATION_PIPELINE_STATES:
            usr_vapi_profil_issues.append(f"USR-vapi-04: invalid stage {self.users_vapi_stage}")
        return len(usr_vapi_profil_issues) == 0, usr_vapi_profil_issues


class UsersValidationPipelineProfilePrefsProcessor:
    """Business Invariant Validator processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 74
    USR_PROFILE_PREFS_FACTOR = 1.13

    def __init__(self):
        self._usr_vapi_profil_registry: Dict[str, UsersValidationPipelineProfilePrefsRecord] = {}
        self._usr_vapi_profil_audit: List[str] = []

    def upsert_profile_prefs_vapi(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersValidationPipelineProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in validation_pipeline."""
        usr_vapi_profil_rec = UsersValidationPipelineProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_vapi_stage=stage,
            trust_score_vapi=float(value),
        )
        self._usr_vapi_profil_registry[rec_id] = usr_vapi_profil_rec
        self._usr_vapi_profil_audit.append(f"USR:vapi:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_vapi_profil_rec

    def quantiles_profile_prefs_band(self, usr_vapi_profil_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ProfilePrefs trust_score."""
        if not usr_vapi_profil_values:
            return {"entity": "ProfilePrefs", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_vapi_profil_sorted = sorted(round(v * self.USR_PROFILE_PREFS_FACTOR + 1.9, 4) for v in usr_vapi_profil_values)
        usr_vapi_profil_k = len(usr_vapi_profil_sorted) - 1
        usr_vapi_profil_p25 = usr_vapi_profil_sorted[int(0.25 * usr_vapi_profil_k)]
        usr_vapi_profil_p50 = usr_vapi_profil_sorted[int(0.50 * usr_vapi_profil_k)]
        usr_vapi_profil_p90 = usr_vapi_profil_sorted[int(0.90 * usr_vapi_profil_k)]
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "p25": usr_vapi_profil_p25,
            "p50": usr_vapi_profil_p50,
            "p90": usr_vapi_profil_p90,
        }

    def filter_profile_prefs_above_vapi(self, min_trust_score: float = 31.5) -> List[UsersValidationPipelineProfilePrefsRecord]:
        """Return ProfilePrefs records in validation_pipeline where trust_score_vapi >= threshold."""
        return [r for r in self._usr_vapi_profil_registry.values() if r.trust_score_vapi >= min_trust_score]

    def export_profile_prefs_snapshot_vapi(self) -> str:
        """Serialize ProfilePrefs validation_pipeline registry state as JSON snapshot."""
        usr_vapi_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_vapi_stage,
                "trust_score": r.trust_score_vapi,
                "score": r.compute_profile_prefs_score_vapi(),
            }
            for r in self._usr_vapi_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "validation_pipeline", "entity": "ProfilePrefs", "rows": usr_vapi_profil_rows}, indent=2)

@dataclass
class UsersValidationPipelineRoleLinkRecord:
    """Business Invariant Validator record for RoleLink in Users (USR)."""
    role_link_id: str
    users_vapi_stage: str = "PENDING"
    login_streak_vapi: float = 10.0
    usr_vapi_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "vapi", "role_link"])
    usr_vapi_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_vapi(self, weight: float = 1.3) -> float:
        """Evaluate vapi weighted login_streak score for RoleLink."""
        usr_vapi_role_l_raw = (self.login_streak_vapi * weight) + 3.0
        usr_vapi_role_l_clamped = max(7.0, min(103.0, usr_vapi_role_l_raw))
        return round(usr_vapi_role_l_clamped, 4)

    def validate_role_link_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink validation_pipeline invariants and login_streak bounds [7.0, 103.0]."""
        usr_vapi_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_vapi_role_l_issues.append("USR-vapi-05: missing role_link_id")
        if self.login_streak_vapi < 7.0 or self.login_streak_vapi > 103.0:
            usr_vapi_role_l_issues.append(f"USR-vapi-05: login_streak={self.login_streak_vapi} outside [7.0, 103.0]")
        if self.users_vapi_stage not in USR_VALIDATION_PIPELINE_STATES:
            usr_vapi_role_l_issues.append(f"USR-vapi-05: invalid stage {self.users_vapi_stage}")
        return len(usr_vapi_role_l_issues) == 0, usr_vapi_role_l_issues


class UsersValidationPipelineRoleLinkProcessor:
    """Business Invariant Validator processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 103
    USR_ROLE_LINK_FACTOR = 1.3

    def __init__(self):
        self._usr_vapi_role_l_registry: Dict[str, UsersValidationPipelineRoleLinkRecord] = {}
        self._usr_vapi_role_l_audit: List[str] = []

    def upsert_role_link_vapi(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersValidationPipelineRoleLinkRecord:
        """Create or update RoleLink record with login_streak in validation_pipeline."""
        usr_vapi_role_l_rec = UsersValidationPipelineRoleLinkRecord(
            role_link_id=rec_id,
            users_vapi_stage=stage,
            login_streak_vapi=float(value),
        )
        self._usr_vapi_role_l_registry[rec_id] = usr_vapi_role_l_rec
        self._usr_vapi_role_l_audit.append(f"USR:vapi:RoleLink:{rec_id}={value:.2f}")
        return usr_vapi_role_l_rec

    def audit_role_link_drift(self, usr_vapi_role_l_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleLink threshold drift and integrity digest."""
        usr_vapi_role_l_breaches = [x for x in usr_vapi_role_l_obs if x < 7.0 or x > 103.0]
        usr_vapi_role_l_digest_src = f"USR:vapi:RoleLink:{len(usr_vapi_role_l_obs)}:{len(usr_vapi_role_l_breaches)}"
        usr_vapi_role_l_digest = hashlib.sha256(usr_vapi_role_l_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_vapi_role_l_ratio = round(len(usr_vapi_role_l_breaches) / float(len(usr_vapi_role_l_obs)), 4) if usr_vapi_role_l_obs else 0.0
        return {
            "entity": "RoleLink",
            "total": len(usr_vapi_role_l_obs),
            "breaches": len(usr_vapi_role_l_breaches),
            "breach_ratio": usr_vapi_role_l_ratio,
            "digest": usr_vapi_role_l_digest,
        }

    def filter_role_link_above_vapi(self, min_login_streak: float = 21.0) -> List[UsersValidationPipelineRoleLinkRecord]:
        """Return RoleLink records in validation_pipeline where login_streak_vapi >= threshold."""
        return [r for r in self._usr_vapi_role_l_registry.values() if r.login_streak_vapi >= min_login_streak]

    def export_role_link_snapshot_vapi(self) -> str:
        """Serialize RoleLink validation_pipeline registry state as JSON snapshot."""
        usr_vapi_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_vapi_stage,
                "login_streak": r.login_streak_vapi,
                "score": r.compute_role_link_score_vapi(),
            }
            for r in self._usr_vapi_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "validation_pipeline", "entity": "RoleLink", "rows": usr_vapi_role_l_rows}, indent=2)

@dataclass
class UsersValidationPipelineDeactivateLogRecord:
    """Business Invariant Validator record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_vapi_stage: str = "ACTIVE"
    failed_cnt_vapi: float = 22.1
    usr_vapi_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "vapi", "deactivate_log"])
    usr_vapi_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_vapi(self, weight: float = 1.47) -> float:
        """Evaluate vapi weighted failed_cnt score for DeactivateLog."""
        usr_vapi_deacti_raw = (self.failed_cnt_vapi * weight) + 4.1
        usr_vapi_deacti_clamped = max(18.0, min(132.0, usr_vapi_deacti_raw))
        return round(usr_vapi_deacti_clamped, 4)

    def validate_deactivate_log_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog validation_pipeline invariants and failed_cnt bounds [18.0, 132.0]."""
        usr_vapi_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_vapi_deacti_issues.append("USR-vapi-06: missing deactivate_log_id")
        if self.failed_cnt_vapi < 18.0 or self.failed_cnt_vapi > 132.0:
            usr_vapi_deacti_issues.append(f"USR-vapi-06: failed_cnt={self.failed_cnt_vapi} outside [18.0, 132.0]")
        if self.users_vapi_stage not in USR_VALIDATION_PIPELINE_STATES:
            usr_vapi_deacti_issues.append(f"USR-vapi-06: invalid stage {self.users_vapi_stage}")
        return len(usr_vapi_deacti_issues) == 0, usr_vapi_deacti_issues


class UsersValidationPipelineDeactivateLogProcessor:
    """Business Invariant Validator processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 132
    USR_DEACTIVATE_LOG_FACTOR = 1.47

    def __init__(self):
        self._usr_vapi_deacti_registry: Dict[str, UsersValidationPipelineDeactivateLogRecord] = {}
        self._usr_vapi_deacti_audit: List[str] = []

    def upsert_deactivate_log_vapi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersValidationPipelineDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in validation_pipeline."""
        usr_vapi_deacti_rec = UsersValidationPipelineDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_vapi_stage=stage,
            failed_cnt_vapi=float(value),
        )
        self._usr_vapi_deacti_registry[rec_id] = usr_vapi_deacti_rec
        self._usr_vapi_deacti_audit.append(f"USR:vapi:DeactivateLog:{rec_id}={value:.2f}")
        return usr_vapi_deacti_rec

    def entropy_deactivate_log_buckets(self, usr_vapi_deacti_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DeactivateLog."""
        if not usr_vapi_deacti_points:
            return {"entity": "DeactivateLog", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        usr_vapi_deacti_lo, usr_vapi_deacti_hi = min(usr_vapi_deacti_points), max(usr_vapi_deacti_points)
        usr_vapi_deacti_span = (usr_vapi_deacti_hi - usr_vapi_deacti_lo) or 1.0
        usr_vapi_deacti_hist = [0] * bins
        for usr_vapi_deacti_p in usr_vapi_deacti_points:
            usr_vapi_deacti_bi = min(bins - 1, int(((usr_vapi_deacti_p - usr_vapi_deacti_lo) / usr_vapi_deacti_span) * bins))
            usr_vapi_deacti_hist[usr_vapi_deacti_bi] += 1
        usr_vapi_deacti_tot = float(len(usr_vapi_deacti_points))
        usr_vapi_deacti_ent = -sum((c / usr_vapi_deacti_tot) * math.log2(c / usr_vapi_deacti_tot) for c in usr_vapi_deacti_hist if c > 0)
        return {
            "entity": "DeactivateLog",
            "bins": usr_vapi_deacti_hist,
            "entropy": round(usr_vapi_deacti_ent, 4),
        }

    def filter_deactivate_log_above_vapi(self, min_failed_cnt: float = 35.5) -> List[UsersValidationPipelineDeactivateLogRecord]:
        """Return DeactivateLog records in validation_pipeline where failed_cnt_vapi >= threshold."""
        return [r for r in self._usr_vapi_deacti_registry.values() if r.failed_cnt_vapi >= min_failed_cnt]

    def export_deactivate_log_snapshot_vapi(self) -> str:
        """Serialize DeactivateLog validation_pipeline registry state as JSON snapshot."""
        usr_vapi_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_vapi_stage,
                "failed_cnt": r.failed_cnt_vapi,
                "score": r.compute_deactivate_log_score_vapi(),
            }
            for r in self._usr_vapi_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "validation_pipeline", "entity": "DeactivateLog", "rows": usr_vapi_deacti_rows}, indent=2)
