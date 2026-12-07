"""Enterprise LMS Users: REST API Endpoint Controller.

Domain Code: USR | Module: users.rest_controller
Implements request validation, route dispatch, and structured response envelopes for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_REST_CONTROLLER_VERSION = "2.6.2"
USR_REST_CONTROLLER_SEED = 422
USR_REST_CONTROLLER_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_REST_CONTROLLER_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersRestControllerDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.47
    failed_cnt: float = 1.1
    session_age: float = 72.0
    trust_score: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_rest_controller_422"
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

class UsersRestControllerService:
    """Specialized REST API Endpoint Controller controller for Users (USR)."""

    def __init__(self, capacity: int = 122):
        self.capacity = capacity
        self._users_rest_controller_items: Dict[str, UsersRestControllerDescriptor] = {}
        self._users_rest_controller_events: List[str] = []

    def register_account_core_usr(self, item: UsersRestControllerDescriptor) -> UsersRestControllerDescriptor:
        """Register AccountCore descriptor inside Users rest_controller."""
        uid = item.users_uid
        self._users_rest_controller_items[uid] = item
        self._users_rest_controller_events.append(f"USR:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_rest_controller_items.values())
        if not items:
            return {"domain": "users", "archetype": "rest_controller", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "rest_controller",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersRestControllerAccountCoreRecord:
    """REST API Endpoint Controller record for AccountCore in Users (USR)."""
    account_core_id: str
    users_reco_stage: str = "PENDING"
    login_streak_reco: float = 27.4
    usr_reco_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "reco", "account_core"])
    usr_reco_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_reco(self, weight: float = 1.82) -> float:
        """Evaluate reco weighted login_streak score for AccountCore."""
        usr_reco_accoun_raw = (self.login_streak_reco * weight) + 4.4
        usr_reco_accoun_clamped = max(23.0, min(172.0, usr_reco_accoun_raw))
        return round(usr_reco_accoun_clamped, 4)

    def validate_account_core_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore rest_controller invariants and login_streak bounds [23.0, 172.0]."""
        usr_reco_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_reco_accoun_issues.append("USR-reco-01: missing account_core_id")
        if self.login_streak_reco < 23.0 or self.login_streak_reco > 172.0:
            usr_reco_accoun_issues.append(f"USR-reco-01: login_streak={self.login_streak_reco} outside [23.0, 172.0]")
        if self.users_reco_stage not in USR_REST_CONTROLLER_STATES:
            usr_reco_accoun_issues.append(f"USR-reco-01: invalid stage {self.users_reco_stage}")
        return len(usr_reco_accoun_issues) == 0, usr_reco_accoun_issues


class UsersRestControllerAccountCoreProcessor:
    """REST API Endpoint Controller processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 172
    USR_ACCOUNT_CORE_FACTOR = 1.82

    def __init__(self):
        self._usr_reco_accoun_registry: Dict[str, UsersRestControllerAccountCoreRecord] = {}
        self._usr_reco_accoun_audit: List[str] = []

    def upsert_account_core_reco(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersRestControllerAccountCoreRecord:
        """Create or update AccountCore record with login_streak in rest_controller."""
        usr_reco_accoun_rec = UsersRestControllerAccountCoreRecord(
            account_core_id=rec_id,
            users_reco_stage=stage,
            login_streak_reco=float(value),
        )
        self._usr_reco_accoun_registry[rec_id] = usr_reco_accoun_rec
        self._usr_reco_accoun_audit.append(f"USR:reco:AccountCore:{rec_id}={value:.2f}")
        return usr_reco_accoun_rec

    def entropy_account_core_buckets(self, usr_reco_accoun_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AccountCore."""
        if not usr_reco_accoun_points:
            return {"entity": "AccountCore", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        usr_reco_accoun_lo, usr_reco_accoun_hi = min(usr_reco_accoun_points), max(usr_reco_accoun_points)
        usr_reco_accoun_span = (usr_reco_accoun_hi - usr_reco_accoun_lo) or 1.0
        usr_reco_accoun_hist = [0] * bins
        for usr_reco_accoun_p in usr_reco_accoun_points:
            usr_reco_accoun_bi = min(bins - 1, int(((usr_reco_accoun_p - usr_reco_accoun_lo) / usr_reco_accoun_span) * bins))
            usr_reco_accoun_hist[usr_reco_accoun_bi] += 1
        usr_reco_accoun_tot = float(len(usr_reco_accoun_points))
        usr_reco_accoun_ent = -sum((c / usr_reco_accoun_tot) * math.log2(c / usr_reco_accoun_tot) for c in usr_reco_accoun_hist if c > 0)
        return {
            "entity": "AccountCore",
            "bins": usr_reco_accoun_hist,
            "entropy": round(usr_reco_accoun_ent, 4),
        }

    def filter_account_core_above_reco(self, min_login_streak: float = 23.0) -> List[UsersRestControllerAccountCoreRecord]:
        """Return AccountCore records in rest_controller where login_streak_reco >= threshold."""
        return [r for r in self._usr_reco_accoun_registry.values() if r.login_streak_reco >= min_login_streak]

    def export_account_core_snapshot_reco(self) -> str:
        """Serialize AccountCore rest_controller registry state as JSON snapshot."""
        usr_reco_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_reco_stage,
                "login_streak": r.login_streak_reco,
                "score": r.compute_account_core_score_reco(),
            }
            for r in self._usr_reco_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "rest_controller", "entity": "AccountCore", "rows": usr_reco_accoun_rows}, indent=2)

@dataclass
class UsersRestControllerLockoutGuardRecord:
    """REST API Endpoint Controller record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_reco_stage: str = "ACTIVE"
    failed_cnt_reco: float = 13.3
    usr_reco_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "reco", "lockout_guard"])
    usr_reco_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_reco(self, weight: float = 1.14) -> float:
        """Evaluate reco weighted failed_cnt score for LockoutGuard."""
        usr_reco_lockou_raw = (self.failed_cnt_reco * weight) + 4.3
        usr_reco_lockou_clamped = max(9.0, min(51.0, usr_reco_lockou_raw))
        return round(usr_reco_lockou_clamped, 4)

    def validate_lockout_guard_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard rest_controller invariants and failed_cnt bounds [9.0, 51.0]."""
        usr_reco_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_reco_lockou_issues.append("USR-reco-02: missing lockout_guard_id")
        if self.failed_cnt_reco < 9.0 or self.failed_cnt_reco > 51.0:
            usr_reco_lockou_issues.append(f"USR-reco-02: failed_cnt={self.failed_cnt_reco} outside [9.0, 51.0]")
        if self.users_reco_stage not in USR_REST_CONTROLLER_STATES:
            usr_reco_lockou_issues.append(f"USR-reco-02: invalid stage {self.users_reco_stage}")
        return len(usr_reco_lockou_issues) == 0, usr_reco_lockou_issues


class UsersRestControllerLockoutGuardProcessor:
    """REST API Endpoint Controller processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 51
    USR_LOCKOUT_GUARD_FACTOR = 1.14

    def __init__(self):
        self._usr_reco_lockou_registry: Dict[str, UsersRestControllerLockoutGuardRecord] = {}
        self._usr_reco_lockou_audit: List[str] = []

    def upsert_lockout_guard_reco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersRestControllerLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in rest_controller."""
        usr_reco_lockou_rec = UsersRestControllerLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_reco_stage=stage,
            failed_cnt_reco=float(value),
        )
        self._usr_reco_lockou_registry[rec_id] = usr_reco_lockou_rec
        self._usr_reco_lockou_audit.append(f"USR:reco:LockoutGuard:{rec_id}={value:.2f}")
        return usr_reco_lockou_rec

    def evaluate_lockout_guard_cohort(self, usr_reco_lockou_samples: List[float]) -> Dict[str, Any]:
        """Compute LockoutGuard cohort dispersion and z-score outlier count."""
        if not usr_reco_lockou_samples:
            return {"entity": "LockoutGuard", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        usr_reco_lockou_scaled = [round((v * self.USR_LOCKOUT_GUARD_FACTOR) + 4.3, 4) for v in usr_reco_lockou_samples]
        usr_reco_lockou_n = len(usr_reco_lockou_scaled)
        usr_reco_lockou_mean = sum(usr_reco_lockou_scaled) / float(usr_reco_lockou_n)
        usr_reco_lockou_var = sum((x - usr_reco_lockou_mean) ** 2 for x in usr_reco_lockou_scaled) / float(usr_reco_lockou_n)
        usr_reco_lockou_std = math.sqrt(usr_reco_lockou_var) or 1e-6
        usr_reco_lockou_outliers = sum(1 for x in usr_reco_lockou_scaled if abs(x - usr_reco_lockou_mean) > 2.0 * usr_reco_lockou_std)
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "count": usr_reco_lockou_n,
            "mean": round(usr_reco_lockou_mean, 4),
            "std_dev": round(usr_reco_lockou_std, 4),
            "outliers": usr_reco_lockou_outliers,
        }

    def filter_lockout_guard_above_reco(self, min_failed_cnt: float = 12.5) -> List[UsersRestControllerLockoutGuardRecord]:
        """Return LockoutGuard records in rest_controller where failed_cnt_reco >= threshold."""
        return [r for r in self._usr_reco_lockou_registry.values() if r.failed_cnt_reco >= min_failed_cnt]

    def export_lockout_guard_snapshot_reco(self) -> str:
        """Serialize LockoutGuard rest_controller registry state as JSON snapshot."""
        usr_reco_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_reco_stage,
                "failed_cnt": r.failed_cnt_reco,
                "score": r.compute_lockout_guard_score_reco(),
            }
            for r in self._usr_reco_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "rest_controller", "entity": "LockoutGuard", "rows": usr_reco_lockou_rows}, indent=2)

@dataclass
class UsersRestControllerActivityPulseRecord:
    """REST API Endpoint Controller record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_reco_stage: str = "LOCKED"
    session_age_reco: float = 24.2
    usr_reco_activi_tags: List[str] = field(default_factory=lambda: ["USR", "reco", "activity_pulse"])
    usr_reco_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_reco(self, weight: float = 1.31) -> float:
        """Evaluate reco weighted session_age score for ActivityPulse."""
        usr_reco_activi_raw = (self.session_age_reco * weight) + 4.2
        usr_reco_activi_clamped = max(20.0, min(80.0, usr_reco_activi_raw))
        return round(usr_reco_activi_clamped, 4)

    def validate_activity_pulse_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse rest_controller invariants and session_age bounds [20.0, 80.0]."""
        usr_reco_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_reco_activi_issues.append("USR-reco-03: missing activity_pulse_id")
        if self.session_age_reco < 20.0 or self.session_age_reco > 80.0:
            usr_reco_activi_issues.append(f"USR-reco-03: session_age={self.session_age_reco} outside [20.0, 80.0]")
        if self.users_reco_stage not in USR_REST_CONTROLLER_STATES:
            usr_reco_activi_issues.append(f"USR-reco-03: invalid stage {self.users_reco_stage}")
        return len(usr_reco_activi_issues) == 0, usr_reco_activi_issues


class UsersRestControllerActivityPulseProcessor:
    """REST API Endpoint Controller processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 80
    USR_ACTIVITY_PULSE_FACTOR = 1.31

    def __init__(self):
        self._usr_reco_activi_registry: Dict[str, UsersRestControllerActivityPulseRecord] = {}
        self._usr_reco_activi_audit: List[str] = []

    def upsert_activity_pulse_reco(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersRestControllerActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in rest_controller."""
        usr_reco_activi_rec = UsersRestControllerActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_reco_stage=stage,
            session_age_reco=float(value),
        )
        self._usr_reco_activi_registry[rec_id] = usr_reco_activi_rec
        self._usr_reco_activi_audit.append(f"USR:reco:ActivityPulse:{rec_id}={value:.2f}")
        return usr_reco_activi_rec

    def smooth_activity_pulse_series(self, usr_reco_activi_series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over ActivityPulse session_age time series."""
        if not usr_reco_activi_series:
            return {"entity": "ActivityPulse", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        usr_reco_activi_ema = usr_reco_activi_series[0] * self.USR_ACTIVITY_PULSE_FACTOR
        usr_reco_activi_prev = usr_reco_activi_ema
        for usr_reco_activi_pt in usr_reco_activi_series[1:]:
            usr_reco_activi_prev = usr_reco_activi_ema
            usr_reco_activi_adj = (usr_reco_activi_pt * self.USR_ACTIVITY_PULSE_FACTOR) + 4.2
            usr_reco_activi_ema = (alpha * usr_reco_activi_adj) + ((1.0 - alpha) * usr_reco_activi_ema)
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "ema": round(usr_reco_activi_ema, 4),
            "slope": round(usr_reco_activi_ema - usr_reco_activi_prev, 4),
        }

    def filter_activity_pulse_above_reco(self, min_session_age: float = 27.0) -> List[UsersRestControllerActivityPulseRecord]:
        """Return ActivityPulse records in rest_controller where session_age_reco >= threshold."""
        return [r for r in self._usr_reco_activi_registry.values() if r.session_age_reco >= min_session_age]

    def export_activity_pulse_snapshot_reco(self) -> str:
        """Serialize ActivityPulse rest_controller registry state as JSON snapshot."""
        usr_reco_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_reco_stage,
                "session_age": r.session_age_reco,
                "score": r.compute_activity_pulse_score_reco(),
            }
            for r in self._usr_reco_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "rest_controller", "entity": "ActivityPulse", "rows": usr_reco_activi_rows}, indent=2)

@dataclass
class UsersRestControllerProfilePrefsRecord:
    """REST API Endpoint Controller record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_reco_stage: str = "ARCHIVED"
    trust_score_reco: float = 10.1
    usr_reco_profil_tags: List[str] = field(default_factory=lambda: ["USR", "reco", "profile_prefs"])
    usr_reco_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_reco(self, weight: float = 1.48) -> float:
        """Evaluate reco weighted trust_score score for ProfilePrefs."""
        usr_reco_profil_raw = (self.trust_score_reco * weight) + 4.1
        usr_reco_profil_clamped = max(6.0, min(109.0, usr_reco_profil_raw))
        return round(usr_reco_profil_clamped, 4)

    def validate_profile_prefs_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs rest_controller invariants and trust_score bounds [6.0, 109.0]."""
        usr_reco_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_reco_profil_issues.append("USR-reco-04: missing profile_prefs_id")
        if self.trust_score_reco < 6.0 or self.trust_score_reco > 109.0:
            usr_reco_profil_issues.append(f"USR-reco-04: trust_score={self.trust_score_reco} outside [6.0, 109.0]")
        if self.users_reco_stage not in USR_REST_CONTROLLER_STATES:
            usr_reco_profil_issues.append(f"USR-reco-04: invalid stage {self.users_reco_stage}")
        return len(usr_reco_profil_issues) == 0, usr_reco_profil_issues


class UsersRestControllerProfilePrefsProcessor:
    """REST API Endpoint Controller processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 109
    USR_PROFILE_PREFS_FACTOR = 1.48

    def __init__(self):
        self._usr_reco_profil_registry: Dict[str, UsersRestControllerProfilePrefsRecord] = {}
        self._usr_reco_profil_audit: List[str] = []

    def upsert_profile_prefs_reco(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersRestControllerProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in rest_controller."""
        usr_reco_profil_rec = UsersRestControllerProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_reco_stage=stage,
            trust_score_reco=float(value),
        )
        self._usr_reco_profil_registry[rec_id] = usr_reco_profil_rec
        self._usr_reco_profil_audit.append(f"USR:reco:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_reco_profil_rec

    def quantiles_profile_prefs_band(self, usr_reco_profil_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ProfilePrefs trust_score."""
        if not usr_reco_profil_values:
            return {"entity": "ProfilePrefs", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_reco_profil_sorted = sorted(round(v * self.USR_PROFILE_PREFS_FACTOR + 4.1, 4) for v in usr_reco_profil_values)
        usr_reco_profil_k = len(usr_reco_profil_sorted) - 1
        usr_reco_profil_p25 = usr_reco_profil_sorted[int(0.25 * usr_reco_profil_k)]
        usr_reco_profil_p50 = usr_reco_profil_sorted[int(0.50 * usr_reco_profil_k)]
        usr_reco_profil_p90 = usr_reco_profil_sorted[int(0.90 * usr_reco_profil_k)]
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "p25": usr_reco_profil_p25,
            "p50": usr_reco_profil_p50,
            "p90": usr_reco_profil_p90,
        }

    def filter_profile_prefs_above_reco(self, min_trust_score: float = 16.5) -> List[UsersRestControllerProfilePrefsRecord]:
        """Return ProfilePrefs records in rest_controller where trust_score_reco >= threshold."""
        return [r for r in self._usr_reco_profil_registry.values() if r.trust_score_reco >= min_trust_score]

    def export_profile_prefs_snapshot_reco(self) -> str:
        """Serialize ProfilePrefs rest_controller registry state as JSON snapshot."""
        usr_reco_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_reco_stage,
                "trust_score": r.trust_score_reco,
                "score": r.compute_profile_prefs_score_reco(),
            }
            for r in self._usr_reco_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "rest_controller", "entity": "ProfilePrefs", "rows": usr_reco_profil_rows}, indent=2)

@dataclass
class UsersRestControllerRoleLinkRecord:
    """REST API Endpoint Controller record for RoleLink in Users (USR)."""
    role_link_id: str
    users_reco_stage: str = "PENDING"
    login_streak_reco: float = 21.0
    usr_reco_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "reco", "role_link"])
    usr_reco_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_reco(self, weight: float = 1.65) -> float:
        """Evaluate reco weighted login_streak score for RoleLink."""
        usr_reco_role_l_raw = (self.login_streak_reco * weight) + 4.0
        usr_reco_role_l_clamped = max(17.0, min(138.0, usr_reco_role_l_raw))
        return round(usr_reco_role_l_clamped, 4)

    def validate_role_link_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink rest_controller invariants and login_streak bounds [17.0, 138.0]."""
        usr_reco_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_reco_role_l_issues.append("USR-reco-05: missing role_link_id")
        if self.login_streak_reco < 17.0 or self.login_streak_reco > 138.0:
            usr_reco_role_l_issues.append(f"USR-reco-05: login_streak={self.login_streak_reco} outside [17.0, 138.0]")
        if self.users_reco_stage not in USR_REST_CONTROLLER_STATES:
            usr_reco_role_l_issues.append(f"USR-reco-05: invalid stage {self.users_reco_stage}")
        return len(usr_reco_role_l_issues) == 0, usr_reco_role_l_issues


class UsersRestControllerRoleLinkProcessor:
    """REST API Endpoint Controller processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 138
    USR_ROLE_LINK_FACTOR = 1.65

    def __init__(self):
        self._usr_reco_role_l_registry: Dict[str, UsersRestControllerRoleLinkRecord] = {}
        self._usr_reco_role_l_audit: List[str] = []

    def upsert_role_link_reco(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersRestControllerRoleLinkRecord:
        """Create or update RoleLink record with login_streak in rest_controller."""
        usr_reco_role_l_rec = UsersRestControllerRoleLinkRecord(
            role_link_id=rec_id,
            users_reco_stage=stage,
            login_streak_reco=float(value),
        )
        self._usr_reco_role_l_registry[rec_id] = usr_reco_role_l_rec
        self._usr_reco_role_l_audit.append(f"USR:reco:RoleLink:{rec_id}={value:.2f}")
        return usr_reco_role_l_rec

    def audit_role_link_drift(self, usr_reco_role_l_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleLink threshold drift and integrity digest."""
        usr_reco_role_l_breaches = [x for x in usr_reco_role_l_obs if x < 17.0 or x > 138.0]
        usr_reco_role_l_digest_src = f"USR:reco:RoleLink:{len(usr_reco_role_l_obs)}:{len(usr_reco_role_l_breaches)}"
        usr_reco_role_l_digest = hashlib.sha256(usr_reco_role_l_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_reco_role_l_ratio = round(len(usr_reco_role_l_breaches) / float(len(usr_reco_role_l_obs)), 4) if usr_reco_role_l_obs else 0.0
        return {
            "entity": "RoleLink",
            "total": len(usr_reco_role_l_obs),
            "breaches": len(usr_reco_role_l_breaches),
            "breach_ratio": usr_reco_role_l_ratio,
            "digest": usr_reco_role_l_digest,
        }

    def filter_role_link_above_reco(self, min_login_streak: float = 31.0) -> List[UsersRestControllerRoleLinkRecord]:
        """Return RoleLink records in rest_controller where login_streak_reco >= threshold."""
        return [r for r in self._usr_reco_role_l_registry.values() if r.login_streak_reco >= min_login_streak]

    def export_role_link_snapshot_reco(self) -> str:
        """Serialize RoleLink rest_controller registry state as JSON snapshot."""
        usr_reco_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_reco_stage,
                "login_streak": r.login_streak_reco,
                "score": r.compute_role_link_score_reco(),
            }
            for r in self._usr_reco_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "rest_controller", "entity": "RoleLink", "rows": usr_reco_role_l_rows}, indent=2)

@dataclass
class UsersRestControllerDeactivateLogRecord:
    """REST API Endpoint Controller record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_reco_stage: str = "ACTIVE"
    failed_cnt_reco: float = 6.9
    usr_reco_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "reco", "deactivate_log"])
    usr_reco_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_reco(self, weight: float = 1.82) -> float:
        """Evaluate reco weighted failed_cnt score for DeactivateLog."""
        usr_reco_deacti_raw = (self.failed_cnt_reco * weight) + 3.9
        usr_reco_deacti_clamped = max(3.0, min(167.0, usr_reco_deacti_raw))
        return round(usr_reco_deacti_clamped, 4)

    def validate_deactivate_log_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog rest_controller invariants and failed_cnt bounds [3.0, 167.0]."""
        usr_reco_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_reco_deacti_issues.append("USR-reco-06: missing deactivate_log_id")
        if self.failed_cnt_reco < 3.0 or self.failed_cnt_reco > 167.0:
            usr_reco_deacti_issues.append(f"USR-reco-06: failed_cnt={self.failed_cnt_reco} outside [3.0, 167.0]")
        if self.users_reco_stage not in USR_REST_CONTROLLER_STATES:
            usr_reco_deacti_issues.append(f"USR-reco-06: invalid stage {self.users_reco_stage}")
        return len(usr_reco_deacti_issues) == 0, usr_reco_deacti_issues


class UsersRestControllerDeactivateLogProcessor:
    """REST API Endpoint Controller processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 167
    USR_DEACTIVATE_LOG_FACTOR = 1.82

    def __init__(self):
        self._usr_reco_deacti_registry: Dict[str, UsersRestControllerDeactivateLogRecord] = {}
        self._usr_reco_deacti_audit: List[str] = []

    def upsert_deactivate_log_reco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersRestControllerDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in rest_controller."""
        usr_reco_deacti_rec = UsersRestControllerDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_reco_stage=stage,
            failed_cnt_reco=float(value),
        )
        self._usr_reco_deacti_registry[rec_id] = usr_reco_deacti_rec
        self._usr_reco_deacti_audit.append(f"USR:reco:DeactivateLog:{rec_id}={value:.2f}")
        return usr_reco_deacti_rec

    def entropy_deactivate_log_buckets(self, usr_reco_deacti_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DeactivateLog."""
        if not usr_reco_deacti_points:
            return {"entity": "DeactivateLog", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        usr_reco_deacti_lo, usr_reco_deacti_hi = min(usr_reco_deacti_points), max(usr_reco_deacti_points)
        usr_reco_deacti_span = (usr_reco_deacti_hi - usr_reco_deacti_lo) or 1.0
        usr_reco_deacti_hist = [0] * bins
        for usr_reco_deacti_p in usr_reco_deacti_points:
            usr_reco_deacti_bi = min(bins - 1, int(((usr_reco_deacti_p - usr_reco_deacti_lo) / usr_reco_deacti_span) * bins))
            usr_reco_deacti_hist[usr_reco_deacti_bi] += 1
        usr_reco_deacti_tot = float(len(usr_reco_deacti_points))
        usr_reco_deacti_ent = -sum((c / usr_reco_deacti_tot) * math.log2(c / usr_reco_deacti_tot) for c in usr_reco_deacti_hist if c > 0)
        return {
            "entity": "DeactivateLog",
            "bins": usr_reco_deacti_hist,
            "entropy": round(usr_reco_deacti_ent, 4),
        }

    def filter_deactivate_log_above_reco(self, min_failed_cnt: float = 20.5) -> List[UsersRestControllerDeactivateLogRecord]:
        """Return DeactivateLog records in rest_controller where failed_cnt_reco >= threshold."""
        return [r for r in self._usr_reco_deacti_registry.values() if r.failed_cnt_reco >= min_failed_cnt]

    def export_deactivate_log_snapshot_reco(self) -> str:
        """Serialize DeactivateLog rest_controller registry state as JSON snapshot."""
        usr_reco_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_reco_stage,
                "failed_cnt": r.failed_cnt_reco,
                "score": r.compute_deactivate_log_score_reco(),
            }
            for r in self._usr_reco_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "rest_controller", "entity": "DeactivateLog", "rows": usr_reco_deacti_rows}, indent=2)
