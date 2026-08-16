"""Enterprise LMS Users: Institutional Policy Evaluator.

Domain Code: USR | Module: users.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_POLICY_EVALUATOR_VERSION = "2.6.6"
USR_POLICY_EVALUATOR_SEED = 436
USR_POLICY_EVALUATOR_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_POLICY_EVALUATOR_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersPolicyEvaluatorDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.61
    failed_cnt: float = 1.8
    session_age: float = 86.0
    trust_score: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_policy_evaluator_436"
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

class UsersPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Users (USR)."""

    def __init__(self, capacity: int = 136):
        self.capacity = capacity
        self._users_policy_evaluator_items: Dict[str, UsersPolicyEvaluatorDescriptor] = {}
        self._users_policy_evaluator_events: List[str] = []

    def register_account_core_usr(self, item: UsersPolicyEvaluatorDescriptor) -> UsersPolicyEvaluatorDescriptor:
        """Register AccountCore descriptor inside Users policy_evaluator."""
        uid = item.users_uid
        self._users_policy_evaluator_items[uid] = item
        self._users_policy_evaluator_events.append(f"USR:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_policy_evaluator_items.values())
        if not items:
            return {"domain": "users", "archetype": "policy_evaluator", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "policy_evaluator",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersPolicyEvaluatorAccountCoreRecord:
    """Institutional Policy Evaluator record for AccountCore in Users (USR)."""
    account_core_id: str
    users_poev_stage: str = "PENDING"
    login_streak_poev: float = 15.9
    usr_poev_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "poev", "account_core"])
    usr_poev_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_poev(self, weight: float = 1.11) -> float:
        """Evaluate poev weighted login_streak score for AccountCore."""
        usr_poev_accoun_raw = (self.login_streak_poev * weight) + 3.9
        usr_poev_accoun_clamped = max(12.0, min(186.0, usr_poev_accoun_raw))
        return round(usr_poev_accoun_clamped, 4)

    def validate_account_core_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore policy_evaluator invariants and login_streak bounds [12.0, 186.0]."""
        usr_poev_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_poev_accoun_issues.append("USR-poev-01: missing account_core_id")
        if self.login_streak_poev < 12.0 or self.login_streak_poev > 186.0:
            usr_poev_accoun_issues.append(f"USR-poev-01: login_streak={self.login_streak_poev} outside [12.0, 186.0]")
        if self.users_poev_stage not in USR_POLICY_EVALUATOR_STATES:
            usr_poev_accoun_issues.append(f"USR-poev-01: invalid stage {self.users_poev_stage}")
        return len(usr_poev_accoun_issues) == 0, usr_poev_accoun_issues


class UsersPolicyEvaluatorAccountCoreProcessor:
    """Institutional Policy Evaluator processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 186
    USR_ACCOUNT_CORE_FACTOR = 1.11

    def __init__(self):
        self._usr_poev_accoun_registry: Dict[str, UsersPolicyEvaluatorAccountCoreRecord] = {}
        self._usr_poev_accoun_audit: List[str] = []

    def upsert_account_core_poev(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersPolicyEvaluatorAccountCoreRecord:
        """Create or update AccountCore record with login_streak in policy_evaluator."""
        usr_poev_accoun_rec = UsersPolicyEvaluatorAccountCoreRecord(
            account_core_id=rec_id,
            users_poev_stage=stage,
            login_streak_poev=float(value),
        )
        self._usr_poev_accoun_registry[rec_id] = usr_poev_accoun_rec
        self._usr_poev_accoun_audit.append(f"USR:poev:AccountCore:{rec_id}={value:.2f}")
        return usr_poev_accoun_rec

    def smooth_account_core_series(self, usr_poev_accoun_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over AccountCore login_streak time series."""
        if not usr_poev_accoun_series:
            return {"entity": "AccountCore", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        usr_poev_accoun_ema = usr_poev_accoun_series[0] * self.USR_ACCOUNT_CORE_FACTOR
        usr_poev_accoun_prev = usr_poev_accoun_ema
        for usr_poev_accoun_pt in usr_poev_accoun_series[1:]:
            usr_poev_accoun_prev = usr_poev_accoun_ema
            usr_poev_accoun_adj = (usr_poev_accoun_pt * self.USR_ACCOUNT_CORE_FACTOR) + 3.9
            usr_poev_accoun_ema = (alpha * usr_poev_accoun_adj) + ((1.0 - alpha) * usr_poev_accoun_ema)
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "ema": round(usr_poev_accoun_ema, 4),
            "slope": round(usr_poev_accoun_ema - usr_poev_accoun_prev, 4),
        }

    def filter_account_core_above_poev(self, min_login_streak: float = 12.0) -> List[UsersPolicyEvaluatorAccountCoreRecord]:
        """Return AccountCore records in policy_evaluator where login_streak_poev >= threshold."""
        return [r for r in self._usr_poev_accoun_registry.values() if r.login_streak_poev >= min_login_streak]

    def export_account_core_snapshot_poev(self) -> str:
        """Serialize AccountCore policy_evaluator registry state as JSON snapshot."""
        usr_poev_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_poev_stage,
                "login_streak": r.login_streak_poev,
                "score": r.compute_account_core_score_poev(),
            }
            for r in self._usr_poev_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "policy_evaluator", "entity": "AccountCore", "rows": usr_poev_accoun_rows}, indent=2)

@dataclass
class UsersPolicyEvaluatorLockoutGuardRecord:
    """Institutional Policy Evaluator record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_poev_stage: str = "ACTIVE"
    failed_cnt_poev: float = 23.5
    usr_poev_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "poev", "lockout_guard"])
    usr_poev_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_poev(self, weight: float = 1.28) -> float:
        """Evaluate poev weighted failed_cnt score for LockoutGuard."""
        usr_poev_lockou_raw = (self.failed_cnt_poev * weight) + 0.5
        usr_poev_lockou_clamped = max(23.0, min(65.0, usr_poev_lockou_raw))
        return round(usr_poev_lockou_clamped, 4)

    def validate_lockout_guard_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard policy_evaluator invariants and failed_cnt bounds [23.0, 65.0]."""
        usr_poev_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_poev_lockou_issues.append("USR-poev-02: missing lockout_guard_id")
        if self.failed_cnt_poev < 23.0 or self.failed_cnt_poev > 65.0:
            usr_poev_lockou_issues.append(f"USR-poev-02: failed_cnt={self.failed_cnt_poev} outside [23.0, 65.0]")
        if self.users_poev_stage not in USR_POLICY_EVALUATOR_STATES:
            usr_poev_lockou_issues.append(f"USR-poev-02: invalid stage {self.users_poev_stage}")
        return len(usr_poev_lockou_issues) == 0, usr_poev_lockou_issues


class UsersPolicyEvaluatorLockoutGuardProcessor:
    """Institutional Policy Evaluator processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 65
    USR_LOCKOUT_GUARD_FACTOR = 1.28

    def __init__(self):
        self._usr_poev_lockou_registry: Dict[str, UsersPolicyEvaluatorLockoutGuardRecord] = {}
        self._usr_poev_lockou_audit: List[str] = []

    def upsert_lockout_guard_poev(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersPolicyEvaluatorLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in policy_evaluator."""
        usr_poev_lockou_rec = UsersPolicyEvaluatorLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_poev_stage=stage,
            failed_cnt_poev=float(value),
        )
        self._usr_poev_lockou_registry[rec_id] = usr_poev_lockou_rec
        self._usr_poev_lockou_audit.append(f"USR:poev:LockoutGuard:{rec_id}={value:.2f}")
        return usr_poev_lockou_rec

    def quantiles_lockout_guard_band(self, usr_poev_lockou_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LockoutGuard failed_cnt."""
        if not usr_poev_lockou_values:
            return {"entity": "LockoutGuard", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_poev_lockou_sorted = sorted(round(v * self.USR_LOCKOUT_GUARD_FACTOR + 0.5, 4) for v in usr_poev_lockou_values)
        usr_poev_lockou_k = len(usr_poev_lockou_sorted) - 1
        usr_poev_lockou_p25 = usr_poev_lockou_sorted[int(0.25 * usr_poev_lockou_k)]
        usr_poev_lockou_p50 = usr_poev_lockou_sorted[int(0.50 * usr_poev_lockou_k)]
        usr_poev_lockou_p90 = usr_poev_lockou_sorted[int(0.90 * usr_poev_lockou_k)]
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "p25": usr_poev_lockou_p25,
            "p50": usr_poev_lockou_p50,
            "p90": usr_poev_lockou_p90,
        }

    def filter_lockout_guard_above_poev(self, min_failed_cnt: float = 26.5) -> List[UsersPolicyEvaluatorLockoutGuardRecord]:
        """Return LockoutGuard records in policy_evaluator where failed_cnt_poev >= threshold."""
        return [r for r in self._usr_poev_lockou_registry.values() if r.failed_cnt_poev >= min_failed_cnt]

    def export_lockout_guard_snapshot_poev(self) -> str:
        """Serialize LockoutGuard policy_evaluator registry state as JSON snapshot."""
        usr_poev_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_poev_stage,
                "failed_cnt": r.failed_cnt_poev,
                "score": r.compute_lockout_guard_score_poev(),
            }
            for r in self._usr_poev_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "policy_evaluator", "entity": "LockoutGuard", "rows": usr_poev_lockou_rows}, indent=2)

@dataclass
class UsersPolicyEvaluatorActivityPulseRecord:
    """Institutional Policy Evaluator record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_poev_stage: str = "LOCKED"
    session_age_poev: float = 10.8
    usr_poev_activi_tags: List[str] = field(default_factory=lambda: ["USR", "poev", "activity_pulse"])
    usr_poev_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_poev(self, weight: float = 1.45) -> float:
        """Evaluate poev weighted session_age score for ActivityPulse."""
        usr_poev_activi_raw = (self.session_age_poev * weight) + 1.8
        usr_poev_activi_clamped = max(9.0, min(94.0, usr_poev_activi_raw))
        return round(usr_poev_activi_clamped, 4)

    def validate_activity_pulse_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse policy_evaluator invariants and session_age bounds [9.0, 94.0]."""
        usr_poev_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_poev_activi_issues.append("USR-poev-03: missing activity_pulse_id")
        if self.session_age_poev < 9.0 or self.session_age_poev > 94.0:
            usr_poev_activi_issues.append(f"USR-poev-03: session_age={self.session_age_poev} outside [9.0, 94.0]")
        if self.users_poev_stage not in USR_POLICY_EVALUATOR_STATES:
            usr_poev_activi_issues.append(f"USR-poev-03: invalid stage {self.users_poev_stage}")
        return len(usr_poev_activi_issues) == 0, usr_poev_activi_issues


class UsersPolicyEvaluatorActivityPulseProcessor:
    """Institutional Policy Evaluator processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 94
    USR_ACTIVITY_PULSE_FACTOR = 1.45

    def __init__(self):
        self._usr_poev_activi_registry: Dict[str, UsersPolicyEvaluatorActivityPulseRecord] = {}
        self._usr_poev_activi_audit: List[str] = []

    def upsert_activity_pulse_poev(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersPolicyEvaluatorActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in policy_evaluator."""
        usr_poev_activi_rec = UsersPolicyEvaluatorActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_poev_stage=stage,
            session_age_poev=float(value),
        )
        self._usr_poev_activi_registry[rec_id] = usr_poev_activi_rec
        self._usr_poev_activi_audit.append(f"USR:poev:ActivityPulse:{rec_id}={value:.2f}")
        return usr_poev_activi_rec

    def audit_activity_pulse_drift(self, usr_poev_activi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ActivityPulse threshold drift and integrity digest."""
        usr_poev_activi_breaches = [x for x in usr_poev_activi_obs if x < 9.0 or x > 94.0]
        usr_poev_activi_digest_src = f"USR:poev:ActivityPulse:{len(usr_poev_activi_obs)}:{len(usr_poev_activi_breaches)}"
        usr_poev_activi_digest = hashlib.sha256(usr_poev_activi_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_poev_activi_ratio = round(len(usr_poev_activi_breaches) / float(len(usr_poev_activi_obs)), 4) if usr_poev_activi_obs else 0.0
        return {
            "entity": "ActivityPulse",
            "total": len(usr_poev_activi_obs),
            "breaches": len(usr_poev_activi_breaches),
            "breach_ratio": usr_poev_activi_ratio,
            "digest": usr_poev_activi_digest,
        }

    def filter_activity_pulse_above_poev(self, min_session_age: float = 16.0) -> List[UsersPolicyEvaluatorActivityPulseRecord]:
        """Return ActivityPulse records in policy_evaluator where session_age_poev >= threshold."""
        return [r for r in self._usr_poev_activi_registry.values() if r.session_age_poev >= min_session_age]

    def export_activity_pulse_snapshot_poev(self) -> str:
        """Serialize ActivityPulse policy_evaluator registry state as JSON snapshot."""
        usr_poev_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_poev_stage,
                "session_age": r.session_age_poev,
                "score": r.compute_activity_pulse_score_poev(),
            }
            for r in self._usr_poev_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "policy_evaluator", "entity": "ActivityPulse", "rows": usr_poev_activi_rows}, indent=2)

@dataclass
class UsersPolicyEvaluatorProfilePrefsRecord:
    """Institutional Policy Evaluator record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_poev_stage: str = "ARCHIVED"
    trust_score_poev: float = 23.1
    usr_poev_profil_tags: List[str] = field(default_factory=lambda: ["USR", "poev", "profile_prefs"])
    usr_poev_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_poev(self, weight: float = 1.62) -> float:
        """Evaluate poev weighted trust_score score for ProfilePrefs."""
        usr_poev_profil_raw = (self.trust_score_poev * weight) + 3.1
        usr_poev_profil_clamped = max(20.0, min(123.0, usr_poev_profil_raw))
        return round(usr_poev_profil_clamped, 4)

    def validate_profile_prefs_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs policy_evaluator invariants and trust_score bounds [20.0, 123.0]."""
        usr_poev_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_poev_profil_issues.append("USR-poev-04: missing profile_prefs_id")
        if self.trust_score_poev < 20.0 or self.trust_score_poev > 123.0:
            usr_poev_profil_issues.append(f"USR-poev-04: trust_score={self.trust_score_poev} outside [20.0, 123.0]")
        if self.users_poev_stage not in USR_POLICY_EVALUATOR_STATES:
            usr_poev_profil_issues.append(f"USR-poev-04: invalid stage {self.users_poev_stage}")
        return len(usr_poev_profil_issues) == 0, usr_poev_profil_issues


class UsersPolicyEvaluatorProfilePrefsProcessor:
    """Institutional Policy Evaluator processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 123
    USR_PROFILE_PREFS_FACTOR = 1.62

    def __init__(self):
        self._usr_poev_profil_registry: Dict[str, UsersPolicyEvaluatorProfilePrefsRecord] = {}
        self._usr_poev_profil_audit: List[str] = []

    def upsert_profile_prefs_poev(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersPolicyEvaluatorProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in policy_evaluator."""
        usr_poev_profil_rec = UsersPolicyEvaluatorProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_poev_stage=stage,
            trust_score_poev=float(value),
        )
        self._usr_poev_profil_registry[rec_id] = usr_poev_profil_rec
        self._usr_poev_profil_audit.append(f"USR:poev:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_poev_profil_rec

    def entropy_profile_prefs_buckets(self, usr_poev_profil_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for ProfilePrefs."""
        if not usr_poev_profil_points:
            return {"entity": "ProfilePrefs", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        usr_poev_profil_lo, usr_poev_profil_hi = min(usr_poev_profil_points), max(usr_poev_profil_points)
        usr_poev_profil_span = (usr_poev_profil_hi - usr_poev_profil_lo) or 1.0
        usr_poev_profil_hist = [0] * bins
        for usr_poev_profil_p in usr_poev_profil_points:
            usr_poev_profil_bi = min(bins - 1, int(((usr_poev_profil_p - usr_poev_profil_lo) / usr_poev_profil_span) * bins))
            usr_poev_profil_hist[usr_poev_profil_bi] += 1
        usr_poev_profil_tot = float(len(usr_poev_profil_points))
        usr_poev_profil_ent = -sum((c / usr_poev_profil_tot) * math.log2(c / usr_poev_profil_tot) for c in usr_poev_profil_hist if c > 0)
        return {
            "entity": "ProfilePrefs",
            "bins": usr_poev_profil_hist,
            "entropy": round(usr_poev_profil_ent, 4),
        }

    def filter_profile_prefs_above_poev(self, min_trust_score: float = 30.5) -> List[UsersPolicyEvaluatorProfilePrefsRecord]:
        """Return ProfilePrefs records in policy_evaluator where trust_score_poev >= threshold."""
        return [r for r in self._usr_poev_profil_registry.values() if r.trust_score_poev >= min_trust_score]

    def export_profile_prefs_snapshot_poev(self) -> str:
        """Serialize ProfilePrefs policy_evaluator registry state as JSON snapshot."""
        usr_poev_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_poev_stage,
                "trust_score": r.trust_score_poev,
                "score": r.compute_profile_prefs_score_poev(),
            }
            for r in self._usr_poev_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "policy_evaluator", "entity": "ProfilePrefs", "rows": usr_poev_profil_rows}, indent=2)

@dataclass
class UsersPolicyEvaluatorRoleLinkRecord:
    """Institutional Policy Evaluator record for RoleLink in Users (USR)."""
    role_link_id: str
    users_poev_stage: str = "PENDING"
    login_streak_poev: float = 10.4
    usr_poev_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "poev", "role_link"])
    usr_poev_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_poev(self, weight: float = 1.79) -> float:
        """Evaluate poev weighted login_streak score for RoleLink."""
        usr_poev_role_l_raw = (self.login_streak_poev * weight) + 4.4
        usr_poev_role_l_clamped = max(6.0, min(152.0, usr_poev_role_l_raw))
        return round(usr_poev_role_l_clamped, 4)

    def validate_role_link_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink policy_evaluator invariants and login_streak bounds [6.0, 152.0]."""
        usr_poev_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_poev_role_l_issues.append("USR-poev-05: missing role_link_id")
        if self.login_streak_poev < 6.0 or self.login_streak_poev > 152.0:
            usr_poev_role_l_issues.append(f"USR-poev-05: login_streak={self.login_streak_poev} outside [6.0, 152.0]")
        if self.users_poev_stage not in USR_POLICY_EVALUATOR_STATES:
            usr_poev_role_l_issues.append(f"USR-poev-05: invalid stage {self.users_poev_stage}")
        return len(usr_poev_role_l_issues) == 0, usr_poev_role_l_issues


class UsersPolicyEvaluatorRoleLinkProcessor:
    """Institutional Policy Evaluator processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 152
    USR_ROLE_LINK_FACTOR = 1.79

    def __init__(self):
        self._usr_poev_role_l_registry: Dict[str, UsersPolicyEvaluatorRoleLinkRecord] = {}
        self._usr_poev_role_l_audit: List[str] = []

    def upsert_role_link_poev(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersPolicyEvaluatorRoleLinkRecord:
        """Create or update RoleLink record with login_streak in policy_evaluator."""
        usr_poev_role_l_rec = UsersPolicyEvaluatorRoleLinkRecord(
            role_link_id=rec_id,
            users_poev_stage=stage,
            login_streak_poev=float(value),
        )
        self._usr_poev_role_l_registry[rec_id] = usr_poev_role_l_rec
        self._usr_poev_role_l_audit.append(f"USR:poev:RoleLink:{rec_id}={value:.2f}")
        return usr_poev_role_l_rec

    def evaluate_role_link_cohort(self, usr_poev_role_l_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleLink cohort dispersion and z-score outlier count."""
        if not usr_poev_role_l_samples:
            return {"entity": "RoleLink", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        usr_poev_role_l_scaled = [round((v * self.USR_ROLE_LINK_FACTOR) + 4.4, 4) for v in usr_poev_role_l_samples]
        usr_poev_role_l_n = len(usr_poev_role_l_scaled)
        usr_poev_role_l_mean = sum(usr_poev_role_l_scaled) / float(usr_poev_role_l_n)
        usr_poev_role_l_var = sum((x - usr_poev_role_l_mean) ** 2 for x in usr_poev_role_l_scaled) / float(usr_poev_role_l_n)
        usr_poev_role_l_std = math.sqrt(usr_poev_role_l_var) or 1e-6
        usr_poev_role_l_outliers = sum(1 for x in usr_poev_role_l_scaled if abs(x - usr_poev_role_l_mean) > 2.0 * usr_poev_role_l_std)
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "count": usr_poev_role_l_n,
            "mean": round(usr_poev_role_l_mean, 4),
            "std_dev": round(usr_poev_role_l_std, 4),
            "outliers": usr_poev_role_l_outliers,
        }

    def filter_role_link_above_poev(self, min_login_streak: float = 20.0) -> List[UsersPolicyEvaluatorRoleLinkRecord]:
        """Return RoleLink records in policy_evaluator where login_streak_poev >= threshold."""
        return [r for r in self._usr_poev_role_l_registry.values() if r.login_streak_poev >= min_login_streak]

    def export_role_link_snapshot_poev(self) -> str:
        """Serialize RoleLink policy_evaluator registry state as JSON snapshot."""
        usr_poev_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_poev_stage,
                "login_streak": r.login_streak_poev,
                "score": r.compute_role_link_score_poev(),
            }
            for r in self._usr_poev_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "policy_evaluator", "entity": "RoleLink", "rows": usr_poev_role_l_rows}, indent=2)

@dataclass
class UsersPolicyEvaluatorDeactivateLogRecord:
    """Institutional Policy Evaluator record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_poev_stage: str = "ACTIVE"
    failed_cnt_poev: float = 18.0
    usr_poev_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "poev", "deactivate_log"])
    usr_poev_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_poev(self, weight: float = 1.11) -> float:
        """Evaluate poev weighted failed_cnt score for DeactivateLog."""
        usr_poev_deacti_raw = (self.failed_cnt_poev * weight) + 1.0
        usr_poev_deacti_clamped = max(17.0, min(181.0, usr_poev_deacti_raw))
        return round(usr_poev_deacti_clamped, 4)

    def validate_deactivate_log_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog policy_evaluator invariants and failed_cnt bounds [17.0, 181.0]."""
        usr_poev_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_poev_deacti_issues.append("USR-poev-06: missing deactivate_log_id")
        if self.failed_cnt_poev < 17.0 or self.failed_cnt_poev > 181.0:
            usr_poev_deacti_issues.append(f"USR-poev-06: failed_cnt={self.failed_cnt_poev} outside [17.0, 181.0]")
        if self.users_poev_stage not in USR_POLICY_EVALUATOR_STATES:
            usr_poev_deacti_issues.append(f"USR-poev-06: invalid stage {self.users_poev_stage}")
        return len(usr_poev_deacti_issues) == 0, usr_poev_deacti_issues


class UsersPolicyEvaluatorDeactivateLogProcessor:
    """Institutional Policy Evaluator processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 181
    USR_DEACTIVATE_LOG_FACTOR = 1.11

    def __init__(self):
        self._usr_poev_deacti_registry: Dict[str, UsersPolicyEvaluatorDeactivateLogRecord] = {}
        self._usr_poev_deacti_audit: List[str] = []

    def upsert_deactivate_log_poev(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersPolicyEvaluatorDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in policy_evaluator."""
        usr_poev_deacti_rec = UsersPolicyEvaluatorDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_poev_stage=stage,
            failed_cnt_poev=float(value),
        )
        self._usr_poev_deacti_registry[rec_id] = usr_poev_deacti_rec
        self._usr_poev_deacti_audit.append(f"USR:poev:DeactivateLog:{rec_id}={value:.2f}")
        return usr_poev_deacti_rec

    def smooth_deactivate_log_series(self, usr_poev_deacti_series: List[float], alpha: float = 0.36) -> Dict[str, Any]:
        """Apply exponential smoothing over DeactivateLog failed_cnt time series."""
        if not usr_poev_deacti_series:
            return {"entity": "DeactivateLog", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        usr_poev_deacti_ema = usr_poev_deacti_series[0] * self.USR_DEACTIVATE_LOG_FACTOR
        usr_poev_deacti_prev = usr_poev_deacti_ema
        for usr_poev_deacti_pt in usr_poev_deacti_series[1:]:
            usr_poev_deacti_prev = usr_poev_deacti_ema
            usr_poev_deacti_adj = (usr_poev_deacti_pt * self.USR_DEACTIVATE_LOG_FACTOR) + 1.0
            usr_poev_deacti_ema = (alpha * usr_poev_deacti_adj) + ((1.0 - alpha) * usr_poev_deacti_ema)
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "ema": round(usr_poev_deacti_ema, 4),
            "slope": round(usr_poev_deacti_ema - usr_poev_deacti_prev, 4),
        }

    def filter_deactivate_log_above_poev(self, min_failed_cnt: float = 34.5) -> List[UsersPolicyEvaluatorDeactivateLogRecord]:
        """Return DeactivateLog records in policy_evaluator where failed_cnt_poev >= threshold."""
        return [r for r in self._usr_poev_deacti_registry.values() if r.failed_cnt_poev >= min_failed_cnt]

    def export_deactivate_log_snapshot_poev(self) -> str:
        """Serialize DeactivateLog policy_evaluator registry state as JSON snapshot."""
        usr_poev_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_poev_stage,
                "failed_cnt": r.failed_cnt_poev,
                "score": r.compute_deactivate_log_score_poev(),
            }
            for r in self._usr_poev_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "policy_evaluator", "entity": "DeactivateLog", "rows": usr_poev_deacti_rows}, indent=2)
