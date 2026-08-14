"""Enterprise LMS Users: ETL Data Transformer.

Domain Code: USR | Module: users.data_transformer
Implements field normalization, enrichment mapping, and schema projection for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_DATA_TRANSFORMER_VERSION = "2.6.4"
USR_DATA_TRANSFORMER_SEED = 394
USR_DATA_TRANSFORMER_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_DATA_TRANSFORMER_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersDataTransformerDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.69
    failed_cnt: float = 1.2
    session_age: float = 44.0
    trust_score: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_data_transformer_394"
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

class UsersDataTransformerService:
    """Specialized ETL Data Transformer controller for Users (USR)."""

    def __init__(self, capacity: int = 494):
        self.capacity = capacity
        self._users_data_transformer_items: Dict[str, UsersDataTransformerDescriptor] = {}
        self._users_data_transformer_events: List[str] = []

    def register_account_core_usr(self, item: UsersDataTransformerDescriptor) -> UsersDataTransformerDescriptor:
        """Register AccountCore descriptor inside Users data_transformer."""
        uid = item.users_uid
        self._users_data_transformer_items[uid] = item
        self._users_data_transformer_events.append(f"USR:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_data_transformer_items.values())
        if not items:
            return {"domain": "users", "archetype": "data_transformer", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "data_transformer",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersDataTransformerAccountCoreRecord:
    """ETL Data Transformer record for AccountCore in Users (USR)."""
    account_core_id: str
    users_datr_stage: str = "PENDING"
    login_streak_datr: float = 20.7
    usr_datr_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "datr", "account_core"])
    usr_datr_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_datr(self, weight: float = 1.54) -> float:
        """Evaluate datr weighted login_streak score for AccountCore."""
        usr_datr_accoun_raw = (self.login_streak_datr * weight) + 0.7
        usr_datr_accoun_clamped = max(20.0, min(144.0, usr_datr_accoun_raw))
        return round(usr_datr_accoun_clamped, 4)

    def validate_account_core_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore data_transformer invariants and login_streak bounds [20.0, 144.0]."""
        usr_datr_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_datr_accoun_issues.append("USR-datr-01: missing account_core_id")
        if self.login_streak_datr < 20.0 or self.login_streak_datr > 144.0:
            usr_datr_accoun_issues.append(f"USR-datr-01: login_streak={self.login_streak_datr} outside [20.0, 144.0]")
        if self.users_datr_stage not in USR_DATA_TRANSFORMER_STATES:
            usr_datr_accoun_issues.append(f"USR-datr-01: invalid stage {self.users_datr_stage}")
        return len(usr_datr_accoun_issues) == 0, usr_datr_accoun_issues


class UsersDataTransformerAccountCoreProcessor:
    """ETL Data Transformer processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 144
    USR_ACCOUNT_CORE_FACTOR = 1.54

    def __init__(self):
        self._usr_datr_accoun_registry: Dict[str, UsersDataTransformerAccountCoreRecord] = {}
        self._usr_datr_accoun_audit: List[str] = []

    def upsert_account_core_datr(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersDataTransformerAccountCoreRecord:
        """Create or update AccountCore record with login_streak in data_transformer."""
        usr_datr_accoun_rec = UsersDataTransformerAccountCoreRecord(
            account_core_id=rec_id,
            users_datr_stage=stage,
            login_streak_datr=float(value),
        )
        self._usr_datr_accoun_registry[rec_id] = usr_datr_accoun_rec
        self._usr_datr_accoun_audit.append(f"USR:datr:AccountCore:{rec_id}={value:.2f}")
        return usr_datr_accoun_rec

    def evaluate_account_core_cohort(self, usr_datr_accoun_samples: List[float]) -> Dict[str, Any]:
        """Compute AccountCore cohort dispersion and z-score outlier count."""
        if not usr_datr_accoun_samples:
            return {"entity": "AccountCore", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        usr_datr_accoun_scaled = [round((v * self.USR_ACCOUNT_CORE_FACTOR) + 0.7, 4) for v in usr_datr_accoun_samples]
        usr_datr_accoun_n = len(usr_datr_accoun_scaled)
        usr_datr_accoun_mean = sum(usr_datr_accoun_scaled) / float(usr_datr_accoun_n)
        usr_datr_accoun_var = sum((x - usr_datr_accoun_mean) ** 2 for x in usr_datr_accoun_scaled) / float(usr_datr_accoun_n)
        usr_datr_accoun_std = math.sqrt(usr_datr_accoun_var) or 1e-6
        usr_datr_accoun_outliers = sum(1 for x in usr_datr_accoun_scaled if abs(x - usr_datr_accoun_mean) > 2.0 * usr_datr_accoun_std)
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "count": usr_datr_accoun_n,
            "mean": round(usr_datr_accoun_mean, 4),
            "std_dev": round(usr_datr_accoun_std, 4),
            "outliers": usr_datr_accoun_outliers,
        }

    def filter_account_core_above_datr(self, min_login_streak: float = 20.0) -> List[UsersDataTransformerAccountCoreRecord]:
        """Return AccountCore records in data_transformer where login_streak_datr >= threshold."""
        return [r for r in self._usr_datr_accoun_registry.values() if r.login_streak_datr >= min_login_streak]

    def export_account_core_snapshot_datr(self) -> str:
        """Serialize AccountCore data_transformer registry state as JSON snapshot."""
        usr_datr_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_datr_stage,
                "login_streak": r.login_streak_datr,
                "score": r.compute_account_core_score_datr(),
            }
            for r in self._usr_datr_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "data_transformer", "entity": "AccountCore", "rows": usr_datr_accoun_rows}, indent=2)

@dataclass
class UsersDataTransformerLockoutGuardRecord:
    """ETL Data Transformer record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_datr_stage: str = "ACTIVE"
    failed_cnt_datr: float = 8.5
    usr_datr_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "datr", "lockout_guard"])
    usr_datr_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_datr(self, weight: float = 1.71) -> float:
        """Evaluate datr weighted failed_cnt score for LockoutGuard."""
        usr_datr_lockou_raw = (self.failed_cnt_datr * weight) + 2.5
        usr_datr_lockou_clamped = max(6.0, min(173.0, usr_datr_lockou_raw))
        return round(usr_datr_lockou_clamped, 4)

    def validate_lockout_guard_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard data_transformer invariants and failed_cnt bounds [6.0, 173.0]."""
        usr_datr_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_datr_lockou_issues.append("USR-datr-02: missing lockout_guard_id")
        if self.failed_cnt_datr < 6.0 or self.failed_cnt_datr > 173.0:
            usr_datr_lockou_issues.append(f"USR-datr-02: failed_cnt={self.failed_cnt_datr} outside [6.0, 173.0]")
        if self.users_datr_stage not in USR_DATA_TRANSFORMER_STATES:
            usr_datr_lockou_issues.append(f"USR-datr-02: invalid stage {self.users_datr_stage}")
        return len(usr_datr_lockou_issues) == 0, usr_datr_lockou_issues


class UsersDataTransformerLockoutGuardProcessor:
    """ETL Data Transformer processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 173
    USR_LOCKOUT_GUARD_FACTOR = 1.71

    def __init__(self):
        self._usr_datr_lockou_registry: Dict[str, UsersDataTransformerLockoutGuardRecord] = {}
        self._usr_datr_lockou_audit: List[str] = []

    def upsert_lockout_guard_datr(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersDataTransformerLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in data_transformer."""
        usr_datr_lockou_rec = UsersDataTransformerLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_datr_stage=stage,
            failed_cnt_datr=float(value),
        )
        self._usr_datr_lockou_registry[rec_id] = usr_datr_lockou_rec
        self._usr_datr_lockou_audit.append(f"USR:datr:LockoutGuard:{rec_id}={value:.2f}")
        return usr_datr_lockou_rec

    def smooth_lockout_guard_series(self, usr_datr_lockou_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over LockoutGuard failed_cnt time series."""
        if not usr_datr_lockou_series:
            return {"entity": "LockoutGuard", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        usr_datr_lockou_ema = usr_datr_lockou_series[0] * self.USR_LOCKOUT_GUARD_FACTOR
        usr_datr_lockou_prev = usr_datr_lockou_ema
        for usr_datr_lockou_pt in usr_datr_lockou_series[1:]:
            usr_datr_lockou_prev = usr_datr_lockou_ema
            usr_datr_lockou_adj = (usr_datr_lockou_pt * self.USR_LOCKOUT_GUARD_FACTOR) + 2.5
            usr_datr_lockou_ema = (alpha * usr_datr_lockou_adj) + ((1.0 - alpha) * usr_datr_lockou_ema)
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "ema": round(usr_datr_lockou_ema, 4),
            "slope": round(usr_datr_lockou_ema - usr_datr_lockou_prev, 4),
        }

    def filter_lockout_guard_above_datr(self, min_failed_cnt: float = 9.5) -> List[UsersDataTransformerLockoutGuardRecord]:
        """Return LockoutGuard records in data_transformer where failed_cnt_datr >= threshold."""
        return [r for r in self._usr_datr_lockou_registry.values() if r.failed_cnt_datr >= min_failed_cnt]

    def export_lockout_guard_snapshot_datr(self) -> str:
        """Serialize LockoutGuard data_transformer registry state as JSON snapshot."""
        usr_datr_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_datr_stage,
                "failed_cnt": r.failed_cnt_datr,
                "score": r.compute_lockout_guard_score_datr(),
            }
            for r in self._usr_datr_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "data_transformer", "entity": "LockoutGuard", "rows": usr_datr_lockou_rows}, indent=2)

@dataclass
class UsersDataTransformerActivityPulseRecord:
    """ETL Data Transformer record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_datr_stage: str = "LOCKED"
    session_age_datr: float = 21.3
    usr_datr_activi_tags: List[str] = field(default_factory=lambda: ["USR", "datr", "activity_pulse"])
    usr_datr_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_datr(self, weight: float = 1.03) -> float:
        """Evaluate datr weighted session_age score for ActivityPulse."""
        usr_datr_activi_raw = (self.session_age_datr * weight) + 4.3
        usr_datr_activi_clamped = max(17.0, min(52.0, usr_datr_activi_raw))
        return round(usr_datr_activi_clamped, 4)

    def validate_activity_pulse_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse data_transformer invariants and session_age bounds [17.0, 52.0]."""
        usr_datr_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_datr_activi_issues.append("USR-datr-03: missing activity_pulse_id")
        if self.session_age_datr < 17.0 or self.session_age_datr > 52.0:
            usr_datr_activi_issues.append(f"USR-datr-03: session_age={self.session_age_datr} outside [17.0, 52.0]")
        if self.users_datr_stage not in USR_DATA_TRANSFORMER_STATES:
            usr_datr_activi_issues.append(f"USR-datr-03: invalid stage {self.users_datr_stage}")
        return len(usr_datr_activi_issues) == 0, usr_datr_activi_issues


class UsersDataTransformerActivityPulseProcessor:
    """ETL Data Transformer processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 52
    USR_ACTIVITY_PULSE_FACTOR = 1.03

    def __init__(self):
        self._usr_datr_activi_registry: Dict[str, UsersDataTransformerActivityPulseRecord] = {}
        self._usr_datr_activi_audit: List[str] = []

    def upsert_activity_pulse_datr(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersDataTransformerActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in data_transformer."""
        usr_datr_activi_rec = UsersDataTransformerActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_datr_stage=stage,
            session_age_datr=float(value),
        )
        self._usr_datr_activi_registry[rec_id] = usr_datr_activi_rec
        self._usr_datr_activi_audit.append(f"USR:datr:ActivityPulse:{rec_id}={value:.2f}")
        return usr_datr_activi_rec

    def quantiles_activity_pulse_band(self, usr_datr_activi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ActivityPulse session_age."""
        if not usr_datr_activi_values:
            return {"entity": "ActivityPulse", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_datr_activi_sorted = sorted(round(v * self.USR_ACTIVITY_PULSE_FACTOR + 4.3, 4) for v in usr_datr_activi_values)
        usr_datr_activi_k = len(usr_datr_activi_sorted) - 1
        usr_datr_activi_p25 = usr_datr_activi_sorted[int(0.25 * usr_datr_activi_k)]
        usr_datr_activi_p50 = usr_datr_activi_sorted[int(0.50 * usr_datr_activi_k)]
        usr_datr_activi_p90 = usr_datr_activi_sorted[int(0.90 * usr_datr_activi_k)]
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "p25": usr_datr_activi_p25,
            "p50": usr_datr_activi_p50,
            "p90": usr_datr_activi_p90,
        }

    def filter_activity_pulse_above_datr(self, min_session_age: float = 24.0) -> List[UsersDataTransformerActivityPulseRecord]:
        """Return ActivityPulse records in data_transformer where session_age_datr >= threshold."""
        return [r for r in self._usr_datr_activi_registry.values() if r.session_age_datr >= min_session_age]

    def export_activity_pulse_snapshot_datr(self) -> str:
        """Serialize ActivityPulse data_transformer registry state as JSON snapshot."""
        usr_datr_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_datr_stage,
                "session_age": r.session_age_datr,
                "score": r.compute_activity_pulse_score_datr(),
            }
            for r in self._usr_datr_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "data_transformer", "entity": "ActivityPulse", "rows": usr_datr_activi_rows}, indent=2)

@dataclass
class UsersDataTransformerProfilePrefsRecord:
    """ETL Data Transformer record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_datr_stage: str = "ARCHIVED"
    trust_score_datr: float = 4.4
    usr_datr_profil_tags: List[str] = field(default_factory=lambda: ["USR", "datr", "profile_prefs"])
    usr_datr_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_datr(self, weight: float = 1.2) -> float:
        """Evaluate datr weighted trust_score score for ProfilePrefs."""
        usr_datr_profil_raw = (self.trust_score_datr * weight) + 1.4
        usr_datr_profil_clamped = max(3.0, min(81.0, usr_datr_profil_raw))
        return round(usr_datr_profil_clamped, 4)

    def validate_profile_prefs_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs data_transformer invariants and trust_score bounds [3.0, 81.0]."""
        usr_datr_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_datr_profil_issues.append("USR-datr-04: missing profile_prefs_id")
        if self.trust_score_datr < 3.0 or self.trust_score_datr > 81.0:
            usr_datr_profil_issues.append(f"USR-datr-04: trust_score={self.trust_score_datr} outside [3.0, 81.0]")
        if self.users_datr_stage not in USR_DATA_TRANSFORMER_STATES:
            usr_datr_profil_issues.append(f"USR-datr-04: invalid stage {self.users_datr_stage}")
        return len(usr_datr_profil_issues) == 0, usr_datr_profil_issues


class UsersDataTransformerProfilePrefsProcessor:
    """ETL Data Transformer processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 81
    USR_PROFILE_PREFS_FACTOR = 1.2

    def __init__(self):
        self._usr_datr_profil_registry: Dict[str, UsersDataTransformerProfilePrefsRecord] = {}
        self._usr_datr_profil_audit: List[str] = []

    def upsert_profile_prefs_datr(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersDataTransformerProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in data_transformer."""
        usr_datr_profil_rec = UsersDataTransformerProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_datr_stage=stage,
            trust_score_datr=float(value),
        )
        self._usr_datr_profil_registry[rec_id] = usr_datr_profil_rec
        self._usr_datr_profil_audit.append(f"USR:datr:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_datr_profil_rec

    def audit_profile_prefs_drift(self, usr_datr_profil_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ProfilePrefs threshold drift and integrity digest."""
        usr_datr_profil_breaches = [x for x in usr_datr_profil_obs if x < 3.0 or x > 81.0]
        usr_datr_profil_digest_src = f"USR:datr:ProfilePrefs:{len(usr_datr_profil_obs)}:{len(usr_datr_profil_breaches)}"
        usr_datr_profil_digest = hashlib.sha256(usr_datr_profil_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_datr_profil_ratio = round(len(usr_datr_profil_breaches) / float(len(usr_datr_profil_obs)), 4) if usr_datr_profil_obs else 0.0
        return {
            "entity": "ProfilePrefs",
            "total": len(usr_datr_profil_obs),
            "breaches": len(usr_datr_profil_breaches),
            "breach_ratio": usr_datr_profil_ratio,
            "digest": usr_datr_profil_digest,
        }

    def filter_profile_prefs_above_datr(self, min_trust_score: float = 13.5) -> List[UsersDataTransformerProfilePrefsRecord]:
        """Return ProfilePrefs records in data_transformer where trust_score_datr >= threshold."""
        return [r for r in self._usr_datr_profil_registry.values() if r.trust_score_datr >= min_trust_score]

    def export_profile_prefs_snapshot_datr(self) -> str:
        """Serialize ProfilePrefs data_transformer registry state as JSON snapshot."""
        usr_datr_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_datr_stage,
                "trust_score": r.trust_score_datr,
                "score": r.compute_profile_prefs_score_datr(),
            }
            for r in self._usr_datr_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "data_transformer", "entity": "ProfilePrefs", "rows": usr_datr_profil_rows}, indent=2)

@dataclass
class UsersDataTransformerRoleLinkRecord:
    """ETL Data Transformer record for RoleLink in Users (USR)."""
    role_link_id: str
    users_datr_stage: str = "PENDING"
    login_streak_datr: float = 17.2
    usr_datr_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "datr", "role_link"])
    usr_datr_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_datr(self, weight: float = 1.37) -> float:
        """Evaluate datr weighted login_streak score for RoleLink."""
        usr_datr_role_l_raw = (self.login_streak_datr * weight) + 3.2
        usr_datr_role_l_clamped = max(14.0, min(110.0, usr_datr_role_l_raw))
        return round(usr_datr_role_l_clamped, 4)

    def validate_role_link_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink data_transformer invariants and login_streak bounds [14.0, 110.0]."""
        usr_datr_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_datr_role_l_issues.append("USR-datr-05: missing role_link_id")
        if self.login_streak_datr < 14.0 or self.login_streak_datr > 110.0:
            usr_datr_role_l_issues.append(f"USR-datr-05: login_streak={self.login_streak_datr} outside [14.0, 110.0]")
        if self.users_datr_stage not in USR_DATA_TRANSFORMER_STATES:
            usr_datr_role_l_issues.append(f"USR-datr-05: invalid stage {self.users_datr_stage}")
        return len(usr_datr_role_l_issues) == 0, usr_datr_role_l_issues


class UsersDataTransformerRoleLinkProcessor:
    """ETL Data Transformer processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 110
    USR_ROLE_LINK_FACTOR = 1.37

    def __init__(self):
        self._usr_datr_role_l_registry: Dict[str, UsersDataTransformerRoleLinkRecord] = {}
        self._usr_datr_role_l_audit: List[str] = []

    def upsert_role_link_datr(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersDataTransformerRoleLinkRecord:
        """Create or update RoleLink record with login_streak in data_transformer."""
        usr_datr_role_l_rec = UsersDataTransformerRoleLinkRecord(
            role_link_id=rec_id,
            users_datr_stage=stage,
            login_streak_datr=float(value),
        )
        self._usr_datr_role_l_registry[rec_id] = usr_datr_role_l_rec
        self._usr_datr_role_l_audit.append(f"USR:datr:RoleLink:{rec_id}={value:.2f}")
        return usr_datr_role_l_rec

    def entropy_role_link_buckets(self, usr_datr_role_l_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RoleLink."""
        if not usr_datr_role_l_points:
            return {"entity": "RoleLink", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        usr_datr_role_l_lo, usr_datr_role_l_hi = min(usr_datr_role_l_points), max(usr_datr_role_l_points)
        usr_datr_role_l_span = (usr_datr_role_l_hi - usr_datr_role_l_lo) or 1.0
        usr_datr_role_l_hist = [0] * bins
        for usr_datr_role_l_p in usr_datr_role_l_points:
            usr_datr_role_l_bi = min(bins - 1, int(((usr_datr_role_l_p - usr_datr_role_l_lo) / usr_datr_role_l_span) * bins))
            usr_datr_role_l_hist[usr_datr_role_l_bi] += 1
        usr_datr_role_l_tot = float(len(usr_datr_role_l_points))
        usr_datr_role_l_ent = -sum((c / usr_datr_role_l_tot) * math.log2(c / usr_datr_role_l_tot) for c in usr_datr_role_l_hist if c > 0)
        return {
            "entity": "RoleLink",
            "bins": usr_datr_role_l_hist,
            "entropy": round(usr_datr_role_l_ent, 4),
        }

    def filter_role_link_above_datr(self, min_login_streak: float = 28.0) -> List[UsersDataTransformerRoleLinkRecord]:
        """Return RoleLink records in data_transformer where login_streak_datr >= threshold."""
        return [r for r in self._usr_datr_role_l_registry.values() if r.login_streak_datr >= min_login_streak]

    def export_role_link_snapshot_datr(self) -> str:
        """Serialize RoleLink data_transformer registry state as JSON snapshot."""
        usr_datr_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_datr_stage,
                "login_streak": r.login_streak_datr,
                "score": r.compute_role_link_score_datr(),
            }
            for r in self._usr_datr_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "data_transformer", "entity": "RoleLink", "rows": usr_datr_role_l_rows}, indent=2)

@dataclass
class UsersDataTransformerDeactivateLogRecord:
    """ETL Data Transformer record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_datr_stage: str = "ACTIVE"
    failed_cnt_datr: float = 25.3
    usr_datr_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "datr", "deactivate_log"])
    usr_datr_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_datr(self, weight: float = 1.54) -> float:
        """Evaluate datr weighted failed_cnt score for DeactivateLog."""
        usr_datr_deacti_raw = (self.failed_cnt_datr * weight) + 0.3
        usr_datr_deacti_clamped = max(25.0, min(139.0, usr_datr_deacti_raw))
        return round(usr_datr_deacti_clamped, 4)

    def validate_deactivate_log_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog data_transformer invariants and failed_cnt bounds [25.0, 139.0]."""
        usr_datr_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_datr_deacti_issues.append("USR-datr-06: missing deactivate_log_id")
        if self.failed_cnt_datr < 25.0 or self.failed_cnt_datr > 139.0:
            usr_datr_deacti_issues.append(f"USR-datr-06: failed_cnt={self.failed_cnt_datr} outside [25.0, 139.0]")
        if self.users_datr_stage not in USR_DATA_TRANSFORMER_STATES:
            usr_datr_deacti_issues.append(f"USR-datr-06: invalid stage {self.users_datr_stage}")
        return len(usr_datr_deacti_issues) == 0, usr_datr_deacti_issues


class UsersDataTransformerDeactivateLogProcessor:
    """ETL Data Transformer processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 139
    USR_DEACTIVATE_LOG_FACTOR = 1.54

    def __init__(self):
        self._usr_datr_deacti_registry: Dict[str, UsersDataTransformerDeactivateLogRecord] = {}
        self._usr_datr_deacti_audit: List[str] = []

    def upsert_deactivate_log_datr(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersDataTransformerDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in data_transformer."""
        usr_datr_deacti_rec = UsersDataTransformerDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_datr_stage=stage,
            failed_cnt_datr=float(value),
        )
        self._usr_datr_deacti_registry[rec_id] = usr_datr_deacti_rec
        self._usr_datr_deacti_audit.append(f"USR:datr:DeactivateLog:{rec_id}={value:.2f}")
        return usr_datr_deacti_rec

    def evaluate_deactivate_log_cohort(self, usr_datr_deacti_samples: List[float]) -> Dict[str, Any]:
        """Compute DeactivateLog cohort dispersion and z-score outlier count."""
        if not usr_datr_deacti_samples:
            return {"entity": "DeactivateLog", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        usr_datr_deacti_scaled = [round((v * self.USR_DEACTIVATE_LOG_FACTOR) + 0.3, 4) for v in usr_datr_deacti_samples]
        usr_datr_deacti_n = len(usr_datr_deacti_scaled)
        usr_datr_deacti_mean = sum(usr_datr_deacti_scaled) / float(usr_datr_deacti_n)
        usr_datr_deacti_var = sum((x - usr_datr_deacti_mean) ** 2 for x in usr_datr_deacti_scaled) / float(usr_datr_deacti_n)
        usr_datr_deacti_std = math.sqrt(usr_datr_deacti_var) or 1e-6
        usr_datr_deacti_outliers = sum(1 for x in usr_datr_deacti_scaled if abs(x - usr_datr_deacti_mean) > 2.0 * usr_datr_deacti_std)
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "count": usr_datr_deacti_n,
            "mean": round(usr_datr_deacti_mean, 4),
            "std_dev": round(usr_datr_deacti_std, 4),
            "outliers": usr_datr_deacti_outliers,
        }

    def filter_deactivate_log_above_datr(self, min_failed_cnt: float = 42.5) -> List[UsersDataTransformerDeactivateLogRecord]:
        """Return DeactivateLog records in data_transformer where failed_cnt_datr >= threshold."""
        return [r for r in self._usr_datr_deacti_registry.values() if r.failed_cnt_datr >= min_failed_cnt]

    def export_deactivate_log_snapshot_datr(self) -> str:
        """Serialize DeactivateLog data_transformer registry state as JSON snapshot."""
        usr_datr_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_datr_stage,
                "failed_cnt": r.failed_cnt_datr,
                "score": r.compute_deactivate_log_score_datr(),
            }
            for r in self._usr_datr_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "data_transformer", "entity": "DeactivateLog", "rows": usr_datr_deacti_rows}, indent=2)
