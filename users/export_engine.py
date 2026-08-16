"""Enterprise LMS Users: Multi-Format Export Engine.

Domain Code: USR | Module: users.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_EXPORT_ENGINE_VERSION = "2.6.0"
USR_EXPORT_ENGINE_SEED = 450
USR_EXPORT_ENGINE_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_EXPORT_ENGINE_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersExportEngineDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.25
    failed_cnt: float = 1.0
    session_age: float = 10.0
    trust_score: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_export_engine_450"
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

class UsersExportEngineService:
    """Specialized Multi-Format Export Engine controller for Users (USR)."""

    def __init__(self, capacity: int = 150):
        self.capacity = capacity
        self._users_export_engine_items: Dict[str, UsersExportEngineDescriptor] = {}
        self._users_export_engine_events: List[str] = []

    def register_account_core_usr(self, item: UsersExportEngineDescriptor) -> UsersExportEngineDescriptor:
        """Register AccountCore descriptor inside Users export_engine."""
        uid = item.users_uid
        self._users_export_engine_items[uid] = item
        self._users_export_engine_events.append(f"USR:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_export_engine_items.values())
        if not items:
            return {"domain": "users", "archetype": "export_engine", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "export_engine",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersExportEngineAccountCoreRecord:
    """Multi-Format Export Engine record for AccountCore in Users (USR)."""
    account_core_id: str
    users_exen_stage: str = "PENDING"
    login_streak_exen: float = 4.4
    usr_exen_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "exen", "account_core"])
    usr_exen_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_exen(self, weight: float = 1.25) -> float:
        """Evaluate exen weighted login_streak score for AccountCore."""
        usr_exen_accoun_raw = (self.login_streak_exen * weight) + 3.4
        usr_exen_accoun_clamped = max(1.0, min(50.0, usr_exen_accoun_raw))
        return round(usr_exen_accoun_clamped, 4)

    def validate_account_core_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore export_engine invariants and login_streak bounds [1.0, 50.0]."""
        usr_exen_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_exen_accoun_issues.append("USR-exen-01: missing account_core_id")
        if self.login_streak_exen < 1.0 or self.login_streak_exen > 50.0:
            usr_exen_accoun_issues.append(f"USR-exen-01: login_streak={self.login_streak_exen} outside [1.0, 50.0]")
        if self.users_exen_stage not in USR_EXPORT_ENGINE_STATES:
            usr_exen_accoun_issues.append(f"USR-exen-01: invalid stage {self.users_exen_stage}")
        return len(usr_exen_accoun_issues) == 0, usr_exen_accoun_issues


class UsersExportEngineAccountCoreProcessor:
    """Multi-Format Export Engine processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 50
    USR_ACCOUNT_CORE_FACTOR = 1.25

    def __init__(self):
        self._usr_exen_accoun_registry: Dict[str, UsersExportEngineAccountCoreRecord] = {}
        self._usr_exen_accoun_audit: List[str] = []

    def upsert_account_core_exen(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersExportEngineAccountCoreRecord:
        """Create or update AccountCore record with login_streak in export_engine."""
        usr_exen_accoun_rec = UsersExportEngineAccountCoreRecord(
            account_core_id=rec_id,
            users_exen_stage=stage,
            login_streak_exen=float(value),
        )
        self._usr_exen_accoun_registry[rec_id] = usr_exen_accoun_rec
        self._usr_exen_accoun_audit.append(f"USR:exen:AccountCore:{rec_id}={value:.2f}")
        return usr_exen_accoun_rec

    def audit_account_core_drift(self, usr_exen_accoun_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AccountCore threshold drift and integrity digest."""
        usr_exen_accoun_breaches = [x for x in usr_exen_accoun_obs if x < 1.0 or x > 50.0]
        usr_exen_accoun_digest_src = f"USR:exen:AccountCore:{len(usr_exen_accoun_obs)}:{len(usr_exen_accoun_breaches)}"
        usr_exen_accoun_digest = hashlib.sha256(usr_exen_accoun_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_exen_accoun_ratio = round(len(usr_exen_accoun_breaches) / float(len(usr_exen_accoun_obs)), 4) if usr_exen_accoun_obs else 0.0
        return {
            "entity": "AccountCore",
            "total": len(usr_exen_accoun_obs),
            "breaches": len(usr_exen_accoun_breaches),
            "breach_ratio": usr_exen_accoun_ratio,
            "digest": usr_exen_accoun_digest,
        }

    def filter_account_core_above_exen(self, min_login_streak: float = 1.0) -> List[UsersExportEngineAccountCoreRecord]:
        """Return AccountCore records in export_engine where login_streak_exen >= threshold."""
        return [r for r in self._usr_exen_accoun_registry.values() if r.login_streak_exen >= min_login_streak]

    def export_account_core_snapshot_exen(self) -> str:
        """Serialize AccountCore export_engine registry state as JSON snapshot."""
        usr_exen_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_exen_stage,
                "login_streak": r.login_streak_exen,
                "score": r.compute_account_core_score_exen(),
            }
            for r in self._usr_exen_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "export_engine", "entity": "AccountCore", "rows": usr_exen_accoun_rows}, indent=2)

@dataclass
class UsersExportEngineLockoutGuardRecord:
    """Multi-Format Export Engine record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_exen_stage: str = "ACTIVE"
    failed_cnt_exen: float = 13.4
    usr_exen_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "exen", "lockout_guard"])
    usr_exen_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_exen(self, weight: float = 1.42) -> float:
        """Evaluate exen weighted failed_cnt score for LockoutGuard."""
        usr_exen_lockou_raw = (self.failed_cnt_exen * weight) + 1.4
        usr_exen_lockou_clamped = max(12.0, min(79.0, usr_exen_lockou_raw))
        return round(usr_exen_lockou_clamped, 4)

    def validate_lockout_guard_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard export_engine invariants and failed_cnt bounds [12.0, 79.0]."""
        usr_exen_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_exen_lockou_issues.append("USR-exen-02: missing lockout_guard_id")
        if self.failed_cnt_exen < 12.0 or self.failed_cnt_exen > 79.0:
            usr_exen_lockou_issues.append(f"USR-exen-02: failed_cnt={self.failed_cnt_exen} outside [12.0, 79.0]")
        if self.users_exen_stage not in USR_EXPORT_ENGINE_STATES:
            usr_exen_lockou_issues.append(f"USR-exen-02: invalid stage {self.users_exen_stage}")
        return len(usr_exen_lockou_issues) == 0, usr_exen_lockou_issues


class UsersExportEngineLockoutGuardProcessor:
    """Multi-Format Export Engine processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 79
    USR_LOCKOUT_GUARD_FACTOR = 1.42

    def __init__(self):
        self._usr_exen_lockou_registry: Dict[str, UsersExportEngineLockoutGuardRecord] = {}
        self._usr_exen_lockou_audit: List[str] = []

    def upsert_lockout_guard_exen(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersExportEngineLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in export_engine."""
        usr_exen_lockou_rec = UsersExportEngineLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_exen_stage=stage,
            failed_cnt_exen=float(value),
        )
        self._usr_exen_lockou_registry[rec_id] = usr_exen_lockou_rec
        self._usr_exen_lockou_audit.append(f"USR:exen:LockoutGuard:{rec_id}={value:.2f}")
        return usr_exen_lockou_rec

    def entropy_lockout_guard_buckets(self, usr_exen_lockou_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LockoutGuard."""
        if not usr_exen_lockou_points:
            return {"entity": "LockoutGuard", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        usr_exen_lockou_lo, usr_exen_lockou_hi = min(usr_exen_lockou_points), max(usr_exen_lockou_points)
        usr_exen_lockou_span = (usr_exen_lockou_hi - usr_exen_lockou_lo) or 1.0
        usr_exen_lockou_hist = [0] * bins
        for usr_exen_lockou_p in usr_exen_lockou_points:
            usr_exen_lockou_bi = min(bins - 1, int(((usr_exen_lockou_p - usr_exen_lockou_lo) / usr_exen_lockou_span) * bins))
            usr_exen_lockou_hist[usr_exen_lockou_bi] += 1
        usr_exen_lockou_tot = float(len(usr_exen_lockou_points))
        usr_exen_lockou_ent = -sum((c / usr_exen_lockou_tot) * math.log2(c / usr_exen_lockou_tot) for c in usr_exen_lockou_hist if c > 0)
        return {
            "entity": "LockoutGuard",
            "bins": usr_exen_lockou_hist,
            "entropy": round(usr_exen_lockou_ent, 4),
        }

    def filter_lockout_guard_above_exen(self, min_failed_cnt: float = 15.5) -> List[UsersExportEngineLockoutGuardRecord]:
        """Return LockoutGuard records in export_engine where failed_cnt_exen >= threshold."""
        return [r for r in self._usr_exen_lockou_registry.values() if r.failed_cnt_exen >= min_failed_cnt]

    def export_lockout_guard_snapshot_exen(self) -> str:
        """Serialize LockoutGuard export_engine registry state as JSON snapshot."""
        usr_exen_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_exen_stage,
                "failed_cnt": r.failed_cnt_exen,
                "score": r.compute_lockout_guard_score_exen(),
            }
            for r in self._usr_exen_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "export_engine", "entity": "LockoutGuard", "rows": usr_exen_lockou_rows}, indent=2)

@dataclass
class UsersExportEngineActivityPulseRecord:
    """Multi-Format Export Engine record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_exen_stage: str = "LOCKED"
    session_age_exen: float = 27.1
    usr_exen_activi_tags: List[str] = field(default_factory=lambda: ["USR", "exen", "activity_pulse"])
    usr_exen_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_exen(self, weight: float = 1.59) -> float:
        """Evaluate exen weighted session_age score for ActivityPulse."""
        usr_exen_activi_raw = (self.session_age_exen * weight) + 4.1
        usr_exen_activi_clamped = max(23.0, min(108.0, usr_exen_activi_raw))
        return round(usr_exen_activi_clamped, 4)

    def validate_activity_pulse_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse export_engine invariants and session_age bounds [23.0, 108.0]."""
        usr_exen_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_exen_activi_issues.append("USR-exen-03: missing activity_pulse_id")
        if self.session_age_exen < 23.0 or self.session_age_exen > 108.0:
            usr_exen_activi_issues.append(f"USR-exen-03: session_age={self.session_age_exen} outside [23.0, 108.0]")
        if self.users_exen_stage not in USR_EXPORT_ENGINE_STATES:
            usr_exen_activi_issues.append(f"USR-exen-03: invalid stage {self.users_exen_stage}")
        return len(usr_exen_activi_issues) == 0, usr_exen_activi_issues


class UsersExportEngineActivityPulseProcessor:
    """Multi-Format Export Engine processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 108
    USR_ACTIVITY_PULSE_FACTOR = 1.59

    def __init__(self):
        self._usr_exen_activi_registry: Dict[str, UsersExportEngineActivityPulseRecord] = {}
        self._usr_exen_activi_audit: List[str] = []

    def upsert_activity_pulse_exen(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersExportEngineActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in export_engine."""
        usr_exen_activi_rec = UsersExportEngineActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_exen_stage=stage,
            session_age_exen=float(value),
        )
        self._usr_exen_activi_registry[rec_id] = usr_exen_activi_rec
        self._usr_exen_activi_audit.append(f"USR:exen:ActivityPulse:{rec_id}={value:.2f}")
        return usr_exen_activi_rec

    def evaluate_activity_pulse_cohort(self, usr_exen_activi_samples: List[float]) -> Dict[str, Any]:
        """Compute ActivityPulse cohort dispersion and z-score outlier count."""
        if not usr_exen_activi_samples:
            return {"entity": "ActivityPulse", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        usr_exen_activi_scaled = [round((v * self.USR_ACTIVITY_PULSE_FACTOR) + 4.1, 4) for v in usr_exen_activi_samples]
        usr_exen_activi_n = len(usr_exen_activi_scaled)
        usr_exen_activi_mean = sum(usr_exen_activi_scaled) / float(usr_exen_activi_n)
        usr_exen_activi_var = sum((x - usr_exen_activi_mean) ** 2 for x in usr_exen_activi_scaled) / float(usr_exen_activi_n)
        usr_exen_activi_std = math.sqrt(usr_exen_activi_var) or 1e-6
        usr_exen_activi_outliers = sum(1 for x in usr_exen_activi_scaled if abs(x - usr_exen_activi_mean) > 2.0 * usr_exen_activi_std)
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "count": usr_exen_activi_n,
            "mean": round(usr_exen_activi_mean, 4),
            "std_dev": round(usr_exen_activi_std, 4),
            "outliers": usr_exen_activi_outliers,
        }

    def filter_activity_pulse_above_exen(self, min_session_age: float = 30.0) -> List[UsersExportEngineActivityPulseRecord]:
        """Return ActivityPulse records in export_engine where session_age_exen >= threshold."""
        return [r for r in self._usr_exen_activi_registry.values() if r.session_age_exen >= min_session_age]

    def export_activity_pulse_snapshot_exen(self) -> str:
        """Serialize ActivityPulse export_engine registry state as JSON snapshot."""
        usr_exen_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_exen_stage,
                "session_age": r.session_age_exen,
                "score": r.compute_activity_pulse_score_exen(),
            }
            for r in self._usr_exen_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "export_engine", "entity": "ActivityPulse", "rows": usr_exen_activi_rows}, indent=2)

@dataclass
class UsersExportEngineProfilePrefsRecord:
    """Multi-Format Export Engine record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_exen_stage: str = "ARCHIVED"
    trust_score_exen: float = 11.1
    usr_exen_profil_tags: List[str] = field(default_factory=lambda: ["USR", "exen", "profile_prefs"])
    usr_exen_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_exen(self, weight: float = 1.76) -> float:
        """Evaluate exen weighted trust_score score for ProfilePrefs."""
        usr_exen_profil_raw = (self.trust_score_exen * weight) + 2.1
        usr_exen_profil_clamped = max(9.0, min(137.0, usr_exen_profil_raw))
        return round(usr_exen_profil_clamped, 4)

    def validate_profile_prefs_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs export_engine invariants and trust_score bounds [9.0, 137.0]."""
        usr_exen_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_exen_profil_issues.append("USR-exen-04: missing profile_prefs_id")
        if self.trust_score_exen < 9.0 or self.trust_score_exen > 137.0:
            usr_exen_profil_issues.append(f"USR-exen-04: trust_score={self.trust_score_exen} outside [9.0, 137.0]")
        if self.users_exen_stage not in USR_EXPORT_ENGINE_STATES:
            usr_exen_profil_issues.append(f"USR-exen-04: invalid stage {self.users_exen_stage}")
        return len(usr_exen_profil_issues) == 0, usr_exen_profil_issues


class UsersExportEngineProfilePrefsProcessor:
    """Multi-Format Export Engine processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 137
    USR_PROFILE_PREFS_FACTOR = 1.76

    def __init__(self):
        self._usr_exen_profil_registry: Dict[str, UsersExportEngineProfilePrefsRecord] = {}
        self._usr_exen_profil_audit: List[str] = []

    def upsert_profile_prefs_exen(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersExportEngineProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in export_engine."""
        usr_exen_profil_rec = UsersExportEngineProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_exen_stage=stage,
            trust_score_exen=float(value),
        )
        self._usr_exen_profil_registry[rec_id] = usr_exen_profil_rec
        self._usr_exen_profil_audit.append(f"USR:exen:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_exen_profil_rec

    def smooth_profile_prefs_series(self, usr_exen_profil_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over ProfilePrefs trust_score time series."""
        if not usr_exen_profil_series:
            return {"entity": "ProfilePrefs", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        usr_exen_profil_ema = usr_exen_profil_series[0] * self.USR_PROFILE_PREFS_FACTOR
        usr_exen_profil_prev = usr_exen_profil_ema
        for usr_exen_profil_pt in usr_exen_profil_series[1:]:
            usr_exen_profil_prev = usr_exen_profil_ema
            usr_exen_profil_adj = (usr_exen_profil_pt * self.USR_PROFILE_PREFS_FACTOR) + 2.1
            usr_exen_profil_ema = (alpha * usr_exen_profil_adj) + ((1.0 - alpha) * usr_exen_profil_ema)
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "ema": round(usr_exen_profil_ema, 4),
            "slope": round(usr_exen_profil_ema - usr_exen_profil_prev, 4),
        }

    def filter_profile_prefs_above_exen(self, min_trust_score: float = 19.5) -> List[UsersExportEngineProfilePrefsRecord]:
        """Return ProfilePrefs records in export_engine where trust_score_exen >= threshold."""
        return [r for r in self._usr_exen_profil_registry.values() if r.trust_score_exen >= min_trust_score]

    def export_profile_prefs_snapshot_exen(self) -> str:
        """Serialize ProfilePrefs export_engine registry state as JSON snapshot."""
        usr_exen_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_exen_stage,
                "trust_score": r.trust_score_exen,
                "score": r.compute_profile_prefs_score_exen(),
            }
            for r in self._usr_exen_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "export_engine", "entity": "ProfilePrefs", "rows": usr_exen_profil_rows}, indent=2)

@dataclass
class UsersExportEngineRoleLinkRecord:
    """Multi-Format Export Engine record for RoleLink in Users (USR)."""
    role_link_id: str
    users_exen_stage: str = "PENDING"
    login_streak_exen: float = 20.1
    usr_exen_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "exen", "role_link"])
    usr_exen_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_exen(self, weight: float = 1.08) -> float:
        """Evaluate exen weighted login_streak score for RoleLink."""
        usr_exen_role_l_raw = (self.login_streak_exen * weight) + 0.1
        usr_exen_role_l_clamped = max(20.0, min(166.0, usr_exen_role_l_raw))
        return round(usr_exen_role_l_clamped, 4)

    def validate_role_link_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink export_engine invariants and login_streak bounds [20.0, 166.0]."""
        usr_exen_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_exen_role_l_issues.append("USR-exen-05: missing role_link_id")
        if self.login_streak_exen < 20.0 or self.login_streak_exen > 166.0:
            usr_exen_role_l_issues.append(f"USR-exen-05: login_streak={self.login_streak_exen} outside [20.0, 166.0]")
        if self.users_exen_stage not in USR_EXPORT_ENGINE_STATES:
            usr_exen_role_l_issues.append(f"USR-exen-05: invalid stage {self.users_exen_stage}")
        return len(usr_exen_role_l_issues) == 0, usr_exen_role_l_issues


class UsersExportEngineRoleLinkProcessor:
    """Multi-Format Export Engine processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 166
    USR_ROLE_LINK_FACTOR = 1.08

    def __init__(self):
        self._usr_exen_role_l_registry: Dict[str, UsersExportEngineRoleLinkRecord] = {}
        self._usr_exen_role_l_audit: List[str] = []

    def upsert_role_link_exen(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersExportEngineRoleLinkRecord:
        """Create or update RoleLink record with login_streak in export_engine."""
        usr_exen_role_l_rec = UsersExportEngineRoleLinkRecord(
            role_link_id=rec_id,
            users_exen_stage=stage,
            login_streak_exen=float(value),
        )
        self._usr_exen_role_l_registry[rec_id] = usr_exen_role_l_rec
        self._usr_exen_role_l_audit.append(f"USR:exen:RoleLink:{rec_id}={value:.2f}")
        return usr_exen_role_l_rec

    def quantiles_role_link_band(self, usr_exen_role_l_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleLink login_streak."""
        if not usr_exen_role_l_values:
            return {"entity": "RoleLink", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_exen_role_l_sorted = sorted(round(v * self.USR_ROLE_LINK_FACTOR + 0.1, 4) for v in usr_exen_role_l_values)
        usr_exen_role_l_k = len(usr_exen_role_l_sorted) - 1
        usr_exen_role_l_p25 = usr_exen_role_l_sorted[int(0.25 * usr_exen_role_l_k)]
        usr_exen_role_l_p50 = usr_exen_role_l_sorted[int(0.50 * usr_exen_role_l_k)]
        usr_exen_role_l_p90 = usr_exen_role_l_sorted[int(0.90 * usr_exen_role_l_k)]
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "p25": usr_exen_role_l_p25,
            "p50": usr_exen_role_l_p50,
            "p90": usr_exen_role_l_p90,
        }

    def filter_role_link_above_exen(self, min_login_streak: float = 34.0) -> List[UsersExportEngineRoleLinkRecord]:
        """Return RoleLink records in export_engine where login_streak_exen >= threshold."""
        return [r for r in self._usr_exen_role_l_registry.values() if r.login_streak_exen >= min_login_streak]

    def export_role_link_snapshot_exen(self) -> str:
        """Serialize RoleLink export_engine registry state as JSON snapshot."""
        usr_exen_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_exen_stage,
                "login_streak": r.login_streak_exen,
                "score": r.compute_role_link_score_exen(),
            }
            for r in self._usr_exen_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "export_engine", "entity": "RoleLink", "rows": usr_exen_role_l_rows}, indent=2)

@dataclass
class UsersExportEngineDeactivateLogRecord:
    """Multi-Format Export Engine record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_exen_stage: str = "ACTIVE"
    failed_cnt_exen: float = 8.8
    usr_exen_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "exen", "deactivate_log"])
    usr_exen_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_exen(self, weight: float = 1.25) -> float:
        """Evaluate exen weighted failed_cnt score for DeactivateLog."""
        usr_exen_deacti_raw = (self.failed_cnt_exen * weight) + 2.8
        usr_exen_deacti_clamped = max(6.0, min(195.0, usr_exen_deacti_raw))
        return round(usr_exen_deacti_clamped, 4)

    def validate_deactivate_log_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog export_engine invariants and failed_cnt bounds [6.0, 195.0]."""
        usr_exen_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_exen_deacti_issues.append("USR-exen-06: missing deactivate_log_id")
        if self.failed_cnt_exen < 6.0 or self.failed_cnt_exen > 195.0:
            usr_exen_deacti_issues.append(f"USR-exen-06: failed_cnt={self.failed_cnt_exen} outside [6.0, 195.0]")
        if self.users_exen_stage not in USR_EXPORT_ENGINE_STATES:
            usr_exen_deacti_issues.append(f"USR-exen-06: invalid stage {self.users_exen_stage}")
        return len(usr_exen_deacti_issues) == 0, usr_exen_deacti_issues


class UsersExportEngineDeactivateLogProcessor:
    """Multi-Format Export Engine processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 195
    USR_DEACTIVATE_LOG_FACTOR = 1.25

    def __init__(self):
        self._usr_exen_deacti_registry: Dict[str, UsersExportEngineDeactivateLogRecord] = {}
        self._usr_exen_deacti_audit: List[str] = []

    def upsert_deactivate_log_exen(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersExportEngineDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in export_engine."""
        usr_exen_deacti_rec = UsersExportEngineDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_exen_stage=stage,
            failed_cnt_exen=float(value),
        )
        self._usr_exen_deacti_registry[rec_id] = usr_exen_deacti_rec
        self._usr_exen_deacti_audit.append(f"USR:exen:DeactivateLog:{rec_id}={value:.2f}")
        return usr_exen_deacti_rec

    def audit_deactivate_log_drift(self, usr_exen_deacti_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeactivateLog threshold drift and integrity digest."""
        usr_exen_deacti_breaches = [x for x in usr_exen_deacti_obs if x < 6.0 or x > 195.0]
        usr_exen_deacti_digest_src = f"USR:exen:DeactivateLog:{len(usr_exen_deacti_obs)}:{len(usr_exen_deacti_breaches)}"
        usr_exen_deacti_digest = hashlib.sha256(usr_exen_deacti_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_exen_deacti_ratio = round(len(usr_exen_deacti_breaches) / float(len(usr_exen_deacti_obs)), 4) if usr_exen_deacti_obs else 0.0
        return {
            "entity": "DeactivateLog",
            "total": len(usr_exen_deacti_obs),
            "breaches": len(usr_exen_deacti_breaches),
            "breach_ratio": usr_exen_deacti_ratio,
            "digest": usr_exen_deacti_digest,
        }

    def filter_deactivate_log_above_exen(self, min_failed_cnt: float = 23.5) -> List[UsersExportEngineDeactivateLogRecord]:
        """Return DeactivateLog records in export_engine where failed_cnt_exen >= threshold."""
        return [r for r in self._usr_exen_deacti_registry.values() if r.failed_cnt_exen >= min_failed_cnt]

    def export_deactivate_log_snapshot_exen(self) -> str:
        """Serialize DeactivateLog export_engine registry state as JSON snapshot."""
        usr_exen_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_exen_stage,
                "failed_cnt": r.failed_cnt_exen,
                "score": r.compute_deactivate_log_score_exen(),
            }
            for r in self._usr_exen_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "export_engine", "entity": "DeactivateLog", "rows": usr_exen_deacti_rows}, indent=2)
