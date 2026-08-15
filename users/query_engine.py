"""Enterprise LMS Users: Advanced Query Engine.

Domain Code: USR | Module: users.query_engine
Implements predicate evaluation, composite sorting, and cursor pagination for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_QUERY_ENGINE_VERSION = "2.6.6"
USR_QUERY_ENGINE_SEED = 366
USR_QUERY_ENGINE_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_QUERY_ENGINE_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersQueryEngineDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.41
    failed_cnt: float = 1.3
    session_age: float = 16.0
    trust_score: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "query_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_query_engine_366"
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

class UsersQueryEnginePlanner:
    """Predicate filter, multi-key sorter, and cursor paginator for Users (USR)."""

    def __init__(self, rows: Optional[List[Dict[str, Any]]] = None):
        self._users_rows: List[Dict[str, Any]] = list(rows or [])

    def filter_account_core_where(self, predicates: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Evaluate exact/callable predicates over AccountCore records."""
        matched = []
        for row in self._users_rows:
            ok = True
            for k, expected in predicates.items():
                val = row.get(k)
                if callable(expected):
                    if not expected(val):
                        ok = False
                        break
                elif val != expected:
                    ok = False
                    break
            if ok:
                matched.append(row)
        return matched

    def paginate_lockout_guard(self, rows: List[Dict[str, Any]], sort_key: str, offset: int = 0, limit: int = 21) -> Dict[str, Any]:
        ordered = sorted(rows, key=lambda r: (r.get(sort_key) is None, r.get(sort_key, "")))
        page = ordered[offset:offset + limit]
        return {"total": len(ordered), "offset": offset, "limit": limit, "items": page}

@dataclass
class UsersQueryEngineAccountCoreRecord:
    """Advanced Query Engine record for AccountCore in Users (USR)."""
    account_core_id: str
    users_quen_stage: str = "PENDING"
    login_streak_quen: float = 18.7
    usr_quen_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "quen", "account_core"])
    usr_quen_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_quen(self, weight: float = 1.26) -> float:
        """Evaluate quen weighted login_streak score for AccountCore."""
        usr_quen_accoun_raw = (self.login_streak_quen * weight) + 1.7
        usr_quen_accoun_clamped = max(17.0, min(116.0, usr_quen_accoun_raw))
        return round(usr_quen_accoun_clamped, 4)

    def validate_account_core_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore query_engine invariants and login_streak bounds [17.0, 116.0]."""
        usr_quen_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_quen_accoun_issues.append("USR-quen-01: missing account_core_id")
        if self.login_streak_quen < 17.0 or self.login_streak_quen > 116.0:
            usr_quen_accoun_issues.append(f"USR-quen-01: login_streak={self.login_streak_quen} outside [17.0, 116.0]")
        if self.users_quen_stage not in USR_QUERY_ENGINE_STATES:
            usr_quen_accoun_issues.append(f"USR-quen-01: invalid stage {self.users_quen_stage}")
        return len(usr_quen_accoun_issues) == 0, usr_quen_accoun_issues


class UsersQueryEngineAccountCoreProcessor:
    """Advanced Query Engine processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 116
    USR_ACCOUNT_CORE_FACTOR = 1.26

    def __init__(self):
        self._usr_quen_accoun_registry: Dict[str, UsersQueryEngineAccountCoreRecord] = {}
        self._usr_quen_accoun_audit: List[str] = []

    def upsert_account_core_quen(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersQueryEngineAccountCoreRecord:
        """Create or update AccountCore record with login_streak in query_engine."""
        usr_quen_accoun_rec = UsersQueryEngineAccountCoreRecord(
            account_core_id=rec_id,
            users_quen_stage=stage,
            login_streak_quen=float(value),
        )
        self._usr_quen_accoun_registry[rec_id] = usr_quen_accoun_rec
        self._usr_quen_accoun_audit.append(f"USR:quen:AccountCore:{rec_id}={value:.2f}")
        return usr_quen_accoun_rec

    def smooth_account_core_series(self, usr_quen_accoun_series: List[float], alpha: float = 0.21) -> Dict[str, Any]:
        """Apply exponential smoothing over AccountCore login_streak time series."""
        if not usr_quen_accoun_series:
            return {"entity": "AccountCore", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        usr_quen_accoun_ema = usr_quen_accoun_series[0] * self.USR_ACCOUNT_CORE_FACTOR
        usr_quen_accoun_prev = usr_quen_accoun_ema
        for usr_quen_accoun_pt in usr_quen_accoun_series[1:]:
            usr_quen_accoun_prev = usr_quen_accoun_ema
            usr_quen_accoun_adj = (usr_quen_accoun_pt * self.USR_ACCOUNT_CORE_FACTOR) + 1.7
            usr_quen_accoun_ema = (alpha * usr_quen_accoun_adj) + ((1.0 - alpha) * usr_quen_accoun_ema)
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "ema": round(usr_quen_accoun_ema, 4),
            "slope": round(usr_quen_accoun_ema - usr_quen_accoun_prev, 4),
        }

    def filter_account_core_above_quen(self, min_login_streak: float = 17.0) -> List[UsersQueryEngineAccountCoreRecord]:
        """Return AccountCore records in query_engine where login_streak_quen >= threshold."""
        return [r for r in self._usr_quen_accoun_registry.values() if r.login_streak_quen >= min_login_streak]

    def export_account_core_snapshot_quen(self) -> str:
        """Serialize AccountCore query_engine registry state as JSON snapshot."""
        usr_quen_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_quen_stage,
                "login_streak": r.login_streak_quen,
                "score": r.compute_account_core_score_quen(),
            }
            for r in self._usr_quen_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "query_engine", "entity": "AccountCore", "rows": usr_quen_accoun_rows}, indent=2)

@dataclass
class UsersQueryEngineLockoutGuardRecord:
    """Advanced Query Engine record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_quen_stage: str = "ACTIVE"
    failed_cnt_quen: float = 3.7
    usr_quen_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "quen", "lockout_guard"])
    usr_quen_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_quen(self, weight: float = 1.43) -> float:
        """Evaluate quen weighted failed_cnt score for LockoutGuard."""
        usr_quen_lockou_raw = (self.failed_cnt_quen * weight) + 0.7
        usr_quen_lockou_clamped = max(3.0, min(145.0, usr_quen_lockou_raw))
        return round(usr_quen_lockou_clamped, 4)

    def validate_lockout_guard_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard query_engine invariants and failed_cnt bounds [3.0, 145.0]."""
        usr_quen_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_quen_lockou_issues.append("USR-quen-02: missing lockout_guard_id")
        if self.failed_cnt_quen < 3.0 or self.failed_cnt_quen > 145.0:
            usr_quen_lockou_issues.append(f"USR-quen-02: failed_cnt={self.failed_cnt_quen} outside [3.0, 145.0]")
        if self.users_quen_stage not in USR_QUERY_ENGINE_STATES:
            usr_quen_lockou_issues.append(f"USR-quen-02: invalid stage {self.users_quen_stage}")
        return len(usr_quen_lockou_issues) == 0, usr_quen_lockou_issues


class UsersQueryEngineLockoutGuardProcessor:
    """Advanced Query Engine processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 145
    USR_LOCKOUT_GUARD_FACTOR = 1.43

    def __init__(self):
        self._usr_quen_lockou_registry: Dict[str, UsersQueryEngineLockoutGuardRecord] = {}
        self._usr_quen_lockou_audit: List[str] = []

    def upsert_lockout_guard_quen(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersQueryEngineLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in query_engine."""
        usr_quen_lockou_rec = UsersQueryEngineLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_quen_stage=stage,
            failed_cnt_quen=float(value),
        )
        self._usr_quen_lockou_registry[rec_id] = usr_quen_lockou_rec
        self._usr_quen_lockou_audit.append(f"USR:quen:LockoutGuard:{rec_id}={value:.2f}")
        return usr_quen_lockou_rec

    def quantiles_lockout_guard_band(self, usr_quen_lockou_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LockoutGuard failed_cnt."""
        if not usr_quen_lockou_values:
            return {"entity": "LockoutGuard", "mode": "quantile_quen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_quen_lockou_sorted = sorted(round(v * self.USR_LOCKOUT_GUARD_FACTOR + 0.7, 4) for v in usr_quen_lockou_values)
        usr_quen_lockou_k = len(usr_quen_lockou_sorted) - 1
        usr_quen_lockou_p25 = usr_quen_lockou_sorted[int(0.25 * usr_quen_lockou_k)]
        usr_quen_lockou_p50 = usr_quen_lockou_sorted[int(0.50 * usr_quen_lockou_k)]
        usr_quen_lockou_p90 = usr_quen_lockou_sorted[int(0.90 * usr_quen_lockou_k)]
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "p25": usr_quen_lockou_p25,
            "p50": usr_quen_lockou_p50,
            "p90": usr_quen_lockou_p90,
        }

    def filter_lockout_guard_above_quen(self, min_failed_cnt: float = 6.5) -> List[UsersQueryEngineLockoutGuardRecord]:
        """Return LockoutGuard records in query_engine where failed_cnt_quen >= threshold."""
        return [r for r in self._usr_quen_lockou_registry.values() if r.failed_cnt_quen >= min_failed_cnt]

    def export_lockout_guard_snapshot_quen(self) -> str:
        """Serialize LockoutGuard query_engine registry state as JSON snapshot."""
        usr_quen_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_quen_stage,
                "failed_cnt": r.failed_cnt_quen,
                "score": r.compute_lockout_guard_score_quen(),
            }
            for r in self._usr_quen_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "query_engine", "entity": "LockoutGuard", "rows": usr_quen_lockou_rows}, indent=2)

@dataclass
class UsersQueryEngineActivityPulseRecord:
    """Advanced Query Engine record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_quen_stage: str = "LOCKED"
    session_age_quen: float = 18.4
    usr_quen_activi_tags: List[str] = field(default_factory=lambda: ["USR", "quen", "activity_pulse"])
    usr_quen_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_quen(self, weight: float = 1.6) -> float:
        """Evaluate quen weighted session_age score for ActivityPulse."""
        usr_quen_activi_raw = (self.session_age_quen * weight) + 4.4
        usr_quen_activi_clamped = max(14.0, min(174.0, usr_quen_activi_raw))
        return round(usr_quen_activi_clamped, 4)

    def validate_activity_pulse_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse query_engine invariants and session_age bounds [14.0, 174.0]."""
        usr_quen_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_quen_activi_issues.append("USR-quen-03: missing activity_pulse_id")
        if self.session_age_quen < 14.0 or self.session_age_quen > 174.0:
            usr_quen_activi_issues.append(f"USR-quen-03: session_age={self.session_age_quen} outside [14.0, 174.0]")
        if self.users_quen_stage not in USR_QUERY_ENGINE_STATES:
            usr_quen_activi_issues.append(f"USR-quen-03: invalid stage {self.users_quen_stage}")
        return len(usr_quen_activi_issues) == 0, usr_quen_activi_issues


class UsersQueryEngineActivityPulseProcessor:
    """Advanced Query Engine processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 174
    USR_ACTIVITY_PULSE_FACTOR = 1.6

    def __init__(self):
        self._usr_quen_activi_registry: Dict[str, UsersQueryEngineActivityPulseRecord] = {}
        self._usr_quen_activi_audit: List[str] = []

    def upsert_activity_pulse_quen(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersQueryEngineActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in query_engine."""
        usr_quen_activi_rec = UsersQueryEngineActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_quen_stage=stage,
            session_age_quen=float(value),
        )
        self._usr_quen_activi_registry[rec_id] = usr_quen_activi_rec
        self._usr_quen_activi_audit.append(f"USR:quen:ActivityPulse:{rec_id}={value:.2f}")
        return usr_quen_activi_rec

    def audit_activity_pulse_drift(self, usr_quen_activi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ActivityPulse threshold drift and integrity digest."""
        usr_quen_activi_breaches = [x for x in usr_quen_activi_obs if x < 14.0 or x > 174.0]
        usr_quen_activi_digest_src = f"USR:quen:ActivityPulse:{len(usr_quen_activi_obs)}:{len(usr_quen_activi_breaches)}"
        usr_quen_activi_digest = hashlib.sha256(usr_quen_activi_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_quen_activi_ratio = round(len(usr_quen_activi_breaches) / float(len(usr_quen_activi_obs)), 4) if usr_quen_activi_obs else 0.0
        return {
            "entity": "ActivityPulse",
            "total": len(usr_quen_activi_obs),
            "breaches": len(usr_quen_activi_breaches),
            "breach_ratio": usr_quen_activi_ratio,
            "digest": usr_quen_activi_digest,
        }

    def filter_activity_pulse_above_quen(self, min_session_age: float = 21.0) -> List[UsersQueryEngineActivityPulseRecord]:
        """Return ActivityPulse records in query_engine where session_age_quen >= threshold."""
        return [r for r in self._usr_quen_activi_registry.values() if r.session_age_quen >= min_session_age]

    def export_activity_pulse_snapshot_quen(self) -> str:
        """Serialize ActivityPulse query_engine registry state as JSON snapshot."""
        usr_quen_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_quen_stage,
                "session_age": r.session_age_quen,
                "score": r.compute_activity_pulse_score_quen(),
            }
            for r in self._usr_quen_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "query_engine", "entity": "ActivityPulse", "rows": usr_quen_activi_rows}, indent=2)

@dataclass
class UsersQueryEngineProfilePrefsRecord:
    """Advanced Query Engine record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_quen_stage: str = "ARCHIVED"
    trust_score_quen: float = 28.4
    usr_quen_profil_tags: List[str] = field(default_factory=lambda: ["USR", "quen", "profile_prefs"])
    usr_quen_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_quen(self, weight: float = 1.77) -> float:
        """Evaluate quen weighted trust_score score for ProfilePrefs."""
        usr_quen_profil_raw = (self.trust_score_quen * weight) + 3.4
        usr_quen_profil_clamped = max(25.0, min(53.0, usr_quen_profil_raw))
        return round(usr_quen_profil_clamped, 4)

    def validate_profile_prefs_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs query_engine invariants and trust_score bounds [25.0, 53.0]."""
        usr_quen_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_quen_profil_issues.append("USR-quen-04: missing profile_prefs_id")
        if self.trust_score_quen < 25.0 or self.trust_score_quen > 53.0:
            usr_quen_profil_issues.append(f"USR-quen-04: trust_score={self.trust_score_quen} outside [25.0, 53.0]")
        if self.users_quen_stage not in USR_QUERY_ENGINE_STATES:
            usr_quen_profil_issues.append(f"USR-quen-04: invalid stage {self.users_quen_stage}")
        return len(usr_quen_profil_issues) == 0, usr_quen_profil_issues


class UsersQueryEngineProfilePrefsProcessor:
    """Advanced Query Engine processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 53
    USR_PROFILE_PREFS_FACTOR = 1.77

    def __init__(self):
        self._usr_quen_profil_registry: Dict[str, UsersQueryEngineProfilePrefsRecord] = {}
        self._usr_quen_profil_audit: List[str] = []

    def upsert_profile_prefs_quen(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersQueryEngineProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in query_engine."""
        usr_quen_profil_rec = UsersQueryEngineProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_quen_stage=stage,
            trust_score_quen=float(value),
        )
        self._usr_quen_profil_registry[rec_id] = usr_quen_profil_rec
        self._usr_quen_profil_audit.append(f"USR:quen:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_quen_profil_rec

    def entropy_profile_prefs_buckets(self, usr_quen_profil_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for ProfilePrefs."""
        if not usr_quen_profil_points:
            return {"entity": "ProfilePrefs", "mode": "entropy_quen", "entropy": 0.0, "bins": bins}
        usr_quen_profil_lo, usr_quen_profil_hi = min(usr_quen_profil_points), max(usr_quen_profil_points)
        usr_quen_profil_span = (usr_quen_profil_hi - usr_quen_profil_lo) or 1.0
        usr_quen_profil_hist = [0] * bins
        for usr_quen_profil_p in usr_quen_profil_points:
            usr_quen_profil_bi = min(bins - 1, int(((usr_quen_profil_p - usr_quen_profil_lo) / usr_quen_profil_span) * bins))
            usr_quen_profil_hist[usr_quen_profil_bi] += 1
        usr_quen_profil_tot = float(len(usr_quen_profil_points))
        usr_quen_profil_ent = -sum((c / usr_quen_profil_tot) * math.log2(c / usr_quen_profil_tot) for c in usr_quen_profil_hist if c > 0)
        return {
            "entity": "ProfilePrefs",
            "bins": usr_quen_profil_hist,
            "entropy": round(usr_quen_profil_ent, 4),
        }

    def filter_profile_prefs_above_quen(self, min_trust_score: float = 35.5) -> List[UsersQueryEngineProfilePrefsRecord]:
        """Return ProfilePrefs records in query_engine where trust_score_quen >= threshold."""
        return [r for r in self._usr_quen_profil_registry.values() if r.trust_score_quen >= min_trust_score]

    def export_profile_prefs_snapshot_quen(self) -> str:
        """Serialize ProfilePrefs query_engine registry state as JSON snapshot."""
        usr_quen_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_quen_stage,
                "trust_score": r.trust_score_quen,
                "score": r.compute_profile_prefs_score_quen(),
            }
            for r in self._usr_quen_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "query_engine", "entity": "ProfilePrefs", "rows": usr_quen_profil_rows}, indent=2)

@dataclass
class UsersQueryEngineRoleLinkRecord:
    """Advanced Query Engine record for RoleLink in Users (USR)."""
    role_link_id: str
    users_quen_stage: str = "PENDING"
    login_streak_quen: float = 13.4
    usr_quen_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "quen", "role_link"])
    usr_quen_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_quen(self, weight: float = 1.09) -> float:
        """Evaluate quen weighted login_streak score for RoleLink."""
        usr_quen_role_l_raw = (self.login_streak_quen * weight) + 2.4
        usr_quen_role_l_clamped = max(11.0, min(82.0, usr_quen_role_l_raw))
        return round(usr_quen_role_l_clamped, 4)

    def validate_role_link_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink query_engine invariants and login_streak bounds [11.0, 82.0]."""
        usr_quen_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_quen_role_l_issues.append("USR-quen-05: missing role_link_id")
        if self.login_streak_quen < 11.0 or self.login_streak_quen > 82.0:
            usr_quen_role_l_issues.append(f"USR-quen-05: login_streak={self.login_streak_quen} outside [11.0, 82.0]")
        if self.users_quen_stage not in USR_QUERY_ENGINE_STATES:
            usr_quen_role_l_issues.append(f"USR-quen-05: invalid stage {self.users_quen_stage}")
        return len(usr_quen_role_l_issues) == 0, usr_quen_role_l_issues


class UsersQueryEngineRoleLinkProcessor:
    """Advanced Query Engine processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 82
    USR_ROLE_LINK_FACTOR = 1.09

    def __init__(self):
        self._usr_quen_role_l_registry: Dict[str, UsersQueryEngineRoleLinkRecord] = {}
        self._usr_quen_role_l_audit: List[str] = []

    def upsert_role_link_quen(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersQueryEngineRoleLinkRecord:
        """Create or update RoleLink record with login_streak in query_engine."""
        usr_quen_role_l_rec = UsersQueryEngineRoleLinkRecord(
            role_link_id=rec_id,
            users_quen_stage=stage,
            login_streak_quen=float(value),
        )
        self._usr_quen_role_l_registry[rec_id] = usr_quen_role_l_rec
        self._usr_quen_role_l_audit.append(f"USR:quen:RoleLink:{rec_id}={value:.2f}")
        return usr_quen_role_l_rec

    def evaluate_role_link_cohort(self, usr_quen_role_l_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleLink cohort dispersion and z-score outlier count."""
        if not usr_quen_role_l_samples:
            return {"entity": "RoleLink", "mode": "zscore_quen", "count": 0, "mean": 0.0, "outliers": 0}
        usr_quen_role_l_scaled = [round((v * self.USR_ROLE_LINK_FACTOR) + 2.4, 4) for v in usr_quen_role_l_samples]
        usr_quen_role_l_n = len(usr_quen_role_l_scaled)
        usr_quen_role_l_mean = sum(usr_quen_role_l_scaled) / float(usr_quen_role_l_n)
        usr_quen_role_l_var = sum((x - usr_quen_role_l_mean) ** 2 for x in usr_quen_role_l_scaled) / float(usr_quen_role_l_n)
        usr_quen_role_l_std = math.sqrt(usr_quen_role_l_var) or 1e-6
        usr_quen_role_l_outliers = sum(1 for x in usr_quen_role_l_scaled if abs(x - usr_quen_role_l_mean) > 2.0 * usr_quen_role_l_std)
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "count": usr_quen_role_l_n,
            "mean": round(usr_quen_role_l_mean, 4),
            "std_dev": round(usr_quen_role_l_std, 4),
            "outliers": usr_quen_role_l_outliers,
        }

    def filter_role_link_above_quen(self, min_login_streak: float = 25.0) -> List[UsersQueryEngineRoleLinkRecord]:
        """Return RoleLink records in query_engine where login_streak_quen >= threshold."""
        return [r for r in self._usr_quen_role_l_registry.values() if r.login_streak_quen >= min_login_streak]

    def export_role_link_snapshot_quen(self) -> str:
        """Serialize RoleLink query_engine registry state as JSON snapshot."""
        usr_quen_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_quen_stage,
                "login_streak": r.login_streak_quen,
                "score": r.compute_role_link_score_quen(),
            }
            for r in self._usr_quen_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "query_engine", "entity": "RoleLink", "rows": usr_quen_role_l_rows}, indent=2)

@dataclass
class UsersQueryEngineDeactivateLogRecord:
    """Advanced Query Engine record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_quen_stage: str = "ACTIVE"
    failed_cnt_quen: float = 23.4
    usr_quen_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "quen", "deactivate_log"])
    usr_quen_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_quen(self, weight: float = 1.26) -> float:
        """Evaluate quen weighted failed_cnt score for DeactivateLog."""
        usr_quen_deacti_raw = (self.failed_cnt_quen * weight) + 1.4
        usr_quen_deacti_clamped = max(22.0, min(111.0, usr_quen_deacti_raw))
        return round(usr_quen_deacti_clamped, 4)

    def validate_deactivate_log_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog query_engine invariants and failed_cnt bounds [22.0, 111.0]."""
        usr_quen_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_quen_deacti_issues.append("USR-quen-06: missing deactivate_log_id")
        if self.failed_cnt_quen < 22.0 or self.failed_cnt_quen > 111.0:
            usr_quen_deacti_issues.append(f"USR-quen-06: failed_cnt={self.failed_cnt_quen} outside [22.0, 111.0]")
        if self.users_quen_stage not in USR_QUERY_ENGINE_STATES:
            usr_quen_deacti_issues.append(f"USR-quen-06: invalid stage {self.users_quen_stage}")
        return len(usr_quen_deacti_issues) == 0, usr_quen_deacti_issues


class UsersQueryEngineDeactivateLogProcessor:
    """Advanced Query Engine processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 111
    USR_DEACTIVATE_LOG_FACTOR = 1.26

    def __init__(self):
        self._usr_quen_deacti_registry: Dict[str, UsersQueryEngineDeactivateLogRecord] = {}
        self._usr_quen_deacti_audit: List[str] = []

    def upsert_deactivate_log_quen(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersQueryEngineDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in query_engine."""
        usr_quen_deacti_rec = UsersQueryEngineDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_quen_stage=stage,
            failed_cnt_quen=float(value),
        )
        self._usr_quen_deacti_registry[rec_id] = usr_quen_deacti_rec
        self._usr_quen_deacti_audit.append(f"USR:quen:DeactivateLog:{rec_id}={value:.2f}")
        return usr_quen_deacti_rec

    def smooth_deactivate_log_series(self, usr_quen_deacti_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over DeactivateLog failed_cnt time series."""
        if not usr_quen_deacti_series:
            return {"entity": "DeactivateLog", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        usr_quen_deacti_ema = usr_quen_deacti_series[0] * self.USR_DEACTIVATE_LOG_FACTOR
        usr_quen_deacti_prev = usr_quen_deacti_ema
        for usr_quen_deacti_pt in usr_quen_deacti_series[1:]:
            usr_quen_deacti_prev = usr_quen_deacti_ema
            usr_quen_deacti_adj = (usr_quen_deacti_pt * self.USR_DEACTIVATE_LOG_FACTOR) + 1.4
            usr_quen_deacti_ema = (alpha * usr_quen_deacti_adj) + ((1.0 - alpha) * usr_quen_deacti_ema)
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "ema": round(usr_quen_deacti_ema, 4),
            "slope": round(usr_quen_deacti_ema - usr_quen_deacti_prev, 4),
        }

    def filter_deactivate_log_above_quen(self, min_failed_cnt: float = 39.5) -> List[UsersQueryEngineDeactivateLogRecord]:
        """Return DeactivateLog records in query_engine where failed_cnt_quen >= threshold."""
        return [r for r in self._usr_quen_deacti_registry.values() if r.failed_cnt_quen >= min_failed_cnt]

    def export_deactivate_log_snapshot_quen(self) -> str:
        """Serialize DeactivateLog query_engine registry state as JSON snapshot."""
        usr_quen_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_quen_stage,
                "failed_cnt": r.failed_cnt_quen,
                "score": r.compute_deactivate_log_score_quen(),
            }
            for r in self._usr_quen_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "query_engine", "entity": "DeactivateLog", "rows": usr_quen_deacti_rows}, indent=2)
