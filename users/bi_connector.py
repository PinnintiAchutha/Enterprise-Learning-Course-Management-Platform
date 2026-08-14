"""Enterprise LMS Users: Business Intelligence Data Connector.

Domain Code: USR | Module: users.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_BI_CONNECTOR_VERSION = "2.6.5"
USR_BI_CONNECTOR_SEED = 485
USR_BI_CONNECTOR_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_BI_CONNECTOR_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersBiConnectorDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.6
    failed_cnt: float = 1.25
    session_age: float = 45.0
    trust_score: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_bi_connector_485"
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

class UsersBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Users (USR)."""

    def __init__(self, capacity: int = 185):
        self.capacity = capacity
        self._users_bi_connector_items: Dict[str, UsersBiConnectorDescriptor] = {}
        self._users_bi_connector_events: List[str] = []

    def register_account_core_usr(self, item: UsersBiConnectorDescriptor) -> UsersBiConnectorDescriptor:
        """Register AccountCore descriptor inside Users bi_connector."""
        uid = item.users_uid
        self._users_bi_connector_items[uid] = item
        self._users_bi_connector_events.append(f"USR:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_bi_connector_items.values())
        if not items:
            return {"domain": "users", "archetype": "bi_connector", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "bi_connector",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersBiConnectorAccountCoreRecord:
    """Business Intelligence Data Connector record for AccountCore in Users (USR)."""
    account_core_id: str
    users_bico_stage: str = "PENDING"
    login_streak_bico: float = 15.5
    usr_bico_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "bico", "account_core"])
    usr_bico_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_bico(self, weight: float = 1.6) -> float:
        """Evaluate bico weighted login_streak score for AccountCore."""
        usr_bico_accoun_raw = (self.login_streak_bico * weight) + 4.5
        usr_bico_accoun_clamped = max(11.0, min(85.0, usr_bico_accoun_raw))
        return round(usr_bico_accoun_clamped, 4)

    def validate_account_core_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore bi_connector invariants and login_streak bounds [11.0, 85.0]."""
        usr_bico_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_bico_accoun_issues.append("USR-bico-01: missing account_core_id")
        if self.login_streak_bico < 11.0 or self.login_streak_bico > 85.0:
            usr_bico_accoun_issues.append(f"USR-bico-01: login_streak={self.login_streak_bico} outside [11.0, 85.0]")
        if self.users_bico_stage not in USR_BI_CONNECTOR_STATES:
            usr_bico_accoun_issues.append(f"USR-bico-01: invalid stage {self.users_bico_stage}")
        return len(usr_bico_accoun_issues) == 0, usr_bico_accoun_issues


class UsersBiConnectorAccountCoreProcessor:
    """Business Intelligence Data Connector processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 85
    USR_ACCOUNT_CORE_FACTOR = 1.6

    def __init__(self):
        self._usr_bico_accoun_registry: Dict[str, UsersBiConnectorAccountCoreRecord] = {}
        self._usr_bico_accoun_audit: List[str] = []

    def upsert_account_core_bico(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersBiConnectorAccountCoreRecord:
        """Create or update AccountCore record with login_streak in bi_connector."""
        usr_bico_accoun_rec = UsersBiConnectorAccountCoreRecord(
            account_core_id=rec_id,
            users_bico_stage=stage,
            login_streak_bico=float(value),
        )
        self._usr_bico_accoun_registry[rec_id] = usr_bico_accoun_rec
        self._usr_bico_accoun_audit.append(f"USR:bico:AccountCore:{rec_id}={value:.2f}")
        return usr_bico_accoun_rec

    def audit_account_core_drift(self, usr_bico_accoun_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AccountCore threshold drift and integrity digest."""
        usr_bico_accoun_breaches = [x for x in usr_bico_accoun_obs if x < 11.0 or x > 85.0]
        usr_bico_accoun_digest_src = f"USR:bico:AccountCore:{len(usr_bico_accoun_obs)}:{len(usr_bico_accoun_breaches)}"
        usr_bico_accoun_digest = hashlib.sha256(usr_bico_accoun_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_bico_accoun_ratio = round(len(usr_bico_accoun_breaches) / float(len(usr_bico_accoun_obs)), 4) if usr_bico_accoun_obs else 0.0
        return {
            "entity": "AccountCore",
            "total": len(usr_bico_accoun_obs),
            "breaches": len(usr_bico_accoun_breaches),
            "breach_ratio": usr_bico_accoun_ratio,
            "digest": usr_bico_accoun_digest,
        }

    def filter_account_core_above_bico(self, min_login_streak: float = 11.0) -> List[UsersBiConnectorAccountCoreRecord]:
        """Return AccountCore records in bi_connector where login_streak_bico >= threshold."""
        return [r for r in self._usr_bico_accoun_registry.values() if r.login_streak_bico >= min_login_streak]

    def export_account_core_snapshot_bico(self) -> str:
        """Serialize AccountCore bi_connector registry state as JSON snapshot."""
        usr_bico_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_bico_stage,
                "login_streak": r.login_streak_bico,
                "score": r.compute_account_core_score_bico(),
            }
            for r in self._usr_bico_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "bi_connector", "entity": "AccountCore", "rows": usr_bico_accoun_rows}, indent=2)

@dataclass
class UsersBiConnectorLockoutGuardRecord:
    """Business Intelligence Data Connector record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_bico_stage: str = "ACTIVE"
    failed_cnt_bico: float = 23.3
    usr_bico_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "bico", "lockout_guard"])
    usr_bico_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_bico(self, weight: float = 1.77) -> float:
        """Evaluate bico weighted failed_cnt score for LockoutGuard."""
        usr_bico_lockou_raw = (self.failed_cnt_bico * weight) + 1.3
        usr_bico_lockou_clamped = max(22.0, min(114.0, usr_bico_lockou_raw))
        return round(usr_bico_lockou_clamped, 4)

    def validate_lockout_guard_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard bi_connector invariants and failed_cnt bounds [22.0, 114.0]."""
        usr_bico_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_bico_lockou_issues.append("USR-bico-02: missing lockout_guard_id")
        if self.failed_cnt_bico < 22.0 or self.failed_cnt_bico > 114.0:
            usr_bico_lockou_issues.append(f"USR-bico-02: failed_cnt={self.failed_cnt_bico} outside [22.0, 114.0]")
        if self.users_bico_stage not in USR_BI_CONNECTOR_STATES:
            usr_bico_lockou_issues.append(f"USR-bico-02: invalid stage {self.users_bico_stage}")
        return len(usr_bico_lockou_issues) == 0, usr_bico_lockou_issues


class UsersBiConnectorLockoutGuardProcessor:
    """Business Intelligence Data Connector processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 114
    USR_LOCKOUT_GUARD_FACTOR = 1.77

    def __init__(self):
        self._usr_bico_lockou_registry: Dict[str, UsersBiConnectorLockoutGuardRecord] = {}
        self._usr_bico_lockou_audit: List[str] = []

    def upsert_lockout_guard_bico(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersBiConnectorLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in bi_connector."""
        usr_bico_lockou_rec = UsersBiConnectorLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_bico_stage=stage,
            failed_cnt_bico=float(value),
        )
        self._usr_bico_lockou_registry[rec_id] = usr_bico_lockou_rec
        self._usr_bico_lockou_audit.append(f"USR:bico:LockoutGuard:{rec_id}={value:.2f}")
        return usr_bico_lockou_rec

    def entropy_lockout_guard_buckets(self, usr_bico_lockou_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LockoutGuard."""
        if not usr_bico_lockou_points:
            return {"entity": "LockoutGuard", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        usr_bico_lockou_lo, usr_bico_lockou_hi = min(usr_bico_lockou_points), max(usr_bico_lockou_points)
        usr_bico_lockou_span = (usr_bico_lockou_hi - usr_bico_lockou_lo) or 1.0
        usr_bico_lockou_hist = [0] * bins
        for usr_bico_lockou_p in usr_bico_lockou_points:
            usr_bico_lockou_bi = min(bins - 1, int(((usr_bico_lockou_p - usr_bico_lockou_lo) / usr_bico_lockou_span) * bins))
            usr_bico_lockou_hist[usr_bico_lockou_bi] += 1
        usr_bico_lockou_tot = float(len(usr_bico_lockou_points))
        usr_bico_lockou_ent = -sum((c / usr_bico_lockou_tot) * math.log2(c / usr_bico_lockou_tot) for c in usr_bico_lockou_hist if c > 0)
        return {
            "entity": "LockoutGuard",
            "bins": usr_bico_lockou_hist,
            "entropy": round(usr_bico_lockou_ent, 4),
        }

    def filter_lockout_guard_above_bico(self, min_failed_cnt: float = 25.5) -> List[UsersBiConnectorLockoutGuardRecord]:
        """Return LockoutGuard records in bi_connector where failed_cnt_bico >= threshold."""
        return [r for r in self._usr_bico_lockou_registry.values() if r.failed_cnt_bico >= min_failed_cnt]

    def export_lockout_guard_snapshot_bico(self) -> str:
        """Serialize LockoutGuard bi_connector registry state as JSON snapshot."""
        usr_bico_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_bico_stage,
                "failed_cnt": r.failed_cnt_bico,
                "score": r.compute_lockout_guard_score_bico(),
            }
            for r in self._usr_bico_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "bi_connector", "entity": "LockoutGuard", "rows": usr_bico_lockou_rows}, indent=2)

@dataclass
class UsersBiConnectorActivityPulseRecord:
    """Business Intelligence Data Connector record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_bico_stage: str = "LOCKED"
    session_age_bico: float = 10.8
    usr_bico_activi_tags: List[str] = field(default_factory=lambda: ["USR", "bico", "activity_pulse"])
    usr_bico_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_bico(self, weight: float = 1.09) -> float:
        """Evaluate bico weighted session_age score for ActivityPulse."""
        usr_bico_activi_raw = (self.session_age_bico * weight) + 2.8
        usr_bico_activi_clamped = max(8.0, min(143.0, usr_bico_activi_raw))
        return round(usr_bico_activi_clamped, 4)

    def validate_activity_pulse_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse bi_connector invariants and session_age bounds [8.0, 143.0]."""
        usr_bico_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_bico_activi_issues.append("USR-bico-03: missing activity_pulse_id")
        if self.session_age_bico < 8.0 or self.session_age_bico > 143.0:
            usr_bico_activi_issues.append(f"USR-bico-03: session_age={self.session_age_bico} outside [8.0, 143.0]")
        if self.users_bico_stage not in USR_BI_CONNECTOR_STATES:
            usr_bico_activi_issues.append(f"USR-bico-03: invalid stage {self.users_bico_stage}")
        return len(usr_bico_activi_issues) == 0, usr_bico_activi_issues


class UsersBiConnectorActivityPulseProcessor:
    """Business Intelligence Data Connector processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 143
    USR_ACTIVITY_PULSE_FACTOR = 1.09

    def __init__(self):
        self._usr_bico_activi_registry: Dict[str, UsersBiConnectorActivityPulseRecord] = {}
        self._usr_bico_activi_audit: List[str] = []

    def upsert_activity_pulse_bico(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersBiConnectorActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in bi_connector."""
        usr_bico_activi_rec = UsersBiConnectorActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_bico_stage=stage,
            session_age_bico=float(value),
        )
        self._usr_bico_activi_registry[rec_id] = usr_bico_activi_rec
        self._usr_bico_activi_audit.append(f"USR:bico:ActivityPulse:{rec_id}={value:.2f}")
        return usr_bico_activi_rec

    def evaluate_activity_pulse_cohort(self, usr_bico_activi_samples: List[float]) -> Dict[str, Any]:
        """Compute ActivityPulse cohort dispersion and z-score outlier count."""
        if not usr_bico_activi_samples:
            return {"entity": "ActivityPulse", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        usr_bico_activi_scaled = [round((v * self.USR_ACTIVITY_PULSE_FACTOR) + 2.8, 4) for v in usr_bico_activi_samples]
        usr_bico_activi_n = len(usr_bico_activi_scaled)
        usr_bico_activi_mean = sum(usr_bico_activi_scaled) / float(usr_bico_activi_n)
        usr_bico_activi_var = sum((x - usr_bico_activi_mean) ** 2 for x in usr_bico_activi_scaled) / float(usr_bico_activi_n)
        usr_bico_activi_std = math.sqrt(usr_bico_activi_var) or 1e-6
        usr_bico_activi_outliers = sum(1 for x in usr_bico_activi_scaled if abs(x - usr_bico_activi_mean) > 2.0 * usr_bico_activi_std)
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "count": usr_bico_activi_n,
            "mean": round(usr_bico_activi_mean, 4),
            "std_dev": round(usr_bico_activi_std, 4),
            "outliers": usr_bico_activi_outliers,
        }

    def filter_activity_pulse_above_bico(self, min_session_age: float = 15.0) -> List[UsersBiConnectorActivityPulseRecord]:
        """Return ActivityPulse records in bi_connector where session_age_bico >= threshold."""
        return [r for r in self._usr_bico_activi_registry.values() if r.session_age_bico >= min_session_age]

    def export_activity_pulse_snapshot_bico(self) -> str:
        """Serialize ActivityPulse bi_connector registry state as JSON snapshot."""
        usr_bico_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_bico_stage,
                "session_age": r.session_age_bico,
                "score": r.compute_activity_pulse_score_bico(),
            }
            for r in self._usr_bico_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "bi_connector", "entity": "ActivityPulse", "rows": usr_bico_activi_rows}, indent=2)

@dataclass
class UsersBiConnectorProfilePrefsRecord:
    """Business Intelligence Data Connector record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_bico_stage: str = "ARCHIVED"
    trust_score_bico: float = 23.3
    usr_bico_profil_tags: List[str] = field(default_factory=lambda: ["USR", "bico", "profile_prefs"])
    usr_bico_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_bico(self, weight: float = 1.26) -> float:
        """Evaluate bico weighted trust_score score for ProfilePrefs."""
        usr_bico_profil_raw = (self.trust_score_bico * weight) + 4.3
        usr_bico_profil_clamped = max(19.0, min(172.0, usr_bico_profil_raw))
        return round(usr_bico_profil_clamped, 4)

    def validate_profile_prefs_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs bi_connector invariants and trust_score bounds [19.0, 172.0]."""
        usr_bico_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_bico_profil_issues.append("USR-bico-04: missing profile_prefs_id")
        if self.trust_score_bico < 19.0 or self.trust_score_bico > 172.0:
            usr_bico_profil_issues.append(f"USR-bico-04: trust_score={self.trust_score_bico} outside [19.0, 172.0]")
        if self.users_bico_stage not in USR_BI_CONNECTOR_STATES:
            usr_bico_profil_issues.append(f"USR-bico-04: invalid stage {self.users_bico_stage}")
        return len(usr_bico_profil_issues) == 0, usr_bico_profil_issues


class UsersBiConnectorProfilePrefsProcessor:
    """Business Intelligence Data Connector processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 172
    USR_PROFILE_PREFS_FACTOR = 1.26

    def __init__(self):
        self._usr_bico_profil_registry: Dict[str, UsersBiConnectorProfilePrefsRecord] = {}
        self._usr_bico_profil_audit: List[str] = []

    def upsert_profile_prefs_bico(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersBiConnectorProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in bi_connector."""
        usr_bico_profil_rec = UsersBiConnectorProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_bico_stage=stage,
            trust_score_bico=float(value),
        )
        self._usr_bico_profil_registry[rec_id] = usr_bico_profil_rec
        self._usr_bico_profil_audit.append(f"USR:bico:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_bico_profil_rec

    def smooth_profile_prefs_series(self, usr_bico_profil_series: List[float], alpha: float = 0.23) -> Dict[str, Any]:
        """Apply exponential smoothing over ProfilePrefs trust_score time series."""
        if not usr_bico_profil_series:
            return {"entity": "ProfilePrefs", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        usr_bico_profil_ema = usr_bico_profil_series[0] * self.USR_PROFILE_PREFS_FACTOR
        usr_bico_profil_prev = usr_bico_profil_ema
        for usr_bico_profil_pt in usr_bico_profil_series[1:]:
            usr_bico_profil_prev = usr_bico_profil_ema
            usr_bico_profil_adj = (usr_bico_profil_pt * self.USR_PROFILE_PREFS_FACTOR) + 4.3
            usr_bico_profil_ema = (alpha * usr_bico_profil_adj) + ((1.0 - alpha) * usr_bico_profil_ema)
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "ema": round(usr_bico_profil_ema, 4),
            "slope": round(usr_bico_profil_ema - usr_bico_profil_prev, 4),
        }

    def filter_profile_prefs_above_bico(self, min_trust_score: float = 29.5) -> List[UsersBiConnectorProfilePrefsRecord]:
        """Return ProfilePrefs records in bi_connector where trust_score_bico >= threshold."""
        return [r for r in self._usr_bico_profil_registry.values() if r.trust_score_bico >= min_trust_score]

    def export_profile_prefs_snapshot_bico(self) -> str:
        """Serialize ProfilePrefs bi_connector registry state as JSON snapshot."""
        usr_bico_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_bico_stage,
                "trust_score": r.trust_score_bico,
                "score": r.compute_profile_prefs_score_bico(),
            }
            for r in self._usr_bico_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "bi_connector", "entity": "ProfilePrefs", "rows": usr_bico_profil_rows}, indent=2)

@dataclass
class UsersBiConnectorRoleLinkRecord:
    """Business Intelligence Data Connector record for RoleLink in Users (USR)."""
    role_link_id: str
    users_bico_stage: str = "PENDING"
    login_streak_bico: float = 6.1
    usr_bico_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "bico", "role_link"])
    usr_bico_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_bico(self, weight: float = 1.43) -> float:
        """Evaluate bico weighted login_streak score for RoleLink."""
        usr_bico_role_l_raw = (self.login_streak_bico * weight) + 1.1
        usr_bico_role_l_clamped = max(5.0, min(51.0, usr_bico_role_l_raw))
        return round(usr_bico_role_l_clamped, 4)

    def validate_role_link_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink bi_connector invariants and login_streak bounds [5.0, 51.0]."""
        usr_bico_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_bico_role_l_issues.append("USR-bico-05: missing role_link_id")
        if self.login_streak_bico < 5.0 or self.login_streak_bico > 51.0:
            usr_bico_role_l_issues.append(f"USR-bico-05: login_streak={self.login_streak_bico} outside [5.0, 51.0]")
        if self.users_bico_stage not in USR_BI_CONNECTOR_STATES:
            usr_bico_role_l_issues.append(f"USR-bico-05: invalid stage {self.users_bico_stage}")
        return len(usr_bico_role_l_issues) == 0, usr_bico_role_l_issues


class UsersBiConnectorRoleLinkProcessor:
    """Business Intelligence Data Connector processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 51
    USR_ROLE_LINK_FACTOR = 1.43

    def __init__(self):
        self._usr_bico_role_l_registry: Dict[str, UsersBiConnectorRoleLinkRecord] = {}
        self._usr_bico_role_l_audit: List[str] = []

    def upsert_role_link_bico(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersBiConnectorRoleLinkRecord:
        """Create or update RoleLink record with login_streak in bi_connector."""
        usr_bico_role_l_rec = UsersBiConnectorRoleLinkRecord(
            role_link_id=rec_id,
            users_bico_stage=stage,
            login_streak_bico=float(value),
        )
        self._usr_bico_role_l_registry[rec_id] = usr_bico_role_l_rec
        self._usr_bico_role_l_audit.append(f"USR:bico:RoleLink:{rec_id}={value:.2f}")
        return usr_bico_role_l_rec

    def quantiles_role_link_band(self, usr_bico_role_l_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleLink login_streak."""
        if not usr_bico_role_l_values:
            return {"entity": "RoleLink", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_bico_role_l_sorted = sorted(round(v * self.USR_ROLE_LINK_FACTOR + 1.1, 4) for v in usr_bico_role_l_values)
        usr_bico_role_l_k = len(usr_bico_role_l_sorted) - 1
        usr_bico_role_l_p25 = usr_bico_role_l_sorted[int(0.25 * usr_bico_role_l_k)]
        usr_bico_role_l_p50 = usr_bico_role_l_sorted[int(0.50 * usr_bico_role_l_k)]
        usr_bico_role_l_p90 = usr_bico_role_l_sorted[int(0.90 * usr_bico_role_l_k)]
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "p25": usr_bico_role_l_p25,
            "p50": usr_bico_role_l_p50,
            "p90": usr_bico_role_l_p90,
        }

    def filter_role_link_above_bico(self, min_login_streak: float = 19.0) -> List[UsersBiConnectorRoleLinkRecord]:
        """Return RoleLink records in bi_connector where login_streak_bico >= threshold."""
        return [r for r in self._usr_bico_role_l_registry.values() if r.login_streak_bico >= min_login_streak]

    def export_role_link_snapshot_bico(self) -> str:
        """Serialize RoleLink bi_connector registry state as JSON snapshot."""
        usr_bico_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_bico_stage,
                "login_streak": r.login_streak_bico,
                "score": r.compute_role_link_score_bico(),
            }
            for r in self._usr_bico_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "bi_connector", "entity": "RoleLink", "rows": usr_bico_role_l_rows}, indent=2)

@dataclass
class UsersBiConnectorDeactivateLogRecord:
    """Business Intelligence Data Connector record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_bico_stage: str = "ACTIVE"
    failed_cnt_bico: float = 18.6
    usr_bico_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "bico", "deactivate_log"])
    usr_bico_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_bico(self, weight: float = 1.6) -> float:
        """Evaluate bico weighted failed_cnt score for DeactivateLog."""
        usr_bico_deacti_raw = (self.failed_cnt_bico * weight) + 2.6
        usr_bico_deacti_clamped = max(16.0, min(80.0, usr_bico_deacti_raw))
        return round(usr_bico_deacti_clamped, 4)

    def validate_deactivate_log_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog bi_connector invariants and failed_cnt bounds [16.0, 80.0]."""
        usr_bico_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_bico_deacti_issues.append("USR-bico-06: missing deactivate_log_id")
        if self.failed_cnt_bico < 16.0 or self.failed_cnt_bico > 80.0:
            usr_bico_deacti_issues.append(f"USR-bico-06: failed_cnt={self.failed_cnt_bico} outside [16.0, 80.0]")
        if self.users_bico_stage not in USR_BI_CONNECTOR_STATES:
            usr_bico_deacti_issues.append(f"USR-bico-06: invalid stage {self.users_bico_stage}")
        return len(usr_bico_deacti_issues) == 0, usr_bico_deacti_issues


class UsersBiConnectorDeactivateLogProcessor:
    """Business Intelligence Data Connector processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 80
    USR_DEACTIVATE_LOG_FACTOR = 1.6

    def __init__(self):
        self._usr_bico_deacti_registry: Dict[str, UsersBiConnectorDeactivateLogRecord] = {}
        self._usr_bico_deacti_audit: List[str] = []

    def upsert_deactivate_log_bico(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersBiConnectorDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in bi_connector."""
        usr_bico_deacti_rec = UsersBiConnectorDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_bico_stage=stage,
            failed_cnt_bico=float(value),
        )
        self._usr_bico_deacti_registry[rec_id] = usr_bico_deacti_rec
        self._usr_bico_deacti_audit.append(f"USR:bico:DeactivateLog:{rec_id}={value:.2f}")
        return usr_bico_deacti_rec

    def audit_deactivate_log_drift(self, usr_bico_deacti_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeactivateLog threshold drift and integrity digest."""
        usr_bico_deacti_breaches = [x for x in usr_bico_deacti_obs if x < 16.0 or x > 80.0]
        usr_bico_deacti_digest_src = f"USR:bico:DeactivateLog:{len(usr_bico_deacti_obs)}:{len(usr_bico_deacti_breaches)}"
        usr_bico_deacti_digest = hashlib.sha256(usr_bico_deacti_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_bico_deacti_ratio = round(len(usr_bico_deacti_breaches) / float(len(usr_bico_deacti_obs)), 4) if usr_bico_deacti_obs else 0.0
        return {
            "entity": "DeactivateLog",
            "total": len(usr_bico_deacti_obs),
            "breaches": len(usr_bico_deacti_breaches),
            "breach_ratio": usr_bico_deacti_ratio,
            "digest": usr_bico_deacti_digest,
        }

    def filter_deactivate_log_above_bico(self, min_failed_cnt: float = 33.5) -> List[UsersBiConnectorDeactivateLogRecord]:
        """Return DeactivateLog records in bi_connector where failed_cnt_bico >= threshold."""
        return [r for r in self._usr_bico_deacti_registry.values() if r.failed_cnt_bico >= min_failed_cnt]

    def export_deactivate_log_snapshot_bico(self) -> str:
        """Serialize DeactivateLog bi_connector registry state as JSON snapshot."""
        usr_bico_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_bico_stage,
                "failed_cnt": r.failed_cnt_bico,
                "score": r.compute_deactivate_log_score_bico(),
            }
            for r in self._usr_bico_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "bi_connector", "entity": "DeactivateLog", "rows": usr_bico_deacti_rows}, indent=2)
