"""Enterprise LMS Users: Analytical Report Aggregator.

Domain Code: USR | Module: users.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_REPORT_AGGREGATOR_VERSION = "2.6.1"
USR_REPORT_AGGREGATOR_SEED = 401
USR_REPORT_AGGREGATOR_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_REPORT_AGGREGATOR_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersReportAggregatorDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.26
    failed_cnt: float = 1.55
    session_age: float = 51.0
    trust_score: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_report_aggregator_401"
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

class UsersReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Users (USR)."""

    def __init__(self, capacity: int = 101):
        self.capacity = capacity
        self._users_report_aggregator_items: Dict[str, UsersReportAggregatorDescriptor] = {}
        self._users_report_aggregator_events: List[str] = []

    def register_account_core_usr(self, item: UsersReportAggregatorDescriptor) -> UsersReportAggregatorDescriptor:
        """Register AccountCore descriptor inside Users report_aggregator."""
        uid = item.users_uid
        self._users_report_aggregator_items[uid] = item
        self._users_report_aggregator_events.append(f"USR:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_report_aggregator_items.values())
        if not items:
            return {"domain": "users", "archetype": "report_aggregator", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "report_aggregator",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersReportAggregatorAccountCoreRecord:
    """Analytical Report Aggregator record for AccountCore in Users (USR)."""
    account_core_id: str
    users_reag_stage: str = "PENDING"
    login_streak_reag: float = 4.8
    usr_reag_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "reag", "account_core"])
    usr_reag_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_reag(self, weight: float = 1.61) -> float:
        """Evaluate reag weighted login_streak score for AccountCore."""
        usr_reag_accoun_raw = (self.login_streak_reag * weight) + 2.8
        usr_reag_accoun_clamped = max(2.0, min(151.0, usr_reag_accoun_raw))
        return round(usr_reag_accoun_clamped, 4)

    def validate_account_core_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore report_aggregator invariants and login_streak bounds [2.0, 151.0]."""
        usr_reag_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_reag_accoun_issues.append("USR-reag-01: missing account_core_id")
        if self.login_streak_reag < 2.0 or self.login_streak_reag > 151.0:
            usr_reag_accoun_issues.append(f"USR-reag-01: login_streak={self.login_streak_reag} outside [2.0, 151.0]")
        if self.users_reag_stage not in USR_REPORT_AGGREGATOR_STATES:
            usr_reag_accoun_issues.append(f"USR-reag-01: invalid stage {self.users_reag_stage}")
        return len(usr_reag_accoun_issues) == 0, usr_reag_accoun_issues


class UsersReportAggregatorAccountCoreProcessor:
    """Analytical Report Aggregator processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 151
    USR_ACCOUNT_CORE_FACTOR = 1.61

    def __init__(self):
        self._usr_reag_accoun_registry: Dict[str, UsersReportAggregatorAccountCoreRecord] = {}
        self._usr_reag_accoun_audit: List[str] = []

    def upsert_account_core_reag(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersReportAggregatorAccountCoreRecord:
        """Create or update AccountCore record with login_streak in report_aggregator."""
        usr_reag_accoun_rec = UsersReportAggregatorAccountCoreRecord(
            account_core_id=rec_id,
            users_reag_stage=stage,
            login_streak_reag=float(value),
        )
        self._usr_reag_accoun_registry[rec_id] = usr_reag_accoun_rec
        self._usr_reag_accoun_audit.append(f"USR:reag:AccountCore:{rec_id}={value:.2f}")
        return usr_reag_accoun_rec

    def smooth_account_core_series(self, usr_reag_accoun_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over AccountCore login_streak time series."""
        if not usr_reag_accoun_series:
            return {"entity": "AccountCore", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        usr_reag_accoun_ema = usr_reag_accoun_series[0] * self.USR_ACCOUNT_CORE_FACTOR
        usr_reag_accoun_prev = usr_reag_accoun_ema
        for usr_reag_accoun_pt in usr_reag_accoun_series[1:]:
            usr_reag_accoun_prev = usr_reag_accoun_ema
            usr_reag_accoun_adj = (usr_reag_accoun_pt * self.USR_ACCOUNT_CORE_FACTOR) + 2.8
            usr_reag_accoun_ema = (alpha * usr_reag_accoun_adj) + ((1.0 - alpha) * usr_reag_accoun_ema)
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "ema": round(usr_reag_accoun_ema, 4),
            "slope": round(usr_reag_accoun_ema - usr_reag_accoun_prev, 4),
        }

    def filter_account_core_above_reag(self, min_login_streak: float = 2.0) -> List[UsersReportAggregatorAccountCoreRecord]:
        """Return AccountCore records in report_aggregator where login_streak_reag >= threshold."""
        return [r for r in self._usr_reag_accoun_registry.values() if r.login_streak_reag >= min_login_streak]

    def export_account_core_snapshot_reag(self) -> str:
        """Serialize AccountCore report_aggregator registry state as JSON snapshot."""
        usr_reag_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_reag_stage,
                "login_streak": r.login_streak_reag,
                "score": r.compute_account_core_score_reag(),
            }
            for r in self._usr_reag_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "report_aggregator", "entity": "AccountCore", "rows": usr_reag_accoun_rows}, indent=2)

@dataclass
class UsersReportAggregatorLockoutGuardRecord:
    """Analytical Report Aggregator record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_reag_stage: str = "ACTIVE"
    failed_cnt_reag: float = 13.6
    usr_reag_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "reag", "lockout_guard"])
    usr_reag_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_reag(self, weight: float = 1.78) -> float:
        """Evaluate reag weighted failed_cnt score for LockoutGuard."""
        usr_reag_lockou_raw = (self.failed_cnt_reag * weight) + 0.6
        usr_reag_lockou_clamped = max(13.0, min(180.0, usr_reag_lockou_raw))
        return round(usr_reag_lockou_clamped, 4)

    def validate_lockout_guard_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard report_aggregator invariants and failed_cnt bounds [13.0, 180.0]."""
        usr_reag_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_reag_lockou_issues.append("USR-reag-02: missing lockout_guard_id")
        if self.failed_cnt_reag < 13.0 or self.failed_cnt_reag > 180.0:
            usr_reag_lockou_issues.append(f"USR-reag-02: failed_cnt={self.failed_cnt_reag} outside [13.0, 180.0]")
        if self.users_reag_stage not in USR_REPORT_AGGREGATOR_STATES:
            usr_reag_lockou_issues.append(f"USR-reag-02: invalid stage {self.users_reag_stage}")
        return len(usr_reag_lockou_issues) == 0, usr_reag_lockou_issues


class UsersReportAggregatorLockoutGuardProcessor:
    """Analytical Report Aggregator processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 180
    USR_LOCKOUT_GUARD_FACTOR = 1.78

    def __init__(self):
        self._usr_reag_lockou_registry: Dict[str, UsersReportAggregatorLockoutGuardRecord] = {}
        self._usr_reag_lockou_audit: List[str] = []

    def upsert_lockout_guard_reag(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersReportAggregatorLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in report_aggregator."""
        usr_reag_lockou_rec = UsersReportAggregatorLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_reag_stage=stage,
            failed_cnt_reag=float(value),
        )
        self._usr_reag_lockou_registry[rec_id] = usr_reag_lockou_rec
        self._usr_reag_lockou_audit.append(f"USR:reag:LockoutGuard:{rec_id}={value:.2f}")
        return usr_reag_lockou_rec

    def quantiles_lockout_guard_band(self, usr_reag_lockou_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LockoutGuard failed_cnt."""
        if not usr_reag_lockou_values:
            return {"entity": "LockoutGuard", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_reag_lockou_sorted = sorted(round(v * self.USR_LOCKOUT_GUARD_FACTOR + 0.6, 4) for v in usr_reag_lockou_values)
        usr_reag_lockou_k = len(usr_reag_lockou_sorted) - 1
        usr_reag_lockou_p25 = usr_reag_lockou_sorted[int(0.25 * usr_reag_lockou_k)]
        usr_reag_lockou_p50 = usr_reag_lockou_sorted[int(0.50 * usr_reag_lockou_k)]
        usr_reag_lockou_p90 = usr_reag_lockou_sorted[int(0.90 * usr_reag_lockou_k)]
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "p25": usr_reag_lockou_p25,
            "p50": usr_reag_lockou_p50,
            "p90": usr_reag_lockou_p90,
        }

    def filter_lockout_guard_above_reag(self, min_failed_cnt: float = 16.5) -> List[UsersReportAggregatorLockoutGuardRecord]:
        """Return LockoutGuard records in report_aggregator where failed_cnt_reag >= threshold."""
        return [r for r in self._usr_reag_lockou_registry.values() if r.failed_cnt_reag >= min_failed_cnt]

    def export_lockout_guard_snapshot_reag(self) -> str:
        """Serialize LockoutGuard report_aggregator registry state as JSON snapshot."""
        usr_reag_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_reag_stage,
                "failed_cnt": r.failed_cnt_reag,
                "score": r.compute_lockout_guard_score_reag(),
            }
            for r in self._usr_reag_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "report_aggregator", "entity": "LockoutGuard", "rows": usr_reag_lockou_rows}, indent=2)

@dataclass
class UsersReportAggregatorActivityPulseRecord:
    """Analytical Report Aggregator record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_reag_stage: str = "LOCKED"
    session_age_reag: float = 27.1
    usr_reag_activi_tags: List[str] = field(default_factory=lambda: ["USR", "reag", "activity_pulse"])
    usr_reag_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_reag(self, weight: float = 1.1) -> float:
        """Evaluate reag weighted session_age score for ActivityPulse."""
        usr_reag_activi_raw = (self.session_age_reag * weight) + 3.1
        usr_reag_activi_clamped = max(24.0, min(59.0, usr_reag_activi_raw))
        return round(usr_reag_activi_clamped, 4)

    def validate_activity_pulse_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse report_aggregator invariants and session_age bounds [24.0, 59.0]."""
        usr_reag_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_reag_activi_issues.append("USR-reag-03: missing activity_pulse_id")
        if self.session_age_reag < 24.0 or self.session_age_reag > 59.0:
            usr_reag_activi_issues.append(f"USR-reag-03: session_age={self.session_age_reag} outside [24.0, 59.0]")
        if self.users_reag_stage not in USR_REPORT_AGGREGATOR_STATES:
            usr_reag_activi_issues.append(f"USR-reag-03: invalid stage {self.users_reag_stage}")
        return len(usr_reag_activi_issues) == 0, usr_reag_activi_issues


class UsersReportAggregatorActivityPulseProcessor:
    """Analytical Report Aggregator processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 59
    USR_ACTIVITY_PULSE_FACTOR = 1.1

    def __init__(self):
        self._usr_reag_activi_registry: Dict[str, UsersReportAggregatorActivityPulseRecord] = {}
        self._usr_reag_activi_audit: List[str] = []

    def upsert_activity_pulse_reag(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersReportAggregatorActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in report_aggregator."""
        usr_reag_activi_rec = UsersReportAggregatorActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_reag_stage=stage,
            session_age_reag=float(value),
        )
        self._usr_reag_activi_registry[rec_id] = usr_reag_activi_rec
        self._usr_reag_activi_audit.append(f"USR:reag:ActivityPulse:{rec_id}={value:.2f}")
        return usr_reag_activi_rec

    def audit_activity_pulse_drift(self, usr_reag_activi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ActivityPulse threshold drift and integrity digest."""
        usr_reag_activi_breaches = [x for x in usr_reag_activi_obs if x < 24.0 or x > 59.0]
        usr_reag_activi_digest_src = f"USR:reag:ActivityPulse:{len(usr_reag_activi_obs)}:{len(usr_reag_activi_breaches)}"
        usr_reag_activi_digest = hashlib.sha256(usr_reag_activi_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_reag_activi_ratio = round(len(usr_reag_activi_breaches) / float(len(usr_reag_activi_obs)), 4) if usr_reag_activi_obs else 0.0
        return {
            "entity": "ActivityPulse",
            "total": len(usr_reag_activi_obs),
            "breaches": len(usr_reag_activi_breaches),
            "breach_ratio": usr_reag_activi_ratio,
            "digest": usr_reag_activi_digest,
        }

    def filter_activity_pulse_above_reag(self, min_session_age: float = 31.0) -> List[UsersReportAggregatorActivityPulseRecord]:
        """Return ActivityPulse records in report_aggregator where session_age_reag >= threshold."""
        return [r for r in self._usr_reag_activi_registry.values() if r.session_age_reag >= min_session_age]

    def export_activity_pulse_snapshot_reag(self) -> str:
        """Serialize ActivityPulse report_aggregator registry state as JSON snapshot."""
        usr_reag_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_reag_stage,
                "session_age": r.session_age_reag,
                "score": r.compute_activity_pulse_score_reag(),
            }
            for r in self._usr_reag_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "report_aggregator", "entity": "ActivityPulse", "rows": usr_reag_activi_rows}, indent=2)

@dataclass
class UsersReportAggregatorProfilePrefsRecord:
    """Analytical Report Aggregator record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_reag_stage: str = "ARCHIVED"
    trust_score_reag: float = 10.9
    usr_reag_profil_tags: List[str] = field(default_factory=lambda: ["USR", "reag", "profile_prefs"])
    usr_reag_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_reag(self, weight: float = 1.27) -> float:
        """Evaluate reag weighted trust_score score for ProfilePrefs."""
        usr_reag_profil_raw = (self.trust_score_reag * weight) + 0.9
        usr_reag_profil_clamped = max(10.0, min(88.0, usr_reag_profil_raw))
        return round(usr_reag_profil_clamped, 4)

    def validate_profile_prefs_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs report_aggregator invariants and trust_score bounds [10.0, 88.0]."""
        usr_reag_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_reag_profil_issues.append("USR-reag-04: missing profile_prefs_id")
        if self.trust_score_reag < 10.0 or self.trust_score_reag > 88.0:
            usr_reag_profil_issues.append(f"USR-reag-04: trust_score={self.trust_score_reag} outside [10.0, 88.0]")
        if self.users_reag_stage not in USR_REPORT_AGGREGATOR_STATES:
            usr_reag_profil_issues.append(f"USR-reag-04: invalid stage {self.users_reag_stage}")
        return len(usr_reag_profil_issues) == 0, usr_reag_profil_issues


class UsersReportAggregatorProfilePrefsProcessor:
    """Analytical Report Aggregator processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 88
    USR_PROFILE_PREFS_FACTOR = 1.27

    def __init__(self):
        self._usr_reag_profil_registry: Dict[str, UsersReportAggregatorProfilePrefsRecord] = {}
        self._usr_reag_profil_audit: List[str] = []

    def upsert_profile_prefs_reag(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersReportAggregatorProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in report_aggregator."""
        usr_reag_profil_rec = UsersReportAggregatorProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_reag_stage=stage,
            trust_score_reag=float(value),
        )
        self._usr_reag_profil_registry[rec_id] = usr_reag_profil_rec
        self._usr_reag_profil_audit.append(f"USR:reag:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_reag_profil_rec

    def entropy_profile_prefs_buckets(self, usr_reag_profil_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for ProfilePrefs."""
        if not usr_reag_profil_points:
            return {"entity": "ProfilePrefs", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        usr_reag_profil_lo, usr_reag_profil_hi = min(usr_reag_profil_points), max(usr_reag_profil_points)
        usr_reag_profil_span = (usr_reag_profil_hi - usr_reag_profil_lo) or 1.0
        usr_reag_profil_hist = [0] * bins
        for usr_reag_profil_p in usr_reag_profil_points:
            usr_reag_profil_bi = min(bins - 1, int(((usr_reag_profil_p - usr_reag_profil_lo) / usr_reag_profil_span) * bins))
            usr_reag_profil_hist[usr_reag_profil_bi] += 1
        usr_reag_profil_tot = float(len(usr_reag_profil_points))
        usr_reag_profil_ent = -sum((c / usr_reag_profil_tot) * math.log2(c / usr_reag_profil_tot) for c in usr_reag_profil_hist if c > 0)
        return {
            "entity": "ProfilePrefs",
            "bins": usr_reag_profil_hist,
            "entropy": round(usr_reag_profil_ent, 4),
        }

    def filter_profile_prefs_above_reag(self, min_trust_score: float = 20.5) -> List[UsersReportAggregatorProfilePrefsRecord]:
        """Return ProfilePrefs records in report_aggregator where trust_score_reag >= threshold."""
        return [r for r in self._usr_reag_profil_registry.values() if r.trust_score_reag >= min_trust_score]

    def export_profile_prefs_snapshot_reag(self) -> str:
        """Serialize ProfilePrefs report_aggregator registry state as JSON snapshot."""
        usr_reag_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_reag_stage,
                "trust_score": r.trust_score_reag,
                "score": r.compute_profile_prefs_score_reag(),
            }
            for r in self._usr_reag_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "report_aggregator", "entity": "ProfilePrefs", "rows": usr_reag_profil_rows}, indent=2)

@dataclass
class UsersReportAggregatorRoleLinkRecord:
    """Analytical Report Aggregator record for RoleLink in Users (USR)."""
    role_link_id: str
    users_reag_stage: str = "PENDING"
    login_streak_reag: float = 24.4
    usr_reag_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "reag", "role_link"])
    usr_reag_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_reag(self, weight: float = 1.44) -> float:
        """Evaluate reag weighted login_streak score for RoleLink."""
        usr_reag_role_l_raw = (self.login_streak_reag * weight) + 3.4
        usr_reag_role_l_clamped = max(21.0, min(117.0, usr_reag_role_l_raw))
        return round(usr_reag_role_l_clamped, 4)

    def validate_role_link_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink report_aggregator invariants and login_streak bounds [21.0, 117.0]."""
        usr_reag_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_reag_role_l_issues.append("USR-reag-05: missing role_link_id")
        if self.login_streak_reag < 21.0 or self.login_streak_reag > 117.0:
            usr_reag_role_l_issues.append(f"USR-reag-05: login_streak={self.login_streak_reag} outside [21.0, 117.0]")
        if self.users_reag_stage not in USR_REPORT_AGGREGATOR_STATES:
            usr_reag_role_l_issues.append(f"USR-reag-05: invalid stage {self.users_reag_stage}")
        return len(usr_reag_role_l_issues) == 0, usr_reag_role_l_issues


class UsersReportAggregatorRoleLinkProcessor:
    """Analytical Report Aggregator processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 117
    USR_ROLE_LINK_FACTOR = 1.44

    def __init__(self):
        self._usr_reag_role_l_registry: Dict[str, UsersReportAggregatorRoleLinkRecord] = {}
        self._usr_reag_role_l_audit: List[str] = []

    def upsert_role_link_reag(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersReportAggregatorRoleLinkRecord:
        """Create or update RoleLink record with login_streak in report_aggregator."""
        usr_reag_role_l_rec = UsersReportAggregatorRoleLinkRecord(
            role_link_id=rec_id,
            users_reag_stage=stage,
            login_streak_reag=float(value),
        )
        self._usr_reag_role_l_registry[rec_id] = usr_reag_role_l_rec
        self._usr_reag_role_l_audit.append(f"USR:reag:RoleLink:{rec_id}={value:.2f}")
        return usr_reag_role_l_rec

    def evaluate_role_link_cohort(self, usr_reag_role_l_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleLink cohort dispersion and z-score outlier count."""
        if not usr_reag_role_l_samples:
            return {"entity": "RoleLink", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        usr_reag_role_l_scaled = [round((v * self.USR_ROLE_LINK_FACTOR) + 3.4, 4) for v in usr_reag_role_l_samples]
        usr_reag_role_l_n = len(usr_reag_role_l_scaled)
        usr_reag_role_l_mean = sum(usr_reag_role_l_scaled) / float(usr_reag_role_l_n)
        usr_reag_role_l_var = sum((x - usr_reag_role_l_mean) ** 2 for x in usr_reag_role_l_scaled) / float(usr_reag_role_l_n)
        usr_reag_role_l_std = math.sqrt(usr_reag_role_l_var) or 1e-6
        usr_reag_role_l_outliers = sum(1 for x in usr_reag_role_l_scaled if abs(x - usr_reag_role_l_mean) > 2.0 * usr_reag_role_l_std)
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "count": usr_reag_role_l_n,
            "mean": round(usr_reag_role_l_mean, 4),
            "std_dev": round(usr_reag_role_l_std, 4),
            "outliers": usr_reag_role_l_outliers,
        }

    def filter_role_link_above_reag(self, min_login_streak: float = 35.0) -> List[UsersReportAggregatorRoleLinkRecord]:
        """Return RoleLink records in report_aggregator where login_streak_reag >= threshold."""
        return [r for r in self._usr_reag_role_l_registry.values() if r.login_streak_reag >= min_login_streak]

    def export_role_link_snapshot_reag(self) -> str:
        """Serialize RoleLink report_aggregator registry state as JSON snapshot."""
        usr_reag_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_reag_stage,
                "login_streak": r.login_streak_reag,
                "score": r.compute_role_link_score_reag(),
            }
            for r in self._usr_reag_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "report_aggregator", "entity": "RoleLink", "rows": usr_reag_role_l_rows}, indent=2)

@dataclass
class UsersReportAggregatorDeactivateLogRecord:
    """Analytical Report Aggregator record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_reag_stage: str = "ACTIVE"
    failed_cnt_reag: float = 8.2
    usr_reag_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "reag", "deactivate_log"])
    usr_reag_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_reag(self, weight: float = 1.61) -> float:
        """Evaluate reag weighted failed_cnt score for DeactivateLog."""
        usr_reag_deacti_raw = (self.failed_cnt_reag * weight) + 1.2
        usr_reag_deacti_clamped = max(7.0, min(146.0, usr_reag_deacti_raw))
        return round(usr_reag_deacti_clamped, 4)

    def validate_deactivate_log_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog report_aggregator invariants and failed_cnt bounds [7.0, 146.0]."""
        usr_reag_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_reag_deacti_issues.append("USR-reag-06: missing deactivate_log_id")
        if self.failed_cnt_reag < 7.0 or self.failed_cnt_reag > 146.0:
            usr_reag_deacti_issues.append(f"USR-reag-06: failed_cnt={self.failed_cnt_reag} outside [7.0, 146.0]")
        if self.users_reag_stage not in USR_REPORT_AGGREGATOR_STATES:
            usr_reag_deacti_issues.append(f"USR-reag-06: invalid stage {self.users_reag_stage}")
        return len(usr_reag_deacti_issues) == 0, usr_reag_deacti_issues


class UsersReportAggregatorDeactivateLogProcessor:
    """Analytical Report Aggregator processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 146
    USR_DEACTIVATE_LOG_FACTOR = 1.61

    def __init__(self):
        self._usr_reag_deacti_registry: Dict[str, UsersReportAggregatorDeactivateLogRecord] = {}
        self._usr_reag_deacti_audit: List[str] = []

    def upsert_deactivate_log_reag(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersReportAggregatorDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in report_aggregator."""
        usr_reag_deacti_rec = UsersReportAggregatorDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_reag_stage=stage,
            failed_cnt_reag=float(value),
        )
        self._usr_reag_deacti_registry[rec_id] = usr_reag_deacti_rec
        self._usr_reag_deacti_audit.append(f"USR:reag:DeactivateLog:{rec_id}={value:.2f}")
        return usr_reag_deacti_rec

    def smooth_deactivate_log_series(self, usr_reag_deacti_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over DeactivateLog failed_cnt time series."""
        if not usr_reag_deacti_series:
            return {"entity": "DeactivateLog", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        usr_reag_deacti_ema = usr_reag_deacti_series[0] * self.USR_DEACTIVATE_LOG_FACTOR
        usr_reag_deacti_prev = usr_reag_deacti_ema
        for usr_reag_deacti_pt in usr_reag_deacti_series[1:]:
            usr_reag_deacti_prev = usr_reag_deacti_ema
            usr_reag_deacti_adj = (usr_reag_deacti_pt * self.USR_DEACTIVATE_LOG_FACTOR) + 1.2
            usr_reag_deacti_ema = (alpha * usr_reag_deacti_adj) + ((1.0 - alpha) * usr_reag_deacti_ema)
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "ema": round(usr_reag_deacti_ema, 4),
            "slope": round(usr_reag_deacti_ema - usr_reag_deacti_prev, 4),
        }

    def filter_deactivate_log_above_reag(self, min_failed_cnt: float = 24.5) -> List[UsersReportAggregatorDeactivateLogRecord]:
        """Return DeactivateLog records in report_aggregator where failed_cnt_reag >= threshold."""
        return [r for r in self._usr_reag_deacti_registry.values() if r.failed_cnt_reag >= min_failed_cnt]

    def export_deactivate_log_snapshot_reag(self) -> str:
        """Serialize DeactivateLog report_aggregator registry state as JSON snapshot."""
        usr_reag_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_reag_stage,
                "failed_cnt": r.failed_cnt_reag,
                "score": r.compute_deactivate_log_score_reag(),
            }
            for r in self._usr_reag_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "report_aggregator", "entity": "DeactivateLog", "rows": usr_reag_deacti_rows}, indent=2)
