"""Enterprise LMS Users: Domain Event Bus Subscriber.

Domain Code: USR | Module: users.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
USR_EVENT_BUS_SUBSCRIBER_SEED = 380
USR_EVENT_BUS_SUBSCRIBER_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_EVENT_BUS_SUBSCRIBER_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersEventBusSubscriberDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.55
    failed_cnt: float = 2.0
    session_age: float = 30.0
    trust_score: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_event_bus_subscriber_380"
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

class UsersEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Users (USR)."""

    def __init__(self, capacity: int = 480):
        self.capacity = capacity
        self._users_event_bus_subscriber_items: Dict[str, UsersEventBusSubscriberDescriptor] = {}
        self._users_event_bus_subscriber_events: List[str] = []

    def register_account_core_usr(self, item: UsersEventBusSubscriberDescriptor) -> UsersEventBusSubscriberDescriptor:
        """Register AccountCore descriptor inside Users event_bus_subscriber."""
        uid = item.users_uid
        self._users_event_bus_subscriber_items[uid] = item
        self._users_event_bus_subscriber_events.append(f"USR:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "users", "archetype": "event_bus_subscriber", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersEventBusSubscriberAccountCoreRecord:
    """Domain Event Bus Subscriber record for AccountCore in Users (USR)."""
    account_core_id: str
    users_evbusu_stage: str = "PENDING"
    login_streak_evbusu: float = 7.2
    usr_evbusu_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "evbusu", "account_core"])
    usr_evbusu_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_evbusu(self, weight: float = 1.4) -> float:
        """Evaluate evbusu weighted login_streak score for AccountCore."""
        usr_evbusu_accoun_raw = (self.login_streak_evbusu * weight) + 1.2
        usr_evbusu_accoun_clamped = max(6.0, min(130.0, usr_evbusu_accoun_raw))
        return round(usr_evbusu_accoun_clamped, 4)

    def validate_account_core_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore event_bus_subscriber invariants and login_streak bounds [6.0, 130.0]."""
        usr_evbusu_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_evbusu_accoun_issues.append("USR-evbusu-01: missing account_core_id")
        if self.login_streak_evbusu < 6.0 or self.login_streak_evbusu > 130.0:
            usr_evbusu_accoun_issues.append(f"USR-evbusu-01: login_streak={self.login_streak_evbusu} outside [6.0, 130.0]")
        if self.users_evbusu_stage not in USR_EVENT_BUS_SUBSCRIBER_STATES:
            usr_evbusu_accoun_issues.append(f"USR-evbusu-01: invalid stage {self.users_evbusu_stage}")
        return len(usr_evbusu_accoun_issues) == 0, usr_evbusu_accoun_issues


class UsersEventBusSubscriberAccountCoreProcessor:
    """Domain Event Bus Subscriber processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 130
    USR_ACCOUNT_CORE_FACTOR = 1.4

    def __init__(self):
        self._usr_evbusu_accoun_registry: Dict[str, UsersEventBusSubscriberAccountCoreRecord] = {}
        self._usr_evbusu_accoun_audit: List[str] = []

    def upsert_account_core_evbusu(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersEventBusSubscriberAccountCoreRecord:
        """Create or update AccountCore record with login_streak in event_bus_subscriber."""
        usr_evbusu_accoun_rec = UsersEventBusSubscriberAccountCoreRecord(
            account_core_id=rec_id,
            users_evbusu_stage=stage,
            login_streak_evbusu=float(value),
        )
        self._usr_evbusu_accoun_registry[rec_id] = usr_evbusu_accoun_rec
        self._usr_evbusu_accoun_audit.append(f"USR:evbusu:AccountCore:{rec_id}={value:.2f}")
        return usr_evbusu_accoun_rec

    def audit_account_core_drift(self, usr_evbusu_accoun_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AccountCore threshold drift and integrity digest."""
        usr_evbusu_accoun_breaches = [x for x in usr_evbusu_accoun_obs if x < 6.0 or x > 130.0]
        usr_evbusu_accoun_digest_src = f"USR:evbusu:AccountCore:{len(usr_evbusu_accoun_obs)}:{len(usr_evbusu_accoun_breaches)}"
        usr_evbusu_accoun_digest = hashlib.sha256(usr_evbusu_accoun_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_evbusu_accoun_ratio = round(len(usr_evbusu_accoun_breaches) / float(len(usr_evbusu_accoun_obs)), 4) if usr_evbusu_accoun_obs else 0.0
        return {
            "entity": "AccountCore",
            "total": len(usr_evbusu_accoun_obs),
            "breaches": len(usr_evbusu_accoun_breaches),
            "breach_ratio": usr_evbusu_accoun_ratio,
            "digest": usr_evbusu_accoun_digest,
        }

    def filter_account_core_above_evbusu(self, min_login_streak: float = 6.0) -> List[UsersEventBusSubscriberAccountCoreRecord]:
        """Return AccountCore records in event_bus_subscriber where login_streak_evbusu >= threshold."""
        return [r for r in self._usr_evbusu_accoun_registry.values() if r.login_streak_evbusu >= min_login_streak]

    def export_account_core_snapshot_evbusu(self) -> str:
        """Serialize AccountCore event_bus_subscriber registry state as JSON snapshot."""
        usr_evbusu_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_evbusu_stage,
                "login_streak": r.login_streak_evbusu,
                "score": r.compute_account_core_score_evbusu(),
            }
            for r in self._usr_evbusu_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "event_bus_subscriber", "entity": "AccountCore", "rows": usr_evbusu_accoun_rows}, indent=2)

@dataclass
class UsersEventBusSubscriberLockoutGuardRecord:
    """Domain Event Bus Subscriber record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_evbusu_stage: str = "ACTIVE"
    failed_cnt_evbusu: float = 18.6
    usr_evbusu_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "evbusu", "lockout_guard"])
    usr_evbusu_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_evbusu(self, weight: float = 1.57) -> float:
        """Evaluate evbusu weighted failed_cnt score for LockoutGuard."""
        usr_evbusu_lockou_raw = (self.failed_cnt_evbusu * weight) + 1.6
        usr_evbusu_lockou_clamped = max(17.0, min(159.0, usr_evbusu_lockou_raw))
        return round(usr_evbusu_lockou_clamped, 4)

    def validate_lockout_guard_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard event_bus_subscriber invariants and failed_cnt bounds [17.0, 159.0]."""
        usr_evbusu_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_evbusu_lockou_issues.append("USR-evbusu-02: missing lockout_guard_id")
        if self.failed_cnt_evbusu < 17.0 or self.failed_cnt_evbusu > 159.0:
            usr_evbusu_lockou_issues.append(f"USR-evbusu-02: failed_cnt={self.failed_cnt_evbusu} outside [17.0, 159.0]")
        if self.users_evbusu_stage not in USR_EVENT_BUS_SUBSCRIBER_STATES:
            usr_evbusu_lockou_issues.append(f"USR-evbusu-02: invalid stage {self.users_evbusu_stage}")
        return len(usr_evbusu_lockou_issues) == 0, usr_evbusu_lockou_issues


class UsersEventBusSubscriberLockoutGuardProcessor:
    """Domain Event Bus Subscriber processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 159
    USR_LOCKOUT_GUARD_FACTOR = 1.57

    def __init__(self):
        self._usr_evbusu_lockou_registry: Dict[str, UsersEventBusSubscriberLockoutGuardRecord] = {}
        self._usr_evbusu_lockou_audit: List[str] = []

    def upsert_lockout_guard_evbusu(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersEventBusSubscriberLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in event_bus_subscriber."""
        usr_evbusu_lockou_rec = UsersEventBusSubscriberLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_evbusu_stage=stage,
            failed_cnt_evbusu=float(value),
        )
        self._usr_evbusu_lockou_registry[rec_id] = usr_evbusu_lockou_rec
        self._usr_evbusu_lockou_audit.append(f"USR:evbusu:LockoutGuard:{rec_id}={value:.2f}")
        return usr_evbusu_lockou_rec

    def entropy_lockout_guard_buckets(self, usr_evbusu_lockou_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LockoutGuard."""
        if not usr_evbusu_lockou_points:
            return {"entity": "LockoutGuard", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        usr_evbusu_lockou_lo, usr_evbusu_lockou_hi = min(usr_evbusu_lockou_points), max(usr_evbusu_lockou_points)
        usr_evbusu_lockou_span = (usr_evbusu_lockou_hi - usr_evbusu_lockou_lo) or 1.0
        usr_evbusu_lockou_hist = [0] * bins
        for usr_evbusu_lockou_p in usr_evbusu_lockou_points:
            usr_evbusu_lockou_bi = min(bins - 1, int(((usr_evbusu_lockou_p - usr_evbusu_lockou_lo) / usr_evbusu_lockou_span) * bins))
            usr_evbusu_lockou_hist[usr_evbusu_lockou_bi] += 1
        usr_evbusu_lockou_tot = float(len(usr_evbusu_lockou_points))
        usr_evbusu_lockou_ent = -sum((c / usr_evbusu_lockou_tot) * math.log2(c / usr_evbusu_lockou_tot) for c in usr_evbusu_lockou_hist if c > 0)
        return {
            "entity": "LockoutGuard",
            "bins": usr_evbusu_lockou_hist,
            "entropy": round(usr_evbusu_lockou_ent, 4),
        }

    def filter_lockout_guard_above_evbusu(self, min_failed_cnt: float = 20.5) -> List[UsersEventBusSubscriberLockoutGuardRecord]:
        """Return LockoutGuard records in event_bus_subscriber where failed_cnt_evbusu >= threshold."""
        return [r for r in self._usr_evbusu_lockou_registry.values() if r.failed_cnt_evbusu >= min_failed_cnt]

    def export_lockout_guard_snapshot_evbusu(self) -> str:
        """Serialize LockoutGuard event_bus_subscriber registry state as JSON snapshot."""
        usr_evbusu_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_evbusu_stage,
                "failed_cnt": r.failed_cnt_evbusu,
                "score": r.compute_lockout_guard_score_evbusu(),
            }
            for r in self._usr_evbusu_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "event_bus_subscriber", "entity": "LockoutGuard", "rows": usr_evbusu_lockou_rows}, indent=2)

@dataclass
class UsersEventBusSubscriberActivityPulseRecord:
    """Domain Event Bus Subscriber record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_evbusu_stage: str = "LOCKED"
    session_age_evbusu: float = 5.0
    usr_evbusu_activi_tags: List[str] = field(default_factory=lambda: ["USR", "evbusu", "activity_pulse"])
    usr_evbusu_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_evbusu(self, weight: float = 1.74) -> float:
        """Evaluate evbusu weighted session_age score for ActivityPulse."""
        usr_evbusu_activi_raw = (self.session_age_evbusu * weight) + 2.0
        usr_evbusu_activi_clamped = max(3.0, min(188.0, usr_evbusu_activi_raw))
        return round(usr_evbusu_activi_clamped, 4)

    def validate_activity_pulse_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse event_bus_subscriber invariants and session_age bounds [3.0, 188.0]."""
        usr_evbusu_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_evbusu_activi_issues.append("USR-evbusu-03: missing activity_pulse_id")
        if self.session_age_evbusu < 3.0 or self.session_age_evbusu > 188.0:
            usr_evbusu_activi_issues.append(f"USR-evbusu-03: session_age={self.session_age_evbusu} outside [3.0, 188.0]")
        if self.users_evbusu_stage not in USR_EVENT_BUS_SUBSCRIBER_STATES:
            usr_evbusu_activi_issues.append(f"USR-evbusu-03: invalid stage {self.users_evbusu_stage}")
        return len(usr_evbusu_activi_issues) == 0, usr_evbusu_activi_issues


class UsersEventBusSubscriberActivityPulseProcessor:
    """Domain Event Bus Subscriber processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 188
    USR_ACTIVITY_PULSE_FACTOR = 1.74

    def __init__(self):
        self._usr_evbusu_activi_registry: Dict[str, UsersEventBusSubscriberActivityPulseRecord] = {}
        self._usr_evbusu_activi_audit: List[str] = []

    def upsert_activity_pulse_evbusu(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersEventBusSubscriberActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in event_bus_subscriber."""
        usr_evbusu_activi_rec = UsersEventBusSubscriberActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_evbusu_stage=stage,
            session_age_evbusu=float(value),
        )
        self._usr_evbusu_activi_registry[rec_id] = usr_evbusu_activi_rec
        self._usr_evbusu_activi_audit.append(f"USR:evbusu:ActivityPulse:{rec_id}={value:.2f}")
        return usr_evbusu_activi_rec

    def evaluate_activity_pulse_cohort(self, usr_evbusu_activi_samples: List[float]) -> Dict[str, Any]:
        """Compute ActivityPulse cohort dispersion and z-score outlier count."""
        if not usr_evbusu_activi_samples:
            return {"entity": "ActivityPulse", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        usr_evbusu_activi_scaled = [round((v * self.USR_ACTIVITY_PULSE_FACTOR) + 2.0, 4) for v in usr_evbusu_activi_samples]
        usr_evbusu_activi_n = len(usr_evbusu_activi_scaled)
        usr_evbusu_activi_mean = sum(usr_evbusu_activi_scaled) / float(usr_evbusu_activi_n)
        usr_evbusu_activi_var = sum((x - usr_evbusu_activi_mean) ** 2 for x in usr_evbusu_activi_scaled) / float(usr_evbusu_activi_n)
        usr_evbusu_activi_std = math.sqrt(usr_evbusu_activi_var) or 1e-6
        usr_evbusu_activi_outliers = sum(1 for x in usr_evbusu_activi_scaled if abs(x - usr_evbusu_activi_mean) > 2.0 * usr_evbusu_activi_std)
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "count": usr_evbusu_activi_n,
            "mean": round(usr_evbusu_activi_mean, 4),
            "std_dev": round(usr_evbusu_activi_std, 4),
            "outliers": usr_evbusu_activi_outliers,
        }

    def filter_activity_pulse_above_evbusu(self, min_session_age: float = 10.0) -> List[UsersEventBusSubscriberActivityPulseRecord]:
        """Return ActivityPulse records in event_bus_subscriber where session_age_evbusu >= threshold."""
        return [r for r in self._usr_evbusu_activi_registry.values() if r.session_age_evbusu >= min_session_age]

    def export_activity_pulse_snapshot_evbusu(self) -> str:
        """Serialize ActivityPulse event_bus_subscriber registry state as JSON snapshot."""
        usr_evbusu_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_evbusu_stage,
                "session_age": r.session_age_evbusu,
                "score": r.compute_activity_pulse_score_evbusu(),
            }
            for r in self._usr_evbusu_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "event_bus_subscriber", "entity": "ActivityPulse", "rows": usr_evbusu_activi_rows}, indent=2)

@dataclass
class UsersEventBusSubscriberProfilePrefsRecord:
    """Domain Event Bus Subscriber record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_evbusu_stage: str = "ARCHIVED"
    trust_score_evbusu: float = 16.4
    usr_evbusu_profil_tags: List[str] = field(default_factory=lambda: ["USR", "evbusu", "profile_prefs"])
    usr_evbusu_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_evbusu(self, weight: float = 1.06) -> float:
        """Evaluate evbusu weighted trust_score score for ProfilePrefs."""
        usr_evbusu_profil_raw = (self.trust_score_evbusu * weight) + 2.4
        usr_evbusu_profil_clamped = max(14.0, min(67.0, usr_evbusu_profil_raw))
        return round(usr_evbusu_profil_clamped, 4)

    def validate_profile_prefs_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs event_bus_subscriber invariants and trust_score bounds [14.0, 67.0]."""
        usr_evbusu_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_evbusu_profil_issues.append("USR-evbusu-04: missing profile_prefs_id")
        if self.trust_score_evbusu < 14.0 or self.trust_score_evbusu > 67.0:
            usr_evbusu_profil_issues.append(f"USR-evbusu-04: trust_score={self.trust_score_evbusu} outside [14.0, 67.0]")
        if self.users_evbusu_stage not in USR_EVENT_BUS_SUBSCRIBER_STATES:
            usr_evbusu_profil_issues.append(f"USR-evbusu-04: invalid stage {self.users_evbusu_stage}")
        return len(usr_evbusu_profil_issues) == 0, usr_evbusu_profil_issues


class UsersEventBusSubscriberProfilePrefsProcessor:
    """Domain Event Bus Subscriber processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 67
    USR_PROFILE_PREFS_FACTOR = 1.06

    def __init__(self):
        self._usr_evbusu_profil_registry: Dict[str, UsersEventBusSubscriberProfilePrefsRecord] = {}
        self._usr_evbusu_profil_audit: List[str] = []

    def upsert_profile_prefs_evbusu(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersEventBusSubscriberProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in event_bus_subscriber."""
        usr_evbusu_profil_rec = UsersEventBusSubscriberProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_evbusu_stage=stage,
            trust_score_evbusu=float(value),
        )
        self._usr_evbusu_profil_registry[rec_id] = usr_evbusu_profil_rec
        self._usr_evbusu_profil_audit.append(f"USR:evbusu:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_evbusu_profil_rec

    def smooth_profile_prefs_series(self, usr_evbusu_profil_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over ProfilePrefs trust_score time series."""
        if not usr_evbusu_profil_series:
            return {"entity": "ProfilePrefs", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        usr_evbusu_profil_ema = usr_evbusu_profil_series[0] * self.USR_PROFILE_PREFS_FACTOR
        usr_evbusu_profil_prev = usr_evbusu_profil_ema
        for usr_evbusu_profil_pt in usr_evbusu_profil_series[1:]:
            usr_evbusu_profil_prev = usr_evbusu_profil_ema
            usr_evbusu_profil_adj = (usr_evbusu_profil_pt * self.USR_PROFILE_PREFS_FACTOR) + 2.4
            usr_evbusu_profil_ema = (alpha * usr_evbusu_profil_adj) + ((1.0 - alpha) * usr_evbusu_profil_ema)
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "ema": round(usr_evbusu_profil_ema, 4),
            "slope": round(usr_evbusu_profil_ema - usr_evbusu_profil_prev, 4),
        }

    def filter_profile_prefs_above_evbusu(self, min_trust_score: float = 24.5) -> List[UsersEventBusSubscriberProfilePrefsRecord]:
        """Return ProfilePrefs records in event_bus_subscriber where trust_score_evbusu >= threshold."""
        return [r for r in self._usr_evbusu_profil_registry.values() if r.trust_score_evbusu >= min_trust_score]

    def export_profile_prefs_snapshot_evbusu(self) -> str:
        """Serialize ProfilePrefs event_bus_subscriber registry state as JSON snapshot."""
        usr_evbusu_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_evbusu_stage,
                "trust_score": r.trust_score_evbusu,
                "score": r.compute_profile_prefs_score_evbusu(),
            }
            for r in self._usr_evbusu_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "event_bus_subscriber", "entity": "ProfilePrefs", "rows": usr_evbusu_profil_rows}, indent=2)

@dataclass
class UsersEventBusSubscriberRoleLinkRecord:
    """Domain Event Bus Subscriber record for RoleLink in Users (USR)."""
    role_link_id: str
    users_evbusu_stage: str = "PENDING"
    login_streak_evbusu: float = 27.8
    usr_evbusu_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "evbusu", "role_link"])
    usr_evbusu_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_evbusu(self, weight: float = 1.23) -> float:
        """Evaluate evbusu weighted login_streak score for RoleLink."""
        usr_evbusu_role_l_raw = (self.login_streak_evbusu * weight) + 2.8
        usr_evbusu_role_l_clamped = max(25.0, min(96.0, usr_evbusu_role_l_raw))
        return round(usr_evbusu_role_l_clamped, 4)

    def validate_role_link_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink event_bus_subscriber invariants and login_streak bounds [25.0, 96.0]."""
        usr_evbusu_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_evbusu_role_l_issues.append("USR-evbusu-05: missing role_link_id")
        if self.login_streak_evbusu < 25.0 or self.login_streak_evbusu > 96.0:
            usr_evbusu_role_l_issues.append(f"USR-evbusu-05: login_streak={self.login_streak_evbusu} outside [25.0, 96.0]")
        if self.users_evbusu_stage not in USR_EVENT_BUS_SUBSCRIBER_STATES:
            usr_evbusu_role_l_issues.append(f"USR-evbusu-05: invalid stage {self.users_evbusu_stage}")
        return len(usr_evbusu_role_l_issues) == 0, usr_evbusu_role_l_issues


class UsersEventBusSubscriberRoleLinkProcessor:
    """Domain Event Bus Subscriber processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 96
    USR_ROLE_LINK_FACTOR = 1.23

    def __init__(self):
        self._usr_evbusu_role_l_registry: Dict[str, UsersEventBusSubscriberRoleLinkRecord] = {}
        self._usr_evbusu_role_l_audit: List[str] = []

    def upsert_role_link_evbusu(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersEventBusSubscriberRoleLinkRecord:
        """Create or update RoleLink record with login_streak in event_bus_subscriber."""
        usr_evbusu_role_l_rec = UsersEventBusSubscriberRoleLinkRecord(
            role_link_id=rec_id,
            users_evbusu_stage=stage,
            login_streak_evbusu=float(value),
        )
        self._usr_evbusu_role_l_registry[rec_id] = usr_evbusu_role_l_rec
        self._usr_evbusu_role_l_audit.append(f"USR:evbusu:RoleLink:{rec_id}={value:.2f}")
        return usr_evbusu_role_l_rec

    def quantiles_role_link_band(self, usr_evbusu_role_l_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleLink login_streak."""
        if not usr_evbusu_role_l_values:
            return {"entity": "RoleLink", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_evbusu_role_l_sorted = sorted(round(v * self.USR_ROLE_LINK_FACTOR + 2.8, 4) for v in usr_evbusu_role_l_values)
        usr_evbusu_role_l_k = len(usr_evbusu_role_l_sorted) - 1
        usr_evbusu_role_l_p25 = usr_evbusu_role_l_sorted[int(0.25 * usr_evbusu_role_l_k)]
        usr_evbusu_role_l_p50 = usr_evbusu_role_l_sorted[int(0.50 * usr_evbusu_role_l_k)]
        usr_evbusu_role_l_p90 = usr_evbusu_role_l_sorted[int(0.90 * usr_evbusu_role_l_k)]
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "p25": usr_evbusu_role_l_p25,
            "p50": usr_evbusu_role_l_p50,
            "p90": usr_evbusu_role_l_p90,
        }

    def filter_role_link_above_evbusu(self, min_login_streak: float = 39.0) -> List[UsersEventBusSubscriberRoleLinkRecord]:
        """Return RoleLink records in event_bus_subscriber where login_streak_evbusu >= threshold."""
        return [r for r in self._usr_evbusu_role_l_registry.values() if r.login_streak_evbusu >= min_login_streak]

    def export_role_link_snapshot_evbusu(self) -> str:
        """Serialize RoleLink event_bus_subscriber registry state as JSON snapshot."""
        usr_evbusu_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_evbusu_stage,
                "login_streak": r.login_streak_evbusu,
                "score": r.compute_role_link_score_evbusu(),
            }
            for r in self._usr_evbusu_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "event_bus_subscriber", "entity": "RoleLink", "rows": usr_evbusu_role_l_rows}, indent=2)

@dataclass
class UsersEventBusSubscriberDeactivateLogRecord:
    """Domain Event Bus Subscriber record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_evbusu_stage: str = "ACTIVE"
    failed_cnt_evbusu: float = 14.2
    usr_evbusu_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "evbusu", "deactivate_log"])
    usr_evbusu_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_evbusu(self, weight: float = 1.4) -> float:
        """Evaluate evbusu weighted failed_cnt score for DeactivateLog."""
        usr_evbusu_deacti_raw = (self.failed_cnt_evbusu * weight) + 3.2
        usr_evbusu_deacti_clamped = max(11.0, min(125.0, usr_evbusu_deacti_raw))
        return round(usr_evbusu_deacti_clamped, 4)

    def validate_deactivate_log_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog event_bus_subscriber invariants and failed_cnt bounds [11.0, 125.0]."""
        usr_evbusu_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_evbusu_deacti_issues.append("USR-evbusu-06: missing deactivate_log_id")
        if self.failed_cnt_evbusu < 11.0 or self.failed_cnt_evbusu > 125.0:
            usr_evbusu_deacti_issues.append(f"USR-evbusu-06: failed_cnt={self.failed_cnt_evbusu} outside [11.0, 125.0]")
        if self.users_evbusu_stage not in USR_EVENT_BUS_SUBSCRIBER_STATES:
            usr_evbusu_deacti_issues.append(f"USR-evbusu-06: invalid stage {self.users_evbusu_stage}")
        return len(usr_evbusu_deacti_issues) == 0, usr_evbusu_deacti_issues


class UsersEventBusSubscriberDeactivateLogProcessor:
    """Domain Event Bus Subscriber processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 125
    USR_DEACTIVATE_LOG_FACTOR = 1.4

    def __init__(self):
        self._usr_evbusu_deacti_registry: Dict[str, UsersEventBusSubscriberDeactivateLogRecord] = {}
        self._usr_evbusu_deacti_audit: List[str] = []

    def upsert_deactivate_log_evbusu(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersEventBusSubscriberDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in event_bus_subscriber."""
        usr_evbusu_deacti_rec = UsersEventBusSubscriberDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_evbusu_stage=stage,
            failed_cnt_evbusu=float(value),
        )
        self._usr_evbusu_deacti_registry[rec_id] = usr_evbusu_deacti_rec
        self._usr_evbusu_deacti_audit.append(f"USR:evbusu:DeactivateLog:{rec_id}={value:.2f}")
        return usr_evbusu_deacti_rec

    def audit_deactivate_log_drift(self, usr_evbusu_deacti_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeactivateLog threshold drift and integrity digest."""
        usr_evbusu_deacti_breaches = [x for x in usr_evbusu_deacti_obs if x < 11.0 or x > 125.0]
        usr_evbusu_deacti_digest_src = f"USR:evbusu:DeactivateLog:{len(usr_evbusu_deacti_obs)}:{len(usr_evbusu_deacti_breaches)}"
        usr_evbusu_deacti_digest = hashlib.sha256(usr_evbusu_deacti_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_evbusu_deacti_ratio = round(len(usr_evbusu_deacti_breaches) / float(len(usr_evbusu_deacti_obs)), 4) if usr_evbusu_deacti_obs else 0.0
        return {
            "entity": "DeactivateLog",
            "total": len(usr_evbusu_deacti_obs),
            "breaches": len(usr_evbusu_deacti_breaches),
            "breach_ratio": usr_evbusu_deacti_ratio,
            "digest": usr_evbusu_deacti_digest,
        }

    def filter_deactivate_log_above_evbusu(self, min_failed_cnt: float = 28.5) -> List[UsersEventBusSubscriberDeactivateLogRecord]:
        """Return DeactivateLog records in event_bus_subscriber where failed_cnt_evbusu >= threshold."""
        return [r for r in self._usr_evbusu_deacti_registry.values() if r.failed_cnt_evbusu >= min_failed_cnt]

    def export_deactivate_log_snapshot_evbusu(self) -> str:
        """Serialize DeactivateLog event_bus_subscriber registry state as JSON snapshot."""
        usr_evbusu_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_evbusu_stage,
                "failed_cnt": r.failed_cnt_evbusu,
                "score": r.compute_deactivate_log_score_evbusu(),
            }
            for r in self._usr_evbusu_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "event_bus_subscriber", "entity": "DeactivateLog", "rows": usr_evbusu_deacti_rows}, indent=2)
