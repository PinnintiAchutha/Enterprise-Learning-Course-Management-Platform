"""Enterprise LMS Users: Distributed Cache Adapter.

Domain Code: USR | Module: users.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_CACHE_LAYER_VERSION = "2.6.8"
USR_CACHE_LAYER_SEED = 408
USR_CACHE_LAYER_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_CACHE_LAYER_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersCacheLayerDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.33
    failed_cnt: float = 1.9
    session_age: float = 58.0
    trust_score: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_cache_layer_408"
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

class UsersCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Users (USR)."""

    def __init__(self, max_entries: int = 664, default_ttl: float = 168.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._users_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_account_core(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store AccountCore payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._users_store:
            self._users_store.move_to_end(key)
        self._users_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._users_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._users_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_account_core(self, key: str, default: Any = None) -> Any:
        """Fetch cached AccountCore entry if present and unexpired."""
        entry = self._users_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._users_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._users_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_lockout_guard_tag(self, tag: str) -> int:
        """Invalidate all LockoutGuard keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._users_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_usr(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "users",
            "entries": len(self._users_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class UsersCacheLayerAccountCoreRecord:
    """Distributed Cache Adapter record for AccountCore in Users (USR)."""
    account_core_id: str
    users_cala_stage: str = "PENDING"
    login_streak_cala: float = 9.2
    usr_cala_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "cala", "account_core"])
    usr_cala_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_cala(self, weight: float = 1.68) -> float:
        """Evaluate cala weighted login_streak score for AccountCore."""
        usr_cala_accoun_raw = (self.login_streak_cala * weight) + 0.2
        usr_cala_accoun_clamped = max(9.0, min(158.0, usr_cala_accoun_raw))
        return round(usr_cala_accoun_clamped, 4)

    def validate_account_core_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore cache_layer invariants and login_streak bounds [9.0, 158.0]."""
        usr_cala_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_cala_accoun_issues.append("USR-cala-01: missing account_core_id")
        if self.login_streak_cala < 9.0 or self.login_streak_cala > 158.0:
            usr_cala_accoun_issues.append(f"USR-cala-01: login_streak={self.login_streak_cala} outside [9.0, 158.0]")
        if self.users_cala_stage not in USR_CACHE_LAYER_STATES:
            usr_cala_accoun_issues.append(f"USR-cala-01: invalid stage {self.users_cala_stage}")
        return len(usr_cala_accoun_issues) == 0, usr_cala_accoun_issues


class UsersCacheLayerAccountCoreProcessor:
    """Distributed Cache Adapter processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 158
    USR_ACCOUNT_CORE_FACTOR = 1.68

    def __init__(self):
        self._usr_cala_accoun_registry: Dict[str, UsersCacheLayerAccountCoreRecord] = {}
        self._usr_cala_accoun_audit: List[str] = []

    def upsert_account_core_cala(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersCacheLayerAccountCoreRecord:
        """Create or update AccountCore record with login_streak in cache_layer."""
        usr_cala_accoun_rec = UsersCacheLayerAccountCoreRecord(
            account_core_id=rec_id,
            users_cala_stage=stage,
            login_streak_cala=float(value),
        )
        self._usr_cala_accoun_registry[rec_id] = usr_cala_accoun_rec
        self._usr_cala_accoun_audit.append(f"USR:cala:AccountCore:{rec_id}={value:.2f}")
        return usr_cala_accoun_rec

    def quantiles_account_core_band(self, usr_cala_accoun_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AccountCore login_streak."""
        if not usr_cala_accoun_values:
            return {"entity": "AccountCore", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_cala_accoun_sorted = sorted(round(v * self.USR_ACCOUNT_CORE_FACTOR + 0.2, 4) for v in usr_cala_accoun_values)
        usr_cala_accoun_k = len(usr_cala_accoun_sorted) - 1
        usr_cala_accoun_p25 = usr_cala_accoun_sorted[int(0.25 * usr_cala_accoun_k)]
        usr_cala_accoun_p50 = usr_cala_accoun_sorted[int(0.50 * usr_cala_accoun_k)]
        usr_cala_accoun_p90 = usr_cala_accoun_sorted[int(0.90 * usr_cala_accoun_k)]
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "p25": usr_cala_accoun_p25,
            "p50": usr_cala_accoun_p50,
            "p90": usr_cala_accoun_p90,
        }

    def filter_account_core_above_cala(self, min_login_streak: float = 9.0) -> List[UsersCacheLayerAccountCoreRecord]:
        """Return AccountCore records in cache_layer where login_streak_cala >= threshold."""
        return [r for r in self._usr_cala_accoun_registry.values() if r.login_streak_cala >= min_login_streak]

    def export_account_core_snapshot_cala(self) -> str:
        """Serialize AccountCore cache_layer registry state as JSON snapshot."""
        usr_cala_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_cala_stage,
                "login_streak": r.login_streak_cala,
                "score": r.compute_account_core_score_cala(),
            }
            for r in self._usr_cala_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "cache_layer", "entity": "AccountCore", "rows": usr_cala_accoun_rows}, indent=2)

@dataclass
class UsersCacheLayerLockoutGuardRecord:
    """Distributed Cache Adapter record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_cala_stage: str = "ACTIVE"
    failed_cnt_cala: float = 23.4
    usr_cala_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "cala", "lockout_guard"])
    usr_cala_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_cala(self, weight: float = 1.0) -> float:
        """Evaluate cala weighted failed_cnt score for LockoutGuard."""
        usr_cala_lockou_raw = (self.failed_cnt_cala * weight) + 3.4
        usr_cala_lockou_clamped = max(20.0, min(187.0, usr_cala_lockou_raw))
        return round(usr_cala_lockou_clamped, 4)

    def validate_lockout_guard_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard cache_layer invariants and failed_cnt bounds [20.0, 187.0]."""
        usr_cala_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_cala_lockou_issues.append("USR-cala-02: missing lockout_guard_id")
        if self.failed_cnt_cala < 20.0 or self.failed_cnt_cala > 187.0:
            usr_cala_lockou_issues.append(f"USR-cala-02: failed_cnt={self.failed_cnt_cala} outside [20.0, 187.0]")
        if self.users_cala_stage not in USR_CACHE_LAYER_STATES:
            usr_cala_lockou_issues.append(f"USR-cala-02: invalid stage {self.users_cala_stage}")
        return len(usr_cala_lockou_issues) == 0, usr_cala_lockou_issues


class UsersCacheLayerLockoutGuardProcessor:
    """Distributed Cache Adapter processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 187
    USR_LOCKOUT_GUARD_FACTOR = 1.0

    def __init__(self):
        self._usr_cala_lockou_registry: Dict[str, UsersCacheLayerLockoutGuardRecord] = {}
        self._usr_cala_lockou_audit: List[str] = []

    def upsert_lockout_guard_cala(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersCacheLayerLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in cache_layer."""
        usr_cala_lockou_rec = UsersCacheLayerLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_cala_stage=stage,
            failed_cnt_cala=float(value),
        )
        self._usr_cala_lockou_registry[rec_id] = usr_cala_lockou_rec
        self._usr_cala_lockou_audit.append(f"USR:cala:LockoutGuard:{rec_id}={value:.2f}")
        return usr_cala_lockou_rec

    def audit_lockout_guard_drift(self, usr_cala_lockou_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LockoutGuard threshold drift and integrity digest."""
        usr_cala_lockou_breaches = [x for x in usr_cala_lockou_obs if x < 20.0 or x > 187.0]
        usr_cala_lockou_digest_src = f"USR:cala:LockoutGuard:{len(usr_cala_lockou_obs)}:{len(usr_cala_lockou_breaches)}"
        usr_cala_lockou_digest = hashlib.sha256(usr_cala_lockou_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_cala_lockou_ratio = round(len(usr_cala_lockou_breaches) / float(len(usr_cala_lockou_obs)), 4) if usr_cala_lockou_obs else 0.0
        return {
            "entity": "LockoutGuard",
            "total": len(usr_cala_lockou_obs),
            "breaches": len(usr_cala_lockou_breaches),
            "breach_ratio": usr_cala_lockou_ratio,
            "digest": usr_cala_lockou_digest,
        }

    def filter_lockout_guard_above_cala(self, min_failed_cnt: float = 23.5) -> List[UsersCacheLayerLockoutGuardRecord]:
        """Return LockoutGuard records in cache_layer where failed_cnt_cala >= threshold."""
        return [r for r in self._usr_cala_lockou_registry.values() if r.failed_cnt_cala >= min_failed_cnt]

    def export_lockout_guard_snapshot_cala(self) -> str:
        """Serialize LockoutGuard cache_layer registry state as JSON snapshot."""
        usr_cala_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_cala_stage,
                "failed_cnt": r.failed_cnt_cala,
                "score": r.compute_lockout_guard_score_cala(),
            }
            for r in self._usr_cala_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "cache_layer", "entity": "LockoutGuard", "rows": usr_cala_lockou_rows}, indent=2)

@dataclass
class UsersCacheLayerActivityPulseRecord:
    """Distributed Cache Adapter record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_cala_stage: str = "LOCKED"
    session_age_cala: float = 7.9
    usr_cala_activi_tags: List[str] = field(default_factory=lambda: ["USR", "cala", "activity_pulse"])
    usr_cala_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_cala(self, weight: float = 1.17) -> float:
        """Evaluate cala weighted session_age score for ActivityPulse."""
        usr_cala_activi_raw = (self.session_age_cala * weight) + 1.9
        usr_cala_activi_clamped = max(6.0, min(66.0, usr_cala_activi_raw))
        return round(usr_cala_activi_clamped, 4)

    def validate_activity_pulse_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse cache_layer invariants and session_age bounds [6.0, 66.0]."""
        usr_cala_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_cala_activi_issues.append("USR-cala-03: missing activity_pulse_id")
        if self.session_age_cala < 6.0 or self.session_age_cala > 66.0:
            usr_cala_activi_issues.append(f"USR-cala-03: session_age={self.session_age_cala} outside [6.0, 66.0]")
        if self.users_cala_stage not in USR_CACHE_LAYER_STATES:
            usr_cala_activi_issues.append(f"USR-cala-03: invalid stage {self.users_cala_stage}")
        return len(usr_cala_activi_issues) == 0, usr_cala_activi_issues


class UsersCacheLayerActivityPulseProcessor:
    """Distributed Cache Adapter processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 66
    USR_ACTIVITY_PULSE_FACTOR = 1.17

    def __init__(self):
        self._usr_cala_activi_registry: Dict[str, UsersCacheLayerActivityPulseRecord] = {}
        self._usr_cala_activi_audit: List[str] = []

    def upsert_activity_pulse_cala(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersCacheLayerActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in cache_layer."""
        usr_cala_activi_rec = UsersCacheLayerActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_cala_stage=stage,
            session_age_cala=float(value),
        )
        self._usr_cala_activi_registry[rec_id] = usr_cala_activi_rec
        self._usr_cala_activi_audit.append(f"USR:cala:ActivityPulse:{rec_id}={value:.2f}")
        return usr_cala_activi_rec

    def entropy_activity_pulse_buckets(self, usr_cala_activi_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ActivityPulse."""
        if not usr_cala_activi_points:
            return {"entity": "ActivityPulse", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        usr_cala_activi_lo, usr_cala_activi_hi = min(usr_cala_activi_points), max(usr_cala_activi_points)
        usr_cala_activi_span = (usr_cala_activi_hi - usr_cala_activi_lo) or 1.0
        usr_cala_activi_hist = [0] * bins
        for usr_cala_activi_p in usr_cala_activi_points:
            usr_cala_activi_bi = min(bins - 1, int(((usr_cala_activi_p - usr_cala_activi_lo) / usr_cala_activi_span) * bins))
            usr_cala_activi_hist[usr_cala_activi_bi] += 1
        usr_cala_activi_tot = float(len(usr_cala_activi_points))
        usr_cala_activi_ent = -sum((c / usr_cala_activi_tot) * math.log2(c / usr_cala_activi_tot) for c in usr_cala_activi_hist if c > 0)
        return {
            "entity": "ActivityPulse",
            "bins": usr_cala_activi_hist,
            "entropy": round(usr_cala_activi_ent, 4),
        }

    def filter_activity_pulse_above_cala(self, min_session_age: float = 13.0) -> List[UsersCacheLayerActivityPulseRecord]:
        """Return ActivityPulse records in cache_layer where session_age_cala >= threshold."""
        return [r for r in self._usr_cala_activi_registry.values() if r.session_age_cala >= min_session_age]

    def export_activity_pulse_snapshot_cala(self) -> str:
        """Serialize ActivityPulse cache_layer registry state as JSON snapshot."""
        usr_cala_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_cala_stage,
                "session_age": r.session_age_cala,
                "score": r.compute_activity_pulse_score_cala(),
            }
            for r in self._usr_cala_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "cache_layer", "entity": "ActivityPulse", "rows": usr_cala_activi_rows}, indent=2)

@dataclass
class UsersCacheLayerProfilePrefsRecord:
    """Distributed Cache Adapter record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_cala_stage: str = "ARCHIVED"
    trust_score_cala: float = 17.4
    usr_cala_profil_tags: List[str] = field(default_factory=lambda: ["USR", "cala", "profile_prefs"])
    usr_cala_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_cala(self, weight: float = 1.34) -> float:
        """Evaluate cala weighted trust_score score for ProfilePrefs."""
        usr_cala_profil_raw = (self.trust_score_cala * weight) + 0.4
        usr_cala_profil_clamped = max(17.0, min(95.0, usr_cala_profil_raw))
        return round(usr_cala_profil_clamped, 4)

    def validate_profile_prefs_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs cache_layer invariants and trust_score bounds [17.0, 95.0]."""
        usr_cala_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_cala_profil_issues.append("USR-cala-04: missing profile_prefs_id")
        if self.trust_score_cala < 17.0 or self.trust_score_cala > 95.0:
            usr_cala_profil_issues.append(f"USR-cala-04: trust_score={self.trust_score_cala} outside [17.0, 95.0]")
        if self.users_cala_stage not in USR_CACHE_LAYER_STATES:
            usr_cala_profil_issues.append(f"USR-cala-04: invalid stage {self.users_cala_stage}")
        return len(usr_cala_profil_issues) == 0, usr_cala_profil_issues


class UsersCacheLayerProfilePrefsProcessor:
    """Distributed Cache Adapter processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 95
    USR_PROFILE_PREFS_FACTOR = 1.34

    def __init__(self):
        self._usr_cala_profil_registry: Dict[str, UsersCacheLayerProfilePrefsRecord] = {}
        self._usr_cala_profil_audit: List[str] = []

    def upsert_profile_prefs_cala(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersCacheLayerProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in cache_layer."""
        usr_cala_profil_rec = UsersCacheLayerProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_cala_stage=stage,
            trust_score_cala=float(value),
        )
        self._usr_cala_profil_registry[rec_id] = usr_cala_profil_rec
        self._usr_cala_profil_audit.append(f"USR:cala:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_cala_profil_rec

    def evaluate_profile_prefs_cohort(self, usr_cala_profil_samples: List[float]) -> Dict[str, Any]:
        """Compute ProfilePrefs cohort dispersion and z-score outlier count."""
        if not usr_cala_profil_samples:
            return {"entity": "ProfilePrefs", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        usr_cala_profil_scaled = [round((v * self.USR_PROFILE_PREFS_FACTOR) + 0.4, 4) for v in usr_cala_profil_samples]
        usr_cala_profil_n = len(usr_cala_profil_scaled)
        usr_cala_profil_mean = sum(usr_cala_profil_scaled) / float(usr_cala_profil_n)
        usr_cala_profil_var = sum((x - usr_cala_profil_mean) ** 2 for x in usr_cala_profil_scaled) / float(usr_cala_profil_n)
        usr_cala_profil_std = math.sqrt(usr_cala_profil_var) or 1e-6
        usr_cala_profil_outliers = sum(1 for x in usr_cala_profil_scaled if abs(x - usr_cala_profil_mean) > 2.0 * usr_cala_profil_std)
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "count": usr_cala_profil_n,
            "mean": round(usr_cala_profil_mean, 4),
            "std_dev": round(usr_cala_profil_std, 4),
            "outliers": usr_cala_profil_outliers,
        }

    def filter_profile_prefs_above_cala(self, min_trust_score: float = 27.5) -> List[UsersCacheLayerProfilePrefsRecord]:
        """Return ProfilePrefs records in cache_layer where trust_score_cala >= threshold."""
        return [r for r in self._usr_cala_profil_registry.values() if r.trust_score_cala >= min_trust_score]

    def export_profile_prefs_snapshot_cala(self) -> str:
        """Serialize ProfilePrefs cache_layer registry state as JSON snapshot."""
        usr_cala_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_cala_stage,
                "trust_score": r.trust_score_cala,
                "score": r.compute_profile_prefs_score_cala(),
            }
            for r in self._usr_cala_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "cache_layer", "entity": "ProfilePrefs", "rows": usr_cala_profil_rows}, indent=2)

@dataclass
class UsersCacheLayerRoleLinkRecord:
    """Distributed Cache Adapter record for RoleLink in Users (USR)."""
    role_link_id: str
    users_cala_stage: str = "PENDING"
    login_streak_cala: float = 6.6
    usr_cala_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "cala", "role_link"])
    usr_cala_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_cala(self, weight: float = 1.51) -> float:
        """Evaluate cala weighted login_streak score for RoleLink."""
        usr_cala_role_l_raw = (self.login_streak_cala * weight) + 3.6
        usr_cala_role_l_clamped = max(3.0, min(124.0, usr_cala_role_l_raw))
        return round(usr_cala_role_l_clamped, 4)

    def validate_role_link_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink cache_layer invariants and login_streak bounds [3.0, 124.0]."""
        usr_cala_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_cala_role_l_issues.append("USR-cala-05: missing role_link_id")
        if self.login_streak_cala < 3.0 or self.login_streak_cala > 124.0:
            usr_cala_role_l_issues.append(f"USR-cala-05: login_streak={self.login_streak_cala} outside [3.0, 124.0]")
        if self.users_cala_stage not in USR_CACHE_LAYER_STATES:
            usr_cala_role_l_issues.append(f"USR-cala-05: invalid stage {self.users_cala_stage}")
        return len(usr_cala_role_l_issues) == 0, usr_cala_role_l_issues


class UsersCacheLayerRoleLinkProcessor:
    """Distributed Cache Adapter processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 124
    USR_ROLE_LINK_FACTOR = 1.51

    def __init__(self):
        self._usr_cala_role_l_registry: Dict[str, UsersCacheLayerRoleLinkRecord] = {}
        self._usr_cala_role_l_audit: List[str] = []

    def upsert_role_link_cala(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersCacheLayerRoleLinkRecord:
        """Create or update RoleLink record with login_streak in cache_layer."""
        usr_cala_role_l_rec = UsersCacheLayerRoleLinkRecord(
            role_link_id=rec_id,
            users_cala_stage=stage,
            login_streak_cala=float(value),
        )
        self._usr_cala_role_l_registry[rec_id] = usr_cala_role_l_rec
        self._usr_cala_role_l_audit.append(f"USR:cala:RoleLink:{rec_id}={value:.2f}")
        return usr_cala_role_l_rec

    def smooth_role_link_series(self, usr_cala_role_l_series: List[float], alpha: float = 0.67) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleLink login_streak time series."""
        if not usr_cala_role_l_series:
            return {"entity": "RoleLink", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        usr_cala_role_l_ema = usr_cala_role_l_series[0] * self.USR_ROLE_LINK_FACTOR
        usr_cala_role_l_prev = usr_cala_role_l_ema
        for usr_cala_role_l_pt in usr_cala_role_l_series[1:]:
            usr_cala_role_l_prev = usr_cala_role_l_ema
            usr_cala_role_l_adj = (usr_cala_role_l_pt * self.USR_ROLE_LINK_FACTOR) + 3.6
            usr_cala_role_l_ema = (alpha * usr_cala_role_l_adj) + ((1.0 - alpha) * usr_cala_role_l_ema)
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "ema": round(usr_cala_role_l_ema, 4),
            "slope": round(usr_cala_role_l_ema - usr_cala_role_l_prev, 4),
        }

    def filter_role_link_above_cala(self, min_login_streak: float = 17.0) -> List[UsersCacheLayerRoleLinkRecord]:
        """Return RoleLink records in cache_layer where login_streak_cala >= threshold."""
        return [r for r in self._usr_cala_role_l_registry.values() if r.login_streak_cala >= min_login_streak]

    def export_role_link_snapshot_cala(self) -> str:
        """Serialize RoleLink cache_layer registry state as JSON snapshot."""
        usr_cala_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_cala_stage,
                "login_streak": r.login_streak_cala,
                "score": r.compute_role_link_score_cala(),
            }
            for r in self._usr_cala_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "cache_layer", "entity": "RoleLink", "rows": usr_cala_role_l_rows}, indent=2)

@dataclass
class UsersCacheLayerDeactivateLogRecord:
    """Distributed Cache Adapter record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_cala_stage: str = "ACTIVE"
    failed_cnt_cala: float = 16.1
    usr_cala_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "cala", "deactivate_log"])
    usr_cala_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_cala(self, weight: float = 1.68) -> float:
        """Evaluate cala weighted failed_cnt score for DeactivateLog."""
        usr_cala_deacti_raw = (self.failed_cnt_cala * weight) + 2.1
        usr_cala_deacti_clamped = max(14.0, min(153.0, usr_cala_deacti_raw))
        return round(usr_cala_deacti_clamped, 4)

    def validate_deactivate_log_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog cache_layer invariants and failed_cnt bounds [14.0, 153.0]."""
        usr_cala_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_cala_deacti_issues.append("USR-cala-06: missing deactivate_log_id")
        if self.failed_cnt_cala < 14.0 or self.failed_cnt_cala > 153.0:
            usr_cala_deacti_issues.append(f"USR-cala-06: failed_cnt={self.failed_cnt_cala} outside [14.0, 153.0]")
        if self.users_cala_stage not in USR_CACHE_LAYER_STATES:
            usr_cala_deacti_issues.append(f"USR-cala-06: invalid stage {self.users_cala_stage}")
        return len(usr_cala_deacti_issues) == 0, usr_cala_deacti_issues


class UsersCacheLayerDeactivateLogProcessor:
    """Distributed Cache Adapter processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 153
    USR_DEACTIVATE_LOG_FACTOR = 1.68

    def __init__(self):
        self._usr_cala_deacti_registry: Dict[str, UsersCacheLayerDeactivateLogRecord] = {}
        self._usr_cala_deacti_audit: List[str] = []

    def upsert_deactivate_log_cala(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersCacheLayerDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in cache_layer."""
        usr_cala_deacti_rec = UsersCacheLayerDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_cala_stage=stage,
            failed_cnt_cala=float(value),
        )
        self._usr_cala_deacti_registry[rec_id] = usr_cala_deacti_rec
        self._usr_cala_deacti_audit.append(f"USR:cala:DeactivateLog:{rec_id}={value:.2f}")
        return usr_cala_deacti_rec

    def quantiles_deactivate_log_band(self, usr_cala_deacti_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DeactivateLog failed_cnt."""
        if not usr_cala_deacti_values:
            return {"entity": "DeactivateLog", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_cala_deacti_sorted = sorted(round(v * self.USR_DEACTIVATE_LOG_FACTOR + 2.1, 4) for v in usr_cala_deacti_values)
        usr_cala_deacti_k = len(usr_cala_deacti_sorted) - 1
        usr_cala_deacti_p25 = usr_cala_deacti_sorted[int(0.25 * usr_cala_deacti_k)]
        usr_cala_deacti_p50 = usr_cala_deacti_sorted[int(0.50 * usr_cala_deacti_k)]
        usr_cala_deacti_p90 = usr_cala_deacti_sorted[int(0.90 * usr_cala_deacti_k)]
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "p25": usr_cala_deacti_p25,
            "p50": usr_cala_deacti_p50,
            "p90": usr_cala_deacti_p90,
        }

    def filter_deactivate_log_above_cala(self, min_failed_cnt: float = 31.5) -> List[UsersCacheLayerDeactivateLogRecord]:
        """Return DeactivateLog records in cache_layer where failed_cnt_cala >= threshold."""
        return [r for r in self._usr_cala_deacti_registry.values() if r.failed_cnt_cala >= min_failed_cnt]

    def export_deactivate_log_snapshot_cala(self) -> str:
        """Serialize DeactivateLog cache_layer registry state as JSON snapshot."""
        usr_cala_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_cala_stage,
                "failed_cnt": r.failed_cnt_cala,
                "score": r.compute_deactivate_log_score_cala(),
            }
            for r in self._usr_cala_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "cache_layer", "entity": "DeactivateLog", "rows": usr_cala_deacti_rows}, indent=2)
