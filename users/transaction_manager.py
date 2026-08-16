"""Enterprise LMS Users: Transaction & Rollback Manager.

Domain Code: USR | Module: users.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_TRANSACTION_MANAGER_VERSION = "2.6.3"
USR_TRANSACTION_MANAGER_SEED = 373
USR_TRANSACTION_MANAGER_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_TRANSACTION_MANAGER_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersTransactionManagerDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.48
    failed_cnt: float = 1.65
    session_age: float = 23.0
    trust_score: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_transaction_manager_373"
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

class UsersTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Users (USR)."""

    def __init__(self):
        self._users_locks: Dict[str, str] = {}
        self._users_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_account_core_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on AccountCore resource_key for tx_id."""
        holder = self._users_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._users_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._users_journal)
        return True

    def record_lockout_guard_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._users_journal.append((tx_id, key, dict(previous_state)))

    def rollback_lockout_guard(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo LockoutGuard mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._users_journal) > mark:
            j_tx, j_key, prev = self._users_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._users_locks.items() if v == tx_id]:
            del self._users_locks[rk]
        return reverted

@dataclass
class UsersTransactionManagerAccountCoreRecord:
    """Transaction & Rollback Manager record for AccountCore in Users (USR)."""
    account_core_id: str
    users_trma_stage: str = "PENDING"
    login_streak_trma: float = 27.8
    usr_trma_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "trma", "account_core"])
    usr_trma_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_trma(self, weight: float = 1.33) -> float:
        """Evaluate trma weighted login_streak score for AccountCore."""
        usr_trma_accoun_raw = (self.login_streak_trma * weight) + 3.8
        usr_trma_accoun_clamped = max(24.0, min(123.0, usr_trma_accoun_raw))
        return round(usr_trma_accoun_clamped, 4)

    def validate_account_core_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore transaction_manager invariants and login_streak bounds [24.0, 123.0]."""
        usr_trma_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_trma_accoun_issues.append("USR-trma-01: missing account_core_id")
        if self.login_streak_trma < 24.0 or self.login_streak_trma > 123.0:
            usr_trma_accoun_issues.append(f"USR-trma-01: login_streak={self.login_streak_trma} outside [24.0, 123.0]")
        if self.users_trma_stage not in USR_TRANSACTION_MANAGER_STATES:
            usr_trma_accoun_issues.append(f"USR-trma-01: invalid stage {self.users_trma_stage}")
        return len(usr_trma_accoun_issues) == 0, usr_trma_accoun_issues


class UsersTransactionManagerAccountCoreProcessor:
    """Transaction & Rollback Manager processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 123
    USR_ACCOUNT_CORE_FACTOR = 1.33

    def __init__(self):
        self._usr_trma_accoun_registry: Dict[str, UsersTransactionManagerAccountCoreRecord] = {}
        self._usr_trma_accoun_audit: List[str] = []

    def upsert_account_core_trma(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersTransactionManagerAccountCoreRecord:
        """Create or update AccountCore record with login_streak in transaction_manager."""
        usr_trma_accoun_rec = UsersTransactionManagerAccountCoreRecord(
            account_core_id=rec_id,
            users_trma_stage=stage,
            login_streak_trma=float(value),
        )
        self._usr_trma_accoun_registry[rec_id] = usr_trma_accoun_rec
        self._usr_trma_accoun_audit.append(f"USR:trma:AccountCore:{rec_id}={value:.2f}")
        return usr_trma_accoun_rec

    def quantiles_account_core_band(self, usr_trma_accoun_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AccountCore login_streak."""
        if not usr_trma_accoun_values:
            return {"entity": "AccountCore", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_trma_accoun_sorted = sorted(round(v * self.USR_ACCOUNT_CORE_FACTOR + 3.8, 4) for v in usr_trma_accoun_values)
        usr_trma_accoun_k = len(usr_trma_accoun_sorted) - 1
        usr_trma_accoun_p25 = usr_trma_accoun_sorted[int(0.25 * usr_trma_accoun_k)]
        usr_trma_accoun_p50 = usr_trma_accoun_sorted[int(0.50 * usr_trma_accoun_k)]
        usr_trma_accoun_p90 = usr_trma_accoun_sorted[int(0.90 * usr_trma_accoun_k)]
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "p25": usr_trma_accoun_p25,
            "p50": usr_trma_accoun_p50,
            "p90": usr_trma_accoun_p90,
        }

    def filter_account_core_above_trma(self, min_login_streak: float = 24.0) -> List[UsersTransactionManagerAccountCoreRecord]:
        """Return AccountCore records in transaction_manager where login_streak_trma >= threshold."""
        return [r for r in self._usr_trma_accoun_registry.values() if r.login_streak_trma >= min_login_streak]

    def export_account_core_snapshot_trma(self) -> str:
        """Serialize AccountCore transaction_manager registry state as JSON snapshot."""
        usr_trma_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_trma_stage,
                "login_streak": r.login_streak_trma,
                "score": r.compute_account_core_score_trma(),
            }
            for r in self._usr_trma_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "transaction_manager", "entity": "AccountCore", "rows": usr_trma_accoun_rows}, indent=2)

@dataclass
class UsersTransactionManagerLockoutGuardRecord:
    """Transaction & Rollback Manager record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_trma_stage: str = "ACTIVE"
    failed_cnt_trma: float = 13.5
    usr_trma_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "trma", "lockout_guard"])
    usr_trma_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_trma(self, weight: float = 1.5) -> float:
        """Evaluate trma weighted failed_cnt score for LockoutGuard."""
        usr_trma_lockou_raw = (self.failed_cnt_trma * weight) + 3.5
        usr_trma_lockou_clamped = max(10.0, min(152.0, usr_trma_lockou_raw))
        return round(usr_trma_lockou_clamped, 4)

    def validate_lockout_guard_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard transaction_manager invariants and failed_cnt bounds [10.0, 152.0]."""
        usr_trma_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_trma_lockou_issues.append("USR-trma-02: missing lockout_guard_id")
        if self.failed_cnt_trma < 10.0 or self.failed_cnt_trma > 152.0:
            usr_trma_lockou_issues.append(f"USR-trma-02: failed_cnt={self.failed_cnt_trma} outside [10.0, 152.0]")
        if self.users_trma_stage not in USR_TRANSACTION_MANAGER_STATES:
            usr_trma_lockou_issues.append(f"USR-trma-02: invalid stage {self.users_trma_stage}")
        return len(usr_trma_lockou_issues) == 0, usr_trma_lockou_issues


class UsersTransactionManagerLockoutGuardProcessor:
    """Transaction & Rollback Manager processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 152
    USR_LOCKOUT_GUARD_FACTOR = 1.5

    def __init__(self):
        self._usr_trma_lockou_registry: Dict[str, UsersTransactionManagerLockoutGuardRecord] = {}
        self._usr_trma_lockou_audit: List[str] = []

    def upsert_lockout_guard_trma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersTransactionManagerLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in transaction_manager."""
        usr_trma_lockou_rec = UsersTransactionManagerLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_trma_stage=stage,
            failed_cnt_trma=float(value),
        )
        self._usr_trma_lockou_registry[rec_id] = usr_trma_lockou_rec
        self._usr_trma_lockou_audit.append(f"USR:trma:LockoutGuard:{rec_id}={value:.2f}")
        return usr_trma_lockou_rec

    def audit_lockout_guard_drift(self, usr_trma_lockou_obs: List[float]) -> Dict[str, Any]:
        """Evaluate LockoutGuard threshold drift and integrity digest."""
        usr_trma_lockou_breaches = [x for x in usr_trma_lockou_obs if x < 10.0 or x > 152.0]
        usr_trma_lockou_digest_src = f"USR:trma:LockoutGuard:{len(usr_trma_lockou_obs)}:{len(usr_trma_lockou_breaches)}"
        usr_trma_lockou_digest = hashlib.sha256(usr_trma_lockou_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_trma_lockou_ratio = round(len(usr_trma_lockou_breaches) / float(len(usr_trma_lockou_obs)), 4) if usr_trma_lockou_obs else 0.0
        return {
            "entity": "LockoutGuard",
            "total": len(usr_trma_lockou_obs),
            "breaches": len(usr_trma_lockou_breaches),
            "breach_ratio": usr_trma_lockou_ratio,
            "digest": usr_trma_lockou_digest,
        }

    def filter_lockout_guard_above_trma(self, min_failed_cnt: float = 13.5) -> List[UsersTransactionManagerLockoutGuardRecord]:
        """Return LockoutGuard records in transaction_manager where failed_cnt_trma >= threshold."""
        return [r for r in self._usr_trma_lockou_registry.values() if r.failed_cnt_trma >= min_failed_cnt]

    def export_lockout_guard_snapshot_trma(self) -> str:
        """Serialize LockoutGuard transaction_manager registry state as JSON snapshot."""
        usr_trma_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_trma_stage,
                "failed_cnt": r.failed_cnt_trma,
                "score": r.compute_lockout_guard_score_trma(),
            }
            for r in self._usr_trma_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "transaction_manager", "entity": "LockoutGuard", "rows": usr_trma_lockou_rows}, indent=2)

@dataclass
class UsersTransactionManagerActivityPulseRecord:
    """Transaction & Rollback Manager record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_trma_stage: str = "LOCKED"
    session_age_trma: float = 24.2
    usr_trma_activi_tags: List[str] = field(default_factory=lambda: ["USR", "trma", "activity_pulse"])
    usr_trma_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_trma(self, weight: float = 1.67) -> float:
        """Evaluate trma weighted session_age score for ActivityPulse."""
        usr_trma_activi_raw = (self.session_age_trma * weight) + 3.2
        usr_trma_activi_clamped = max(21.0, min(181.0, usr_trma_activi_raw))
        return round(usr_trma_activi_clamped, 4)

    def validate_activity_pulse_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse transaction_manager invariants and session_age bounds [21.0, 181.0]."""
        usr_trma_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_trma_activi_issues.append("USR-trma-03: missing activity_pulse_id")
        if self.session_age_trma < 21.0 or self.session_age_trma > 181.0:
            usr_trma_activi_issues.append(f"USR-trma-03: session_age={self.session_age_trma} outside [21.0, 181.0]")
        if self.users_trma_stage not in USR_TRANSACTION_MANAGER_STATES:
            usr_trma_activi_issues.append(f"USR-trma-03: invalid stage {self.users_trma_stage}")
        return len(usr_trma_activi_issues) == 0, usr_trma_activi_issues


class UsersTransactionManagerActivityPulseProcessor:
    """Transaction & Rollback Manager processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 181
    USR_ACTIVITY_PULSE_FACTOR = 1.67

    def __init__(self):
        self._usr_trma_activi_registry: Dict[str, UsersTransactionManagerActivityPulseRecord] = {}
        self._usr_trma_activi_audit: List[str] = []

    def upsert_activity_pulse_trma(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersTransactionManagerActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in transaction_manager."""
        usr_trma_activi_rec = UsersTransactionManagerActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_trma_stage=stage,
            session_age_trma=float(value),
        )
        self._usr_trma_activi_registry[rec_id] = usr_trma_activi_rec
        self._usr_trma_activi_audit.append(f"USR:trma:ActivityPulse:{rec_id}={value:.2f}")
        return usr_trma_activi_rec

    def entropy_activity_pulse_buckets(self, usr_trma_activi_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ActivityPulse."""
        if not usr_trma_activi_points:
            return {"entity": "ActivityPulse", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        usr_trma_activi_lo, usr_trma_activi_hi = min(usr_trma_activi_points), max(usr_trma_activi_points)
        usr_trma_activi_span = (usr_trma_activi_hi - usr_trma_activi_lo) or 1.0
        usr_trma_activi_hist = [0] * bins
        for usr_trma_activi_p in usr_trma_activi_points:
            usr_trma_activi_bi = min(bins - 1, int(((usr_trma_activi_p - usr_trma_activi_lo) / usr_trma_activi_span) * bins))
            usr_trma_activi_hist[usr_trma_activi_bi] += 1
        usr_trma_activi_tot = float(len(usr_trma_activi_points))
        usr_trma_activi_ent = -sum((c / usr_trma_activi_tot) * math.log2(c / usr_trma_activi_tot) for c in usr_trma_activi_hist if c > 0)
        return {
            "entity": "ActivityPulse",
            "bins": usr_trma_activi_hist,
            "entropy": round(usr_trma_activi_ent, 4),
        }

    def filter_activity_pulse_above_trma(self, min_session_age: float = 28.0) -> List[UsersTransactionManagerActivityPulseRecord]:
        """Return ActivityPulse records in transaction_manager where session_age_trma >= threshold."""
        return [r for r in self._usr_trma_activi_registry.values() if r.session_age_trma >= min_session_age]

    def export_activity_pulse_snapshot_trma(self) -> str:
        """Serialize ActivityPulse transaction_manager registry state as JSON snapshot."""
        usr_trma_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_trma_stage,
                "session_age": r.session_age_trma,
                "score": r.compute_activity_pulse_score_trma(),
            }
            for r in self._usr_trma_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "transaction_manager", "entity": "ActivityPulse", "rows": usr_trma_activi_rows}, indent=2)

@dataclass
class UsersTransactionManagerProfilePrefsRecord:
    """Transaction & Rollback Manager record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_trma_stage: str = "ARCHIVED"
    trust_score_trma: float = 9.9
    usr_trma_profil_tags: List[str] = field(default_factory=lambda: ["USR", "trma", "profile_prefs"])
    usr_trma_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_trma(self, weight: float = 1.84) -> float:
        """Evaluate trma weighted trust_score score for ProfilePrefs."""
        usr_trma_profil_raw = (self.trust_score_trma * weight) + 2.9
        usr_trma_profil_clamped = max(7.0, min(60.0, usr_trma_profil_raw))
        return round(usr_trma_profil_clamped, 4)

    def validate_profile_prefs_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs transaction_manager invariants and trust_score bounds [7.0, 60.0]."""
        usr_trma_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_trma_profil_issues.append("USR-trma-04: missing profile_prefs_id")
        if self.trust_score_trma < 7.0 or self.trust_score_trma > 60.0:
            usr_trma_profil_issues.append(f"USR-trma-04: trust_score={self.trust_score_trma} outside [7.0, 60.0]")
        if self.users_trma_stage not in USR_TRANSACTION_MANAGER_STATES:
            usr_trma_profil_issues.append(f"USR-trma-04: invalid stage {self.users_trma_stage}")
        return len(usr_trma_profil_issues) == 0, usr_trma_profil_issues


class UsersTransactionManagerProfilePrefsProcessor:
    """Transaction & Rollback Manager processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 60
    USR_PROFILE_PREFS_FACTOR = 1.84

    def __init__(self):
        self._usr_trma_profil_registry: Dict[str, UsersTransactionManagerProfilePrefsRecord] = {}
        self._usr_trma_profil_audit: List[str] = []

    def upsert_profile_prefs_trma(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersTransactionManagerProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in transaction_manager."""
        usr_trma_profil_rec = UsersTransactionManagerProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_trma_stage=stage,
            trust_score_trma=float(value),
        )
        self._usr_trma_profil_registry[rec_id] = usr_trma_profil_rec
        self._usr_trma_profil_audit.append(f"USR:trma:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_trma_profil_rec

    def evaluate_profile_prefs_cohort(self, usr_trma_profil_samples: List[float]) -> Dict[str, Any]:
        """Compute ProfilePrefs cohort dispersion and z-score outlier count."""
        if not usr_trma_profil_samples:
            return {"entity": "ProfilePrefs", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        usr_trma_profil_scaled = [round((v * self.USR_PROFILE_PREFS_FACTOR) + 2.9, 4) for v in usr_trma_profil_samples]
        usr_trma_profil_n = len(usr_trma_profil_scaled)
        usr_trma_profil_mean = sum(usr_trma_profil_scaled) / float(usr_trma_profil_n)
        usr_trma_profil_var = sum((x - usr_trma_profil_mean) ** 2 for x in usr_trma_profil_scaled) / float(usr_trma_profil_n)
        usr_trma_profil_std = math.sqrt(usr_trma_profil_var) or 1e-6
        usr_trma_profil_outliers = sum(1 for x in usr_trma_profil_scaled if abs(x - usr_trma_profil_mean) > 2.0 * usr_trma_profil_std)
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "count": usr_trma_profil_n,
            "mean": round(usr_trma_profil_mean, 4),
            "std_dev": round(usr_trma_profil_std, 4),
            "outliers": usr_trma_profil_outliers,
        }

    def filter_profile_prefs_above_trma(self, min_trust_score: float = 17.5) -> List[UsersTransactionManagerProfilePrefsRecord]:
        """Return ProfilePrefs records in transaction_manager where trust_score_trma >= threshold."""
        return [r for r in self._usr_trma_profil_registry.values() if r.trust_score_trma >= min_trust_score]

    def export_profile_prefs_snapshot_trma(self) -> str:
        """Serialize ProfilePrefs transaction_manager registry state as JSON snapshot."""
        usr_trma_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_trma_stage,
                "trust_score": r.trust_score_trma,
                "score": r.compute_profile_prefs_score_trma(),
            }
            for r in self._usr_trma_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "transaction_manager", "entity": "ProfilePrefs", "rows": usr_trma_profil_rows}, indent=2)

@dataclass
class UsersTransactionManagerRoleLinkRecord:
    """Transaction & Rollback Manager record for RoleLink in Users (USR)."""
    role_link_id: str
    users_trma_stage: str = "PENDING"
    login_streak_trma: float = 20.6
    usr_trma_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "trma", "role_link"])
    usr_trma_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_trma(self, weight: float = 1.16) -> float:
        """Evaluate trma weighted login_streak score for RoleLink."""
        usr_trma_role_l_raw = (self.login_streak_trma * weight) + 2.6
        usr_trma_role_l_clamped = max(18.0, min(89.0, usr_trma_role_l_raw))
        return round(usr_trma_role_l_clamped, 4)

    def validate_role_link_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink transaction_manager invariants and login_streak bounds [18.0, 89.0]."""
        usr_trma_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_trma_role_l_issues.append("USR-trma-05: missing role_link_id")
        if self.login_streak_trma < 18.0 or self.login_streak_trma > 89.0:
            usr_trma_role_l_issues.append(f"USR-trma-05: login_streak={self.login_streak_trma} outside [18.0, 89.0]")
        if self.users_trma_stage not in USR_TRANSACTION_MANAGER_STATES:
            usr_trma_role_l_issues.append(f"USR-trma-05: invalid stage {self.users_trma_stage}")
        return len(usr_trma_role_l_issues) == 0, usr_trma_role_l_issues


class UsersTransactionManagerRoleLinkProcessor:
    """Transaction & Rollback Manager processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 89
    USR_ROLE_LINK_FACTOR = 1.16

    def __init__(self):
        self._usr_trma_role_l_registry: Dict[str, UsersTransactionManagerRoleLinkRecord] = {}
        self._usr_trma_role_l_audit: List[str] = []

    def upsert_role_link_trma(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersTransactionManagerRoleLinkRecord:
        """Create or update RoleLink record with login_streak in transaction_manager."""
        usr_trma_role_l_rec = UsersTransactionManagerRoleLinkRecord(
            role_link_id=rec_id,
            users_trma_stage=stage,
            login_streak_trma=float(value),
        )
        self._usr_trma_role_l_registry[rec_id] = usr_trma_role_l_rec
        self._usr_trma_role_l_audit.append(f"USR:trma:RoleLink:{rec_id}={value:.2f}")
        return usr_trma_role_l_rec

    def smooth_role_link_series(self, usr_trma_role_l_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleLink login_streak time series."""
        if not usr_trma_role_l_series:
            return {"entity": "RoleLink", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        usr_trma_role_l_ema = usr_trma_role_l_series[0] * self.USR_ROLE_LINK_FACTOR
        usr_trma_role_l_prev = usr_trma_role_l_ema
        for usr_trma_role_l_pt in usr_trma_role_l_series[1:]:
            usr_trma_role_l_prev = usr_trma_role_l_ema
            usr_trma_role_l_adj = (usr_trma_role_l_pt * self.USR_ROLE_LINK_FACTOR) + 2.6
            usr_trma_role_l_ema = (alpha * usr_trma_role_l_adj) + ((1.0 - alpha) * usr_trma_role_l_ema)
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "ema": round(usr_trma_role_l_ema, 4),
            "slope": round(usr_trma_role_l_ema - usr_trma_role_l_prev, 4),
        }

    def filter_role_link_above_trma(self, min_login_streak: float = 32.0) -> List[UsersTransactionManagerRoleLinkRecord]:
        """Return RoleLink records in transaction_manager where login_streak_trma >= threshold."""
        return [r for r in self._usr_trma_role_l_registry.values() if r.login_streak_trma >= min_login_streak]

    def export_role_link_snapshot_trma(self) -> str:
        """Serialize RoleLink transaction_manager registry state as JSON snapshot."""
        usr_trma_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_trma_stage,
                "login_streak": r.login_streak_trma,
                "score": r.compute_role_link_score_trma(),
            }
            for r in self._usr_trma_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "transaction_manager", "entity": "RoleLink", "rows": usr_trma_role_l_rows}, indent=2)

@dataclass
class UsersTransactionManagerDeactivateLogRecord:
    """Transaction & Rollback Manager record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_trma_stage: str = "ACTIVE"
    failed_cnt_trma: float = 6.3
    usr_trma_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "trma", "deactivate_log"])
    usr_trma_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_trma(self, weight: float = 1.33) -> float:
        """Evaluate trma weighted failed_cnt score for DeactivateLog."""
        usr_trma_deacti_raw = (self.failed_cnt_trma * weight) + 2.3
        usr_trma_deacti_clamped = max(4.0, min(118.0, usr_trma_deacti_raw))
        return round(usr_trma_deacti_clamped, 4)

    def validate_deactivate_log_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog transaction_manager invariants and failed_cnt bounds [4.0, 118.0]."""
        usr_trma_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_trma_deacti_issues.append("USR-trma-06: missing deactivate_log_id")
        if self.failed_cnt_trma < 4.0 or self.failed_cnt_trma > 118.0:
            usr_trma_deacti_issues.append(f"USR-trma-06: failed_cnt={self.failed_cnt_trma} outside [4.0, 118.0]")
        if self.users_trma_stage not in USR_TRANSACTION_MANAGER_STATES:
            usr_trma_deacti_issues.append(f"USR-trma-06: invalid stage {self.users_trma_stage}")
        return len(usr_trma_deacti_issues) == 0, usr_trma_deacti_issues


class UsersTransactionManagerDeactivateLogProcessor:
    """Transaction & Rollback Manager processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 118
    USR_DEACTIVATE_LOG_FACTOR = 1.33

    def __init__(self):
        self._usr_trma_deacti_registry: Dict[str, UsersTransactionManagerDeactivateLogRecord] = {}
        self._usr_trma_deacti_audit: List[str] = []

    def upsert_deactivate_log_trma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersTransactionManagerDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in transaction_manager."""
        usr_trma_deacti_rec = UsersTransactionManagerDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_trma_stage=stage,
            failed_cnt_trma=float(value),
        )
        self._usr_trma_deacti_registry[rec_id] = usr_trma_deacti_rec
        self._usr_trma_deacti_audit.append(f"USR:trma:DeactivateLog:{rec_id}={value:.2f}")
        return usr_trma_deacti_rec

    def quantiles_deactivate_log_band(self, usr_trma_deacti_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DeactivateLog failed_cnt."""
        if not usr_trma_deacti_values:
            return {"entity": "DeactivateLog", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_trma_deacti_sorted = sorted(round(v * self.USR_DEACTIVATE_LOG_FACTOR + 2.3, 4) for v in usr_trma_deacti_values)
        usr_trma_deacti_k = len(usr_trma_deacti_sorted) - 1
        usr_trma_deacti_p25 = usr_trma_deacti_sorted[int(0.25 * usr_trma_deacti_k)]
        usr_trma_deacti_p50 = usr_trma_deacti_sorted[int(0.50 * usr_trma_deacti_k)]
        usr_trma_deacti_p90 = usr_trma_deacti_sorted[int(0.90 * usr_trma_deacti_k)]
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "p25": usr_trma_deacti_p25,
            "p50": usr_trma_deacti_p50,
            "p90": usr_trma_deacti_p90,
        }

    def filter_deactivate_log_above_trma(self, min_failed_cnt: float = 21.5) -> List[UsersTransactionManagerDeactivateLogRecord]:
        """Return DeactivateLog records in transaction_manager where failed_cnt_trma >= threshold."""
        return [r for r in self._usr_trma_deacti_registry.values() if r.failed_cnt_trma >= min_failed_cnt]

    def export_deactivate_log_snapshot_trma(self) -> str:
        """Serialize DeactivateLog transaction_manager registry state as JSON snapshot."""
        usr_trma_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_trma_stage,
                "failed_cnt": r.failed_cnt_trma,
                "score": r.compute_deactivate_log_score_trma(),
            }
            for r in self._usr_trma_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "transaction_manager", "entity": "DeactivateLog", "rows": usr_trma_deacti_rows}, indent=2)
