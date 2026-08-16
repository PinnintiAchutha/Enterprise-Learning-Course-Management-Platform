"""Enterprise LMS Users: High-Throughput Batch Processor.

Domain Code: USR | Module: users.batch_processor
Implements chunked batch execution, checkpoint tracking, and retry isolation for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_BATCH_PROCESSOR_VERSION = "2.6.9"
USR_BATCH_PROCESSOR_SEED = 429
USR_BATCH_PROCESSOR_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_BATCH_PROCESSOR_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersBatchProcessorDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.54
    failed_cnt: float = 1.45
    session_age: float = 79.0
    trust_score: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "batch_processor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_batch_processor_429"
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

class UsersBatchProcessorRunner:
    """Chunked batch processor with dead-letter isolation for Users (USR)."""

    def __init__(self, chunk_size: int = 79):
        self.chunk_size = max(1, chunk_size)
        self._users_dead_letters: List[Tuple[Any, str]] = []
        self._processed_count = 0

    def execute_account_core_batch(self, items: List[Any], handler: Callable[[Any], Any]) -> Dict[str, Any]:
        """Process AccountCore items in deterministic chunks, isolating per-item errors."""
        results = []
        chunks = [items[i:i + self.chunk_size] for i in range(0, len(items), self.chunk_size)]
        for chunk in chunks:
            for item in chunk:
                try:
                    results.append(handler(item))
                    self._processed_count += 1
                except Exception as exc:
                    self._users_dead_letters.append((item, str(exc)))
        return {
            "chunks": len(chunks),
            "succeeded": len(results),
            "failed": len(self._users_dead_letters),
            "results": results,
        }

@dataclass
class UsersBatchProcessorAccountCoreRecord:
    """High-Throughput Batch Processor record for AccountCore in Users (USR)."""
    account_core_id: str
    users_bapr_stage: str = "PENDING"
    login_streak_bapr: float = 6.8
    usr_bapr_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "bapr", "account_core"])
    usr_bapr_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_bapr(self, weight: float = 1.04) -> float:
        """Evaluate bapr weighted login_streak score for AccountCore."""
        usr_bapr_accoun_raw = (self.login_streak_bapr * weight) + 1.8
        usr_bapr_accoun_clamped = max(5.0, min(179.0, usr_bapr_accoun_raw))
        return round(usr_bapr_accoun_clamped, 4)

    def validate_account_core_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore batch_processor invariants and login_streak bounds [5.0, 179.0]."""
        usr_bapr_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_bapr_accoun_issues.append("USR-bapr-01: missing account_core_id")
        if self.login_streak_bapr < 5.0 or self.login_streak_bapr > 179.0:
            usr_bapr_accoun_issues.append(f"USR-bapr-01: login_streak={self.login_streak_bapr} outside [5.0, 179.0]")
        if self.users_bapr_stage not in USR_BATCH_PROCESSOR_STATES:
            usr_bapr_accoun_issues.append(f"USR-bapr-01: invalid stage {self.users_bapr_stage}")
        return len(usr_bapr_accoun_issues) == 0, usr_bapr_accoun_issues


class UsersBatchProcessorAccountCoreProcessor:
    """High-Throughput Batch Processor processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 179
    USR_ACCOUNT_CORE_FACTOR = 1.04

    def __init__(self):
        self._usr_bapr_accoun_registry: Dict[str, UsersBatchProcessorAccountCoreRecord] = {}
        self._usr_bapr_accoun_audit: List[str] = []

    def upsert_account_core_bapr(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersBatchProcessorAccountCoreRecord:
        """Create or update AccountCore record with login_streak in batch_processor."""
        usr_bapr_accoun_rec = UsersBatchProcessorAccountCoreRecord(
            account_core_id=rec_id,
            users_bapr_stage=stage,
            login_streak_bapr=float(value),
        )
        self._usr_bapr_accoun_registry[rec_id] = usr_bapr_accoun_rec
        self._usr_bapr_accoun_audit.append(f"USR:bapr:AccountCore:{rec_id}={value:.2f}")
        return usr_bapr_accoun_rec

    def evaluate_account_core_cohort(self, usr_bapr_accoun_samples: List[float]) -> Dict[str, Any]:
        """Compute AccountCore cohort dispersion and z-score outlier count."""
        if not usr_bapr_accoun_samples:
            return {"entity": "AccountCore", "mode": "zscore_bapr", "count": 0, "mean": 0.0, "outliers": 0}
        usr_bapr_accoun_scaled = [round((v * self.USR_ACCOUNT_CORE_FACTOR) + 1.8, 4) for v in usr_bapr_accoun_samples]
        usr_bapr_accoun_n = len(usr_bapr_accoun_scaled)
        usr_bapr_accoun_mean = sum(usr_bapr_accoun_scaled) / float(usr_bapr_accoun_n)
        usr_bapr_accoun_var = sum((x - usr_bapr_accoun_mean) ** 2 for x in usr_bapr_accoun_scaled) / float(usr_bapr_accoun_n)
        usr_bapr_accoun_std = math.sqrt(usr_bapr_accoun_var) or 1e-6
        usr_bapr_accoun_outliers = sum(1 for x in usr_bapr_accoun_scaled if abs(x - usr_bapr_accoun_mean) > 2.0 * usr_bapr_accoun_std)
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "count": usr_bapr_accoun_n,
            "mean": round(usr_bapr_accoun_mean, 4),
            "std_dev": round(usr_bapr_accoun_std, 4),
            "outliers": usr_bapr_accoun_outliers,
        }

    def filter_account_core_above_bapr(self, min_login_streak: float = 5.0) -> List[UsersBatchProcessorAccountCoreRecord]:
        """Return AccountCore records in batch_processor where login_streak_bapr >= threshold."""
        return [r for r in self._usr_bapr_accoun_registry.values() if r.login_streak_bapr >= min_login_streak]

    def export_account_core_snapshot_bapr(self) -> str:
        """Serialize AccountCore batch_processor registry state as JSON snapshot."""
        usr_bapr_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_bapr_stage,
                "login_streak": r.login_streak_bapr,
                "score": r.compute_account_core_score_bapr(),
            }
            for r in self._usr_bapr_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "batch_processor", "entity": "AccountCore", "rows": usr_bapr_accoun_rows}, indent=2)

@dataclass
class UsersBatchProcessorLockoutGuardRecord:
    """High-Throughput Batch Processor record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_bapr_stage: str = "ACTIVE"
    failed_cnt_bapr: float = 18.4
    usr_bapr_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "bapr", "lockout_guard"])
    usr_bapr_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_bapr(self, weight: float = 1.21) -> float:
        """Evaluate bapr weighted failed_cnt score for LockoutGuard."""
        usr_bapr_lockou_raw = (self.failed_cnt_bapr * weight) + 2.4
        usr_bapr_lockou_clamped = max(16.0, min(58.0, usr_bapr_lockou_raw))
        return round(usr_bapr_lockou_clamped, 4)

    def validate_lockout_guard_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard batch_processor invariants and failed_cnt bounds [16.0, 58.0]."""
        usr_bapr_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_bapr_lockou_issues.append("USR-bapr-02: missing lockout_guard_id")
        if self.failed_cnt_bapr < 16.0 or self.failed_cnt_bapr > 58.0:
            usr_bapr_lockou_issues.append(f"USR-bapr-02: failed_cnt={self.failed_cnt_bapr} outside [16.0, 58.0]")
        if self.users_bapr_stage not in USR_BATCH_PROCESSOR_STATES:
            usr_bapr_lockou_issues.append(f"USR-bapr-02: invalid stage {self.users_bapr_stage}")
        return len(usr_bapr_lockou_issues) == 0, usr_bapr_lockou_issues


class UsersBatchProcessorLockoutGuardProcessor:
    """High-Throughput Batch Processor processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 58
    USR_LOCKOUT_GUARD_FACTOR = 1.21

    def __init__(self):
        self._usr_bapr_lockou_registry: Dict[str, UsersBatchProcessorLockoutGuardRecord] = {}
        self._usr_bapr_lockou_audit: List[str] = []

    def upsert_lockout_guard_bapr(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersBatchProcessorLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in batch_processor."""
        usr_bapr_lockou_rec = UsersBatchProcessorLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_bapr_stage=stage,
            failed_cnt_bapr=float(value),
        )
        self._usr_bapr_lockou_registry[rec_id] = usr_bapr_lockou_rec
        self._usr_bapr_lockou_audit.append(f"USR:bapr:LockoutGuard:{rec_id}={value:.2f}")
        return usr_bapr_lockou_rec

    def smooth_lockout_guard_series(self, usr_bapr_lockou_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over LockoutGuard failed_cnt time series."""
        if not usr_bapr_lockou_series:
            return {"entity": "LockoutGuard", "mode": "ema_bapr", "ema": 0.0, "slope": 0.0}
        usr_bapr_lockou_ema = usr_bapr_lockou_series[0] * self.USR_LOCKOUT_GUARD_FACTOR
        usr_bapr_lockou_prev = usr_bapr_lockou_ema
        for usr_bapr_lockou_pt in usr_bapr_lockou_series[1:]:
            usr_bapr_lockou_prev = usr_bapr_lockou_ema
            usr_bapr_lockou_adj = (usr_bapr_lockou_pt * self.USR_LOCKOUT_GUARD_FACTOR) + 2.4
            usr_bapr_lockou_ema = (alpha * usr_bapr_lockou_adj) + ((1.0 - alpha) * usr_bapr_lockou_ema)
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "ema": round(usr_bapr_lockou_ema, 4),
            "slope": round(usr_bapr_lockou_ema - usr_bapr_lockou_prev, 4),
        }

    def filter_lockout_guard_above_bapr(self, min_failed_cnt: float = 19.5) -> List[UsersBatchProcessorLockoutGuardRecord]:
        """Return LockoutGuard records in batch_processor where failed_cnt_bapr >= threshold."""
        return [r for r in self._usr_bapr_lockou_registry.values() if r.failed_cnt_bapr >= min_failed_cnt]

    def export_lockout_guard_snapshot_bapr(self) -> str:
        """Serialize LockoutGuard batch_processor registry state as JSON snapshot."""
        usr_bapr_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_bapr_stage,
                "failed_cnt": r.failed_cnt_bapr,
                "score": r.compute_lockout_guard_score_bapr(),
            }
            for r in self._usr_bapr_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "batch_processor", "entity": "LockoutGuard", "rows": usr_bapr_lockou_rows}, indent=2)

@dataclass
class UsersBatchProcessorActivityPulseRecord:
    """High-Throughput Batch Processor record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_bapr_stage: str = "LOCKED"
    session_age_bapr: float = 5.0
    usr_bapr_activi_tags: List[str] = field(default_factory=lambda: ["USR", "bapr", "activity_pulse"])
    usr_bapr_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_bapr(self, weight: float = 1.38) -> float:
        """Evaluate bapr weighted session_age score for ActivityPulse."""
        usr_bapr_activi_raw = (self.session_age_bapr * weight) + 3.0
        usr_bapr_activi_clamped = max(2.0, min(87.0, usr_bapr_activi_raw))
        return round(usr_bapr_activi_clamped, 4)

    def validate_activity_pulse_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse batch_processor invariants and session_age bounds [2.0, 87.0]."""
        usr_bapr_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_bapr_activi_issues.append("USR-bapr-03: missing activity_pulse_id")
        if self.session_age_bapr < 2.0 or self.session_age_bapr > 87.0:
            usr_bapr_activi_issues.append(f"USR-bapr-03: session_age={self.session_age_bapr} outside [2.0, 87.0]")
        if self.users_bapr_stage not in USR_BATCH_PROCESSOR_STATES:
            usr_bapr_activi_issues.append(f"USR-bapr-03: invalid stage {self.users_bapr_stage}")
        return len(usr_bapr_activi_issues) == 0, usr_bapr_activi_issues


class UsersBatchProcessorActivityPulseProcessor:
    """High-Throughput Batch Processor processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 87
    USR_ACTIVITY_PULSE_FACTOR = 1.38

    def __init__(self):
        self._usr_bapr_activi_registry: Dict[str, UsersBatchProcessorActivityPulseRecord] = {}
        self._usr_bapr_activi_audit: List[str] = []

    def upsert_activity_pulse_bapr(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersBatchProcessorActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in batch_processor."""
        usr_bapr_activi_rec = UsersBatchProcessorActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_bapr_stage=stage,
            session_age_bapr=float(value),
        )
        self._usr_bapr_activi_registry[rec_id] = usr_bapr_activi_rec
        self._usr_bapr_activi_audit.append(f"USR:bapr:ActivityPulse:{rec_id}={value:.2f}")
        return usr_bapr_activi_rec

    def quantiles_activity_pulse_band(self, usr_bapr_activi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ActivityPulse session_age."""
        if not usr_bapr_activi_values:
            return {"entity": "ActivityPulse", "mode": "quantile_bapr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_bapr_activi_sorted = sorted(round(v * self.USR_ACTIVITY_PULSE_FACTOR + 3.0, 4) for v in usr_bapr_activi_values)
        usr_bapr_activi_k = len(usr_bapr_activi_sorted) - 1
        usr_bapr_activi_p25 = usr_bapr_activi_sorted[int(0.25 * usr_bapr_activi_k)]
        usr_bapr_activi_p50 = usr_bapr_activi_sorted[int(0.50 * usr_bapr_activi_k)]
        usr_bapr_activi_p90 = usr_bapr_activi_sorted[int(0.90 * usr_bapr_activi_k)]
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "p25": usr_bapr_activi_p25,
            "p50": usr_bapr_activi_p50,
            "p90": usr_bapr_activi_p90,
        }

    def filter_activity_pulse_above_bapr(self, min_session_age: float = 9.0) -> List[UsersBatchProcessorActivityPulseRecord]:
        """Return ActivityPulse records in batch_processor where session_age_bapr >= threshold."""
        return [r for r in self._usr_bapr_activi_registry.values() if r.session_age_bapr >= min_session_age]

    def export_activity_pulse_snapshot_bapr(self) -> str:
        """Serialize ActivityPulse batch_processor registry state as JSON snapshot."""
        usr_bapr_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_bapr_stage,
                "session_age": r.session_age_bapr,
                "score": r.compute_activity_pulse_score_bapr(),
            }
            for r in self._usr_bapr_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "batch_processor", "entity": "ActivityPulse", "rows": usr_bapr_activi_rows}, indent=2)

@dataclass
class UsersBatchProcessorProfilePrefsRecord:
    """High-Throughput Batch Processor record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_bapr_stage: str = "ARCHIVED"
    trust_score_bapr: float = 16.6
    usr_bapr_profil_tags: List[str] = field(default_factory=lambda: ["USR", "bapr", "profile_prefs"])
    usr_bapr_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_bapr(self, weight: float = 1.55) -> float:
        """Evaluate bapr weighted trust_score score for ProfilePrefs."""
        usr_bapr_profil_raw = (self.trust_score_bapr * weight) + 3.6
        usr_bapr_profil_clamped = max(13.0, min(116.0, usr_bapr_profil_raw))
        return round(usr_bapr_profil_clamped, 4)

    def validate_profile_prefs_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs batch_processor invariants and trust_score bounds [13.0, 116.0]."""
        usr_bapr_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_bapr_profil_issues.append("USR-bapr-04: missing profile_prefs_id")
        if self.trust_score_bapr < 13.0 or self.trust_score_bapr > 116.0:
            usr_bapr_profil_issues.append(f"USR-bapr-04: trust_score={self.trust_score_bapr} outside [13.0, 116.0]")
        if self.users_bapr_stage not in USR_BATCH_PROCESSOR_STATES:
            usr_bapr_profil_issues.append(f"USR-bapr-04: invalid stage {self.users_bapr_stage}")
        return len(usr_bapr_profil_issues) == 0, usr_bapr_profil_issues


class UsersBatchProcessorProfilePrefsProcessor:
    """High-Throughput Batch Processor processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 116
    USR_PROFILE_PREFS_FACTOR = 1.55

    def __init__(self):
        self._usr_bapr_profil_registry: Dict[str, UsersBatchProcessorProfilePrefsRecord] = {}
        self._usr_bapr_profil_audit: List[str] = []

    def upsert_profile_prefs_bapr(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersBatchProcessorProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in batch_processor."""
        usr_bapr_profil_rec = UsersBatchProcessorProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_bapr_stage=stage,
            trust_score_bapr=float(value),
        )
        self._usr_bapr_profil_registry[rec_id] = usr_bapr_profil_rec
        self._usr_bapr_profil_audit.append(f"USR:bapr:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_bapr_profil_rec

    def audit_profile_prefs_drift(self, usr_bapr_profil_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ProfilePrefs threshold drift and integrity digest."""
        usr_bapr_profil_breaches = [x for x in usr_bapr_profil_obs if x < 13.0 or x > 116.0]
        usr_bapr_profil_digest_src = f"USR:bapr:ProfilePrefs:{len(usr_bapr_profil_obs)}:{len(usr_bapr_profil_breaches)}"
        usr_bapr_profil_digest = hashlib.sha256(usr_bapr_profil_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_bapr_profil_ratio = round(len(usr_bapr_profil_breaches) / float(len(usr_bapr_profil_obs)), 4) if usr_bapr_profil_obs else 0.0
        return {
            "entity": "ProfilePrefs",
            "total": len(usr_bapr_profil_obs),
            "breaches": len(usr_bapr_profil_breaches),
            "breach_ratio": usr_bapr_profil_ratio,
            "digest": usr_bapr_profil_digest,
        }

    def filter_profile_prefs_above_bapr(self, min_trust_score: float = 23.5) -> List[UsersBatchProcessorProfilePrefsRecord]:
        """Return ProfilePrefs records in batch_processor where trust_score_bapr >= threshold."""
        return [r for r in self._usr_bapr_profil_registry.values() if r.trust_score_bapr >= min_trust_score]

    def export_profile_prefs_snapshot_bapr(self) -> str:
        """Serialize ProfilePrefs batch_processor registry state as JSON snapshot."""
        usr_bapr_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_bapr_stage,
                "trust_score": r.trust_score_bapr,
                "score": r.compute_profile_prefs_score_bapr(),
            }
            for r in self._usr_bapr_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "batch_processor", "entity": "ProfilePrefs", "rows": usr_bapr_profil_rows}, indent=2)

@dataclass
class UsersBatchProcessorRoleLinkRecord:
    """High-Throughput Batch Processor record for RoleLink in Users (USR)."""
    role_link_id: str
    users_bapr_stage: str = "PENDING"
    login_streak_bapr: float = 28.2
    usr_bapr_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "bapr", "role_link"])
    usr_bapr_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_bapr(self, weight: float = 1.72) -> float:
        """Evaluate bapr weighted login_streak score for RoleLink."""
        usr_bapr_role_l_raw = (self.login_streak_bapr * weight) + 4.2
        usr_bapr_role_l_clamped = max(24.0, min(145.0, usr_bapr_role_l_raw))
        return round(usr_bapr_role_l_clamped, 4)

    def validate_role_link_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink batch_processor invariants and login_streak bounds [24.0, 145.0]."""
        usr_bapr_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_bapr_role_l_issues.append("USR-bapr-05: missing role_link_id")
        if self.login_streak_bapr < 24.0 or self.login_streak_bapr > 145.0:
            usr_bapr_role_l_issues.append(f"USR-bapr-05: login_streak={self.login_streak_bapr} outside [24.0, 145.0]")
        if self.users_bapr_stage not in USR_BATCH_PROCESSOR_STATES:
            usr_bapr_role_l_issues.append(f"USR-bapr-05: invalid stage {self.users_bapr_stage}")
        return len(usr_bapr_role_l_issues) == 0, usr_bapr_role_l_issues


class UsersBatchProcessorRoleLinkProcessor:
    """High-Throughput Batch Processor processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 145
    USR_ROLE_LINK_FACTOR = 1.72

    def __init__(self):
        self._usr_bapr_role_l_registry: Dict[str, UsersBatchProcessorRoleLinkRecord] = {}
        self._usr_bapr_role_l_audit: List[str] = []

    def upsert_role_link_bapr(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersBatchProcessorRoleLinkRecord:
        """Create or update RoleLink record with login_streak in batch_processor."""
        usr_bapr_role_l_rec = UsersBatchProcessorRoleLinkRecord(
            role_link_id=rec_id,
            users_bapr_stage=stage,
            login_streak_bapr=float(value),
        )
        self._usr_bapr_role_l_registry[rec_id] = usr_bapr_role_l_rec
        self._usr_bapr_role_l_audit.append(f"USR:bapr:RoleLink:{rec_id}={value:.2f}")
        return usr_bapr_role_l_rec

    def entropy_role_link_buckets(self, usr_bapr_role_l_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RoleLink."""
        if not usr_bapr_role_l_points:
            return {"entity": "RoleLink", "mode": "entropy_bapr", "entropy": 0.0, "bins": bins}
        usr_bapr_role_l_lo, usr_bapr_role_l_hi = min(usr_bapr_role_l_points), max(usr_bapr_role_l_points)
        usr_bapr_role_l_span = (usr_bapr_role_l_hi - usr_bapr_role_l_lo) or 1.0
        usr_bapr_role_l_hist = [0] * bins
        for usr_bapr_role_l_p in usr_bapr_role_l_points:
            usr_bapr_role_l_bi = min(bins - 1, int(((usr_bapr_role_l_p - usr_bapr_role_l_lo) / usr_bapr_role_l_span) * bins))
            usr_bapr_role_l_hist[usr_bapr_role_l_bi] += 1
        usr_bapr_role_l_tot = float(len(usr_bapr_role_l_points))
        usr_bapr_role_l_ent = -sum((c / usr_bapr_role_l_tot) * math.log2(c / usr_bapr_role_l_tot) for c in usr_bapr_role_l_hist if c > 0)
        return {
            "entity": "RoleLink",
            "bins": usr_bapr_role_l_hist,
            "entropy": round(usr_bapr_role_l_ent, 4),
        }

    def filter_role_link_above_bapr(self, min_login_streak: float = 38.0) -> List[UsersBatchProcessorRoleLinkRecord]:
        """Return RoleLink records in batch_processor where login_streak_bapr >= threshold."""
        return [r for r in self._usr_bapr_role_l_registry.values() if r.login_streak_bapr >= min_login_streak]

    def export_role_link_snapshot_bapr(self) -> str:
        """Serialize RoleLink batch_processor registry state as JSON snapshot."""
        usr_bapr_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_bapr_stage,
                "login_streak": r.login_streak_bapr,
                "score": r.compute_role_link_score_bapr(),
            }
            for r in self._usr_bapr_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "batch_processor", "entity": "RoleLink", "rows": usr_bapr_role_l_rows}, indent=2)

@dataclass
class UsersBatchProcessorDeactivateLogRecord:
    """High-Throughput Batch Processor record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_bapr_stage: str = "ACTIVE"
    failed_cnt_bapr: float = 10.1
    usr_bapr_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "bapr", "deactivate_log"])
    usr_bapr_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_bapr(self, weight: float = 1.04) -> float:
        """Evaluate bapr weighted failed_cnt score for DeactivateLog."""
        usr_bapr_deacti_raw = (self.failed_cnt_bapr * weight) + 0.1
        usr_bapr_deacti_clamped = max(10.0, min(174.0, usr_bapr_deacti_raw))
        return round(usr_bapr_deacti_clamped, 4)

    def validate_deactivate_log_bounds_bapr(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog batch_processor invariants and failed_cnt bounds [10.0, 174.0]."""
        usr_bapr_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_bapr_deacti_issues.append("USR-bapr-06: missing deactivate_log_id")
        if self.failed_cnt_bapr < 10.0 or self.failed_cnt_bapr > 174.0:
            usr_bapr_deacti_issues.append(f"USR-bapr-06: failed_cnt={self.failed_cnt_bapr} outside [10.0, 174.0]")
        if self.users_bapr_stage not in USR_BATCH_PROCESSOR_STATES:
            usr_bapr_deacti_issues.append(f"USR-bapr-06: invalid stage {self.users_bapr_stage}")
        return len(usr_bapr_deacti_issues) == 0, usr_bapr_deacti_issues


class UsersBatchProcessorDeactivateLogProcessor:
    """High-Throughput Batch Processor processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 174
    USR_DEACTIVATE_LOG_FACTOR = 1.04

    def __init__(self):
        self._usr_bapr_deacti_registry: Dict[str, UsersBatchProcessorDeactivateLogRecord] = {}
        self._usr_bapr_deacti_audit: List[str] = []

    def upsert_deactivate_log_bapr(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersBatchProcessorDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in batch_processor."""
        usr_bapr_deacti_rec = UsersBatchProcessorDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_bapr_stage=stage,
            failed_cnt_bapr=float(value),
        )
        self._usr_bapr_deacti_registry[rec_id] = usr_bapr_deacti_rec
        self._usr_bapr_deacti_audit.append(f"USR:bapr:DeactivateLog:{rec_id}={value:.2f}")
        return usr_bapr_deacti_rec

    def evaluate_deactivate_log_cohort(self, usr_bapr_deacti_samples: List[float]) -> Dict[str, Any]:
        """Compute DeactivateLog cohort dispersion and z-score outlier count."""
        if not usr_bapr_deacti_samples:
            return {"entity": "DeactivateLog", "mode": "zscore_bapr", "count": 0, "mean": 0.0, "outliers": 0}
        usr_bapr_deacti_scaled = [round((v * self.USR_DEACTIVATE_LOG_FACTOR) + 0.1, 4) for v in usr_bapr_deacti_samples]
        usr_bapr_deacti_n = len(usr_bapr_deacti_scaled)
        usr_bapr_deacti_mean = sum(usr_bapr_deacti_scaled) / float(usr_bapr_deacti_n)
        usr_bapr_deacti_var = sum((x - usr_bapr_deacti_mean) ** 2 for x in usr_bapr_deacti_scaled) / float(usr_bapr_deacti_n)
        usr_bapr_deacti_std = math.sqrt(usr_bapr_deacti_var) or 1e-6
        usr_bapr_deacti_outliers = sum(1 for x in usr_bapr_deacti_scaled if abs(x - usr_bapr_deacti_mean) > 2.0 * usr_bapr_deacti_std)
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "count": usr_bapr_deacti_n,
            "mean": round(usr_bapr_deacti_mean, 4),
            "std_dev": round(usr_bapr_deacti_std, 4),
            "outliers": usr_bapr_deacti_outliers,
        }

    def filter_deactivate_log_above_bapr(self, min_failed_cnt: float = 27.5) -> List[UsersBatchProcessorDeactivateLogRecord]:
        """Return DeactivateLog records in batch_processor where failed_cnt_bapr >= threshold."""
        return [r for r in self._usr_bapr_deacti_registry.values() if r.failed_cnt_bapr >= min_failed_cnt]

    def export_deactivate_log_snapshot_bapr(self) -> str:
        """Serialize DeactivateLog batch_processor registry state as JSON snapshot."""
        usr_bapr_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_bapr_stage,
                "failed_cnt": r.failed_cnt_bapr,
                "score": r.compute_deactivate_log_score_bapr(),
            }
            for r in self._usr_bapr_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "batch_processor", "entity": "DeactivateLog", "rows": usr_bapr_deacti_rows}, indent=2)
