"""Enterprise LMS Users: Cryptographic Audit Recorder.

Domain Code: USR | Module: users.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_AUDIT_RECORDER_VERSION = "2.6.5"
USR_AUDIT_RECORDER_SEED = 415
USR_AUDIT_RECORDER_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_AUDIT_RECORDER_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersAuditRecorderDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.4
    failed_cnt: float = 2.25
    session_age: float = 65.0
    trust_score: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_audit_recorder_415"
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

class UsersAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Users (USR)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"usr_audit_recorder_415_genesis").hexdigest()
        self._users_blocks: List[Dict[str, Any]] = []

    def append_account_core_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable AccountCore audit block linked to previous SHA-256 digest."""
        prev = self._users_blocks[-1]["block_hash"] if self._users_blocks else self._genesis
        seq = len(self._users_blocks) + 1
        body = {
            "seq": seq,
            "domain": "users",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._users_blocks.append(body)
        return body

    def verify_lockout_guard_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full LockoutGuard ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._users_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class UsersAuditRecorderAccountCoreRecord:
    """Cryptographic Audit Recorder record for AccountCore in Users (USR)."""
    account_core_id: str
    users_aure_stage: str = "PENDING"
    login_streak_aure: float = 18.3
    usr_aure_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "aure", "account_core"])
    usr_aure_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_aure(self, weight: float = 1.75) -> float:
        """Evaluate aure weighted login_streak score for AccountCore."""
        usr_aure_accoun_raw = (self.login_streak_aure * weight) + 2.3
        usr_aure_accoun_clamped = max(16.0, min(165.0, usr_aure_accoun_raw))
        return round(usr_aure_accoun_clamped, 4)

    def validate_account_core_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore audit_recorder invariants and login_streak bounds [16.0, 165.0]."""
        usr_aure_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_aure_accoun_issues.append("USR-aure-01: missing account_core_id")
        if self.login_streak_aure < 16.0 or self.login_streak_aure > 165.0:
            usr_aure_accoun_issues.append(f"USR-aure-01: login_streak={self.login_streak_aure} outside [16.0, 165.0]")
        if self.users_aure_stage not in USR_AUDIT_RECORDER_STATES:
            usr_aure_accoun_issues.append(f"USR-aure-01: invalid stage {self.users_aure_stage}")
        return len(usr_aure_accoun_issues) == 0, usr_aure_accoun_issues


class UsersAuditRecorderAccountCoreProcessor:
    """Cryptographic Audit Recorder processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 165
    USR_ACCOUNT_CORE_FACTOR = 1.75

    def __init__(self):
        self._usr_aure_accoun_registry: Dict[str, UsersAuditRecorderAccountCoreRecord] = {}
        self._usr_aure_accoun_audit: List[str] = []

    def upsert_account_core_aure(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersAuditRecorderAccountCoreRecord:
        """Create or update AccountCore record with login_streak in audit_recorder."""
        usr_aure_accoun_rec = UsersAuditRecorderAccountCoreRecord(
            account_core_id=rec_id,
            users_aure_stage=stage,
            login_streak_aure=float(value),
        )
        self._usr_aure_accoun_registry[rec_id] = usr_aure_accoun_rec
        self._usr_aure_accoun_audit.append(f"USR:aure:AccountCore:{rec_id}={value:.2f}")
        return usr_aure_accoun_rec

    def audit_account_core_drift(self, usr_aure_accoun_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AccountCore threshold drift and integrity digest."""
        usr_aure_accoun_breaches = [x for x in usr_aure_accoun_obs if x < 16.0 or x > 165.0]
        usr_aure_accoun_digest_src = f"USR:aure:AccountCore:{len(usr_aure_accoun_obs)}:{len(usr_aure_accoun_breaches)}"
        usr_aure_accoun_digest = hashlib.sha256(usr_aure_accoun_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_aure_accoun_ratio = round(len(usr_aure_accoun_breaches) / float(len(usr_aure_accoun_obs)), 4) if usr_aure_accoun_obs else 0.0
        return {
            "entity": "AccountCore",
            "total": len(usr_aure_accoun_obs),
            "breaches": len(usr_aure_accoun_breaches),
            "breach_ratio": usr_aure_accoun_ratio,
            "digest": usr_aure_accoun_digest,
        }

    def filter_account_core_above_aure(self, min_login_streak: float = 16.0) -> List[UsersAuditRecorderAccountCoreRecord]:
        """Return AccountCore records in audit_recorder where login_streak_aure >= threshold."""
        return [r for r in self._usr_aure_accoun_registry.values() if r.login_streak_aure >= min_login_streak]

    def export_account_core_snapshot_aure(self) -> str:
        """Serialize AccountCore audit_recorder registry state as JSON snapshot."""
        usr_aure_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_aure_stage,
                "login_streak": r.login_streak_aure,
                "score": r.compute_account_core_score_aure(),
            }
            for r in self._usr_aure_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "audit_recorder", "entity": "AccountCore", "rows": usr_aure_accoun_rows}, indent=2)

@dataclass
class UsersAuditRecorderLockoutGuardRecord:
    """Cryptographic Audit Recorder record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_aure_stage: str = "ACTIVE"
    failed_cnt_aure: float = 3.5
    usr_aure_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "aure", "lockout_guard"])
    usr_aure_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_aure(self, weight: float = 1.07) -> float:
        """Evaluate aure weighted failed_cnt score for LockoutGuard."""
        usr_aure_lockou_raw = (self.failed_cnt_aure * weight) + 1.5
        usr_aure_lockou_clamped = max(2.0, min(194.0, usr_aure_lockou_raw))
        return round(usr_aure_lockou_clamped, 4)

    def validate_lockout_guard_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard audit_recorder invariants and failed_cnt bounds [2.0, 194.0]."""
        usr_aure_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_aure_lockou_issues.append("USR-aure-02: missing lockout_guard_id")
        if self.failed_cnt_aure < 2.0 or self.failed_cnt_aure > 194.0:
            usr_aure_lockou_issues.append(f"USR-aure-02: failed_cnt={self.failed_cnt_aure} outside [2.0, 194.0]")
        if self.users_aure_stage not in USR_AUDIT_RECORDER_STATES:
            usr_aure_lockou_issues.append(f"USR-aure-02: invalid stage {self.users_aure_stage}")
        return len(usr_aure_lockou_issues) == 0, usr_aure_lockou_issues


class UsersAuditRecorderLockoutGuardProcessor:
    """Cryptographic Audit Recorder processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 194
    USR_LOCKOUT_GUARD_FACTOR = 1.07

    def __init__(self):
        self._usr_aure_lockou_registry: Dict[str, UsersAuditRecorderLockoutGuardRecord] = {}
        self._usr_aure_lockou_audit: List[str] = []

    def upsert_lockout_guard_aure(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersAuditRecorderLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in audit_recorder."""
        usr_aure_lockou_rec = UsersAuditRecorderLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_aure_stage=stage,
            failed_cnt_aure=float(value),
        )
        self._usr_aure_lockou_registry[rec_id] = usr_aure_lockou_rec
        self._usr_aure_lockou_audit.append(f"USR:aure:LockoutGuard:{rec_id}={value:.2f}")
        return usr_aure_lockou_rec

    def entropy_lockout_guard_buckets(self, usr_aure_lockou_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for LockoutGuard."""
        if not usr_aure_lockou_points:
            return {"entity": "LockoutGuard", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        usr_aure_lockou_lo, usr_aure_lockou_hi = min(usr_aure_lockou_points), max(usr_aure_lockou_points)
        usr_aure_lockou_span = (usr_aure_lockou_hi - usr_aure_lockou_lo) or 1.0
        usr_aure_lockou_hist = [0] * bins
        for usr_aure_lockou_p in usr_aure_lockou_points:
            usr_aure_lockou_bi = min(bins - 1, int(((usr_aure_lockou_p - usr_aure_lockou_lo) / usr_aure_lockou_span) * bins))
            usr_aure_lockou_hist[usr_aure_lockou_bi] += 1
        usr_aure_lockou_tot = float(len(usr_aure_lockou_points))
        usr_aure_lockou_ent = -sum((c / usr_aure_lockou_tot) * math.log2(c / usr_aure_lockou_tot) for c in usr_aure_lockou_hist if c > 0)
        return {
            "entity": "LockoutGuard",
            "bins": usr_aure_lockou_hist,
            "entropy": round(usr_aure_lockou_ent, 4),
        }

    def filter_lockout_guard_above_aure(self, min_failed_cnt: float = 5.5) -> List[UsersAuditRecorderLockoutGuardRecord]:
        """Return LockoutGuard records in audit_recorder where failed_cnt_aure >= threshold."""
        return [r for r in self._usr_aure_lockou_registry.values() if r.failed_cnt_aure >= min_failed_cnt]

    def export_lockout_guard_snapshot_aure(self) -> str:
        """Serialize LockoutGuard audit_recorder registry state as JSON snapshot."""
        usr_aure_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_aure_stage,
                "failed_cnt": r.failed_cnt_aure,
                "score": r.compute_lockout_guard_score_aure(),
            }
            for r in self._usr_aure_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "audit_recorder", "entity": "LockoutGuard", "rows": usr_aure_lockou_rows}, indent=2)

@dataclass
class UsersAuditRecorderActivityPulseRecord:
    """Cryptographic Audit Recorder record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_aure_stage: str = "LOCKED"
    session_age_aure: float = 13.7
    usr_aure_activi_tags: List[str] = field(default_factory=lambda: ["USR", "aure", "activity_pulse"])
    usr_aure_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_aure(self, weight: float = 1.24) -> float:
        """Evaluate aure weighted session_age score for ActivityPulse."""
        usr_aure_activi_raw = (self.session_age_aure * weight) + 0.7
        usr_aure_activi_clamped = max(13.0, min(73.0, usr_aure_activi_raw))
        return round(usr_aure_activi_clamped, 4)

    def validate_activity_pulse_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse audit_recorder invariants and session_age bounds [13.0, 73.0]."""
        usr_aure_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_aure_activi_issues.append("USR-aure-03: missing activity_pulse_id")
        if self.session_age_aure < 13.0 or self.session_age_aure > 73.0:
            usr_aure_activi_issues.append(f"USR-aure-03: session_age={self.session_age_aure} outside [13.0, 73.0]")
        if self.users_aure_stage not in USR_AUDIT_RECORDER_STATES:
            usr_aure_activi_issues.append(f"USR-aure-03: invalid stage {self.users_aure_stage}")
        return len(usr_aure_activi_issues) == 0, usr_aure_activi_issues


class UsersAuditRecorderActivityPulseProcessor:
    """Cryptographic Audit Recorder processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 73
    USR_ACTIVITY_PULSE_FACTOR = 1.24

    def __init__(self):
        self._usr_aure_activi_registry: Dict[str, UsersAuditRecorderActivityPulseRecord] = {}
        self._usr_aure_activi_audit: List[str] = []

    def upsert_activity_pulse_aure(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersAuditRecorderActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in audit_recorder."""
        usr_aure_activi_rec = UsersAuditRecorderActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_aure_stage=stage,
            session_age_aure=float(value),
        )
        self._usr_aure_activi_registry[rec_id] = usr_aure_activi_rec
        self._usr_aure_activi_audit.append(f"USR:aure:ActivityPulse:{rec_id}={value:.2f}")
        return usr_aure_activi_rec

    def evaluate_activity_pulse_cohort(self, usr_aure_activi_samples: List[float]) -> Dict[str, Any]:
        """Compute ActivityPulse cohort dispersion and z-score outlier count."""
        if not usr_aure_activi_samples:
            return {"entity": "ActivityPulse", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        usr_aure_activi_scaled = [round((v * self.USR_ACTIVITY_PULSE_FACTOR) + 0.7, 4) for v in usr_aure_activi_samples]
        usr_aure_activi_n = len(usr_aure_activi_scaled)
        usr_aure_activi_mean = sum(usr_aure_activi_scaled) / float(usr_aure_activi_n)
        usr_aure_activi_var = sum((x - usr_aure_activi_mean) ** 2 for x in usr_aure_activi_scaled) / float(usr_aure_activi_n)
        usr_aure_activi_std = math.sqrt(usr_aure_activi_var) or 1e-6
        usr_aure_activi_outliers = sum(1 for x in usr_aure_activi_scaled if abs(x - usr_aure_activi_mean) > 2.0 * usr_aure_activi_std)
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "count": usr_aure_activi_n,
            "mean": round(usr_aure_activi_mean, 4),
            "std_dev": round(usr_aure_activi_std, 4),
            "outliers": usr_aure_activi_outliers,
        }

    def filter_activity_pulse_above_aure(self, min_session_age: float = 20.0) -> List[UsersAuditRecorderActivityPulseRecord]:
        """Return ActivityPulse records in audit_recorder where session_age_aure >= threshold."""
        return [r for r in self._usr_aure_activi_registry.values() if r.session_age_aure >= min_session_age]

    def export_activity_pulse_snapshot_aure(self) -> str:
        """Serialize ActivityPulse audit_recorder registry state as JSON snapshot."""
        usr_aure_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_aure_stage,
                "session_age": r.session_age_aure,
                "score": r.compute_activity_pulse_score_aure(),
            }
            for r in self._usr_aure_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "audit_recorder", "entity": "ActivityPulse", "rows": usr_aure_activi_rows}, indent=2)

@dataclass
class UsersAuditRecorderProfilePrefsRecord:
    """Cryptographic Audit Recorder record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_aure_stage: str = "ARCHIVED"
    trust_score_aure: float = 28.6
    usr_aure_profil_tags: List[str] = field(default_factory=lambda: ["USR", "aure", "profile_prefs"])
    usr_aure_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_aure(self, weight: float = 1.41) -> float:
        """Evaluate aure weighted trust_score score for ProfilePrefs."""
        usr_aure_profil_raw = (self.trust_score_aure * weight) + 4.6
        usr_aure_profil_clamped = max(24.0, min(102.0, usr_aure_profil_raw))
        return round(usr_aure_profil_clamped, 4)

    def validate_profile_prefs_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs audit_recorder invariants and trust_score bounds [24.0, 102.0]."""
        usr_aure_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_aure_profil_issues.append("USR-aure-04: missing profile_prefs_id")
        if self.trust_score_aure < 24.0 or self.trust_score_aure > 102.0:
            usr_aure_profil_issues.append(f"USR-aure-04: trust_score={self.trust_score_aure} outside [24.0, 102.0]")
        if self.users_aure_stage not in USR_AUDIT_RECORDER_STATES:
            usr_aure_profil_issues.append(f"USR-aure-04: invalid stage {self.users_aure_stage}")
        return len(usr_aure_profil_issues) == 0, usr_aure_profil_issues


class UsersAuditRecorderProfilePrefsProcessor:
    """Cryptographic Audit Recorder processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 102
    USR_PROFILE_PREFS_FACTOR = 1.41

    def __init__(self):
        self._usr_aure_profil_registry: Dict[str, UsersAuditRecorderProfilePrefsRecord] = {}
        self._usr_aure_profil_audit: List[str] = []

    def upsert_profile_prefs_aure(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersAuditRecorderProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in audit_recorder."""
        usr_aure_profil_rec = UsersAuditRecorderProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_aure_stage=stage,
            trust_score_aure=float(value),
        )
        self._usr_aure_profil_registry[rec_id] = usr_aure_profil_rec
        self._usr_aure_profil_audit.append(f"USR:aure:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_aure_profil_rec

    def smooth_profile_prefs_series(self, usr_aure_profil_series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over ProfilePrefs trust_score time series."""
        if not usr_aure_profil_series:
            return {"entity": "ProfilePrefs", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        usr_aure_profil_ema = usr_aure_profil_series[0] * self.USR_PROFILE_PREFS_FACTOR
        usr_aure_profil_prev = usr_aure_profil_ema
        for usr_aure_profil_pt in usr_aure_profil_series[1:]:
            usr_aure_profil_prev = usr_aure_profil_ema
            usr_aure_profil_adj = (usr_aure_profil_pt * self.USR_PROFILE_PREFS_FACTOR) + 4.6
            usr_aure_profil_ema = (alpha * usr_aure_profil_adj) + ((1.0 - alpha) * usr_aure_profil_ema)
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "ema": round(usr_aure_profil_ema, 4),
            "slope": round(usr_aure_profil_ema - usr_aure_profil_prev, 4),
        }

    def filter_profile_prefs_above_aure(self, min_trust_score: float = 34.5) -> List[UsersAuditRecorderProfilePrefsRecord]:
        """Return ProfilePrefs records in audit_recorder where trust_score_aure >= threshold."""
        return [r for r in self._usr_aure_profil_registry.values() if r.trust_score_aure >= min_trust_score]

    def export_profile_prefs_snapshot_aure(self) -> str:
        """Serialize ProfilePrefs audit_recorder registry state as JSON snapshot."""
        usr_aure_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_aure_stage,
                "trust_score": r.trust_score_aure,
                "score": r.compute_profile_prefs_score_aure(),
            }
            for r in self._usr_aure_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "audit_recorder", "entity": "ProfilePrefs", "rows": usr_aure_profil_rows}, indent=2)

@dataclass
class UsersAuditRecorderRoleLinkRecord:
    """Cryptographic Audit Recorder record for RoleLink in Users (USR)."""
    role_link_id: str
    users_aure_stage: str = "PENDING"
    login_streak_aure: float = 13.8
    usr_aure_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "aure", "role_link"])
    usr_aure_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_aure(self, weight: float = 1.58) -> float:
        """Evaluate aure weighted login_streak score for RoleLink."""
        usr_aure_role_l_raw = (self.login_streak_aure * weight) + 3.8
        usr_aure_role_l_clamped = max(10.0, min(131.0, usr_aure_role_l_raw))
        return round(usr_aure_role_l_clamped, 4)

    def validate_role_link_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink audit_recorder invariants and login_streak bounds [10.0, 131.0]."""
        usr_aure_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_aure_role_l_issues.append("USR-aure-05: missing role_link_id")
        if self.login_streak_aure < 10.0 or self.login_streak_aure > 131.0:
            usr_aure_role_l_issues.append(f"USR-aure-05: login_streak={self.login_streak_aure} outside [10.0, 131.0]")
        if self.users_aure_stage not in USR_AUDIT_RECORDER_STATES:
            usr_aure_role_l_issues.append(f"USR-aure-05: invalid stage {self.users_aure_stage}")
        return len(usr_aure_role_l_issues) == 0, usr_aure_role_l_issues


class UsersAuditRecorderRoleLinkProcessor:
    """Cryptographic Audit Recorder processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 131
    USR_ROLE_LINK_FACTOR = 1.58

    def __init__(self):
        self._usr_aure_role_l_registry: Dict[str, UsersAuditRecorderRoleLinkRecord] = {}
        self._usr_aure_role_l_audit: List[str] = []

    def upsert_role_link_aure(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersAuditRecorderRoleLinkRecord:
        """Create or update RoleLink record with login_streak in audit_recorder."""
        usr_aure_role_l_rec = UsersAuditRecorderRoleLinkRecord(
            role_link_id=rec_id,
            users_aure_stage=stage,
            login_streak_aure=float(value),
        )
        self._usr_aure_role_l_registry[rec_id] = usr_aure_role_l_rec
        self._usr_aure_role_l_audit.append(f"USR:aure:RoleLink:{rec_id}={value:.2f}")
        return usr_aure_role_l_rec

    def quantiles_role_link_band(self, usr_aure_role_l_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleLink login_streak."""
        if not usr_aure_role_l_values:
            return {"entity": "RoleLink", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_aure_role_l_sorted = sorted(round(v * self.USR_ROLE_LINK_FACTOR + 3.8, 4) for v in usr_aure_role_l_values)
        usr_aure_role_l_k = len(usr_aure_role_l_sorted) - 1
        usr_aure_role_l_p25 = usr_aure_role_l_sorted[int(0.25 * usr_aure_role_l_k)]
        usr_aure_role_l_p50 = usr_aure_role_l_sorted[int(0.50 * usr_aure_role_l_k)]
        usr_aure_role_l_p90 = usr_aure_role_l_sorted[int(0.90 * usr_aure_role_l_k)]
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "p25": usr_aure_role_l_p25,
            "p50": usr_aure_role_l_p50,
            "p90": usr_aure_role_l_p90,
        }

    def filter_role_link_above_aure(self, min_login_streak: float = 24.0) -> List[UsersAuditRecorderRoleLinkRecord]:
        """Return RoleLink records in audit_recorder where login_streak_aure >= threshold."""
        return [r for r in self._usr_aure_role_l_registry.values() if r.login_streak_aure >= min_login_streak]

    def export_role_link_snapshot_aure(self) -> str:
        """Serialize RoleLink audit_recorder registry state as JSON snapshot."""
        usr_aure_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_aure_stage,
                "login_streak": r.login_streak_aure,
                "score": r.compute_role_link_score_aure(),
            }
            for r in self._usr_aure_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "audit_recorder", "entity": "RoleLink", "rows": usr_aure_role_l_rows}, indent=2)

@dataclass
class UsersAuditRecorderDeactivateLogRecord:
    """Cryptographic Audit Recorder record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_aure_stage: str = "ACTIVE"
    failed_cnt_aure: float = 24.0
    usr_aure_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "aure", "deactivate_log"])
    usr_aure_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_aure(self, weight: float = 1.75) -> float:
        """Evaluate aure weighted failed_cnt score for DeactivateLog."""
        usr_aure_deacti_raw = (self.failed_cnt_aure * weight) + 3.0
        usr_aure_deacti_clamped = max(21.0, min(160.0, usr_aure_deacti_raw))
        return round(usr_aure_deacti_clamped, 4)

    def validate_deactivate_log_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog audit_recorder invariants and failed_cnt bounds [21.0, 160.0]."""
        usr_aure_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_aure_deacti_issues.append("USR-aure-06: missing deactivate_log_id")
        if self.failed_cnt_aure < 21.0 or self.failed_cnt_aure > 160.0:
            usr_aure_deacti_issues.append(f"USR-aure-06: failed_cnt={self.failed_cnt_aure} outside [21.0, 160.0]")
        if self.users_aure_stage not in USR_AUDIT_RECORDER_STATES:
            usr_aure_deacti_issues.append(f"USR-aure-06: invalid stage {self.users_aure_stage}")
        return len(usr_aure_deacti_issues) == 0, usr_aure_deacti_issues


class UsersAuditRecorderDeactivateLogProcessor:
    """Cryptographic Audit Recorder processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 160
    USR_DEACTIVATE_LOG_FACTOR = 1.75

    def __init__(self):
        self._usr_aure_deacti_registry: Dict[str, UsersAuditRecorderDeactivateLogRecord] = {}
        self._usr_aure_deacti_audit: List[str] = []

    def upsert_deactivate_log_aure(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersAuditRecorderDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in audit_recorder."""
        usr_aure_deacti_rec = UsersAuditRecorderDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_aure_stage=stage,
            failed_cnt_aure=float(value),
        )
        self._usr_aure_deacti_registry[rec_id] = usr_aure_deacti_rec
        self._usr_aure_deacti_audit.append(f"USR:aure:DeactivateLog:{rec_id}={value:.2f}")
        return usr_aure_deacti_rec

    def audit_deactivate_log_drift(self, usr_aure_deacti_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DeactivateLog threshold drift and integrity digest."""
        usr_aure_deacti_breaches = [x for x in usr_aure_deacti_obs if x < 21.0 or x > 160.0]
        usr_aure_deacti_digest_src = f"USR:aure:DeactivateLog:{len(usr_aure_deacti_obs)}:{len(usr_aure_deacti_breaches)}"
        usr_aure_deacti_digest = hashlib.sha256(usr_aure_deacti_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_aure_deacti_ratio = round(len(usr_aure_deacti_breaches) / float(len(usr_aure_deacti_obs)), 4) if usr_aure_deacti_obs else 0.0
        return {
            "entity": "DeactivateLog",
            "total": len(usr_aure_deacti_obs),
            "breaches": len(usr_aure_deacti_breaches),
            "breach_ratio": usr_aure_deacti_ratio,
            "digest": usr_aure_deacti_digest,
        }

    def filter_deactivate_log_above_aure(self, min_failed_cnt: float = 38.5) -> List[UsersAuditRecorderDeactivateLogRecord]:
        """Return DeactivateLog records in audit_recorder where failed_cnt_aure >= threshold."""
        return [r for r in self._usr_aure_deacti_registry.values() if r.failed_cnt_aure >= min_failed_cnt]

    def export_deactivate_log_snapshot_aure(self) -> str:
        """Serialize DeactivateLog audit_recorder registry state as JSON snapshot."""
        usr_aure_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_aure_stage,
                "failed_cnt": r.failed_cnt_aure,
                "score": r.compute_deactivate_log_score_aure(),
            }
            for r in self._usr_aure_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "audit_recorder", "entity": "DeactivateLog", "rows": usr_aure_deacti_rows}, indent=2)
