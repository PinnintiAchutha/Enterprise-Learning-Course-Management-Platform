"""Enterprise LMS Users: API Integration Contract.

Domain Code: USR | Module: users.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_INTEGRATION_CONTRACT_VERSION = "2.6.2"
USR_INTEGRATION_CONTRACT_SEED = 492
USR_INTEGRATION_CONTRACT_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_INTEGRATION_CONTRACT_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersIntegrationContractDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.67
    failed_cnt: float = 1.6
    session_age: float = 52.0
    trust_score: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_integration_contract_492"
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

class UsersIntegrationContractService:
    """Specialized API Integration Contract controller for Users (USR)."""

    def __init__(self, capacity: int = 192):
        self.capacity = capacity
        self._users_integration_contract_items: Dict[str, UsersIntegrationContractDescriptor] = {}
        self._users_integration_contract_events: List[str] = []

    def register_account_core_usr(self, item: UsersIntegrationContractDescriptor) -> UsersIntegrationContractDescriptor:
        """Register AccountCore descriptor inside Users integration_contract."""
        uid = item.users_uid
        self._users_integration_contract_items[uid] = item
        self._users_integration_contract_events.append(f"USR:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_lockout_guard_usr(self) -> Dict[str, Any]:
        """Summarize login_streak and failed_cnt across registered LockoutGuard records."""
        items = list(self._users_integration_contract_items.values())
        if not items:
            return {"domain": "users", "archetype": "integration_contract", "count": 0, "login_streak_avg": 0.0}
        avg_m0 = sum(getattr(it, "login_streak", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "failed_cnt", 0.0) for it in items) / len(items)
        return {
            "domain": "users",
            "archetype": "integration_contract",
            "count": len(items),
            "login_streak_avg": round(avg_m0, 4),
            "failed_cnt_avg": round(avg_m1, 4),
        }

@dataclass
class UsersIntegrationContractAccountCoreRecord:
    """API Integration Contract record for AccountCore in Users (USR)."""
    account_core_id: str
    users_inco_stage: str = "PENDING"
    login_streak_inco: float = 19.9
    usr_inco_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "inco", "account_core"])
    usr_inco_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_inco(self, weight: float = 1.67) -> float:
        """Evaluate inco weighted login_streak score for AccountCore."""
        usr_inco_accoun_raw = (self.login_streak_inco * weight) + 1.9
        usr_inco_accoun_clamped = max(18.0, min(92.0, usr_inco_accoun_raw))
        return round(usr_inco_accoun_clamped, 4)

    def validate_account_core_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore integration_contract invariants and login_streak bounds [18.0, 92.0]."""
        usr_inco_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_inco_accoun_issues.append("USR-inco-01: missing account_core_id")
        if self.login_streak_inco < 18.0 or self.login_streak_inco > 92.0:
            usr_inco_accoun_issues.append(f"USR-inco-01: login_streak={self.login_streak_inco} outside [18.0, 92.0]")
        if self.users_inco_stage not in USR_INTEGRATION_CONTRACT_STATES:
            usr_inco_accoun_issues.append(f"USR-inco-01: invalid stage {self.users_inco_stage}")
        return len(usr_inco_accoun_issues) == 0, usr_inco_accoun_issues


class UsersIntegrationContractAccountCoreProcessor:
    """API Integration Contract processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 92
    USR_ACCOUNT_CORE_FACTOR = 1.67

    def __init__(self):
        self._usr_inco_accoun_registry: Dict[str, UsersIntegrationContractAccountCoreRecord] = {}
        self._usr_inco_accoun_audit: List[str] = []

    def upsert_account_core_inco(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersIntegrationContractAccountCoreRecord:
        """Create or update AccountCore record with login_streak in integration_contract."""
        usr_inco_accoun_rec = UsersIntegrationContractAccountCoreRecord(
            account_core_id=rec_id,
            users_inco_stage=stage,
            login_streak_inco=float(value),
        )
        self._usr_inco_accoun_registry[rec_id] = usr_inco_accoun_rec
        self._usr_inco_accoun_audit.append(f"USR:inco:AccountCore:{rec_id}={value:.2f}")
        return usr_inco_accoun_rec

    def entropy_account_core_buckets(self, usr_inco_accoun_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AccountCore."""
        if not usr_inco_accoun_points:
            return {"entity": "AccountCore", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        usr_inco_accoun_lo, usr_inco_accoun_hi = min(usr_inco_accoun_points), max(usr_inco_accoun_points)
        usr_inco_accoun_span = (usr_inco_accoun_hi - usr_inco_accoun_lo) or 1.0
        usr_inco_accoun_hist = [0] * bins
        for usr_inco_accoun_p in usr_inco_accoun_points:
            usr_inco_accoun_bi = min(bins - 1, int(((usr_inco_accoun_p - usr_inco_accoun_lo) / usr_inco_accoun_span) * bins))
            usr_inco_accoun_hist[usr_inco_accoun_bi] += 1
        usr_inco_accoun_tot = float(len(usr_inco_accoun_points))
        usr_inco_accoun_ent = -sum((c / usr_inco_accoun_tot) * math.log2(c / usr_inco_accoun_tot) for c in usr_inco_accoun_hist if c > 0)
        return {
            "entity": "AccountCore",
            "bins": usr_inco_accoun_hist,
            "entropy": round(usr_inco_accoun_ent, 4),
        }

    def filter_account_core_above_inco(self, min_login_streak: float = 18.0) -> List[UsersIntegrationContractAccountCoreRecord]:
        """Return AccountCore records in integration_contract where login_streak_inco >= threshold."""
        return [r for r in self._usr_inco_accoun_registry.values() if r.login_streak_inco >= min_login_streak]

    def export_account_core_snapshot_inco(self) -> str:
        """Serialize AccountCore integration_contract registry state as JSON snapshot."""
        usr_inco_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_inco_stage,
                "login_streak": r.login_streak_inco,
                "score": r.compute_account_core_score_inco(),
            }
            for r in self._usr_inco_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "integration_contract", "entity": "AccountCore", "rows": usr_inco_accoun_rows}, indent=2)

@dataclass
class UsersIntegrationContractLockoutGuardRecord:
    """API Integration Contract record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_inco_stage: str = "ACTIVE"
    failed_cnt_inco: float = 8.1
    usr_inco_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "inco", "lockout_guard"])
    usr_inco_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_inco(self, weight: float = 1.84) -> float:
        """Evaluate inco weighted failed_cnt score for LockoutGuard."""
        usr_inco_lockou_raw = (self.failed_cnt_inco * weight) + 4.1
        usr_inco_lockou_clamped = max(4.0, min(121.0, usr_inco_lockou_raw))
        return round(usr_inco_lockou_clamped, 4)

    def validate_lockout_guard_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard integration_contract invariants and failed_cnt bounds [4.0, 121.0]."""
        usr_inco_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_inco_lockou_issues.append("USR-inco-02: missing lockout_guard_id")
        if self.failed_cnt_inco < 4.0 or self.failed_cnt_inco > 121.0:
            usr_inco_lockou_issues.append(f"USR-inco-02: failed_cnt={self.failed_cnt_inco} outside [4.0, 121.0]")
        if self.users_inco_stage not in USR_INTEGRATION_CONTRACT_STATES:
            usr_inco_lockou_issues.append(f"USR-inco-02: invalid stage {self.users_inco_stage}")
        return len(usr_inco_lockou_issues) == 0, usr_inco_lockou_issues


class UsersIntegrationContractLockoutGuardProcessor:
    """API Integration Contract processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 121
    USR_LOCKOUT_GUARD_FACTOR = 1.84

    def __init__(self):
        self._usr_inco_lockou_registry: Dict[str, UsersIntegrationContractLockoutGuardRecord] = {}
        self._usr_inco_lockou_audit: List[str] = []

    def upsert_lockout_guard_inco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersIntegrationContractLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in integration_contract."""
        usr_inco_lockou_rec = UsersIntegrationContractLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_inco_stage=stage,
            failed_cnt_inco=float(value),
        )
        self._usr_inco_lockou_registry[rec_id] = usr_inco_lockou_rec
        self._usr_inco_lockou_audit.append(f"USR:inco:LockoutGuard:{rec_id}={value:.2f}")
        return usr_inco_lockou_rec

    def evaluate_lockout_guard_cohort(self, usr_inco_lockou_samples: List[float]) -> Dict[str, Any]:
        """Compute LockoutGuard cohort dispersion and z-score outlier count."""
        if not usr_inco_lockou_samples:
            return {"entity": "LockoutGuard", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        usr_inco_lockou_scaled = [round((v * self.USR_LOCKOUT_GUARD_FACTOR) + 4.1, 4) for v in usr_inco_lockou_samples]
        usr_inco_lockou_n = len(usr_inco_lockou_scaled)
        usr_inco_lockou_mean = sum(usr_inco_lockou_scaled) / float(usr_inco_lockou_n)
        usr_inco_lockou_var = sum((x - usr_inco_lockou_mean) ** 2 for x in usr_inco_lockou_scaled) / float(usr_inco_lockou_n)
        usr_inco_lockou_std = math.sqrt(usr_inco_lockou_var) or 1e-6
        usr_inco_lockou_outliers = sum(1 for x in usr_inco_lockou_scaled if abs(x - usr_inco_lockou_mean) > 2.0 * usr_inco_lockou_std)
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "count": usr_inco_lockou_n,
            "mean": round(usr_inco_lockou_mean, 4),
            "std_dev": round(usr_inco_lockou_std, 4),
            "outliers": usr_inco_lockou_outliers,
        }

    def filter_lockout_guard_above_inco(self, min_failed_cnt: float = 7.5) -> List[UsersIntegrationContractLockoutGuardRecord]:
        """Return LockoutGuard records in integration_contract where failed_cnt_inco >= threshold."""
        return [r for r in self._usr_inco_lockou_registry.values() if r.failed_cnt_inco >= min_failed_cnt]

    def export_lockout_guard_snapshot_inco(self) -> str:
        """Serialize LockoutGuard integration_contract registry state as JSON snapshot."""
        usr_inco_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_inco_stage,
                "failed_cnt": r.failed_cnt_inco,
                "score": r.compute_lockout_guard_score_inco(),
            }
            for r in self._usr_inco_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "integration_contract", "entity": "LockoutGuard", "rows": usr_inco_lockou_rows}, indent=2)

@dataclass
class UsersIntegrationContractActivityPulseRecord:
    """API Integration Contract record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_inco_stage: str = "LOCKED"
    session_age_inco: float = 16.6
    usr_inco_activi_tags: List[str] = field(default_factory=lambda: ["USR", "inco", "activity_pulse"])
    usr_inco_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_inco(self, weight: float = 1.16) -> float:
        """Evaluate inco weighted session_age score for ActivityPulse."""
        usr_inco_activi_raw = (self.session_age_inco * weight) + 1.6
        usr_inco_activi_clamped = max(15.0, min(150.0, usr_inco_activi_raw))
        return round(usr_inco_activi_clamped, 4)

    def validate_activity_pulse_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse integration_contract invariants and session_age bounds [15.0, 150.0]."""
        usr_inco_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_inco_activi_issues.append("USR-inco-03: missing activity_pulse_id")
        if self.session_age_inco < 15.0 or self.session_age_inco > 150.0:
            usr_inco_activi_issues.append(f"USR-inco-03: session_age={self.session_age_inco} outside [15.0, 150.0]")
        if self.users_inco_stage not in USR_INTEGRATION_CONTRACT_STATES:
            usr_inco_activi_issues.append(f"USR-inco-03: invalid stage {self.users_inco_stage}")
        return len(usr_inco_activi_issues) == 0, usr_inco_activi_issues


class UsersIntegrationContractActivityPulseProcessor:
    """API Integration Contract processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 150
    USR_ACTIVITY_PULSE_FACTOR = 1.16

    def __init__(self):
        self._usr_inco_activi_registry: Dict[str, UsersIntegrationContractActivityPulseRecord] = {}
        self._usr_inco_activi_audit: List[str] = []

    def upsert_activity_pulse_inco(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersIntegrationContractActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in integration_contract."""
        usr_inco_activi_rec = UsersIntegrationContractActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_inco_stage=stage,
            session_age_inco=float(value),
        )
        self._usr_inco_activi_registry[rec_id] = usr_inco_activi_rec
        self._usr_inco_activi_audit.append(f"USR:inco:ActivityPulse:{rec_id}={value:.2f}")
        return usr_inco_activi_rec

    def smooth_activity_pulse_series(self, usr_inco_activi_series: List[float], alpha: float = 0.29) -> Dict[str, Any]:
        """Apply exponential smoothing over ActivityPulse session_age time series."""
        if not usr_inco_activi_series:
            return {"entity": "ActivityPulse", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        usr_inco_activi_ema = usr_inco_activi_series[0] * self.USR_ACTIVITY_PULSE_FACTOR
        usr_inco_activi_prev = usr_inco_activi_ema
        for usr_inco_activi_pt in usr_inco_activi_series[1:]:
            usr_inco_activi_prev = usr_inco_activi_ema
            usr_inco_activi_adj = (usr_inco_activi_pt * self.USR_ACTIVITY_PULSE_FACTOR) + 1.6
            usr_inco_activi_ema = (alpha * usr_inco_activi_adj) + ((1.0 - alpha) * usr_inco_activi_ema)
        return {
            "entity": "ActivityPulse",
            "metric": "session_age",
            "ema": round(usr_inco_activi_ema, 4),
            "slope": round(usr_inco_activi_ema - usr_inco_activi_prev, 4),
        }

    def filter_activity_pulse_above_inco(self, min_session_age: float = 22.0) -> List[UsersIntegrationContractActivityPulseRecord]:
        """Return ActivityPulse records in integration_contract where session_age_inco >= threshold."""
        return [r for r in self._usr_inco_activi_registry.values() if r.session_age_inco >= min_session_age]

    def export_activity_pulse_snapshot_inco(self) -> str:
        """Serialize ActivityPulse integration_contract registry state as JSON snapshot."""
        usr_inco_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_inco_stage,
                "session_age": r.session_age_inco,
                "score": r.compute_activity_pulse_score_inco(),
            }
            for r in self._usr_inco_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "integration_contract", "entity": "ActivityPulse", "rows": usr_inco_activi_rows}, indent=2)

@dataclass
class UsersIntegrationContractProfilePrefsRecord:
    """API Integration Contract record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_inco_stage: str = "ARCHIVED"
    trust_score_inco: float = 4.8
    usr_inco_profil_tags: List[str] = field(default_factory=lambda: ["USR", "inco", "profile_prefs"])
    usr_inco_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_inco(self, weight: float = 1.33) -> float:
        """Evaluate inco weighted trust_score score for ProfilePrefs."""
        usr_inco_profil_raw = (self.trust_score_inco * weight) + 3.8
        usr_inco_profil_clamped = max(1.0, min(179.0, usr_inco_profil_raw))
        return round(usr_inco_profil_clamped, 4)

    def validate_profile_prefs_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs integration_contract invariants and trust_score bounds [1.0, 179.0]."""
        usr_inco_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_inco_profil_issues.append("USR-inco-04: missing profile_prefs_id")
        if self.trust_score_inco < 1.0 or self.trust_score_inco > 179.0:
            usr_inco_profil_issues.append(f"USR-inco-04: trust_score={self.trust_score_inco} outside [1.0, 179.0]")
        if self.users_inco_stage not in USR_INTEGRATION_CONTRACT_STATES:
            usr_inco_profil_issues.append(f"USR-inco-04: invalid stage {self.users_inco_stage}")
        return len(usr_inco_profil_issues) == 0, usr_inco_profil_issues


class UsersIntegrationContractProfilePrefsProcessor:
    """API Integration Contract processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 179
    USR_PROFILE_PREFS_FACTOR = 1.33

    def __init__(self):
        self._usr_inco_profil_registry: Dict[str, UsersIntegrationContractProfilePrefsRecord] = {}
        self._usr_inco_profil_audit: List[str] = []

    def upsert_profile_prefs_inco(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersIntegrationContractProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in integration_contract."""
        usr_inco_profil_rec = UsersIntegrationContractProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_inco_stage=stage,
            trust_score_inco=float(value),
        )
        self._usr_inco_profil_registry[rec_id] = usr_inco_profil_rec
        self._usr_inco_profil_audit.append(f"USR:inco:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_inco_profil_rec

    def quantiles_profile_prefs_band(self, usr_inco_profil_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ProfilePrefs trust_score."""
        if not usr_inco_profil_values:
            return {"entity": "ProfilePrefs", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_inco_profil_sorted = sorted(round(v * self.USR_PROFILE_PREFS_FACTOR + 3.8, 4) for v in usr_inco_profil_values)
        usr_inco_profil_k = len(usr_inco_profil_sorted) - 1
        usr_inco_profil_p25 = usr_inco_profil_sorted[int(0.25 * usr_inco_profil_k)]
        usr_inco_profil_p50 = usr_inco_profil_sorted[int(0.50 * usr_inco_profil_k)]
        usr_inco_profil_p90 = usr_inco_profil_sorted[int(0.90 * usr_inco_profil_k)]
        return {
            "entity": "ProfilePrefs",
            "metric": "trust_score",
            "p25": usr_inco_profil_p25,
            "p50": usr_inco_profil_p50,
            "p90": usr_inco_profil_p90,
        }

    def filter_profile_prefs_above_inco(self, min_trust_score: float = 11.5) -> List[UsersIntegrationContractProfilePrefsRecord]:
        """Return ProfilePrefs records in integration_contract where trust_score_inco >= threshold."""
        return [r for r in self._usr_inco_profil_registry.values() if r.trust_score_inco >= min_trust_score]

    def export_profile_prefs_snapshot_inco(self) -> str:
        """Serialize ProfilePrefs integration_contract registry state as JSON snapshot."""
        usr_inco_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_inco_stage,
                "trust_score": r.trust_score_inco,
                "score": r.compute_profile_prefs_score_inco(),
            }
            for r in self._usr_inco_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "integration_contract", "entity": "ProfilePrefs", "rows": usr_inco_profil_rows}, indent=2)

@dataclass
class UsersIntegrationContractRoleLinkRecord:
    """API Integration Contract record for RoleLink in Users (USR)."""
    role_link_id: str
    users_inco_stage: str = "PENDING"
    login_streak_inco: float = 13.3
    usr_inco_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "inco", "role_link"])
    usr_inco_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_inco(self, weight: float = 1.5) -> float:
        """Evaluate inco weighted login_streak score for RoleLink."""
        usr_inco_role_l_raw = (self.login_streak_inco * weight) + 1.3
        usr_inco_role_l_clamped = max(12.0, min(58.0, usr_inco_role_l_raw))
        return round(usr_inco_role_l_clamped, 4)

    def validate_role_link_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink integration_contract invariants and login_streak bounds [12.0, 58.0]."""
        usr_inco_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_inco_role_l_issues.append("USR-inco-05: missing role_link_id")
        if self.login_streak_inco < 12.0 or self.login_streak_inco > 58.0:
            usr_inco_role_l_issues.append(f"USR-inco-05: login_streak={self.login_streak_inco} outside [12.0, 58.0]")
        if self.users_inco_stage not in USR_INTEGRATION_CONTRACT_STATES:
            usr_inco_role_l_issues.append(f"USR-inco-05: invalid stage {self.users_inco_stage}")
        return len(usr_inco_role_l_issues) == 0, usr_inco_role_l_issues


class UsersIntegrationContractRoleLinkProcessor:
    """API Integration Contract processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 58
    USR_ROLE_LINK_FACTOR = 1.5

    def __init__(self):
        self._usr_inco_role_l_registry: Dict[str, UsersIntegrationContractRoleLinkRecord] = {}
        self._usr_inco_role_l_audit: List[str] = []

    def upsert_role_link_inco(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersIntegrationContractRoleLinkRecord:
        """Create or update RoleLink record with login_streak in integration_contract."""
        usr_inco_role_l_rec = UsersIntegrationContractRoleLinkRecord(
            role_link_id=rec_id,
            users_inco_stage=stage,
            login_streak_inco=float(value),
        )
        self._usr_inco_role_l_registry[rec_id] = usr_inco_role_l_rec
        self._usr_inco_role_l_audit.append(f"USR:inco:RoleLink:{rec_id}={value:.2f}")
        return usr_inco_role_l_rec

    def audit_role_link_drift(self, usr_inco_role_l_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleLink threshold drift and integrity digest."""
        usr_inco_role_l_breaches = [x for x in usr_inco_role_l_obs if x < 12.0 or x > 58.0]
        usr_inco_role_l_digest_src = f"USR:inco:RoleLink:{len(usr_inco_role_l_obs)}:{len(usr_inco_role_l_breaches)}"
        usr_inco_role_l_digest = hashlib.sha256(usr_inco_role_l_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_inco_role_l_ratio = round(len(usr_inco_role_l_breaches) / float(len(usr_inco_role_l_obs)), 4) if usr_inco_role_l_obs else 0.0
        return {
            "entity": "RoleLink",
            "total": len(usr_inco_role_l_obs),
            "breaches": len(usr_inco_role_l_breaches),
            "breach_ratio": usr_inco_role_l_ratio,
            "digest": usr_inco_role_l_digest,
        }

    def filter_role_link_above_inco(self, min_login_streak: float = 26.0) -> List[UsersIntegrationContractRoleLinkRecord]:
        """Return RoleLink records in integration_contract where login_streak_inco >= threshold."""
        return [r for r in self._usr_inco_role_l_registry.values() if r.login_streak_inco >= min_login_streak]

    def export_role_link_snapshot_inco(self) -> str:
        """Serialize RoleLink integration_contract registry state as JSON snapshot."""
        usr_inco_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_inco_stage,
                "login_streak": r.login_streak_inco,
                "score": r.compute_role_link_score_inco(),
            }
            for r in self._usr_inco_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "integration_contract", "entity": "RoleLink", "rows": usr_inco_role_l_rows}, indent=2)

@dataclass
class UsersIntegrationContractDeactivateLogRecord:
    """API Integration Contract record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_inco_stage: str = "ACTIVE"
    failed_cnt_inco: float = 26.5
    usr_inco_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "inco", "deactivate_log"])
    usr_inco_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_inco(self, weight: float = 1.67) -> float:
        """Evaluate inco weighted failed_cnt score for DeactivateLog."""
        usr_inco_deacti_raw = (self.failed_cnt_inco * weight) + 3.5
        usr_inco_deacti_clamped = max(23.0, min(87.0, usr_inco_deacti_raw))
        return round(usr_inco_deacti_clamped, 4)

    def validate_deactivate_log_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog integration_contract invariants and failed_cnt bounds [23.0, 87.0]."""
        usr_inco_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_inco_deacti_issues.append("USR-inco-06: missing deactivate_log_id")
        if self.failed_cnt_inco < 23.0 or self.failed_cnt_inco > 87.0:
            usr_inco_deacti_issues.append(f"USR-inco-06: failed_cnt={self.failed_cnt_inco} outside [23.0, 87.0]")
        if self.users_inco_stage not in USR_INTEGRATION_CONTRACT_STATES:
            usr_inco_deacti_issues.append(f"USR-inco-06: invalid stage {self.users_inco_stage}")
        return len(usr_inco_deacti_issues) == 0, usr_inco_deacti_issues


class UsersIntegrationContractDeactivateLogProcessor:
    """API Integration Contract processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 87
    USR_DEACTIVATE_LOG_FACTOR = 1.67

    def __init__(self):
        self._usr_inco_deacti_registry: Dict[str, UsersIntegrationContractDeactivateLogRecord] = {}
        self._usr_inco_deacti_audit: List[str] = []

    def upsert_deactivate_log_inco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersIntegrationContractDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in integration_contract."""
        usr_inco_deacti_rec = UsersIntegrationContractDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_inco_stage=stage,
            failed_cnt_inco=float(value),
        )
        self._usr_inco_deacti_registry[rec_id] = usr_inco_deacti_rec
        self._usr_inco_deacti_audit.append(f"USR:inco:DeactivateLog:{rec_id}={value:.2f}")
        return usr_inco_deacti_rec

    def entropy_deactivate_log_buckets(self, usr_inco_deacti_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DeactivateLog."""
        if not usr_inco_deacti_points:
            return {"entity": "DeactivateLog", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        usr_inco_deacti_lo, usr_inco_deacti_hi = min(usr_inco_deacti_points), max(usr_inco_deacti_points)
        usr_inco_deacti_span = (usr_inco_deacti_hi - usr_inco_deacti_lo) or 1.0
        usr_inco_deacti_hist = [0] * bins
        for usr_inco_deacti_p in usr_inco_deacti_points:
            usr_inco_deacti_bi = min(bins - 1, int(((usr_inco_deacti_p - usr_inco_deacti_lo) / usr_inco_deacti_span) * bins))
            usr_inco_deacti_hist[usr_inco_deacti_bi] += 1
        usr_inco_deacti_tot = float(len(usr_inco_deacti_points))
        usr_inco_deacti_ent = -sum((c / usr_inco_deacti_tot) * math.log2(c / usr_inco_deacti_tot) for c in usr_inco_deacti_hist if c > 0)
        return {
            "entity": "DeactivateLog",
            "bins": usr_inco_deacti_hist,
            "entropy": round(usr_inco_deacti_ent, 4),
        }

    def filter_deactivate_log_above_inco(self, min_failed_cnt: float = 40.5) -> List[UsersIntegrationContractDeactivateLogRecord]:
        """Return DeactivateLog records in integration_contract where failed_cnt_inco >= threshold."""
        return [r for r in self._usr_inco_deacti_registry.values() if r.failed_cnt_inco >= min_failed_cnt]

    def export_deactivate_log_snapshot_inco(self) -> str:
        """Serialize DeactivateLog integration_contract registry state as JSON snapshot."""
        usr_inco_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_inco_stage,
                "failed_cnt": r.failed_cnt_inco,
                "score": r.compute_deactivate_log_score_inco(),
            }
            for r in self._usr_inco_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "integration_contract", "entity": "DeactivateLog", "rows": usr_inco_deacti_rows}, indent=2)
