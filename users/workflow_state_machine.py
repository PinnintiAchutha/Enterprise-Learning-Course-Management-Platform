"""Enterprise LMS Users: Finite State Machine Engine.

Domain Code: USR | Module: users.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for AccountCore, LockoutGuard, and ActivityPulse.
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

USR_WORKFLOW_STATE_MACHINE_VERSION = "2.6.1"
USR_WORKFLOW_STATE_MACHINE_SEED = 471
USR_WORKFLOW_STATE_MACHINE_STATES = ('PENDING', 'ACTIVE', 'LOCKED', 'ARCHIVED')
USR_WORKFLOW_STATE_MACHINE_METRICS = ('login_streak', 'failed_cnt', 'session_age', 'trust_score')


@dataclass
class UsersWorkflowStateMachineDescriptor:
    """Typed descriptor for Users AccountCore (USR)."""
    users_uid: str = field(default_factory=lambda: f"USR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AccountCore"
    lifecycle_state: str = "PENDING"
    login_streak: float = 0.46
    failed_cnt: float = 2.05
    session_age: float = 31.0
    trust_score: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["users", "usr", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_usr(self) -> str:
        """Generate deterministic SHA-256 signature for AccountCore."""
        raw_str = f"{self.users_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.login_streak:.4f}|usr_workflow_state_machine_471"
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

class UsersWorkflowStateMachineMachine:
    """Deterministic finite state machine for Users (USR)."""

    TRANSITIONS_USR: Dict[str, Set[str]] = {
        "PENDING": {"ACTIVE", "ARCHIVED"},
        "ACTIVE": {"LOCKED", "ARCHIVED"},
        "LOCKED": {"ARCHIVED", "ACTIVE"},
        "ARCHIVED": set(),
    }

    def __init__(self):
        self._users_states: Dict[str, str] = {}
        self._users_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_account_core_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_lockout_guard(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for LockoutGuard to target_state."""
        current = self._users_states.get(entity_id, "PENDING")
        allowed = self.TRANSITIONS_USR.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed users transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked users transition {current} -> {target_state}"
        self._users_states[entity_id] = target_state
        self._users_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class UsersWorkflowStateMachineAccountCoreRecord:
    """Finite State Machine Engine record for AccountCore in Users (USR)."""
    account_core_id: str
    users_wostma_stage: str = "PENDING"
    login_streak_wostma: float = 22.3
    usr_wostma_accoun_tags: List[str] = field(default_factory=lambda: ["USR", "wostma", "account_core"])
    usr_wostma_accoun_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_account_core_score_wostma(self, weight: float = 1.46) -> float:
        """Evaluate wostma weighted login_streak score for AccountCore."""
        usr_wostma_accoun_raw = (self.login_streak_wostma * weight) + 0.3
        usr_wostma_accoun_clamped = max(22.0, min(71.0, usr_wostma_accoun_raw))
        return round(usr_wostma_accoun_clamped, 4)

    def validate_account_core_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AccountCore workflow_state_machine invariants and login_streak bounds [22.0, 71.0]."""
        usr_wostma_accoun_issues: List[str] = []
        if not self.account_core_id:
            usr_wostma_accoun_issues.append("USR-wostma-01: missing account_core_id")
        if self.login_streak_wostma < 22.0 or self.login_streak_wostma > 71.0:
            usr_wostma_accoun_issues.append(f"USR-wostma-01: login_streak={self.login_streak_wostma} outside [22.0, 71.0]")
        if self.users_wostma_stage not in USR_WORKFLOW_STATE_MACHINE_STATES:
            usr_wostma_accoun_issues.append(f"USR-wostma-01: invalid stage {self.users_wostma_stage}")
        return len(usr_wostma_accoun_issues) == 0, usr_wostma_accoun_issues


class UsersWorkflowStateMachineAccountCoreProcessor:
    """Finite State Machine Engine processor for AccountCore within Users (USR)."""

    USR_ACCOUNT_CORE_LIMIT = 71
    USR_ACCOUNT_CORE_FACTOR = 1.46

    def __init__(self):
        self._usr_wostma_accoun_registry: Dict[str, UsersWorkflowStateMachineAccountCoreRecord] = {}
        self._usr_wostma_accoun_audit: List[str] = []

    def upsert_account_core_wostma(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersWorkflowStateMachineAccountCoreRecord:
        """Create or update AccountCore record with login_streak in workflow_state_machine."""
        usr_wostma_accoun_rec = UsersWorkflowStateMachineAccountCoreRecord(
            account_core_id=rec_id,
            users_wostma_stage=stage,
            login_streak_wostma=float(value),
        )
        self._usr_wostma_accoun_registry[rec_id] = usr_wostma_accoun_rec
        self._usr_wostma_accoun_audit.append(f"USR:wostma:AccountCore:{rec_id}={value:.2f}")
        return usr_wostma_accoun_rec

    def smooth_account_core_series(self, usr_wostma_accoun_series: List[float], alpha: float = 0.66) -> Dict[str, Any]:
        """Apply exponential smoothing over AccountCore login_streak time series."""
        if not usr_wostma_accoun_series:
            return {"entity": "AccountCore", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        usr_wostma_accoun_ema = usr_wostma_accoun_series[0] * self.USR_ACCOUNT_CORE_FACTOR
        usr_wostma_accoun_prev = usr_wostma_accoun_ema
        for usr_wostma_accoun_pt in usr_wostma_accoun_series[1:]:
            usr_wostma_accoun_prev = usr_wostma_accoun_ema
            usr_wostma_accoun_adj = (usr_wostma_accoun_pt * self.USR_ACCOUNT_CORE_FACTOR) + 0.3
            usr_wostma_accoun_ema = (alpha * usr_wostma_accoun_adj) + ((1.0 - alpha) * usr_wostma_accoun_ema)
        return {
            "entity": "AccountCore",
            "metric": "login_streak",
            "ema": round(usr_wostma_accoun_ema, 4),
            "slope": round(usr_wostma_accoun_ema - usr_wostma_accoun_prev, 4),
        }

    def filter_account_core_above_wostma(self, min_login_streak: float = 22.0) -> List[UsersWorkflowStateMachineAccountCoreRecord]:
        """Return AccountCore records in workflow_state_machine where login_streak_wostma >= threshold."""
        return [r for r in self._usr_wostma_accoun_registry.values() if r.login_streak_wostma >= min_login_streak]

    def export_account_core_snapshot_wostma(self) -> str:
        """Serialize AccountCore workflow_state_machine registry state as JSON snapshot."""
        usr_wostma_accoun_rows = [
            {
                "id": r.account_core_id,
                "stage": r.users_wostma_stage,
                "login_streak": r.login_streak_wostma,
                "score": r.compute_account_core_score_wostma(),
            }
            for r in self._usr_wostma_accoun_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "workflow_state_machine", "entity": "AccountCore", "rows": usr_wostma_accoun_rows}, indent=2)

@dataclass
class UsersWorkflowStateMachineLockoutGuardRecord:
    """Finite State Machine Engine record for LockoutGuard in Users (USR)."""
    lockout_guard_id: str
    users_wostma_stage: str = "ACTIVE"
    failed_cnt_wostma: float = 8.4
    usr_wostma_lockou_tags: List[str] = field(default_factory=lambda: ["USR", "wostma", "lockout_guard"])
    usr_wostma_lockou_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lockout_guard_score_wostma(self, weight: float = 1.63) -> float:
        """Evaluate wostma weighted failed_cnt score for LockoutGuard."""
        usr_wostma_lockou_raw = (self.failed_cnt_wostma * weight) + 0.4
        usr_wostma_lockou_clamped = max(8.0, min(100.0, usr_wostma_lockou_raw))
        return round(usr_wostma_lockou_clamped, 4)

    def validate_lockout_guard_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LockoutGuard workflow_state_machine invariants and failed_cnt bounds [8.0, 100.0]."""
        usr_wostma_lockou_issues: List[str] = []
        if not self.lockout_guard_id:
            usr_wostma_lockou_issues.append("USR-wostma-02: missing lockout_guard_id")
        if self.failed_cnt_wostma < 8.0 or self.failed_cnt_wostma > 100.0:
            usr_wostma_lockou_issues.append(f"USR-wostma-02: failed_cnt={self.failed_cnt_wostma} outside [8.0, 100.0]")
        if self.users_wostma_stage not in USR_WORKFLOW_STATE_MACHINE_STATES:
            usr_wostma_lockou_issues.append(f"USR-wostma-02: invalid stage {self.users_wostma_stage}")
        return len(usr_wostma_lockou_issues) == 0, usr_wostma_lockou_issues


class UsersWorkflowStateMachineLockoutGuardProcessor:
    """Finite State Machine Engine processor for LockoutGuard within Users (USR)."""

    USR_LOCKOUT_GUARD_LIMIT = 100
    USR_LOCKOUT_GUARD_FACTOR = 1.63

    def __init__(self):
        self._usr_wostma_lockou_registry: Dict[str, UsersWorkflowStateMachineLockoutGuardRecord] = {}
        self._usr_wostma_lockou_audit: List[str] = []

    def upsert_lockout_guard_wostma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersWorkflowStateMachineLockoutGuardRecord:
        """Create or update LockoutGuard record with failed_cnt in workflow_state_machine."""
        usr_wostma_lockou_rec = UsersWorkflowStateMachineLockoutGuardRecord(
            lockout_guard_id=rec_id,
            users_wostma_stage=stage,
            failed_cnt_wostma=float(value),
        )
        self._usr_wostma_lockou_registry[rec_id] = usr_wostma_lockou_rec
        self._usr_wostma_lockou_audit.append(f"USR:wostma:LockoutGuard:{rec_id}={value:.2f}")
        return usr_wostma_lockou_rec

    def quantiles_lockout_guard_band(self, usr_wostma_lockou_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for LockoutGuard failed_cnt."""
        if not usr_wostma_lockou_values:
            return {"entity": "LockoutGuard", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        usr_wostma_lockou_sorted = sorted(round(v * self.USR_LOCKOUT_GUARD_FACTOR + 0.4, 4) for v in usr_wostma_lockou_values)
        usr_wostma_lockou_k = len(usr_wostma_lockou_sorted) - 1
        usr_wostma_lockou_p25 = usr_wostma_lockou_sorted[int(0.25 * usr_wostma_lockou_k)]
        usr_wostma_lockou_p50 = usr_wostma_lockou_sorted[int(0.50 * usr_wostma_lockou_k)]
        usr_wostma_lockou_p90 = usr_wostma_lockou_sorted[int(0.90 * usr_wostma_lockou_k)]
        return {
            "entity": "LockoutGuard",
            "metric": "failed_cnt",
            "p25": usr_wostma_lockou_p25,
            "p50": usr_wostma_lockou_p50,
            "p90": usr_wostma_lockou_p90,
        }

    def filter_lockout_guard_above_wostma(self, min_failed_cnt: float = 11.5) -> List[UsersWorkflowStateMachineLockoutGuardRecord]:
        """Return LockoutGuard records in workflow_state_machine where failed_cnt_wostma >= threshold."""
        return [r for r in self._usr_wostma_lockou_registry.values() if r.failed_cnt_wostma >= min_failed_cnt]

    def export_lockout_guard_snapshot_wostma(self) -> str:
        """Serialize LockoutGuard workflow_state_machine registry state as JSON snapshot."""
        usr_wostma_lockou_rows = [
            {
                "id": r.lockout_guard_id,
                "stage": r.users_wostma_stage,
                "failed_cnt": r.failed_cnt_wostma,
                "score": r.compute_lockout_guard_score_wostma(),
            }
            for r in self._usr_wostma_lockou_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "workflow_state_machine", "entity": "LockoutGuard", "rows": usr_wostma_lockou_rows}, indent=2)

@dataclass
class UsersWorkflowStateMachineActivityPulseRecord:
    """Finite State Machine Engine record for ActivityPulse in Users (USR)."""
    activity_pulse_id: str
    users_wostma_stage: str = "LOCKED"
    session_age_wostma: float = 19.5
    usr_wostma_activi_tags: List[str] = field(default_factory=lambda: ["USR", "wostma", "activity_pulse"])
    usr_wostma_activi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_activity_pulse_score_wostma(self, weight: float = 1.8) -> float:
        """Evaluate wostma weighted session_age score for ActivityPulse."""
        usr_wostma_activi_raw = (self.session_age_wostma * weight) + 0.5
        usr_wostma_activi_clamped = max(19.0, min(129.0, usr_wostma_activi_raw))
        return round(usr_wostma_activi_clamped, 4)

    def validate_activity_pulse_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ActivityPulse workflow_state_machine invariants and session_age bounds [19.0, 129.0]."""
        usr_wostma_activi_issues: List[str] = []
        if not self.activity_pulse_id:
            usr_wostma_activi_issues.append("USR-wostma-03: missing activity_pulse_id")
        if self.session_age_wostma < 19.0 or self.session_age_wostma > 129.0:
            usr_wostma_activi_issues.append(f"USR-wostma-03: session_age={self.session_age_wostma} outside [19.0, 129.0]")
        if self.users_wostma_stage not in USR_WORKFLOW_STATE_MACHINE_STATES:
            usr_wostma_activi_issues.append(f"USR-wostma-03: invalid stage {self.users_wostma_stage}")
        return len(usr_wostma_activi_issues) == 0, usr_wostma_activi_issues


class UsersWorkflowStateMachineActivityPulseProcessor:
    """Finite State Machine Engine processor for ActivityPulse within Users (USR)."""

    USR_ACTIVITY_PULSE_LIMIT = 129
    USR_ACTIVITY_PULSE_FACTOR = 1.8

    def __init__(self):
        self._usr_wostma_activi_registry: Dict[str, UsersWorkflowStateMachineActivityPulseRecord] = {}
        self._usr_wostma_activi_audit: List[str] = []

    def upsert_activity_pulse_wostma(self, rec_id: str, value: float, stage: str = "LOCKED") -> UsersWorkflowStateMachineActivityPulseRecord:
        """Create or update ActivityPulse record with session_age in workflow_state_machine."""
        usr_wostma_activi_rec = UsersWorkflowStateMachineActivityPulseRecord(
            activity_pulse_id=rec_id,
            users_wostma_stage=stage,
            session_age_wostma=float(value),
        )
        self._usr_wostma_activi_registry[rec_id] = usr_wostma_activi_rec
        self._usr_wostma_activi_audit.append(f"USR:wostma:ActivityPulse:{rec_id}={value:.2f}")
        return usr_wostma_activi_rec

    def audit_activity_pulse_drift(self, usr_wostma_activi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ActivityPulse threshold drift and integrity digest."""
        usr_wostma_activi_breaches = [x for x in usr_wostma_activi_obs if x < 19.0 or x > 129.0]
        usr_wostma_activi_digest_src = f"USR:wostma:ActivityPulse:{len(usr_wostma_activi_obs)}:{len(usr_wostma_activi_breaches)}"
        usr_wostma_activi_digest = hashlib.sha256(usr_wostma_activi_digest_src.encode("utf-8")).hexdigest()[:16]
        usr_wostma_activi_ratio = round(len(usr_wostma_activi_breaches) / float(len(usr_wostma_activi_obs)), 4) if usr_wostma_activi_obs else 0.0
        return {
            "entity": "ActivityPulse",
            "total": len(usr_wostma_activi_obs),
            "breaches": len(usr_wostma_activi_breaches),
            "breach_ratio": usr_wostma_activi_ratio,
            "digest": usr_wostma_activi_digest,
        }

    def filter_activity_pulse_above_wostma(self, min_session_age: float = 26.0) -> List[UsersWorkflowStateMachineActivityPulseRecord]:
        """Return ActivityPulse records in workflow_state_machine where session_age_wostma >= threshold."""
        return [r for r in self._usr_wostma_activi_registry.values() if r.session_age_wostma >= min_session_age]

    def export_activity_pulse_snapshot_wostma(self) -> str:
        """Serialize ActivityPulse workflow_state_machine registry state as JSON snapshot."""
        usr_wostma_activi_rows = [
            {
                "id": r.activity_pulse_id,
                "stage": r.users_wostma_stage,
                "session_age": r.session_age_wostma,
                "score": r.compute_activity_pulse_score_wostma(),
            }
            for r in self._usr_wostma_activi_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "workflow_state_machine", "entity": "ActivityPulse", "rows": usr_wostma_activi_rows}, indent=2)

@dataclass
class UsersWorkflowStateMachineProfilePrefsRecord:
    """Finite State Machine Engine record for ProfilePrefs in Users (USR)."""
    profile_prefs_id: str
    users_wostma_stage: str = "ARCHIVED"
    trust_score_wostma: float = 5.6
    usr_wostma_profil_tags: List[str] = field(default_factory=lambda: ["USR", "wostma", "profile_prefs"])
    usr_wostma_profil_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_profile_prefs_score_wostma(self, weight: float = 1.12) -> float:
        """Evaluate wostma weighted trust_score score for ProfilePrefs."""
        usr_wostma_profil_raw = (self.trust_score_wostma * weight) + 0.6
        usr_wostma_profil_clamped = max(5.0, min(158.0, usr_wostma_profil_raw))
        return round(usr_wostma_profil_clamped, 4)

    def validate_profile_prefs_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ProfilePrefs workflow_state_machine invariants and trust_score bounds [5.0, 158.0]."""
        usr_wostma_profil_issues: List[str] = []
        if not self.profile_prefs_id:
            usr_wostma_profil_issues.append("USR-wostma-04: missing profile_prefs_id")
        if self.trust_score_wostma < 5.0 or self.trust_score_wostma > 158.0:
            usr_wostma_profil_issues.append(f"USR-wostma-04: trust_score={self.trust_score_wostma} outside [5.0, 158.0]")
        if self.users_wostma_stage not in USR_WORKFLOW_STATE_MACHINE_STATES:
            usr_wostma_profil_issues.append(f"USR-wostma-04: invalid stage {self.users_wostma_stage}")
        return len(usr_wostma_profil_issues) == 0, usr_wostma_profil_issues


class UsersWorkflowStateMachineProfilePrefsProcessor:
    """Finite State Machine Engine processor for ProfilePrefs within Users (USR)."""

    USR_PROFILE_PREFS_LIMIT = 158
    USR_PROFILE_PREFS_FACTOR = 1.12

    def __init__(self):
        self._usr_wostma_profil_registry: Dict[str, UsersWorkflowStateMachineProfilePrefsRecord] = {}
        self._usr_wostma_profil_audit: List[str] = []

    def upsert_profile_prefs_wostma(self, rec_id: str, value: float, stage: str = "ARCHIVED") -> UsersWorkflowStateMachineProfilePrefsRecord:
        """Create or update ProfilePrefs record with trust_score in workflow_state_machine."""
        usr_wostma_profil_rec = UsersWorkflowStateMachineProfilePrefsRecord(
            profile_prefs_id=rec_id,
            users_wostma_stage=stage,
            trust_score_wostma=float(value),
        )
        self._usr_wostma_profil_registry[rec_id] = usr_wostma_profil_rec
        self._usr_wostma_profil_audit.append(f"USR:wostma:ProfilePrefs:{rec_id}={value:.2f}")
        return usr_wostma_profil_rec

    def entropy_profile_prefs_buckets(self, usr_wostma_profil_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for ProfilePrefs."""
        if not usr_wostma_profil_points:
            return {"entity": "ProfilePrefs", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        usr_wostma_profil_lo, usr_wostma_profil_hi = min(usr_wostma_profil_points), max(usr_wostma_profil_points)
        usr_wostma_profil_span = (usr_wostma_profil_hi - usr_wostma_profil_lo) or 1.0
        usr_wostma_profil_hist = [0] * bins
        for usr_wostma_profil_p in usr_wostma_profil_points:
            usr_wostma_profil_bi = min(bins - 1, int(((usr_wostma_profil_p - usr_wostma_profil_lo) / usr_wostma_profil_span) * bins))
            usr_wostma_profil_hist[usr_wostma_profil_bi] += 1
        usr_wostma_profil_tot = float(len(usr_wostma_profil_points))
        usr_wostma_profil_ent = -sum((c / usr_wostma_profil_tot) * math.log2(c / usr_wostma_profil_tot) for c in usr_wostma_profil_hist if c > 0)
        return {
            "entity": "ProfilePrefs",
            "bins": usr_wostma_profil_hist,
            "entropy": round(usr_wostma_profil_ent, 4),
        }

    def filter_profile_prefs_above_wostma(self, min_trust_score: float = 15.5) -> List[UsersWorkflowStateMachineProfilePrefsRecord]:
        """Return ProfilePrefs records in workflow_state_machine where trust_score_wostma >= threshold."""
        return [r for r in self._usr_wostma_profil_registry.values() if r.trust_score_wostma >= min_trust_score]

    def export_profile_prefs_snapshot_wostma(self) -> str:
        """Serialize ProfilePrefs workflow_state_machine registry state as JSON snapshot."""
        usr_wostma_profil_rows = [
            {
                "id": r.profile_prefs_id,
                "stage": r.users_wostma_stage,
                "trust_score": r.trust_score_wostma,
                "score": r.compute_profile_prefs_score_wostma(),
            }
            for r in self._usr_wostma_profil_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "workflow_state_machine", "entity": "ProfilePrefs", "rows": usr_wostma_profil_rows}, indent=2)

@dataclass
class UsersWorkflowStateMachineRoleLinkRecord:
    """Finite State Machine Engine record for RoleLink in Users (USR)."""
    role_link_id: str
    users_wostma_stage: str = "PENDING"
    login_streak_wostma: float = 16.7
    usr_wostma_role_l_tags: List[str] = field(default_factory=lambda: ["USR", "wostma", "role_link"])
    usr_wostma_role_l_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_link_score_wostma(self, weight: float = 1.29) -> float:
        """Evaluate wostma weighted login_streak score for RoleLink."""
        usr_wostma_role_l_raw = (self.login_streak_wostma * weight) + 0.7
        usr_wostma_role_l_clamped = max(16.0, min(187.0, usr_wostma_role_l_raw))
        return round(usr_wostma_role_l_clamped, 4)

    def validate_role_link_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RoleLink workflow_state_machine invariants and login_streak bounds [16.0, 187.0]."""
        usr_wostma_role_l_issues: List[str] = []
        if not self.role_link_id:
            usr_wostma_role_l_issues.append("USR-wostma-05: missing role_link_id")
        if self.login_streak_wostma < 16.0 or self.login_streak_wostma > 187.0:
            usr_wostma_role_l_issues.append(f"USR-wostma-05: login_streak={self.login_streak_wostma} outside [16.0, 187.0]")
        if self.users_wostma_stage not in USR_WORKFLOW_STATE_MACHINE_STATES:
            usr_wostma_role_l_issues.append(f"USR-wostma-05: invalid stage {self.users_wostma_stage}")
        return len(usr_wostma_role_l_issues) == 0, usr_wostma_role_l_issues


class UsersWorkflowStateMachineRoleLinkProcessor:
    """Finite State Machine Engine processor for RoleLink within Users (USR)."""

    USR_ROLE_LINK_LIMIT = 187
    USR_ROLE_LINK_FACTOR = 1.29

    def __init__(self):
        self._usr_wostma_role_l_registry: Dict[str, UsersWorkflowStateMachineRoleLinkRecord] = {}
        self._usr_wostma_role_l_audit: List[str] = []

    def upsert_role_link_wostma(self, rec_id: str, value: float, stage: str = "PENDING") -> UsersWorkflowStateMachineRoleLinkRecord:
        """Create or update RoleLink record with login_streak in workflow_state_machine."""
        usr_wostma_role_l_rec = UsersWorkflowStateMachineRoleLinkRecord(
            role_link_id=rec_id,
            users_wostma_stage=stage,
            login_streak_wostma=float(value),
        )
        self._usr_wostma_role_l_registry[rec_id] = usr_wostma_role_l_rec
        self._usr_wostma_role_l_audit.append(f"USR:wostma:RoleLink:{rec_id}={value:.2f}")
        return usr_wostma_role_l_rec

    def evaluate_role_link_cohort(self, usr_wostma_role_l_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleLink cohort dispersion and z-score outlier count."""
        if not usr_wostma_role_l_samples:
            return {"entity": "RoleLink", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        usr_wostma_role_l_scaled = [round((v * self.USR_ROLE_LINK_FACTOR) + 0.7, 4) for v in usr_wostma_role_l_samples]
        usr_wostma_role_l_n = len(usr_wostma_role_l_scaled)
        usr_wostma_role_l_mean = sum(usr_wostma_role_l_scaled) / float(usr_wostma_role_l_n)
        usr_wostma_role_l_var = sum((x - usr_wostma_role_l_mean) ** 2 for x in usr_wostma_role_l_scaled) / float(usr_wostma_role_l_n)
        usr_wostma_role_l_std = math.sqrt(usr_wostma_role_l_var) or 1e-6
        usr_wostma_role_l_outliers = sum(1 for x in usr_wostma_role_l_scaled if abs(x - usr_wostma_role_l_mean) > 2.0 * usr_wostma_role_l_std)
        return {
            "entity": "RoleLink",
            "metric": "login_streak",
            "count": usr_wostma_role_l_n,
            "mean": round(usr_wostma_role_l_mean, 4),
            "std_dev": round(usr_wostma_role_l_std, 4),
            "outliers": usr_wostma_role_l_outliers,
        }

    def filter_role_link_above_wostma(self, min_login_streak: float = 30.0) -> List[UsersWorkflowStateMachineRoleLinkRecord]:
        """Return RoleLink records in workflow_state_machine where login_streak_wostma >= threshold."""
        return [r for r in self._usr_wostma_role_l_registry.values() if r.login_streak_wostma >= min_login_streak]

    def export_role_link_snapshot_wostma(self) -> str:
        """Serialize RoleLink workflow_state_machine registry state as JSON snapshot."""
        usr_wostma_role_l_rows = [
            {
                "id": r.role_link_id,
                "stage": r.users_wostma_stage,
                "login_streak": r.login_streak_wostma,
                "score": r.compute_role_link_score_wostma(),
            }
            for r in self._usr_wostma_role_l_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "workflow_state_machine", "entity": "RoleLink", "rows": usr_wostma_role_l_rows}, indent=2)

@dataclass
class UsersWorkflowStateMachineDeactivateLogRecord:
    """Finite State Machine Engine record for DeactivateLog in Users (USR)."""
    deactivate_log_id: str
    users_wostma_stage: str = "ACTIVE"
    failed_cnt_wostma: float = 2.8
    usr_wostma_deacti_tags: List[str] = field(default_factory=lambda: ["USR", "wostma", "deactivate_log"])
    usr_wostma_deacti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deactivate_log_score_wostma(self, weight: float = 1.46) -> float:
        """Evaluate wostma weighted failed_cnt score for DeactivateLog."""
        usr_wostma_deacti_raw = (self.failed_cnt_wostma * weight) + 0.8
        usr_wostma_deacti_clamped = max(2.0, min(66.0, usr_wostma_deacti_raw))
        return round(usr_wostma_deacti_clamped, 4)

    def validate_deactivate_log_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DeactivateLog workflow_state_machine invariants and failed_cnt bounds [2.0, 66.0]."""
        usr_wostma_deacti_issues: List[str] = []
        if not self.deactivate_log_id:
            usr_wostma_deacti_issues.append("USR-wostma-06: missing deactivate_log_id")
        if self.failed_cnt_wostma < 2.0 or self.failed_cnt_wostma > 66.0:
            usr_wostma_deacti_issues.append(f"USR-wostma-06: failed_cnt={self.failed_cnt_wostma} outside [2.0, 66.0]")
        if self.users_wostma_stage not in USR_WORKFLOW_STATE_MACHINE_STATES:
            usr_wostma_deacti_issues.append(f"USR-wostma-06: invalid stage {self.users_wostma_stage}")
        return len(usr_wostma_deacti_issues) == 0, usr_wostma_deacti_issues


class UsersWorkflowStateMachineDeactivateLogProcessor:
    """Finite State Machine Engine processor for DeactivateLog within Users (USR)."""

    USR_DEACTIVATE_LOG_LIMIT = 66
    USR_DEACTIVATE_LOG_FACTOR = 1.46

    def __init__(self):
        self._usr_wostma_deacti_registry: Dict[str, UsersWorkflowStateMachineDeactivateLogRecord] = {}
        self._usr_wostma_deacti_audit: List[str] = []

    def upsert_deactivate_log_wostma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> UsersWorkflowStateMachineDeactivateLogRecord:
        """Create or update DeactivateLog record with failed_cnt in workflow_state_machine."""
        usr_wostma_deacti_rec = UsersWorkflowStateMachineDeactivateLogRecord(
            deactivate_log_id=rec_id,
            users_wostma_stage=stage,
            failed_cnt_wostma=float(value),
        )
        self._usr_wostma_deacti_registry[rec_id] = usr_wostma_deacti_rec
        self._usr_wostma_deacti_audit.append(f"USR:wostma:DeactivateLog:{rec_id}={value:.2f}")
        return usr_wostma_deacti_rec

    def smooth_deactivate_log_series(self, usr_wostma_deacti_series: List[float], alpha: float = 0.71) -> Dict[str, Any]:
        """Apply exponential smoothing over DeactivateLog failed_cnt time series."""
        if not usr_wostma_deacti_series:
            return {"entity": "DeactivateLog", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        usr_wostma_deacti_ema = usr_wostma_deacti_series[0] * self.USR_DEACTIVATE_LOG_FACTOR
        usr_wostma_deacti_prev = usr_wostma_deacti_ema
        for usr_wostma_deacti_pt in usr_wostma_deacti_series[1:]:
            usr_wostma_deacti_prev = usr_wostma_deacti_ema
            usr_wostma_deacti_adj = (usr_wostma_deacti_pt * self.USR_DEACTIVATE_LOG_FACTOR) + 0.8
            usr_wostma_deacti_ema = (alpha * usr_wostma_deacti_adj) + ((1.0 - alpha) * usr_wostma_deacti_ema)
        return {
            "entity": "DeactivateLog",
            "metric": "failed_cnt",
            "ema": round(usr_wostma_deacti_ema, 4),
            "slope": round(usr_wostma_deacti_ema - usr_wostma_deacti_prev, 4),
        }

    def filter_deactivate_log_above_wostma(self, min_failed_cnt: float = 19.5) -> List[UsersWorkflowStateMachineDeactivateLogRecord]:
        """Return DeactivateLog records in workflow_state_machine where failed_cnt_wostma >= threshold."""
        return [r for r in self._usr_wostma_deacti_registry.values() if r.failed_cnt_wostma >= min_failed_cnt]

    def export_deactivate_log_snapshot_wostma(self) -> str:
        """Serialize DeactivateLog workflow_state_machine registry state as JSON snapshot."""
        usr_wostma_deacti_rows = [
            {
                "id": r.deactivate_log_id,
                "stage": r.users_wostma_stage,
                "failed_cnt": r.failed_cnt_wostma,
                "score": r.compute_deactivate_log_score_wostma(),
            }
            for r in self._usr_wostma_deacti_registry.values()
        ]
        return json.dumps({"domain": "users", "module": "workflow_state_machine", "entity": "DeactivateLog", "rows": usr_wostma_deacti_rows}, indent=2)
