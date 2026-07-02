"""Enterprise LMS Permissions: Finite State Machine Engine.

Domain Code: PRM | Module: permissions.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
PRM_WORKFLOW_STATE_MACHINE_SEED = 363
PRM_WORKFLOW_STATE_MACHINE_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_WORKFLOW_STATE_MACHINE_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsWorkflowStateMachineDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.38
    scope_depth: float = 1.15
    grant_count: float = 13.0
    deny_ratio: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_workflow_state_machine_363"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_prm_map(self) -> Dict[str, Any]:
        """Convert ScopeMatrix descriptor to canonical dictionary."""
        return {
            "permissions_uid": self.permissions_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "eval_micros": self.eval_micros,
            "scope_depth": self.scope_depth,
            "grant_count": self.grant_count,
            "deny_ratio": self.deny_ratio,
            "signature": self.signature_prm(),
        }

class PermissionsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Permissions (PRM)."""

    TRANSITIONS_PRM: Dict[str, Set[str]] = {
        "EVALUATED": {"GRANTED", "REVOKED"},
        "GRANTED": {"RESTRICTED", "REVOKED"},
        "RESTRICTED": {"REVOKED", "GRANTED"},
        "REVOKED": set(),
    }

    def __init__(self):
        self._permissions_states: Dict[str, str] = {}
        self._permissions_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_scope_matrix_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_role_binding(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for RoleBinding to target_state."""
        current = self._permissions_states.get(entity_id, "EVALUATED")
        allowed = self.TRANSITIONS_PRM.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed permissions transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked permissions transition {current} -> {target_state}"
        self._permissions_states[entity_id] = target_state
        self._permissions_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class PermissionsWorkflowStateMachineScopeMatrixRecord:
    """Finite State Machine Engine record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_wostma_stage: str = "EVALUATED"
    eval_micros_wostma: float = 14.8
    prm_wostma_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "wostma", "scope_matrix"])
    prm_wostma_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_wostma(self, weight: float = 1.23) -> float:
        """Evaluate wostma weighted eval_micros score for ScopeMatrix."""
        prm_wostma_scope__raw = (self.eval_micros_wostma * weight) + 0.8
        prm_wostma_scope__clamped = max(14.0, min(113.0, prm_wostma_scope__raw))
        return round(prm_wostma_scope__clamped, 4)

    def validate_scope_matrix_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix workflow_state_machine invariants and eval_micros bounds [14.0, 113.0]."""
        prm_wostma_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_wostma_scope__issues.append("PRM-wostma-01: missing scope_matrix_id")
        if self.eval_micros_wostma < 14.0 or self.eval_micros_wostma > 113.0:
            prm_wostma_scope__issues.append(f"PRM-wostma-01: eval_micros={self.eval_micros_wostma} outside [14.0, 113.0]")
        if self.permissions_wostma_stage not in PRM_WORKFLOW_STATE_MACHINE_STATES:
            prm_wostma_scope__issues.append(f"PRM-wostma-01: invalid stage {self.permissions_wostma_stage}")
        return len(prm_wostma_scope__issues) == 0, prm_wostma_scope__issues


class PermissionsWorkflowStateMachineScopeMatrixProcessor:
    """Finite State Machine Engine processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 113
    PRM_SCOPE_MATRIX_FACTOR = 1.23

    def __init__(self):
        self._prm_wostma_scope__registry: Dict[str, PermissionsWorkflowStateMachineScopeMatrixRecord] = {}
        self._prm_wostma_scope__audit: List[str] = []

    def upsert_scope_matrix_wostma(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsWorkflowStateMachineScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in workflow_state_machine."""
        prm_wostma_scope__rec = PermissionsWorkflowStateMachineScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_wostma_stage=stage,
            eval_micros_wostma=float(value),
        )
        self._prm_wostma_scope__registry[rec_id] = prm_wostma_scope__rec
        self._prm_wostma_scope__audit.append(f"PRM:wostma:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_wostma_scope__rec

    def smooth_scope_matrix_series(self, prm_wostma_scope__series: List[float], alpha: float = 0.18) -> Dict[str, Any]:
        """Apply exponential smoothing over ScopeMatrix eval_micros time series."""
        if not prm_wostma_scope__series:
            return {"entity": "ScopeMatrix", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        prm_wostma_scope__ema = prm_wostma_scope__series[0] * self.PRM_SCOPE_MATRIX_FACTOR
        prm_wostma_scope__prev = prm_wostma_scope__ema
        for prm_wostma_scope__pt in prm_wostma_scope__series[1:]:
            prm_wostma_scope__prev = prm_wostma_scope__ema
            prm_wostma_scope__adj = (prm_wostma_scope__pt * self.PRM_SCOPE_MATRIX_FACTOR) + 0.8
            prm_wostma_scope__ema = (alpha * prm_wostma_scope__adj) + ((1.0 - alpha) * prm_wostma_scope__ema)
        return {
            "entity": "ScopeMatrix",
            "metric": "eval_micros",
            "ema": round(prm_wostma_scope__ema, 4),
            "slope": round(prm_wostma_scope__ema - prm_wostma_scope__prev, 4),
        }

    def filter_scope_matrix_above_wostma(self, min_eval_micros: float = 14.0) -> List[PermissionsWorkflowStateMachineScopeMatrixRecord]:
        """Return ScopeMatrix records in workflow_state_machine where eval_micros_wostma >= threshold."""
        return [r for r in self._prm_wostma_scope__registry.values() if r.eval_micros_wostma >= min_eval_micros]

    def export_scope_matrix_snapshot_wostma(self) -> str:
        """Serialize ScopeMatrix workflow_state_machine registry state as JSON snapshot."""
        prm_wostma_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_wostma_stage,
                "eval_micros": r.eval_micros_wostma,
                "score": r.compute_scope_matrix_score_wostma(),
            }
            for r in self._prm_wostma_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "workflow_state_machine", "entity": "ScopeMatrix", "rows": prm_wostma_scope__rows}, indent=2)

@dataclass
class PermissionsWorkflowStateMachineRoleBindingRecord:
    """Finite State Machine Engine record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_wostma_stage: str = "GRANTED"
    scope_depth_wostma: float = 29.2
    prm_wostma_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "wostma", "role_binding"])
    prm_wostma_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_wostma(self, weight: float = 1.4) -> float:
        """Evaluate wostma weighted scope_depth score for RoleBinding."""
        prm_wostma_role_b_raw = (self.scope_depth_wostma * weight) + 4.2
        prm_wostma_role_b_clamped = max(25.0, min(142.0, prm_wostma_role_b_raw))
        return round(prm_wostma_role_b_clamped, 4)

    def validate_role_binding_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding workflow_state_machine invariants and scope_depth bounds [25.0, 142.0]."""
        prm_wostma_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_wostma_role_b_issues.append("PRM-wostma-02: missing role_binding_id")
        if self.scope_depth_wostma < 25.0 or self.scope_depth_wostma > 142.0:
            prm_wostma_role_b_issues.append(f"PRM-wostma-02: scope_depth={self.scope_depth_wostma} outside [25.0, 142.0]")
        if self.permissions_wostma_stage not in PRM_WORKFLOW_STATE_MACHINE_STATES:
            prm_wostma_role_b_issues.append(f"PRM-wostma-02: invalid stage {self.permissions_wostma_stage}")
        return len(prm_wostma_role_b_issues) == 0, prm_wostma_role_b_issues


class PermissionsWorkflowStateMachineRoleBindingProcessor:
    """Finite State Machine Engine processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 142
    PRM_ROLE_BINDING_FACTOR = 1.4

    def __init__(self):
        self._prm_wostma_role_b_registry: Dict[str, PermissionsWorkflowStateMachineRoleBindingRecord] = {}
        self._prm_wostma_role_b_audit: List[str] = []

    def upsert_role_binding_wostma(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsWorkflowStateMachineRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in workflow_state_machine."""
        prm_wostma_role_b_rec = PermissionsWorkflowStateMachineRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_wostma_stage=stage,
            scope_depth_wostma=float(value),
        )
        self._prm_wostma_role_b_registry[rec_id] = prm_wostma_role_b_rec
        self._prm_wostma_role_b_audit.append(f"PRM:wostma:RoleBinding:{rec_id}={value:.2f}")
        return prm_wostma_role_b_rec

    def quantiles_role_binding_band(self, prm_wostma_role_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleBinding scope_depth."""
        if not prm_wostma_role_b_values:
            return {"entity": "RoleBinding", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_wostma_role_b_sorted = sorted(round(v * self.PRM_ROLE_BINDING_FACTOR + 4.2, 4) for v in prm_wostma_role_b_values)
        prm_wostma_role_b_k = len(prm_wostma_role_b_sorted) - 1
        prm_wostma_role_b_p25 = prm_wostma_role_b_sorted[int(0.25 * prm_wostma_role_b_k)]
        prm_wostma_role_b_p50 = prm_wostma_role_b_sorted[int(0.50 * prm_wostma_role_b_k)]
        prm_wostma_role_b_p90 = prm_wostma_role_b_sorted[int(0.90 * prm_wostma_role_b_k)]
        return {
            "entity": "RoleBinding",
            "metric": "scope_depth",
            "p25": prm_wostma_role_b_p25,
            "p50": prm_wostma_role_b_p50,
            "p90": prm_wostma_role_b_p90,
        }

    def filter_role_binding_above_wostma(self, min_scope_depth: float = 28.5) -> List[PermissionsWorkflowStateMachineRoleBindingRecord]:
        """Return RoleBinding records in workflow_state_machine where scope_depth_wostma >= threshold."""
        return [r for r in self._prm_wostma_role_b_registry.values() if r.scope_depth_wostma >= min_scope_depth]

    def export_role_binding_snapshot_wostma(self) -> str:
        """Serialize RoleBinding workflow_state_machine registry state as JSON snapshot."""
        prm_wostma_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_wostma_stage,
                "scope_depth": r.scope_depth_wostma,
                "score": r.compute_role_binding_score_wostma(),
            }
            for r in self._prm_wostma_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "workflow_state_machine", "entity": "RoleBinding", "rows": prm_wostma_role_b_rows}, indent=2)

@dataclass
class PermissionsWorkflowStateMachineBoundaryGuardRecord:
    """Finite State Machine Engine record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_wostma_stage: str = "RESTRICTED"
    grant_count_wostma: float = 13.9
    prm_wostma_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "wostma", "boundary_guard"])
    prm_wostma_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_wostma(self, weight: float = 1.57) -> float:
        """Evaluate wostma weighted grant_count score for BoundaryGuard."""
        prm_wostma_bounda_raw = (self.grant_count_wostma * weight) + 2.9
        prm_wostma_bounda_clamped = max(11.0, min(171.0, prm_wostma_bounda_raw))
        return round(prm_wostma_bounda_clamped, 4)

    def validate_boundary_guard_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard workflow_state_machine invariants and grant_count bounds [11.0, 171.0]."""
        prm_wostma_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_wostma_bounda_issues.append("PRM-wostma-03: missing boundary_guard_id")
        if self.grant_count_wostma < 11.0 or self.grant_count_wostma > 171.0:
            prm_wostma_bounda_issues.append(f"PRM-wostma-03: grant_count={self.grant_count_wostma} outside [11.0, 171.0]")
        if self.permissions_wostma_stage not in PRM_WORKFLOW_STATE_MACHINE_STATES:
            prm_wostma_bounda_issues.append(f"PRM-wostma-03: invalid stage {self.permissions_wostma_stage}")
        return len(prm_wostma_bounda_issues) == 0, prm_wostma_bounda_issues


class PermissionsWorkflowStateMachineBoundaryGuardProcessor:
    """Finite State Machine Engine processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 171
    PRM_BOUNDARY_GUARD_FACTOR = 1.57

    def __init__(self):
        self._prm_wostma_bounda_registry: Dict[str, PermissionsWorkflowStateMachineBoundaryGuardRecord] = {}
        self._prm_wostma_bounda_audit: List[str] = []

    def upsert_boundary_guard_wostma(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsWorkflowStateMachineBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in workflow_state_machine."""
        prm_wostma_bounda_rec = PermissionsWorkflowStateMachineBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_wostma_stage=stage,
            grant_count_wostma=float(value),
        )
        self._prm_wostma_bounda_registry[rec_id] = prm_wostma_bounda_rec
        self._prm_wostma_bounda_audit.append(f"PRM:wostma:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_wostma_bounda_rec

    def audit_boundary_guard_drift(self, prm_wostma_bounda_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BoundaryGuard threshold drift and integrity digest."""
        prm_wostma_bounda_breaches = [x for x in prm_wostma_bounda_obs if x < 11.0 or x > 171.0]
        prm_wostma_bounda_digest_src = f"PRM:wostma:BoundaryGuard:{len(prm_wostma_bounda_obs)}:{len(prm_wostma_bounda_breaches)}"
        prm_wostma_bounda_digest = hashlib.sha256(prm_wostma_bounda_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_wostma_bounda_ratio = round(len(prm_wostma_bounda_breaches) / float(len(prm_wostma_bounda_obs)), 4) if prm_wostma_bounda_obs else 0.0
        return {
            "entity": "BoundaryGuard",
            "total": len(prm_wostma_bounda_obs),
            "breaches": len(prm_wostma_bounda_breaches),
            "breach_ratio": prm_wostma_bounda_ratio,
            "digest": prm_wostma_bounda_digest,
        }

    def filter_boundary_guard_above_wostma(self, min_grant_count: float = 18.0) -> List[PermissionsWorkflowStateMachineBoundaryGuardRecord]:
        """Return BoundaryGuard records in workflow_state_machine where grant_count_wostma >= threshold."""
        return [r for r in self._prm_wostma_bounda_registry.values() if r.grant_count_wostma >= min_grant_count]

    def export_boundary_guard_snapshot_wostma(self) -> str:
        """Serialize BoundaryGuard workflow_state_machine registry state as JSON snapshot."""
        prm_wostma_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_wostma_stage,
                "grant_count": r.grant_count_wostma,
                "score": r.compute_boundary_guard_score_wostma(),
            }
            for r in self._prm_wostma_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "workflow_state_machine", "entity": "BoundaryGuard", "rows": prm_wostma_bounda_rows}, indent=2)

@dataclass
class PermissionsWorkflowStateMachinePolicyTupleRecord:
    """Finite State Machine Engine record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_wostma_stage: str = "REVOKED"
    deny_ratio_wostma: float = 23.6
    prm_wostma_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "wostma", "policy_tuple"])
    prm_wostma_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_wostma(self, weight: float = 1.74) -> float:
        """Evaluate wostma weighted deny_ratio score for PolicyTuple."""
        prm_wostma_policy_raw = (self.deny_ratio_wostma * weight) + 1.6
        prm_wostma_policy_clamped = max(22.0, min(50.0, prm_wostma_policy_raw))
        return round(prm_wostma_policy_clamped, 4)

    def validate_policy_tuple_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple workflow_state_machine invariants and deny_ratio bounds [22.0, 50.0]."""
        prm_wostma_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_wostma_policy_issues.append("PRM-wostma-04: missing policy_tuple_id")
        if self.deny_ratio_wostma < 22.0 or self.deny_ratio_wostma > 50.0:
            prm_wostma_policy_issues.append(f"PRM-wostma-04: deny_ratio={self.deny_ratio_wostma} outside [22.0, 50.0]")
        if self.permissions_wostma_stage not in PRM_WORKFLOW_STATE_MACHINE_STATES:
            prm_wostma_policy_issues.append(f"PRM-wostma-04: invalid stage {self.permissions_wostma_stage}")
        return len(prm_wostma_policy_issues) == 0, prm_wostma_policy_issues


class PermissionsWorkflowStateMachinePolicyTupleProcessor:
    """Finite State Machine Engine processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 50
    PRM_POLICY_TUPLE_FACTOR = 1.74

    def __init__(self):
        self._prm_wostma_policy_registry: Dict[str, PermissionsWorkflowStateMachinePolicyTupleRecord] = {}
        self._prm_wostma_policy_audit: List[str] = []

    def upsert_policy_tuple_wostma(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsWorkflowStateMachinePolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in workflow_state_machine."""
        prm_wostma_policy_rec = PermissionsWorkflowStateMachinePolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_wostma_stage=stage,
            deny_ratio_wostma=float(value),
        )
        self._prm_wostma_policy_registry[rec_id] = prm_wostma_policy_rec
        self._prm_wostma_policy_audit.append(f"PRM:wostma:PolicyTuple:{rec_id}={value:.2f}")
        return prm_wostma_policy_rec

    def entropy_policy_tuple_buckets(self, prm_wostma_policy_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PolicyTuple."""
        if not prm_wostma_policy_points:
            return {"entity": "PolicyTuple", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        prm_wostma_policy_lo, prm_wostma_policy_hi = min(prm_wostma_policy_points), max(prm_wostma_policy_points)
        prm_wostma_policy_span = (prm_wostma_policy_hi - prm_wostma_policy_lo) or 1.0
        prm_wostma_policy_hist = [0] * bins
        for prm_wostma_policy_p in prm_wostma_policy_points:
            prm_wostma_policy_bi = min(bins - 1, int(((prm_wostma_policy_p - prm_wostma_policy_lo) / prm_wostma_policy_span) * bins))
            prm_wostma_policy_hist[prm_wostma_policy_bi] += 1
        prm_wostma_policy_tot = float(len(prm_wostma_policy_points))
        prm_wostma_policy_ent = -sum((c / prm_wostma_policy_tot) * math.log2(c / prm_wostma_policy_tot) for c in prm_wostma_policy_hist if c > 0)
        return {
            "entity": "PolicyTuple",
            "bins": prm_wostma_policy_hist,
            "entropy": round(prm_wostma_policy_ent, 4),
        }

    def filter_policy_tuple_above_wostma(self, min_deny_ratio: float = 32.5) -> List[PermissionsWorkflowStateMachinePolicyTupleRecord]:
        """Return PolicyTuple records in workflow_state_machine where deny_ratio_wostma >= threshold."""
        return [r for r in self._prm_wostma_policy_registry.values() if r.deny_ratio_wostma >= min_deny_ratio]

    def export_policy_tuple_snapshot_wostma(self) -> str:
        """Serialize PolicyTuple workflow_state_machine registry state as JSON snapshot."""
        prm_wostma_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_wostma_stage,
                "deny_ratio": r.deny_ratio_wostma,
                "score": r.compute_policy_tuple_score_wostma(),
            }
            for r in self._prm_wostma_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "workflow_state_machine", "entity": "PolicyTuple", "rows": prm_wostma_policy_rows}, indent=2)

@dataclass
class PermissionsWorkflowStateMachineGrantOverrideRecord:
    """Finite State Machine Engine record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_wostma_stage: str = "EVALUATED"
    eval_micros_wostma: float = 8.3
    prm_wostma_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "wostma", "grant_override"])
    prm_wostma_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_wostma(self, weight: float = 1.06) -> float:
        """Evaluate wostma weighted eval_micros score for GrantOverride."""
        prm_wostma_grant__raw = (self.eval_micros_wostma * weight) + 0.3
        prm_wostma_grant__clamped = max(8.0, min(79.0, prm_wostma_grant__raw))
        return round(prm_wostma_grant__clamped, 4)

    def validate_grant_override_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride workflow_state_machine invariants and eval_micros bounds [8.0, 79.0]."""
        prm_wostma_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_wostma_grant__issues.append("PRM-wostma-05: missing grant_override_id")
        if self.eval_micros_wostma < 8.0 or self.eval_micros_wostma > 79.0:
            prm_wostma_grant__issues.append(f"PRM-wostma-05: eval_micros={self.eval_micros_wostma} outside [8.0, 79.0]")
        if self.permissions_wostma_stage not in PRM_WORKFLOW_STATE_MACHINE_STATES:
            prm_wostma_grant__issues.append(f"PRM-wostma-05: invalid stage {self.permissions_wostma_stage}")
        return len(prm_wostma_grant__issues) == 0, prm_wostma_grant__issues


class PermissionsWorkflowStateMachineGrantOverrideProcessor:
    """Finite State Machine Engine processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 79
    PRM_GRANT_OVERRIDE_FACTOR = 1.06

    def __init__(self):
        self._prm_wostma_grant__registry: Dict[str, PermissionsWorkflowStateMachineGrantOverrideRecord] = {}
        self._prm_wostma_grant__audit: List[str] = []

    def upsert_grant_override_wostma(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsWorkflowStateMachineGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in workflow_state_machine."""
        prm_wostma_grant__rec = PermissionsWorkflowStateMachineGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_wostma_stage=stage,
            eval_micros_wostma=float(value),
        )
        self._prm_wostma_grant__registry[rec_id] = prm_wostma_grant__rec
        self._prm_wostma_grant__audit.append(f"PRM:wostma:GrantOverride:{rec_id}={value:.2f}")
        return prm_wostma_grant__rec

    def evaluate_grant_override_cohort(self, prm_wostma_grant__samples: List[float]) -> Dict[str, Any]:
        """Compute GrantOverride cohort dispersion and z-score outlier count."""
        if not prm_wostma_grant__samples:
            return {"entity": "GrantOverride", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        prm_wostma_grant__scaled = [round((v * self.PRM_GRANT_OVERRIDE_FACTOR) + 0.3, 4) for v in prm_wostma_grant__samples]
        prm_wostma_grant__n = len(prm_wostma_grant__scaled)
        prm_wostma_grant__mean = sum(prm_wostma_grant__scaled) / float(prm_wostma_grant__n)
        prm_wostma_grant__var = sum((x - prm_wostma_grant__mean) ** 2 for x in prm_wostma_grant__scaled) / float(prm_wostma_grant__n)
        prm_wostma_grant__std = math.sqrt(prm_wostma_grant__var) or 1e-6
        prm_wostma_grant__outliers = sum(1 for x in prm_wostma_grant__scaled if abs(x - prm_wostma_grant__mean) > 2.0 * prm_wostma_grant__std)
        return {
            "entity": "GrantOverride",
            "metric": "eval_micros",
            "count": prm_wostma_grant__n,
            "mean": round(prm_wostma_grant__mean, 4),
            "std_dev": round(prm_wostma_grant__std, 4),
            "outliers": prm_wostma_grant__outliers,
        }

    def filter_grant_override_above_wostma(self, min_eval_micros: float = 22.0) -> List[PermissionsWorkflowStateMachineGrantOverrideRecord]:
        """Return GrantOverride records in workflow_state_machine where eval_micros_wostma >= threshold."""
        return [r for r in self._prm_wostma_grant__registry.values() if r.eval_micros_wostma >= min_eval_micros]

    def export_grant_override_snapshot_wostma(self) -> str:
        """Serialize GrantOverride workflow_state_machine registry state as JSON snapshot."""
        prm_wostma_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_wostma_stage,
                "eval_micros": r.eval_micros_wostma,
                "score": r.compute_grant_override_score_wostma(),
            }
            for r in self._prm_wostma_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "workflow_state_machine", "entity": "GrantOverride", "rows": prm_wostma_grant__rows}, indent=2)

@dataclass
class PermissionsWorkflowStateMachineDenyCacheRecord:
    """Finite State Machine Engine record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_wostma_stage: str = "GRANTED"
    scope_depth_wostma: float = 22.7
    prm_wostma_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "wostma", "deny_cache"])
    prm_wostma_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_wostma(self, weight: float = 1.23) -> float:
        """Evaluate wostma weighted scope_depth score for DenyCache."""
        prm_wostma_deny_c_raw = (self.scope_depth_wostma * weight) + 3.7
        prm_wostma_deny_c_clamped = max(19.0, min(108.0, prm_wostma_deny_c_raw))
        return round(prm_wostma_deny_c_clamped, 4)

    def validate_deny_cache_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache workflow_state_machine invariants and scope_depth bounds [19.0, 108.0]."""
        prm_wostma_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_wostma_deny_c_issues.append("PRM-wostma-06: missing deny_cache_id")
        if self.scope_depth_wostma < 19.0 or self.scope_depth_wostma > 108.0:
            prm_wostma_deny_c_issues.append(f"PRM-wostma-06: scope_depth={self.scope_depth_wostma} outside [19.0, 108.0]")
        if self.permissions_wostma_stage not in PRM_WORKFLOW_STATE_MACHINE_STATES:
            prm_wostma_deny_c_issues.append(f"PRM-wostma-06: invalid stage {self.permissions_wostma_stage}")
        return len(prm_wostma_deny_c_issues) == 0, prm_wostma_deny_c_issues


class PermissionsWorkflowStateMachineDenyCacheProcessor:
    """Finite State Machine Engine processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 108
    PRM_DENY_CACHE_FACTOR = 1.23

    def __init__(self):
        self._prm_wostma_deny_c_registry: Dict[str, PermissionsWorkflowStateMachineDenyCacheRecord] = {}
        self._prm_wostma_deny_c_audit: List[str] = []

    def upsert_deny_cache_wostma(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsWorkflowStateMachineDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in workflow_state_machine."""
        prm_wostma_deny_c_rec = PermissionsWorkflowStateMachineDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_wostma_stage=stage,
            scope_depth_wostma=float(value),
        )
        self._prm_wostma_deny_c_registry[rec_id] = prm_wostma_deny_c_rec
        self._prm_wostma_deny_c_audit.append(f"PRM:wostma:DenyCache:{rec_id}={value:.2f}")
        return prm_wostma_deny_c_rec

    def smooth_deny_cache_series(self, prm_wostma_deny_c_series: List[float], alpha: float = 0.23) -> Dict[str, Any]:
        """Apply exponential smoothing over DenyCache scope_depth time series."""
        if not prm_wostma_deny_c_series:
            return {"entity": "DenyCache", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        prm_wostma_deny_c_ema = prm_wostma_deny_c_series[0] * self.PRM_DENY_CACHE_FACTOR
        prm_wostma_deny_c_prev = prm_wostma_deny_c_ema
        for prm_wostma_deny_c_pt in prm_wostma_deny_c_series[1:]:
            prm_wostma_deny_c_prev = prm_wostma_deny_c_ema
            prm_wostma_deny_c_adj = (prm_wostma_deny_c_pt * self.PRM_DENY_CACHE_FACTOR) + 3.7
            prm_wostma_deny_c_ema = (alpha * prm_wostma_deny_c_adj) + ((1.0 - alpha) * prm_wostma_deny_c_ema)
        return {
            "entity": "DenyCache",
            "metric": "scope_depth",
            "ema": round(prm_wostma_deny_c_ema, 4),
            "slope": round(prm_wostma_deny_c_ema - prm_wostma_deny_c_prev, 4),
        }

    def filter_deny_cache_above_wostma(self, min_scope_depth: float = 36.5) -> List[PermissionsWorkflowStateMachineDenyCacheRecord]:
        """Return DenyCache records in workflow_state_machine where scope_depth_wostma >= threshold."""
        return [r for r in self._prm_wostma_deny_c_registry.values() if r.scope_depth_wostma >= min_scope_depth]

    def export_deny_cache_snapshot_wostma(self) -> str:
        """Serialize DenyCache workflow_state_machine registry state as JSON snapshot."""
        prm_wostma_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_wostma_stage,
                "scope_depth": r.scope_depth_wostma,
                "score": r.compute_deny_cache_score_wostma(),
            }
            for r in self._prm_wostma_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "workflow_state_machine", "entity": "DenyCache", "rows": prm_wostma_deny_c_rows}, indent=2)
