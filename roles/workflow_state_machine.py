"""Enterprise LMS Roles: Finite State Machine Engine.

Domain Code: ROL | Module: roles.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for RoleHierarchy, PortalScope, and InheritEdge.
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

ROL_WORKFLOW_STATE_MACHINE_VERSION = "2.6.5"
ROL_WORKFLOW_STATE_MACHINE_SEED = 405
ROL_WORKFLOW_STATE_MACHINE_STATES = ('DEFINED', 'INHERITED', 'ASSIGNED', 'FROZEN')
ROL_WORKFLOW_STATE_MACHINE_METRICS = ('depth_hops', 'member_count', 'perm_density', 'conflict_num')


@dataclass
class RolesWorkflowStateMachineDescriptor:
    """Typed descriptor for Roles RoleHierarchy (ROL)."""
    roles_uid: str = field(default_factory=lambda: f"ROL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "RoleHierarchy"
    lifecycle_state: str = "DEFINED"
    depth_hops: float = 0.3
    member_count: float = 1.75
    perm_density: float = 55.0
    conflict_num: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["roles", "rol", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rol(self) -> str:
        """Generate deterministic SHA-256 signature for RoleHierarchy."""
        raw_str = f"{self.roles_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.depth_hops:.4f}|rol_workflow_state_machine_405"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_rol_map(self) -> Dict[str, Any]:
        """Convert RoleHierarchy descriptor to canonical dictionary."""
        return {
            "roles_uid": self.roles_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "depth_hops": self.depth_hops,
            "member_count": self.member_count,
            "perm_density": self.perm_density,
            "conflict_num": self.conflict_num,
            "signature": self.signature_rol(),
        }

class RolesWorkflowStateMachineMachine:
    """Deterministic finite state machine for Roles (ROL)."""

    TRANSITIONS_ROL: Dict[str, Set[str]] = {
        "DEFINED": {"INHERITED", "FROZEN"},
        "INHERITED": {"ASSIGNED", "FROZEN"},
        "ASSIGNED": {"FROZEN", "INHERITED"},
        "FROZEN": set(),
    }

    def __init__(self):
        self._roles_states: Dict[str, str] = {}
        self._roles_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_role_hierarchy_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_portal_scope(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for PortalScope to target_state."""
        current = self._roles_states.get(entity_id, "DEFINED")
        allowed = self.TRANSITIONS_ROL.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed roles transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked roles transition {current} -> {target_state}"
        self._roles_states[entity_id] = target_state
        self._roles_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class RolesWorkflowStateMachineRoleHierarchyRecord:
    """Finite State Machine Engine record for RoleHierarchy in Roles (ROL)."""
    role_hierarchy_id: str
    roles_wostma_stage: str = "DEFINED"
    depth_hops_wostma: float = 10.0
    rol_wostma_role_h_tags: List[str] = field(default_factory=lambda: ["ROL", "wostma", "role_hierarchy"])
    rol_wostma_role_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_hierarchy_score_wostma(self, weight: float = 1.65) -> float:
        """Evaluate wostma weighted depth_hops score for RoleHierarchy."""
        rol_wostma_role_h_raw = (self.depth_hops_wostma * weight) + 4.0
        rol_wostma_role_h_clamped = max(6.0, min(155.0, rol_wostma_role_h_raw))
        return round(rol_wostma_role_h_clamped, 4)

    def validate_role_hierarchy_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RoleHierarchy workflow_state_machine invariants and depth_hops bounds [6.0, 155.0]."""
        rol_wostma_role_h_issues: List[str] = []
        if not self.role_hierarchy_id:
            rol_wostma_role_h_issues.append("ROL-wostma-01: missing role_hierarchy_id")
        if self.depth_hops_wostma < 6.0 or self.depth_hops_wostma > 155.0:
            rol_wostma_role_h_issues.append(f"ROL-wostma-01: depth_hops={self.depth_hops_wostma} outside [6.0, 155.0]")
        if self.roles_wostma_stage not in ROL_WORKFLOW_STATE_MACHINE_STATES:
            rol_wostma_role_h_issues.append(f"ROL-wostma-01: invalid stage {self.roles_wostma_stage}")
        return len(rol_wostma_role_h_issues) == 0, rol_wostma_role_h_issues


class RolesWorkflowStateMachineRoleHierarchyProcessor:
    """Finite State Machine Engine processor for RoleHierarchy within Roles (ROL)."""

    ROL_ROLE_HIERARCHY_LIMIT = 155
    ROL_ROLE_HIERARCHY_FACTOR = 1.65

    def __init__(self):
        self._rol_wostma_role_h_registry: Dict[str, RolesWorkflowStateMachineRoleHierarchyRecord] = {}
        self._rol_wostma_role_h_audit: List[str] = []

    def upsert_role_hierarchy_wostma(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesWorkflowStateMachineRoleHierarchyRecord:
        """Create or update RoleHierarchy record with depth_hops in workflow_state_machine."""
        rol_wostma_role_h_rec = RolesWorkflowStateMachineRoleHierarchyRecord(
            role_hierarchy_id=rec_id,
            roles_wostma_stage=stage,
            depth_hops_wostma=float(value),
        )
        self._rol_wostma_role_h_registry[rec_id] = rol_wostma_role_h_rec
        self._rol_wostma_role_h_audit.append(f"ROL:wostma:RoleHierarchy:{rec_id}={value:.2f}")
        return rol_wostma_role_h_rec

    def smooth_role_hierarchy_series(self, rol_wostma_role_h_series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleHierarchy depth_hops time series."""
        if not rol_wostma_role_h_series:
            return {"entity": "RoleHierarchy", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        rol_wostma_role_h_ema = rol_wostma_role_h_series[0] * self.ROL_ROLE_HIERARCHY_FACTOR
        rol_wostma_role_h_prev = rol_wostma_role_h_ema
        for rol_wostma_role_h_pt in rol_wostma_role_h_series[1:]:
            rol_wostma_role_h_prev = rol_wostma_role_h_ema
            rol_wostma_role_h_adj = (rol_wostma_role_h_pt * self.ROL_ROLE_HIERARCHY_FACTOR) + 4.0
            rol_wostma_role_h_ema = (alpha * rol_wostma_role_h_adj) + ((1.0 - alpha) * rol_wostma_role_h_ema)
        return {
            "entity": "RoleHierarchy",
            "metric": "depth_hops",
            "ema": round(rol_wostma_role_h_ema, 4),
            "slope": round(rol_wostma_role_h_ema - rol_wostma_role_h_prev, 4),
        }

    def filter_role_hierarchy_above_wostma(self, min_depth_hops: float = 6.0) -> List[RolesWorkflowStateMachineRoleHierarchyRecord]:
        """Return RoleHierarchy records in workflow_state_machine where depth_hops_wostma >= threshold."""
        return [r for r in self._rol_wostma_role_h_registry.values() if r.depth_hops_wostma >= min_depth_hops]

    def export_role_hierarchy_snapshot_wostma(self) -> str:
        """Serialize RoleHierarchy workflow_state_machine registry state as JSON snapshot."""
        rol_wostma_role_h_rows = [
            {
                "id": r.role_hierarchy_id,
                "stage": r.roles_wostma_stage,
                "depth_hops": r.depth_hops_wostma,
                "score": r.compute_role_hierarchy_score_wostma(),
            }
            for r in self._rol_wostma_role_h_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "workflow_state_machine", "entity": "RoleHierarchy", "rows": rol_wostma_role_h_rows}, indent=2)

@dataclass
class RolesWorkflowStateMachinePortalScopeRecord:
    """Finite State Machine Engine record for PortalScope in Roles (ROL)."""
    portal_scope_id: str
    roles_wostma_stage: str = "INHERITED"
    member_count_wostma: float = 19.2
    rol_wostma_portal_tags: List[str] = field(default_factory=lambda: ["ROL", "wostma", "portal_scope"])
    rol_wostma_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_scope_score_wostma(self, weight: float = 1.82) -> float:
        """Evaluate wostma weighted member_count score for PortalScope."""
        rol_wostma_portal_raw = (self.member_count_wostma * weight) + 2.2
        rol_wostma_portal_clamped = max(17.0, min(184.0, rol_wostma_portal_raw))
        return round(rol_wostma_portal_clamped, 4)

    def validate_portal_scope_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PortalScope workflow_state_machine invariants and member_count bounds [17.0, 184.0]."""
        rol_wostma_portal_issues: List[str] = []
        if not self.portal_scope_id:
            rol_wostma_portal_issues.append("ROL-wostma-02: missing portal_scope_id")
        if self.member_count_wostma < 17.0 or self.member_count_wostma > 184.0:
            rol_wostma_portal_issues.append(f"ROL-wostma-02: member_count={self.member_count_wostma} outside [17.0, 184.0]")
        if self.roles_wostma_stage not in ROL_WORKFLOW_STATE_MACHINE_STATES:
            rol_wostma_portal_issues.append(f"ROL-wostma-02: invalid stage {self.roles_wostma_stage}")
        return len(rol_wostma_portal_issues) == 0, rol_wostma_portal_issues


class RolesWorkflowStateMachinePortalScopeProcessor:
    """Finite State Machine Engine processor for PortalScope within Roles (ROL)."""

    ROL_PORTAL_SCOPE_LIMIT = 184
    ROL_PORTAL_SCOPE_FACTOR = 1.82

    def __init__(self):
        self._rol_wostma_portal_registry: Dict[str, RolesWorkflowStateMachinePortalScopeRecord] = {}
        self._rol_wostma_portal_audit: List[str] = []

    def upsert_portal_scope_wostma(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesWorkflowStateMachinePortalScopeRecord:
        """Create or update PortalScope record with member_count in workflow_state_machine."""
        rol_wostma_portal_rec = RolesWorkflowStateMachinePortalScopeRecord(
            portal_scope_id=rec_id,
            roles_wostma_stage=stage,
            member_count_wostma=float(value),
        )
        self._rol_wostma_portal_registry[rec_id] = rol_wostma_portal_rec
        self._rol_wostma_portal_audit.append(f"ROL:wostma:PortalScope:{rec_id}={value:.2f}")
        return rol_wostma_portal_rec

    def quantiles_portal_scope_band(self, rol_wostma_portal_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PortalScope member_count."""
        if not rol_wostma_portal_values:
            return {"entity": "PortalScope", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rol_wostma_portal_sorted = sorted(round(v * self.ROL_PORTAL_SCOPE_FACTOR + 2.2, 4) for v in rol_wostma_portal_values)
        rol_wostma_portal_k = len(rol_wostma_portal_sorted) - 1
        rol_wostma_portal_p25 = rol_wostma_portal_sorted[int(0.25 * rol_wostma_portal_k)]
        rol_wostma_portal_p50 = rol_wostma_portal_sorted[int(0.50 * rol_wostma_portal_k)]
        rol_wostma_portal_p90 = rol_wostma_portal_sorted[int(0.90 * rol_wostma_portal_k)]
        return {
            "entity": "PortalScope",
            "metric": "member_count",
            "p25": rol_wostma_portal_p25,
            "p50": rol_wostma_portal_p50,
            "p90": rol_wostma_portal_p90,
        }

    def filter_portal_scope_above_wostma(self, min_member_count: float = 20.5) -> List[RolesWorkflowStateMachinePortalScopeRecord]:
        """Return PortalScope records in workflow_state_machine where member_count_wostma >= threshold."""
        return [r for r in self._rol_wostma_portal_registry.values() if r.member_count_wostma >= min_member_count]

    def export_portal_scope_snapshot_wostma(self) -> str:
        """Serialize PortalScope workflow_state_machine registry state as JSON snapshot."""
        rol_wostma_portal_rows = [
            {
                "id": r.portal_scope_id,
                "stage": r.roles_wostma_stage,
                "member_count": r.member_count_wostma,
                "score": r.compute_portal_scope_score_wostma(),
            }
            for r in self._rol_wostma_portal_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "workflow_state_machine", "entity": "PortalScope", "rows": rol_wostma_portal_rows}, indent=2)

@dataclass
class RolesWorkflowStateMachineInheritEdgeRecord:
    """Finite State Machine Engine record for InheritEdge in Roles (ROL)."""
    inherit_edge_id: str
    roles_wostma_stage: str = "ASSIGNED"
    perm_density_wostma: float = 3.4
    rol_wostma_inheri_tags: List[str] = field(default_factory=lambda: ["ROL", "wostma", "inherit_edge"])
    rol_wostma_inheri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inherit_edge_score_wostma(self, weight: float = 1.14) -> float:
        """Evaluate wostma weighted perm_density score for InheritEdge."""
        rol_wostma_inheri_raw = (self.perm_density_wostma * weight) + 0.4
        rol_wostma_inheri_clamped = max(3.0, min(63.0, rol_wostma_inheri_raw))
        return round(rol_wostma_inheri_clamped, 4)

    def validate_inherit_edge_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify InheritEdge workflow_state_machine invariants and perm_density bounds [3.0, 63.0]."""
        rol_wostma_inheri_issues: List[str] = []
        if not self.inherit_edge_id:
            rol_wostma_inheri_issues.append("ROL-wostma-03: missing inherit_edge_id")
        if self.perm_density_wostma < 3.0 or self.perm_density_wostma > 63.0:
            rol_wostma_inheri_issues.append(f"ROL-wostma-03: perm_density={self.perm_density_wostma} outside [3.0, 63.0]")
        if self.roles_wostma_stage not in ROL_WORKFLOW_STATE_MACHINE_STATES:
            rol_wostma_inheri_issues.append(f"ROL-wostma-03: invalid stage {self.roles_wostma_stage}")
        return len(rol_wostma_inheri_issues) == 0, rol_wostma_inheri_issues


class RolesWorkflowStateMachineInheritEdgeProcessor:
    """Finite State Machine Engine processor for InheritEdge within Roles (ROL)."""

    ROL_INHERIT_EDGE_LIMIT = 63
    ROL_INHERIT_EDGE_FACTOR = 1.14

    def __init__(self):
        self._rol_wostma_inheri_registry: Dict[str, RolesWorkflowStateMachineInheritEdgeRecord] = {}
        self._rol_wostma_inheri_audit: List[str] = []

    def upsert_inherit_edge_wostma(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> RolesWorkflowStateMachineInheritEdgeRecord:
        """Create or update InheritEdge record with perm_density in workflow_state_machine."""
        rol_wostma_inheri_rec = RolesWorkflowStateMachineInheritEdgeRecord(
            inherit_edge_id=rec_id,
            roles_wostma_stage=stage,
            perm_density_wostma=float(value),
        )
        self._rol_wostma_inheri_registry[rec_id] = rol_wostma_inheri_rec
        self._rol_wostma_inheri_audit.append(f"ROL:wostma:InheritEdge:{rec_id}={value:.2f}")
        return rol_wostma_inheri_rec

    def audit_inherit_edge_drift(self, rol_wostma_inheri_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InheritEdge threshold drift and integrity digest."""
        rol_wostma_inheri_breaches = [x for x in rol_wostma_inheri_obs if x < 3.0 or x > 63.0]
        rol_wostma_inheri_digest_src = f"ROL:wostma:InheritEdge:{len(rol_wostma_inheri_obs)}:{len(rol_wostma_inheri_breaches)}"
        rol_wostma_inheri_digest = hashlib.sha256(rol_wostma_inheri_digest_src.encode("utf-8")).hexdigest()[:16]
        rol_wostma_inheri_ratio = round(len(rol_wostma_inheri_breaches) / float(len(rol_wostma_inheri_obs)), 4) if rol_wostma_inheri_obs else 0.0
        return {
            "entity": "InheritEdge",
            "total": len(rol_wostma_inheri_obs),
            "breaches": len(rol_wostma_inheri_breaches),
            "breach_ratio": rol_wostma_inheri_ratio,
            "digest": rol_wostma_inheri_digest,
        }

    def filter_inherit_edge_above_wostma(self, min_perm_density: float = 10.0) -> List[RolesWorkflowStateMachineInheritEdgeRecord]:
        """Return InheritEdge records in workflow_state_machine where perm_density_wostma >= threshold."""
        return [r for r in self._rol_wostma_inheri_registry.values() if r.perm_density_wostma >= min_perm_density]

    def export_inherit_edge_snapshot_wostma(self) -> str:
        """Serialize InheritEdge workflow_state_machine registry state as JSON snapshot."""
        rol_wostma_inheri_rows = [
            {
                "id": r.inherit_edge_id,
                "stage": r.roles_wostma_stage,
                "perm_density": r.perm_density_wostma,
                "score": r.compute_inherit_edge_score_wostma(),
            }
            for r in self._rol_wostma_inheri_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "workflow_state_machine", "entity": "InheritEdge", "rows": rol_wostma_inheri_rows}, indent=2)

@dataclass
class RolesWorkflowStateMachineGuardPolicyRecord:
    """Finite State Machine Engine record for GuardPolicy in Roles (ROL)."""
    guard_policy_id: str
    roles_wostma_stage: str = "FROZEN"
    conflict_num_wostma: float = 17.3
    rol_wostma_guard__tags: List[str] = field(default_factory=lambda: ["ROL", "wostma", "guard_policy"])
    rol_wostma_guard__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_guard_policy_score_wostma(self, weight: float = 1.31) -> float:
        """Evaluate wostma weighted conflict_num score for GuardPolicy."""
        rol_wostma_guard__raw = (self.conflict_num_wostma * weight) + 3.3
        rol_wostma_guard__clamped = max(14.0, min(92.0, rol_wostma_guard__raw))
        return round(rol_wostma_guard__clamped, 4)

    def validate_guard_policy_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify GuardPolicy workflow_state_machine invariants and conflict_num bounds [14.0, 92.0]."""
        rol_wostma_guard__issues: List[str] = []
        if not self.guard_policy_id:
            rol_wostma_guard__issues.append("ROL-wostma-04: missing guard_policy_id")
        if self.conflict_num_wostma < 14.0 or self.conflict_num_wostma > 92.0:
            rol_wostma_guard__issues.append(f"ROL-wostma-04: conflict_num={self.conflict_num_wostma} outside [14.0, 92.0]")
        if self.roles_wostma_stage not in ROL_WORKFLOW_STATE_MACHINE_STATES:
            rol_wostma_guard__issues.append(f"ROL-wostma-04: invalid stage {self.roles_wostma_stage}")
        return len(rol_wostma_guard__issues) == 0, rol_wostma_guard__issues


class RolesWorkflowStateMachineGuardPolicyProcessor:
    """Finite State Machine Engine processor for GuardPolicy within Roles (ROL)."""

    ROL_GUARD_POLICY_LIMIT = 92
    ROL_GUARD_POLICY_FACTOR = 1.31

    def __init__(self):
        self._rol_wostma_guard__registry: Dict[str, RolesWorkflowStateMachineGuardPolicyRecord] = {}
        self._rol_wostma_guard__audit: List[str] = []

    def upsert_guard_policy_wostma(self, rec_id: str, value: float, stage: str = "FROZEN") -> RolesWorkflowStateMachineGuardPolicyRecord:
        """Create or update GuardPolicy record with conflict_num in workflow_state_machine."""
        rol_wostma_guard__rec = RolesWorkflowStateMachineGuardPolicyRecord(
            guard_policy_id=rec_id,
            roles_wostma_stage=stage,
            conflict_num_wostma=float(value),
        )
        self._rol_wostma_guard__registry[rec_id] = rol_wostma_guard__rec
        self._rol_wostma_guard__audit.append(f"ROL:wostma:GuardPolicy:{rec_id}={value:.2f}")
        return rol_wostma_guard__rec

    def entropy_guard_policy_buckets(self, rol_wostma_guard__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for GuardPolicy."""
        if not rol_wostma_guard__points:
            return {"entity": "GuardPolicy", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        rol_wostma_guard__lo, rol_wostma_guard__hi = min(rol_wostma_guard__points), max(rol_wostma_guard__points)
        rol_wostma_guard__span = (rol_wostma_guard__hi - rol_wostma_guard__lo) or 1.0
        rol_wostma_guard__hist = [0] * bins
        for rol_wostma_guard__p in rol_wostma_guard__points:
            rol_wostma_guard__bi = min(bins - 1, int(((rol_wostma_guard__p - rol_wostma_guard__lo) / rol_wostma_guard__span) * bins))
            rol_wostma_guard__hist[rol_wostma_guard__bi] += 1
        rol_wostma_guard__tot = float(len(rol_wostma_guard__points))
        rol_wostma_guard__ent = -sum((c / rol_wostma_guard__tot) * math.log2(c / rol_wostma_guard__tot) for c in rol_wostma_guard__hist if c > 0)
        return {
            "entity": "GuardPolicy",
            "bins": rol_wostma_guard__hist,
            "entropy": round(rol_wostma_guard__ent, 4),
        }

    def filter_guard_policy_above_wostma(self, min_conflict_num: float = 24.5) -> List[RolesWorkflowStateMachineGuardPolicyRecord]:
        """Return GuardPolicy records in workflow_state_machine where conflict_num_wostma >= threshold."""
        return [r for r in self._rol_wostma_guard__registry.values() if r.conflict_num_wostma >= min_conflict_num]

    def export_guard_policy_snapshot_wostma(self) -> str:
        """Serialize GuardPolicy workflow_state_machine registry state as JSON snapshot."""
        rol_wostma_guard__rows = [
            {
                "id": r.guard_policy_id,
                "stage": r.roles_wostma_stage,
                "conflict_num": r.conflict_num_wostma,
                "score": r.compute_guard_policy_score_wostma(),
            }
            for r in self._rol_wostma_guard__registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "workflow_state_machine", "entity": "GuardPolicy", "rows": rol_wostma_guard__rows}, indent=2)

@dataclass
class RolesWorkflowStateMachineAssignmentAuditRecord:
    """Finite State Machine Engine record for AssignmentAudit in Roles (ROL)."""
    assignment_audit_id: str
    roles_wostma_stage: str = "DEFINED"
    depth_hops_wostma: float = 26.5
    rol_wostma_assign_tags: List[str] = field(default_factory=lambda: ["ROL", "wostma", "assignment_audit"])
    rol_wostma_assign_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_assignment_audit_score_wostma(self, weight: float = 1.48) -> float:
        """Evaluate wostma weighted depth_hops score for AssignmentAudit."""
        rol_wostma_assign_raw = (self.depth_hops_wostma * weight) + 1.5
        rol_wostma_assign_clamped = max(25.0, min(121.0, rol_wostma_assign_raw))
        return round(rol_wostma_assign_clamped, 4)

    def validate_assignment_audit_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AssignmentAudit workflow_state_machine invariants and depth_hops bounds [25.0, 121.0]."""
        rol_wostma_assign_issues: List[str] = []
        if not self.assignment_audit_id:
            rol_wostma_assign_issues.append("ROL-wostma-05: missing assignment_audit_id")
        if self.depth_hops_wostma < 25.0 or self.depth_hops_wostma > 121.0:
            rol_wostma_assign_issues.append(f"ROL-wostma-05: depth_hops={self.depth_hops_wostma} outside [25.0, 121.0]")
        if self.roles_wostma_stage not in ROL_WORKFLOW_STATE_MACHINE_STATES:
            rol_wostma_assign_issues.append(f"ROL-wostma-05: invalid stage {self.roles_wostma_stage}")
        return len(rol_wostma_assign_issues) == 0, rol_wostma_assign_issues


class RolesWorkflowStateMachineAssignmentAuditProcessor:
    """Finite State Machine Engine processor for AssignmentAudit within Roles (ROL)."""

    ROL_ASSIGNMENT_AUDIT_LIMIT = 121
    ROL_ASSIGNMENT_AUDIT_FACTOR = 1.48

    def __init__(self):
        self._rol_wostma_assign_registry: Dict[str, RolesWorkflowStateMachineAssignmentAuditRecord] = {}
        self._rol_wostma_assign_audit: List[str] = []

    def upsert_assignment_audit_wostma(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesWorkflowStateMachineAssignmentAuditRecord:
        """Create or update AssignmentAudit record with depth_hops in workflow_state_machine."""
        rol_wostma_assign_rec = RolesWorkflowStateMachineAssignmentAuditRecord(
            assignment_audit_id=rec_id,
            roles_wostma_stage=stage,
            depth_hops_wostma=float(value),
        )
        self._rol_wostma_assign_registry[rec_id] = rol_wostma_assign_rec
        self._rol_wostma_assign_audit.append(f"ROL:wostma:AssignmentAudit:{rec_id}={value:.2f}")
        return rol_wostma_assign_rec

    def evaluate_assignment_audit_cohort(self, rol_wostma_assign_samples: List[float]) -> Dict[str, Any]:
        """Compute AssignmentAudit cohort dispersion and z-score outlier count."""
        if not rol_wostma_assign_samples:
            return {"entity": "AssignmentAudit", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        rol_wostma_assign_scaled = [round((v * self.ROL_ASSIGNMENT_AUDIT_FACTOR) + 1.5, 4) for v in rol_wostma_assign_samples]
        rol_wostma_assign_n = len(rol_wostma_assign_scaled)
        rol_wostma_assign_mean = sum(rol_wostma_assign_scaled) / float(rol_wostma_assign_n)
        rol_wostma_assign_var = sum((x - rol_wostma_assign_mean) ** 2 for x in rol_wostma_assign_scaled) / float(rol_wostma_assign_n)
        rol_wostma_assign_std = math.sqrt(rol_wostma_assign_var) or 1e-6
        rol_wostma_assign_outliers = sum(1 for x in rol_wostma_assign_scaled if abs(x - rol_wostma_assign_mean) > 2.0 * rol_wostma_assign_std)
        return {
            "entity": "AssignmentAudit",
            "metric": "depth_hops",
            "count": rol_wostma_assign_n,
            "mean": round(rol_wostma_assign_mean, 4),
            "std_dev": round(rol_wostma_assign_std, 4),
            "outliers": rol_wostma_assign_outliers,
        }

    def filter_assignment_audit_above_wostma(self, min_depth_hops: float = 39.0) -> List[RolesWorkflowStateMachineAssignmentAuditRecord]:
        """Return AssignmentAudit records in workflow_state_machine where depth_hops_wostma >= threshold."""
        return [r for r in self._rol_wostma_assign_registry.values() if r.depth_hops_wostma >= min_depth_hops]

    def export_assignment_audit_snapshot_wostma(self) -> str:
        """Serialize AssignmentAudit workflow_state_machine registry state as JSON snapshot."""
        rol_wostma_assign_rows = [
            {
                "id": r.assignment_audit_id,
                "stage": r.roles_wostma_stage,
                "depth_hops": r.depth_hops_wostma,
                "score": r.compute_assignment_audit_score_wostma(),
            }
            for r in self._rol_wostma_assign_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "workflow_state_machine", "entity": "AssignmentAudit", "rows": rol_wostma_assign_rows}, indent=2)

@dataclass
class RolesWorkflowStateMachineDefaultSetRecord:
    """Finite State Machine Engine record for DefaultSet in Roles (ROL)."""
    default_set_id: str
    roles_wostma_stage: str = "INHERITED"
    member_count_wostma: float = 15.4
    rol_wostma_defaul_tags: List[str] = field(default_factory=lambda: ["ROL", "wostma", "default_set"])
    rol_wostma_defaul_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_default_set_score_wostma(self, weight: float = 1.65) -> float:
        """Evaluate wostma weighted member_count score for DefaultSet."""
        rol_wostma_defaul_raw = (self.member_count_wostma * weight) + 4.4
        rol_wostma_defaul_clamped = max(11.0, min(150.0, rol_wostma_defaul_raw))
        return round(rol_wostma_defaul_clamped, 4)

    def validate_default_set_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DefaultSet workflow_state_machine invariants and member_count bounds [11.0, 150.0]."""
        rol_wostma_defaul_issues: List[str] = []
        if not self.default_set_id:
            rol_wostma_defaul_issues.append("ROL-wostma-06: missing default_set_id")
        if self.member_count_wostma < 11.0 or self.member_count_wostma > 150.0:
            rol_wostma_defaul_issues.append(f"ROL-wostma-06: member_count={self.member_count_wostma} outside [11.0, 150.0]")
        if self.roles_wostma_stage not in ROL_WORKFLOW_STATE_MACHINE_STATES:
            rol_wostma_defaul_issues.append(f"ROL-wostma-06: invalid stage {self.roles_wostma_stage}")
        return len(rol_wostma_defaul_issues) == 0, rol_wostma_defaul_issues


class RolesWorkflowStateMachineDefaultSetProcessor:
    """Finite State Machine Engine processor for DefaultSet within Roles (ROL)."""

    ROL_DEFAULT_SET_LIMIT = 150
    ROL_DEFAULT_SET_FACTOR = 1.65

    def __init__(self):
        self._rol_wostma_defaul_registry: Dict[str, RolesWorkflowStateMachineDefaultSetRecord] = {}
        self._rol_wostma_defaul_audit: List[str] = []

    def upsert_default_set_wostma(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesWorkflowStateMachineDefaultSetRecord:
        """Create or update DefaultSet record with member_count in workflow_state_machine."""
        rol_wostma_defaul_rec = RolesWorkflowStateMachineDefaultSetRecord(
            default_set_id=rec_id,
            roles_wostma_stage=stage,
            member_count_wostma=float(value),
        )
        self._rol_wostma_defaul_registry[rec_id] = rol_wostma_defaul_rec
        self._rol_wostma_defaul_audit.append(f"ROL:wostma:DefaultSet:{rec_id}={value:.2f}")
        return rol_wostma_defaul_rec

    def smooth_default_set_series(self, rol_wostma_defaul_series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over DefaultSet member_count time series."""
        if not rol_wostma_defaul_series:
            return {"entity": "DefaultSet", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        rol_wostma_defaul_ema = rol_wostma_defaul_series[0] * self.ROL_DEFAULT_SET_FACTOR
        rol_wostma_defaul_prev = rol_wostma_defaul_ema
        for rol_wostma_defaul_pt in rol_wostma_defaul_series[1:]:
            rol_wostma_defaul_prev = rol_wostma_defaul_ema
            rol_wostma_defaul_adj = (rol_wostma_defaul_pt * self.ROL_DEFAULT_SET_FACTOR) + 4.4
            rol_wostma_defaul_ema = (alpha * rol_wostma_defaul_adj) + ((1.0 - alpha) * rol_wostma_defaul_ema)
        return {
            "entity": "DefaultSet",
            "metric": "member_count",
            "ema": round(rol_wostma_defaul_ema, 4),
            "slope": round(rol_wostma_defaul_ema - rol_wostma_defaul_prev, 4),
        }

    def filter_default_set_above_wostma(self, min_member_count: float = 28.5) -> List[RolesWorkflowStateMachineDefaultSetRecord]:
        """Return DefaultSet records in workflow_state_machine where member_count_wostma >= threshold."""
        return [r for r in self._rol_wostma_defaul_registry.values() if r.member_count_wostma >= min_member_count]

    def export_default_set_snapshot_wostma(self) -> str:
        """Serialize DefaultSet workflow_state_machine registry state as JSON snapshot."""
        rol_wostma_defaul_rows = [
            {
                "id": r.default_set_id,
                "stage": r.roles_wostma_stage,
                "member_count": r.member_count_wostma,
                "score": r.compute_default_set_score_wostma(),
            }
            for r in self._rol_wostma_defaul_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "workflow_state_machine", "entity": "DefaultSet", "rows": rol_wostma_defaul_rows}, indent=2)
