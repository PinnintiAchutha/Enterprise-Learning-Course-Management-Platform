"""Enterprise LMS Roles: Alert & Notification Dispatcher.

Domain Code: ROL | Module: roles.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for RoleHierarchy, PortalScope, and InheritEdge.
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

ROL_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
ROL_NOTIFICATION_DISPATCHER_SEED = 412
ROL_NOTIFICATION_DISPATCHER_STATES = ('DEFINED', 'INHERITED', 'ASSIGNED', 'FROZEN')
ROL_NOTIFICATION_DISPATCHER_METRICS = ('depth_hops', 'member_count', 'perm_density', 'conflict_num')


@dataclass
class RolesNotificationDispatcherDescriptor:
    """Typed descriptor for Roles RoleHierarchy (ROL)."""
    roles_uid: str = field(default_factory=lambda: f"ROL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "RoleHierarchy"
    lifecycle_state: str = "DEFINED"
    depth_hops: float = 0.37
    member_count: float = 2.1
    perm_density: float = 62.0
    conflict_num: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["roles", "rol", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rol(self) -> str:
        """Generate deterministic SHA-256 signature for RoleHierarchy."""
        raw_str = f"{self.roles_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.depth_hops:.4f}|rol_notification_dispatcher_412"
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

class RolesNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Roles (ROL)."""

    def __init__(self, capacity: int = 112):
        self.capacity = capacity
        self._roles_notification_dispatcher_items: Dict[str, RolesNotificationDispatcherDescriptor] = {}
        self._roles_notification_dispatcher_events: List[str] = []

    def register_role_hierarchy_rol(self, item: RolesNotificationDispatcherDescriptor) -> RolesNotificationDispatcherDescriptor:
        """Register RoleHierarchy descriptor inside Roles notification_dispatcher."""
        uid = item.roles_uid
        self._roles_notification_dispatcher_items[uid] = item
        self._roles_notification_dispatcher_events.append(f"ROL:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_portal_scope_rol(self) -> Dict[str, Any]:
        """Summarize depth_hops and member_count across registered PortalScope records."""
        items = list(self._roles_notification_dispatcher_items.values())
        if not items:
            return {"domain": "roles", "archetype": "notification_dispatcher", "count": 0, "depth_hops_avg": 0.0}
        avg_m0 = sum(getattr(it, "depth_hops", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "member_count", 0.0) for it in items) / len(items)
        return {
            "domain": "roles",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "depth_hops_avg": round(avg_m0, 4),
            "member_count_avg": round(avg_m1, 4),
        }

@dataclass
class RolesNotificationDispatcherRoleHierarchyRecord:
    """Alert & Notification Dispatcher record for RoleHierarchy in Roles (ROL)."""
    role_hierarchy_id: str
    roles_nodi_stage: str = "DEFINED"
    depth_hops_nodi: float = 14.4
    rol_nodi_role_h_tags: List[str] = field(default_factory=lambda: ["ROL", "nodi", "role_hierarchy"])
    rol_nodi_role_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_hierarchy_score_nodi(self, weight: float = 1.72) -> float:
        """Evaluate nodi weighted depth_hops score for RoleHierarchy."""
        rol_nodi_role_h_raw = (self.depth_hops_nodi * weight) + 1.4
        rol_nodi_role_h_clamped = max(13.0, min(162.0, rol_nodi_role_h_raw))
        return round(rol_nodi_role_h_clamped, 4)

    def validate_role_hierarchy_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RoleHierarchy notification_dispatcher invariants and depth_hops bounds [13.0, 162.0]."""
        rol_nodi_role_h_issues: List[str] = []
        if not self.role_hierarchy_id:
            rol_nodi_role_h_issues.append("ROL-nodi-01: missing role_hierarchy_id")
        if self.depth_hops_nodi < 13.0 or self.depth_hops_nodi > 162.0:
            rol_nodi_role_h_issues.append(f"ROL-nodi-01: depth_hops={self.depth_hops_nodi} outside [13.0, 162.0]")
        if self.roles_nodi_stage not in ROL_NOTIFICATION_DISPATCHER_STATES:
            rol_nodi_role_h_issues.append(f"ROL-nodi-01: invalid stage {self.roles_nodi_stage}")
        return len(rol_nodi_role_h_issues) == 0, rol_nodi_role_h_issues


class RolesNotificationDispatcherRoleHierarchyProcessor:
    """Alert & Notification Dispatcher processor for RoleHierarchy within Roles (ROL)."""

    ROL_ROLE_HIERARCHY_LIMIT = 162
    ROL_ROLE_HIERARCHY_FACTOR = 1.72

    def __init__(self):
        self._rol_nodi_role_h_registry: Dict[str, RolesNotificationDispatcherRoleHierarchyRecord] = {}
        self._rol_nodi_role_h_audit: List[str] = []

    def upsert_role_hierarchy_nodi(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesNotificationDispatcherRoleHierarchyRecord:
        """Create or update RoleHierarchy record with depth_hops in notification_dispatcher."""
        rol_nodi_role_h_rec = RolesNotificationDispatcherRoleHierarchyRecord(
            role_hierarchy_id=rec_id,
            roles_nodi_stage=stage,
            depth_hops_nodi=float(value),
        )
        self._rol_nodi_role_h_registry[rec_id] = rol_nodi_role_h_rec
        self._rol_nodi_role_h_audit.append(f"ROL:nodi:RoleHierarchy:{rec_id}={value:.2f}")
        return rol_nodi_role_h_rec

    def quantiles_role_hierarchy_band(self, rol_nodi_role_h_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleHierarchy depth_hops."""
        if not rol_nodi_role_h_values:
            return {"entity": "RoleHierarchy", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rol_nodi_role_h_sorted = sorted(round(v * self.ROL_ROLE_HIERARCHY_FACTOR + 1.4, 4) for v in rol_nodi_role_h_values)
        rol_nodi_role_h_k = len(rol_nodi_role_h_sorted) - 1
        rol_nodi_role_h_p25 = rol_nodi_role_h_sorted[int(0.25 * rol_nodi_role_h_k)]
        rol_nodi_role_h_p50 = rol_nodi_role_h_sorted[int(0.50 * rol_nodi_role_h_k)]
        rol_nodi_role_h_p90 = rol_nodi_role_h_sorted[int(0.90 * rol_nodi_role_h_k)]
        return {
            "entity": "RoleHierarchy",
            "metric": "depth_hops",
            "p25": rol_nodi_role_h_p25,
            "p50": rol_nodi_role_h_p50,
            "p90": rol_nodi_role_h_p90,
        }

    def filter_role_hierarchy_above_nodi(self, min_depth_hops: float = 13.0) -> List[RolesNotificationDispatcherRoleHierarchyRecord]:
        """Return RoleHierarchy records in notification_dispatcher where depth_hops_nodi >= threshold."""
        return [r for r in self._rol_nodi_role_h_registry.values() if r.depth_hops_nodi >= min_depth_hops]

    def export_role_hierarchy_snapshot_nodi(self) -> str:
        """Serialize RoleHierarchy notification_dispatcher registry state as JSON snapshot."""
        rol_nodi_role_h_rows = [
            {
                "id": r.role_hierarchy_id,
                "stage": r.roles_nodi_stage,
                "depth_hops": r.depth_hops_nodi,
                "score": r.compute_role_hierarchy_score_nodi(),
            }
            for r in self._rol_nodi_role_h_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "notification_dispatcher", "entity": "RoleHierarchy", "rows": rol_nodi_role_h_rows}, indent=2)

@dataclass
class RolesNotificationDispatcherPortalScopeRecord:
    """Alert & Notification Dispatcher record for PortalScope in Roles (ROL)."""
    portal_scope_id: str
    roles_nodi_stage: str = "INHERITED"
    member_count_nodi: float = 24.3
    rol_nodi_portal_tags: List[str] = field(default_factory=lambda: ["ROL", "nodi", "portal_scope"])
    rol_nodi_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_scope_score_nodi(self, weight: float = 1.04) -> float:
        """Evaluate nodi weighted member_count score for PortalScope."""
        rol_nodi_portal_raw = (self.member_count_nodi * weight) + 0.3
        rol_nodi_portal_clamped = max(24.0, min(191.0, rol_nodi_portal_raw))
        return round(rol_nodi_portal_clamped, 4)

    def validate_portal_scope_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PortalScope notification_dispatcher invariants and member_count bounds [24.0, 191.0]."""
        rol_nodi_portal_issues: List[str] = []
        if not self.portal_scope_id:
            rol_nodi_portal_issues.append("ROL-nodi-02: missing portal_scope_id")
        if self.member_count_nodi < 24.0 or self.member_count_nodi > 191.0:
            rol_nodi_portal_issues.append(f"ROL-nodi-02: member_count={self.member_count_nodi} outside [24.0, 191.0]")
        if self.roles_nodi_stage not in ROL_NOTIFICATION_DISPATCHER_STATES:
            rol_nodi_portal_issues.append(f"ROL-nodi-02: invalid stage {self.roles_nodi_stage}")
        return len(rol_nodi_portal_issues) == 0, rol_nodi_portal_issues


class RolesNotificationDispatcherPortalScopeProcessor:
    """Alert & Notification Dispatcher processor for PortalScope within Roles (ROL)."""

    ROL_PORTAL_SCOPE_LIMIT = 191
    ROL_PORTAL_SCOPE_FACTOR = 1.04

    def __init__(self):
        self._rol_nodi_portal_registry: Dict[str, RolesNotificationDispatcherPortalScopeRecord] = {}
        self._rol_nodi_portal_audit: List[str] = []

    def upsert_portal_scope_nodi(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesNotificationDispatcherPortalScopeRecord:
        """Create or update PortalScope record with member_count in notification_dispatcher."""
        rol_nodi_portal_rec = RolesNotificationDispatcherPortalScopeRecord(
            portal_scope_id=rec_id,
            roles_nodi_stage=stage,
            member_count_nodi=float(value),
        )
        self._rol_nodi_portal_registry[rec_id] = rol_nodi_portal_rec
        self._rol_nodi_portal_audit.append(f"ROL:nodi:PortalScope:{rec_id}={value:.2f}")
        return rol_nodi_portal_rec

    def audit_portal_scope_drift(self, rol_nodi_portal_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PortalScope threshold drift and integrity digest."""
        rol_nodi_portal_breaches = [x for x in rol_nodi_portal_obs if x < 24.0 or x > 191.0]
        rol_nodi_portal_digest_src = f"ROL:nodi:PortalScope:{len(rol_nodi_portal_obs)}:{len(rol_nodi_portal_breaches)}"
        rol_nodi_portal_digest = hashlib.sha256(rol_nodi_portal_digest_src.encode("utf-8")).hexdigest()[:16]
        rol_nodi_portal_ratio = round(len(rol_nodi_portal_breaches) / float(len(rol_nodi_portal_obs)), 4) if rol_nodi_portal_obs else 0.0
        return {
            "entity": "PortalScope",
            "total": len(rol_nodi_portal_obs),
            "breaches": len(rol_nodi_portal_breaches),
            "breach_ratio": rol_nodi_portal_ratio,
            "digest": rol_nodi_portal_digest,
        }

    def filter_portal_scope_above_nodi(self, min_member_count: float = 27.5) -> List[RolesNotificationDispatcherPortalScopeRecord]:
        """Return PortalScope records in notification_dispatcher where member_count_nodi >= threshold."""
        return [r for r in self._rol_nodi_portal_registry.values() if r.member_count_nodi >= min_member_count]

    def export_portal_scope_snapshot_nodi(self) -> str:
        """Serialize PortalScope notification_dispatcher registry state as JSON snapshot."""
        rol_nodi_portal_rows = [
            {
                "id": r.portal_scope_id,
                "stage": r.roles_nodi_stage,
                "member_count": r.member_count_nodi,
                "score": r.compute_portal_scope_score_nodi(),
            }
            for r in self._rol_nodi_portal_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "notification_dispatcher", "entity": "PortalScope", "rows": rol_nodi_portal_rows}, indent=2)

@dataclass
class RolesNotificationDispatcherInheritEdgeRecord:
    """Alert & Notification Dispatcher record for InheritEdge in Roles (ROL)."""
    inherit_edge_id: str
    roles_nodi_stage: str = "ASSIGNED"
    perm_density_nodi: float = 13.9
    rol_nodi_inheri_tags: List[str] = field(default_factory=lambda: ["ROL", "nodi", "inherit_edge"])
    rol_nodi_inheri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inherit_edge_score_nodi(self, weight: float = 1.21) -> float:
        """Evaluate nodi weighted perm_density score for InheritEdge."""
        rol_nodi_inheri_raw = (self.perm_density_nodi * weight) + 3.9
        rol_nodi_inheri_clamped = max(10.0, min(70.0, rol_nodi_inheri_raw))
        return round(rol_nodi_inheri_clamped, 4)

    def validate_inherit_edge_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify InheritEdge notification_dispatcher invariants and perm_density bounds [10.0, 70.0]."""
        rol_nodi_inheri_issues: List[str] = []
        if not self.inherit_edge_id:
            rol_nodi_inheri_issues.append("ROL-nodi-03: missing inherit_edge_id")
        if self.perm_density_nodi < 10.0 or self.perm_density_nodi > 70.0:
            rol_nodi_inheri_issues.append(f"ROL-nodi-03: perm_density={self.perm_density_nodi} outside [10.0, 70.0]")
        if self.roles_nodi_stage not in ROL_NOTIFICATION_DISPATCHER_STATES:
            rol_nodi_inheri_issues.append(f"ROL-nodi-03: invalid stage {self.roles_nodi_stage}")
        return len(rol_nodi_inheri_issues) == 0, rol_nodi_inheri_issues


class RolesNotificationDispatcherInheritEdgeProcessor:
    """Alert & Notification Dispatcher processor for InheritEdge within Roles (ROL)."""

    ROL_INHERIT_EDGE_LIMIT = 70
    ROL_INHERIT_EDGE_FACTOR = 1.21

    def __init__(self):
        self._rol_nodi_inheri_registry: Dict[str, RolesNotificationDispatcherInheritEdgeRecord] = {}
        self._rol_nodi_inheri_audit: List[str] = []

    def upsert_inherit_edge_nodi(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> RolesNotificationDispatcherInheritEdgeRecord:
        """Create or update InheritEdge record with perm_density in notification_dispatcher."""
        rol_nodi_inheri_rec = RolesNotificationDispatcherInheritEdgeRecord(
            inherit_edge_id=rec_id,
            roles_nodi_stage=stage,
            perm_density_nodi=float(value),
        )
        self._rol_nodi_inheri_registry[rec_id] = rol_nodi_inheri_rec
        self._rol_nodi_inheri_audit.append(f"ROL:nodi:InheritEdge:{rec_id}={value:.2f}")
        return rol_nodi_inheri_rec

    def entropy_inherit_edge_buckets(self, rol_nodi_inheri_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for InheritEdge."""
        if not rol_nodi_inheri_points:
            return {"entity": "InheritEdge", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        rol_nodi_inheri_lo, rol_nodi_inheri_hi = min(rol_nodi_inheri_points), max(rol_nodi_inheri_points)
        rol_nodi_inheri_span = (rol_nodi_inheri_hi - rol_nodi_inheri_lo) or 1.0
        rol_nodi_inheri_hist = [0] * bins
        for rol_nodi_inheri_p in rol_nodi_inheri_points:
            rol_nodi_inheri_bi = min(bins - 1, int(((rol_nodi_inheri_p - rol_nodi_inheri_lo) / rol_nodi_inheri_span) * bins))
            rol_nodi_inheri_hist[rol_nodi_inheri_bi] += 1
        rol_nodi_inheri_tot = float(len(rol_nodi_inheri_points))
        rol_nodi_inheri_ent = -sum((c / rol_nodi_inheri_tot) * math.log2(c / rol_nodi_inheri_tot) for c in rol_nodi_inheri_hist if c > 0)
        return {
            "entity": "InheritEdge",
            "bins": rol_nodi_inheri_hist,
            "entropy": round(rol_nodi_inheri_ent, 4),
        }

    def filter_inherit_edge_above_nodi(self, min_perm_density: float = 17.0) -> List[RolesNotificationDispatcherInheritEdgeRecord]:
        """Return InheritEdge records in notification_dispatcher where perm_density_nodi >= threshold."""
        return [r for r in self._rol_nodi_inheri_registry.values() if r.perm_density_nodi >= min_perm_density]

    def export_inherit_edge_snapshot_nodi(self) -> str:
        """Serialize InheritEdge notification_dispatcher registry state as JSON snapshot."""
        rol_nodi_inheri_rows = [
            {
                "id": r.inherit_edge_id,
                "stage": r.roles_nodi_stage,
                "perm_density": r.perm_density_nodi,
                "score": r.compute_inherit_edge_score_nodi(),
            }
            for r in self._rol_nodi_inheri_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "notification_dispatcher", "entity": "InheritEdge", "rows": rol_nodi_inheri_rows}, indent=2)

@dataclass
class RolesNotificationDispatcherGuardPolicyRecord:
    """Alert & Notification Dispatcher record for GuardPolicy in Roles (ROL)."""
    guard_policy_id: str
    roles_nodi_stage: str = "FROZEN"
    conflict_num_nodi: float = 23.8
    rol_nodi_guard__tags: List[str] = field(default_factory=lambda: ["ROL", "nodi", "guard_policy"])
    rol_nodi_guard__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_guard_policy_score_nodi(self, weight: float = 1.38) -> float:
        """Evaluate nodi weighted conflict_num score for GuardPolicy."""
        rol_nodi_guard__raw = (self.conflict_num_nodi * weight) + 2.8
        rol_nodi_guard__clamped = max(21.0, min(99.0, rol_nodi_guard__raw))
        return round(rol_nodi_guard__clamped, 4)

    def validate_guard_policy_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify GuardPolicy notification_dispatcher invariants and conflict_num bounds [21.0, 99.0]."""
        rol_nodi_guard__issues: List[str] = []
        if not self.guard_policy_id:
            rol_nodi_guard__issues.append("ROL-nodi-04: missing guard_policy_id")
        if self.conflict_num_nodi < 21.0 or self.conflict_num_nodi > 99.0:
            rol_nodi_guard__issues.append(f"ROL-nodi-04: conflict_num={self.conflict_num_nodi} outside [21.0, 99.0]")
        if self.roles_nodi_stage not in ROL_NOTIFICATION_DISPATCHER_STATES:
            rol_nodi_guard__issues.append(f"ROL-nodi-04: invalid stage {self.roles_nodi_stage}")
        return len(rol_nodi_guard__issues) == 0, rol_nodi_guard__issues


class RolesNotificationDispatcherGuardPolicyProcessor:
    """Alert & Notification Dispatcher processor for GuardPolicy within Roles (ROL)."""

    ROL_GUARD_POLICY_LIMIT = 99
    ROL_GUARD_POLICY_FACTOR = 1.38

    def __init__(self):
        self._rol_nodi_guard__registry: Dict[str, RolesNotificationDispatcherGuardPolicyRecord] = {}
        self._rol_nodi_guard__audit: List[str] = []

    def upsert_guard_policy_nodi(self, rec_id: str, value: float, stage: str = "FROZEN") -> RolesNotificationDispatcherGuardPolicyRecord:
        """Create or update GuardPolicy record with conflict_num in notification_dispatcher."""
        rol_nodi_guard__rec = RolesNotificationDispatcherGuardPolicyRecord(
            guard_policy_id=rec_id,
            roles_nodi_stage=stage,
            conflict_num_nodi=float(value),
        )
        self._rol_nodi_guard__registry[rec_id] = rol_nodi_guard__rec
        self._rol_nodi_guard__audit.append(f"ROL:nodi:GuardPolicy:{rec_id}={value:.2f}")
        return rol_nodi_guard__rec

    def evaluate_guard_policy_cohort(self, rol_nodi_guard__samples: List[float]) -> Dict[str, Any]:
        """Compute GuardPolicy cohort dispersion and z-score outlier count."""
        if not rol_nodi_guard__samples:
            return {"entity": "GuardPolicy", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        rol_nodi_guard__scaled = [round((v * self.ROL_GUARD_POLICY_FACTOR) + 2.8, 4) for v in rol_nodi_guard__samples]
        rol_nodi_guard__n = len(rol_nodi_guard__scaled)
        rol_nodi_guard__mean = sum(rol_nodi_guard__scaled) / float(rol_nodi_guard__n)
        rol_nodi_guard__var = sum((x - rol_nodi_guard__mean) ** 2 for x in rol_nodi_guard__scaled) / float(rol_nodi_guard__n)
        rol_nodi_guard__std = math.sqrt(rol_nodi_guard__var) or 1e-6
        rol_nodi_guard__outliers = sum(1 for x in rol_nodi_guard__scaled if abs(x - rol_nodi_guard__mean) > 2.0 * rol_nodi_guard__std)
        return {
            "entity": "GuardPolicy",
            "metric": "conflict_num",
            "count": rol_nodi_guard__n,
            "mean": round(rol_nodi_guard__mean, 4),
            "std_dev": round(rol_nodi_guard__std, 4),
            "outliers": rol_nodi_guard__outliers,
        }

    def filter_guard_policy_above_nodi(self, min_conflict_num: float = 31.5) -> List[RolesNotificationDispatcherGuardPolicyRecord]:
        """Return GuardPolicy records in notification_dispatcher where conflict_num_nodi >= threshold."""
        return [r for r in self._rol_nodi_guard__registry.values() if r.conflict_num_nodi >= min_conflict_num]

    def export_guard_policy_snapshot_nodi(self) -> str:
        """Serialize GuardPolicy notification_dispatcher registry state as JSON snapshot."""
        rol_nodi_guard__rows = [
            {
                "id": r.guard_policy_id,
                "stage": r.roles_nodi_stage,
                "conflict_num": r.conflict_num_nodi,
                "score": r.compute_guard_policy_score_nodi(),
            }
            for r in self._rol_nodi_guard__registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "notification_dispatcher", "entity": "GuardPolicy", "rows": rol_nodi_guard__rows}, indent=2)

@dataclass
class RolesNotificationDispatcherAssignmentAuditRecord:
    """Alert & Notification Dispatcher record for AssignmentAudit in Roles (ROL)."""
    assignment_audit_id: str
    roles_nodi_stage: str = "DEFINED"
    depth_hops_nodi: float = 8.7
    rol_nodi_assign_tags: List[str] = field(default_factory=lambda: ["ROL", "nodi", "assignment_audit"])
    rol_nodi_assign_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_assignment_audit_score_nodi(self, weight: float = 1.55) -> float:
        """Evaluate nodi weighted depth_hops score for AssignmentAudit."""
        rol_nodi_assign_raw = (self.depth_hops_nodi * weight) + 1.7
        rol_nodi_assign_clamped = max(7.0, min(128.0, rol_nodi_assign_raw))
        return round(rol_nodi_assign_clamped, 4)

    def validate_assignment_audit_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AssignmentAudit notification_dispatcher invariants and depth_hops bounds [7.0, 128.0]."""
        rol_nodi_assign_issues: List[str] = []
        if not self.assignment_audit_id:
            rol_nodi_assign_issues.append("ROL-nodi-05: missing assignment_audit_id")
        if self.depth_hops_nodi < 7.0 or self.depth_hops_nodi > 128.0:
            rol_nodi_assign_issues.append(f"ROL-nodi-05: depth_hops={self.depth_hops_nodi} outside [7.0, 128.0]")
        if self.roles_nodi_stage not in ROL_NOTIFICATION_DISPATCHER_STATES:
            rol_nodi_assign_issues.append(f"ROL-nodi-05: invalid stage {self.roles_nodi_stage}")
        return len(rol_nodi_assign_issues) == 0, rol_nodi_assign_issues


class RolesNotificationDispatcherAssignmentAuditProcessor:
    """Alert & Notification Dispatcher processor for AssignmentAudit within Roles (ROL)."""

    ROL_ASSIGNMENT_AUDIT_LIMIT = 128
    ROL_ASSIGNMENT_AUDIT_FACTOR = 1.55

    def __init__(self):
        self._rol_nodi_assign_registry: Dict[str, RolesNotificationDispatcherAssignmentAuditRecord] = {}
        self._rol_nodi_assign_audit: List[str] = []

    def upsert_assignment_audit_nodi(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesNotificationDispatcherAssignmentAuditRecord:
        """Create or update AssignmentAudit record with depth_hops in notification_dispatcher."""
        rol_nodi_assign_rec = RolesNotificationDispatcherAssignmentAuditRecord(
            assignment_audit_id=rec_id,
            roles_nodi_stage=stage,
            depth_hops_nodi=float(value),
        )
        self._rol_nodi_assign_registry[rec_id] = rol_nodi_assign_rec
        self._rol_nodi_assign_audit.append(f"ROL:nodi:AssignmentAudit:{rec_id}={value:.2f}")
        return rol_nodi_assign_rec

    def smooth_assignment_audit_series(self, rol_nodi_assign_series: List[float], alpha: float = 0.71) -> Dict[str, Any]:
        """Apply exponential smoothing over AssignmentAudit depth_hops time series."""
        if not rol_nodi_assign_series:
            return {"entity": "AssignmentAudit", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        rol_nodi_assign_ema = rol_nodi_assign_series[0] * self.ROL_ASSIGNMENT_AUDIT_FACTOR
        rol_nodi_assign_prev = rol_nodi_assign_ema
        for rol_nodi_assign_pt in rol_nodi_assign_series[1:]:
            rol_nodi_assign_prev = rol_nodi_assign_ema
            rol_nodi_assign_adj = (rol_nodi_assign_pt * self.ROL_ASSIGNMENT_AUDIT_FACTOR) + 1.7
            rol_nodi_assign_ema = (alpha * rol_nodi_assign_adj) + ((1.0 - alpha) * rol_nodi_assign_ema)
        return {
            "entity": "AssignmentAudit",
            "metric": "depth_hops",
            "ema": round(rol_nodi_assign_ema, 4),
            "slope": round(rol_nodi_assign_ema - rol_nodi_assign_prev, 4),
        }

    def filter_assignment_audit_above_nodi(self, min_depth_hops: float = 21.0) -> List[RolesNotificationDispatcherAssignmentAuditRecord]:
        """Return AssignmentAudit records in notification_dispatcher where depth_hops_nodi >= threshold."""
        return [r for r in self._rol_nodi_assign_registry.values() if r.depth_hops_nodi >= min_depth_hops]

    def export_assignment_audit_snapshot_nodi(self) -> str:
        """Serialize AssignmentAudit notification_dispatcher registry state as JSON snapshot."""
        rol_nodi_assign_rows = [
            {
                "id": r.assignment_audit_id,
                "stage": r.roles_nodi_stage,
                "depth_hops": r.depth_hops_nodi,
                "score": r.compute_assignment_audit_score_nodi(),
            }
            for r in self._rol_nodi_assign_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "notification_dispatcher", "entity": "AssignmentAudit", "rows": rol_nodi_assign_rows}, indent=2)

@dataclass
class RolesNotificationDispatcherDefaultSetRecord:
    """Alert & Notification Dispatcher record for DefaultSet in Roles (ROL)."""
    default_set_id: str
    roles_nodi_stage: str = "INHERITED"
    member_count_nodi: float = 18.6
    rol_nodi_defaul_tags: List[str] = field(default_factory=lambda: ["ROL", "nodi", "default_set"])
    rol_nodi_defaul_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_default_set_score_nodi(self, weight: float = 1.72) -> float:
        """Evaluate nodi weighted member_count score for DefaultSet."""
        rol_nodi_defaul_raw = (self.member_count_nodi * weight) + 0.6
        rol_nodi_defaul_clamped = max(18.0, min(157.0, rol_nodi_defaul_raw))
        return round(rol_nodi_defaul_clamped, 4)

    def validate_default_set_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DefaultSet notification_dispatcher invariants and member_count bounds [18.0, 157.0]."""
        rol_nodi_defaul_issues: List[str] = []
        if not self.default_set_id:
            rol_nodi_defaul_issues.append("ROL-nodi-06: missing default_set_id")
        if self.member_count_nodi < 18.0 or self.member_count_nodi > 157.0:
            rol_nodi_defaul_issues.append(f"ROL-nodi-06: member_count={self.member_count_nodi} outside [18.0, 157.0]")
        if self.roles_nodi_stage not in ROL_NOTIFICATION_DISPATCHER_STATES:
            rol_nodi_defaul_issues.append(f"ROL-nodi-06: invalid stage {self.roles_nodi_stage}")
        return len(rol_nodi_defaul_issues) == 0, rol_nodi_defaul_issues


class RolesNotificationDispatcherDefaultSetProcessor:
    """Alert & Notification Dispatcher processor for DefaultSet within Roles (ROL)."""

    ROL_DEFAULT_SET_LIMIT = 157
    ROL_DEFAULT_SET_FACTOR = 1.72

    def __init__(self):
        self._rol_nodi_defaul_registry: Dict[str, RolesNotificationDispatcherDefaultSetRecord] = {}
        self._rol_nodi_defaul_audit: List[str] = []

    def upsert_default_set_nodi(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesNotificationDispatcherDefaultSetRecord:
        """Create or update DefaultSet record with member_count in notification_dispatcher."""
        rol_nodi_defaul_rec = RolesNotificationDispatcherDefaultSetRecord(
            default_set_id=rec_id,
            roles_nodi_stage=stage,
            member_count_nodi=float(value),
        )
        self._rol_nodi_defaul_registry[rec_id] = rol_nodi_defaul_rec
        self._rol_nodi_defaul_audit.append(f"ROL:nodi:DefaultSet:{rec_id}={value:.2f}")
        return rol_nodi_defaul_rec

    def quantiles_default_set_band(self, rol_nodi_defaul_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DefaultSet member_count."""
        if not rol_nodi_defaul_values:
            return {"entity": "DefaultSet", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rol_nodi_defaul_sorted = sorted(round(v * self.ROL_DEFAULT_SET_FACTOR + 0.6, 4) for v in rol_nodi_defaul_values)
        rol_nodi_defaul_k = len(rol_nodi_defaul_sorted) - 1
        rol_nodi_defaul_p25 = rol_nodi_defaul_sorted[int(0.25 * rol_nodi_defaul_k)]
        rol_nodi_defaul_p50 = rol_nodi_defaul_sorted[int(0.50 * rol_nodi_defaul_k)]
        rol_nodi_defaul_p90 = rol_nodi_defaul_sorted[int(0.90 * rol_nodi_defaul_k)]
        return {
            "entity": "DefaultSet",
            "metric": "member_count",
            "p25": rol_nodi_defaul_p25,
            "p50": rol_nodi_defaul_p50,
            "p90": rol_nodi_defaul_p90,
        }

    def filter_default_set_above_nodi(self, min_member_count: float = 35.5) -> List[RolesNotificationDispatcherDefaultSetRecord]:
        """Return DefaultSet records in notification_dispatcher where member_count_nodi >= threshold."""
        return [r for r in self._rol_nodi_defaul_registry.values() if r.member_count_nodi >= min_member_count]

    def export_default_set_snapshot_nodi(self) -> str:
        """Serialize DefaultSet notification_dispatcher registry state as JSON snapshot."""
        rol_nodi_defaul_rows = [
            {
                "id": r.default_set_id,
                "stage": r.roles_nodi_stage,
                "member_count": r.member_count_nodi,
                "score": r.compute_default_set_score_nodi(),
            }
            for r in self._rol_nodi_defaul_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "notification_dispatcher", "entity": "DefaultSet", "rows": rol_nodi_defaul_rows}, indent=2)
