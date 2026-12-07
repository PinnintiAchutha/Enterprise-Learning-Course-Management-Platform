"""Enterprise LMS Roles: Analytical Report Aggregator.

Domain Code: ROL | Module: roles.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for RoleHierarchy, PortalScope, and InheritEdge.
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

ROL_REPORT_AGGREGATOR_VERSION = "2.6.5"
ROL_REPORT_AGGREGATOR_SEED = 335
ROL_REPORT_AGGREGATOR_STATES = ('DEFINED', 'INHERITED', 'ASSIGNED', 'FROZEN')
ROL_REPORT_AGGREGATOR_METRICS = ('depth_hops', 'member_count', 'perm_density', 'conflict_num')


@dataclass
class RolesReportAggregatorDescriptor:
    """Typed descriptor for Roles RoleHierarchy (ROL)."""
    roles_uid: str = field(default_factory=lambda: f"ROL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "RoleHierarchy"
    lifecycle_state: str = "DEFINED"
    depth_hops: float = 0.6
    member_count: float = 1.25
    perm_density: float = 75.0
    conflict_num: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["roles", "rol", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rol(self) -> str:
        """Generate deterministic SHA-256 signature for RoleHierarchy."""
        raw_str = f"{self.roles_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.depth_hops:.4f}|rol_report_aggregator_335"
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

class RolesReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Roles (ROL)."""

    def __init__(self, capacity: int = 435):
        self.capacity = capacity
        self._roles_report_aggregator_items: Dict[str, RolesReportAggregatorDescriptor] = {}
        self._roles_report_aggregator_events: List[str] = []

    def register_role_hierarchy_rol(self, item: RolesReportAggregatorDescriptor) -> RolesReportAggregatorDescriptor:
        """Register RoleHierarchy descriptor inside Roles report_aggregator."""
        uid = item.roles_uid
        self._roles_report_aggregator_items[uid] = item
        self._roles_report_aggregator_events.append(f"ROL:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_portal_scope_rol(self) -> Dict[str, Any]:
        """Summarize depth_hops and member_count across registered PortalScope records."""
        items = list(self._roles_report_aggregator_items.values())
        if not items:
            return {"domain": "roles", "archetype": "report_aggregator", "count": 0, "depth_hops_avg": 0.0}
        avg_m0 = sum(getattr(it, "depth_hops", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "member_count", 0.0) for it in items) / len(items)
        return {
            "domain": "roles",
            "archetype": "report_aggregator",
            "count": len(items),
            "depth_hops_avg": round(avg_m0, 4),
            "member_count_avg": round(avg_m1, 4),
        }

@dataclass
class RolesReportAggregatorRoleHierarchyRecord:
    """Analytical Report Aggregator record for RoleHierarchy in Roles (ROL)."""
    role_hierarchy_id: str
    roles_reag_stage: str = "DEFINED"
    depth_hops_reag: float = 12.8
    rol_reag_role_h_tags: List[str] = field(default_factory=lambda: ["ROL", "reag", "role_hierarchy"])
    rol_reag_role_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_hierarchy_score_reag(self, weight: float = 1.8) -> float:
        """Evaluate reag weighted depth_hops score for RoleHierarchy."""
        rol_reag_role_h_raw = (self.depth_hops_reag * weight) + 1.8
        rol_reag_role_h_clamped = max(11.0, min(85.0, rol_reag_role_h_raw))
        return round(rol_reag_role_h_clamped, 4)

    def validate_role_hierarchy_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RoleHierarchy report_aggregator invariants and depth_hops bounds [11.0, 85.0]."""
        rol_reag_role_h_issues: List[str] = []
        if not self.role_hierarchy_id:
            rol_reag_role_h_issues.append("ROL-reag-01: missing role_hierarchy_id")
        if self.depth_hops_reag < 11.0 or self.depth_hops_reag > 85.0:
            rol_reag_role_h_issues.append(f"ROL-reag-01: depth_hops={self.depth_hops_reag} outside [11.0, 85.0]")
        if self.roles_reag_stage not in ROL_REPORT_AGGREGATOR_STATES:
            rol_reag_role_h_issues.append(f"ROL-reag-01: invalid stage {self.roles_reag_stage}")
        return len(rol_reag_role_h_issues) == 0, rol_reag_role_h_issues


class RolesReportAggregatorRoleHierarchyProcessor:
    """Analytical Report Aggregator processor for RoleHierarchy within Roles (ROL)."""

    ROL_ROLE_HIERARCHY_LIMIT = 85
    ROL_ROLE_HIERARCHY_FACTOR = 1.8

    def __init__(self):
        self._rol_reag_role_h_registry: Dict[str, RolesReportAggregatorRoleHierarchyRecord] = {}
        self._rol_reag_role_h_audit: List[str] = []

    def upsert_role_hierarchy_reag(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesReportAggregatorRoleHierarchyRecord:
        """Create or update RoleHierarchy record with depth_hops in report_aggregator."""
        rol_reag_role_h_rec = RolesReportAggregatorRoleHierarchyRecord(
            role_hierarchy_id=rec_id,
            roles_reag_stage=stage,
            depth_hops_reag=float(value),
        )
        self._rol_reag_role_h_registry[rec_id] = rol_reag_role_h_rec
        self._rol_reag_role_h_audit.append(f"ROL:reag:RoleHierarchy:{rec_id}={value:.2f}")
        return rol_reag_role_h_rec

    def smooth_role_hierarchy_series(self, rol_reag_role_h_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over RoleHierarchy depth_hops time series."""
        if not rol_reag_role_h_series:
            return {"entity": "RoleHierarchy", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        rol_reag_role_h_ema = rol_reag_role_h_series[0] * self.ROL_ROLE_HIERARCHY_FACTOR
        rol_reag_role_h_prev = rol_reag_role_h_ema
        for rol_reag_role_h_pt in rol_reag_role_h_series[1:]:
            rol_reag_role_h_prev = rol_reag_role_h_ema
            rol_reag_role_h_adj = (rol_reag_role_h_pt * self.ROL_ROLE_HIERARCHY_FACTOR) + 1.8
            rol_reag_role_h_ema = (alpha * rol_reag_role_h_adj) + ((1.0 - alpha) * rol_reag_role_h_ema)
        return {
            "entity": "RoleHierarchy",
            "metric": "depth_hops",
            "ema": round(rol_reag_role_h_ema, 4),
            "slope": round(rol_reag_role_h_ema - rol_reag_role_h_prev, 4),
        }

    def filter_role_hierarchy_above_reag(self, min_depth_hops: float = 11.0) -> List[RolesReportAggregatorRoleHierarchyRecord]:
        """Return RoleHierarchy records in report_aggregator where depth_hops_reag >= threshold."""
        return [r for r in self._rol_reag_role_h_registry.values() if r.depth_hops_reag >= min_depth_hops]

    def export_role_hierarchy_snapshot_reag(self) -> str:
        """Serialize RoleHierarchy report_aggregator registry state as JSON snapshot."""
        rol_reag_role_h_rows = [
            {
                "id": r.role_hierarchy_id,
                "stage": r.roles_reag_stage,
                "depth_hops": r.depth_hops_reag,
                "score": r.compute_role_hierarchy_score_reag(),
            }
            for r in self._rol_reag_role_h_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "report_aggregator", "entity": "RoleHierarchy", "rows": rol_reag_role_h_rows}, indent=2)

@dataclass
class RolesReportAggregatorPortalScopeRecord:
    """Analytical Report Aggregator record for PortalScope in Roles (ROL)."""
    portal_scope_id: str
    roles_reag_stage: str = "INHERITED"
    member_count_reag: float = 24.4
    rol_reag_portal_tags: List[str] = field(default_factory=lambda: ["ROL", "reag", "portal_scope"])
    rol_reag_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_scope_score_reag(self, weight: float = 1.12) -> float:
        """Evaluate reag weighted member_count score for PortalScope."""
        rol_reag_portal_raw = (self.member_count_reag * weight) + 2.4
        rol_reag_portal_clamped = max(22.0, min(114.0, rol_reag_portal_raw))
        return round(rol_reag_portal_clamped, 4)

    def validate_portal_scope_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PortalScope report_aggregator invariants and member_count bounds [22.0, 114.0]."""
        rol_reag_portal_issues: List[str] = []
        if not self.portal_scope_id:
            rol_reag_portal_issues.append("ROL-reag-02: missing portal_scope_id")
        if self.member_count_reag < 22.0 or self.member_count_reag > 114.0:
            rol_reag_portal_issues.append(f"ROL-reag-02: member_count={self.member_count_reag} outside [22.0, 114.0]")
        if self.roles_reag_stage not in ROL_REPORT_AGGREGATOR_STATES:
            rol_reag_portal_issues.append(f"ROL-reag-02: invalid stage {self.roles_reag_stage}")
        return len(rol_reag_portal_issues) == 0, rol_reag_portal_issues


class RolesReportAggregatorPortalScopeProcessor:
    """Analytical Report Aggregator processor for PortalScope within Roles (ROL)."""

    ROL_PORTAL_SCOPE_LIMIT = 114
    ROL_PORTAL_SCOPE_FACTOR = 1.12

    def __init__(self):
        self._rol_reag_portal_registry: Dict[str, RolesReportAggregatorPortalScopeRecord] = {}
        self._rol_reag_portal_audit: List[str] = []

    def upsert_portal_scope_reag(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesReportAggregatorPortalScopeRecord:
        """Create or update PortalScope record with member_count in report_aggregator."""
        rol_reag_portal_rec = RolesReportAggregatorPortalScopeRecord(
            portal_scope_id=rec_id,
            roles_reag_stage=stage,
            member_count_reag=float(value),
        )
        self._rol_reag_portal_registry[rec_id] = rol_reag_portal_rec
        self._rol_reag_portal_audit.append(f"ROL:reag:PortalScope:{rec_id}={value:.2f}")
        return rol_reag_portal_rec

    def quantiles_portal_scope_band(self, rol_reag_portal_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PortalScope member_count."""
        if not rol_reag_portal_values:
            return {"entity": "PortalScope", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rol_reag_portal_sorted = sorted(round(v * self.ROL_PORTAL_SCOPE_FACTOR + 2.4, 4) for v in rol_reag_portal_values)
        rol_reag_portal_k = len(rol_reag_portal_sorted) - 1
        rol_reag_portal_p25 = rol_reag_portal_sorted[int(0.25 * rol_reag_portal_k)]
        rol_reag_portal_p50 = rol_reag_portal_sorted[int(0.50 * rol_reag_portal_k)]
        rol_reag_portal_p90 = rol_reag_portal_sorted[int(0.90 * rol_reag_portal_k)]
        return {
            "entity": "PortalScope",
            "metric": "member_count",
            "p25": rol_reag_portal_p25,
            "p50": rol_reag_portal_p50,
            "p90": rol_reag_portal_p90,
        }

    def filter_portal_scope_above_reag(self, min_member_count: float = 25.5) -> List[RolesReportAggregatorPortalScopeRecord]:
        """Return PortalScope records in report_aggregator where member_count_reag >= threshold."""
        return [r for r in self._rol_reag_portal_registry.values() if r.member_count_reag >= min_member_count]

    def export_portal_scope_snapshot_reag(self) -> str:
        """Serialize PortalScope report_aggregator registry state as JSON snapshot."""
        rol_reag_portal_rows = [
            {
                "id": r.portal_scope_id,
                "stage": r.roles_reag_stage,
                "member_count": r.member_count_reag,
                "score": r.compute_portal_scope_score_reag(),
            }
            for r in self._rol_reag_portal_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "report_aggregator", "entity": "PortalScope", "rows": rol_reag_portal_rows}, indent=2)

@dataclass
class RolesReportAggregatorInheritEdgeRecord:
    """Analytical Report Aggregator record for InheritEdge in Roles (ROL)."""
    inherit_edge_id: str
    roles_reag_stage: str = "ASSIGNED"
    perm_density_reag: float = 11.0
    rol_reag_inheri_tags: List[str] = field(default_factory=lambda: ["ROL", "reag", "inherit_edge"])
    rol_reag_inheri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inherit_edge_score_reag(self, weight: float = 1.29) -> float:
        """Evaluate reag weighted perm_density score for InheritEdge."""
        rol_reag_inheri_raw = (self.perm_density_reag * weight) + 3.0
        rol_reag_inheri_clamped = max(8.0, min(143.0, rol_reag_inheri_raw))
        return round(rol_reag_inheri_clamped, 4)

    def validate_inherit_edge_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify InheritEdge report_aggregator invariants and perm_density bounds [8.0, 143.0]."""
        rol_reag_inheri_issues: List[str] = []
        if not self.inherit_edge_id:
            rol_reag_inheri_issues.append("ROL-reag-03: missing inherit_edge_id")
        if self.perm_density_reag < 8.0 or self.perm_density_reag > 143.0:
            rol_reag_inheri_issues.append(f"ROL-reag-03: perm_density={self.perm_density_reag} outside [8.0, 143.0]")
        if self.roles_reag_stage not in ROL_REPORT_AGGREGATOR_STATES:
            rol_reag_inheri_issues.append(f"ROL-reag-03: invalid stage {self.roles_reag_stage}")
        return len(rol_reag_inheri_issues) == 0, rol_reag_inheri_issues


class RolesReportAggregatorInheritEdgeProcessor:
    """Analytical Report Aggregator processor for InheritEdge within Roles (ROL)."""

    ROL_INHERIT_EDGE_LIMIT = 143
    ROL_INHERIT_EDGE_FACTOR = 1.29

    def __init__(self):
        self._rol_reag_inheri_registry: Dict[str, RolesReportAggregatorInheritEdgeRecord] = {}
        self._rol_reag_inheri_audit: List[str] = []

    def upsert_inherit_edge_reag(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> RolesReportAggregatorInheritEdgeRecord:
        """Create or update InheritEdge record with perm_density in report_aggregator."""
        rol_reag_inheri_rec = RolesReportAggregatorInheritEdgeRecord(
            inherit_edge_id=rec_id,
            roles_reag_stage=stage,
            perm_density_reag=float(value),
        )
        self._rol_reag_inheri_registry[rec_id] = rol_reag_inheri_rec
        self._rol_reag_inheri_audit.append(f"ROL:reag:InheritEdge:{rec_id}={value:.2f}")
        return rol_reag_inheri_rec

    def audit_inherit_edge_drift(self, rol_reag_inheri_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InheritEdge threshold drift and integrity digest."""
        rol_reag_inheri_breaches = [x for x in rol_reag_inheri_obs if x < 8.0 or x > 143.0]
        rol_reag_inheri_digest_src = f"ROL:reag:InheritEdge:{len(rol_reag_inheri_obs)}:{len(rol_reag_inheri_breaches)}"
        rol_reag_inheri_digest = hashlib.sha256(rol_reag_inheri_digest_src.encode("utf-8")).hexdigest()[:16]
        rol_reag_inheri_ratio = round(len(rol_reag_inheri_breaches) / float(len(rol_reag_inheri_obs)), 4) if rol_reag_inheri_obs else 0.0
        return {
            "entity": "InheritEdge",
            "total": len(rol_reag_inheri_obs),
            "breaches": len(rol_reag_inheri_breaches),
            "breach_ratio": rol_reag_inheri_ratio,
            "digest": rol_reag_inheri_digest,
        }

    def filter_inherit_edge_above_reag(self, min_perm_density: float = 15.0) -> List[RolesReportAggregatorInheritEdgeRecord]:
        """Return InheritEdge records in report_aggregator where perm_density_reag >= threshold."""
        return [r for r in self._rol_reag_inheri_registry.values() if r.perm_density_reag >= min_perm_density]

    def export_inherit_edge_snapshot_reag(self) -> str:
        """Serialize InheritEdge report_aggregator registry state as JSON snapshot."""
        rol_reag_inheri_rows = [
            {
                "id": r.inherit_edge_id,
                "stage": r.roles_reag_stage,
                "perm_density": r.perm_density_reag,
                "score": r.compute_inherit_edge_score_reag(),
            }
            for r in self._rol_reag_inheri_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "report_aggregator", "entity": "InheritEdge", "rows": rol_reag_inheri_rows}, indent=2)

@dataclass
class RolesReportAggregatorGuardPolicyRecord:
    """Analytical Report Aggregator record for GuardPolicy in Roles (ROL)."""
    guard_policy_id: str
    roles_reag_stage: str = "FROZEN"
    conflict_num_reag: float = 22.6
    rol_reag_guard__tags: List[str] = field(default_factory=lambda: ["ROL", "reag", "guard_policy"])
    rol_reag_guard__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_guard_policy_score_reag(self, weight: float = 1.46) -> float:
        """Evaluate reag weighted conflict_num score for GuardPolicy."""
        rol_reag_guard__raw = (self.conflict_num_reag * weight) + 3.6
        rol_reag_guard__clamped = max(19.0, min(172.0, rol_reag_guard__raw))
        return round(rol_reag_guard__clamped, 4)

    def validate_guard_policy_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify GuardPolicy report_aggregator invariants and conflict_num bounds [19.0, 172.0]."""
        rol_reag_guard__issues: List[str] = []
        if not self.guard_policy_id:
            rol_reag_guard__issues.append("ROL-reag-04: missing guard_policy_id")
        if self.conflict_num_reag < 19.0 or self.conflict_num_reag > 172.0:
            rol_reag_guard__issues.append(f"ROL-reag-04: conflict_num={self.conflict_num_reag} outside [19.0, 172.0]")
        if self.roles_reag_stage not in ROL_REPORT_AGGREGATOR_STATES:
            rol_reag_guard__issues.append(f"ROL-reag-04: invalid stage {self.roles_reag_stage}")
        return len(rol_reag_guard__issues) == 0, rol_reag_guard__issues


class RolesReportAggregatorGuardPolicyProcessor:
    """Analytical Report Aggregator processor for GuardPolicy within Roles (ROL)."""

    ROL_GUARD_POLICY_LIMIT = 172
    ROL_GUARD_POLICY_FACTOR = 1.46

    def __init__(self):
        self._rol_reag_guard__registry: Dict[str, RolesReportAggregatorGuardPolicyRecord] = {}
        self._rol_reag_guard__audit: List[str] = []

    def upsert_guard_policy_reag(self, rec_id: str, value: float, stage: str = "FROZEN") -> RolesReportAggregatorGuardPolicyRecord:
        """Create or update GuardPolicy record with conflict_num in report_aggregator."""
        rol_reag_guard__rec = RolesReportAggregatorGuardPolicyRecord(
            guard_policy_id=rec_id,
            roles_reag_stage=stage,
            conflict_num_reag=float(value),
        )
        self._rol_reag_guard__registry[rec_id] = rol_reag_guard__rec
        self._rol_reag_guard__audit.append(f"ROL:reag:GuardPolicy:{rec_id}={value:.2f}")
        return rol_reag_guard__rec

    def entropy_guard_policy_buckets(self, rol_reag_guard__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for GuardPolicy."""
        if not rol_reag_guard__points:
            return {"entity": "GuardPolicy", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        rol_reag_guard__lo, rol_reag_guard__hi = min(rol_reag_guard__points), max(rol_reag_guard__points)
        rol_reag_guard__span = (rol_reag_guard__hi - rol_reag_guard__lo) or 1.0
        rol_reag_guard__hist = [0] * bins
        for rol_reag_guard__p in rol_reag_guard__points:
            rol_reag_guard__bi = min(bins - 1, int(((rol_reag_guard__p - rol_reag_guard__lo) / rol_reag_guard__span) * bins))
            rol_reag_guard__hist[rol_reag_guard__bi] += 1
        rol_reag_guard__tot = float(len(rol_reag_guard__points))
        rol_reag_guard__ent = -sum((c / rol_reag_guard__tot) * math.log2(c / rol_reag_guard__tot) for c in rol_reag_guard__hist if c > 0)
        return {
            "entity": "GuardPolicy",
            "bins": rol_reag_guard__hist,
            "entropy": round(rol_reag_guard__ent, 4),
        }

    def filter_guard_policy_above_reag(self, min_conflict_num: float = 29.5) -> List[RolesReportAggregatorGuardPolicyRecord]:
        """Return GuardPolicy records in report_aggregator where conflict_num_reag >= threshold."""
        return [r for r in self._rol_reag_guard__registry.values() if r.conflict_num_reag >= min_conflict_num]

    def export_guard_policy_snapshot_reag(self) -> str:
        """Serialize GuardPolicy report_aggregator registry state as JSON snapshot."""
        rol_reag_guard__rows = [
            {
                "id": r.guard_policy_id,
                "stage": r.roles_reag_stage,
                "conflict_num": r.conflict_num_reag,
                "score": r.compute_guard_policy_score_reag(),
            }
            for r in self._rol_reag_guard__registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "report_aggregator", "entity": "GuardPolicy", "rows": rol_reag_guard__rows}, indent=2)

@dataclass
class RolesReportAggregatorAssignmentAuditRecord:
    """Analytical Report Aggregator record for AssignmentAudit in Roles (ROL)."""
    assignment_audit_id: str
    roles_reag_stage: str = "DEFINED"
    depth_hops_reag: float = 9.2
    rol_reag_assign_tags: List[str] = field(default_factory=lambda: ["ROL", "reag", "assignment_audit"])
    rol_reag_assign_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_assignment_audit_score_reag(self, weight: float = 1.63) -> float:
        """Evaluate reag weighted depth_hops score for AssignmentAudit."""
        rol_reag_assign_raw = (self.depth_hops_reag * weight) + 4.2
        rol_reag_assign_clamped = max(5.0, min(51.0, rol_reag_assign_raw))
        return round(rol_reag_assign_clamped, 4)

    def validate_assignment_audit_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AssignmentAudit report_aggregator invariants and depth_hops bounds [5.0, 51.0]."""
        rol_reag_assign_issues: List[str] = []
        if not self.assignment_audit_id:
            rol_reag_assign_issues.append("ROL-reag-05: missing assignment_audit_id")
        if self.depth_hops_reag < 5.0 or self.depth_hops_reag > 51.0:
            rol_reag_assign_issues.append(f"ROL-reag-05: depth_hops={self.depth_hops_reag} outside [5.0, 51.0]")
        if self.roles_reag_stage not in ROL_REPORT_AGGREGATOR_STATES:
            rol_reag_assign_issues.append(f"ROL-reag-05: invalid stage {self.roles_reag_stage}")
        return len(rol_reag_assign_issues) == 0, rol_reag_assign_issues


class RolesReportAggregatorAssignmentAuditProcessor:
    """Analytical Report Aggregator processor for AssignmentAudit within Roles (ROL)."""

    ROL_ASSIGNMENT_AUDIT_LIMIT = 51
    ROL_ASSIGNMENT_AUDIT_FACTOR = 1.63

    def __init__(self):
        self._rol_reag_assign_registry: Dict[str, RolesReportAggregatorAssignmentAuditRecord] = {}
        self._rol_reag_assign_audit: List[str] = []

    def upsert_assignment_audit_reag(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesReportAggregatorAssignmentAuditRecord:
        """Create or update AssignmentAudit record with depth_hops in report_aggregator."""
        rol_reag_assign_rec = RolesReportAggregatorAssignmentAuditRecord(
            assignment_audit_id=rec_id,
            roles_reag_stage=stage,
            depth_hops_reag=float(value),
        )
        self._rol_reag_assign_registry[rec_id] = rol_reag_assign_rec
        self._rol_reag_assign_audit.append(f"ROL:reag:AssignmentAudit:{rec_id}={value:.2f}")
        return rol_reag_assign_rec

    def evaluate_assignment_audit_cohort(self, rol_reag_assign_samples: List[float]) -> Dict[str, Any]:
        """Compute AssignmentAudit cohort dispersion and z-score outlier count."""
        if not rol_reag_assign_samples:
            return {"entity": "AssignmentAudit", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        rol_reag_assign_scaled = [round((v * self.ROL_ASSIGNMENT_AUDIT_FACTOR) + 4.2, 4) for v in rol_reag_assign_samples]
        rol_reag_assign_n = len(rol_reag_assign_scaled)
        rol_reag_assign_mean = sum(rol_reag_assign_scaled) / float(rol_reag_assign_n)
        rol_reag_assign_var = sum((x - rol_reag_assign_mean) ** 2 for x in rol_reag_assign_scaled) / float(rol_reag_assign_n)
        rol_reag_assign_std = math.sqrt(rol_reag_assign_var) or 1e-6
        rol_reag_assign_outliers = sum(1 for x in rol_reag_assign_scaled if abs(x - rol_reag_assign_mean) > 2.0 * rol_reag_assign_std)
        return {
            "entity": "AssignmentAudit",
            "metric": "depth_hops",
            "count": rol_reag_assign_n,
            "mean": round(rol_reag_assign_mean, 4),
            "std_dev": round(rol_reag_assign_std, 4),
            "outliers": rol_reag_assign_outliers,
        }

    def filter_assignment_audit_above_reag(self, min_depth_hops: float = 19.0) -> List[RolesReportAggregatorAssignmentAuditRecord]:
        """Return AssignmentAudit records in report_aggregator where depth_hops_reag >= threshold."""
        return [r for r in self._rol_reag_assign_registry.values() if r.depth_hops_reag >= min_depth_hops]

    def export_assignment_audit_snapshot_reag(self) -> str:
        """Serialize AssignmentAudit report_aggregator registry state as JSON snapshot."""
        rol_reag_assign_rows = [
            {
                "id": r.assignment_audit_id,
                "stage": r.roles_reag_stage,
                "depth_hops": r.depth_hops_reag,
                "score": r.compute_assignment_audit_score_reag(),
            }
            for r in self._rol_reag_assign_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "report_aggregator", "entity": "AssignmentAudit", "rows": rol_reag_assign_rows}, indent=2)

@dataclass
class RolesReportAggregatorDefaultSetRecord:
    """Analytical Report Aggregator record for DefaultSet in Roles (ROL)."""
    default_set_id: str
    roles_reag_stage: str = "INHERITED"
    member_count_reag: float = 16.1
    rol_reag_defaul_tags: List[str] = field(default_factory=lambda: ["ROL", "reag", "default_set"])
    rol_reag_defaul_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_default_set_score_reag(self, weight: float = 1.8) -> float:
        """Evaluate reag weighted member_count score for DefaultSet."""
        rol_reag_defaul_raw = (self.member_count_reag * weight) + 0.1
        rol_reag_defaul_clamped = max(16.0, min(80.0, rol_reag_defaul_raw))
        return round(rol_reag_defaul_clamped, 4)

    def validate_default_set_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DefaultSet report_aggregator invariants and member_count bounds [16.0, 80.0]."""
        rol_reag_defaul_issues: List[str] = []
        if not self.default_set_id:
            rol_reag_defaul_issues.append("ROL-reag-06: missing default_set_id")
        if self.member_count_reag < 16.0 or self.member_count_reag > 80.0:
            rol_reag_defaul_issues.append(f"ROL-reag-06: member_count={self.member_count_reag} outside [16.0, 80.0]")
        if self.roles_reag_stage not in ROL_REPORT_AGGREGATOR_STATES:
            rol_reag_defaul_issues.append(f"ROL-reag-06: invalid stage {self.roles_reag_stage}")
        return len(rol_reag_defaul_issues) == 0, rol_reag_defaul_issues


class RolesReportAggregatorDefaultSetProcessor:
    """Analytical Report Aggregator processor for DefaultSet within Roles (ROL)."""

    ROL_DEFAULT_SET_LIMIT = 80
    ROL_DEFAULT_SET_FACTOR = 1.8

    def __init__(self):
        self._rol_reag_defaul_registry: Dict[str, RolesReportAggregatorDefaultSetRecord] = {}
        self._rol_reag_defaul_audit: List[str] = []

    def upsert_default_set_reag(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesReportAggregatorDefaultSetRecord:
        """Create or update DefaultSet record with member_count in report_aggregator."""
        rol_reag_defaul_rec = RolesReportAggregatorDefaultSetRecord(
            default_set_id=rec_id,
            roles_reag_stage=stage,
            member_count_reag=float(value),
        )
        self._rol_reag_defaul_registry[rec_id] = rol_reag_defaul_rec
        self._rol_reag_defaul_audit.append(f"ROL:reag:DefaultSet:{rec_id}={value:.2f}")
        return rol_reag_defaul_rec

    def smooth_default_set_series(self, rol_reag_defaul_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over DefaultSet member_count time series."""
        if not rol_reag_defaul_series:
            return {"entity": "DefaultSet", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        rol_reag_defaul_ema = rol_reag_defaul_series[0] * self.ROL_DEFAULT_SET_FACTOR
        rol_reag_defaul_prev = rol_reag_defaul_ema
        for rol_reag_defaul_pt in rol_reag_defaul_series[1:]:
            rol_reag_defaul_prev = rol_reag_defaul_ema
            rol_reag_defaul_adj = (rol_reag_defaul_pt * self.ROL_DEFAULT_SET_FACTOR) + 0.1
            rol_reag_defaul_ema = (alpha * rol_reag_defaul_adj) + ((1.0 - alpha) * rol_reag_defaul_ema)
        return {
            "entity": "DefaultSet",
            "metric": "member_count",
            "ema": round(rol_reag_defaul_ema, 4),
            "slope": round(rol_reag_defaul_ema - rol_reag_defaul_prev, 4),
        }

    def filter_default_set_above_reag(self, min_member_count: float = 33.5) -> List[RolesReportAggregatorDefaultSetRecord]:
        """Return DefaultSet records in report_aggregator where member_count_reag >= threshold."""
        return [r for r in self._rol_reag_defaul_registry.values() if r.member_count_reag >= min_member_count]

    def export_default_set_snapshot_reag(self) -> str:
        """Serialize DefaultSet report_aggregator registry state as JSON snapshot."""
        rol_reag_defaul_rows = [
            {
                "id": r.default_set_id,
                "stage": r.roles_reag_stage,
                "member_count": r.member_count_reag,
                "score": r.compute_default_set_score_reag(),
            }
            for r in self._rol_reag_defaul_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "report_aggregator", "entity": "DefaultSet", "rows": rol_reag_defaul_rows}, indent=2)
