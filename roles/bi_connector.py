"""Enterprise LMS Roles: Business Intelligence Data Connector.

Domain Code: ROL | Module: roles.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for RoleHierarchy, PortalScope, and InheritEdge.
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

ROL_BI_CONNECTOR_VERSION = "2.6.9"
ROL_BI_CONNECTOR_SEED = 419
ROL_BI_CONNECTOR_STATES = ('DEFINED', 'INHERITED', 'ASSIGNED', 'FROZEN')
ROL_BI_CONNECTOR_METRICS = ('depth_hops', 'member_count', 'perm_density', 'conflict_num')


@dataclass
class RolesBiConnectorDescriptor:
    """Typed descriptor for Roles RoleHierarchy (ROL)."""
    roles_uid: str = field(default_factory=lambda: f"ROL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "RoleHierarchy"
    lifecycle_state: str = "DEFINED"
    depth_hops: float = 0.44
    member_count: float = 2.45
    perm_density: float = 69.0
    conflict_num: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["roles", "rol", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rol(self) -> str:
        """Generate deterministic SHA-256 signature for RoleHierarchy."""
        raw_str = f"{self.roles_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.depth_hops:.4f}|rol_bi_connector_419"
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

class RolesBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Roles (ROL)."""

    def __init__(self, capacity: int = 119):
        self.capacity = capacity
        self._roles_bi_connector_items: Dict[str, RolesBiConnectorDescriptor] = {}
        self._roles_bi_connector_events: List[str] = []

    def register_role_hierarchy_rol(self, item: RolesBiConnectorDescriptor) -> RolesBiConnectorDescriptor:
        """Register RoleHierarchy descriptor inside Roles bi_connector."""
        uid = item.roles_uid
        self._roles_bi_connector_items[uid] = item
        self._roles_bi_connector_events.append(f"ROL:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_portal_scope_rol(self) -> Dict[str, Any]:
        """Summarize depth_hops and member_count across registered PortalScope records."""
        items = list(self._roles_bi_connector_items.values())
        if not items:
            return {"domain": "roles", "archetype": "bi_connector", "count": 0, "depth_hops_avg": 0.0}
        avg_m0 = sum(getattr(it, "depth_hops", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "member_count", 0.0) for it in items) / len(items)
        return {
            "domain": "roles",
            "archetype": "bi_connector",
            "count": len(items),
            "depth_hops_avg": round(avg_m0, 4),
            "member_count_avg": round(avg_m1, 4),
        }

@dataclass
class RolesBiConnectorRoleHierarchyRecord:
    """Business Intelligence Data Connector record for RoleHierarchy in Roles (ROL)."""
    role_hierarchy_id: str
    roles_bico_stage: str = "DEFINED"
    depth_hops_bico: float = 23.5
    rol_bico_role_h_tags: List[str] = field(default_factory=lambda: ["ROL", "bico", "role_hierarchy"])
    rol_bico_role_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_hierarchy_score_bico(self, weight: float = 1.79) -> float:
        """Evaluate bico weighted depth_hops score for RoleHierarchy."""
        rol_bico_role_h_raw = (self.depth_hops_bico * weight) + 3.5
        rol_bico_role_h_clamped = max(20.0, min(169.0, rol_bico_role_h_raw))
        return round(rol_bico_role_h_clamped, 4)

    def validate_role_hierarchy_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RoleHierarchy bi_connector invariants and depth_hops bounds [20.0, 169.0]."""
        rol_bico_role_h_issues: List[str] = []
        if not self.role_hierarchy_id:
            rol_bico_role_h_issues.append("ROL-bico-01: missing role_hierarchy_id")
        if self.depth_hops_bico < 20.0 or self.depth_hops_bico > 169.0:
            rol_bico_role_h_issues.append(f"ROL-bico-01: depth_hops={self.depth_hops_bico} outside [20.0, 169.0]")
        if self.roles_bico_stage not in ROL_BI_CONNECTOR_STATES:
            rol_bico_role_h_issues.append(f"ROL-bico-01: invalid stage {self.roles_bico_stage}")
        return len(rol_bico_role_h_issues) == 0, rol_bico_role_h_issues


class RolesBiConnectorRoleHierarchyProcessor:
    """Business Intelligence Data Connector processor for RoleHierarchy within Roles (ROL)."""

    ROL_ROLE_HIERARCHY_LIMIT = 169
    ROL_ROLE_HIERARCHY_FACTOR = 1.79

    def __init__(self):
        self._rol_bico_role_h_registry: Dict[str, RolesBiConnectorRoleHierarchyRecord] = {}
        self._rol_bico_role_h_audit: List[str] = []

    def upsert_role_hierarchy_bico(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesBiConnectorRoleHierarchyRecord:
        """Create or update RoleHierarchy record with depth_hops in bi_connector."""
        rol_bico_role_h_rec = RolesBiConnectorRoleHierarchyRecord(
            role_hierarchy_id=rec_id,
            roles_bico_stage=stage,
            depth_hops_bico=float(value),
        )
        self._rol_bico_role_h_registry[rec_id] = rol_bico_role_h_rec
        self._rol_bico_role_h_audit.append(f"ROL:bico:RoleHierarchy:{rec_id}={value:.2f}")
        return rol_bico_role_h_rec

    def audit_role_hierarchy_drift(self, rol_bico_role_h_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleHierarchy threshold drift and integrity digest."""
        rol_bico_role_h_breaches = [x for x in rol_bico_role_h_obs if x < 20.0 or x > 169.0]
        rol_bico_role_h_digest_src = f"ROL:bico:RoleHierarchy:{len(rol_bico_role_h_obs)}:{len(rol_bico_role_h_breaches)}"
        rol_bico_role_h_digest = hashlib.sha256(rol_bico_role_h_digest_src.encode("utf-8")).hexdigest()[:16]
        rol_bico_role_h_ratio = round(len(rol_bico_role_h_breaches) / float(len(rol_bico_role_h_obs)), 4) if rol_bico_role_h_obs else 0.0
        return {
            "entity": "RoleHierarchy",
            "total": len(rol_bico_role_h_obs),
            "breaches": len(rol_bico_role_h_breaches),
            "breach_ratio": rol_bico_role_h_ratio,
            "digest": rol_bico_role_h_digest,
        }

    def filter_role_hierarchy_above_bico(self, min_depth_hops: float = 20.0) -> List[RolesBiConnectorRoleHierarchyRecord]:
        """Return RoleHierarchy records in bi_connector where depth_hops_bico >= threshold."""
        return [r for r in self._rol_bico_role_h_registry.values() if r.depth_hops_bico >= min_depth_hops]

    def export_role_hierarchy_snapshot_bico(self) -> str:
        """Serialize RoleHierarchy bi_connector registry state as JSON snapshot."""
        rol_bico_role_h_rows = [
            {
                "id": r.role_hierarchy_id,
                "stage": r.roles_bico_stage,
                "depth_hops": r.depth_hops_bico,
                "score": r.compute_role_hierarchy_score_bico(),
            }
            for r in self._rol_bico_role_h_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "bi_connector", "entity": "RoleHierarchy", "rows": rol_bico_role_h_rows}, indent=2)

@dataclass
class RolesBiConnectorPortalScopeRecord:
    """Business Intelligence Data Connector record for PortalScope in Roles (ROL)."""
    portal_scope_id: str
    roles_bico_stage: str = "INHERITED"
    member_count_bico: float = 9.1
    rol_bico_portal_tags: List[str] = field(default_factory=lambda: ["ROL", "bico", "portal_scope"])
    rol_bico_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_scope_score_bico(self, weight: float = 1.11) -> float:
        """Evaluate bico weighted member_count score for PortalScope."""
        rol_bico_portal_raw = (self.member_count_bico * weight) + 3.1
        rol_bico_portal_clamped = max(6.0, min(198.0, rol_bico_portal_raw))
        return round(rol_bico_portal_clamped, 4)

    def validate_portal_scope_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PortalScope bi_connector invariants and member_count bounds [6.0, 198.0]."""
        rol_bico_portal_issues: List[str] = []
        if not self.portal_scope_id:
            rol_bico_portal_issues.append("ROL-bico-02: missing portal_scope_id")
        if self.member_count_bico < 6.0 or self.member_count_bico > 198.0:
            rol_bico_portal_issues.append(f"ROL-bico-02: member_count={self.member_count_bico} outside [6.0, 198.0]")
        if self.roles_bico_stage not in ROL_BI_CONNECTOR_STATES:
            rol_bico_portal_issues.append(f"ROL-bico-02: invalid stage {self.roles_bico_stage}")
        return len(rol_bico_portal_issues) == 0, rol_bico_portal_issues


class RolesBiConnectorPortalScopeProcessor:
    """Business Intelligence Data Connector processor for PortalScope within Roles (ROL)."""

    ROL_PORTAL_SCOPE_LIMIT = 198
    ROL_PORTAL_SCOPE_FACTOR = 1.11

    def __init__(self):
        self._rol_bico_portal_registry: Dict[str, RolesBiConnectorPortalScopeRecord] = {}
        self._rol_bico_portal_audit: List[str] = []

    def upsert_portal_scope_bico(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesBiConnectorPortalScopeRecord:
        """Create or update PortalScope record with member_count in bi_connector."""
        rol_bico_portal_rec = RolesBiConnectorPortalScopeRecord(
            portal_scope_id=rec_id,
            roles_bico_stage=stage,
            member_count_bico=float(value),
        )
        self._rol_bico_portal_registry[rec_id] = rol_bico_portal_rec
        self._rol_bico_portal_audit.append(f"ROL:bico:PortalScope:{rec_id}={value:.2f}")
        return rol_bico_portal_rec

    def entropy_portal_scope_buckets(self, rol_bico_portal_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PortalScope."""
        if not rol_bico_portal_points:
            return {"entity": "PortalScope", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        rol_bico_portal_lo, rol_bico_portal_hi = min(rol_bico_portal_points), max(rol_bico_portal_points)
        rol_bico_portal_span = (rol_bico_portal_hi - rol_bico_portal_lo) or 1.0
        rol_bico_portal_hist = [0] * bins
        for rol_bico_portal_p in rol_bico_portal_points:
            rol_bico_portal_bi = min(bins - 1, int(((rol_bico_portal_p - rol_bico_portal_lo) / rol_bico_portal_span) * bins))
            rol_bico_portal_hist[rol_bico_portal_bi] += 1
        rol_bico_portal_tot = float(len(rol_bico_portal_points))
        rol_bico_portal_ent = -sum((c / rol_bico_portal_tot) * math.log2(c / rol_bico_portal_tot) for c in rol_bico_portal_hist if c > 0)
        return {
            "entity": "PortalScope",
            "bins": rol_bico_portal_hist,
            "entropy": round(rol_bico_portal_ent, 4),
        }

    def filter_portal_scope_above_bico(self, min_member_count: float = 9.5) -> List[RolesBiConnectorPortalScopeRecord]:
        """Return PortalScope records in bi_connector where member_count_bico >= threshold."""
        return [r for r in self._rol_bico_portal_registry.values() if r.member_count_bico >= min_member_count]

    def export_portal_scope_snapshot_bico(self) -> str:
        """Serialize PortalScope bi_connector registry state as JSON snapshot."""
        rol_bico_portal_rows = [
            {
                "id": r.portal_scope_id,
                "stage": r.roles_bico_stage,
                "member_count": r.member_count_bico,
                "score": r.compute_portal_scope_score_bico(),
            }
            for r in self._rol_bico_portal_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "bi_connector", "entity": "PortalScope", "rows": rol_bico_portal_rows}, indent=2)

@dataclass
class RolesBiConnectorInheritEdgeRecord:
    """Business Intelligence Data Connector record for InheritEdge in Roles (ROL)."""
    inherit_edge_id: str
    roles_bico_stage: str = "ASSIGNED"
    perm_density_bico: float = 19.7
    rol_bico_inheri_tags: List[str] = field(default_factory=lambda: ["ROL", "bico", "inherit_edge"])
    rol_bico_inheri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inherit_edge_score_bico(self, weight: float = 1.28) -> float:
        """Evaluate bico weighted perm_density score for InheritEdge."""
        rol_bico_inheri_raw = (self.perm_density_bico * weight) + 2.7
        rol_bico_inheri_clamped = max(17.0, min(77.0, rol_bico_inheri_raw))
        return round(rol_bico_inheri_clamped, 4)

    def validate_inherit_edge_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify InheritEdge bi_connector invariants and perm_density bounds [17.0, 77.0]."""
        rol_bico_inheri_issues: List[str] = []
        if not self.inherit_edge_id:
            rol_bico_inheri_issues.append("ROL-bico-03: missing inherit_edge_id")
        if self.perm_density_bico < 17.0 or self.perm_density_bico > 77.0:
            rol_bico_inheri_issues.append(f"ROL-bico-03: perm_density={self.perm_density_bico} outside [17.0, 77.0]")
        if self.roles_bico_stage not in ROL_BI_CONNECTOR_STATES:
            rol_bico_inheri_issues.append(f"ROL-bico-03: invalid stage {self.roles_bico_stage}")
        return len(rol_bico_inheri_issues) == 0, rol_bico_inheri_issues


class RolesBiConnectorInheritEdgeProcessor:
    """Business Intelligence Data Connector processor for InheritEdge within Roles (ROL)."""

    ROL_INHERIT_EDGE_LIMIT = 77
    ROL_INHERIT_EDGE_FACTOR = 1.28

    def __init__(self):
        self._rol_bico_inheri_registry: Dict[str, RolesBiConnectorInheritEdgeRecord] = {}
        self._rol_bico_inheri_audit: List[str] = []

    def upsert_inherit_edge_bico(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> RolesBiConnectorInheritEdgeRecord:
        """Create or update InheritEdge record with perm_density in bi_connector."""
        rol_bico_inheri_rec = RolesBiConnectorInheritEdgeRecord(
            inherit_edge_id=rec_id,
            roles_bico_stage=stage,
            perm_density_bico=float(value),
        )
        self._rol_bico_inheri_registry[rec_id] = rol_bico_inheri_rec
        self._rol_bico_inheri_audit.append(f"ROL:bico:InheritEdge:{rec_id}={value:.2f}")
        return rol_bico_inheri_rec

    def evaluate_inherit_edge_cohort(self, rol_bico_inheri_samples: List[float]) -> Dict[str, Any]:
        """Compute InheritEdge cohort dispersion and z-score outlier count."""
        if not rol_bico_inheri_samples:
            return {"entity": "InheritEdge", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        rol_bico_inheri_scaled = [round((v * self.ROL_INHERIT_EDGE_FACTOR) + 2.7, 4) for v in rol_bico_inheri_samples]
        rol_bico_inheri_n = len(rol_bico_inheri_scaled)
        rol_bico_inheri_mean = sum(rol_bico_inheri_scaled) / float(rol_bico_inheri_n)
        rol_bico_inheri_var = sum((x - rol_bico_inheri_mean) ** 2 for x in rol_bico_inheri_scaled) / float(rol_bico_inheri_n)
        rol_bico_inheri_std = math.sqrt(rol_bico_inheri_var) or 1e-6
        rol_bico_inheri_outliers = sum(1 for x in rol_bico_inheri_scaled if abs(x - rol_bico_inheri_mean) > 2.0 * rol_bico_inheri_std)
        return {
            "entity": "InheritEdge",
            "metric": "perm_density",
            "count": rol_bico_inheri_n,
            "mean": round(rol_bico_inheri_mean, 4),
            "std_dev": round(rol_bico_inheri_std, 4),
            "outliers": rol_bico_inheri_outliers,
        }

    def filter_inherit_edge_above_bico(self, min_perm_density: float = 24.0) -> List[RolesBiConnectorInheritEdgeRecord]:
        """Return InheritEdge records in bi_connector where perm_density_bico >= threshold."""
        return [r for r in self._rol_bico_inheri_registry.values() if r.perm_density_bico >= min_perm_density]

    def export_inherit_edge_snapshot_bico(self) -> str:
        """Serialize InheritEdge bi_connector registry state as JSON snapshot."""
        rol_bico_inheri_rows = [
            {
                "id": r.inherit_edge_id,
                "stage": r.roles_bico_stage,
                "perm_density": r.perm_density_bico,
                "score": r.compute_inherit_edge_score_bico(),
            }
            for r in self._rol_bico_inheri_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "bi_connector", "entity": "InheritEdge", "rows": rol_bico_inheri_rows}, indent=2)

@dataclass
class RolesBiConnectorGuardPolicyRecord:
    """Business Intelligence Data Connector record for GuardPolicy in Roles (ROL)."""
    guard_policy_id: str
    roles_bico_stage: str = "FROZEN"
    conflict_num_bico: float = 5.3
    rol_bico_guard__tags: List[str] = field(default_factory=lambda: ["ROL", "bico", "guard_policy"])
    rol_bico_guard__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_guard_policy_score_bico(self, weight: float = 1.45) -> float:
        """Evaluate bico weighted conflict_num score for GuardPolicy."""
        rol_bico_guard__raw = (self.conflict_num_bico * weight) + 2.3
        rol_bico_guard__clamped = max(3.0, min(106.0, rol_bico_guard__raw))
        return round(rol_bico_guard__clamped, 4)

    def validate_guard_policy_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify GuardPolicy bi_connector invariants and conflict_num bounds [3.0, 106.0]."""
        rol_bico_guard__issues: List[str] = []
        if not self.guard_policy_id:
            rol_bico_guard__issues.append("ROL-bico-04: missing guard_policy_id")
        if self.conflict_num_bico < 3.0 or self.conflict_num_bico > 106.0:
            rol_bico_guard__issues.append(f"ROL-bico-04: conflict_num={self.conflict_num_bico} outside [3.0, 106.0]")
        if self.roles_bico_stage not in ROL_BI_CONNECTOR_STATES:
            rol_bico_guard__issues.append(f"ROL-bico-04: invalid stage {self.roles_bico_stage}")
        return len(rol_bico_guard__issues) == 0, rol_bico_guard__issues


class RolesBiConnectorGuardPolicyProcessor:
    """Business Intelligence Data Connector processor for GuardPolicy within Roles (ROL)."""

    ROL_GUARD_POLICY_LIMIT = 106
    ROL_GUARD_POLICY_FACTOR = 1.45

    def __init__(self):
        self._rol_bico_guard__registry: Dict[str, RolesBiConnectorGuardPolicyRecord] = {}
        self._rol_bico_guard__audit: List[str] = []

    def upsert_guard_policy_bico(self, rec_id: str, value: float, stage: str = "FROZEN") -> RolesBiConnectorGuardPolicyRecord:
        """Create or update GuardPolicy record with conflict_num in bi_connector."""
        rol_bico_guard__rec = RolesBiConnectorGuardPolicyRecord(
            guard_policy_id=rec_id,
            roles_bico_stage=stage,
            conflict_num_bico=float(value),
        )
        self._rol_bico_guard__registry[rec_id] = rol_bico_guard__rec
        self._rol_bico_guard__audit.append(f"ROL:bico:GuardPolicy:{rec_id}={value:.2f}")
        return rol_bico_guard__rec

    def smooth_guard_policy_series(self, rol_bico_guard__series: List[float], alpha: float = 0.17) -> Dict[str, Any]:
        """Apply exponential smoothing over GuardPolicy conflict_num time series."""
        if not rol_bico_guard__series:
            return {"entity": "GuardPolicy", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        rol_bico_guard__ema = rol_bico_guard__series[0] * self.ROL_GUARD_POLICY_FACTOR
        rol_bico_guard__prev = rol_bico_guard__ema
        for rol_bico_guard__pt in rol_bico_guard__series[1:]:
            rol_bico_guard__prev = rol_bico_guard__ema
            rol_bico_guard__adj = (rol_bico_guard__pt * self.ROL_GUARD_POLICY_FACTOR) + 2.3
            rol_bico_guard__ema = (alpha * rol_bico_guard__adj) + ((1.0 - alpha) * rol_bico_guard__ema)
        return {
            "entity": "GuardPolicy",
            "metric": "conflict_num",
            "ema": round(rol_bico_guard__ema, 4),
            "slope": round(rol_bico_guard__ema - rol_bico_guard__prev, 4),
        }

    def filter_guard_policy_above_bico(self, min_conflict_num: float = 13.5) -> List[RolesBiConnectorGuardPolicyRecord]:
        """Return GuardPolicy records in bi_connector where conflict_num_bico >= threshold."""
        return [r for r in self._rol_bico_guard__registry.values() if r.conflict_num_bico >= min_conflict_num]

    def export_guard_policy_snapshot_bico(self) -> str:
        """Serialize GuardPolicy bi_connector registry state as JSON snapshot."""
        rol_bico_guard__rows = [
            {
                "id": r.guard_policy_id,
                "stage": r.roles_bico_stage,
                "conflict_num": r.conflict_num_bico,
                "score": r.compute_guard_policy_score_bico(),
            }
            for r in self._rol_bico_guard__registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "bi_connector", "entity": "GuardPolicy", "rows": rol_bico_guard__rows}, indent=2)

@dataclass
class RolesBiConnectorAssignmentAuditRecord:
    """Business Intelligence Data Connector record for AssignmentAudit in Roles (ROL)."""
    assignment_audit_id: str
    roles_bico_stage: str = "DEFINED"
    depth_hops_bico: float = 15.9
    rol_bico_assign_tags: List[str] = field(default_factory=lambda: ["ROL", "bico", "assignment_audit"])
    rol_bico_assign_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_assignment_audit_score_bico(self, weight: float = 1.62) -> float:
        """Evaluate bico weighted depth_hops score for AssignmentAudit."""
        rol_bico_assign_raw = (self.depth_hops_bico * weight) + 1.9
        rol_bico_assign_clamped = max(14.0, min(135.0, rol_bico_assign_raw))
        return round(rol_bico_assign_clamped, 4)

    def validate_assignment_audit_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AssignmentAudit bi_connector invariants and depth_hops bounds [14.0, 135.0]."""
        rol_bico_assign_issues: List[str] = []
        if not self.assignment_audit_id:
            rol_bico_assign_issues.append("ROL-bico-05: missing assignment_audit_id")
        if self.depth_hops_bico < 14.0 or self.depth_hops_bico > 135.0:
            rol_bico_assign_issues.append(f"ROL-bico-05: depth_hops={self.depth_hops_bico} outside [14.0, 135.0]")
        if self.roles_bico_stage not in ROL_BI_CONNECTOR_STATES:
            rol_bico_assign_issues.append(f"ROL-bico-05: invalid stage {self.roles_bico_stage}")
        return len(rol_bico_assign_issues) == 0, rol_bico_assign_issues


class RolesBiConnectorAssignmentAuditProcessor:
    """Business Intelligence Data Connector processor for AssignmentAudit within Roles (ROL)."""

    ROL_ASSIGNMENT_AUDIT_LIMIT = 135
    ROL_ASSIGNMENT_AUDIT_FACTOR = 1.62

    def __init__(self):
        self._rol_bico_assign_registry: Dict[str, RolesBiConnectorAssignmentAuditRecord] = {}
        self._rol_bico_assign_audit: List[str] = []

    def upsert_assignment_audit_bico(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesBiConnectorAssignmentAuditRecord:
        """Create or update AssignmentAudit record with depth_hops in bi_connector."""
        rol_bico_assign_rec = RolesBiConnectorAssignmentAuditRecord(
            assignment_audit_id=rec_id,
            roles_bico_stage=stage,
            depth_hops_bico=float(value),
        )
        self._rol_bico_assign_registry[rec_id] = rol_bico_assign_rec
        self._rol_bico_assign_audit.append(f"ROL:bico:AssignmentAudit:{rec_id}={value:.2f}")
        return rol_bico_assign_rec

    def quantiles_assignment_audit_band(self, rol_bico_assign_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AssignmentAudit depth_hops."""
        if not rol_bico_assign_values:
            return {"entity": "AssignmentAudit", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rol_bico_assign_sorted = sorted(round(v * self.ROL_ASSIGNMENT_AUDIT_FACTOR + 1.9, 4) for v in rol_bico_assign_values)
        rol_bico_assign_k = len(rol_bico_assign_sorted) - 1
        rol_bico_assign_p25 = rol_bico_assign_sorted[int(0.25 * rol_bico_assign_k)]
        rol_bico_assign_p50 = rol_bico_assign_sorted[int(0.50 * rol_bico_assign_k)]
        rol_bico_assign_p90 = rol_bico_assign_sorted[int(0.90 * rol_bico_assign_k)]
        return {
            "entity": "AssignmentAudit",
            "metric": "depth_hops",
            "p25": rol_bico_assign_p25,
            "p50": rol_bico_assign_p50,
            "p90": rol_bico_assign_p90,
        }

    def filter_assignment_audit_above_bico(self, min_depth_hops: float = 28.0) -> List[RolesBiConnectorAssignmentAuditRecord]:
        """Return AssignmentAudit records in bi_connector where depth_hops_bico >= threshold."""
        return [r for r in self._rol_bico_assign_registry.values() if r.depth_hops_bico >= min_depth_hops]

    def export_assignment_audit_snapshot_bico(self) -> str:
        """Serialize AssignmentAudit bi_connector registry state as JSON snapshot."""
        rol_bico_assign_rows = [
            {
                "id": r.assignment_audit_id,
                "stage": r.roles_bico_stage,
                "depth_hops": r.depth_hops_bico,
                "score": r.compute_assignment_audit_score_bico(),
            }
            for r in self._rol_bico_assign_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "bi_connector", "entity": "AssignmentAudit", "rows": rol_bico_assign_rows}, indent=2)

@dataclass
class RolesBiConnectorDefaultSetRecord:
    """Business Intelligence Data Connector record for DefaultSet in Roles (ROL)."""
    default_set_id: str
    roles_bico_stage: str = "INHERITED"
    member_count_bico: float = 26.5
    rol_bico_defaul_tags: List[str] = field(default_factory=lambda: ["ROL", "bico", "default_set"])
    rol_bico_defaul_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_default_set_score_bico(self, weight: float = 1.79) -> float:
        """Evaluate bico weighted member_count score for DefaultSet."""
        rol_bico_defaul_raw = (self.member_count_bico * weight) + 1.5
        rol_bico_defaul_clamped = max(25.0, min(164.0, rol_bico_defaul_raw))
        return round(rol_bico_defaul_clamped, 4)

    def validate_default_set_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify DefaultSet bi_connector invariants and member_count bounds [25.0, 164.0]."""
        rol_bico_defaul_issues: List[str] = []
        if not self.default_set_id:
            rol_bico_defaul_issues.append("ROL-bico-06: missing default_set_id")
        if self.member_count_bico < 25.0 or self.member_count_bico > 164.0:
            rol_bico_defaul_issues.append(f"ROL-bico-06: member_count={self.member_count_bico} outside [25.0, 164.0]")
        if self.roles_bico_stage not in ROL_BI_CONNECTOR_STATES:
            rol_bico_defaul_issues.append(f"ROL-bico-06: invalid stage {self.roles_bico_stage}")
        return len(rol_bico_defaul_issues) == 0, rol_bico_defaul_issues


class RolesBiConnectorDefaultSetProcessor:
    """Business Intelligence Data Connector processor for DefaultSet within Roles (ROL)."""

    ROL_DEFAULT_SET_LIMIT = 164
    ROL_DEFAULT_SET_FACTOR = 1.79

    def __init__(self):
        self._rol_bico_defaul_registry: Dict[str, RolesBiConnectorDefaultSetRecord] = {}
        self._rol_bico_defaul_audit: List[str] = []

    def upsert_default_set_bico(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesBiConnectorDefaultSetRecord:
        """Create or update DefaultSet record with member_count in bi_connector."""
        rol_bico_defaul_rec = RolesBiConnectorDefaultSetRecord(
            default_set_id=rec_id,
            roles_bico_stage=stage,
            member_count_bico=float(value),
        )
        self._rol_bico_defaul_registry[rec_id] = rol_bico_defaul_rec
        self._rol_bico_defaul_audit.append(f"ROL:bico:DefaultSet:{rec_id}={value:.2f}")
        return rol_bico_defaul_rec

    def audit_default_set_drift(self, rol_bico_defaul_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DefaultSet threshold drift and integrity digest."""
        rol_bico_defaul_breaches = [x for x in rol_bico_defaul_obs if x < 25.0 or x > 164.0]
        rol_bico_defaul_digest_src = f"ROL:bico:DefaultSet:{len(rol_bico_defaul_obs)}:{len(rol_bico_defaul_breaches)}"
        rol_bico_defaul_digest = hashlib.sha256(rol_bico_defaul_digest_src.encode("utf-8")).hexdigest()[:16]
        rol_bico_defaul_ratio = round(len(rol_bico_defaul_breaches) / float(len(rol_bico_defaul_obs)), 4) if rol_bico_defaul_obs else 0.0
        return {
            "entity": "DefaultSet",
            "total": len(rol_bico_defaul_obs),
            "breaches": len(rol_bico_defaul_breaches),
            "breach_ratio": rol_bico_defaul_ratio,
            "digest": rol_bico_defaul_digest,
        }

    def filter_default_set_above_bico(self, min_member_count: float = 42.5) -> List[RolesBiConnectorDefaultSetRecord]:
        """Return DefaultSet records in bi_connector where member_count_bico >= threshold."""
        return [r for r in self._rol_bico_defaul_registry.values() if r.member_count_bico >= min_member_count]

    def export_default_set_snapshot_bico(self) -> str:
        """Serialize DefaultSet bi_connector registry state as JSON snapshot."""
        rol_bico_defaul_rows = [
            {
                "id": r.default_set_id,
                "stage": r.roles_bico_stage,
                "member_count": r.member_count_bico,
                "score": r.compute_default_set_score_bico(),
            }
            for r in self._rol_bico_defaul_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "bi_connector", "entity": "DefaultSet", "rows": rol_bico_defaul_rows}, indent=2)
