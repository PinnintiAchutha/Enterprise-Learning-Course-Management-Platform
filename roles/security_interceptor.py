"""Enterprise LMS Roles: Security Boundary Interceptor.

Domain Code: ROL | Module: roles.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for RoleHierarchy, PortalScope, and InheritEdge.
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

ROL_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
ROL_SECURITY_INTERCEPTOR_SEED = 391
ROL_SECURITY_INTERCEPTOR_STATES = ('DEFINED', 'INHERITED', 'ASSIGNED', 'FROZEN')
ROL_SECURITY_INTERCEPTOR_METRICS = ('depth_hops', 'member_count', 'perm_density', 'conflict_num')


@dataclass
class RolesSecurityInterceptorDescriptor:
    """Typed descriptor for Roles RoleHierarchy (ROL)."""
    roles_uid: str = field(default_factory=lambda: f"ROL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "RoleHierarchy"
    lifecycle_state: str = "DEFINED"
    depth_hops: float = 0.66
    member_count: float = 1.05
    perm_density: float = 41.0
    conflict_num: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["roles", "rol", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rol(self) -> str:
        """Generate deterministic SHA-256 signature for RoleHierarchy."""
        raw_str = f"{self.roles_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.depth_hops:.4f}|rol_security_interceptor_391"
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

class RolesSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Roles (ROL)."""

    def __init__(self, capacity: float = 51.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._roles_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_role_hierarchy_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for RoleHierarchy actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._roles_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._roles_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._roles_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_portal_scope_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from PortalScope input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class RolesSecurityInterceptorRoleHierarchyRecord:
    """Security Boundary Interceptor record for RoleHierarchy in Roles (ROL)."""
    role_hierarchy_id: str
    roles_sein_stage: str = "DEFINED"
    depth_hops_sein: float = 21.5
    rol_sein_role_h_tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "role_hierarchy"])
    rol_sein_role_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_hierarchy_score_sein(self, weight: float = 1.51) -> float:
        """Evaluate sein weighted depth_hops score for RoleHierarchy."""
        rol_sein_role_h_raw = (self.depth_hops_sein * weight) + 4.5
        rol_sein_role_h_clamped = max(17.0, min(141.0, rol_sein_role_h_raw))
        return round(rol_sein_role_h_clamped, 4)

    def validate_role_hierarchy_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RoleHierarchy security_interceptor invariants and depth_hops bounds [17.0, 141.0]."""
        rol_sein_role_h_issues: List[str] = []
        if not self.role_hierarchy_id:
            rol_sein_role_h_issues.append("ROL-sein-01: missing role_hierarchy_id")
        if self.depth_hops_sein < 17.0 or self.depth_hops_sein > 141.0:
            rol_sein_role_h_issues.append(f"ROL-sein-01: depth_hops={self.depth_hops_sein} outside [17.0, 141.0]")
        if self.roles_sein_stage not in ROL_SECURITY_INTERCEPTOR_STATES:
            rol_sein_role_h_issues.append(f"ROL-sein-01: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_role_h_issues) == 0, rol_sein_role_h_issues


class RolesSecurityInterceptorRoleHierarchyProcessor:
    """Security Boundary Interceptor processor for RoleHierarchy within Roles (ROL)."""

    ROL_ROLE_HIERARCHY_LIMIT = 141
    ROL_ROLE_HIERARCHY_FACTOR = 1.51

    def __init__(self):
        self._rol_sein_role_h_registry: Dict[str, RolesSecurityInterceptorRoleHierarchyRecord] = {}
        self._rol_sein_role_h_audit: List[str] = []

    def upsert_role_hierarchy_sein(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesSecurityInterceptorRoleHierarchyRecord:
        """Create or update RoleHierarchy record with depth_hops in security_interceptor."""
        rol_sein_role_h_rec = RolesSecurityInterceptorRoleHierarchyRecord(
            role_hierarchy_id=rec_id,
            roles_sein_stage=stage,
            depth_hops_sein=float(value),
        )
        self._rol_sein_role_h_registry[rec_id] = rol_sein_role_h_rec
        self._rol_sein_role_h_audit.append(f"ROL:sein:RoleHierarchy:{rec_id}={value:.2f}")
        return rol_sein_role_h_rec

    def entropy_role_hierarchy_buckets(self, rol_sein_role_h_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RoleHierarchy."""
        if not rol_sein_role_h_points:
            return {"entity": "RoleHierarchy", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        rol_sein_role_h_lo, rol_sein_role_h_hi = min(rol_sein_role_h_points), max(rol_sein_role_h_points)
        rol_sein_role_h_span = (rol_sein_role_h_hi - rol_sein_role_h_lo) or 1.0
        rol_sein_role_h_hist = [0] * bins
        for rol_sein_role_h_p in rol_sein_role_h_points:
            rol_sein_role_h_bi = min(bins - 1, int(((rol_sein_role_h_p - rol_sein_role_h_lo) / rol_sein_role_h_span) * bins))
            rol_sein_role_h_hist[rol_sein_role_h_bi] += 1
        rol_sein_role_h_tot = float(len(rol_sein_role_h_points))
        rol_sein_role_h_ent = -sum((c / rol_sein_role_h_tot) * math.log2(c / rol_sein_role_h_tot) for c in rol_sein_role_h_hist if c > 0)
        return {
            "entity": "RoleHierarchy",
            "bins": rol_sein_role_h_hist,
            "entropy": round(rol_sein_role_h_ent, 4),
        }

    def filter_role_hierarchy_above_sein(self, min_depth_hops: float = 17.0) -> List[RolesSecurityInterceptorRoleHierarchyRecord]:
        """Return RoleHierarchy records in security_interceptor where depth_hops_sein >= threshold."""
        return [r for r in self._rol_sein_role_h_registry.values() if r.depth_hops_sein >= min_depth_hops]

    def export_role_hierarchy_snapshot_sein(self) -> str:
        """Serialize RoleHierarchy security_interceptor registry state as JSON snapshot."""
        rol_sein_role_h_rows = [
            {
                "id": r.role_hierarchy_id,
                "stage": r.roles_sein_stage,
                "depth_hops": r.depth_hops_sein,
                "score": r.compute_role_hierarchy_score_sein(),
            }
            for r in self._rol_sein_role_h_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "security_interceptor", "entity": "RoleHierarchy", "rows": rol_sein_role_h_rows}, indent=2)

@dataclass
class RolesSecurityInterceptorPortalScopeRecord:
    """Security Boundary Interceptor record for PortalScope in Roles (ROL)."""
    portal_scope_id: str
    roles_sein_stage: str = "INHERITED"
    member_count_sein: float = 4.3
    rol_sein_portal_tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "portal_scope"])
    rol_sein_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_scope_score_sein(self, weight: float = 1.68) -> float:
        """Evaluate sein weighted member_count score for PortalScope."""
        rol_sein_portal_raw = (self.member_count_sein * weight) + 1.3
        rol_sein_portal_clamped = max(3.0, min(170.0, rol_sein_portal_raw))
        return round(rol_sein_portal_clamped, 4)

    def validate_portal_scope_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PortalScope security_interceptor invariants and member_count bounds [3.0, 170.0]."""
        rol_sein_portal_issues: List[str] = []
        if not self.portal_scope_id:
            rol_sein_portal_issues.append("ROL-sein-02: missing portal_scope_id")
        if self.member_count_sein < 3.0 or self.member_count_sein > 170.0:
            rol_sein_portal_issues.append(f"ROL-sein-02: member_count={self.member_count_sein} outside [3.0, 170.0]")
        if self.roles_sein_stage not in ROL_SECURITY_INTERCEPTOR_STATES:
            rol_sein_portal_issues.append(f"ROL-sein-02: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_portal_issues) == 0, rol_sein_portal_issues


class RolesSecurityInterceptorPortalScopeProcessor:
    """Security Boundary Interceptor processor for PortalScope within Roles (ROL)."""

    ROL_PORTAL_SCOPE_LIMIT = 170
    ROL_PORTAL_SCOPE_FACTOR = 1.68

    def __init__(self):
        self._rol_sein_portal_registry: Dict[str, RolesSecurityInterceptorPortalScopeRecord] = {}
        self._rol_sein_portal_audit: List[str] = []

    def upsert_portal_scope_sein(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesSecurityInterceptorPortalScopeRecord:
        """Create or update PortalScope record with member_count in security_interceptor."""
        rol_sein_portal_rec = RolesSecurityInterceptorPortalScopeRecord(
            portal_scope_id=rec_id,
            roles_sein_stage=stage,
            member_count_sein=float(value),
        )
        self._rol_sein_portal_registry[rec_id] = rol_sein_portal_rec
        self._rol_sein_portal_audit.append(f"ROL:sein:PortalScope:{rec_id}={value:.2f}")
        return rol_sein_portal_rec

    def evaluate_portal_scope_cohort(self, rol_sein_portal_samples: List[float]) -> Dict[str, Any]:
        """Compute PortalScope cohort dispersion and z-score outlier count."""
        if not rol_sein_portal_samples:
            return {"entity": "PortalScope", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rol_sein_portal_scaled = [round((v * self.ROL_PORTAL_SCOPE_FACTOR) + 1.3, 4) for v in rol_sein_portal_samples]
        rol_sein_portal_n = len(rol_sein_portal_scaled)
        rol_sein_portal_mean = sum(rol_sein_portal_scaled) / float(rol_sein_portal_n)
        rol_sein_portal_var = sum((x - rol_sein_portal_mean) ** 2 for x in rol_sein_portal_scaled) / float(rol_sein_portal_n)
        rol_sein_portal_std = math.sqrt(rol_sein_portal_var) or 1e-6
        rol_sein_portal_outliers = sum(1 for x in rol_sein_portal_scaled if abs(x - rol_sein_portal_mean) > 2.0 * rol_sein_portal_std)
        return {
            "entity": "PortalScope",
            "metric": "member_count",
            "count": rol_sein_portal_n,
            "mean": round(rol_sein_portal_mean, 4),
            "std_dev": round(rol_sein_portal_std, 4),
            "outliers": rol_sein_portal_outliers,
        }

    def filter_portal_scope_above_sein(self, min_member_count: float = 6.5) -> List[RolesSecurityInterceptorPortalScopeRecord]:
        """Return PortalScope records in security_interceptor where member_count_sein >= threshold."""
        return [r for r in self._rol_sein_portal_registry.values() if r.member_count_sein >= min_member_count]

    def export_portal_scope_snapshot_sein(self) -> str:
        """Serialize PortalScope security_interceptor registry state as JSON snapshot."""
        rol_sein_portal_rows = [
            {
                "id": r.portal_scope_id,
                "stage": r.roles_sein_stage,
                "member_count": r.member_count_sein,
                "score": r.compute_portal_scope_score_sein(),
            }
            for r in self._rol_sein_portal_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "security_interceptor", "entity": "PortalScope", "rows": rol_sein_portal_rows}, indent=2)

@dataclass
class RolesSecurityInterceptorInheritEdgeRecord:
    """Security Boundary Interceptor record for InheritEdge in Roles (ROL)."""
    inherit_edge_id: str
    roles_sein_stage: str = "ASSIGNED"
    perm_density_sein: float = 16.8
    rol_sein_inheri_tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "inherit_edge"])
    rol_sein_inheri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inherit_edge_score_sein(self, weight: float = 1.0) -> float:
        """Evaluate sein weighted perm_density score for InheritEdge."""
        rol_sein_inheri_raw = (self.perm_density_sein * weight) + 2.8
        rol_sein_inheri_clamped = max(14.0, min(199.0, rol_sein_inheri_raw))
        return round(rol_sein_inheri_clamped, 4)

    def validate_inherit_edge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InheritEdge security_interceptor invariants and perm_density bounds [14.0, 199.0]."""
        rol_sein_inheri_issues: List[str] = []
        if not self.inherit_edge_id:
            rol_sein_inheri_issues.append("ROL-sein-03: missing inherit_edge_id")
        if self.perm_density_sein < 14.0 or self.perm_density_sein > 199.0:
            rol_sein_inheri_issues.append(f"ROL-sein-03: perm_density={self.perm_density_sein} outside [14.0, 199.0]")
        if self.roles_sein_stage not in ROL_SECURITY_INTERCEPTOR_STATES:
            rol_sein_inheri_issues.append(f"ROL-sein-03: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_inheri_issues) == 0, rol_sein_inheri_issues


class RolesSecurityInterceptorInheritEdgeProcessor:
    """Security Boundary Interceptor processor for InheritEdge within Roles (ROL)."""

    ROL_INHERIT_EDGE_LIMIT = 199
    ROL_INHERIT_EDGE_FACTOR = 1.0

    def __init__(self):
        self._rol_sein_inheri_registry: Dict[str, RolesSecurityInterceptorInheritEdgeRecord] = {}
        self._rol_sein_inheri_audit: List[str] = []

    def upsert_inherit_edge_sein(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> RolesSecurityInterceptorInheritEdgeRecord:
        """Create or update InheritEdge record with perm_density in security_interceptor."""
        rol_sein_inheri_rec = RolesSecurityInterceptorInheritEdgeRecord(
            inherit_edge_id=rec_id,
            roles_sein_stage=stage,
            perm_density_sein=float(value),
        )
        self._rol_sein_inheri_registry[rec_id] = rol_sein_inheri_rec
        self._rol_sein_inheri_audit.append(f"ROL:sein:InheritEdge:{rec_id}={value:.2f}")
        return rol_sein_inheri_rec

    def smooth_inherit_edge_series(self, rol_sein_inheri_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over InheritEdge perm_density time series."""
        if not rol_sein_inheri_series:
            return {"entity": "InheritEdge", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        rol_sein_inheri_ema = rol_sein_inheri_series[0] * self.ROL_INHERIT_EDGE_FACTOR
        rol_sein_inheri_prev = rol_sein_inheri_ema
        for rol_sein_inheri_pt in rol_sein_inheri_series[1:]:
            rol_sein_inheri_prev = rol_sein_inheri_ema
            rol_sein_inheri_adj = (rol_sein_inheri_pt * self.ROL_INHERIT_EDGE_FACTOR) + 2.8
            rol_sein_inheri_ema = (alpha * rol_sein_inheri_adj) + ((1.0 - alpha) * rol_sein_inheri_ema)
        return {
            "entity": "InheritEdge",
            "metric": "perm_density",
            "ema": round(rol_sein_inheri_ema, 4),
            "slope": round(rol_sein_inheri_ema - rol_sein_inheri_prev, 4),
        }

    def filter_inherit_edge_above_sein(self, min_perm_density: float = 21.0) -> List[RolesSecurityInterceptorInheritEdgeRecord]:
        """Return InheritEdge records in security_interceptor where perm_density_sein >= threshold."""
        return [r for r in self._rol_sein_inheri_registry.values() if r.perm_density_sein >= min_perm_density]

    def export_inherit_edge_snapshot_sein(self) -> str:
        """Serialize InheritEdge security_interceptor registry state as JSON snapshot."""
        rol_sein_inheri_rows = [
            {
                "id": r.inherit_edge_id,
                "stage": r.roles_sein_stage,
                "perm_density": r.perm_density_sein,
                "score": r.compute_inherit_edge_score_sein(),
            }
            for r in self._rol_sein_inheri_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "security_interceptor", "entity": "InheritEdge", "rows": rol_sein_inheri_rows}, indent=2)

@dataclass
class RolesSecurityInterceptorGuardPolicyRecord:
    """Security Boundary Interceptor record for GuardPolicy in Roles (ROL)."""
    guard_policy_id: str
    roles_sein_stage: str = "FROZEN"
    conflict_num_sein: float = 29.3
    rol_sein_guard__tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "guard_policy"])
    rol_sein_guard__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_guard_policy_score_sein(self, weight: float = 1.17) -> float:
        """Evaluate sein weighted conflict_num score for GuardPolicy."""
        rol_sein_guard__raw = (self.conflict_num_sein * weight) + 4.3
        rol_sein_guard__clamped = max(25.0, min(78.0, rol_sein_guard__raw))
        return round(rol_sein_guard__clamped, 4)

    def validate_guard_policy_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GuardPolicy security_interceptor invariants and conflict_num bounds [25.0, 78.0]."""
        rol_sein_guard__issues: List[str] = []
        if not self.guard_policy_id:
            rol_sein_guard__issues.append("ROL-sein-04: missing guard_policy_id")
        if self.conflict_num_sein < 25.0 or self.conflict_num_sein > 78.0:
            rol_sein_guard__issues.append(f"ROL-sein-04: conflict_num={self.conflict_num_sein} outside [25.0, 78.0]")
        if self.roles_sein_stage not in ROL_SECURITY_INTERCEPTOR_STATES:
            rol_sein_guard__issues.append(f"ROL-sein-04: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_guard__issues) == 0, rol_sein_guard__issues


class RolesSecurityInterceptorGuardPolicyProcessor:
    """Security Boundary Interceptor processor for GuardPolicy within Roles (ROL)."""

    ROL_GUARD_POLICY_LIMIT = 78
    ROL_GUARD_POLICY_FACTOR = 1.17

    def __init__(self):
        self._rol_sein_guard__registry: Dict[str, RolesSecurityInterceptorGuardPolicyRecord] = {}
        self._rol_sein_guard__audit: List[str] = []

    def upsert_guard_policy_sein(self, rec_id: str, value: float, stage: str = "FROZEN") -> RolesSecurityInterceptorGuardPolicyRecord:
        """Create or update GuardPolicy record with conflict_num in security_interceptor."""
        rol_sein_guard__rec = RolesSecurityInterceptorGuardPolicyRecord(
            guard_policy_id=rec_id,
            roles_sein_stage=stage,
            conflict_num_sein=float(value),
        )
        self._rol_sein_guard__registry[rec_id] = rol_sein_guard__rec
        self._rol_sein_guard__audit.append(f"ROL:sein:GuardPolicy:{rec_id}={value:.2f}")
        return rol_sein_guard__rec

    def quantiles_guard_policy_band(self, rol_sein_guard__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GuardPolicy conflict_num."""
        if not rol_sein_guard__values:
            return {"entity": "GuardPolicy", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rol_sein_guard__sorted = sorted(round(v * self.ROL_GUARD_POLICY_FACTOR + 4.3, 4) for v in rol_sein_guard__values)
        rol_sein_guard__k = len(rol_sein_guard__sorted) - 1
        rol_sein_guard__p25 = rol_sein_guard__sorted[int(0.25 * rol_sein_guard__k)]
        rol_sein_guard__p50 = rol_sein_guard__sorted[int(0.50 * rol_sein_guard__k)]
        rol_sein_guard__p90 = rol_sein_guard__sorted[int(0.90 * rol_sein_guard__k)]
        return {
            "entity": "GuardPolicy",
            "metric": "conflict_num",
            "p25": rol_sein_guard__p25,
            "p50": rol_sein_guard__p50,
            "p90": rol_sein_guard__p90,
        }

    def filter_guard_policy_above_sein(self, min_conflict_num: float = 35.5) -> List[RolesSecurityInterceptorGuardPolicyRecord]:
        """Return GuardPolicy records in security_interceptor where conflict_num_sein >= threshold."""
        return [r for r in self._rol_sein_guard__registry.values() if r.conflict_num_sein >= min_conflict_num]

    def export_guard_policy_snapshot_sein(self) -> str:
        """Serialize GuardPolicy security_interceptor registry state as JSON snapshot."""
        rol_sein_guard__rows = [
            {
                "id": r.guard_policy_id,
                "stage": r.roles_sein_stage,
                "conflict_num": r.conflict_num_sein,
                "score": r.compute_guard_policy_score_sein(),
            }
            for r in self._rol_sein_guard__registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "security_interceptor", "entity": "GuardPolicy", "rows": rol_sein_guard__rows}, indent=2)

@dataclass
class RolesSecurityInterceptorAssignmentAuditRecord:
    """Security Boundary Interceptor record for AssignmentAudit in Roles (ROL)."""
    assignment_audit_id: str
    roles_sein_stage: str = "DEFINED"
    depth_hops_sein: float = 12.1
    rol_sein_assign_tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "assignment_audit"])
    rol_sein_assign_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_assignment_audit_score_sein(self, weight: float = 1.34) -> float:
        """Evaluate sein weighted depth_hops score for AssignmentAudit."""
        rol_sein_assign_raw = (self.depth_hops_sein * weight) + 1.1
        rol_sein_assign_clamped = max(11.0, min(107.0, rol_sein_assign_raw))
        return round(rol_sein_assign_clamped, 4)

    def validate_assignment_audit_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AssignmentAudit security_interceptor invariants and depth_hops bounds [11.0, 107.0]."""
        rol_sein_assign_issues: List[str] = []
        if not self.assignment_audit_id:
            rol_sein_assign_issues.append("ROL-sein-05: missing assignment_audit_id")
        if self.depth_hops_sein < 11.0 or self.depth_hops_sein > 107.0:
            rol_sein_assign_issues.append(f"ROL-sein-05: depth_hops={self.depth_hops_sein} outside [11.0, 107.0]")
        if self.roles_sein_stage not in ROL_SECURITY_INTERCEPTOR_STATES:
            rol_sein_assign_issues.append(f"ROL-sein-05: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_assign_issues) == 0, rol_sein_assign_issues


class RolesSecurityInterceptorAssignmentAuditProcessor:
    """Security Boundary Interceptor processor for AssignmentAudit within Roles (ROL)."""

    ROL_ASSIGNMENT_AUDIT_LIMIT = 107
    ROL_ASSIGNMENT_AUDIT_FACTOR = 1.34

    def __init__(self):
        self._rol_sein_assign_registry: Dict[str, RolesSecurityInterceptorAssignmentAuditRecord] = {}
        self._rol_sein_assign_audit: List[str] = []

    def upsert_assignment_audit_sein(self, rec_id: str, value: float, stage: str = "DEFINED") -> RolesSecurityInterceptorAssignmentAuditRecord:
        """Create or update AssignmentAudit record with depth_hops in security_interceptor."""
        rol_sein_assign_rec = RolesSecurityInterceptorAssignmentAuditRecord(
            assignment_audit_id=rec_id,
            roles_sein_stage=stage,
            depth_hops_sein=float(value),
        )
        self._rol_sein_assign_registry[rec_id] = rol_sein_assign_rec
        self._rol_sein_assign_audit.append(f"ROL:sein:AssignmentAudit:{rec_id}={value:.2f}")
        return rol_sein_assign_rec

    def audit_assignment_audit_drift(self, rol_sein_assign_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AssignmentAudit threshold drift and integrity digest."""
        rol_sein_assign_breaches = [x for x in rol_sein_assign_obs if x < 11.0 or x > 107.0]
        rol_sein_assign_digest_src = f"ROL:sein:AssignmentAudit:{len(rol_sein_assign_obs)}:{len(rol_sein_assign_breaches)}"
        rol_sein_assign_digest = hashlib.sha256(rol_sein_assign_digest_src.encode("utf-8")).hexdigest()[:16]
        rol_sein_assign_ratio = round(len(rol_sein_assign_breaches) / float(len(rol_sein_assign_obs)), 4) if rol_sein_assign_obs else 0.0
        return {
            "entity": "AssignmentAudit",
            "total": len(rol_sein_assign_obs),
            "breaches": len(rol_sein_assign_breaches),
            "breach_ratio": rol_sein_assign_ratio,
            "digest": rol_sein_assign_digest,
        }

    def filter_assignment_audit_above_sein(self, min_depth_hops: float = 25.0) -> List[RolesSecurityInterceptorAssignmentAuditRecord]:
        """Return AssignmentAudit records in security_interceptor where depth_hops_sein >= threshold."""
        return [r for r in self._rol_sein_assign_registry.values() if r.depth_hops_sein >= min_depth_hops]

    def export_assignment_audit_snapshot_sein(self) -> str:
        """Serialize AssignmentAudit security_interceptor registry state as JSON snapshot."""
        rol_sein_assign_rows = [
            {
                "id": r.assignment_audit_id,
                "stage": r.roles_sein_stage,
                "depth_hops": r.depth_hops_sein,
                "score": r.compute_assignment_audit_score_sein(),
            }
            for r in self._rol_sein_assign_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "security_interceptor", "entity": "AssignmentAudit", "rows": rol_sein_assign_rows}, indent=2)

@dataclass
class RolesSecurityInterceptorDefaultSetRecord:
    """Security Boundary Interceptor record for DefaultSet in Roles (ROL)."""
    default_set_id: str
    roles_sein_stage: str = "INHERITED"
    member_count_sein: float = 24.6
    rol_sein_defaul_tags: List[str] = field(default_factory=lambda: ["ROL", "sein", "default_set"])
    rol_sein_defaul_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_default_set_score_sein(self, weight: float = 1.51) -> float:
        """Evaluate sein weighted member_count score for DefaultSet."""
        rol_sein_defaul_raw = (self.member_count_sein * weight) + 2.6
        rol_sein_defaul_clamped = max(22.0, min(136.0, rol_sein_defaul_raw))
        return round(rol_sein_defaul_clamped, 4)

    def validate_default_set_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DefaultSet security_interceptor invariants and member_count bounds [22.0, 136.0]."""
        rol_sein_defaul_issues: List[str] = []
        if not self.default_set_id:
            rol_sein_defaul_issues.append("ROL-sein-06: missing default_set_id")
        if self.member_count_sein < 22.0 or self.member_count_sein > 136.0:
            rol_sein_defaul_issues.append(f"ROL-sein-06: member_count={self.member_count_sein} outside [22.0, 136.0]")
        if self.roles_sein_stage not in ROL_SECURITY_INTERCEPTOR_STATES:
            rol_sein_defaul_issues.append(f"ROL-sein-06: invalid stage {self.roles_sein_stage}")
        return len(rol_sein_defaul_issues) == 0, rol_sein_defaul_issues


class RolesSecurityInterceptorDefaultSetProcessor:
    """Security Boundary Interceptor processor for DefaultSet within Roles (ROL)."""

    ROL_DEFAULT_SET_LIMIT = 136
    ROL_DEFAULT_SET_FACTOR = 1.51

    def __init__(self):
        self._rol_sein_defaul_registry: Dict[str, RolesSecurityInterceptorDefaultSetRecord] = {}
        self._rol_sein_defaul_audit: List[str] = []

    def upsert_default_set_sein(self, rec_id: str, value: float, stage: str = "INHERITED") -> RolesSecurityInterceptorDefaultSetRecord:
        """Create or update DefaultSet record with member_count in security_interceptor."""
        rol_sein_defaul_rec = RolesSecurityInterceptorDefaultSetRecord(
            default_set_id=rec_id,
            roles_sein_stage=stage,
            member_count_sein=float(value),
        )
        self._rol_sein_defaul_registry[rec_id] = rol_sein_defaul_rec
        self._rol_sein_defaul_audit.append(f"ROL:sein:DefaultSet:{rec_id}={value:.2f}")
        return rol_sein_defaul_rec

    def entropy_default_set_buckets(self, rol_sein_defaul_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DefaultSet."""
        if not rol_sein_defaul_points:
            return {"entity": "DefaultSet", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        rol_sein_defaul_lo, rol_sein_defaul_hi = min(rol_sein_defaul_points), max(rol_sein_defaul_points)
        rol_sein_defaul_span = (rol_sein_defaul_hi - rol_sein_defaul_lo) or 1.0
        rol_sein_defaul_hist = [0] * bins
        for rol_sein_defaul_p in rol_sein_defaul_points:
            rol_sein_defaul_bi = min(bins - 1, int(((rol_sein_defaul_p - rol_sein_defaul_lo) / rol_sein_defaul_span) * bins))
            rol_sein_defaul_hist[rol_sein_defaul_bi] += 1
        rol_sein_defaul_tot = float(len(rol_sein_defaul_points))
        rol_sein_defaul_ent = -sum((c / rol_sein_defaul_tot) * math.log2(c / rol_sein_defaul_tot) for c in rol_sein_defaul_hist if c > 0)
        return {
            "entity": "DefaultSet",
            "bins": rol_sein_defaul_hist,
            "entropy": round(rol_sein_defaul_ent, 4),
        }

    def filter_default_set_above_sein(self, min_member_count: float = 39.5) -> List[RolesSecurityInterceptorDefaultSetRecord]:
        """Return DefaultSet records in security_interceptor where member_count_sein >= threshold."""
        return [r for r in self._rol_sein_defaul_registry.values() if r.member_count_sein >= min_member_count]

    def export_default_set_snapshot_sein(self) -> str:
        """Serialize DefaultSet security_interceptor registry state as JSON snapshot."""
        rol_sein_defaul_rows = [
            {
                "id": r.default_set_id,
                "stage": r.roles_sein_stage,
                "member_count": r.member_count_sein,
                "score": r.compute_default_set_score_sein(),
            }
            for r in self._rol_sein_defaul_registry.values()
        ]
        return json.dumps({"domain": "roles", "module": "security_interceptor", "entity": "DefaultSet", "rows": rol_sein_defaul_rows}, indent=2)
