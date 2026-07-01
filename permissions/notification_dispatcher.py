"""Enterprise LMS Permissions: Alert & Notification Dispatcher.

Domain Code: PRM | Module: permissions.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
PRM_NOTIFICATION_DISPATCHER_SEED = 370
PRM_NOTIFICATION_DISPATCHER_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_NOTIFICATION_DISPATCHER_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsNotificationDispatcherDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.45
    scope_depth: float = 1.5
    grant_count: float = 20.0
    deny_ratio: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_notification_dispatcher_370"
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

class PermissionsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Permissions (PRM)."""

    def __init__(self, capacity: int = 470):
        self.capacity = capacity
        self._permissions_notification_dispatcher_items: Dict[str, PermissionsNotificationDispatcherDescriptor] = {}
        self._permissions_notification_dispatcher_events: List[str] = []

    def register_scope_matrix_prm(self, item: PermissionsNotificationDispatcherDescriptor) -> PermissionsNotificationDispatcherDescriptor:
        """Register ScopeMatrix descriptor inside Permissions notification_dispatcher."""
        uid = item.permissions_uid
        self._permissions_notification_dispatcher_items[uid] = item
        self._permissions_notification_dispatcher_events.append(f"PRM:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_role_binding_prm(self) -> Dict[str, Any]:
        """Summarize eval_micros and scope_depth across registered RoleBinding records."""
        items = list(self._permissions_notification_dispatcher_items.values())
        if not items:
            return {"domain": "permissions", "archetype": "notification_dispatcher", "count": 0, "eval_micros_avg": 0.0}
        avg_m0 = sum(getattr(it, "eval_micros", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scope_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "permissions",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "eval_micros_avg": round(avg_m0, 4),
            "scope_depth_avg": round(avg_m1, 4),
        }

@dataclass
class PermissionsNotificationDispatcherScopeMatrixRecord:
    """Alert & Notification Dispatcher record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_nodi_stage: str = "EVALUATED"
    eval_micros_nodi: float = 23.9
    prm_nodi_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "nodi", "scope_matrix"])
    prm_nodi_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_nodi(self, weight: float = 1.3) -> float:
        """Evaluate nodi weighted eval_micros score for ScopeMatrix."""
        prm_nodi_scope__raw = (self.eval_micros_nodi * weight) + 2.9
        prm_nodi_scope__clamped = max(21.0, min(120.0, prm_nodi_scope__raw))
        return round(prm_nodi_scope__clamped, 4)

    def validate_scope_matrix_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix notification_dispatcher invariants and eval_micros bounds [21.0, 120.0]."""
        prm_nodi_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_nodi_scope__issues.append("PRM-nodi-01: missing scope_matrix_id")
        if self.eval_micros_nodi < 21.0 or self.eval_micros_nodi > 120.0:
            prm_nodi_scope__issues.append(f"PRM-nodi-01: eval_micros={self.eval_micros_nodi} outside [21.0, 120.0]")
        if self.permissions_nodi_stage not in PRM_NOTIFICATION_DISPATCHER_STATES:
            prm_nodi_scope__issues.append(f"PRM-nodi-01: invalid stage {self.permissions_nodi_stage}")
        return len(prm_nodi_scope__issues) == 0, prm_nodi_scope__issues


class PermissionsNotificationDispatcherScopeMatrixProcessor:
    """Alert & Notification Dispatcher processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 120
    PRM_SCOPE_MATRIX_FACTOR = 1.3

    def __init__(self):
        self._prm_nodi_scope__registry: Dict[str, PermissionsNotificationDispatcherScopeMatrixRecord] = {}
        self._prm_nodi_scope__audit: List[str] = []

    def upsert_scope_matrix_nodi(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsNotificationDispatcherScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in notification_dispatcher."""
        prm_nodi_scope__rec = PermissionsNotificationDispatcherScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_nodi_stage=stage,
            eval_micros_nodi=float(value),
        )
        self._prm_nodi_scope__registry[rec_id] = prm_nodi_scope__rec
        self._prm_nodi_scope__audit.append(f"PRM:nodi:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_nodi_scope__rec

    def quantiles_scope_matrix_band(self, prm_nodi_scope__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScopeMatrix eval_micros."""
        if not prm_nodi_scope__values:
            return {"entity": "ScopeMatrix", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_nodi_scope__sorted = sorted(round(v * self.PRM_SCOPE_MATRIX_FACTOR + 2.9, 4) for v in prm_nodi_scope__values)
        prm_nodi_scope__k = len(prm_nodi_scope__sorted) - 1
        prm_nodi_scope__p25 = prm_nodi_scope__sorted[int(0.25 * prm_nodi_scope__k)]
        prm_nodi_scope__p50 = prm_nodi_scope__sorted[int(0.50 * prm_nodi_scope__k)]
        prm_nodi_scope__p90 = prm_nodi_scope__sorted[int(0.90 * prm_nodi_scope__k)]
        return {
            "entity": "ScopeMatrix",
            "metric": "eval_micros",
            "p25": prm_nodi_scope__p25,
            "p50": prm_nodi_scope__p50,
            "p90": prm_nodi_scope__p90,
        }

    def filter_scope_matrix_above_nodi(self, min_eval_micros: float = 21.0) -> List[PermissionsNotificationDispatcherScopeMatrixRecord]:
        """Return ScopeMatrix records in notification_dispatcher where eval_micros_nodi >= threshold."""
        return [r for r in self._prm_nodi_scope__registry.values() if r.eval_micros_nodi >= min_eval_micros]

    def export_scope_matrix_snapshot_nodi(self) -> str:
        """Serialize ScopeMatrix notification_dispatcher registry state as JSON snapshot."""
        prm_nodi_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_nodi_stage,
                "eval_micros": r.eval_micros_nodi,
                "score": r.compute_scope_matrix_score_nodi(),
            }
            for r in self._prm_nodi_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "notification_dispatcher", "entity": "ScopeMatrix", "rows": prm_nodi_scope__rows}, indent=2)

@dataclass
class PermissionsNotificationDispatcherRoleBindingRecord:
    """Alert & Notification Dispatcher record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_nodi_stage: str = "GRANTED"
    scope_depth_nodi: float = 9.3
    prm_nodi_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "nodi", "role_binding"])
    prm_nodi_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_nodi(self, weight: float = 1.47) -> float:
        """Evaluate nodi weighted scope_depth score for RoleBinding."""
        prm_nodi_role_b_raw = (self.scope_depth_nodi * weight) + 2.3
        prm_nodi_role_b_clamped = max(7.0, min(149.0, prm_nodi_role_b_raw))
        return round(prm_nodi_role_b_clamped, 4)

    def validate_role_binding_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding notification_dispatcher invariants and scope_depth bounds [7.0, 149.0]."""
        prm_nodi_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_nodi_role_b_issues.append("PRM-nodi-02: missing role_binding_id")
        if self.scope_depth_nodi < 7.0 or self.scope_depth_nodi > 149.0:
            prm_nodi_role_b_issues.append(f"PRM-nodi-02: scope_depth={self.scope_depth_nodi} outside [7.0, 149.0]")
        if self.permissions_nodi_stage not in PRM_NOTIFICATION_DISPATCHER_STATES:
            prm_nodi_role_b_issues.append(f"PRM-nodi-02: invalid stage {self.permissions_nodi_stage}")
        return len(prm_nodi_role_b_issues) == 0, prm_nodi_role_b_issues


class PermissionsNotificationDispatcherRoleBindingProcessor:
    """Alert & Notification Dispatcher processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 149
    PRM_ROLE_BINDING_FACTOR = 1.47

    def __init__(self):
        self._prm_nodi_role_b_registry: Dict[str, PermissionsNotificationDispatcherRoleBindingRecord] = {}
        self._prm_nodi_role_b_audit: List[str] = []

    def upsert_role_binding_nodi(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsNotificationDispatcherRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in notification_dispatcher."""
        prm_nodi_role_b_rec = PermissionsNotificationDispatcherRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_nodi_stage=stage,
            scope_depth_nodi=float(value),
        )
        self._prm_nodi_role_b_registry[rec_id] = prm_nodi_role_b_rec
        self._prm_nodi_role_b_audit.append(f"PRM:nodi:RoleBinding:{rec_id}={value:.2f}")
        return prm_nodi_role_b_rec

    def audit_role_binding_drift(self, prm_nodi_role_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleBinding threshold drift and integrity digest."""
        prm_nodi_role_b_breaches = [x for x in prm_nodi_role_b_obs if x < 7.0 or x > 149.0]
        prm_nodi_role_b_digest_src = f"PRM:nodi:RoleBinding:{len(prm_nodi_role_b_obs)}:{len(prm_nodi_role_b_breaches)}"
        prm_nodi_role_b_digest = hashlib.sha256(prm_nodi_role_b_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_nodi_role_b_ratio = round(len(prm_nodi_role_b_breaches) / float(len(prm_nodi_role_b_obs)), 4) if prm_nodi_role_b_obs else 0.0
        return {
            "entity": "RoleBinding",
            "total": len(prm_nodi_role_b_obs),
            "breaches": len(prm_nodi_role_b_breaches),
            "breach_ratio": prm_nodi_role_b_ratio,
            "digest": prm_nodi_role_b_digest,
        }

    def filter_role_binding_above_nodi(self, min_scope_depth: float = 10.5) -> List[PermissionsNotificationDispatcherRoleBindingRecord]:
        """Return RoleBinding records in notification_dispatcher where scope_depth_nodi >= threshold."""
        return [r for r in self._prm_nodi_role_b_registry.values() if r.scope_depth_nodi >= min_scope_depth]

    def export_role_binding_snapshot_nodi(self) -> str:
        """Serialize RoleBinding notification_dispatcher registry state as JSON snapshot."""
        prm_nodi_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_nodi_stage,
                "scope_depth": r.scope_depth_nodi,
                "score": r.compute_role_binding_score_nodi(),
            }
            for r in self._prm_nodi_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "notification_dispatcher", "entity": "RoleBinding", "rows": prm_nodi_role_b_rows}, indent=2)

@dataclass
class PermissionsNotificationDispatcherBoundaryGuardRecord:
    """Alert & Notification Dispatcher record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_nodi_stage: str = "RESTRICTED"
    grant_count_nodi: float = 19.7
    prm_nodi_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "nodi", "boundary_guard"])
    prm_nodi_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_nodi(self, weight: float = 1.64) -> float:
        """Evaluate nodi weighted grant_count score for BoundaryGuard."""
        prm_nodi_bounda_raw = (self.grant_count_nodi * weight) + 1.7
        prm_nodi_bounda_clamped = max(18.0, min(178.0, prm_nodi_bounda_raw))
        return round(prm_nodi_bounda_clamped, 4)

    def validate_boundary_guard_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard notification_dispatcher invariants and grant_count bounds [18.0, 178.0]."""
        prm_nodi_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_nodi_bounda_issues.append("PRM-nodi-03: missing boundary_guard_id")
        if self.grant_count_nodi < 18.0 or self.grant_count_nodi > 178.0:
            prm_nodi_bounda_issues.append(f"PRM-nodi-03: grant_count={self.grant_count_nodi} outside [18.0, 178.0]")
        if self.permissions_nodi_stage not in PRM_NOTIFICATION_DISPATCHER_STATES:
            prm_nodi_bounda_issues.append(f"PRM-nodi-03: invalid stage {self.permissions_nodi_stage}")
        return len(prm_nodi_bounda_issues) == 0, prm_nodi_bounda_issues


class PermissionsNotificationDispatcherBoundaryGuardProcessor:
    """Alert & Notification Dispatcher processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 178
    PRM_BOUNDARY_GUARD_FACTOR = 1.64

    def __init__(self):
        self._prm_nodi_bounda_registry: Dict[str, PermissionsNotificationDispatcherBoundaryGuardRecord] = {}
        self._prm_nodi_bounda_audit: List[str] = []

    def upsert_boundary_guard_nodi(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsNotificationDispatcherBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in notification_dispatcher."""
        prm_nodi_bounda_rec = PermissionsNotificationDispatcherBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_nodi_stage=stage,
            grant_count_nodi=float(value),
        )
        self._prm_nodi_bounda_registry[rec_id] = prm_nodi_bounda_rec
        self._prm_nodi_bounda_audit.append(f"PRM:nodi:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_nodi_bounda_rec

    def entropy_boundary_guard_buckets(self, prm_nodi_bounda_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for BoundaryGuard."""
        if not prm_nodi_bounda_points:
            return {"entity": "BoundaryGuard", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        prm_nodi_bounda_lo, prm_nodi_bounda_hi = min(prm_nodi_bounda_points), max(prm_nodi_bounda_points)
        prm_nodi_bounda_span = (prm_nodi_bounda_hi - prm_nodi_bounda_lo) or 1.0
        prm_nodi_bounda_hist = [0] * bins
        for prm_nodi_bounda_p in prm_nodi_bounda_points:
            prm_nodi_bounda_bi = min(bins - 1, int(((prm_nodi_bounda_p - prm_nodi_bounda_lo) / prm_nodi_bounda_span) * bins))
            prm_nodi_bounda_hist[prm_nodi_bounda_bi] += 1
        prm_nodi_bounda_tot = float(len(prm_nodi_bounda_points))
        prm_nodi_bounda_ent = -sum((c / prm_nodi_bounda_tot) * math.log2(c / prm_nodi_bounda_tot) for c in prm_nodi_bounda_hist if c > 0)
        return {
            "entity": "BoundaryGuard",
            "bins": prm_nodi_bounda_hist,
            "entropy": round(prm_nodi_bounda_ent, 4),
        }

    def filter_boundary_guard_above_nodi(self, min_grant_count: float = 25.0) -> List[PermissionsNotificationDispatcherBoundaryGuardRecord]:
        """Return BoundaryGuard records in notification_dispatcher where grant_count_nodi >= threshold."""
        return [r for r in self._prm_nodi_bounda_registry.values() if r.grant_count_nodi >= min_grant_count]

    def export_boundary_guard_snapshot_nodi(self) -> str:
        """Serialize BoundaryGuard notification_dispatcher registry state as JSON snapshot."""
        prm_nodi_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_nodi_stage,
                "grant_count": r.grant_count_nodi,
                "score": r.compute_boundary_guard_score_nodi(),
            }
            for r in self._prm_nodi_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "notification_dispatcher", "entity": "BoundaryGuard", "rows": prm_nodi_bounda_rows}, indent=2)

@dataclass
class PermissionsNotificationDispatcherPolicyTupleRecord:
    """Alert & Notification Dispatcher record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_nodi_stage: str = "REVOKED"
    deny_ratio_nodi: float = 5.1
    prm_nodi_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "nodi", "policy_tuple"])
    prm_nodi_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_nodi(self, weight: float = 1.81) -> float:
        """Evaluate nodi weighted deny_ratio score for PolicyTuple."""
        prm_nodi_policy_raw = (self.deny_ratio_nodi * weight) + 1.1
        prm_nodi_policy_clamped = max(4.0, min(57.0, prm_nodi_policy_raw))
        return round(prm_nodi_policy_clamped, 4)

    def validate_policy_tuple_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple notification_dispatcher invariants and deny_ratio bounds [4.0, 57.0]."""
        prm_nodi_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_nodi_policy_issues.append("PRM-nodi-04: missing policy_tuple_id")
        if self.deny_ratio_nodi < 4.0 or self.deny_ratio_nodi > 57.0:
            prm_nodi_policy_issues.append(f"PRM-nodi-04: deny_ratio={self.deny_ratio_nodi} outside [4.0, 57.0]")
        if self.permissions_nodi_stage not in PRM_NOTIFICATION_DISPATCHER_STATES:
            prm_nodi_policy_issues.append(f"PRM-nodi-04: invalid stage {self.permissions_nodi_stage}")
        return len(prm_nodi_policy_issues) == 0, prm_nodi_policy_issues


class PermissionsNotificationDispatcherPolicyTupleProcessor:
    """Alert & Notification Dispatcher processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 57
    PRM_POLICY_TUPLE_FACTOR = 1.81

    def __init__(self):
        self._prm_nodi_policy_registry: Dict[str, PermissionsNotificationDispatcherPolicyTupleRecord] = {}
        self._prm_nodi_policy_audit: List[str] = []

    def upsert_policy_tuple_nodi(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsNotificationDispatcherPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in notification_dispatcher."""
        prm_nodi_policy_rec = PermissionsNotificationDispatcherPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_nodi_stage=stage,
            deny_ratio_nodi=float(value),
        )
        self._prm_nodi_policy_registry[rec_id] = prm_nodi_policy_rec
        self._prm_nodi_policy_audit.append(f"PRM:nodi:PolicyTuple:{rec_id}={value:.2f}")
        return prm_nodi_policy_rec

    def evaluate_policy_tuple_cohort(self, prm_nodi_policy_samples: List[float]) -> Dict[str, Any]:
        """Compute PolicyTuple cohort dispersion and z-score outlier count."""
        if not prm_nodi_policy_samples:
            return {"entity": "PolicyTuple", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        prm_nodi_policy_scaled = [round((v * self.PRM_POLICY_TUPLE_FACTOR) + 1.1, 4) for v in prm_nodi_policy_samples]
        prm_nodi_policy_n = len(prm_nodi_policy_scaled)
        prm_nodi_policy_mean = sum(prm_nodi_policy_scaled) / float(prm_nodi_policy_n)
        prm_nodi_policy_var = sum((x - prm_nodi_policy_mean) ** 2 for x in prm_nodi_policy_scaled) / float(prm_nodi_policy_n)
        prm_nodi_policy_std = math.sqrt(prm_nodi_policy_var) or 1e-6
        prm_nodi_policy_outliers = sum(1 for x in prm_nodi_policy_scaled if abs(x - prm_nodi_policy_mean) > 2.0 * prm_nodi_policy_std)
        return {
            "entity": "PolicyTuple",
            "metric": "deny_ratio",
            "count": prm_nodi_policy_n,
            "mean": round(prm_nodi_policy_mean, 4),
            "std_dev": round(prm_nodi_policy_std, 4),
            "outliers": prm_nodi_policy_outliers,
        }

    def filter_policy_tuple_above_nodi(self, min_deny_ratio: float = 14.5) -> List[PermissionsNotificationDispatcherPolicyTupleRecord]:
        """Return PolicyTuple records in notification_dispatcher where deny_ratio_nodi >= threshold."""
        return [r for r in self._prm_nodi_policy_registry.values() if r.deny_ratio_nodi >= min_deny_ratio]

    def export_policy_tuple_snapshot_nodi(self) -> str:
        """Serialize PolicyTuple notification_dispatcher registry state as JSON snapshot."""
        prm_nodi_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_nodi_stage,
                "deny_ratio": r.deny_ratio_nodi,
                "score": r.compute_policy_tuple_score_nodi(),
            }
            for r in self._prm_nodi_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "notification_dispatcher", "entity": "PolicyTuple", "rows": prm_nodi_policy_rows}, indent=2)

@dataclass
class PermissionsNotificationDispatcherGrantOverrideRecord:
    """Alert & Notification Dispatcher record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_nodi_stage: str = "EVALUATED"
    eval_micros_nodi: float = 15.5
    prm_nodi_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "nodi", "grant_override"])
    prm_nodi_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_nodi(self, weight: float = 1.13) -> float:
        """Evaluate nodi weighted eval_micros score for GrantOverride."""
        prm_nodi_grant__raw = (self.eval_micros_nodi * weight) + 0.5
        prm_nodi_grant__clamped = max(15.0, min(86.0, prm_nodi_grant__raw))
        return round(prm_nodi_grant__clamped, 4)

    def validate_grant_override_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride notification_dispatcher invariants and eval_micros bounds [15.0, 86.0]."""
        prm_nodi_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_nodi_grant__issues.append("PRM-nodi-05: missing grant_override_id")
        if self.eval_micros_nodi < 15.0 or self.eval_micros_nodi > 86.0:
            prm_nodi_grant__issues.append(f"PRM-nodi-05: eval_micros={self.eval_micros_nodi} outside [15.0, 86.0]")
        if self.permissions_nodi_stage not in PRM_NOTIFICATION_DISPATCHER_STATES:
            prm_nodi_grant__issues.append(f"PRM-nodi-05: invalid stage {self.permissions_nodi_stage}")
        return len(prm_nodi_grant__issues) == 0, prm_nodi_grant__issues


class PermissionsNotificationDispatcherGrantOverrideProcessor:
    """Alert & Notification Dispatcher processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 86
    PRM_GRANT_OVERRIDE_FACTOR = 1.13

    def __init__(self):
        self._prm_nodi_grant__registry: Dict[str, PermissionsNotificationDispatcherGrantOverrideRecord] = {}
        self._prm_nodi_grant__audit: List[str] = []

    def upsert_grant_override_nodi(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsNotificationDispatcherGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in notification_dispatcher."""
        prm_nodi_grant__rec = PermissionsNotificationDispatcherGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_nodi_stage=stage,
            eval_micros_nodi=float(value),
        )
        self._prm_nodi_grant__registry[rec_id] = prm_nodi_grant__rec
        self._prm_nodi_grant__audit.append(f"PRM:nodi:GrantOverride:{rec_id}={value:.2f}")
        return prm_nodi_grant__rec

    def smooth_grant_override_series(self, prm_nodi_grant__series: List[float], alpha: float = 0.29) -> Dict[str, Any]:
        """Apply exponential smoothing over GrantOverride eval_micros time series."""
        if not prm_nodi_grant__series:
            return {"entity": "GrantOverride", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        prm_nodi_grant__ema = prm_nodi_grant__series[0] * self.PRM_GRANT_OVERRIDE_FACTOR
        prm_nodi_grant__prev = prm_nodi_grant__ema
        for prm_nodi_grant__pt in prm_nodi_grant__series[1:]:
            prm_nodi_grant__prev = prm_nodi_grant__ema
            prm_nodi_grant__adj = (prm_nodi_grant__pt * self.PRM_GRANT_OVERRIDE_FACTOR) + 0.5
            prm_nodi_grant__ema = (alpha * prm_nodi_grant__adj) + ((1.0 - alpha) * prm_nodi_grant__ema)
        return {
            "entity": "GrantOverride",
            "metric": "eval_micros",
            "ema": round(prm_nodi_grant__ema, 4),
            "slope": round(prm_nodi_grant__ema - prm_nodi_grant__prev, 4),
        }

    def filter_grant_override_above_nodi(self, min_eval_micros: float = 29.0) -> List[PermissionsNotificationDispatcherGrantOverrideRecord]:
        """Return GrantOverride records in notification_dispatcher where eval_micros_nodi >= threshold."""
        return [r for r in self._prm_nodi_grant__registry.values() if r.eval_micros_nodi >= min_eval_micros]

    def export_grant_override_snapshot_nodi(self) -> str:
        """Serialize GrantOverride notification_dispatcher registry state as JSON snapshot."""
        prm_nodi_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_nodi_stage,
                "eval_micros": r.eval_micros_nodi,
                "score": r.compute_grant_override_score_nodi(),
            }
            for r in self._prm_nodi_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "notification_dispatcher", "entity": "GrantOverride", "rows": prm_nodi_grant__rows}, indent=2)

@dataclass
class PermissionsNotificationDispatcherDenyCacheRecord:
    """Alert & Notification Dispatcher record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_nodi_stage: str = "GRANTED"
    scope_depth_nodi: float = 5.6
    prm_nodi_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "nodi", "deny_cache"])
    prm_nodi_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_nodi(self, weight: float = 1.3) -> float:
        """Evaluate nodi weighted scope_depth score for DenyCache."""
        prm_nodi_deny_c_raw = (self.scope_depth_nodi * weight) + 4.6
        prm_nodi_deny_c_clamped = max(1.0, min(115.0, prm_nodi_deny_c_raw))
        return round(prm_nodi_deny_c_clamped, 4)

    def validate_deny_cache_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache notification_dispatcher invariants and scope_depth bounds [1.0, 115.0]."""
        prm_nodi_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_nodi_deny_c_issues.append("PRM-nodi-06: missing deny_cache_id")
        if self.scope_depth_nodi < 1.0 or self.scope_depth_nodi > 115.0:
            prm_nodi_deny_c_issues.append(f"PRM-nodi-06: scope_depth={self.scope_depth_nodi} outside [1.0, 115.0]")
        if self.permissions_nodi_stage not in PRM_NOTIFICATION_DISPATCHER_STATES:
            prm_nodi_deny_c_issues.append(f"PRM-nodi-06: invalid stage {self.permissions_nodi_stage}")
        return len(prm_nodi_deny_c_issues) == 0, prm_nodi_deny_c_issues


class PermissionsNotificationDispatcherDenyCacheProcessor:
    """Alert & Notification Dispatcher processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 115
    PRM_DENY_CACHE_FACTOR = 1.3

    def __init__(self):
        self._prm_nodi_deny_c_registry: Dict[str, PermissionsNotificationDispatcherDenyCacheRecord] = {}
        self._prm_nodi_deny_c_audit: List[str] = []

    def upsert_deny_cache_nodi(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsNotificationDispatcherDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in notification_dispatcher."""
        prm_nodi_deny_c_rec = PermissionsNotificationDispatcherDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_nodi_stage=stage,
            scope_depth_nodi=float(value),
        )
        self._prm_nodi_deny_c_registry[rec_id] = prm_nodi_deny_c_rec
        self._prm_nodi_deny_c_audit.append(f"PRM:nodi:DenyCache:{rec_id}={value:.2f}")
        return prm_nodi_deny_c_rec

    def quantiles_deny_cache_band(self, prm_nodi_deny_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DenyCache scope_depth."""
        if not prm_nodi_deny_c_values:
            return {"entity": "DenyCache", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_nodi_deny_c_sorted = sorted(round(v * self.PRM_DENY_CACHE_FACTOR + 4.6, 4) for v in prm_nodi_deny_c_values)
        prm_nodi_deny_c_k = len(prm_nodi_deny_c_sorted) - 1
        prm_nodi_deny_c_p25 = prm_nodi_deny_c_sorted[int(0.25 * prm_nodi_deny_c_k)]
        prm_nodi_deny_c_p50 = prm_nodi_deny_c_sorted[int(0.50 * prm_nodi_deny_c_k)]
        prm_nodi_deny_c_p90 = prm_nodi_deny_c_sorted[int(0.90 * prm_nodi_deny_c_k)]
        return {
            "entity": "DenyCache",
            "metric": "scope_depth",
            "p25": prm_nodi_deny_c_p25,
            "p50": prm_nodi_deny_c_p50,
            "p90": prm_nodi_deny_c_p90,
        }

    def filter_deny_cache_above_nodi(self, min_scope_depth: float = 18.5) -> List[PermissionsNotificationDispatcherDenyCacheRecord]:
        """Return DenyCache records in notification_dispatcher where scope_depth_nodi >= threshold."""
        return [r for r in self._prm_nodi_deny_c_registry.values() if r.scope_depth_nodi >= min_scope_depth]

    def export_deny_cache_snapshot_nodi(self) -> str:
        """Serialize DenyCache notification_dispatcher registry state as JSON snapshot."""
        prm_nodi_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_nodi_stage,
                "scope_depth": r.scope_depth_nodi,
                "score": r.compute_deny_cache_score_nodi(),
            }
            for r in self._prm_nodi_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "notification_dispatcher", "entity": "DenyCache", "rows": prm_nodi_deny_c_rows}, indent=2)
