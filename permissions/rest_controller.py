"""Enterprise LMS Permissions: REST API Endpoint Controller.

Domain Code: PRM | Module: permissions.rest_controller
Implements request validation, route dispatch, and structured response envelopes for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_REST_CONTROLLER_VERSION = "2.6.4"
PRM_REST_CONTROLLER_SEED = 314
PRM_REST_CONTROLLER_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_REST_CONTROLLER_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsRestControllerDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.39
    scope_depth: float = 1.7
    grant_count: float = 54.0
    deny_ratio: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_rest_controller_314"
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

class PermissionsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Permissions (PRM)."""

    def __init__(self, capacity: int = 414):
        self.capacity = capacity
        self._permissions_rest_controller_items: Dict[str, PermissionsRestControllerDescriptor] = {}
        self._permissions_rest_controller_events: List[str] = []

    def register_scope_matrix_prm(self, item: PermissionsRestControllerDescriptor) -> PermissionsRestControllerDescriptor:
        """Register ScopeMatrix descriptor inside Permissions rest_controller."""
        uid = item.permissions_uid
        self._permissions_rest_controller_items[uid] = item
        self._permissions_rest_controller_events.append(f"PRM:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_role_binding_prm(self) -> Dict[str, Any]:
        """Summarize eval_micros and scope_depth across registered RoleBinding records."""
        items = list(self._permissions_rest_controller_items.values())
        if not items:
            return {"domain": "permissions", "archetype": "rest_controller", "count": 0, "eval_micros_avg": 0.0}
        avg_m0 = sum(getattr(it, "eval_micros", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scope_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "permissions",
            "archetype": "rest_controller",
            "count": len(items),
            "eval_micros_avg": round(avg_m0, 4),
            "scope_depth_avg": round(avg_m1, 4),
        }

@dataclass
class PermissionsRestControllerScopeMatrixRecord:
    """REST API Endpoint Controller record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_reco_stage: str = "EVALUATED"
    eval_micros_reco: float = 15.2
    prm_reco_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "reco", "scope_matrix"])
    prm_reco_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_reco(self, weight: float = 1.59) -> float:
        """Evaluate reco weighted eval_micros score for ScopeMatrix."""
        prm_reco_scope__raw = (self.eval_micros_reco * weight) + 0.2
        prm_reco_scope__clamped = max(15.0, min(64.0, prm_reco_scope__raw))
        return round(prm_reco_scope__clamped, 4)

    def validate_scope_matrix_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix rest_controller invariants and eval_micros bounds [15.0, 64.0]."""
        prm_reco_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_reco_scope__issues.append("PRM-reco-01: missing scope_matrix_id")
        if self.eval_micros_reco < 15.0 or self.eval_micros_reco > 64.0:
            prm_reco_scope__issues.append(f"PRM-reco-01: eval_micros={self.eval_micros_reco} outside [15.0, 64.0]")
        if self.permissions_reco_stage not in PRM_REST_CONTROLLER_STATES:
            prm_reco_scope__issues.append(f"PRM-reco-01: invalid stage {self.permissions_reco_stage}")
        return len(prm_reco_scope__issues) == 0, prm_reco_scope__issues


class PermissionsRestControllerScopeMatrixProcessor:
    """REST API Endpoint Controller processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 64
    PRM_SCOPE_MATRIX_FACTOR = 1.59

    def __init__(self):
        self._prm_reco_scope__registry: Dict[str, PermissionsRestControllerScopeMatrixRecord] = {}
        self._prm_reco_scope__audit: List[str] = []

    def upsert_scope_matrix_reco(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsRestControllerScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in rest_controller."""
        prm_reco_scope__rec = PermissionsRestControllerScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_reco_stage=stage,
            eval_micros_reco=float(value),
        )
        self._prm_reco_scope__registry[rec_id] = prm_reco_scope__rec
        self._prm_reco_scope__audit.append(f"PRM:reco:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_reco_scope__rec

    def entropy_scope_matrix_buckets(self, prm_reco_scope__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ScopeMatrix."""
        if not prm_reco_scope__points:
            return {"entity": "ScopeMatrix", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        prm_reco_scope__lo, prm_reco_scope__hi = min(prm_reco_scope__points), max(prm_reco_scope__points)
        prm_reco_scope__span = (prm_reco_scope__hi - prm_reco_scope__lo) or 1.0
        prm_reco_scope__hist = [0] * bins
        for prm_reco_scope__p in prm_reco_scope__points:
            prm_reco_scope__bi = min(bins - 1, int(((prm_reco_scope__p - prm_reco_scope__lo) / prm_reco_scope__span) * bins))
            prm_reco_scope__hist[prm_reco_scope__bi] += 1
        prm_reco_scope__tot = float(len(prm_reco_scope__points))
        prm_reco_scope__ent = -sum((c / prm_reco_scope__tot) * math.log2(c / prm_reco_scope__tot) for c in prm_reco_scope__hist if c > 0)
        return {
            "entity": "ScopeMatrix",
            "bins": prm_reco_scope__hist,
            "entropy": round(prm_reco_scope__ent, 4),
        }

    def filter_scope_matrix_above_reco(self, min_eval_micros: float = 15.0) -> List[PermissionsRestControllerScopeMatrixRecord]:
        """Return ScopeMatrix records in rest_controller where eval_micros_reco >= threshold."""
        return [r for r in self._prm_reco_scope__registry.values() if r.eval_micros_reco >= min_eval_micros]

    def export_scope_matrix_snapshot_reco(self) -> str:
        """Serialize ScopeMatrix rest_controller registry state as JSON snapshot."""
        prm_reco_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_reco_stage,
                "eval_micros": r.eval_micros_reco,
                "score": r.compute_scope_matrix_score_reco(),
            }
            for r in self._prm_reco_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "rest_controller", "entity": "ScopeMatrix", "rows": prm_reco_scope__rows}, indent=2)

@dataclass
class PermissionsRestControllerRoleBindingRecord:
    """REST API Endpoint Controller record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_reco_stage: str = "GRANTED"
    scope_depth_reco: float = 4.4
    prm_reco_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "reco", "role_binding"])
    prm_reco_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_reco(self, weight: float = 1.76) -> float:
        """Evaluate reco weighted scope_depth score for RoleBinding."""
        prm_reco_role_b_raw = (self.scope_depth_reco * weight) + 3.4
        prm_reco_role_b_clamped = max(1.0, min(93.0, prm_reco_role_b_raw))
        return round(prm_reco_role_b_clamped, 4)

    def validate_role_binding_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding rest_controller invariants and scope_depth bounds [1.0, 93.0]."""
        prm_reco_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_reco_role_b_issues.append("PRM-reco-02: missing role_binding_id")
        if self.scope_depth_reco < 1.0 or self.scope_depth_reco > 93.0:
            prm_reco_role_b_issues.append(f"PRM-reco-02: scope_depth={self.scope_depth_reco} outside [1.0, 93.0]")
        if self.permissions_reco_stage not in PRM_REST_CONTROLLER_STATES:
            prm_reco_role_b_issues.append(f"PRM-reco-02: invalid stage {self.permissions_reco_stage}")
        return len(prm_reco_role_b_issues) == 0, prm_reco_role_b_issues


class PermissionsRestControllerRoleBindingProcessor:
    """REST API Endpoint Controller processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 93
    PRM_ROLE_BINDING_FACTOR = 1.76

    def __init__(self):
        self._prm_reco_role_b_registry: Dict[str, PermissionsRestControllerRoleBindingRecord] = {}
        self._prm_reco_role_b_audit: List[str] = []

    def upsert_role_binding_reco(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsRestControllerRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in rest_controller."""
        prm_reco_role_b_rec = PermissionsRestControllerRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_reco_stage=stage,
            scope_depth_reco=float(value),
        )
        self._prm_reco_role_b_registry[rec_id] = prm_reco_role_b_rec
        self._prm_reco_role_b_audit.append(f"PRM:reco:RoleBinding:{rec_id}={value:.2f}")
        return prm_reco_role_b_rec

    def evaluate_role_binding_cohort(self, prm_reco_role_b_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleBinding cohort dispersion and z-score outlier count."""
        if not prm_reco_role_b_samples:
            return {"entity": "RoleBinding", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        prm_reco_role_b_scaled = [round((v * self.PRM_ROLE_BINDING_FACTOR) + 3.4, 4) for v in prm_reco_role_b_samples]
        prm_reco_role_b_n = len(prm_reco_role_b_scaled)
        prm_reco_role_b_mean = sum(prm_reco_role_b_scaled) / float(prm_reco_role_b_n)
        prm_reco_role_b_var = sum((x - prm_reco_role_b_mean) ** 2 for x in prm_reco_role_b_scaled) / float(prm_reco_role_b_n)
        prm_reco_role_b_std = math.sqrt(prm_reco_role_b_var) or 1e-6
        prm_reco_role_b_outliers = sum(1 for x in prm_reco_role_b_scaled if abs(x - prm_reco_role_b_mean) > 2.0 * prm_reco_role_b_std)
        return {
            "entity": "RoleBinding",
            "metric": "scope_depth",
            "count": prm_reco_role_b_n,
            "mean": round(prm_reco_role_b_mean, 4),
            "std_dev": round(prm_reco_role_b_std, 4),
            "outliers": prm_reco_role_b_outliers,
        }

    def filter_role_binding_above_reco(self, min_scope_depth: float = 4.5) -> List[PermissionsRestControllerRoleBindingRecord]:
        """Return RoleBinding records in rest_controller where scope_depth_reco >= threshold."""
        return [r for r in self._prm_reco_role_b_registry.values() if r.scope_depth_reco >= min_scope_depth]

    def export_role_binding_snapshot_reco(self) -> str:
        """Serialize RoleBinding rest_controller registry state as JSON snapshot."""
        prm_reco_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_reco_stage,
                "scope_depth": r.scope_depth_reco,
                "score": r.compute_role_binding_score_reco(),
            }
            for r in self._prm_reco_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "rest_controller", "entity": "RoleBinding", "rows": prm_reco_role_b_rows}, indent=2)

@dataclass
class PermissionsRestControllerBoundaryGuardRecord:
    """REST API Endpoint Controller record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_reco_stage: str = "RESTRICTED"
    grant_count_reco: float = 13.9
    prm_reco_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "reco", "boundary_guard"])
    prm_reco_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_reco(self, weight: float = 1.08) -> float:
        """Evaluate reco weighted grant_count score for BoundaryGuard."""
        prm_reco_bounda_raw = (self.grant_count_reco * weight) + 1.9
        prm_reco_bounda_clamped = max(12.0, min(122.0, prm_reco_bounda_raw))
        return round(prm_reco_bounda_clamped, 4)

    def validate_boundary_guard_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard rest_controller invariants and grant_count bounds [12.0, 122.0]."""
        prm_reco_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_reco_bounda_issues.append("PRM-reco-03: missing boundary_guard_id")
        if self.grant_count_reco < 12.0 or self.grant_count_reco > 122.0:
            prm_reco_bounda_issues.append(f"PRM-reco-03: grant_count={self.grant_count_reco} outside [12.0, 122.0]")
        if self.permissions_reco_stage not in PRM_REST_CONTROLLER_STATES:
            prm_reco_bounda_issues.append(f"PRM-reco-03: invalid stage {self.permissions_reco_stage}")
        return len(prm_reco_bounda_issues) == 0, prm_reco_bounda_issues


class PermissionsRestControllerBoundaryGuardProcessor:
    """REST API Endpoint Controller processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 122
    PRM_BOUNDARY_GUARD_FACTOR = 1.08

    def __init__(self):
        self._prm_reco_bounda_registry: Dict[str, PermissionsRestControllerBoundaryGuardRecord] = {}
        self._prm_reco_bounda_audit: List[str] = []

    def upsert_boundary_guard_reco(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsRestControllerBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in rest_controller."""
        prm_reco_bounda_rec = PermissionsRestControllerBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_reco_stage=stage,
            grant_count_reco=float(value),
        )
        self._prm_reco_bounda_registry[rec_id] = prm_reco_bounda_rec
        self._prm_reco_bounda_audit.append(f"PRM:reco:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_reco_bounda_rec

    def smooth_boundary_guard_series(self, prm_reco_bounda_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over BoundaryGuard grant_count time series."""
        if not prm_reco_bounda_series:
            return {"entity": "BoundaryGuard", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        prm_reco_bounda_ema = prm_reco_bounda_series[0] * self.PRM_BOUNDARY_GUARD_FACTOR
        prm_reco_bounda_prev = prm_reco_bounda_ema
        for prm_reco_bounda_pt in prm_reco_bounda_series[1:]:
            prm_reco_bounda_prev = prm_reco_bounda_ema
            prm_reco_bounda_adj = (prm_reco_bounda_pt * self.PRM_BOUNDARY_GUARD_FACTOR) + 1.9
            prm_reco_bounda_ema = (alpha * prm_reco_bounda_adj) + ((1.0 - alpha) * prm_reco_bounda_ema)
        return {
            "entity": "BoundaryGuard",
            "metric": "grant_count",
            "ema": round(prm_reco_bounda_ema, 4),
            "slope": round(prm_reco_bounda_ema - prm_reco_bounda_prev, 4),
        }

    def filter_boundary_guard_above_reco(self, min_grant_count: float = 19.0) -> List[PermissionsRestControllerBoundaryGuardRecord]:
        """Return BoundaryGuard records in rest_controller where grant_count_reco >= threshold."""
        return [r for r in self._prm_reco_bounda_registry.values() if r.grant_count_reco >= min_grant_count]

    def export_boundary_guard_snapshot_reco(self) -> str:
        """Serialize BoundaryGuard rest_controller registry state as JSON snapshot."""
        prm_reco_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_reco_stage,
                "grant_count": r.grant_count_reco,
                "score": r.compute_boundary_guard_score_reco(),
            }
            for r in self._prm_reco_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "rest_controller", "entity": "BoundaryGuard", "rows": prm_reco_bounda_rows}, indent=2)

@dataclass
class PermissionsRestControllerPolicyTupleRecord:
    """REST API Endpoint Controller record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_reco_stage: str = "REVOKED"
    deny_ratio_reco: float = 23.4
    prm_reco_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "reco", "policy_tuple"])
    prm_reco_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_reco(self, weight: float = 1.25) -> float:
        """Evaluate reco weighted deny_ratio score for PolicyTuple."""
        prm_reco_policy_raw = (self.deny_ratio_reco * weight) + 0.4
        prm_reco_policy_clamped = max(23.0, min(151.0, prm_reco_policy_raw))
        return round(prm_reco_policy_clamped, 4)

    def validate_policy_tuple_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple rest_controller invariants and deny_ratio bounds [23.0, 151.0]."""
        prm_reco_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_reco_policy_issues.append("PRM-reco-04: missing policy_tuple_id")
        if self.deny_ratio_reco < 23.0 or self.deny_ratio_reco > 151.0:
            prm_reco_policy_issues.append(f"PRM-reco-04: deny_ratio={self.deny_ratio_reco} outside [23.0, 151.0]")
        if self.permissions_reco_stage not in PRM_REST_CONTROLLER_STATES:
            prm_reco_policy_issues.append(f"PRM-reco-04: invalid stage {self.permissions_reco_stage}")
        return len(prm_reco_policy_issues) == 0, prm_reco_policy_issues


class PermissionsRestControllerPolicyTupleProcessor:
    """REST API Endpoint Controller processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 151
    PRM_POLICY_TUPLE_FACTOR = 1.25

    def __init__(self):
        self._prm_reco_policy_registry: Dict[str, PermissionsRestControllerPolicyTupleRecord] = {}
        self._prm_reco_policy_audit: List[str] = []

    def upsert_policy_tuple_reco(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsRestControllerPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in rest_controller."""
        prm_reco_policy_rec = PermissionsRestControllerPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_reco_stage=stage,
            deny_ratio_reco=float(value),
        )
        self._prm_reco_policy_registry[rec_id] = prm_reco_policy_rec
        self._prm_reco_policy_audit.append(f"PRM:reco:PolicyTuple:{rec_id}={value:.2f}")
        return prm_reco_policy_rec

    def quantiles_policy_tuple_band(self, prm_reco_policy_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PolicyTuple deny_ratio."""
        if not prm_reco_policy_values:
            return {"entity": "PolicyTuple", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_reco_policy_sorted = sorted(round(v * self.PRM_POLICY_TUPLE_FACTOR + 0.4, 4) for v in prm_reco_policy_values)
        prm_reco_policy_k = len(prm_reco_policy_sorted) - 1
        prm_reco_policy_p25 = prm_reco_policy_sorted[int(0.25 * prm_reco_policy_k)]
        prm_reco_policy_p50 = prm_reco_policy_sorted[int(0.50 * prm_reco_policy_k)]
        prm_reco_policy_p90 = prm_reco_policy_sorted[int(0.90 * prm_reco_policy_k)]
        return {
            "entity": "PolicyTuple",
            "metric": "deny_ratio",
            "p25": prm_reco_policy_p25,
            "p50": prm_reco_policy_p50,
            "p90": prm_reco_policy_p90,
        }

    def filter_policy_tuple_above_reco(self, min_deny_ratio: float = 33.5) -> List[PermissionsRestControllerPolicyTupleRecord]:
        """Return PolicyTuple records in rest_controller where deny_ratio_reco >= threshold."""
        return [r for r in self._prm_reco_policy_registry.values() if r.deny_ratio_reco >= min_deny_ratio]

    def export_policy_tuple_snapshot_reco(self) -> str:
        """Serialize PolicyTuple rest_controller registry state as JSON snapshot."""
        prm_reco_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_reco_stage,
                "deny_ratio": r.deny_ratio_reco,
                "score": r.compute_policy_tuple_score_reco(),
            }
            for r in self._prm_reco_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "rest_controller", "entity": "PolicyTuple", "rows": prm_reco_policy_rows}, indent=2)

@dataclass
class PermissionsRestControllerGrantOverrideRecord:
    """REST API Endpoint Controller record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_reco_stage: str = "EVALUATED"
    eval_micros_reco: float = 12.6
    prm_reco_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "reco", "grant_override"])
    prm_reco_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_reco(self, weight: float = 1.42) -> float:
        """Evaluate reco weighted eval_micros score for GrantOverride."""
        prm_reco_grant__raw = (self.eval_micros_reco * weight) + 3.6
        prm_reco_grant__clamped = max(9.0, min(180.0, prm_reco_grant__raw))
        return round(prm_reco_grant__clamped, 4)

    def validate_grant_override_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride rest_controller invariants and eval_micros bounds [9.0, 180.0]."""
        prm_reco_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_reco_grant__issues.append("PRM-reco-05: missing grant_override_id")
        if self.eval_micros_reco < 9.0 or self.eval_micros_reco > 180.0:
            prm_reco_grant__issues.append(f"PRM-reco-05: eval_micros={self.eval_micros_reco} outside [9.0, 180.0]")
        if self.permissions_reco_stage not in PRM_REST_CONTROLLER_STATES:
            prm_reco_grant__issues.append(f"PRM-reco-05: invalid stage {self.permissions_reco_stage}")
        return len(prm_reco_grant__issues) == 0, prm_reco_grant__issues


class PermissionsRestControllerGrantOverrideProcessor:
    """REST API Endpoint Controller processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 180
    PRM_GRANT_OVERRIDE_FACTOR = 1.42

    def __init__(self):
        self._prm_reco_grant__registry: Dict[str, PermissionsRestControllerGrantOverrideRecord] = {}
        self._prm_reco_grant__audit: List[str] = []

    def upsert_grant_override_reco(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsRestControllerGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in rest_controller."""
        prm_reco_grant__rec = PermissionsRestControllerGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_reco_stage=stage,
            eval_micros_reco=float(value),
        )
        self._prm_reco_grant__registry[rec_id] = prm_reco_grant__rec
        self._prm_reco_grant__audit.append(f"PRM:reco:GrantOverride:{rec_id}={value:.2f}")
        return prm_reco_grant__rec

    def audit_grant_override_drift(self, prm_reco_grant__obs: List[float]) -> Dict[str, Any]:
        """Evaluate GrantOverride threshold drift and integrity digest."""
        prm_reco_grant__breaches = [x for x in prm_reco_grant__obs if x < 9.0 or x > 180.0]
        prm_reco_grant__digest_src = f"PRM:reco:GrantOverride:{len(prm_reco_grant__obs)}:{len(prm_reco_grant__breaches)}"
        prm_reco_grant__digest = hashlib.sha256(prm_reco_grant__digest_src.encode("utf-8")).hexdigest()[:16]
        prm_reco_grant__ratio = round(len(prm_reco_grant__breaches) / float(len(prm_reco_grant__obs)), 4) if prm_reco_grant__obs else 0.0
        return {
            "entity": "GrantOverride",
            "total": len(prm_reco_grant__obs),
            "breaches": len(prm_reco_grant__breaches),
            "breach_ratio": prm_reco_grant__ratio,
            "digest": prm_reco_grant__digest,
        }

    def filter_grant_override_above_reco(self, min_eval_micros: float = 23.0) -> List[PermissionsRestControllerGrantOverrideRecord]:
        """Return GrantOverride records in rest_controller where eval_micros_reco >= threshold."""
        return [r for r in self._prm_reco_grant__registry.values() if r.eval_micros_reco >= min_eval_micros]

    def export_grant_override_snapshot_reco(self) -> str:
        """Serialize GrantOverride rest_controller registry state as JSON snapshot."""
        prm_reco_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_reco_stage,
                "eval_micros": r.eval_micros_reco,
                "score": r.compute_grant_override_score_reco(),
            }
            for r in self._prm_reco_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "rest_controller", "entity": "GrantOverride", "rows": prm_reco_grant__rows}, indent=2)

@dataclass
class PermissionsRestControllerDenyCacheRecord:
    """REST API Endpoint Controller record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_reco_stage: str = "GRANTED"
    scope_depth_reco: float = 22.1
    prm_reco_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "reco", "deny_cache"])
    prm_reco_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_reco(self, weight: float = 1.59) -> float:
        """Evaluate reco weighted scope_depth score for DenyCache."""
        prm_reco_deny_c_raw = (self.scope_depth_reco * weight) + 2.1
        prm_reco_deny_c_clamped = max(20.0, min(59.0, prm_reco_deny_c_raw))
        return round(prm_reco_deny_c_clamped, 4)

    def validate_deny_cache_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache rest_controller invariants and scope_depth bounds [20.0, 59.0]."""
        prm_reco_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_reco_deny_c_issues.append("PRM-reco-06: missing deny_cache_id")
        if self.scope_depth_reco < 20.0 or self.scope_depth_reco > 59.0:
            prm_reco_deny_c_issues.append(f"PRM-reco-06: scope_depth={self.scope_depth_reco} outside [20.0, 59.0]")
        if self.permissions_reco_stage not in PRM_REST_CONTROLLER_STATES:
            prm_reco_deny_c_issues.append(f"PRM-reco-06: invalid stage {self.permissions_reco_stage}")
        return len(prm_reco_deny_c_issues) == 0, prm_reco_deny_c_issues


class PermissionsRestControllerDenyCacheProcessor:
    """REST API Endpoint Controller processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 59
    PRM_DENY_CACHE_FACTOR = 1.59

    def __init__(self):
        self._prm_reco_deny_c_registry: Dict[str, PermissionsRestControllerDenyCacheRecord] = {}
        self._prm_reco_deny_c_audit: List[str] = []

    def upsert_deny_cache_reco(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsRestControllerDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in rest_controller."""
        prm_reco_deny_c_rec = PermissionsRestControllerDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_reco_stage=stage,
            scope_depth_reco=float(value),
        )
        self._prm_reco_deny_c_registry[rec_id] = prm_reco_deny_c_rec
        self._prm_reco_deny_c_audit.append(f"PRM:reco:DenyCache:{rec_id}={value:.2f}")
        return prm_reco_deny_c_rec

    def entropy_deny_cache_buckets(self, prm_reco_deny_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DenyCache."""
        if not prm_reco_deny_c_points:
            return {"entity": "DenyCache", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        prm_reco_deny_c_lo, prm_reco_deny_c_hi = min(prm_reco_deny_c_points), max(prm_reco_deny_c_points)
        prm_reco_deny_c_span = (prm_reco_deny_c_hi - prm_reco_deny_c_lo) or 1.0
        prm_reco_deny_c_hist = [0] * bins
        for prm_reco_deny_c_p in prm_reco_deny_c_points:
            prm_reco_deny_c_bi = min(bins - 1, int(((prm_reco_deny_c_p - prm_reco_deny_c_lo) / prm_reco_deny_c_span) * bins))
            prm_reco_deny_c_hist[prm_reco_deny_c_bi] += 1
        prm_reco_deny_c_tot = float(len(prm_reco_deny_c_points))
        prm_reco_deny_c_ent = -sum((c / prm_reco_deny_c_tot) * math.log2(c / prm_reco_deny_c_tot) for c in prm_reco_deny_c_hist if c > 0)
        return {
            "entity": "DenyCache",
            "bins": prm_reco_deny_c_hist,
            "entropy": round(prm_reco_deny_c_ent, 4),
        }

    def filter_deny_cache_above_reco(self, min_scope_depth: float = 37.5) -> List[PermissionsRestControllerDenyCacheRecord]:
        """Return DenyCache records in rest_controller where scope_depth_reco >= threshold."""
        return [r for r in self._prm_reco_deny_c_registry.values() if r.scope_depth_reco >= min_scope_depth]

    def export_deny_cache_snapshot_reco(self) -> str:
        """Serialize DenyCache rest_controller registry state as JSON snapshot."""
        prm_reco_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_reco_stage,
                "scope_depth": r.scope_depth_reco,
                "score": r.compute_deny_cache_score_reco(),
            }
            for r in self._prm_reco_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "rest_controller", "entity": "DenyCache", "rows": prm_reco_deny_c_rows}, indent=2)
