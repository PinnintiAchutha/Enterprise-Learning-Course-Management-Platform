"""Enterprise LMS Permissions: Business Invariant Validator.

Domain Code: PRM | Module: permissions.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_VALIDATION_PIPELINE_VERSION = "2.6.9"
PRM_VALIDATION_PIPELINE_SEED = 279
PRM_VALIDATION_PIPELINE_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_VALIDATION_PIPELINE_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsValidationPipelineDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.54
    scope_depth: float = 1.45
    grant_count: float = 19.0
    deny_ratio: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_validation_pipeline_279"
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

class PermissionsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Permissions (PRM)."""

    def __init__(self, capacity: int = 379):
        self.capacity = capacity
        self._permissions_validation_pipeline_items: Dict[str, PermissionsValidationPipelineDescriptor] = {}
        self._permissions_validation_pipeline_events: List[str] = []

    def register_scope_matrix_prm(self, item: PermissionsValidationPipelineDescriptor) -> PermissionsValidationPipelineDescriptor:
        """Register ScopeMatrix descriptor inside Permissions validation_pipeline."""
        uid = item.permissions_uid
        self._permissions_validation_pipeline_items[uid] = item
        self._permissions_validation_pipeline_events.append(f"PRM:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_role_binding_prm(self) -> Dict[str, Any]:
        """Summarize eval_micros and scope_depth across registered RoleBinding records."""
        items = list(self._permissions_validation_pipeline_items.values())
        if not items:
            return {"domain": "permissions", "archetype": "validation_pipeline", "count": 0, "eval_micros_avg": 0.0}
        avg_m0 = sum(getattr(it, "eval_micros", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scope_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "permissions",
            "archetype": "validation_pipeline",
            "count": len(items),
            "eval_micros_avg": round(avg_m0, 4),
            "scope_depth_avg": round(avg_m1, 4),
        }

@dataclass
class PermissionsValidationPipelineScopeMatrixRecord:
    """Business Invariant Validator record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_vapi_stage: str = "EVALUATED"
    eval_micros_vapi: float = 8.8
    prm_vapi_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "vapi", "scope_matrix"])
    prm_vapi_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_vapi(self, weight: float = 1.24) -> float:
        """Evaluate vapi weighted eval_micros score for ScopeMatrix."""
        prm_vapi_scope__raw = (self.eval_micros_vapi * weight) + 3.8
        prm_vapi_scope__clamped = max(5.0, min(179.0, prm_vapi_scope__raw))
        return round(prm_vapi_scope__clamped, 4)

    def validate_scope_matrix_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix validation_pipeline invariants and eval_micros bounds [5.0, 179.0]."""
        prm_vapi_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_vapi_scope__issues.append("PRM-vapi-01: missing scope_matrix_id")
        if self.eval_micros_vapi < 5.0 or self.eval_micros_vapi > 179.0:
            prm_vapi_scope__issues.append(f"PRM-vapi-01: eval_micros={self.eval_micros_vapi} outside [5.0, 179.0]")
        if self.permissions_vapi_stage not in PRM_VALIDATION_PIPELINE_STATES:
            prm_vapi_scope__issues.append(f"PRM-vapi-01: invalid stage {self.permissions_vapi_stage}")
        return len(prm_vapi_scope__issues) == 0, prm_vapi_scope__issues


class PermissionsValidationPipelineScopeMatrixProcessor:
    """Business Invariant Validator processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 179
    PRM_SCOPE_MATRIX_FACTOR = 1.24

    def __init__(self):
        self._prm_vapi_scope__registry: Dict[str, PermissionsValidationPipelineScopeMatrixRecord] = {}
        self._prm_vapi_scope__audit: List[str] = []

    def upsert_scope_matrix_vapi(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsValidationPipelineScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in validation_pipeline."""
        prm_vapi_scope__rec = PermissionsValidationPipelineScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_vapi_stage=stage,
            eval_micros_vapi=float(value),
        )
        self._prm_vapi_scope__registry[rec_id] = prm_vapi_scope__rec
        self._prm_vapi_scope__audit.append(f"PRM:vapi:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_vapi_scope__rec

    def entropy_scope_matrix_buckets(self, prm_vapi_scope__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ScopeMatrix."""
        if not prm_vapi_scope__points:
            return {"entity": "ScopeMatrix", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        prm_vapi_scope__lo, prm_vapi_scope__hi = min(prm_vapi_scope__points), max(prm_vapi_scope__points)
        prm_vapi_scope__span = (prm_vapi_scope__hi - prm_vapi_scope__lo) or 1.0
        prm_vapi_scope__hist = [0] * bins
        for prm_vapi_scope__p in prm_vapi_scope__points:
            prm_vapi_scope__bi = min(bins - 1, int(((prm_vapi_scope__p - prm_vapi_scope__lo) / prm_vapi_scope__span) * bins))
            prm_vapi_scope__hist[prm_vapi_scope__bi] += 1
        prm_vapi_scope__tot = float(len(prm_vapi_scope__points))
        prm_vapi_scope__ent = -sum((c / prm_vapi_scope__tot) * math.log2(c / prm_vapi_scope__tot) for c in prm_vapi_scope__hist if c > 0)
        return {
            "entity": "ScopeMatrix",
            "bins": prm_vapi_scope__hist,
            "entropy": round(prm_vapi_scope__ent, 4),
        }

    def filter_scope_matrix_above_vapi(self, min_eval_micros: float = 5.0) -> List[PermissionsValidationPipelineScopeMatrixRecord]:
        """Return ScopeMatrix records in validation_pipeline where eval_micros_vapi >= threshold."""
        return [r for r in self._prm_vapi_scope__registry.values() if r.eval_micros_vapi >= min_eval_micros]

    def export_scope_matrix_snapshot_vapi(self) -> str:
        """Serialize ScopeMatrix validation_pipeline registry state as JSON snapshot."""
        prm_vapi_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_vapi_stage,
                "eval_micros": r.eval_micros_vapi,
                "score": r.compute_scope_matrix_score_vapi(),
            }
            for r in self._prm_vapi_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "validation_pipeline", "entity": "ScopeMatrix", "rows": prm_vapi_scope__rows}, indent=2)

@dataclass
class PermissionsValidationPipelineRoleBindingRecord:
    """Business Invariant Validator record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_vapi_stage: str = "GRANTED"
    scope_depth_vapi: float = 19.5
    prm_vapi_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "vapi", "role_binding"])
    prm_vapi_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_vapi(self, weight: float = 1.41) -> float:
        """Evaluate vapi weighted scope_depth score for RoleBinding."""
        prm_vapi_role_b_raw = (self.scope_depth_vapi * weight) + 3.5
        prm_vapi_role_b_clamped = max(16.0, min(58.0, prm_vapi_role_b_raw))
        return round(prm_vapi_role_b_clamped, 4)

    def validate_role_binding_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding validation_pipeline invariants and scope_depth bounds [16.0, 58.0]."""
        prm_vapi_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_vapi_role_b_issues.append("PRM-vapi-02: missing role_binding_id")
        if self.scope_depth_vapi < 16.0 or self.scope_depth_vapi > 58.0:
            prm_vapi_role_b_issues.append(f"PRM-vapi-02: scope_depth={self.scope_depth_vapi} outside [16.0, 58.0]")
        if self.permissions_vapi_stage not in PRM_VALIDATION_PIPELINE_STATES:
            prm_vapi_role_b_issues.append(f"PRM-vapi-02: invalid stage {self.permissions_vapi_stage}")
        return len(prm_vapi_role_b_issues) == 0, prm_vapi_role_b_issues


class PermissionsValidationPipelineRoleBindingProcessor:
    """Business Invariant Validator processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 58
    PRM_ROLE_BINDING_FACTOR = 1.41

    def __init__(self):
        self._prm_vapi_role_b_registry: Dict[str, PermissionsValidationPipelineRoleBindingRecord] = {}
        self._prm_vapi_role_b_audit: List[str] = []

    def upsert_role_binding_vapi(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsValidationPipelineRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in validation_pipeline."""
        prm_vapi_role_b_rec = PermissionsValidationPipelineRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_vapi_stage=stage,
            scope_depth_vapi=float(value),
        )
        self._prm_vapi_role_b_registry[rec_id] = prm_vapi_role_b_rec
        self._prm_vapi_role_b_audit.append(f"PRM:vapi:RoleBinding:{rec_id}={value:.2f}")
        return prm_vapi_role_b_rec

    def evaluate_role_binding_cohort(self, prm_vapi_role_b_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleBinding cohort dispersion and z-score outlier count."""
        if not prm_vapi_role_b_samples:
            return {"entity": "RoleBinding", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        prm_vapi_role_b_scaled = [round((v * self.PRM_ROLE_BINDING_FACTOR) + 3.5, 4) for v in prm_vapi_role_b_samples]
        prm_vapi_role_b_n = len(prm_vapi_role_b_scaled)
        prm_vapi_role_b_mean = sum(prm_vapi_role_b_scaled) / float(prm_vapi_role_b_n)
        prm_vapi_role_b_var = sum((x - prm_vapi_role_b_mean) ** 2 for x in prm_vapi_role_b_scaled) / float(prm_vapi_role_b_n)
        prm_vapi_role_b_std = math.sqrt(prm_vapi_role_b_var) or 1e-6
        prm_vapi_role_b_outliers = sum(1 for x in prm_vapi_role_b_scaled if abs(x - prm_vapi_role_b_mean) > 2.0 * prm_vapi_role_b_std)
        return {
            "entity": "RoleBinding",
            "metric": "scope_depth",
            "count": prm_vapi_role_b_n,
            "mean": round(prm_vapi_role_b_mean, 4),
            "std_dev": round(prm_vapi_role_b_std, 4),
            "outliers": prm_vapi_role_b_outliers,
        }

    def filter_role_binding_above_vapi(self, min_scope_depth: float = 19.5) -> List[PermissionsValidationPipelineRoleBindingRecord]:
        """Return RoleBinding records in validation_pipeline where scope_depth_vapi >= threshold."""
        return [r for r in self._prm_vapi_role_b_registry.values() if r.scope_depth_vapi >= min_scope_depth]

    def export_role_binding_snapshot_vapi(self) -> str:
        """Serialize RoleBinding validation_pipeline registry state as JSON snapshot."""
        prm_vapi_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_vapi_stage,
                "scope_depth": r.scope_depth_vapi,
                "score": r.compute_role_binding_score_vapi(),
            }
            for r in self._prm_vapi_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "validation_pipeline", "entity": "RoleBinding", "rows": prm_vapi_role_b_rows}, indent=2)

@dataclass
class PermissionsValidationPipelineBoundaryGuardRecord:
    """Business Invariant Validator record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_vapi_stage: str = "RESTRICTED"
    grant_count_vapi: float = 5.2
    prm_vapi_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "vapi", "boundary_guard"])
    prm_vapi_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_vapi(self, weight: float = 1.58) -> float:
        """Evaluate vapi weighted grant_count score for BoundaryGuard."""
        prm_vapi_bounda_raw = (self.grant_count_vapi * weight) + 3.2
        prm_vapi_bounda_clamped = max(2.0, min(87.0, prm_vapi_bounda_raw))
        return round(prm_vapi_bounda_clamped, 4)

    def validate_boundary_guard_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard validation_pipeline invariants and grant_count bounds [2.0, 87.0]."""
        prm_vapi_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_vapi_bounda_issues.append("PRM-vapi-03: missing boundary_guard_id")
        if self.grant_count_vapi < 2.0 or self.grant_count_vapi > 87.0:
            prm_vapi_bounda_issues.append(f"PRM-vapi-03: grant_count={self.grant_count_vapi} outside [2.0, 87.0]")
        if self.permissions_vapi_stage not in PRM_VALIDATION_PIPELINE_STATES:
            prm_vapi_bounda_issues.append(f"PRM-vapi-03: invalid stage {self.permissions_vapi_stage}")
        return len(prm_vapi_bounda_issues) == 0, prm_vapi_bounda_issues


class PermissionsValidationPipelineBoundaryGuardProcessor:
    """Business Invariant Validator processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 87
    PRM_BOUNDARY_GUARD_FACTOR = 1.58

    def __init__(self):
        self._prm_vapi_bounda_registry: Dict[str, PermissionsValidationPipelineBoundaryGuardRecord] = {}
        self._prm_vapi_bounda_audit: List[str] = []

    def upsert_boundary_guard_vapi(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsValidationPipelineBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in validation_pipeline."""
        prm_vapi_bounda_rec = PermissionsValidationPipelineBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_vapi_stage=stage,
            grant_count_vapi=float(value),
        )
        self._prm_vapi_bounda_registry[rec_id] = prm_vapi_bounda_rec
        self._prm_vapi_bounda_audit.append(f"PRM:vapi:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_vapi_bounda_rec

    def smooth_boundary_guard_series(self, prm_vapi_bounda_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over BoundaryGuard grant_count time series."""
        if not prm_vapi_bounda_series:
            return {"entity": "BoundaryGuard", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        prm_vapi_bounda_ema = prm_vapi_bounda_series[0] * self.PRM_BOUNDARY_GUARD_FACTOR
        prm_vapi_bounda_prev = prm_vapi_bounda_ema
        for prm_vapi_bounda_pt in prm_vapi_bounda_series[1:]:
            prm_vapi_bounda_prev = prm_vapi_bounda_ema
            prm_vapi_bounda_adj = (prm_vapi_bounda_pt * self.PRM_BOUNDARY_GUARD_FACTOR) + 3.2
            prm_vapi_bounda_ema = (alpha * prm_vapi_bounda_adj) + ((1.0 - alpha) * prm_vapi_bounda_ema)
        return {
            "entity": "BoundaryGuard",
            "metric": "grant_count",
            "ema": round(prm_vapi_bounda_ema, 4),
            "slope": round(prm_vapi_bounda_ema - prm_vapi_bounda_prev, 4),
        }

    def filter_boundary_guard_above_vapi(self, min_grant_count: float = 9.0) -> List[PermissionsValidationPipelineBoundaryGuardRecord]:
        """Return BoundaryGuard records in validation_pipeline where grant_count_vapi >= threshold."""
        return [r for r in self._prm_vapi_bounda_registry.values() if r.grant_count_vapi >= min_grant_count]

    def export_boundary_guard_snapshot_vapi(self) -> str:
        """Serialize BoundaryGuard validation_pipeline registry state as JSON snapshot."""
        prm_vapi_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_vapi_stage,
                "grant_count": r.grant_count_vapi,
                "score": r.compute_boundary_guard_score_vapi(),
            }
            for r in self._prm_vapi_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "validation_pipeline", "entity": "BoundaryGuard", "rows": prm_vapi_bounda_rows}, indent=2)

@dataclass
class PermissionsValidationPipelinePolicyTupleRecord:
    """Business Invariant Validator record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_vapi_stage: str = "REVOKED"
    deny_ratio_vapi: float = 15.9
    prm_vapi_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "vapi", "policy_tuple"])
    prm_vapi_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_vapi(self, weight: float = 1.75) -> float:
        """Evaluate vapi weighted deny_ratio score for PolicyTuple."""
        prm_vapi_policy_raw = (self.deny_ratio_vapi * weight) + 2.9
        prm_vapi_policy_clamped = max(13.0, min(116.0, prm_vapi_policy_raw))
        return round(prm_vapi_policy_clamped, 4)

    def validate_policy_tuple_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple validation_pipeline invariants and deny_ratio bounds [13.0, 116.0]."""
        prm_vapi_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_vapi_policy_issues.append("PRM-vapi-04: missing policy_tuple_id")
        if self.deny_ratio_vapi < 13.0 or self.deny_ratio_vapi > 116.0:
            prm_vapi_policy_issues.append(f"PRM-vapi-04: deny_ratio={self.deny_ratio_vapi} outside [13.0, 116.0]")
        if self.permissions_vapi_stage not in PRM_VALIDATION_PIPELINE_STATES:
            prm_vapi_policy_issues.append(f"PRM-vapi-04: invalid stage {self.permissions_vapi_stage}")
        return len(prm_vapi_policy_issues) == 0, prm_vapi_policy_issues


class PermissionsValidationPipelinePolicyTupleProcessor:
    """Business Invariant Validator processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 116
    PRM_POLICY_TUPLE_FACTOR = 1.75

    def __init__(self):
        self._prm_vapi_policy_registry: Dict[str, PermissionsValidationPipelinePolicyTupleRecord] = {}
        self._prm_vapi_policy_audit: List[str] = []

    def upsert_policy_tuple_vapi(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsValidationPipelinePolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in validation_pipeline."""
        prm_vapi_policy_rec = PermissionsValidationPipelinePolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_vapi_stage=stage,
            deny_ratio_vapi=float(value),
        )
        self._prm_vapi_policy_registry[rec_id] = prm_vapi_policy_rec
        self._prm_vapi_policy_audit.append(f"PRM:vapi:PolicyTuple:{rec_id}={value:.2f}")
        return prm_vapi_policy_rec

    def quantiles_policy_tuple_band(self, prm_vapi_policy_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PolicyTuple deny_ratio."""
        if not prm_vapi_policy_values:
            return {"entity": "PolicyTuple", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_vapi_policy_sorted = sorted(round(v * self.PRM_POLICY_TUPLE_FACTOR + 2.9, 4) for v in prm_vapi_policy_values)
        prm_vapi_policy_k = len(prm_vapi_policy_sorted) - 1
        prm_vapi_policy_p25 = prm_vapi_policy_sorted[int(0.25 * prm_vapi_policy_k)]
        prm_vapi_policy_p50 = prm_vapi_policy_sorted[int(0.50 * prm_vapi_policy_k)]
        prm_vapi_policy_p90 = prm_vapi_policy_sorted[int(0.90 * prm_vapi_policy_k)]
        return {
            "entity": "PolicyTuple",
            "metric": "deny_ratio",
            "p25": prm_vapi_policy_p25,
            "p50": prm_vapi_policy_p50,
            "p90": prm_vapi_policy_p90,
        }

    def filter_policy_tuple_above_vapi(self, min_deny_ratio: float = 23.5) -> List[PermissionsValidationPipelinePolicyTupleRecord]:
        """Return PolicyTuple records in validation_pipeline where deny_ratio_vapi >= threshold."""
        return [r for r in self._prm_vapi_policy_registry.values() if r.deny_ratio_vapi >= min_deny_ratio]

    def export_policy_tuple_snapshot_vapi(self) -> str:
        """Serialize PolicyTuple validation_pipeline registry state as JSON snapshot."""
        prm_vapi_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_vapi_stage,
                "deny_ratio": r.deny_ratio_vapi,
                "score": r.compute_policy_tuple_score_vapi(),
            }
            for r in self._prm_vapi_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "validation_pipeline", "entity": "PolicyTuple", "rows": prm_vapi_policy_rows}, indent=2)

@dataclass
class PermissionsValidationPipelineGrantOverrideRecord:
    """Business Invariant Validator record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_vapi_stage: str = "EVALUATED"
    eval_micros_vapi: float = 26.6
    prm_vapi_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "vapi", "grant_override"])
    prm_vapi_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_vapi(self, weight: float = 1.07) -> float:
        """Evaluate vapi weighted eval_micros score for GrantOverride."""
        prm_vapi_grant__raw = (self.eval_micros_vapi * weight) + 2.6
        prm_vapi_grant__clamped = max(24.0, min(145.0, prm_vapi_grant__raw))
        return round(prm_vapi_grant__clamped, 4)

    def validate_grant_override_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride validation_pipeline invariants and eval_micros bounds [24.0, 145.0]."""
        prm_vapi_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_vapi_grant__issues.append("PRM-vapi-05: missing grant_override_id")
        if self.eval_micros_vapi < 24.0 or self.eval_micros_vapi > 145.0:
            prm_vapi_grant__issues.append(f"PRM-vapi-05: eval_micros={self.eval_micros_vapi} outside [24.0, 145.0]")
        if self.permissions_vapi_stage not in PRM_VALIDATION_PIPELINE_STATES:
            prm_vapi_grant__issues.append(f"PRM-vapi-05: invalid stage {self.permissions_vapi_stage}")
        return len(prm_vapi_grant__issues) == 0, prm_vapi_grant__issues


class PermissionsValidationPipelineGrantOverrideProcessor:
    """Business Invariant Validator processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 145
    PRM_GRANT_OVERRIDE_FACTOR = 1.07

    def __init__(self):
        self._prm_vapi_grant__registry: Dict[str, PermissionsValidationPipelineGrantOverrideRecord] = {}
        self._prm_vapi_grant__audit: List[str] = []

    def upsert_grant_override_vapi(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsValidationPipelineGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in validation_pipeline."""
        prm_vapi_grant__rec = PermissionsValidationPipelineGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_vapi_stage=stage,
            eval_micros_vapi=float(value),
        )
        self._prm_vapi_grant__registry[rec_id] = prm_vapi_grant__rec
        self._prm_vapi_grant__audit.append(f"PRM:vapi:GrantOverride:{rec_id}={value:.2f}")
        return prm_vapi_grant__rec

    def audit_grant_override_drift(self, prm_vapi_grant__obs: List[float]) -> Dict[str, Any]:
        """Evaluate GrantOverride threshold drift and integrity digest."""
        prm_vapi_grant__breaches = [x for x in prm_vapi_grant__obs if x < 24.0 or x > 145.0]
        prm_vapi_grant__digest_src = f"PRM:vapi:GrantOverride:{len(prm_vapi_grant__obs)}:{len(prm_vapi_grant__breaches)}"
        prm_vapi_grant__digest = hashlib.sha256(prm_vapi_grant__digest_src.encode("utf-8")).hexdigest()[:16]
        prm_vapi_grant__ratio = round(len(prm_vapi_grant__breaches) / float(len(prm_vapi_grant__obs)), 4) if prm_vapi_grant__obs else 0.0
        return {
            "entity": "GrantOverride",
            "total": len(prm_vapi_grant__obs),
            "breaches": len(prm_vapi_grant__breaches),
            "breach_ratio": prm_vapi_grant__ratio,
            "digest": prm_vapi_grant__digest,
        }

    def filter_grant_override_above_vapi(self, min_eval_micros: float = 38.0) -> List[PermissionsValidationPipelineGrantOverrideRecord]:
        """Return GrantOverride records in validation_pipeline where eval_micros_vapi >= threshold."""
        return [r for r in self._prm_vapi_grant__registry.values() if r.eval_micros_vapi >= min_eval_micros]

    def export_grant_override_snapshot_vapi(self) -> str:
        """Serialize GrantOverride validation_pipeline registry state as JSON snapshot."""
        prm_vapi_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_vapi_stage,
                "eval_micros": r.eval_micros_vapi,
                "score": r.compute_grant_override_score_vapi(),
            }
            for r in self._prm_vapi_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "validation_pipeline", "entity": "GrantOverride", "rows": prm_vapi_grant__rows}, indent=2)

@dataclass
class PermissionsValidationPipelineDenyCacheRecord:
    """Business Invariant Validator record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_vapi_stage: str = "GRANTED"
    scope_depth_vapi: float = 12.3
    prm_vapi_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "vapi", "deny_cache"])
    prm_vapi_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_vapi(self, weight: float = 1.24) -> float:
        """Evaluate vapi weighted scope_depth score for DenyCache."""
        prm_vapi_deny_c_raw = (self.scope_depth_vapi * weight) + 2.3
        prm_vapi_deny_c_clamped = max(10.0, min(174.0, prm_vapi_deny_c_raw))
        return round(prm_vapi_deny_c_clamped, 4)

    def validate_deny_cache_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache validation_pipeline invariants and scope_depth bounds [10.0, 174.0]."""
        prm_vapi_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_vapi_deny_c_issues.append("PRM-vapi-06: missing deny_cache_id")
        if self.scope_depth_vapi < 10.0 or self.scope_depth_vapi > 174.0:
            prm_vapi_deny_c_issues.append(f"PRM-vapi-06: scope_depth={self.scope_depth_vapi} outside [10.0, 174.0]")
        if self.permissions_vapi_stage not in PRM_VALIDATION_PIPELINE_STATES:
            prm_vapi_deny_c_issues.append(f"PRM-vapi-06: invalid stage {self.permissions_vapi_stage}")
        return len(prm_vapi_deny_c_issues) == 0, prm_vapi_deny_c_issues


class PermissionsValidationPipelineDenyCacheProcessor:
    """Business Invariant Validator processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 174
    PRM_DENY_CACHE_FACTOR = 1.24

    def __init__(self):
        self._prm_vapi_deny_c_registry: Dict[str, PermissionsValidationPipelineDenyCacheRecord] = {}
        self._prm_vapi_deny_c_audit: List[str] = []

    def upsert_deny_cache_vapi(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsValidationPipelineDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in validation_pipeline."""
        prm_vapi_deny_c_rec = PermissionsValidationPipelineDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_vapi_stage=stage,
            scope_depth_vapi=float(value),
        )
        self._prm_vapi_deny_c_registry[rec_id] = prm_vapi_deny_c_rec
        self._prm_vapi_deny_c_audit.append(f"PRM:vapi:DenyCache:{rec_id}={value:.2f}")
        return prm_vapi_deny_c_rec

    def entropy_deny_cache_buckets(self, prm_vapi_deny_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DenyCache."""
        if not prm_vapi_deny_c_points:
            return {"entity": "DenyCache", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        prm_vapi_deny_c_lo, prm_vapi_deny_c_hi = min(prm_vapi_deny_c_points), max(prm_vapi_deny_c_points)
        prm_vapi_deny_c_span = (prm_vapi_deny_c_hi - prm_vapi_deny_c_lo) or 1.0
        prm_vapi_deny_c_hist = [0] * bins
        for prm_vapi_deny_c_p in prm_vapi_deny_c_points:
            prm_vapi_deny_c_bi = min(bins - 1, int(((prm_vapi_deny_c_p - prm_vapi_deny_c_lo) / prm_vapi_deny_c_span) * bins))
            prm_vapi_deny_c_hist[prm_vapi_deny_c_bi] += 1
        prm_vapi_deny_c_tot = float(len(prm_vapi_deny_c_points))
        prm_vapi_deny_c_ent = -sum((c / prm_vapi_deny_c_tot) * math.log2(c / prm_vapi_deny_c_tot) for c in prm_vapi_deny_c_hist if c > 0)
        return {
            "entity": "DenyCache",
            "bins": prm_vapi_deny_c_hist,
            "entropy": round(prm_vapi_deny_c_ent, 4),
        }

    def filter_deny_cache_above_vapi(self, min_scope_depth: float = 27.5) -> List[PermissionsValidationPipelineDenyCacheRecord]:
        """Return DenyCache records in validation_pipeline where scope_depth_vapi >= threshold."""
        return [r for r in self._prm_vapi_deny_c_registry.values() if r.scope_depth_vapi >= min_scope_depth]

    def export_deny_cache_snapshot_vapi(self) -> str:
        """Serialize DenyCache validation_pipeline registry state as JSON snapshot."""
        prm_vapi_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_vapi_stage,
                "scope_depth": r.scope_depth_vapi,
                "score": r.compute_deny_cache_score_vapi(),
            }
            for r in self._prm_vapi_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "validation_pipeline", "entity": "DenyCache", "rows": prm_vapi_deny_c_rows}, indent=2)
