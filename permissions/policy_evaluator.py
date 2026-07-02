"""Enterprise LMS Permissions: Institutional Policy Evaluator.

Domain Code: PRM | Module: permissions.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_POLICY_EVALUATOR_VERSION = "2.6.8"
PRM_POLICY_EVALUATOR_SEED = 328
PRM_POLICY_EVALUATOR_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_POLICY_EVALUATOR_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsPolicyEvaluatorDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.53
    scope_depth: float = 2.4
    grant_count: float = 68.0
    deny_ratio: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_policy_evaluator_328"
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

class PermissionsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Permissions (PRM)."""

    def __init__(self, capacity: int = 428):
        self.capacity = capacity
        self._permissions_policy_evaluator_items: Dict[str, PermissionsPolicyEvaluatorDescriptor] = {}
        self._permissions_policy_evaluator_events: List[str] = []

    def register_scope_matrix_prm(self, item: PermissionsPolicyEvaluatorDescriptor) -> PermissionsPolicyEvaluatorDescriptor:
        """Register ScopeMatrix descriptor inside Permissions policy_evaluator."""
        uid = item.permissions_uid
        self._permissions_policy_evaluator_items[uid] = item
        self._permissions_policy_evaluator_events.append(f"PRM:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_role_binding_prm(self) -> Dict[str, Any]:
        """Summarize eval_micros and scope_depth across registered RoleBinding records."""
        items = list(self._permissions_policy_evaluator_items.values())
        if not items:
            return {"domain": "permissions", "archetype": "policy_evaluator", "count": 0, "eval_micros_avg": 0.0}
        avg_m0 = sum(getattr(it, "eval_micros", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scope_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "permissions",
            "archetype": "policy_evaluator",
            "count": len(items),
            "eval_micros_avg": round(avg_m0, 4),
            "scope_depth_avg": round(avg_m1, 4),
        }

@dataclass
class PermissionsPolicyEvaluatorScopeMatrixRecord:
    """Institutional Policy Evaluator record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_poev_stage: str = "EVALUATED"
    eval_micros_poev: float = 8.4
    prm_poev_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "poev", "scope_matrix"])
    prm_poev_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_poev(self, weight: float = 1.73) -> float:
        """Evaluate poev weighted eval_micros score for ScopeMatrix."""
        prm_poev_scope__raw = (self.eval_micros_poev * weight) + 4.4
        prm_poev_scope__clamped = max(4.0, min(78.0, prm_poev_scope__raw))
        return round(prm_poev_scope__clamped, 4)

    def validate_scope_matrix_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix policy_evaluator invariants and eval_micros bounds [4.0, 78.0]."""
        prm_poev_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_poev_scope__issues.append("PRM-poev-01: missing scope_matrix_id")
        if self.eval_micros_poev < 4.0 or self.eval_micros_poev > 78.0:
            prm_poev_scope__issues.append(f"PRM-poev-01: eval_micros={self.eval_micros_poev} outside [4.0, 78.0]")
        if self.permissions_poev_stage not in PRM_POLICY_EVALUATOR_STATES:
            prm_poev_scope__issues.append(f"PRM-poev-01: invalid stage {self.permissions_poev_stage}")
        return len(prm_poev_scope__issues) == 0, prm_poev_scope__issues


class PermissionsPolicyEvaluatorScopeMatrixProcessor:
    """Institutional Policy Evaluator processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 78
    PRM_SCOPE_MATRIX_FACTOR = 1.73

    def __init__(self):
        self._prm_poev_scope__registry: Dict[str, PermissionsPolicyEvaluatorScopeMatrixRecord] = {}
        self._prm_poev_scope__audit: List[str] = []

    def upsert_scope_matrix_poev(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsPolicyEvaluatorScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in policy_evaluator."""
        prm_poev_scope__rec = PermissionsPolicyEvaluatorScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_poev_stage=stage,
            eval_micros_poev=float(value),
        )
        self._prm_poev_scope__registry[rec_id] = prm_poev_scope__rec
        self._prm_poev_scope__audit.append(f"PRM:poev:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_poev_scope__rec

    def smooth_scope_matrix_series(self, prm_poev_scope__series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over ScopeMatrix eval_micros time series."""
        if not prm_poev_scope__series:
            return {"entity": "ScopeMatrix", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        prm_poev_scope__ema = prm_poev_scope__series[0] * self.PRM_SCOPE_MATRIX_FACTOR
        prm_poev_scope__prev = prm_poev_scope__ema
        for prm_poev_scope__pt in prm_poev_scope__series[1:]:
            prm_poev_scope__prev = prm_poev_scope__ema
            prm_poev_scope__adj = (prm_poev_scope__pt * self.PRM_SCOPE_MATRIX_FACTOR) + 4.4
            prm_poev_scope__ema = (alpha * prm_poev_scope__adj) + ((1.0 - alpha) * prm_poev_scope__ema)
        return {
            "entity": "ScopeMatrix",
            "metric": "eval_micros",
            "ema": round(prm_poev_scope__ema, 4),
            "slope": round(prm_poev_scope__ema - prm_poev_scope__prev, 4),
        }

    def filter_scope_matrix_above_poev(self, min_eval_micros: float = 4.0) -> List[PermissionsPolicyEvaluatorScopeMatrixRecord]:
        """Return ScopeMatrix records in policy_evaluator where eval_micros_poev >= threshold."""
        return [r for r in self._prm_poev_scope__registry.values() if r.eval_micros_poev >= min_eval_micros]

    def export_scope_matrix_snapshot_poev(self) -> str:
        """Serialize ScopeMatrix policy_evaluator registry state as JSON snapshot."""
        prm_poev_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_poev_stage,
                "eval_micros": r.eval_micros_poev,
                "score": r.compute_scope_matrix_score_poev(),
            }
            for r in self._prm_poev_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "policy_evaluator", "entity": "ScopeMatrix", "rows": prm_poev_scope__rows}, indent=2)

@dataclass
class PermissionsPolicyEvaluatorRoleBindingRecord:
    """Institutional Policy Evaluator record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_poev_stage: str = "GRANTED"
    scope_depth_poev: float = 19.3
    prm_poev_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "poev", "role_binding"])
    prm_poev_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_poev(self, weight: float = 1.05) -> float:
        """Evaluate poev weighted scope_depth score for RoleBinding."""
        prm_poev_role_b_raw = (self.scope_depth_poev * weight) + 4.3
        prm_poev_role_b_clamped = max(15.0, min(107.0, prm_poev_role_b_raw))
        return round(prm_poev_role_b_clamped, 4)

    def validate_role_binding_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding policy_evaluator invariants and scope_depth bounds [15.0, 107.0]."""
        prm_poev_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_poev_role_b_issues.append("PRM-poev-02: missing role_binding_id")
        if self.scope_depth_poev < 15.0 or self.scope_depth_poev > 107.0:
            prm_poev_role_b_issues.append(f"PRM-poev-02: scope_depth={self.scope_depth_poev} outside [15.0, 107.0]")
        if self.permissions_poev_stage not in PRM_POLICY_EVALUATOR_STATES:
            prm_poev_role_b_issues.append(f"PRM-poev-02: invalid stage {self.permissions_poev_stage}")
        return len(prm_poev_role_b_issues) == 0, prm_poev_role_b_issues


class PermissionsPolicyEvaluatorRoleBindingProcessor:
    """Institutional Policy Evaluator processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 107
    PRM_ROLE_BINDING_FACTOR = 1.05

    def __init__(self):
        self._prm_poev_role_b_registry: Dict[str, PermissionsPolicyEvaluatorRoleBindingRecord] = {}
        self._prm_poev_role_b_audit: List[str] = []

    def upsert_role_binding_poev(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsPolicyEvaluatorRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in policy_evaluator."""
        prm_poev_role_b_rec = PermissionsPolicyEvaluatorRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_poev_stage=stage,
            scope_depth_poev=float(value),
        )
        self._prm_poev_role_b_registry[rec_id] = prm_poev_role_b_rec
        self._prm_poev_role_b_audit.append(f"PRM:poev:RoleBinding:{rec_id}={value:.2f}")
        return prm_poev_role_b_rec

    def quantiles_role_binding_band(self, prm_poev_role_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleBinding scope_depth."""
        if not prm_poev_role_b_values:
            return {"entity": "RoleBinding", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_poev_role_b_sorted = sorted(round(v * self.PRM_ROLE_BINDING_FACTOR + 4.3, 4) for v in prm_poev_role_b_values)
        prm_poev_role_b_k = len(prm_poev_role_b_sorted) - 1
        prm_poev_role_b_p25 = prm_poev_role_b_sorted[int(0.25 * prm_poev_role_b_k)]
        prm_poev_role_b_p50 = prm_poev_role_b_sorted[int(0.50 * prm_poev_role_b_k)]
        prm_poev_role_b_p90 = prm_poev_role_b_sorted[int(0.90 * prm_poev_role_b_k)]
        return {
            "entity": "RoleBinding",
            "metric": "scope_depth",
            "p25": prm_poev_role_b_p25,
            "p50": prm_poev_role_b_p50,
            "p90": prm_poev_role_b_p90,
        }

    def filter_role_binding_above_poev(self, min_scope_depth: float = 18.5) -> List[PermissionsPolicyEvaluatorRoleBindingRecord]:
        """Return RoleBinding records in policy_evaluator where scope_depth_poev >= threshold."""
        return [r for r in self._prm_poev_role_b_registry.values() if r.scope_depth_poev >= min_scope_depth]

    def export_role_binding_snapshot_poev(self) -> str:
        """Serialize RoleBinding policy_evaluator registry state as JSON snapshot."""
        prm_poev_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_poev_stage,
                "scope_depth": r.scope_depth_poev,
                "score": r.compute_role_binding_score_poev(),
            }
            for r in self._prm_poev_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "policy_evaluator", "entity": "RoleBinding", "rows": prm_poev_role_b_rows}, indent=2)

@dataclass
class PermissionsPolicyEvaluatorBoundaryGuardRecord:
    """Institutional Policy Evaluator record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_poev_stage: str = "RESTRICTED"
    grant_count_poev: float = 5.2
    prm_poev_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "poev", "boundary_guard"])
    prm_poev_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_poev(self, weight: float = 1.22) -> float:
        """Evaluate poev weighted grant_count score for BoundaryGuard."""
        prm_poev_bounda_raw = (self.grant_count_poev * weight) + 4.2
        prm_poev_bounda_clamped = max(1.0, min(136.0, prm_poev_bounda_raw))
        return round(prm_poev_bounda_clamped, 4)

    def validate_boundary_guard_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard policy_evaluator invariants and grant_count bounds [1.0, 136.0]."""
        prm_poev_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_poev_bounda_issues.append("PRM-poev-03: missing boundary_guard_id")
        if self.grant_count_poev < 1.0 or self.grant_count_poev > 136.0:
            prm_poev_bounda_issues.append(f"PRM-poev-03: grant_count={self.grant_count_poev} outside [1.0, 136.0]")
        if self.permissions_poev_stage not in PRM_POLICY_EVALUATOR_STATES:
            prm_poev_bounda_issues.append(f"PRM-poev-03: invalid stage {self.permissions_poev_stage}")
        return len(prm_poev_bounda_issues) == 0, prm_poev_bounda_issues


class PermissionsPolicyEvaluatorBoundaryGuardProcessor:
    """Institutional Policy Evaluator processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 136
    PRM_BOUNDARY_GUARD_FACTOR = 1.22

    def __init__(self):
        self._prm_poev_bounda_registry: Dict[str, PermissionsPolicyEvaluatorBoundaryGuardRecord] = {}
        self._prm_poev_bounda_audit: List[str] = []

    def upsert_boundary_guard_poev(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsPolicyEvaluatorBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in policy_evaluator."""
        prm_poev_bounda_rec = PermissionsPolicyEvaluatorBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_poev_stage=stage,
            grant_count_poev=float(value),
        )
        self._prm_poev_bounda_registry[rec_id] = prm_poev_bounda_rec
        self._prm_poev_bounda_audit.append(f"PRM:poev:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_poev_bounda_rec

    def audit_boundary_guard_drift(self, prm_poev_bounda_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BoundaryGuard threshold drift and integrity digest."""
        prm_poev_bounda_breaches = [x for x in prm_poev_bounda_obs if x < 1.0 or x > 136.0]
        prm_poev_bounda_digest_src = f"PRM:poev:BoundaryGuard:{len(prm_poev_bounda_obs)}:{len(prm_poev_bounda_breaches)}"
        prm_poev_bounda_digest = hashlib.sha256(prm_poev_bounda_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_poev_bounda_ratio = round(len(prm_poev_bounda_breaches) / float(len(prm_poev_bounda_obs)), 4) if prm_poev_bounda_obs else 0.0
        return {
            "entity": "BoundaryGuard",
            "total": len(prm_poev_bounda_obs),
            "breaches": len(prm_poev_bounda_breaches),
            "breach_ratio": prm_poev_bounda_ratio,
            "digest": prm_poev_bounda_digest,
        }

    def filter_boundary_guard_above_poev(self, min_grant_count: float = 8.0) -> List[PermissionsPolicyEvaluatorBoundaryGuardRecord]:
        """Return BoundaryGuard records in policy_evaluator where grant_count_poev >= threshold."""
        return [r for r in self._prm_poev_bounda_registry.values() if r.grant_count_poev >= min_grant_count]

    def export_boundary_guard_snapshot_poev(self) -> str:
        """Serialize BoundaryGuard policy_evaluator registry state as JSON snapshot."""
        prm_poev_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_poev_stage,
                "grant_count": r.grant_count_poev,
                "score": r.compute_boundary_guard_score_poev(),
            }
            for r in self._prm_poev_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "policy_evaluator", "entity": "BoundaryGuard", "rows": prm_poev_bounda_rows}, indent=2)

@dataclass
class PermissionsPolicyEvaluatorPolicyTupleRecord:
    """Institutional Policy Evaluator record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_poev_stage: str = "REVOKED"
    deny_ratio_poev: float = 16.1
    prm_poev_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "poev", "policy_tuple"])
    prm_poev_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_poev(self, weight: float = 1.39) -> float:
        """Evaluate poev weighted deny_ratio score for PolicyTuple."""
        prm_poev_policy_raw = (self.deny_ratio_poev * weight) + 4.1
        prm_poev_policy_clamped = max(12.0, min(165.0, prm_poev_policy_raw))
        return round(prm_poev_policy_clamped, 4)

    def validate_policy_tuple_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple policy_evaluator invariants and deny_ratio bounds [12.0, 165.0]."""
        prm_poev_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_poev_policy_issues.append("PRM-poev-04: missing policy_tuple_id")
        if self.deny_ratio_poev < 12.0 or self.deny_ratio_poev > 165.0:
            prm_poev_policy_issues.append(f"PRM-poev-04: deny_ratio={self.deny_ratio_poev} outside [12.0, 165.0]")
        if self.permissions_poev_stage not in PRM_POLICY_EVALUATOR_STATES:
            prm_poev_policy_issues.append(f"PRM-poev-04: invalid stage {self.permissions_poev_stage}")
        return len(prm_poev_policy_issues) == 0, prm_poev_policy_issues


class PermissionsPolicyEvaluatorPolicyTupleProcessor:
    """Institutional Policy Evaluator processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 165
    PRM_POLICY_TUPLE_FACTOR = 1.39

    def __init__(self):
        self._prm_poev_policy_registry: Dict[str, PermissionsPolicyEvaluatorPolicyTupleRecord] = {}
        self._prm_poev_policy_audit: List[str] = []

    def upsert_policy_tuple_poev(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsPolicyEvaluatorPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in policy_evaluator."""
        prm_poev_policy_rec = PermissionsPolicyEvaluatorPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_poev_stage=stage,
            deny_ratio_poev=float(value),
        )
        self._prm_poev_policy_registry[rec_id] = prm_poev_policy_rec
        self._prm_poev_policy_audit.append(f"PRM:poev:PolicyTuple:{rec_id}={value:.2f}")
        return prm_poev_policy_rec

    def entropy_policy_tuple_buckets(self, prm_poev_policy_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PolicyTuple."""
        if not prm_poev_policy_points:
            return {"entity": "PolicyTuple", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        prm_poev_policy_lo, prm_poev_policy_hi = min(prm_poev_policy_points), max(prm_poev_policy_points)
        prm_poev_policy_span = (prm_poev_policy_hi - prm_poev_policy_lo) or 1.0
        prm_poev_policy_hist = [0] * bins
        for prm_poev_policy_p in prm_poev_policy_points:
            prm_poev_policy_bi = min(bins - 1, int(((prm_poev_policy_p - prm_poev_policy_lo) / prm_poev_policy_span) * bins))
            prm_poev_policy_hist[prm_poev_policy_bi] += 1
        prm_poev_policy_tot = float(len(prm_poev_policy_points))
        prm_poev_policy_ent = -sum((c / prm_poev_policy_tot) * math.log2(c / prm_poev_policy_tot) for c in prm_poev_policy_hist if c > 0)
        return {
            "entity": "PolicyTuple",
            "bins": prm_poev_policy_hist,
            "entropy": round(prm_poev_policy_ent, 4),
        }

    def filter_policy_tuple_above_poev(self, min_deny_ratio: float = 22.5) -> List[PermissionsPolicyEvaluatorPolicyTupleRecord]:
        """Return PolicyTuple records in policy_evaluator where deny_ratio_poev >= threshold."""
        return [r for r in self._prm_poev_policy_registry.values() if r.deny_ratio_poev >= min_deny_ratio]

    def export_policy_tuple_snapshot_poev(self) -> str:
        """Serialize PolicyTuple policy_evaluator registry state as JSON snapshot."""
        prm_poev_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_poev_stage,
                "deny_ratio": r.deny_ratio_poev,
                "score": r.compute_policy_tuple_score_poev(),
            }
            for r in self._prm_poev_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "policy_evaluator", "entity": "PolicyTuple", "rows": prm_poev_policy_rows}, indent=2)

@dataclass
class PermissionsPolicyEvaluatorGrantOverrideRecord:
    """Institutional Policy Evaluator record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_poev_stage: str = "EVALUATED"
    eval_micros_poev: float = 27.0
    prm_poev_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "poev", "grant_override"])
    prm_poev_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_poev(self, weight: float = 1.56) -> float:
        """Evaluate poev weighted eval_micros score for GrantOverride."""
        prm_poev_grant__raw = (self.eval_micros_poev * weight) + 4.0
        prm_poev_grant__clamped = max(23.0, min(194.0, prm_poev_grant__raw))
        return round(prm_poev_grant__clamped, 4)

    def validate_grant_override_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride policy_evaluator invariants and eval_micros bounds [23.0, 194.0]."""
        prm_poev_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_poev_grant__issues.append("PRM-poev-05: missing grant_override_id")
        if self.eval_micros_poev < 23.0 or self.eval_micros_poev > 194.0:
            prm_poev_grant__issues.append(f"PRM-poev-05: eval_micros={self.eval_micros_poev} outside [23.0, 194.0]")
        if self.permissions_poev_stage not in PRM_POLICY_EVALUATOR_STATES:
            prm_poev_grant__issues.append(f"PRM-poev-05: invalid stage {self.permissions_poev_stage}")
        return len(prm_poev_grant__issues) == 0, prm_poev_grant__issues


class PermissionsPolicyEvaluatorGrantOverrideProcessor:
    """Institutional Policy Evaluator processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 194
    PRM_GRANT_OVERRIDE_FACTOR = 1.56

    def __init__(self):
        self._prm_poev_grant__registry: Dict[str, PermissionsPolicyEvaluatorGrantOverrideRecord] = {}
        self._prm_poev_grant__audit: List[str] = []

    def upsert_grant_override_poev(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsPolicyEvaluatorGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in policy_evaluator."""
        prm_poev_grant__rec = PermissionsPolicyEvaluatorGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_poev_stage=stage,
            eval_micros_poev=float(value),
        )
        self._prm_poev_grant__registry[rec_id] = prm_poev_grant__rec
        self._prm_poev_grant__audit.append(f"PRM:poev:GrantOverride:{rec_id}={value:.2f}")
        return prm_poev_grant__rec

    def evaluate_grant_override_cohort(self, prm_poev_grant__samples: List[float]) -> Dict[str, Any]:
        """Compute GrantOverride cohort dispersion and z-score outlier count."""
        if not prm_poev_grant__samples:
            return {"entity": "GrantOverride", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        prm_poev_grant__scaled = [round((v * self.PRM_GRANT_OVERRIDE_FACTOR) + 4.0, 4) for v in prm_poev_grant__samples]
        prm_poev_grant__n = len(prm_poev_grant__scaled)
        prm_poev_grant__mean = sum(prm_poev_grant__scaled) / float(prm_poev_grant__n)
        prm_poev_grant__var = sum((x - prm_poev_grant__mean) ** 2 for x in prm_poev_grant__scaled) / float(prm_poev_grant__n)
        prm_poev_grant__std = math.sqrt(prm_poev_grant__var) or 1e-6
        prm_poev_grant__outliers = sum(1 for x in prm_poev_grant__scaled if abs(x - prm_poev_grant__mean) > 2.0 * prm_poev_grant__std)
        return {
            "entity": "GrantOverride",
            "metric": "eval_micros",
            "count": prm_poev_grant__n,
            "mean": round(prm_poev_grant__mean, 4),
            "std_dev": round(prm_poev_grant__std, 4),
            "outliers": prm_poev_grant__outliers,
        }

    def filter_grant_override_above_poev(self, min_eval_micros: float = 37.0) -> List[PermissionsPolicyEvaluatorGrantOverrideRecord]:
        """Return GrantOverride records in policy_evaluator where eval_micros_poev >= threshold."""
        return [r for r in self._prm_poev_grant__registry.values() if r.eval_micros_poev >= min_eval_micros]

    def export_grant_override_snapshot_poev(self) -> str:
        """Serialize GrantOverride policy_evaluator registry state as JSON snapshot."""
        prm_poev_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_poev_stage,
                "eval_micros": r.eval_micros_poev,
                "score": r.compute_grant_override_score_poev(),
            }
            for r in self._prm_poev_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "policy_evaluator", "entity": "GrantOverride", "rows": prm_poev_grant__rows}, indent=2)

@dataclass
class PermissionsPolicyEvaluatorDenyCacheRecord:
    """Institutional Policy Evaluator record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_poev_stage: str = "GRANTED"
    scope_depth_poev: float = 12.9
    prm_poev_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "poev", "deny_cache"])
    prm_poev_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_poev(self, weight: float = 1.73) -> float:
        """Evaluate poev weighted scope_depth score for DenyCache."""
        prm_poev_deny_c_raw = (self.scope_depth_poev * weight) + 3.9
        prm_poev_deny_c_clamped = max(9.0, min(73.0, prm_poev_deny_c_raw))
        return round(prm_poev_deny_c_clamped, 4)

    def validate_deny_cache_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache policy_evaluator invariants and scope_depth bounds [9.0, 73.0]."""
        prm_poev_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_poev_deny_c_issues.append("PRM-poev-06: missing deny_cache_id")
        if self.scope_depth_poev < 9.0 or self.scope_depth_poev > 73.0:
            prm_poev_deny_c_issues.append(f"PRM-poev-06: scope_depth={self.scope_depth_poev} outside [9.0, 73.0]")
        if self.permissions_poev_stage not in PRM_POLICY_EVALUATOR_STATES:
            prm_poev_deny_c_issues.append(f"PRM-poev-06: invalid stage {self.permissions_poev_stage}")
        return len(prm_poev_deny_c_issues) == 0, prm_poev_deny_c_issues


class PermissionsPolicyEvaluatorDenyCacheProcessor:
    """Institutional Policy Evaluator processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 73
    PRM_DENY_CACHE_FACTOR = 1.73

    def __init__(self):
        self._prm_poev_deny_c_registry: Dict[str, PermissionsPolicyEvaluatorDenyCacheRecord] = {}
        self._prm_poev_deny_c_audit: List[str] = []

    def upsert_deny_cache_poev(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsPolicyEvaluatorDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in policy_evaluator."""
        prm_poev_deny_c_rec = PermissionsPolicyEvaluatorDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_poev_stage=stage,
            scope_depth_poev=float(value),
        )
        self._prm_poev_deny_c_registry[rec_id] = prm_poev_deny_c_rec
        self._prm_poev_deny_c_audit.append(f"PRM:poev:DenyCache:{rec_id}={value:.2f}")
        return prm_poev_deny_c_rec

    def smooth_deny_cache_series(self, prm_poev_deny_c_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over DenyCache scope_depth time series."""
        if not prm_poev_deny_c_series:
            return {"entity": "DenyCache", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        prm_poev_deny_c_ema = prm_poev_deny_c_series[0] * self.PRM_DENY_CACHE_FACTOR
        prm_poev_deny_c_prev = prm_poev_deny_c_ema
        for prm_poev_deny_c_pt in prm_poev_deny_c_series[1:]:
            prm_poev_deny_c_prev = prm_poev_deny_c_ema
            prm_poev_deny_c_adj = (prm_poev_deny_c_pt * self.PRM_DENY_CACHE_FACTOR) + 3.9
            prm_poev_deny_c_ema = (alpha * prm_poev_deny_c_adj) + ((1.0 - alpha) * prm_poev_deny_c_ema)
        return {
            "entity": "DenyCache",
            "metric": "scope_depth",
            "ema": round(prm_poev_deny_c_ema, 4),
            "slope": round(prm_poev_deny_c_ema - prm_poev_deny_c_prev, 4),
        }

    def filter_deny_cache_above_poev(self, min_scope_depth: float = 26.5) -> List[PermissionsPolicyEvaluatorDenyCacheRecord]:
        """Return DenyCache records in policy_evaluator where scope_depth_poev >= threshold."""
        return [r for r in self._prm_poev_deny_c_registry.values() if r.scope_depth_poev >= min_scope_depth]

    def export_deny_cache_snapshot_poev(self) -> str:
        """Serialize DenyCache policy_evaluator registry state as JSON snapshot."""
        prm_poev_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_poev_stage,
                "scope_depth": r.scope_depth_poev,
                "score": r.compute_deny_cache_score_poev(),
            }
            for r in self._prm_poev_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "policy_evaluator", "entity": "DenyCache", "rows": prm_poev_deny_c_rows}, indent=2)
