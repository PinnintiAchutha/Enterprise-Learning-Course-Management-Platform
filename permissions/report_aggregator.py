"""Enterprise LMS Permissions: Analytical Report Aggregator.

Domain Code: PRM | Module: permissions.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_REPORT_AGGREGATOR_VERSION = "2.6.3"
PRM_REPORT_AGGREGATOR_SEED = 293
PRM_REPORT_AGGREGATOR_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_REPORT_AGGREGATOR_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsReportAggregatorDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.68
    scope_depth: float = 2.15
    grant_count: float = 33.0
    deny_ratio: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_report_aggregator_293"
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

class PermissionsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Permissions (PRM)."""

    def __init__(self, capacity: int = 393):
        self.capacity = capacity
        self._permissions_report_aggregator_items: Dict[str, PermissionsReportAggregatorDescriptor] = {}
        self._permissions_report_aggregator_events: List[str] = []

    def register_scope_matrix_prm(self, item: PermissionsReportAggregatorDescriptor) -> PermissionsReportAggregatorDescriptor:
        """Register ScopeMatrix descriptor inside Permissions report_aggregator."""
        uid = item.permissions_uid
        self._permissions_report_aggregator_items[uid] = item
        self._permissions_report_aggregator_events.append(f"PRM:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_role_binding_prm(self) -> Dict[str, Any]:
        """Summarize eval_micros and scope_depth across registered RoleBinding records."""
        items = list(self._permissions_report_aggregator_items.values())
        if not items:
            return {"domain": "permissions", "archetype": "report_aggregator", "count": 0, "eval_micros_avg": 0.0}
        avg_m0 = sum(getattr(it, "eval_micros", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scope_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "permissions",
            "archetype": "report_aggregator",
            "count": len(items),
            "eval_micros_avg": round(avg_m0, 4),
            "scope_depth_avg": round(avg_m1, 4),
        }

@dataclass
class PermissionsReportAggregatorScopeMatrixRecord:
    """Analytical Report Aggregator record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_reag_stage: str = "EVALUATED"
    eval_micros_reag: float = 22.3
    prm_reag_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "reag", "scope_matrix"])
    prm_reag_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_reag(self, weight: float = 1.38) -> float:
        """Evaluate reag weighted eval_micros score for ScopeMatrix."""
        prm_reag_scope__raw = (self.eval_micros_reag * weight) + 3.3
        prm_reag_scope__clamped = max(19.0, min(193.0, prm_reag_scope__raw))
        return round(prm_reag_scope__clamped, 4)

    def validate_scope_matrix_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix report_aggregator invariants and eval_micros bounds [19.0, 193.0]."""
        prm_reag_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_reag_scope__issues.append("PRM-reag-01: missing scope_matrix_id")
        if self.eval_micros_reag < 19.0 or self.eval_micros_reag > 193.0:
            prm_reag_scope__issues.append(f"PRM-reag-01: eval_micros={self.eval_micros_reag} outside [19.0, 193.0]")
        if self.permissions_reag_stage not in PRM_REPORT_AGGREGATOR_STATES:
            prm_reag_scope__issues.append(f"PRM-reag-01: invalid stage {self.permissions_reag_stage}")
        return len(prm_reag_scope__issues) == 0, prm_reag_scope__issues


class PermissionsReportAggregatorScopeMatrixProcessor:
    """Analytical Report Aggregator processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 193
    PRM_SCOPE_MATRIX_FACTOR = 1.38

    def __init__(self):
        self._prm_reag_scope__registry: Dict[str, PermissionsReportAggregatorScopeMatrixRecord] = {}
        self._prm_reag_scope__audit: List[str] = []

    def upsert_scope_matrix_reag(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsReportAggregatorScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in report_aggregator."""
        prm_reag_scope__rec = PermissionsReportAggregatorScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_reag_stage=stage,
            eval_micros_reag=float(value),
        )
        self._prm_reag_scope__registry[rec_id] = prm_reag_scope__rec
        self._prm_reag_scope__audit.append(f"PRM:reag:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_reag_scope__rec

    def smooth_scope_matrix_series(self, prm_reag_scope__series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over ScopeMatrix eval_micros time series."""
        if not prm_reag_scope__series:
            return {"entity": "ScopeMatrix", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        prm_reag_scope__ema = prm_reag_scope__series[0] * self.PRM_SCOPE_MATRIX_FACTOR
        prm_reag_scope__prev = prm_reag_scope__ema
        for prm_reag_scope__pt in prm_reag_scope__series[1:]:
            prm_reag_scope__prev = prm_reag_scope__ema
            prm_reag_scope__adj = (prm_reag_scope__pt * self.PRM_SCOPE_MATRIX_FACTOR) + 3.3
            prm_reag_scope__ema = (alpha * prm_reag_scope__adj) + ((1.0 - alpha) * prm_reag_scope__ema)
        return {
            "entity": "ScopeMatrix",
            "metric": "eval_micros",
            "ema": round(prm_reag_scope__ema, 4),
            "slope": round(prm_reag_scope__ema - prm_reag_scope__prev, 4),
        }

    def filter_scope_matrix_above_reag(self, min_eval_micros: float = 19.0) -> List[PermissionsReportAggregatorScopeMatrixRecord]:
        """Return ScopeMatrix records in report_aggregator where eval_micros_reag >= threshold."""
        return [r for r in self._prm_reag_scope__registry.values() if r.eval_micros_reag >= min_eval_micros]

    def export_scope_matrix_snapshot_reag(self) -> str:
        """Serialize ScopeMatrix report_aggregator registry state as JSON snapshot."""
        prm_reag_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_reag_stage,
                "eval_micros": r.eval_micros_reag,
                "score": r.compute_scope_matrix_score_reag(),
            }
            for r in self._prm_reag_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "report_aggregator", "entity": "ScopeMatrix", "rows": prm_reag_scope__rows}, indent=2)

@dataclass
class PermissionsReportAggregatorRoleBindingRecord:
    """Analytical Report Aggregator record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_reag_stage: str = "GRANTED"
    scope_depth_reag: float = 9.4
    prm_reag_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "reag", "role_binding"])
    prm_reag_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_reag(self, weight: float = 1.55) -> float:
        """Evaluate reag weighted scope_depth score for RoleBinding."""
        prm_reag_role_b_raw = (self.scope_depth_reag * weight) + 4.4
        prm_reag_role_b_clamped = max(5.0, min(72.0, prm_reag_role_b_raw))
        return round(prm_reag_role_b_clamped, 4)

    def validate_role_binding_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding report_aggregator invariants and scope_depth bounds [5.0, 72.0]."""
        prm_reag_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_reag_role_b_issues.append("PRM-reag-02: missing role_binding_id")
        if self.scope_depth_reag < 5.0 or self.scope_depth_reag > 72.0:
            prm_reag_role_b_issues.append(f"PRM-reag-02: scope_depth={self.scope_depth_reag} outside [5.0, 72.0]")
        if self.permissions_reag_stage not in PRM_REPORT_AGGREGATOR_STATES:
            prm_reag_role_b_issues.append(f"PRM-reag-02: invalid stage {self.permissions_reag_stage}")
        return len(prm_reag_role_b_issues) == 0, prm_reag_role_b_issues


class PermissionsReportAggregatorRoleBindingProcessor:
    """Analytical Report Aggregator processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 72
    PRM_ROLE_BINDING_FACTOR = 1.55

    def __init__(self):
        self._prm_reag_role_b_registry: Dict[str, PermissionsReportAggregatorRoleBindingRecord] = {}
        self._prm_reag_role_b_audit: List[str] = []

    def upsert_role_binding_reag(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsReportAggregatorRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in report_aggregator."""
        prm_reag_role_b_rec = PermissionsReportAggregatorRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_reag_stage=stage,
            scope_depth_reag=float(value),
        )
        self._prm_reag_role_b_registry[rec_id] = prm_reag_role_b_rec
        self._prm_reag_role_b_audit.append(f"PRM:reag:RoleBinding:{rec_id}={value:.2f}")
        return prm_reag_role_b_rec

    def quantiles_role_binding_band(self, prm_reag_role_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoleBinding scope_depth."""
        if not prm_reag_role_b_values:
            return {"entity": "RoleBinding", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_reag_role_b_sorted = sorted(round(v * self.PRM_ROLE_BINDING_FACTOR + 4.4, 4) for v in prm_reag_role_b_values)
        prm_reag_role_b_k = len(prm_reag_role_b_sorted) - 1
        prm_reag_role_b_p25 = prm_reag_role_b_sorted[int(0.25 * prm_reag_role_b_k)]
        prm_reag_role_b_p50 = prm_reag_role_b_sorted[int(0.50 * prm_reag_role_b_k)]
        prm_reag_role_b_p90 = prm_reag_role_b_sorted[int(0.90 * prm_reag_role_b_k)]
        return {
            "entity": "RoleBinding",
            "metric": "scope_depth",
            "p25": prm_reag_role_b_p25,
            "p50": prm_reag_role_b_p50,
            "p90": prm_reag_role_b_p90,
        }

    def filter_role_binding_above_reag(self, min_scope_depth: float = 8.5) -> List[PermissionsReportAggregatorRoleBindingRecord]:
        """Return RoleBinding records in report_aggregator where scope_depth_reag >= threshold."""
        return [r for r in self._prm_reag_role_b_registry.values() if r.scope_depth_reag >= min_scope_depth]

    def export_role_binding_snapshot_reag(self) -> str:
        """Serialize RoleBinding report_aggregator registry state as JSON snapshot."""
        prm_reag_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_reag_stage,
                "scope_depth": r.scope_depth_reag,
                "score": r.compute_role_binding_score_reag(),
            }
            for r in self._prm_reag_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "report_aggregator", "entity": "RoleBinding", "rows": prm_reag_role_b_rows}, indent=2)

@dataclass
class PermissionsReportAggregatorBoundaryGuardRecord:
    """Analytical Report Aggregator record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_reag_stage: str = "RESTRICTED"
    grant_count_reag: float = 16.8
    prm_reag_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "reag", "boundary_guard"])
    prm_reag_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_reag(self, weight: float = 1.72) -> float:
        """Evaluate reag weighted grant_count score for BoundaryGuard."""
        prm_reag_bounda_raw = (self.grant_count_reag * weight) + 0.8
        prm_reag_bounda_clamped = max(16.0, min(101.0, prm_reag_bounda_raw))
        return round(prm_reag_bounda_clamped, 4)

    def validate_boundary_guard_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard report_aggregator invariants and grant_count bounds [16.0, 101.0]."""
        prm_reag_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_reag_bounda_issues.append("PRM-reag-03: missing boundary_guard_id")
        if self.grant_count_reag < 16.0 or self.grant_count_reag > 101.0:
            prm_reag_bounda_issues.append(f"PRM-reag-03: grant_count={self.grant_count_reag} outside [16.0, 101.0]")
        if self.permissions_reag_stage not in PRM_REPORT_AGGREGATOR_STATES:
            prm_reag_bounda_issues.append(f"PRM-reag-03: invalid stage {self.permissions_reag_stage}")
        return len(prm_reag_bounda_issues) == 0, prm_reag_bounda_issues


class PermissionsReportAggregatorBoundaryGuardProcessor:
    """Analytical Report Aggregator processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 101
    PRM_BOUNDARY_GUARD_FACTOR = 1.72

    def __init__(self):
        self._prm_reag_bounda_registry: Dict[str, PermissionsReportAggregatorBoundaryGuardRecord] = {}
        self._prm_reag_bounda_audit: List[str] = []

    def upsert_boundary_guard_reag(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsReportAggregatorBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in report_aggregator."""
        prm_reag_bounda_rec = PermissionsReportAggregatorBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_reag_stage=stage,
            grant_count_reag=float(value),
        )
        self._prm_reag_bounda_registry[rec_id] = prm_reag_bounda_rec
        self._prm_reag_bounda_audit.append(f"PRM:reag:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_reag_bounda_rec

    def audit_boundary_guard_drift(self, prm_reag_bounda_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BoundaryGuard threshold drift and integrity digest."""
        prm_reag_bounda_breaches = [x for x in prm_reag_bounda_obs if x < 16.0 or x > 101.0]
        prm_reag_bounda_digest_src = f"PRM:reag:BoundaryGuard:{len(prm_reag_bounda_obs)}:{len(prm_reag_bounda_breaches)}"
        prm_reag_bounda_digest = hashlib.sha256(prm_reag_bounda_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_reag_bounda_ratio = round(len(prm_reag_bounda_breaches) / float(len(prm_reag_bounda_obs)), 4) if prm_reag_bounda_obs else 0.0
        return {
            "entity": "BoundaryGuard",
            "total": len(prm_reag_bounda_obs),
            "breaches": len(prm_reag_bounda_breaches),
            "breach_ratio": prm_reag_bounda_ratio,
            "digest": prm_reag_bounda_digest,
        }

    def filter_boundary_guard_above_reag(self, min_grant_count: float = 23.0) -> List[PermissionsReportAggregatorBoundaryGuardRecord]:
        """Return BoundaryGuard records in report_aggregator where grant_count_reag >= threshold."""
        return [r for r in self._prm_reag_bounda_registry.values() if r.grant_count_reag >= min_grant_count]

    def export_boundary_guard_snapshot_reag(self) -> str:
        """Serialize BoundaryGuard report_aggregator registry state as JSON snapshot."""
        prm_reag_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_reag_stage,
                "grant_count": r.grant_count_reag,
                "score": r.compute_boundary_guard_score_reag(),
            }
            for r in self._prm_reag_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "report_aggregator", "entity": "BoundaryGuard", "rows": prm_reag_bounda_rows}, indent=2)

@dataclass
class PermissionsReportAggregatorPolicyTupleRecord:
    """Analytical Report Aggregator record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_reag_stage: str = "REVOKED"
    deny_ratio_reag: float = 3.9
    prm_reag_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "reag", "policy_tuple"])
    prm_reag_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_reag(self, weight: float = 1.04) -> float:
        """Evaluate reag weighted deny_ratio score for PolicyTuple."""
        prm_reag_policy_raw = (self.deny_ratio_reag * weight) + 1.9
        prm_reag_policy_clamped = max(2.0, min(130.0, prm_reag_policy_raw))
        return round(prm_reag_policy_clamped, 4)

    def validate_policy_tuple_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple report_aggregator invariants and deny_ratio bounds [2.0, 130.0]."""
        prm_reag_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_reag_policy_issues.append("PRM-reag-04: missing policy_tuple_id")
        if self.deny_ratio_reag < 2.0 or self.deny_ratio_reag > 130.0:
            prm_reag_policy_issues.append(f"PRM-reag-04: deny_ratio={self.deny_ratio_reag} outside [2.0, 130.0]")
        if self.permissions_reag_stage not in PRM_REPORT_AGGREGATOR_STATES:
            prm_reag_policy_issues.append(f"PRM-reag-04: invalid stage {self.permissions_reag_stage}")
        return len(prm_reag_policy_issues) == 0, prm_reag_policy_issues


class PermissionsReportAggregatorPolicyTupleProcessor:
    """Analytical Report Aggregator processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 130
    PRM_POLICY_TUPLE_FACTOR = 1.04

    def __init__(self):
        self._prm_reag_policy_registry: Dict[str, PermissionsReportAggregatorPolicyTupleRecord] = {}
        self._prm_reag_policy_audit: List[str] = []

    def upsert_policy_tuple_reag(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsReportAggregatorPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in report_aggregator."""
        prm_reag_policy_rec = PermissionsReportAggregatorPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_reag_stage=stage,
            deny_ratio_reag=float(value),
        )
        self._prm_reag_policy_registry[rec_id] = prm_reag_policy_rec
        self._prm_reag_policy_audit.append(f"PRM:reag:PolicyTuple:{rec_id}={value:.2f}")
        return prm_reag_policy_rec

    def entropy_policy_tuple_buckets(self, prm_reag_policy_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PolicyTuple."""
        if not prm_reag_policy_points:
            return {"entity": "PolicyTuple", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        prm_reag_policy_lo, prm_reag_policy_hi = min(prm_reag_policy_points), max(prm_reag_policy_points)
        prm_reag_policy_span = (prm_reag_policy_hi - prm_reag_policy_lo) or 1.0
        prm_reag_policy_hist = [0] * bins
        for prm_reag_policy_p in prm_reag_policy_points:
            prm_reag_policy_bi = min(bins - 1, int(((prm_reag_policy_p - prm_reag_policy_lo) / prm_reag_policy_span) * bins))
            prm_reag_policy_hist[prm_reag_policy_bi] += 1
        prm_reag_policy_tot = float(len(prm_reag_policy_points))
        prm_reag_policy_ent = -sum((c / prm_reag_policy_tot) * math.log2(c / prm_reag_policy_tot) for c in prm_reag_policy_hist if c > 0)
        return {
            "entity": "PolicyTuple",
            "bins": prm_reag_policy_hist,
            "entropy": round(prm_reag_policy_ent, 4),
        }

    def filter_policy_tuple_above_reag(self, min_deny_ratio: float = 12.5) -> List[PermissionsReportAggregatorPolicyTupleRecord]:
        """Return PolicyTuple records in report_aggregator where deny_ratio_reag >= threshold."""
        return [r for r in self._prm_reag_policy_registry.values() if r.deny_ratio_reag >= min_deny_ratio]

    def export_policy_tuple_snapshot_reag(self) -> str:
        """Serialize PolicyTuple report_aggregator registry state as JSON snapshot."""
        prm_reag_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_reag_stage,
                "deny_ratio": r.deny_ratio_reag,
                "score": r.compute_policy_tuple_score_reag(),
            }
            for r in self._prm_reag_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "report_aggregator", "entity": "PolicyTuple", "rows": prm_reag_policy_rows}, indent=2)

@dataclass
class PermissionsReportAggregatorGrantOverrideRecord:
    """Analytical Report Aggregator record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_reag_stage: str = "EVALUATED"
    eval_micros_reag: float = 16.0
    prm_reag_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "reag", "grant_override"])
    prm_reag_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_reag(self, weight: float = 1.21) -> float:
        """Evaluate reag weighted eval_micros score for GrantOverride."""
        prm_reag_grant__raw = (self.eval_micros_reag * weight) + 3.0
        prm_reag_grant__clamped = max(13.0, min(159.0, prm_reag_grant__raw))
        return round(prm_reag_grant__clamped, 4)

    def validate_grant_override_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride report_aggregator invariants and eval_micros bounds [13.0, 159.0]."""
        prm_reag_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_reag_grant__issues.append("PRM-reag-05: missing grant_override_id")
        if self.eval_micros_reag < 13.0 or self.eval_micros_reag > 159.0:
            prm_reag_grant__issues.append(f"PRM-reag-05: eval_micros={self.eval_micros_reag} outside [13.0, 159.0]")
        if self.permissions_reag_stage not in PRM_REPORT_AGGREGATOR_STATES:
            prm_reag_grant__issues.append(f"PRM-reag-05: invalid stage {self.permissions_reag_stage}")
        return len(prm_reag_grant__issues) == 0, prm_reag_grant__issues


class PermissionsReportAggregatorGrantOverrideProcessor:
    """Analytical Report Aggregator processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 159
    PRM_GRANT_OVERRIDE_FACTOR = 1.21

    def __init__(self):
        self._prm_reag_grant__registry: Dict[str, PermissionsReportAggregatorGrantOverrideRecord] = {}
        self._prm_reag_grant__audit: List[str] = []

    def upsert_grant_override_reag(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsReportAggregatorGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in report_aggregator."""
        prm_reag_grant__rec = PermissionsReportAggregatorGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_reag_stage=stage,
            eval_micros_reag=float(value),
        )
        self._prm_reag_grant__registry[rec_id] = prm_reag_grant__rec
        self._prm_reag_grant__audit.append(f"PRM:reag:GrantOverride:{rec_id}={value:.2f}")
        return prm_reag_grant__rec

    def evaluate_grant_override_cohort(self, prm_reag_grant__samples: List[float]) -> Dict[str, Any]:
        """Compute GrantOverride cohort dispersion and z-score outlier count."""
        if not prm_reag_grant__samples:
            return {"entity": "GrantOverride", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        prm_reag_grant__scaled = [round((v * self.PRM_GRANT_OVERRIDE_FACTOR) + 3.0, 4) for v in prm_reag_grant__samples]
        prm_reag_grant__n = len(prm_reag_grant__scaled)
        prm_reag_grant__mean = sum(prm_reag_grant__scaled) / float(prm_reag_grant__n)
        prm_reag_grant__var = sum((x - prm_reag_grant__mean) ** 2 for x in prm_reag_grant__scaled) / float(prm_reag_grant__n)
        prm_reag_grant__std = math.sqrt(prm_reag_grant__var) or 1e-6
        prm_reag_grant__outliers = sum(1 for x in prm_reag_grant__scaled if abs(x - prm_reag_grant__mean) > 2.0 * prm_reag_grant__std)
        return {
            "entity": "GrantOverride",
            "metric": "eval_micros",
            "count": prm_reag_grant__n,
            "mean": round(prm_reag_grant__mean, 4),
            "std_dev": round(prm_reag_grant__std, 4),
            "outliers": prm_reag_grant__outliers,
        }

    def filter_grant_override_above_reag(self, min_eval_micros: float = 27.0) -> List[PermissionsReportAggregatorGrantOverrideRecord]:
        """Return GrantOverride records in report_aggregator where eval_micros_reag >= threshold."""
        return [r for r in self._prm_reag_grant__registry.values() if r.eval_micros_reag >= min_eval_micros]

    def export_grant_override_snapshot_reag(self) -> str:
        """Serialize GrantOverride report_aggregator registry state as JSON snapshot."""
        prm_reag_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_reag_stage,
                "eval_micros": r.eval_micros_reag,
                "score": r.compute_grant_override_score_reag(),
            }
            for r in self._prm_reag_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "report_aggregator", "entity": "GrantOverride", "rows": prm_reag_grant__rows}, indent=2)

@dataclass
class PermissionsReportAggregatorDenyCacheRecord:
    """Analytical Report Aggregator record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_reag_stage: str = "GRANTED"
    scope_depth_reag: float = 28.1
    prm_reag_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "reag", "deny_cache"])
    prm_reag_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_reag(self, weight: float = 1.38) -> float:
        """Evaluate reag weighted scope_depth score for DenyCache."""
        prm_reag_deny_c_raw = (self.scope_depth_reag * weight) + 4.1
        prm_reag_deny_c_clamped = max(24.0, min(188.0, prm_reag_deny_c_raw))
        return round(prm_reag_deny_c_clamped, 4)

    def validate_deny_cache_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache report_aggregator invariants and scope_depth bounds [24.0, 188.0]."""
        prm_reag_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_reag_deny_c_issues.append("PRM-reag-06: missing deny_cache_id")
        if self.scope_depth_reag < 24.0 or self.scope_depth_reag > 188.0:
            prm_reag_deny_c_issues.append(f"PRM-reag-06: scope_depth={self.scope_depth_reag} outside [24.0, 188.0]")
        if self.permissions_reag_stage not in PRM_REPORT_AGGREGATOR_STATES:
            prm_reag_deny_c_issues.append(f"PRM-reag-06: invalid stage {self.permissions_reag_stage}")
        return len(prm_reag_deny_c_issues) == 0, prm_reag_deny_c_issues


class PermissionsReportAggregatorDenyCacheProcessor:
    """Analytical Report Aggregator processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 188
    PRM_DENY_CACHE_FACTOR = 1.38

    def __init__(self):
        self._prm_reag_deny_c_registry: Dict[str, PermissionsReportAggregatorDenyCacheRecord] = {}
        self._prm_reag_deny_c_audit: List[str] = []

    def upsert_deny_cache_reag(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsReportAggregatorDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in report_aggregator."""
        prm_reag_deny_c_rec = PermissionsReportAggregatorDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_reag_stage=stage,
            scope_depth_reag=float(value),
        )
        self._prm_reag_deny_c_registry[rec_id] = prm_reag_deny_c_rec
        self._prm_reag_deny_c_audit.append(f"PRM:reag:DenyCache:{rec_id}={value:.2f}")
        return prm_reag_deny_c_rec

    def smooth_deny_cache_series(self, prm_reag_deny_c_series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over DenyCache scope_depth time series."""
        if not prm_reag_deny_c_series:
            return {"entity": "DenyCache", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        prm_reag_deny_c_ema = prm_reag_deny_c_series[0] * self.PRM_DENY_CACHE_FACTOR
        prm_reag_deny_c_prev = prm_reag_deny_c_ema
        for prm_reag_deny_c_pt in prm_reag_deny_c_series[1:]:
            prm_reag_deny_c_prev = prm_reag_deny_c_ema
            prm_reag_deny_c_adj = (prm_reag_deny_c_pt * self.PRM_DENY_CACHE_FACTOR) + 4.1
            prm_reag_deny_c_ema = (alpha * prm_reag_deny_c_adj) + ((1.0 - alpha) * prm_reag_deny_c_ema)
        return {
            "entity": "DenyCache",
            "metric": "scope_depth",
            "ema": round(prm_reag_deny_c_ema, 4),
            "slope": round(prm_reag_deny_c_ema - prm_reag_deny_c_prev, 4),
        }

    def filter_deny_cache_above_reag(self, min_scope_depth: float = 41.5) -> List[PermissionsReportAggregatorDenyCacheRecord]:
        """Return DenyCache records in report_aggregator where scope_depth_reag >= threshold."""
        return [r for r in self._prm_reag_deny_c_registry.values() if r.scope_depth_reag >= min_scope_depth]

    def export_deny_cache_snapshot_reag(self) -> str:
        """Serialize DenyCache report_aggregator registry state as JSON snapshot."""
        prm_reag_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_reag_stage,
                "scope_depth": r.scope_depth_reag,
                "score": r.compute_deny_cache_score_reag(),
            }
            for r in self._prm_reag_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "report_aggregator", "entity": "DenyCache", "rows": prm_reag_deny_c_rows}, indent=2)
