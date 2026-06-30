"""Enterprise LMS Permissions: Business Intelligence Data Connector.

Domain Code: PRM | Module: permissions.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_BI_CONNECTOR_VERSION = "2.6.7"
PRM_BI_CONNECTOR_SEED = 377
PRM_BI_CONNECTOR_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_BI_CONNECTOR_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsBiConnectorDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.52
    scope_depth: float = 1.85
    grant_count: float = 27.0
    deny_ratio: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_bi_connector_377"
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

class PermissionsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Permissions (PRM)."""

    def __init__(self, capacity: int = 477):
        self.capacity = capacity
        self._permissions_bi_connector_items: Dict[str, PermissionsBiConnectorDescriptor] = {}
        self._permissions_bi_connector_events: List[str] = []

    def register_scope_matrix_prm(self, item: PermissionsBiConnectorDescriptor) -> PermissionsBiConnectorDescriptor:
        """Register ScopeMatrix descriptor inside Permissions bi_connector."""
        uid = item.permissions_uid
        self._permissions_bi_connector_items[uid] = item
        self._permissions_bi_connector_events.append(f"PRM:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_role_binding_prm(self) -> Dict[str, Any]:
        """Summarize eval_micros and scope_depth across registered RoleBinding records."""
        items = list(self._permissions_bi_connector_items.values())
        if not items:
            return {"domain": "permissions", "archetype": "bi_connector", "count": 0, "eval_micros_avg": 0.0}
        avg_m0 = sum(getattr(it, "eval_micros", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scope_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "permissions",
            "archetype": "bi_connector",
            "count": len(items),
            "eval_micros_avg": round(avg_m0, 4),
            "scope_depth_avg": round(avg_m1, 4),
        }

@dataclass
class PermissionsBiConnectorScopeMatrixRecord:
    """Business Intelligence Data Connector record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_bico_stage: str = "EVALUATED"
    eval_micros_bico: float = 3.3
    prm_bico_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "bico", "scope_matrix"])
    prm_bico_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_bico(self, weight: float = 1.37) -> float:
        """Evaluate bico weighted eval_micros score for ScopeMatrix."""
        prm_bico_scope__raw = (self.eval_micros_bico * weight) + 0.3
        prm_bico_scope__clamped = max(3.0, min(127.0, prm_bico_scope__raw))
        return round(prm_bico_scope__clamped, 4)

    def validate_scope_matrix_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix bi_connector invariants and eval_micros bounds [3.0, 127.0]."""
        prm_bico_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_bico_scope__issues.append("PRM-bico-01: missing scope_matrix_id")
        if self.eval_micros_bico < 3.0 or self.eval_micros_bico > 127.0:
            prm_bico_scope__issues.append(f"PRM-bico-01: eval_micros={self.eval_micros_bico} outside [3.0, 127.0]")
        if self.permissions_bico_stage not in PRM_BI_CONNECTOR_STATES:
            prm_bico_scope__issues.append(f"PRM-bico-01: invalid stage {self.permissions_bico_stage}")
        return len(prm_bico_scope__issues) == 0, prm_bico_scope__issues


class PermissionsBiConnectorScopeMatrixProcessor:
    """Business Intelligence Data Connector processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 127
    PRM_SCOPE_MATRIX_FACTOR = 1.37

    def __init__(self):
        self._prm_bico_scope__registry: Dict[str, PermissionsBiConnectorScopeMatrixRecord] = {}
        self._prm_bico_scope__audit: List[str] = []

    def upsert_scope_matrix_bico(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsBiConnectorScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in bi_connector."""
        prm_bico_scope__rec = PermissionsBiConnectorScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_bico_stage=stage,
            eval_micros_bico=float(value),
        )
        self._prm_bico_scope__registry[rec_id] = prm_bico_scope__rec
        self._prm_bico_scope__audit.append(f"PRM:bico:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_bico_scope__rec

    def audit_scope_matrix_drift(self, prm_bico_scope__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScopeMatrix threshold drift and integrity digest."""
        prm_bico_scope__breaches = [x for x in prm_bico_scope__obs if x < 3.0 or x > 127.0]
        prm_bico_scope__digest_src = f"PRM:bico:ScopeMatrix:{len(prm_bico_scope__obs)}:{len(prm_bico_scope__breaches)}"
        prm_bico_scope__digest = hashlib.sha256(prm_bico_scope__digest_src.encode("utf-8")).hexdigest()[:16]
        prm_bico_scope__ratio = round(len(prm_bico_scope__breaches) / float(len(prm_bico_scope__obs)), 4) if prm_bico_scope__obs else 0.0
        return {
            "entity": "ScopeMatrix",
            "total": len(prm_bico_scope__obs),
            "breaches": len(prm_bico_scope__breaches),
            "breach_ratio": prm_bico_scope__ratio,
            "digest": prm_bico_scope__digest,
        }

    def filter_scope_matrix_above_bico(self, min_eval_micros: float = 3.0) -> List[PermissionsBiConnectorScopeMatrixRecord]:
        """Return ScopeMatrix records in bi_connector where eval_micros_bico >= threshold."""
        return [r for r in self._prm_bico_scope__registry.values() if r.eval_micros_bico >= min_eval_micros]

    def export_scope_matrix_snapshot_bico(self) -> str:
        """Serialize ScopeMatrix bi_connector registry state as JSON snapshot."""
        prm_bico_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_bico_stage,
                "eval_micros": r.eval_micros_bico,
                "score": r.compute_scope_matrix_score_bico(),
            }
            for r in self._prm_bico_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "bi_connector", "entity": "ScopeMatrix", "rows": prm_bico_scope__rows}, indent=2)

@dataclass
class PermissionsBiConnectorRoleBindingRecord:
    """Business Intelligence Data Connector record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_bico_stage: str = "GRANTED"
    scope_depth_bico: float = 14.4
    prm_bico_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "bico", "role_binding"])
    prm_bico_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_bico(self, weight: float = 1.54) -> float:
        """Evaluate bico weighted scope_depth score for RoleBinding."""
        prm_bico_role_b_raw = (self.scope_depth_bico * weight) + 0.4
        prm_bico_role_b_clamped = max(14.0, min(156.0, prm_bico_role_b_raw))
        return round(prm_bico_role_b_clamped, 4)

    def validate_role_binding_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding bi_connector invariants and scope_depth bounds [14.0, 156.0]."""
        prm_bico_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_bico_role_b_issues.append("PRM-bico-02: missing role_binding_id")
        if self.scope_depth_bico < 14.0 or self.scope_depth_bico > 156.0:
            prm_bico_role_b_issues.append(f"PRM-bico-02: scope_depth={self.scope_depth_bico} outside [14.0, 156.0]")
        if self.permissions_bico_stage not in PRM_BI_CONNECTOR_STATES:
            prm_bico_role_b_issues.append(f"PRM-bico-02: invalid stage {self.permissions_bico_stage}")
        return len(prm_bico_role_b_issues) == 0, prm_bico_role_b_issues


class PermissionsBiConnectorRoleBindingProcessor:
    """Business Intelligence Data Connector processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 156
    PRM_ROLE_BINDING_FACTOR = 1.54

    def __init__(self):
        self._prm_bico_role_b_registry: Dict[str, PermissionsBiConnectorRoleBindingRecord] = {}
        self._prm_bico_role_b_audit: List[str] = []

    def upsert_role_binding_bico(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsBiConnectorRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in bi_connector."""
        prm_bico_role_b_rec = PermissionsBiConnectorRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_bico_stage=stage,
            scope_depth_bico=float(value),
        )
        self._prm_bico_role_b_registry[rec_id] = prm_bico_role_b_rec
        self._prm_bico_role_b_audit.append(f"PRM:bico:RoleBinding:{rec_id}={value:.2f}")
        return prm_bico_role_b_rec

    def entropy_role_binding_buckets(self, prm_bico_role_b_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoleBinding."""
        if not prm_bico_role_b_points:
            return {"entity": "RoleBinding", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        prm_bico_role_b_lo, prm_bico_role_b_hi = min(prm_bico_role_b_points), max(prm_bico_role_b_points)
        prm_bico_role_b_span = (prm_bico_role_b_hi - prm_bico_role_b_lo) or 1.0
        prm_bico_role_b_hist = [0] * bins
        for prm_bico_role_b_p in prm_bico_role_b_points:
            prm_bico_role_b_bi = min(bins - 1, int(((prm_bico_role_b_p - prm_bico_role_b_lo) / prm_bico_role_b_span) * bins))
            prm_bico_role_b_hist[prm_bico_role_b_bi] += 1
        prm_bico_role_b_tot = float(len(prm_bico_role_b_points))
        prm_bico_role_b_ent = -sum((c / prm_bico_role_b_tot) * math.log2(c / prm_bico_role_b_tot) for c in prm_bico_role_b_hist if c > 0)
        return {
            "entity": "RoleBinding",
            "bins": prm_bico_role_b_hist,
            "entropy": round(prm_bico_role_b_ent, 4),
        }

    def filter_role_binding_above_bico(self, min_scope_depth: float = 17.5) -> List[PermissionsBiConnectorRoleBindingRecord]:
        """Return RoleBinding records in bi_connector where scope_depth_bico >= threshold."""
        return [r for r in self._prm_bico_role_b_registry.values() if r.scope_depth_bico >= min_scope_depth]

    def export_role_binding_snapshot_bico(self) -> str:
        """Serialize RoleBinding bi_connector registry state as JSON snapshot."""
        prm_bico_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_bico_stage,
                "scope_depth": r.scope_depth_bico,
                "score": r.compute_role_binding_score_bico(),
            }
            for r in self._prm_bico_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "bi_connector", "entity": "RoleBinding", "rows": prm_bico_role_b_rows}, indent=2)

@dataclass
class PermissionsBiConnectorBoundaryGuardRecord:
    """Business Intelligence Data Connector record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_bico_stage: str = "RESTRICTED"
    grant_count_bico: float = 25.5
    prm_bico_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "bico", "boundary_guard"])
    prm_bico_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_bico(self, weight: float = 1.71) -> float:
        """Evaluate bico weighted grant_count score for BoundaryGuard."""
        prm_bico_bounda_raw = (self.grant_count_bico * weight) + 0.5
        prm_bico_bounda_clamped = max(25.0, min(185.0, prm_bico_bounda_raw))
        return round(prm_bico_bounda_clamped, 4)

    def validate_boundary_guard_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard bi_connector invariants and grant_count bounds [25.0, 185.0]."""
        prm_bico_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_bico_bounda_issues.append("PRM-bico-03: missing boundary_guard_id")
        if self.grant_count_bico < 25.0 or self.grant_count_bico > 185.0:
            prm_bico_bounda_issues.append(f"PRM-bico-03: grant_count={self.grant_count_bico} outside [25.0, 185.0]")
        if self.permissions_bico_stage not in PRM_BI_CONNECTOR_STATES:
            prm_bico_bounda_issues.append(f"PRM-bico-03: invalid stage {self.permissions_bico_stage}")
        return len(prm_bico_bounda_issues) == 0, prm_bico_bounda_issues


class PermissionsBiConnectorBoundaryGuardProcessor:
    """Business Intelligence Data Connector processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 185
    PRM_BOUNDARY_GUARD_FACTOR = 1.71

    def __init__(self):
        self._prm_bico_bounda_registry: Dict[str, PermissionsBiConnectorBoundaryGuardRecord] = {}
        self._prm_bico_bounda_audit: List[str] = []

    def upsert_boundary_guard_bico(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsBiConnectorBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in bi_connector."""
        prm_bico_bounda_rec = PermissionsBiConnectorBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_bico_stage=stage,
            grant_count_bico=float(value),
        )
        self._prm_bico_bounda_registry[rec_id] = prm_bico_bounda_rec
        self._prm_bico_bounda_audit.append(f"PRM:bico:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_bico_bounda_rec

    def evaluate_boundary_guard_cohort(self, prm_bico_bounda_samples: List[float]) -> Dict[str, Any]:
        """Compute BoundaryGuard cohort dispersion and z-score outlier count."""
        if not prm_bico_bounda_samples:
            return {"entity": "BoundaryGuard", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        prm_bico_bounda_scaled = [round((v * self.PRM_BOUNDARY_GUARD_FACTOR) + 0.5, 4) for v in prm_bico_bounda_samples]
        prm_bico_bounda_n = len(prm_bico_bounda_scaled)
        prm_bico_bounda_mean = sum(prm_bico_bounda_scaled) / float(prm_bico_bounda_n)
        prm_bico_bounda_var = sum((x - prm_bico_bounda_mean) ** 2 for x in prm_bico_bounda_scaled) / float(prm_bico_bounda_n)
        prm_bico_bounda_std = math.sqrt(prm_bico_bounda_var) or 1e-6
        prm_bico_bounda_outliers = sum(1 for x in prm_bico_bounda_scaled if abs(x - prm_bico_bounda_mean) > 2.0 * prm_bico_bounda_std)
        return {
            "entity": "BoundaryGuard",
            "metric": "grant_count",
            "count": prm_bico_bounda_n,
            "mean": round(prm_bico_bounda_mean, 4),
            "std_dev": round(prm_bico_bounda_std, 4),
            "outliers": prm_bico_bounda_outliers,
        }

    def filter_boundary_guard_above_bico(self, min_grant_count: float = 32.0) -> List[PermissionsBiConnectorBoundaryGuardRecord]:
        """Return BoundaryGuard records in bi_connector where grant_count_bico >= threshold."""
        return [r for r in self._prm_bico_bounda_registry.values() if r.grant_count_bico >= min_grant_count]

    def export_boundary_guard_snapshot_bico(self) -> str:
        """Serialize BoundaryGuard bi_connector registry state as JSON snapshot."""
        prm_bico_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_bico_stage,
                "grant_count": r.grant_count_bico,
                "score": r.compute_boundary_guard_score_bico(),
            }
            for r in self._prm_bico_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "bi_connector", "entity": "BoundaryGuard", "rows": prm_bico_bounda_rows}, indent=2)

@dataclass
class PermissionsBiConnectorPolicyTupleRecord:
    """Business Intelligence Data Connector record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_bico_stage: str = "REVOKED"
    deny_ratio_bico: float = 11.6
    prm_bico_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "bico", "policy_tuple"])
    prm_bico_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_bico(self, weight: float = 1.03) -> float:
        """Evaluate bico weighted deny_ratio score for PolicyTuple."""
        prm_bico_policy_raw = (self.deny_ratio_bico * weight) + 0.6
        prm_bico_policy_clamped = max(11.0, min(64.0, prm_bico_policy_raw))
        return round(prm_bico_policy_clamped, 4)

    def validate_policy_tuple_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple bi_connector invariants and deny_ratio bounds [11.0, 64.0]."""
        prm_bico_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_bico_policy_issues.append("PRM-bico-04: missing policy_tuple_id")
        if self.deny_ratio_bico < 11.0 or self.deny_ratio_bico > 64.0:
            prm_bico_policy_issues.append(f"PRM-bico-04: deny_ratio={self.deny_ratio_bico} outside [11.0, 64.0]")
        if self.permissions_bico_stage not in PRM_BI_CONNECTOR_STATES:
            prm_bico_policy_issues.append(f"PRM-bico-04: invalid stage {self.permissions_bico_stage}")
        return len(prm_bico_policy_issues) == 0, prm_bico_policy_issues


class PermissionsBiConnectorPolicyTupleProcessor:
    """Business Intelligence Data Connector processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 64
    PRM_POLICY_TUPLE_FACTOR = 1.03

    def __init__(self):
        self._prm_bico_policy_registry: Dict[str, PermissionsBiConnectorPolicyTupleRecord] = {}
        self._prm_bico_policy_audit: List[str] = []

    def upsert_policy_tuple_bico(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsBiConnectorPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in bi_connector."""
        prm_bico_policy_rec = PermissionsBiConnectorPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_bico_stage=stage,
            deny_ratio_bico=float(value),
        )
        self._prm_bico_policy_registry[rec_id] = prm_bico_policy_rec
        self._prm_bico_policy_audit.append(f"PRM:bico:PolicyTuple:{rec_id}={value:.2f}")
        return prm_bico_policy_rec

    def smooth_policy_tuple_series(self, prm_bico_policy_series: List[float], alpha: float = 0.35) -> Dict[str, Any]:
        """Apply exponential smoothing over PolicyTuple deny_ratio time series."""
        if not prm_bico_policy_series:
            return {"entity": "PolicyTuple", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        prm_bico_policy_ema = prm_bico_policy_series[0] * self.PRM_POLICY_TUPLE_FACTOR
        prm_bico_policy_prev = prm_bico_policy_ema
        for prm_bico_policy_pt in prm_bico_policy_series[1:]:
            prm_bico_policy_prev = prm_bico_policy_ema
            prm_bico_policy_adj = (prm_bico_policy_pt * self.PRM_POLICY_TUPLE_FACTOR) + 0.6
            prm_bico_policy_ema = (alpha * prm_bico_policy_adj) + ((1.0 - alpha) * prm_bico_policy_ema)
        return {
            "entity": "PolicyTuple",
            "metric": "deny_ratio",
            "ema": round(prm_bico_policy_ema, 4),
            "slope": round(prm_bico_policy_ema - prm_bico_policy_prev, 4),
        }

    def filter_policy_tuple_above_bico(self, min_deny_ratio: float = 21.5) -> List[PermissionsBiConnectorPolicyTupleRecord]:
        """Return PolicyTuple records in bi_connector where deny_ratio_bico >= threshold."""
        return [r for r in self._prm_bico_policy_registry.values() if r.deny_ratio_bico >= min_deny_ratio]

    def export_policy_tuple_snapshot_bico(self) -> str:
        """Serialize PolicyTuple bi_connector registry state as JSON snapshot."""
        prm_bico_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_bico_stage,
                "deny_ratio": r.deny_ratio_bico,
                "score": r.compute_policy_tuple_score_bico(),
            }
            for r in self._prm_bico_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "bi_connector", "entity": "PolicyTuple", "rows": prm_bico_policy_rows}, indent=2)

@dataclass
class PermissionsBiConnectorGrantOverrideRecord:
    """Business Intelligence Data Connector record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_bico_stage: str = "EVALUATED"
    eval_micros_bico: float = 22.7
    prm_bico_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "bico", "grant_override"])
    prm_bico_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_bico(self, weight: float = 1.2) -> float:
        """Evaluate bico weighted eval_micros score for GrantOverride."""
        prm_bico_grant__raw = (self.eval_micros_bico * weight) + 0.7
        prm_bico_grant__clamped = max(22.0, min(93.0, prm_bico_grant__raw))
        return round(prm_bico_grant__clamped, 4)

    def validate_grant_override_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride bi_connector invariants and eval_micros bounds [22.0, 93.0]."""
        prm_bico_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_bico_grant__issues.append("PRM-bico-05: missing grant_override_id")
        if self.eval_micros_bico < 22.0 or self.eval_micros_bico > 93.0:
            prm_bico_grant__issues.append(f"PRM-bico-05: eval_micros={self.eval_micros_bico} outside [22.0, 93.0]")
        if self.permissions_bico_stage not in PRM_BI_CONNECTOR_STATES:
            prm_bico_grant__issues.append(f"PRM-bico-05: invalid stage {self.permissions_bico_stage}")
        return len(prm_bico_grant__issues) == 0, prm_bico_grant__issues


class PermissionsBiConnectorGrantOverrideProcessor:
    """Business Intelligence Data Connector processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 93
    PRM_GRANT_OVERRIDE_FACTOR = 1.2

    def __init__(self):
        self._prm_bico_grant__registry: Dict[str, PermissionsBiConnectorGrantOverrideRecord] = {}
        self._prm_bico_grant__audit: List[str] = []

    def upsert_grant_override_bico(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsBiConnectorGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in bi_connector."""
        prm_bico_grant__rec = PermissionsBiConnectorGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_bico_stage=stage,
            eval_micros_bico=float(value),
        )
        self._prm_bico_grant__registry[rec_id] = prm_bico_grant__rec
        self._prm_bico_grant__audit.append(f"PRM:bico:GrantOverride:{rec_id}={value:.2f}")
        return prm_bico_grant__rec

    def quantiles_grant_override_band(self, prm_bico_grant__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GrantOverride eval_micros."""
        if not prm_bico_grant__values:
            return {"entity": "GrantOverride", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_bico_grant__sorted = sorted(round(v * self.PRM_GRANT_OVERRIDE_FACTOR + 0.7, 4) for v in prm_bico_grant__values)
        prm_bico_grant__k = len(prm_bico_grant__sorted) - 1
        prm_bico_grant__p25 = prm_bico_grant__sorted[int(0.25 * prm_bico_grant__k)]
        prm_bico_grant__p50 = prm_bico_grant__sorted[int(0.50 * prm_bico_grant__k)]
        prm_bico_grant__p90 = prm_bico_grant__sorted[int(0.90 * prm_bico_grant__k)]
        return {
            "entity": "GrantOverride",
            "metric": "eval_micros",
            "p25": prm_bico_grant__p25,
            "p50": prm_bico_grant__p50,
            "p90": prm_bico_grant__p90,
        }

    def filter_grant_override_above_bico(self, min_eval_micros: float = 36.0) -> List[PermissionsBiConnectorGrantOverrideRecord]:
        """Return GrantOverride records in bi_connector where eval_micros_bico >= threshold."""
        return [r for r in self._prm_bico_grant__registry.values() if r.eval_micros_bico >= min_eval_micros]

    def export_grant_override_snapshot_bico(self) -> str:
        """Serialize GrantOverride bi_connector registry state as JSON snapshot."""
        prm_bico_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_bico_stage,
                "eval_micros": r.eval_micros_bico,
                "score": r.compute_grant_override_score_bico(),
            }
            for r in self._prm_bico_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "bi_connector", "entity": "GrantOverride", "rows": prm_bico_grant__rows}, indent=2)

@dataclass
class PermissionsBiConnectorDenyCacheRecord:
    """Business Intelligence Data Connector record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_bico_stage: str = "GRANTED"
    scope_depth_bico: float = 8.8
    prm_bico_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "bico", "deny_cache"])
    prm_bico_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_bico(self, weight: float = 1.37) -> float:
        """Evaluate bico weighted scope_depth score for DenyCache."""
        prm_bico_deny_c_raw = (self.scope_depth_bico * weight) + 0.8
        prm_bico_deny_c_clamped = max(8.0, min(122.0, prm_bico_deny_c_raw))
        return round(prm_bico_deny_c_clamped, 4)

    def validate_deny_cache_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache bi_connector invariants and scope_depth bounds [8.0, 122.0]."""
        prm_bico_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_bico_deny_c_issues.append("PRM-bico-06: missing deny_cache_id")
        if self.scope_depth_bico < 8.0 or self.scope_depth_bico > 122.0:
            prm_bico_deny_c_issues.append(f"PRM-bico-06: scope_depth={self.scope_depth_bico} outside [8.0, 122.0]")
        if self.permissions_bico_stage not in PRM_BI_CONNECTOR_STATES:
            prm_bico_deny_c_issues.append(f"PRM-bico-06: invalid stage {self.permissions_bico_stage}")
        return len(prm_bico_deny_c_issues) == 0, prm_bico_deny_c_issues


class PermissionsBiConnectorDenyCacheProcessor:
    """Business Intelligence Data Connector processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 122
    PRM_DENY_CACHE_FACTOR = 1.37

    def __init__(self):
        self._prm_bico_deny_c_registry: Dict[str, PermissionsBiConnectorDenyCacheRecord] = {}
        self._prm_bico_deny_c_audit: List[str] = []

    def upsert_deny_cache_bico(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsBiConnectorDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in bi_connector."""
        prm_bico_deny_c_rec = PermissionsBiConnectorDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_bico_stage=stage,
            scope_depth_bico=float(value),
        )
        self._prm_bico_deny_c_registry[rec_id] = prm_bico_deny_c_rec
        self._prm_bico_deny_c_audit.append(f"PRM:bico:DenyCache:{rec_id}={value:.2f}")
        return prm_bico_deny_c_rec

    def audit_deny_cache_drift(self, prm_bico_deny_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DenyCache threshold drift and integrity digest."""
        prm_bico_deny_c_breaches = [x for x in prm_bico_deny_c_obs if x < 8.0 or x > 122.0]
        prm_bico_deny_c_digest_src = f"PRM:bico:DenyCache:{len(prm_bico_deny_c_obs)}:{len(prm_bico_deny_c_breaches)}"
        prm_bico_deny_c_digest = hashlib.sha256(prm_bico_deny_c_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_bico_deny_c_ratio = round(len(prm_bico_deny_c_breaches) / float(len(prm_bico_deny_c_obs)), 4) if prm_bico_deny_c_obs else 0.0
        return {
            "entity": "DenyCache",
            "total": len(prm_bico_deny_c_obs),
            "breaches": len(prm_bico_deny_c_breaches),
            "breach_ratio": prm_bico_deny_c_ratio,
            "digest": prm_bico_deny_c_digest,
        }

    def filter_deny_cache_above_bico(self, min_scope_depth: float = 25.5) -> List[PermissionsBiConnectorDenyCacheRecord]:
        """Return DenyCache records in bi_connector where scope_depth_bico >= threshold."""
        return [r for r in self._prm_bico_deny_c_registry.values() if r.scope_depth_bico >= min_scope_depth]

    def export_deny_cache_snapshot_bico(self) -> str:
        """Serialize DenyCache bi_connector registry state as JSON snapshot."""
        prm_bico_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_bico_stage,
                "scope_depth": r.scope_depth_bico,
                "score": r.compute_deny_cache_score_bico(),
            }
            for r in self._prm_bico_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "bi_connector", "entity": "DenyCache", "rows": prm_bico_deny_c_rows}, indent=2)
