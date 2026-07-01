"""Enterprise LMS Permissions: Multi-Format Export Engine.

Domain Code: PRM | Module: permissions.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_EXPORT_ENGINE_VERSION = "2.6.2"
PRM_EXPORT_ENGINE_SEED = 342
PRM_EXPORT_ENGINE_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_EXPORT_ENGINE_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsExportEngineDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.67
    scope_depth: float = 1.6
    grant_count: float = 82.0
    deny_ratio: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_export_engine_342"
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

class PermissionsExportEngineService:
    """Specialized Multi-Format Export Engine controller for Permissions (PRM)."""

    def __init__(self, capacity: int = 442):
        self.capacity = capacity
        self._permissions_export_engine_items: Dict[str, PermissionsExportEngineDescriptor] = {}
        self._permissions_export_engine_events: List[str] = []

    def register_scope_matrix_prm(self, item: PermissionsExportEngineDescriptor) -> PermissionsExportEngineDescriptor:
        """Register ScopeMatrix descriptor inside Permissions export_engine."""
        uid = item.permissions_uid
        self._permissions_export_engine_items[uid] = item
        self._permissions_export_engine_events.append(f"PRM:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_role_binding_prm(self) -> Dict[str, Any]:
        """Summarize eval_micros and scope_depth across registered RoleBinding records."""
        items = list(self._permissions_export_engine_items.values())
        if not items:
            return {"domain": "permissions", "archetype": "export_engine", "count": 0, "eval_micros_avg": 0.0}
        avg_m0 = sum(getattr(it, "eval_micros", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scope_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "permissions",
            "archetype": "export_engine",
            "count": len(items),
            "eval_micros_avg": round(avg_m0, 4),
            "scope_depth_avg": round(avg_m1, 4),
        }

@dataclass
class PermissionsExportEngineScopeMatrixRecord:
    """Multi-Format Export Engine record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_exen_stage: str = "EVALUATED"
    eval_micros_exen: float = 21.9
    prm_exen_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "exen", "scope_matrix"])
    prm_exen_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_exen(self, weight: float = 1.02) -> float:
        """Evaluate exen weighted eval_micros score for ScopeMatrix."""
        prm_exen_scope__raw = (self.eval_micros_exen * weight) + 3.9
        prm_exen_scope__clamped = max(18.0, min(92.0, prm_exen_scope__raw))
        return round(prm_exen_scope__clamped, 4)

    def validate_scope_matrix_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix export_engine invariants and eval_micros bounds [18.0, 92.0]."""
        prm_exen_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_exen_scope__issues.append("PRM-exen-01: missing scope_matrix_id")
        if self.eval_micros_exen < 18.0 or self.eval_micros_exen > 92.0:
            prm_exen_scope__issues.append(f"PRM-exen-01: eval_micros={self.eval_micros_exen} outside [18.0, 92.0]")
        if self.permissions_exen_stage not in PRM_EXPORT_ENGINE_STATES:
            prm_exen_scope__issues.append(f"PRM-exen-01: invalid stage {self.permissions_exen_stage}")
        return len(prm_exen_scope__issues) == 0, prm_exen_scope__issues


class PermissionsExportEngineScopeMatrixProcessor:
    """Multi-Format Export Engine processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 92
    PRM_SCOPE_MATRIX_FACTOR = 1.02

    def __init__(self):
        self._prm_exen_scope__registry: Dict[str, PermissionsExportEngineScopeMatrixRecord] = {}
        self._prm_exen_scope__audit: List[str] = []

    def upsert_scope_matrix_exen(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsExportEngineScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in export_engine."""
        prm_exen_scope__rec = PermissionsExportEngineScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_exen_stage=stage,
            eval_micros_exen=float(value),
        )
        self._prm_exen_scope__registry[rec_id] = prm_exen_scope__rec
        self._prm_exen_scope__audit.append(f"PRM:exen:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_exen_scope__rec

    def audit_scope_matrix_drift(self, prm_exen_scope__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScopeMatrix threshold drift and integrity digest."""
        prm_exen_scope__breaches = [x for x in prm_exen_scope__obs if x < 18.0 or x > 92.0]
        prm_exen_scope__digest_src = f"PRM:exen:ScopeMatrix:{len(prm_exen_scope__obs)}:{len(prm_exen_scope__breaches)}"
        prm_exen_scope__digest = hashlib.sha256(prm_exen_scope__digest_src.encode("utf-8")).hexdigest()[:16]
        prm_exen_scope__ratio = round(len(prm_exen_scope__breaches) / float(len(prm_exen_scope__obs)), 4) if prm_exen_scope__obs else 0.0
        return {
            "entity": "ScopeMatrix",
            "total": len(prm_exen_scope__obs),
            "breaches": len(prm_exen_scope__breaches),
            "breach_ratio": prm_exen_scope__ratio,
            "digest": prm_exen_scope__digest,
        }

    def filter_scope_matrix_above_exen(self, min_eval_micros: float = 18.0) -> List[PermissionsExportEngineScopeMatrixRecord]:
        """Return ScopeMatrix records in export_engine where eval_micros_exen >= threshold."""
        return [r for r in self._prm_exen_scope__registry.values() if r.eval_micros_exen >= min_eval_micros]

    def export_scope_matrix_snapshot_exen(self) -> str:
        """Serialize ScopeMatrix export_engine registry state as JSON snapshot."""
        prm_exen_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_exen_stage,
                "eval_micros": r.eval_micros_exen,
                "score": r.compute_scope_matrix_score_exen(),
            }
            for r in self._prm_exen_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "export_engine", "entity": "ScopeMatrix", "rows": prm_exen_scope__rows}, indent=2)

@dataclass
class PermissionsExportEngineRoleBindingRecord:
    """Multi-Format Export Engine record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_exen_stage: str = "GRANTED"
    scope_depth_exen: float = 4.5
    prm_exen_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "exen", "role_binding"])
    prm_exen_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_exen(self, weight: float = 1.19) -> float:
        """Evaluate exen weighted scope_depth score for RoleBinding."""
        prm_exen_role_b_raw = (self.scope_depth_exen * weight) + 0.5
        prm_exen_role_b_clamped = max(4.0, min(121.0, prm_exen_role_b_raw))
        return round(prm_exen_role_b_clamped, 4)

    def validate_role_binding_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding export_engine invariants and scope_depth bounds [4.0, 121.0]."""
        prm_exen_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_exen_role_b_issues.append("PRM-exen-02: missing role_binding_id")
        if self.scope_depth_exen < 4.0 or self.scope_depth_exen > 121.0:
            prm_exen_role_b_issues.append(f"PRM-exen-02: scope_depth={self.scope_depth_exen} outside [4.0, 121.0]")
        if self.permissions_exen_stage not in PRM_EXPORT_ENGINE_STATES:
            prm_exen_role_b_issues.append(f"PRM-exen-02: invalid stage {self.permissions_exen_stage}")
        return len(prm_exen_role_b_issues) == 0, prm_exen_role_b_issues


class PermissionsExportEngineRoleBindingProcessor:
    """Multi-Format Export Engine processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 121
    PRM_ROLE_BINDING_FACTOR = 1.19

    def __init__(self):
        self._prm_exen_role_b_registry: Dict[str, PermissionsExportEngineRoleBindingRecord] = {}
        self._prm_exen_role_b_audit: List[str] = []

    def upsert_role_binding_exen(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsExportEngineRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in export_engine."""
        prm_exen_role_b_rec = PermissionsExportEngineRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_exen_stage=stage,
            scope_depth_exen=float(value),
        )
        self._prm_exen_role_b_registry[rec_id] = prm_exen_role_b_rec
        self._prm_exen_role_b_audit.append(f"PRM:exen:RoleBinding:{rec_id}={value:.2f}")
        return prm_exen_role_b_rec

    def entropy_role_binding_buckets(self, prm_exen_role_b_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoleBinding."""
        if not prm_exen_role_b_points:
            return {"entity": "RoleBinding", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        prm_exen_role_b_lo, prm_exen_role_b_hi = min(prm_exen_role_b_points), max(prm_exen_role_b_points)
        prm_exen_role_b_span = (prm_exen_role_b_hi - prm_exen_role_b_lo) or 1.0
        prm_exen_role_b_hist = [0] * bins
        for prm_exen_role_b_p in prm_exen_role_b_points:
            prm_exen_role_b_bi = min(bins - 1, int(((prm_exen_role_b_p - prm_exen_role_b_lo) / prm_exen_role_b_span) * bins))
            prm_exen_role_b_hist[prm_exen_role_b_bi] += 1
        prm_exen_role_b_tot = float(len(prm_exen_role_b_points))
        prm_exen_role_b_ent = -sum((c / prm_exen_role_b_tot) * math.log2(c / prm_exen_role_b_tot) for c in prm_exen_role_b_hist if c > 0)
        return {
            "entity": "RoleBinding",
            "bins": prm_exen_role_b_hist,
            "entropy": round(prm_exen_role_b_ent, 4),
        }

    def filter_role_binding_above_exen(self, min_scope_depth: float = 7.5) -> List[PermissionsExportEngineRoleBindingRecord]:
        """Return RoleBinding records in export_engine where scope_depth_exen >= threshold."""
        return [r for r in self._prm_exen_role_b_registry.values() if r.scope_depth_exen >= min_scope_depth]

    def export_role_binding_snapshot_exen(self) -> str:
        """Serialize RoleBinding export_engine registry state as JSON snapshot."""
        prm_exen_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_exen_stage,
                "scope_depth": r.scope_depth_exen,
                "score": r.compute_role_binding_score_exen(),
            }
            for r in self._prm_exen_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "export_engine", "entity": "RoleBinding", "rows": prm_exen_role_b_rows}, indent=2)

@dataclass
class PermissionsExportEngineBoundaryGuardRecord:
    """Multi-Format Export Engine record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_exen_stage: str = "RESTRICTED"
    grant_count_exen: float = 16.8
    prm_exen_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "exen", "boundary_guard"])
    prm_exen_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_exen(self, weight: float = 1.36) -> float:
        """Evaluate exen weighted grant_count score for BoundaryGuard."""
        prm_exen_bounda_raw = (self.grant_count_exen * weight) + 1.8
        prm_exen_bounda_clamped = max(15.0, min(150.0, prm_exen_bounda_raw))
        return round(prm_exen_bounda_clamped, 4)

    def validate_boundary_guard_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard export_engine invariants and grant_count bounds [15.0, 150.0]."""
        prm_exen_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_exen_bounda_issues.append("PRM-exen-03: missing boundary_guard_id")
        if self.grant_count_exen < 15.0 or self.grant_count_exen > 150.0:
            prm_exen_bounda_issues.append(f"PRM-exen-03: grant_count={self.grant_count_exen} outside [15.0, 150.0]")
        if self.permissions_exen_stage not in PRM_EXPORT_ENGINE_STATES:
            prm_exen_bounda_issues.append(f"PRM-exen-03: invalid stage {self.permissions_exen_stage}")
        return len(prm_exen_bounda_issues) == 0, prm_exen_bounda_issues


class PermissionsExportEngineBoundaryGuardProcessor:
    """Multi-Format Export Engine processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 150
    PRM_BOUNDARY_GUARD_FACTOR = 1.36

    def __init__(self):
        self._prm_exen_bounda_registry: Dict[str, PermissionsExportEngineBoundaryGuardRecord] = {}
        self._prm_exen_bounda_audit: List[str] = []

    def upsert_boundary_guard_exen(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsExportEngineBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in export_engine."""
        prm_exen_bounda_rec = PermissionsExportEngineBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_exen_stage=stage,
            grant_count_exen=float(value),
        )
        self._prm_exen_bounda_registry[rec_id] = prm_exen_bounda_rec
        self._prm_exen_bounda_audit.append(f"PRM:exen:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_exen_bounda_rec

    def evaluate_boundary_guard_cohort(self, prm_exen_bounda_samples: List[float]) -> Dict[str, Any]:
        """Compute BoundaryGuard cohort dispersion and z-score outlier count."""
        if not prm_exen_bounda_samples:
            return {"entity": "BoundaryGuard", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        prm_exen_bounda_scaled = [round((v * self.PRM_BOUNDARY_GUARD_FACTOR) + 1.8, 4) for v in prm_exen_bounda_samples]
        prm_exen_bounda_n = len(prm_exen_bounda_scaled)
        prm_exen_bounda_mean = sum(prm_exen_bounda_scaled) / float(prm_exen_bounda_n)
        prm_exen_bounda_var = sum((x - prm_exen_bounda_mean) ** 2 for x in prm_exen_bounda_scaled) / float(prm_exen_bounda_n)
        prm_exen_bounda_std = math.sqrt(prm_exen_bounda_var) or 1e-6
        prm_exen_bounda_outliers = sum(1 for x in prm_exen_bounda_scaled if abs(x - prm_exen_bounda_mean) > 2.0 * prm_exen_bounda_std)
        return {
            "entity": "BoundaryGuard",
            "metric": "grant_count",
            "count": prm_exen_bounda_n,
            "mean": round(prm_exen_bounda_mean, 4),
            "std_dev": round(prm_exen_bounda_std, 4),
            "outliers": prm_exen_bounda_outliers,
        }

    def filter_boundary_guard_above_exen(self, min_grant_count: float = 22.0) -> List[PermissionsExportEngineBoundaryGuardRecord]:
        """Return BoundaryGuard records in export_engine where grant_count_exen >= threshold."""
        return [r for r in self._prm_exen_bounda_registry.values() if r.grant_count_exen >= min_grant_count]

    def export_boundary_guard_snapshot_exen(self) -> str:
        """Serialize BoundaryGuard export_engine registry state as JSON snapshot."""
        prm_exen_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_exen_stage,
                "grant_count": r.grant_count_exen,
                "score": r.compute_boundary_guard_score_exen(),
            }
            for r in self._prm_exen_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "export_engine", "entity": "BoundaryGuard", "rows": prm_exen_bounda_rows}, indent=2)

@dataclass
class PermissionsExportEnginePolicyTupleRecord:
    """Multi-Format Export Engine record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_exen_stage: str = "REVOKED"
    deny_ratio_exen: float = 4.1
    prm_exen_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "exen", "policy_tuple"])
    prm_exen_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_exen(self, weight: float = 1.53) -> float:
        """Evaluate exen weighted deny_ratio score for PolicyTuple."""
        prm_exen_policy_raw = (self.deny_ratio_exen * weight) + 3.1
        prm_exen_policy_clamped = max(1.0, min(179.0, prm_exen_policy_raw))
        return round(prm_exen_policy_clamped, 4)

    def validate_policy_tuple_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple export_engine invariants and deny_ratio bounds [1.0, 179.0]."""
        prm_exen_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_exen_policy_issues.append("PRM-exen-04: missing policy_tuple_id")
        if self.deny_ratio_exen < 1.0 or self.deny_ratio_exen > 179.0:
            prm_exen_policy_issues.append(f"PRM-exen-04: deny_ratio={self.deny_ratio_exen} outside [1.0, 179.0]")
        if self.permissions_exen_stage not in PRM_EXPORT_ENGINE_STATES:
            prm_exen_policy_issues.append(f"PRM-exen-04: invalid stage {self.permissions_exen_stage}")
        return len(prm_exen_policy_issues) == 0, prm_exen_policy_issues


class PermissionsExportEnginePolicyTupleProcessor:
    """Multi-Format Export Engine processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 179
    PRM_POLICY_TUPLE_FACTOR = 1.53

    def __init__(self):
        self._prm_exen_policy_registry: Dict[str, PermissionsExportEnginePolicyTupleRecord] = {}
        self._prm_exen_policy_audit: List[str] = []

    def upsert_policy_tuple_exen(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsExportEnginePolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in export_engine."""
        prm_exen_policy_rec = PermissionsExportEnginePolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_exen_stage=stage,
            deny_ratio_exen=float(value),
        )
        self._prm_exen_policy_registry[rec_id] = prm_exen_policy_rec
        self._prm_exen_policy_audit.append(f"PRM:exen:PolicyTuple:{rec_id}={value:.2f}")
        return prm_exen_policy_rec

    def smooth_policy_tuple_series(self, prm_exen_policy_series: List[float], alpha: float = 0.6) -> Dict[str, Any]:
        """Apply exponential smoothing over PolicyTuple deny_ratio time series."""
        if not prm_exen_policy_series:
            return {"entity": "PolicyTuple", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        prm_exen_policy_ema = prm_exen_policy_series[0] * self.PRM_POLICY_TUPLE_FACTOR
        prm_exen_policy_prev = prm_exen_policy_ema
        for prm_exen_policy_pt in prm_exen_policy_series[1:]:
            prm_exen_policy_prev = prm_exen_policy_ema
            prm_exen_policy_adj = (prm_exen_policy_pt * self.PRM_POLICY_TUPLE_FACTOR) + 3.1
            prm_exen_policy_ema = (alpha * prm_exen_policy_adj) + ((1.0 - alpha) * prm_exen_policy_ema)
        return {
            "entity": "PolicyTuple",
            "metric": "deny_ratio",
            "ema": round(prm_exen_policy_ema, 4),
            "slope": round(prm_exen_policy_ema - prm_exen_policy_prev, 4),
        }

    def filter_policy_tuple_above_exen(self, min_deny_ratio: float = 11.5) -> List[PermissionsExportEnginePolicyTupleRecord]:
        """Return PolicyTuple records in export_engine where deny_ratio_exen >= threshold."""
        return [r for r in self._prm_exen_policy_registry.values() if r.deny_ratio_exen >= min_deny_ratio]

    def export_policy_tuple_snapshot_exen(self) -> str:
        """Serialize PolicyTuple export_engine registry state as JSON snapshot."""
        prm_exen_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_exen_stage,
                "deny_ratio": r.deny_ratio_exen,
                "score": r.compute_policy_tuple_score_exen(),
            }
            for r in self._prm_exen_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "export_engine", "entity": "PolicyTuple", "rows": prm_exen_policy_rows}, indent=2)

@dataclass
class PermissionsExportEngineGrantOverrideRecord:
    """Multi-Format Export Engine record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_exen_stage: str = "EVALUATED"
    eval_micros_exen: float = 16.4
    prm_exen_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "exen", "grant_override"])
    prm_exen_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_exen(self, weight: float = 1.7) -> float:
        """Evaluate exen weighted eval_micros score for GrantOverride."""
        prm_exen_grant__raw = (self.eval_micros_exen * weight) + 4.4
        prm_exen_grant__clamped = max(12.0, min(58.0, prm_exen_grant__raw))
        return round(prm_exen_grant__clamped, 4)

    def validate_grant_override_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride export_engine invariants and eval_micros bounds [12.0, 58.0]."""
        prm_exen_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_exen_grant__issues.append("PRM-exen-05: missing grant_override_id")
        if self.eval_micros_exen < 12.0 or self.eval_micros_exen > 58.0:
            prm_exen_grant__issues.append(f"PRM-exen-05: eval_micros={self.eval_micros_exen} outside [12.0, 58.0]")
        if self.permissions_exen_stage not in PRM_EXPORT_ENGINE_STATES:
            prm_exen_grant__issues.append(f"PRM-exen-05: invalid stage {self.permissions_exen_stage}")
        return len(prm_exen_grant__issues) == 0, prm_exen_grant__issues


class PermissionsExportEngineGrantOverrideProcessor:
    """Multi-Format Export Engine processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 58
    PRM_GRANT_OVERRIDE_FACTOR = 1.7

    def __init__(self):
        self._prm_exen_grant__registry: Dict[str, PermissionsExportEngineGrantOverrideRecord] = {}
        self._prm_exen_grant__audit: List[str] = []

    def upsert_grant_override_exen(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsExportEngineGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in export_engine."""
        prm_exen_grant__rec = PermissionsExportEngineGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_exen_stage=stage,
            eval_micros_exen=float(value),
        )
        self._prm_exen_grant__registry[rec_id] = prm_exen_grant__rec
        self._prm_exen_grant__audit.append(f"PRM:exen:GrantOverride:{rec_id}={value:.2f}")
        return prm_exen_grant__rec

    def quantiles_grant_override_band(self, prm_exen_grant__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GrantOverride eval_micros."""
        if not prm_exen_grant__values:
            return {"entity": "GrantOverride", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_exen_grant__sorted = sorted(round(v * self.PRM_GRANT_OVERRIDE_FACTOR + 4.4, 4) for v in prm_exen_grant__values)
        prm_exen_grant__k = len(prm_exen_grant__sorted) - 1
        prm_exen_grant__p25 = prm_exen_grant__sorted[int(0.25 * prm_exen_grant__k)]
        prm_exen_grant__p50 = prm_exen_grant__sorted[int(0.50 * prm_exen_grant__k)]
        prm_exen_grant__p90 = prm_exen_grant__sorted[int(0.90 * prm_exen_grant__k)]
        return {
            "entity": "GrantOverride",
            "metric": "eval_micros",
            "p25": prm_exen_grant__p25,
            "p50": prm_exen_grant__p50,
            "p90": prm_exen_grant__p90,
        }

    def filter_grant_override_above_exen(self, min_eval_micros: float = 26.0) -> List[PermissionsExportEngineGrantOverrideRecord]:
        """Return GrantOverride records in export_engine where eval_micros_exen >= threshold."""
        return [r for r in self._prm_exen_grant__registry.values() if r.eval_micros_exen >= min_eval_micros]

    def export_grant_override_snapshot_exen(self) -> str:
        """Serialize GrantOverride export_engine registry state as JSON snapshot."""
        prm_exen_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_exen_stage,
                "eval_micros": r.eval_micros_exen,
                "score": r.compute_grant_override_score_exen(),
            }
            for r in self._prm_exen_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "export_engine", "entity": "GrantOverride", "rows": prm_exen_grant__rows}, indent=2)

@dataclass
class PermissionsExportEngineDenyCacheRecord:
    """Multi-Format Export Engine record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_exen_stage: str = "GRANTED"
    scope_depth_exen: float = 24.0
    prm_exen_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "exen", "deny_cache"])
    prm_exen_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_exen(self, weight: float = 1.02) -> float:
        """Evaluate exen weighted scope_depth score for DenyCache."""
        prm_exen_deny_c_raw = (self.scope_depth_exen * weight) + 1.0
        prm_exen_deny_c_clamped = max(23.0, min(87.0, prm_exen_deny_c_raw))
        return round(prm_exen_deny_c_clamped, 4)

    def validate_deny_cache_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache export_engine invariants and scope_depth bounds [23.0, 87.0]."""
        prm_exen_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_exen_deny_c_issues.append("PRM-exen-06: missing deny_cache_id")
        if self.scope_depth_exen < 23.0 or self.scope_depth_exen > 87.0:
            prm_exen_deny_c_issues.append(f"PRM-exen-06: scope_depth={self.scope_depth_exen} outside [23.0, 87.0]")
        if self.permissions_exen_stage not in PRM_EXPORT_ENGINE_STATES:
            prm_exen_deny_c_issues.append(f"PRM-exen-06: invalid stage {self.permissions_exen_stage}")
        return len(prm_exen_deny_c_issues) == 0, prm_exen_deny_c_issues


class PermissionsExportEngineDenyCacheProcessor:
    """Multi-Format Export Engine processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 87
    PRM_DENY_CACHE_FACTOR = 1.02

    def __init__(self):
        self._prm_exen_deny_c_registry: Dict[str, PermissionsExportEngineDenyCacheRecord] = {}
        self._prm_exen_deny_c_audit: List[str] = []

    def upsert_deny_cache_exen(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsExportEngineDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in export_engine."""
        prm_exen_deny_c_rec = PermissionsExportEngineDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_exen_stage=stage,
            scope_depth_exen=float(value),
        )
        self._prm_exen_deny_c_registry[rec_id] = prm_exen_deny_c_rec
        self._prm_exen_deny_c_audit.append(f"PRM:exen:DenyCache:{rec_id}={value:.2f}")
        return prm_exen_deny_c_rec

    def audit_deny_cache_drift(self, prm_exen_deny_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DenyCache threshold drift and integrity digest."""
        prm_exen_deny_c_breaches = [x for x in prm_exen_deny_c_obs if x < 23.0 or x > 87.0]
        prm_exen_deny_c_digest_src = f"PRM:exen:DenyCache:{len(prm_exen_deny_c_obs)}:{len(prm_exen_deny_c_breaches)}"
        prm_exen_deny_c_digest = hashlib.sha256(prm_exen_deny_c_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_exen_deny_c_ratio = round(len(prm_exen_deny_c_breaches) / float(len(prm_exen_deny_c_obs)), 4) if prm_exen_deny_c_obs else 0.0
        return {
            "entity": "DenyCache",
            "total": len(prm_exen_deny_c_obs),
            "breaches": len(prm_exen_deny_c_breaches),
            "breach_ratio": prm_exen_deny_c_ratio,
            "digest": prm_exen_deny_c_digest,
        }

    def filter_deny_cache_above_exen(self, min_scope_depth: float = 40.5) -> List[PermissionsExportEngineDenyCacheRecord]:
        """Return DenyCache records in export_engine where scope_depth_exen >= threshold."""
        return [r for r in self._prm_exen_deny_c_registry.values() if r.scope_depth_exen >= min_scope_depth]

    def export_deny_cache_snapshot_exen(self) -> str:
        """Serialize DenyCache export_engine registry state as JSON snapshot."""
        prm_exen_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_exen_stage,
                "scope_depth": r.scope_depth_exen,
                "score": r.compute_deny_cache_score_exen(),
            }
            for r in self._prm_exen_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "export_engine", "entity": "DenyCache", "rows": prm_exen_deny_c_rows}, indent=2)
