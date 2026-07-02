"""Enterprise LMS Permissions: Distributed Cache Adapter.

Domain Code: PRM | Module: permissions.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_CACHE_LAYER_VERSION = "2.6.0"
PRM_CACHE_LAYER_SEED = 300
PRM_CACHE_LAYER_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_CACHE_LAYER_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsCacheLayerDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.25
    scope_depth: float = 1.0
    grant_count: float = 40.0
    deny_ratio: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_cache_layer_300"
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

class PermissionsCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Permissions (PRM)."""

    def __init__(self, max_entries: int = 556, default_ttl: float = 240.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._permissions_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_scope_matrix(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store ScopeMatrix payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._permissions_store:
            self._permissions_store.move_to_end(key)
        self._permissions_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._permissions_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._permissions_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_scope_matrix(self, key: str, default: Any = None) -> Any:
        """Fetch cached ScopeMatrix entry if present and unexpired."""
        entry = self._permissions_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._permissions_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._permissions_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_role_binding_tag(self, tag: str) -> int:
        """Invalidate all RoleBinding keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._permissions_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_prm(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "permissions",
            "entries": len(self._permissions_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class PermissionsCacheLayerScopeMatrixRecord:
    """Distributed Cache Adapter record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_cala_stage: str = "EVALUATED"
    eval_micros_cala: float = 1.7
    prm_cala_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "cala", "scope_matrix"])
    prm_cala_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_cala(self, weight: float = 1.45) -> float:
        """Evaluate cala weighted eval_micros score for ScopeMatrix."""
        prm_cala_scope__raw = (self.eval_micros_cala * weight) + 0.7
        prm_cala_scope__clamped = max(1.0, min(50.0, prm_cala_scope__raw))
        return round(prm_cala_scope__clamped, 4)

    def validate_scope_matrix_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix cache_layer invariants and eval_micros bounds [1.0, 50.0]."""
        prm_cala_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_cala_scope__issues.append("PRM-cala-01: missing scope_matrix_id")
        if self.eval_micros_cala < 1.0 or self.eval_micros_cala > 50.0:
            prm_cala_scope__issues.append(f"PRM-cala-01: eval_micros={self.eval_micros_cala} outside [1.0, 50.0]")
        if self.permissions_cala_stage not in PRM_CACHE_LAYER_STATES:
            prm_cala_scope__issues.append(f"PRM-cala-01: invalid stage {self.permissions_cala_stage}")
        return len(prm_cala_scope__issues) == 0, prm_cala_scope__issues


class PermissionsCacheLayerScopeMatrixProcessor:
    """Distributed Cache Adapter processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 50
    PRM_SCOPE_MATRIX_FACTOR = 1.45

    def __init__(self):
        self._prm_cala_scope__registry: Dict[str, PermissionsCacheLayerScopeMatrixRecord] = {}
        self._prm_cala_scope__audit: List[str] = []

    def upsert_scope_matrix_cala(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsCacheLayerScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in cache_layer."""
        prm_cala_scope__rec = PermissionsCacheLayerScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_cala_stage=stage,
            eval_micros_cala=float(value),
        )
        self._prm_cala_scope__registry[rec_id] = prm_cala_scope__rec
        self._prm_cala_scope__audit.append(f"PRM:cala:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_cala_scope__rec

    def quantiles_scope_matrix_band(self, prm_cala_scope__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScopeMatrix eval_micros."""
        if not prm_cala_scope__values:
            return {"entity": "ScopeMatrix", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_cala_scope__sorted = sorted(round(v * self.PRM_SCOPE_MATRIX_FACTOR + 0.7, 4) for v in prm_cala_scope__values)
        prm_cala_scope__k = len(prm_cala_scope__sorted) - 1
        prm_cala_scope__p25 = prm_cala_scope__sorted[int(0.25 * prm_cala_scope__k)]
        prm_cala_scope__p50 = prm_cala_scope__sorted[int(0.50 * prm_cala_scope__k)]
        prm_cala_scope__p90 = prm_cala_scope__sorted[int(0.90 * prm_cala_scope__k)]
        return {
            "entity": "ScopeMatrix",
            "metric": "eval_micros",
            "p25": prm_cala_scope__p25,
            "p50": prm_cala_scope__p50,
            "p90": prm_cala_scope__p90,
        }

    def filter_scope_matrix_above_cala(self, min_eval_micros: float = 1.0) -> List[PermissionsCacheLayerScopeMatrixRecord]:
        """Return ScopeMatrix records in cache_layer where eval_micros_cala >= threshold."""
        return [r for r in self._prm_cala_scope__registry.values() if r.eval_micros_cala >= min_eval_micros]

    def export_scope_matrix_snapshot_cala(self) -> str:
        """Serialize ScopeMatrix cache_layer registry state as JSON snapshot."""
        prm_cala_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_cala_stage,
                "eval_micros": r.eval_micros_cala,
                "score": r.compute_scope_matrix_score_cala(),
            }
            for r in self._prm_cala_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "cache_layer", "entity": "ScopeMatrix", "rows": prm_cala_scope__rows}, indent=2)

@dataclass
class PermissionsCacheLayerRoleBindingRecord:
    """Distributed Cache Adapter record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_cala_stage: str = "GRANTED"
    scope_depth_cala: float = 14.5
    prm_cala_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "cala", "role_binding"])
    prm_cala_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_cala(self, weight: float = 1.62) -> float:
        """Evaluate cala weighted scope_depth score for RoleBinding."""
        prm_cala_role_b_raw = (self.scope_depth_cala * weight) + 2.5
        prm_cala_role_b_clamped = max(12.0, min(79.0, prm_cala_role_b_raw))
        return round(prm_cala_role_b_clamped, 4)

    def validate_role_binding_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding cache_layer invariants and scope_depth bounds [12.0, 79.0]."""
        prm_cala_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_cala_role_b_issues.append("PRM-cala-02: missing role_binding_id")
        if self.scope_depth_cala < 12.0 or self.scope_depth_cala > 79.0:
            prm_cala_role_b_issues.append(f"PRM-cala-02: scope_depth={self.scope_depth_cala} outside [12.0, 79.0]")
        if self.permissions_cala_stage not in PRM_CACHE_LAYER_STATES:
            prm_cala_role_b_issues.append(f"PRM-cala-02: invalid stage {self.permissions_cala_stage}")
        return len(prm_cala_role_b_issues) == 0, prm_cala_role_b_issues


class PermissionsCacheLayerRoleBindingProcessor:
    """Distributed Cache Adapter processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 79
    PRM_ROLE_BINDING_FACTOR = 1.62

    def __init__(self):
        self._prm_cala_role_b_registry: Dict[str, PermissionsCacheLayerRoleBindingRecord] = {}
        self._prm_cala_role_b_audit: List[str] = []

    def upsert_role_binding_cala(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsCacheLayerRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in cache_layer."""
        prm_cala_role_b_rec = PermissionsCacheLayerRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_cala_stage=stage,
            scope_depth_cala=float(value),
        )
        self._prm_cala_role_b_registry[rec_id] = prm_cala_role_b_rec
        self._prm_cala_role_b_audit.append(f"PRM:cala:RoleBinding:{rec_id}={value:.2f}")
        return prm_cala_role_b_rec

    def audit_role_binding_drift(self, prm_cala_role_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleBinding threshold drift and integrity digest."""
        prm_cala_role_b_breaches = [x for x in prm_cala_role_b_obs if x < 12.0 or x > 79.0]
        prm_cala_role_b_digest_src = f"PRM:cala:RoleBinding:{len(prm_cala_role_b_obs)}:{len(prm_cala_role_b_breaches)}"
        prm_cala_role_b_digest = hashlib.sha256(prm_cala_role_b_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_cala_role_b_ratio = round(len(prm_cala_role_b_breaches) / float(len(prm_cala_role_b_obs)), 4) if prm_cala_role_b_obs else 0.0
        return {
            "entity": "RoleBinding",
            "total": len(prm_cala_role_b_obs),
            "breaches": len(prm_cala_role_b_breaches),
            "breach_ratio": prm_cala_role_b_ratio,
            "digest": prm_cala_role_b_digest,
        }

    def filter_role_binding_above_cala(self, min_scope_depth: float = 15.5) -> List[PermissionsCacheLayerRoleBindingRecord]:
        """Return RoleBinding records in cache_layer where scope_depth_cala >= threshold."""
        return [r for r in self._prm_cala_role_b_registry.values() if r.scope_depth_cala >= min_scope_depth]

    def export_role_binding_snapshot_cala(self) -> str:
        """Serialize RoleBinding cache_layer registry state as JSON snapshot."""
        prm_cala_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_cala_stage,
                "scope_depth": r.scope_depth_cala,
                "score": r.compute_role_binding_score_cala(),
            }
            for r in self._prm_cala_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "cache_layer", "entity": "RoleBinding", "rows": prm_cala_role_b_rows}, indent=2)

@dataclass
class PermissionsCacheLayerBoundaryGuardRecord:
    """Distributed Cache Adapter record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_cala_stage: str = "RESTRICTED"
    grant_count_cala: float = 27.3
    prm_cala_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "cala", "boundary_guard"])
    prm_cala_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_cala(self, weight: float = 1.79) -> float:
        """Evaluate cala weighted grant_count score for BoundaryGuard."""
        prm_cala_bounda_raw = (self.grant_count_cala * weight) + 4.3
        prm_cala_bounda_clamped = max(23.0, min(108.0, prm_cala_bounda_raw))
        return round(prm_cala_bounda_clamped, 4)

    def validate_boundary_guard_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard cache_layer invariants and grant_count bounds [23.0, 108.0]."""
        prm_cala_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_cala_bounda_issues.append("PRM-cala-03: missing boundary_guard_id")
        if self.grant_count_cala < 23.0 or self.grant_count_cala > 108.0:
            prm_cala_bounda_issues.append(f"PRM-cala-03: grant_count={self.grant_count_cala} outside [23.0, 108.0]")
        if self.permissions_cala_stage not in PRM_CACHE_LAYER_STATES:
            prm_cala_bounda_issues.append(f"PRM-cala-03: invalid stage {self.permissions_cala_stage}")
        return len(prm_cala_bounda_issues) == 0, prm_cala_bounda_issues


class PermissionsCacheLayerBoundaryGuardProcessor:
    """Distributed Cache Adapter processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 108
    PRM_BOUNDARY_GUARD_FACTOR = 1.79

    def __init__(self):
        self._prm_cala_bounda_registry: Dict[str, PermissionsCacheLayerBoundaryGuardRecord] = {}
        self._prm_cala_bounda_audit: List[str] = []

    def upsert_boundary_guard_cala(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsCacheLayerBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in cache_layer."""
        prm_cala_bounda_rec = PermissionsCacheLayerBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_cala_stage=stage,
            grant_count_cala=float(value),
        )
        self._prm_cala_bounda_registry[rec_id] = prm_cala_bounda_rec
        self._prm_cala_bounda_audit.append(f"PRM:cala:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_cala_bounda_rec

    def entropy_boundary_guard_buckets(self, prm_cala_bounda_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for BoundaryGuard."""
        if not prm_cala_bounda_points:
            return {"entity": "BoundaryGuard", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        prm_cala_bounda_lo, prm_cala_bounda_hi = min(prm_cala_bounda_points), max(prm_cala_bounda_points)
        prm_cala_bounda_span = (prm_cala_bounda_hi - prm_cala_bounda_lo) or 1.0
        prm_cala_bounda_hist = [0] * bins
        for prm_cala_bounda_p in prm_cala_bounda_points:
            prm_cala_bounda_bi = min(bins - 1, int(((prm_cala_bounda_p - prm_cala_bounda_lo) / prm_cala_bounda_span) * bins))
            prm_cala_bounda_hist[prm_cala_bounda_bi] += 1
        prm_cala_bounda_tot = float(len(prm_cala_bounda_points))
        prm_cala_bounda_ent = -sum((c / prm_cala_bounda_tot) * math.log2(c / prm_cala_bounda_tot) for c in prm_cala_bounda_hist if c > 0)
        return {
            "entity": "BoundaryGuard",
            "bins": prm_cala_bounda_hist,
            "entropy": round(prm_cala_bounda_ent, 4),
        }

    def filter_boundary_guard_above_cala(self, min_grant_count: float = 30.0) -> List[PermissionsCacheLayerBoundaryGuardRecord]:
        """Return BoundaryGuard records in cache_layer where grant_count_cala >= threshold."""
        return [r for r in self._prm_cala_bounda_registry.values() if r.grant_count_cala >= min_grant_count]

    def export_boundary_guard_snapshot_cala(self) -> str:
        """Serialize BoundaryGuard cache_layer registry state as JSON snapshot."""
        prm_cala_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_cala_stage,
                "grant_count": r.grant_count_cala,
                "score": r.compute_boundary_guard_score_cala(),
            }
            for r in self._prm_cala_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "cache_layer", "entity": "BoundaryGuard", "rows": prm_cala_bounda_rows}, indent=2)

@dataclass
class PermissionsCacheLayerPolicyTupleRecord:
    """Distributed Cache Adapter record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_cala_stage: str = "REVOKED"
    deny_ratio_cala: float = 10.4
    prm_cala_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "cala", "policy_tuple"])
    prm_cala_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_cala(self, weight: float = 1.11) -> float:
        """Evaluate cala weighted deny_ratio score for PolicyTuple."""
        prm_cala_policy_raw = (self.deny_ratio_cala * weight) + 1.4
        prm_cala_policy_clamped = max(9.0, min(137.0, prm_cala_policy_raw))
        return round(prm_cala_policy_clamped, 4)

    def validate_policy_tuple_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple cache_layer invariants and deny_ratio bounds [9.0, 137.0]."""
        prm_cala_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_cala_policy_issues.append("PRM-cala-04: missing policy_tuple_id")
        if self.deny_ratio_cala < 9.0 or self.deny_ratio_cala > 137.0:
            prm_cala_policy_issues.append(f"PRM-cala-04: deny_ratio={self.deny_ratio_cala} outside [9.0, 137.0]")
        if self.permissions_cala_stage not in PRM_CACHE_LAYER_STATES:
            prm_cala_policy_issues.append(f"PRM-cala-04: invalid stage {self.permissions_cala_stage}")
        return len(prm_cala_policy_issues) == 0, prm_cala_policy_issues


class PermissionsCacheLayerPolicyTupleProcessor:
    """Distributed Cache Adapter processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 137
    PRM_POLICY_TUPLE_FACTOR = 1.11

    def __init__(self):
        self._prm_cala_policy_registry: Dict[str, PermissionsCacheLayerPolicyTupleRecord] = {}
        self._prm_cala_policy_audit: List[str] = []

    def upsert_policy_tuple_cala(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsCacheLayerPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in cache_layer."""
        prm_cala_policy_rec = PermissionsCacheLayerPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_cala_stage=stage,
            deny_ratio_cala=float(value),
        )
        self._prm_cala_policy_registry[rec_id] = prm_cala_policy_rec
        self._prm_cala_policy_audit.append(f"PRM:cala:PolicyTuple:{rec_id}={value:.2f}")
        return prm_cala_policy_rec

    def evaluate_policy_tuple_cohort(self, prm_cala_policy_samples: List[float]) -> Dict[str, Any]:
        """Compute PolicyTuple cohort dispersion and z-score outlier count."""
        if not prm_cala_policy_samples:
            return {"entity": "PolicyTuple", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        prm_cala_policy_scaled = [round((v * self.PRM_POLICY_TUPLE_FACTOR) + 1.4, 4) for v in prm_cala_policy_samples]
        prm_cala_policy_n = len(prm_cala_policy_scaled)
        prm_cala_policy_mean = sum(prm_cala_policy_scaled) / float(prm_cala_policy_n)
        prm_cala_policy_var = sum((x - prm_cala_policy_mean) ** 2 for x in prm_cala_policy_scaled) / float(prm_cala_policy_n)
        prm_cala_policy_std = math.sqrt(prm_cala_policy_var) or 1e-6
        prm_cala_policy_outliers = sum(1 for x in prm_cala_policy_scaled if abs(x - prm_cala_policy_mean) > 2.0 * prm_cala_policy_std)
        return {
            "entity": "PolicyTuple",
            "metric": "deny_ratio",
            "count": prm_cala_policy_n,
            "mean": round(prm_cala_policy_mean, 4),
            "std_dev": round(prm_cala_policy_std, 4),
            "outliers": prm_cala_policy_outliers,
        }

    def filter_policy_tuple_above_cala(self, min_deny_ratio: float = 19.5) -> List[PermissionsCacheLayerPolicyTupleRecord]:
        """Return PolicyTuple records in cache_layer where deny_ratio_cala >= threshold."""
        return [r for r in self._prm_cala_policy_registry.values() if r.deny_ratio_cala >= min_deny_ratio]

    def export_policy_tuple_snapshot_cala(self) -> str:
        """Serialize PolicyTuple cache_layer registry state as JSON snapshot."""
        prm_cala_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_cala_stage,
                "deny_ratio": r.deny_ratio_cala,
                "score": r.compute_policy_tuple_score_cala(),
            }
            for r in self._prm_cala_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "cache_layer", "entity": "PolicyTuple", "rows": prm_cala_policy_rows}, indent=2)

@dataclass
class PermissionsCacheLayerGrantOverrideRecord:
    """Distributed Cache Adapter record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_cala_stage: str = "EVALUATED"
    eval_micros_cala: float = 23.2
    prm_cala_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "cala", "grant_override"])
    prm_cala_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_cala(self, weight: float = 1.28) -> float:
        """Evaluate cala weighted eval_micros score for GrantOverride."""
        prm_cala_grant__raw = (self.eval_micros_cala * weight) + 3.2
        prm_cala_grant__clamped = max(20.0, min(166.0, prm_cala_grant__raw))
        return round(prm_cala_grant__clamped, 4)

    def validate_grant_override_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride cache_layer invariants and eval_micros bounds [20.0, 166.0]."""
        prm_cala_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_cala_grant__issues.append("PRM-cala-05: missing grant_override_id")
        if self.eval_micros_cala < 20.0 or self.eval_micros_cala > 166.0:
            prm_cala_grant__issues.append(f"PRM-cala-05: eval_micros={self.eval_micros_cala} outside [20.0, 166.0]")
        if self.permissions_cala_stage not in PRM_CACHE_LAYER_STATES:
            prm_cala_grant__issues.append(f"PRM-cala-05: invalid stage {self.permissions_cala_stage}")
        return len(prm_cala_grant__issues) == 0, prm_cala_grant__issues


class PermissionsCacheLayerGrantOverrideProcessor:
    """Distributed Cache Adapter processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 166
    PRM_GRANT_OVERRIDE_FACTOR = 1.28

    def __init__(self):
        self._prm_cala_grant__registry: Dict[str, PermissionsCacheLayerGrantOverrideRecord] = {}
        self._prm_cala_grant__audit: List[str] = []

    def upsert_grant_override_cala(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsCacheLayerGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in cache_layer."""
        prm_cala_grant__rec = PermissionsCacheLayerGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_cala_stage=stage,
            eval_micros_cala=float(value),
        )
        self._prm_cala_grant__registry[rec_id] = prm_cala_grant__rec
        self._prm_cala_grant__audit.append(f"PRM:cala:GrantOverride:{rec_id}={value:.2f}")
        return prm_cala_grant__rec

    def smooth_grant_override_series(self, prm_cala_grant__series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over GrantOverride eval_micros time series."""
        if not prm_cala_grant__series:
            return {"entity": "GrantOverride", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        prm_cala_grant__ema = prm_cala_grant__series[0] * self.PRM_GRANT_OVERRIDE_FACTOR
        prm_cala_grant__prev = prm_cala_grant__ema
        for prm_cala_grant__pt in prm_cala_grant__series[1:]:
            prm_cala_grant__prev = prm_cala_grant__ema
            prm_cala_grant__adj = (prm_cala_grant__pt * self.PRM_GRANT_OVERRIDE_FACTOR) + 3.2
            prm_cala_grant__ema = (alpha * prm_cala_grant__adj) + ((1.0 - alpha) * prm_cala_grant__ema)
        return {
            "entity": "GrantOverride",
            "metric": "eval_micros",
            "ema": round(prm_cala_grant__ema, 4),
            "slope": round(prm_cala_grant__ema - prm_cala_grant__prev, 4),
        }

    def filter_grant_override_above_cala(self, min_eval_micros: float = 34.0) -> List[PermissionsCacheLayerGrantOverrideRecord]:
        """Return GrantOverride records in cache_layer where eval_micros_cala >= threshold."""
        return [r for r in self._prm_cala_grant__registry.values() if r.eval_micros_cala >= min_eval_micros]

    def export_grant_override_snapshot_cala(self) -> str:
        """Serialize GrantOverride cache_layer registry state as JSON snapshot."""
        prm_cala_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_cala_stage,
                "eval_micros": r.eval_micros_cala,
                "score": r.compute_grant_override_score_cala(),
            }
            for r in self._prm_cala_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "cache_layer", "entity": "GrantOverride", "rows": prm_cala_grant__rows}, indent=2)

@dataclass
class PermissionsCacheLayerDenyCacheRecord:
    """Distributed Cache Adapter record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_cala_stage: str = "GRANTED"
    scope_depth_cala: float = 6.3
    prm_cala_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "cala", "deny_cache"])
    prm_cala_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_cala(self, weight: float = 1.45) -> float:
        """Evaluate cala weighted scope_depth score for DenyCache."""
        prm_cala_deny_c_raw = (self.scope_depth_cala * weight) + 0.3
        prm_cala_deny_c_clamped = max(6.0, min(195.0, prm_cala_deny_c_raw))
        return round(prm_cala_deny_c_clamped, 4)

    def validate_deny_cache_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache cache_layer invariants and scope_depth bounds [6.0, 195.0]."""
        prm_cala_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_cala_deny_c_issues.append("PRM-cala-06: missing deny_cache_id")
        if self.scope_depth_cala < 6.0 or self.scope_depth_cala > 195.0:
            prm_cala_deny_c_issues.append(f"PRM-cala-06: scope_depth={self.scope_depth_cala} outside [6.0, 195.0]")
        if self.permissions_cala_stage not in PRM_CACHE_LAYER_STATES:
            prm_cala_deny_c_issues.append(f"PRM-cala-06: invalid stage {self.permissions_cala_stage}")
        return len(prm_cala_deny_c_issues) == 0, prm_cala_deny_c_issues


class PermissionsCacheLayerDenyCacheProcessor:
    """Distributed Cache Adapter processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 195
    PRM_DENY_CACHE_FACTOR = 1.45

    def __init__(self):
        self._prm_cala_deny_c_registry: Dict[str, PermissionsCacheLayerDenyCacheRecord] = {}
        self._prm_cala_deny_c_audit: List[str] = []

    def upsert_deny_cache_cala(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsCacheLayerDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in cache_layer."""
        prm_cala_deny_c_rec = PermissionsCacheLayerDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_cala_stage=stage,
            scope_depth_cala=float(value),
        )
        self._prm_cala_deny_c_registry[rec_id] = prm_cala_deny_c_rec
        self._prm_cala_deny_c_audit.append(f"PRM:cala:DenyCache:{rec_id}={value:.2f}")
        return prm_cala_deny_c_rec

    def quantiles_deny_cache_band(self, prm_cala_deny_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DenyCache scope_depth."""
        if not prm_cala_deny_c_values:
            return {"entity": "DenyCache", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_cala_deny_c_sorted = sorted(round(v * self.PRM_DENY_CACHE_FACTOR + 0.3, 4) for v in prm_cala_deny_c_values)
        prm_cala_deny_c_k = len(prm_cala_deny_c_sorted) - 1
        prm_cala_deny_c_p25 = prm_cala_deny_c_sorted[int(0.25 * prm_cala_deny_c_k)]
        prm_cala_deny_c_p50 = prm_cala_deny_c_sorted[int(0.50 * prm_cala_deny_c_k)]
        prm_cala_deny_c_p90 = prm_cala_deny_c_sorted[int(0.90 * prm_cala_deny_c_k)]
        return {
            "entity": "DenyCache",
            "metric": "scope_depth",
            "p25": prm_cala_deny_c_p25,
            "p50": prm_cala_deny_c_p50,
            "p90": prm_cala_deny_c_p90,
        }

    def filter_deny_cache_above_cala(self, min_scope_depth: float = 23.5) -> List[PermissionsCacheLayerDenyCacheRecord]:
        """Return DenyCache records in cache_layer where scope_depth_cala >= threshold."""
        return [r for r in self._prm_cala_deny_c_registry.values() if r.scope_depth_cala >= min_scope_depth]

    def export_deny_cache_snapshot_cala(self) -> str:
        """Serialize DenyCache cache_layer registry state as JSON snapshot."""
        prm_cala_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_cala_stage,
                "scope_depth": r.scope_depth_cala,
                "score": r.compute_deny_cache_score_cala(),
            }
            for r in self._prm_cala_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "cache_layer", "entity": "DenyCache", "rows": prm_cala_deny_c_rows}, indent=2)
