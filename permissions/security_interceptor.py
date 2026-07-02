"""Enterprise LMS Permissions: Security Boundary Interceptor.

Domain Code: PRM | Module: permissions.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
PRM_SECURITY_INTERCEPTOR_SEED = 349
PRM_SECURITY_INTERCEPTOR_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_SECURITY_INTERCEPTOR_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsSecurityInterceptorDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.74
    scope_depth: float = 1.95
    grant_count: float = 89.0
    deny_ratio: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_security_interceptor_349"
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

class PermissionsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Permissions (PRM)."""

    def __init__(self, capacity: float = 49.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._permissions_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_scope_matrix_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for ScopeMatrix actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._permissions_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._permissions_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._permissions_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_role_binding_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from RoleBinding input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class PermissionsSecurityInterceptorScopeMatrixRecord:
    """Security Boundary Interceptor record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_sein_stage: str = "EVALUATED"
    eval_micros_sein: float = 26.3
    prm_sein_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "scope_matrix"])
    prm_sein_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_sein(self, weight: float = 1.09) -> float:
        """Evaluate sein weighted eval_micros score for ScopeMatrix."""
        prm_sein_scope__raw = (self.eval_micros_sein * weight) + 1.3
        prm_sein_scope__clamped = max(25.0, min(99.0, prm_sein_scope__raw))
        return round(prm_sein_scope__clamped, 4)

    def validate_scope_matrix_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix security_interceptor invariants and eval_micros bounds [25.0, 99.0]."""
        prm_sein_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_sein_scope__issues.append("PRM-sein-01: missing scope_matrix_id")
        if self.eval_micros_sein < 25.0 or self.eval_micros_sein > 99.0:
            prm_sein_scope__issues.append(f"PRM-sein-01: eval_micros={self.eval_micros_sein} outside [25.0, 99.0]")
        if self.permissions_sein_stage not in PRM_SECURITY_INTERCEPTOR_STATES:
            prm_sein_scope__issues.append(f"PRM-sein-01: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_scope__issues) == 0, prm_sein_scope__issues


class PermissionsSecurityInterceptorScopeMatrixProcessor:
    """Security Boundary Interceptor processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 99
    PRM_SCOPE_MATRIX_FACTOR = 1.09

    def __init__(self):
        self._prm_sein_scope__registry: Dict[str, PermissionsSecurityInterceptorScopeMatrixRecord] = {}
        self._prm_sein_scope__audit: List[str] = []

    def upsert_scope_matrix_sein(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsSecurityInterceptorScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in security_interceptor."""
        prm_sein_scope__rec = PermissionsSecurityInterceptorScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_sein_stage=stage,
            eval_micros_sein=float(value),
        )
        self._prm_sein_scope__registry[rec_id] = prm_sein_scope__rec
        self._prm_sein_scope__audit.append(f"PRM:sein:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_sein_scope__rec

    def entropy_scope_matrix_buckets(self, prm_sein_scope__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ScopeMatrix."""
        if not prm_sein_scope__points:
            return {"entity": "ScopeMatrix", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        prm_sein_scope__lo, prm_sein_scope__hi = min(prm_sein_scope__points), max(prm_sein_scope__points)
        prm_sein_scope__span = (prm_sein_scope__hi - prm_sein_scope__lo) or 1.0
        prm_sein_scope__hist = [0] * bins
        for prm_sein_scope__p in prm_sein_scope__points:
            prm_sein_scope__bi = min(bins - 1, int(((prm_sein_scope__p - prm_sein_scope__lo) / prm_sein_scope__span) * bins))
            prm_sein_scope__hist[prm_sein_scope__bi] += 1
        prm_sein_scope__tot = float(len(prm_sein_scope__points))
        prm_sein_scope__ent = -sum((c / prm_sein_scope__tot) * math.log2(c / prm_sein_scope__tot) for c in prm_sein_scope__hist if c > 0)
        return {
            "entity": "ScopeMatrix",
            "bins": prm_sein_scope__hist,
            "entropy": round(prm_sein_scope__ent, 4),
        }

    def filter_scope_matrix_above_sein(self, min_eval_micros: float = 25.0) -> List[PermissionsSecurityInterceptorScopeMatrixRecord]:
        """Return ScopeMatrix records in security_interceptor where eval_micros_sein >= threshold."""
        return [r for r in self._prm_sein_scope__registry.values() if r.eval_micros_sein >= min_eval_micros]

    def export_scope_matrix_snapshot_sein(self) -> str:
        """Serialize ScopeMatrix security_interceptor registry state as JSON snapshot."""
        prm_sein_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_sein_stage,
                "eval_micros": r.eval_micros_sein,
                "score": r.compute_scope_matrix_score_sein(),
            }
            for r in self._prm_sein_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "security_interceptor", "entity": "ScopeMatrix", "rows": prm_sein_scope__rows}, indent=2)

@dataclass
class PermissionsSecurityInterceptorRoleBindingRecord:
    """Security Boundary Interceptor record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_sein_stage: str = "GRANTED"
    scope_depth_sein: float = 14.3
    prm_sein_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "role_binding"])
    prm_sein_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_sein(self, weight: float = 1.26) -> float:
        """Evaluate sein weighted scope_depth score for RoleBinding."""
        prm_sein_role_b_raw = (self.scope_depth_sein * weight) + 3.3
        prm_sein_role_b_clamped = max(11.0, min(128.0, prm_sein_role_b_raw))
        return round(prm_sein_role_b_clamped, 4)

    def validate_role_binding_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding security_interceptor invariants and scope_depth bounds [11.0, 128.0]."""
        prm_sein_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_sein_role_b_issues.append("PRM-sein-02: missing role_binding_id")
        if self.scope_depth_sein < 11.0 or self.scope_depth_sein > 128.0:
            prm_sein_role_b_issues.append(f"PRM-sein-02: scope_depth={self.scope_depth_sein} outside [11.0, 128.0]")
        if self.permissions_sein_stage not in PRM_SECURITY_INTERCEPTOR_STATES:
            prm_sein_role_b_issues.append(f"PRM-sein-02: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_role_b_issues) == 0, prm_sein_role_b_issues


class PermissionsSecurityInterceptorRoleBindingProcessor:
    """Security Boundary Interceptor processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 128
    PRM_ROLE_BINDING_FACTOR = 1.26

    def __init__(self):
        self._prm_sein_role_b_registry: Dict[str, PermissionsSecurityInterceptorRoleBindingRecord] = {}
        self._prm_sein_role_b_audit: List[str] = []

    def upsert_role_binding_sein(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsSecurityInterceptorRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in security_interceptor."""
        prm_sein_role_b_rec = PermissionsSecurityInterceptorRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_sein_stage=stage,
            scope_depth_sein=float(value),
        )
        self._prm_sein_role_b_registry[rec_id] = prm_sein_role_b_rec
        self._prm_sein_role_b_audit.append(f"PRM:sein:RoleBinding:{rec_id}={value:.2f}")
        return prm_sein_role_b_rec

    def evaluate_role_binding_cohort(self, prm_sein_role_b_samples: List[float]) -> Dict[str, Any]:
        """Compute RoleBinding cohort dispersion and z-score outlier count."""
        if not prm_sein_role_b_samples:
            return {"entity": "RoleBinding", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        prm_sein_role_b_scaled = [round((v * self.PRM_ROLE_BINDING_FACTOR) + 3.3, 4) for v in prm_sein_role_b_samples]
        prm_sein_role_b_n = len(prm_sein_role_b_scaled)
        prm_sein_role_b_mean = sum(prm_sein_role_b_scaled) / float(prm_sein_role_b_n)
        prm_sein_role_b_var = sum((x - prm_sein_role_b_mean) ** 2 for x in prm_sein_role_b_scaled) / float(prm_sein_role_b_n)
        prm_sein_role_b_std = math.sqrt(prm_sein_role_b_var) or 1e-6
        prm_sein_role_b_outliers = sum(1 for x in prm_sein_role_b_scaled if abs(x - prm_sein_role_b_mean) > 2.0 * prm_sein_role_b_std)
        return {
            "entity": "RoleBinding",
            "metric": "scope_depth",
            "count": prm_sein_role_b_n,
            "mean": round(prm_sein_role_b_mean, 4),
            "std_dev": round(prm_sein_role_b_std, 4),
            "outliers": prm_sein_role_b_outliers,
        }

    def filter_role_binding_above_sein(self, min_scope_depth: float = 14.5) -> List[PermissionsSecurityInterceptorRoleBindingRecord]:
        """Return RoleBinding records in security_interceptor where scope_depth_sein >= threshold."""
        return [r for r in self._prm_sein_role_b_registry.values() if r.scope_depth_sein >= min_scope_depth]

    def export_role_binding_snapshot_sein(self) -> str:
        """Serialize RoleBinding security_interceptor registry state as JSON snapshot."""
        prm_sein_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_sein_stage,
                "scope_depth": r.scope_depth_sein,
                "score": r.compute_role_binding_score_sein(),
            }
            for r in self._prm_sein_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "security_interceptor", "entity": "RoleBinding", "rows": prm_sein_role_b_rows}, indent=2)

@dataclass
class PermissionsSecurityInterceptorBoundaryGuardRecord:
    """Security Boundary Interceptor record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_sein_stage: str = "RESTRICTED"
    grant_count_sein: float = 22.6
    prm_sein_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "boundary_guard"])
    prm_sein_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_sein(self, weight: float = 1.43) -> float:
        """Evaluate sein weighted grant_count score for BoundaryGuard."""
        prm_sein_bounda_raw = (self.grant_count_sein * weight) + 0.6
        prm_sein_bounda_clamped = max(22.0, min(157.0, prm_sein_bounda_raw))
        return round(prm_sein_bounda_clamped, 4)

    def validate_boundary_guard_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard security_interceptor invariants and grant_count bounds [22.0, 157.0]."""
        prm_sein_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_sein_bounda_issues.append("PRM-sein-03: missing boundary_guard_id")
        if self.grant_count_sein < 22.0 or self.grant_count_sein > 157.0:
            prm_sein_bounda_issues.append(f"PRM-sein-03: grant_count={self.grant_count_sein} outside [22.0, 157.0]")
        if self.permissions_sein_stage not in PRM_SECURITY_INTERCEPTOR_STATES:
            prm_sein_bounda_issues.append(f"PRM-sein-03: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_bounda_issues) == 0, prm_sein_bounda_issues


class PermissionsSecurityInterceptorBoundaryGuardProcessor:
    """Security Boundary Interceptor processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 157
    PRM_BOUNDARY_GUARD_FACTOR = 1.43

    def __init__(self):
        self._prm_sein_bounda_registry: Dict[str, PermissionsSecurityInterceptorBoundaryGuardRecord] = {}
        self._prm_sein_bounda_audit: List[str] = []

    def upsert_boundary_guard_sein(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsSecurityInterceptorBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in security_interceptor."""
        prm_sein_bounda_rec = PermissionsSecurityInterceptorBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_sein_stage=stage,
            grant_count_sein=float(value),
        )
        self._prm_sein_bounda_registry[rec_id] = prm_sein_bounda_rec
        self._prm_sein_bounda_audit.append(f"PRM:sein:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_sein_bounda_rec

    def smooth_boundary_guard_series(self, prm_sein_bounda_series: List[float], alpha: float = 0.66) -> Dict[str, Any]:
        """Apply exponential smoothing over BoundaryGuard grant_count time series."""
        if not prm_sein_bounda_series:
            return {"entity": "BoundaryGuard", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        prm_sein_bounda_ema = prm_sein_bounda_series[0] * self.PRM_BOUNDARY_GUARD_FACTOR
        prm_sein_bounda_prev = prm_sein_bounda_ema
        for prm_sein_bounda_pt in prm_sein_bounda_series[1:]:
            prm_sein_bounda_prev = prm_sein_bounda_ema
            prm_sein_bounda_adj = (prm_sein_bounda_pt * self.PRM_BOUNDARY_GUARD_FACTOR) + 0.6
            prm_sein_bounda_ema = (alpha * prm_sein_bounda_adj) + ((1.0 - alpha) * prm_sein_bounda_ema)
        return {
            "entity": "BoundaryGuard",
            "metric": "grant_count",
            "ema": round(prm_sein_bounda_ema, 4),
            "slope": round(prm_sein_bounda_ema - prm_sein_bounda_prev, 4),
        }

    def filter_boundary_guard_above_sein(self, min_grant_count: float = 29.0) -> List[PermissionsSecurityInterceptorBoundaryGuardRecord]:
        """Return BoundaryGuard records in security_interceptor where grant_count_sein >= threshold."""
        return [r for r in self._prm_sein_bounda_registry.values() if r.grant_count_sein >= min_grant_count]

    def export_boundary_guard_snapshot_sein(self) -> str:
        """Serialize BoundaryGuard security_interceptor registry state as JSON snapshot."""
        prm_sein_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_sein_stage,
                "grant_count": r.grant_count_sein,
                "score": r.compute_boundary_guard_score_sein(),
            }
            for r in self._prm_sein_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "security_interceptor", "entity": "BoundaryGuard", "rows": prm_sein_bounda_rows}, indent=2)

@dataclass
class PermissionsSecurityInterceptorPolicyTupleRecord:
    """Security Boundary Interceptor record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_sein_stage: str = "REVOKED"
    deny_ratio_sein: float = 10.6
    prm_sein_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "policy_tuple"])
    prm_sein_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_sein(self, weight: float = 1.6) -> float:
        """Evaluate sein weighted deny_ratio score for PolicyTuple."""
        prm_sein_policy_raw = (self.deny_ratio_sein * weight) + 2.6
        prm_sein_policy_clamped = max(8.0, min(186.0, prm_sein_policy_raw))
        return round(prm_sein_policy_clamped, 4)

    def validate_policy_tuple_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple security_interceptor invariants and deny_ratio bounds [8.0, 186.0]."""
        prm_sein_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_sein_policy_issues.append("PRM-sein-04: missing policy_tuple_id")
        if self.deny_ratio_sein < 8.0 or self.deny_ratio_sein > 186.0:
            prm_sein_policy_issues.append(f"PRM-sein-04: deny_ratio={self.deny_ratio_sein} outside [8.0, 186.0]")
        if self.permissions_sein_stage not in PRM_SECURITY_INTERCEPTOR_STATES:
            prm_sein_policy_issues.append(f"PRM-sein-04: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_policy_issues) == 0, prm_sein_policy_issues


class PermissionsSecurityInterceptorPolicyTupleProcessor:
    """Security Boundary Interceptor processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 186
    PRM_POLICY_TUPLE_FACTOR = 1.6

    def __init__(self):
        self._prm_sein_policy_registry: Dict[str, PermissionsSecurityInterceptorPolicyTupleRecord] = {}
        self._prm_sein_policy_audit: List[str] = []

    def upsert_policy_tuple_sein(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsSecurityInterceptorPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in security_interceptor."""
        prm_sein_policy_rec = PermissionsSecurityInterceptorPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_sein_stage=stage,
            deny_ratio_sein=float(value),
        )
        self._prm_sein_policy_registry[rec_id] = prm_sein_policy_rec
        self._prm_sein_policy_audit.append(f"PRM:sein:PolicyTuple:{rec_id}={value:.2f}")
        return prm_sein_policy_rec

    def quantiles_policy_tuple_band(self, prm_sein_policy_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PolicyTuple deny_ratio."""
        if not prm_sein_policy_values:
            return {"entity": "PolicyTuple", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_sein_policy_sorted = sorted(round(v * self.PRM_POLICY_TUPLE_FACTOR + 2.6, 4) for v in prm_sein_policy_values)
        prm_sein_policy_k = len(prm_sein_policy_sorted) - 1
        prm_sein_policy_p25 = prm_sein_policy_sorted[int(0.25 * prm_sein_policy_k)]
        prm_sein_policy_p50 = prm_sein_policy_sorted[int(0.50 * prm_sein_policy_k)]
        prm_sein_policy_p90 = prm_sein_policy_sorted[int(0.90 * prm_sein_policy_k)]
        return {
            "entity": "PolicyTuple",
            "metric": "deny_ratio",
            "p25": prm_sein_policy_p25,
            "p50": prm_sein_policy_p50,
            "p90": prm_sein_policy_p90,
        }

    def filter_policy_tuple_above_sein(self, min_deny_ratio: float = 18.5) -> List[PermissionsSecurityInterceptorPolicyTupleRecord]:
        """Return PolicyTuple records in security_interceptor where deny_ratio_sein >= threshold."""
        return [r for r in self._prm_sein_policy_registry.values() if r.deny_ratio_sein >= min_deny_ratio]

    def export_policy_tuple_snapshot_sein(self) -> str:
        """Serialize PolicyTuple security_interceptor registry state as JSON snapshot."""
        prm_sein_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_sein_stage,
                "deny_ratio": r.deny_ratio_sein,
                "score": r.compute_policy_tuple_score_sein(),
            }
            for r in self._prm_sein_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "security_interceptor", "entity": "PolicyTuple", "rows": prm_sein_policy_rows}, indent=2)

@dataclass
class PermissionsSecurityInterceptorGrantOverrideRecord:
    """Security Boundary Interceptor record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_sein_stage: str = "EVALUATED"
    eval_micros_sein: float = 23.6
    prm_sein_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "grant_override"])
    prm_sein_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_sein(self, weight: float = 1.77) -> float:
        """Evaluate sein weighted eval_micros score for GrantOverride."""
        prm_sein_grant__raw = (self.eval_micros_sein * weight) + 4.6
        prm_sein_grant__clamped = max(19.0, min(65.0, prm_sein_grant__raw))
        return round(prm_sein_grant__clamped, 4)

    def validate_grant_override_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride security_interceptor invariants and eval_micros bounds [19.0, 65.0]."""
        prm_sein_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_sein_grant__issues.append("PRM-sein-05: missing grant_override_id")
        if self.eval_micros_sein < 19.0 or self.eval_micros_sein > 65.0:
            prm_sein_grant__issues.append(f"PRM-sein-05: eval_micros={self.eval_micros_sein} outside [19.0, 65.0]")
        if self.permissions_sein_stage not in PRM_SECURITY_INTERCEPTOR_STATES:
            prm_sein_grant__issues.append(f"PRM-sein-05: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_grant__issues) == 0, prm_sein_grant__issues


class PermissionsSecurityInterceptorGrantOverrideProcessor:
    """Security Boundary Interceptor processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 65
    PRM_GRANT_OVERRIDE_FACTOR = 1.77

    def __init__(self):
        self._prm_sein_grant__registry: Dict[str, PermissionsSecurityInterceptorGrantOverrideRecord] = {}
        self._prm_sein_grant__audit: List[str] = []

    def upsert_grant_override_sein(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsSecurityInterceptorGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in security_interceptor."""
        prm_sein_grant__rec = PermissionsSecurityInterceptorGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_sein_stage=stage,
            eval_micros_sein=float(value),
        )
        self._prm_sein_grant__registry[rec_id] = prm_sein_grant__rec
        self._prm_sein_grant__audit.append(f"PRM:sein:GrantOverride:{rec_id}={value:.2f}")
        return prm_sein_grant__rec

    def audit_grant_override_drift(self, prm_sein_grant__obs: List[float]) -> Dict[str, Any]:
        """Evaluate GrantOverride threshold drift and integrity digest."""
        prm_sein_grant__breaches = [x for x in prm_sein_grant__obs if x < 19.0 or x > 65.0]
        prm_sein_grant__digest_src = f"PRM:sein:GrantOverride:{len(prm_sein_grant__obs)}:{len(prm_sein_grant__breaches)}"
        prm_sein_grant__digest = hashlib.sha256(prm_sein_grant__digest_src.encode("utf-8")).hexdigest()[:16]
        prm_sein_grant__ratio = round(len(prm_sein_grant__breaches) / float(len(prm_sein_grant__obs)), 4) if prm_sein_grant__obs else 0.0
        return {
            "entity": "GrantOverride",
            "total": len(prm_sein_grant__obs),
            "breaches": len(prm_sein_grant__breaches),
            "breach_ratio": prm_sein_grant__ratio,
            "digest": prm_sein_grant__digest,
        }

    def filter_grant_override_above_sein(self, min_eval_micros: float = 33.0) -> List[PermissionsSecurityInterceptorGrantOverrideRecord]:
        """Return GrantOverride records in security_interceptor where eval_micros_sein >= threshold."""
        return [r for r in self._prm_sein_grant__registry.values() if r.eval_micros_sein >= min_eval_micros]

    def export_grant_override_snapshot_sein(self) -> str:
        """Serialize GrantOverride security_interceptor registry state as JSON snapshot."""
        prm_sein_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_sein_stage,
                "eval_micros": r.eval_micros_sein,
                "score": r.compute_grant_override_score_sein(),
            }
            for r in self._prm_sein_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "security_interceptor", "entity": "GrantOverride", "rows": prm_sein_grant__rows}, indent=2)

@dataclass
class PermissionsSecurityInterceptorDenyCacheRecord:
    """Security Boundary Interceptor record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_sein_stage: str = "GRANTED"
    scope_depth_sein: float = 6.9
    prm_sein_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "sein", "deny_cache"])
    prm_sein_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_sein(self, weight: float = 1.09) -> float:
        """Evaluate sein weighted scope_depth score for DenyCache."""
        prm_sein_deny_c_raw = (self.scope_depth_sein * weight) + 1.9
        prm_sein_deny_c_clamped = max(5.0, min(94.0, prm_sein_deny_c_raw))
        return round(prm_sein_deny_c_clamped, 4)

    def validate_deny_cache_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache security_interceptor invariants and scope_depth bounds [5.0, 94.0]."""
        prm_sein_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_sein_deny_c_issues.append("PRM-sein-06: missing deny_cache_id")
        if self.scope_depth_sein < 5.0 or self.scope_depth_sein > 94.0:
            prm_sein_deny_c_issues.append(f"PRM-sein-06: scope_depth={self.scope_depth_sein} outside [5.0, 94.0]")
        if self.permissions_sein_stage not in PRM_SECURITY_INTERCEPTOR_STATES:
            prm_sein_deny_c_issues.append(f"PRM-sein-06: invalid stage {self.permissions_sein_stage}")
        return len(prm_sein_deny_c_issues) == 0, prm_sein_deny_c_issues


class PermissionsSecurityInterceptorDenyCacheProcessor:
    """Security Boundary Interceptor processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 94
    PRM_DENY_CACHE_FACTOR = 1.09

    def __init__(self):
        self._prm_sein_deny_c_registry: Dict[str, PermissionsSecurityInterceptorDenyCacheRecord] = {}
        self._prm_sein_deny_c_audit: List[str] = []

    def upsert_deny_cache_sein(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsSecurityInterceptorDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in security_interceptor."""
        prm_sein_deny_c_rec = PermissionsSecurityInterceptorDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_sein_stage=stage,
            scope_depth_sein=float(value),
        )
        self._prm_sein_deny_c_registry[rec_id] = prm_sein_deny_c_rec
        self._prm_sein_deny_c_audit.append(f"PRM:sein:DenyCache:{rec_id}={value:.2f}")
        return prm_sein_deny_c_rec

    def entropy_deny_cache_buckets(self, prm_sein_deny_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for DenyCache."""
        if not prm_sein_deny_c_points:
            return {"entity": "DenyCache", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        prm_sein_deny_c_lo, prm_sein_deny_c_hi = min(prm_sein_deny_c_points), max(prm_sein_deny_c_points)
        prm_sein_deny_c_span = (prm_sein_deny_c_hi - prm_sein_deny_c_lo) or 1.0
        prm_sein_deny_c_hist = [0] * bins
        for prm_sein_deny_c_p in prm_sein_deny_c_points:
            prm_sein_deny_c_bi = min(bins - 1, int(((prm_sein_deny_c_p - prm_sein_deny_c_lo) / prm_sein_deny_c_span) * bins))
            prm_sein_deny_c_hist[prm_sein_deny_c_bi] += 1
        prm_sein_deny_c_tot = float(len(prm_sein_deny_c_points))
        prm_sein_deny_c_ent = -sum((c / prm_sein_deny_c_tot) * math.log2(c / prm_sein_deny_c_tot) for c in prm_sein_deny_c_hist if c > 0)
        return {
            "entity": "DenyCache",
            "bins": prm_sein_deny_c_hist,
            "entropy": round(prm_sein_deny_c_ent, 4),
        }

    def filter_deny_cache_above_sein(self, min_scope_depth: float = 22.5) -> List[PermissionsSecurityInterceptorDenyCacheRecord]:
        """Return DenyCache records in security_interceptor where scope_depth_sein >= threshold."""
        return [r for r in self._prm_sein_deny_c_registry.values() if r.scope_depth_sein >= min_scope_depth]

    def export_deny_cache_snapshot_sein(self) -> str:
        """Serialize DenyCache security_interceptor registry state as JSON snapshot."""
        prm_sein_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_sein_stage,
                "scope_depth": r.scope_depth_sein,
                "score": r.compute_deny_cache_score_sein(),
            }
            for r in self._prm_sein_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "security_interceptor", "entity": "DenyCache", "rows": prm_sein_deny_c_rows}, indent=2)
