"""Enterprise LMS Permissions: Transaction & Rollback Manager.

Domain Code: PRM | Module: permissions.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_TRANSACTION_MANAGER_VERSION = "2.6.5"
PRM_TRANSACTION_MANAGER_SEED = 265
PRM_TRANSACTION_MANAGER_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_TRANSACTION_MANAGER_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsTransactionManagerDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.4
    scope_depth: float = 2.25
    grant_count: float = 95.0
    deny_ratio: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_transaction_manager_265"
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

class PermissionsTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Permissions (PRM)."""

    def __init__(self):
        self._permissions_locks: Dict[str, str] = {}
        self._permissions_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_scope_matrix_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on ScopeMatrix resource_key for tx_id."""
        holder = self._permissions_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._permissions_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._permissions_journal)
        return True

    def record_role_binding_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._permissions_journal.append((tx_id, key, dict(previous_state)))

    def rollback_role_binding(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo RoleBinding mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._permissions_journal) > mark:
            j_tx, j_key, prev = self._permissions_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._permissions_locks.items() if v == tx_id]:
            del self._permissions_locks[rk]
        return reverted

@dataclass
class PermissionsTransactionManagerScopeMatrixRecord:
    """Transaction & Rollback Manager record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_trma_stage: str = "EVALUATED"
    eval_micros_trma: float = 20.3
    prm_trma_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "trma", "scope_matrix"])
    prm_trma_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_trma(self, weight: float = 1.1) -> float:
        """Evaluate trma weighted eval_micros score for ScopeMatrix."""
        prm_trma_scope__raw = (self.eval_micros_trma * weight) + 4.3
        prm_trma_scope__clamped = max(16.0, min(165.0, prm_trma_scope__raw))
        return round(prm_trma_scope__clamped, 4)

    def validate_scope_matrix_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix transaction_manager invariants and eval_micros bounds [16.0, 165.0]."""
        prm_trma_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_trma_scope__issues.append("PRM-trma-01: missing scope_matrix_id")
        if self.eval_micros_trma < 16.0 or self.eval_micros_trma > 165.0:
            prm_trma_scope__issues.append(f"PRM-trma-01: eval_micros={self.eval_micros_trma} outside [16.0, 165.0]")
        if self.permissions_trma_stage not in PRM_TRANSACTION_MANAGER_STATES:
            prm_trma_scope__issues.append(f"PRM-trma-01: invalid stage {self.permissions_trma_stage}")
        return len(prm_trma_scope__issues) == 0, prm_trma_scope__issues


class PermissionsTransactionManagerScopeMatrixProcessor:
    """Transaction & Rollback Manager processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 165
    PRM_SCOPE_MATRIX_FACTOR = 1.1

    def __init__(self):
        self._prm_trma_scope__registry: Dict[str, PermissionsTransactionManagerScopeMatrixRecord] = {}
        self._prm_trma_scope__audit: List[str] = []

    def upsert_scope_matrix_trma(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsTransactionManagerScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in transaction_manager."""
        prm_trma_scope__rec = PermissionsTransactionManagerScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_trma_stage=stage,
            eval_micros_trma=float(value),
        )
        self._prm_trma_scope__registry[rec_id] = prm_trma_scope__rec
        self._prm_trma_scope__audit.append(f"PRM:trma:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_trma_scope__rec

    def quantiles_scope_matrix_band(self, prm_trma_scope__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScopeMatrix eval_micros."""
        if not prm_trma_scope__values:
            return {"entity": "ScopeMatrix", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_trma_scope__sorted = sorted(round(v * self.PRM_SCOPE_MATRIX_FACTOR + 4.3, 4) for v in prm_trma_scope__values)
        prm_trma_scope__k = len(prm_trma_scope__sorted) - 1
        prm_trma_scope__p25 = prm_trma_scope__sorted[int(0.25 * prm_trma_scope__k)]
        prm_trma_scope__p50 = prm_trma_scope__sorted[int(0.50 * prm_trma_scope__k)]
        prm_trma_scope__p90 = prm_trma_scope__sorted[int(0.90 * prm_trma_scope__k)]
        return {
            "entity": "ScopeMatrix",
            "metric": "eval_micros",
            "p25": prm_trma_scope__p25,
            "p50": prm_trma_scope__p50,
            "p90": prm_trma_scope__p90,
        }

    def filter_scope_matrix_above_trma(self, min_eval_micros: float = 16.0) -> List[PermissionsTransactionManagerScopeMatrixRecord]:
        """Return ScopeMatrix records in transaction_manager where eval_micros_trma >= threshold."""
        return [r for r in self._prm_trma_scope__registry.values() if r.eval_micros_trma >= min_eval_micros]

    def export_scope_matrix_snapshot_trma(self) -> str:
        """Serialize ScopeMatrix transaction_manager registry state as JSON snapshot."""
        prm_trma_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_trma_stage,
                "eval_micros": r.eval_micros_trma,
                "score": r.compute_scope_matrix_score_trma(),
            }
            for r in self._prm_trma_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "transaction_manager", "entity": "ScopeMatrix", "rows": prm_trma_scope__rows}, indent=2)

@dataclass
class PermissionsTransactionManagerRoleBindingRecord:
    """Transaction & Rollback Manager record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_trma_stage: str = "GRANTED"
    scope_depth_trma: float = 4.6
    prm_trma_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "trma", "role_binding"])
    prm_trma_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_trma(self, weight: float = 1.27) -> float:
        """Evaluate trma weighted scope_depth score for RoleBinding."""
        prm_trma_role_b_raw = (self.scope_depth_trma * weight) + 2.6
        prm_trma_role_b_clamped = max(2.0, min(194.0, prm_trma_role_b_raw))
        return round(prm_trma_role_b_clamped, 4)

    def validate_role_binding_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding transaction_manager invariants and scope_depth bounds [2.0, 194.0]."""
        prm_trma_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_trma_role_b_issues.append("PRM-trma-02: missing role_binding_id")
        if self.scope_depth_trma < 2.0 or self.scope_depth_trma > 194.0:
            prm_trma_role_b_issues.append(f"PRM-trma-02: scope_depth={self.scope_depth_trma} outside [2.0, 194.0]")
        if self.permissions_trma_stage not in PRM_TRANSACTION_MANAGER_STATES:
            prm_trma_role_b_issues.append(f"PRM-trma-02: invalid stage {self.permissions_trma_stage}")
        return len(prm_trma_role_b_issues) == 0, prm_trma_role_b_issues


class PermissionsTransactionManagerRoleBindingProcessor:
    """Transaction & Rollback Manager processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 194
    PRM_ROLE_BINDING_FACTOR = 1.27

    def __init__(self):
        self._prm_trma_role_b_registry: Dict[str, PermissionsTransactionManagerRoleBindingRecord] = {}
        self._prm_trma_role_b_audit: List[str] = []

    def upsert_role_binding_trma(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsTransactionManagerRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in transaction_manager."""
        prm_trma_role_b_rec = PermissionsTransactionManagerRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_trma_stage=stage,
            scope_depth_trma=float(value),
        )
        self._prm_trma_role_b_registry[rec_id] = prm_trma_role_b_rec
        self._prm_trma_role_b_audit.append(f"PRM:trma:RoleBinding:{rec_id}={value:.2f}")
        return prm_trma_role_b_rec

    def audit_role_binding_drift(self, prm_trma_role_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoleBinding threshold drift and integrity digest."""
        prm_trma_role_b_breaches = [x for x in prm_trma_role_b_obs if x < 2.0 or x > 194.0]
        prm_trma_role_b_digest_src = f"PRM:trma:RoleBinding:{len(prm_trma_role_b_obs)}:{len(prm_trma_role_b_breaches)}"
        prm_trma_role_b_digest = hashlib.sha256(prm_trma_role_b_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_trma_role_b_ratio = round(len(prm_trma_role_b_breaches) / float(len(prm_trma_role_b_obs)), 4) if prm_trma_role_b_obs else 0.0
        return {
            "entity": "RoleBinding",
            "total": len(prm_trma_role_b_obs),
            "breaches": len(prm_trma_role_b_breaches),
            "breach_ratio": prm_trma_role_b_ratio,
            "digest": prm_trma_role_b_digest,
        }

    def filter_role_binding_above_trma(self, min_scope_depth: float = 5.5) -> List[PermissionsTransactionManagerRoleBindingRecord]:
        """Return RoleBinding records in transaction_manager where scope_depth_trma >= threshold."""
        return [r for r in self._prm_trma_role_b_registry.values() if r.scope_depth_trma >= min_scope_depth]

    def export_role_binding_snapshot_trma(self) -> str:
        """Serialize RoleBinding transaction_manager registry state as JSON snapshot."""
        prm_trma_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_trma_stage,
                "scope_depth": r.scope_depth_trma,
                "score": r.compute_role_binding_score_trma(),
            }
            for r in self._prm_trma_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "transaction_manager", "entity": "RoleBinding", "rows": prm_trma_role_b_rows}, indent=2)

@dataclass
class PermissionsTransactionManagerBoundaryGuardRecord:
    """Transaction & Rollback Manager record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_trma_stage: str = "RESTRICTED"
    grant_count_trma: float = 13.9
    prm_trma_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "trma", "boundary_guard"])
    prm_trma_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_trma(self, weight: float = 1.44) -> float:
        """Evaluate trma weighted grant_count score for BoundaryGuard."""
        prm_trma_bounda_raw = (self.grant_count_trma * weight) + 0.9
        prm_trma_bounda_clamped = max(13.0, min(73.0, prm_trma_bounda_raw))
        return round(prm_trma_bounda_clamped, 4)

    def validate_boundary_guard_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard transaction_manager invariants and grant_count bounds [13.0, 73.0]."""
        prm_trma_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_trma_bounda_issues.append("PRM-trma-03: missing boundary_guard_id")
        if self.grant_count_trma < 13.0 or self.grant_count_trma > 73.0:
            prm_trma_bounda_issues.append(f"PRM-trma-03: grant_count={self.grant_count_trma} outside [13.0, 73.0]")
        if self.permissions_trma_stage not in PRM_TRANSACTION_MANAGER_STATES:
            prm_trma_bounda_issues.append(f"PRM-trma-03: invalid stage {self.permissions_trma_stage}")
        return len(prm_trma_bounda_issues) == 0, prm_trma_bounda_issues


class PermissionsTransactionManagerBoundaryGuardProcessor:
    """Transaction & Rollback Manager processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 73
    PRM_BOUNDARY_GUARD_FACTOR = 1.44

    def __init__(self):
        self._prm_trma_bounda_registry: Dict[str, PermissionsTransactionManagerBoundaryGuardRecord] = {}
        self._prm_trma_bounda_audit: List[str] = []

    def upsert_boundary_guard_trma(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsTransactionManagerBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in transaction_manager."""
        prm_trma_bounda_rec = PermissionsTransactionManagerBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_trma_stage=stage,
            grant_count_trma=float(value),
        )
        self._prm_trma_bounda_registry[rec_id] = prm_trma_bounda_rec
        self._prm_trma_bounda_audit.append(f"PRM:trma:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_trma_bounda_rec

    def entropy_boundary_guard_buckets(self, prm_trma_bounda_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for BoundaryGuard."""
        if not prm_trma_bounda_points:
            return {"entity": "BoundaryGuard", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        prm_trma_bounda_lo, prm_trma_bounda_hi = min(prm_trma_bounda_points), max(prm_trma_bounda_points)
        prm_trma_bounda_span = (prm_trma_bounda_hi - prm_trma_bounda_lo) or 1.0
        prm_trma_bounda_hist = [0] * bins
        for prm_trma_bounda_p in prm_trma_bounda_points:
            prm_trma_bounda_bi = min(bins - 1, int(((prm_trma_bounda_p - prm_trma_bounda_lo) / prm_trma_bounda_span) * bins))
            prm_trma_bounda_hist[prm_trma_bounda_bi] += 1
        prm_trma_bounda_tot = float(len(prm_trma_bounda_points))
        prm_trma_bounda_ent = -sum((c / prm_trma_bounda_tot) * math.log2(c / prm_trma_bounda_tot) for c in prm_trma_bounda_hist if c > 0)
        return {
            "entity": "BoundaryGuard",
            "bins": prm_trma_bounda_hist,
            "entropy": round(prm_trma_bounda_ent, 4),
        }

    def filter_boundary_guard_above_trma(self, min_grant_count: float = 20.0) -> List[PermissionsTransactionManagerBoundaryGuardRecord]:
        """Return BoundaryGuard records in transaction_manager where grant_count_trma >= threshold."""
        return [r for r in self._prm_trma_bounda_registry.values() if r.grant_count_trma >= min_grant_count]

    def export_boundary_guard_snapshot_trma(self) -> str:
        """Serialize BoundaryGuard transaction_manager registry state as JSON snapshot."""
        prm_trma_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_trma_stage,
                "grant_count": r.grant_count_trma,
                "score": r.compute_boundary_guard_score_trma(),
            }
            for r in self._prm_trma_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "transaction_manager", "entity": "BoundaryGuard", "rows": prm_trma_bounda_rows}, indent=2)

@dataclass
class PermissionsTransactionManagerPolicyTupleRecord:
    """Transaction & Rollback Manager record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_trma_stage: str = "REVOKED"
    deny_ratio_trma: float = 27.9
    prm_trma_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "trma", "policy_tuple"])
    prm_trma_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_trma(self, weight: float = 1.61) -> float:
        """Evaluate trma weighted deny_ratio score for PolicyTuple."""
        prm_trma_policy_raw = (self.deny_ratio_trma * weight) + 3.9
        prm_trma_policy_clamped = max(24.0, min(102.0, prm_trma_policy_raw))
        return round(prm_trma_policy_clamped, 4)

    def validate_policy_tuple_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple transaction_manager invariants and deny_ratio bounds [24.0, 102.0]."""
        prm_trma_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_trma_policy_issues.append("PRM-trma-04: missing policy_tuple_id")
        if self.deny_ratio_trma < 24.0 or self.deny_ratio_trma > 102.0:
            prm_trma_policy_issues.append(f"PRM-trma-04: deny_ratio={self.deny_ratio_trma} outside [24.0, 102.0]")
        if self.permissions_trma_stage not in PRM_TRANSACTION_MANAGER_STATES:
            prm_trma_policy_issues.append(f"PRM-trma-04: invalid stage {self.permissions_trma_stage}")
        return len(prm_trma_policy_issues) == 0, prm_trma_policy_issues


class PermissionsTransactionManagerPolicyTupleProcessor:
    """Transaction & Rollback Manager processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 102
    PRM_POLICY_TUPLE_FACTOR = 1.61

    def __init__(self):
        self._prm_trma_policy_registry: Dict[str, PermissionsTransactionManagerPolicyTupleRecord] = {}
        self._prm_trma_policy_audit: List[str] = []

    def upsert_policy_tuple_trma(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsTransactionManagerPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in transaction_manager."""
        prm_trma_policy_rec = PermissionsTransactionManagerPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_trma_stage=stage,
            deny_ratio_trma=float(value),
        )
        self._prm_trma_policy_registry[rec_id] = prm_trma_policy_rec
        self._prm_trma_policy_audit.append(f"PRM:trma:PolicyTuple:{rec_id}={value:.2f}")
        return prm_trma_policy_rec

    def evaluate_policy_tuple_cohort(self, prm_trma_policy_samples: List[float]) -> Dict[str, Any]:
        """Compute PolicyTuple cohort dispersion and z-score outlier count."""
        if not prm_trma_policy_samples:
            return {"entity": "PolicyTuple", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        prm_trma_policy_scaled = [round((v * self.PRM_POLICY_TUPLE_FACTOR) + 3.9, 4) for v in prm_trma_policy_samples]
        prm_trma_policy_n = len(prm_trma_policy_scaled)
        prm_trma_policy_mean = sum(prm_trma_policy_scaled) / float(prm_trma_policy_n)
        prm_trma_policy_var = sum((x - prm_trma_policy_mean) ** 2 for x in prm_trma_policy_scaled) / float(prm_trma_policy_n)
        prm_trma_policy_std = math.sqrt(prm_trma_policy_var) or 1e-6
        prm_trma_policy_outliers = sum(1 for x in prm_trma_policy_scaled if abs(x - prm_trma_policy_mean) > 2.0 * prm_trma_policy_std)
        return {
            "entity": "PolicyTuple",
            "metric": "deny_ratio",
            "count": prm_trma_policy_n,
            "mean": round(prm_trma_policy_mean, 4),
            "std_dev": round(prm_trma_policy_std, 4),
            "outliers": prm_trma_policy_outliers,
        }

    def filter_policy_tuple_above_trma(self, min_deny_ratio: float = 34.5) -> List[PermissionsTransactionManagerPolicyTupleRecord]:
        """Return PolicyTuple records in transaction_manager where deny_ratio_trma >= threshold."""
        return [r for r in self._prm_trma_policy_registry.values() if r.deny_ratio_trma >= min_deny_ratio]

    def export_policy_tuple_snapshot_trma(self) -> str:
        """Serialize PolicyTuple transaction_manager registry state as JSON snapshot."""
        prm_trma_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_trma_stage,
                "deny_ratio": r.deny_ratio_trma,
                "score": r.compute_policy_tuple_score_trma(),
            }
            for r in self._prm_trma_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "transaction_manager", "entity": "PolicyTuple", "rows": prm_trma_policy_rows}, indent=2)

@dataclass
class PermissionsTransactionManagerGrantOverrideRecord:
    """Transaction & Rollback Manager record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_trma_stage: str = "EVALUATED"
    eval_micros_trma: float = 12.2
    prm_trma_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "trma", "grant_override"])
    prm_trma_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_trma(self, weight: float = 1.78) -> float:
        """Evaluate trma weighted eval_micros score for GrantOverride."""
        prm_trma_grant__raw = (self.eval_micros_trma * weight) + 2.2
        prm_trma_grant__clamped = max(10.0, min(131.0, prm_trma_grant__raw))
        return round(prm_trma_grant__clamped, 4)

    def validate_grant_override_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride transaction_manager invariants and eval_micros bounds [10.0, 131.0]."""
        prm_trma_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_trma_grant__issues.append("PRM-trma-05: missing grant_override_id")
        if self.eval_micros_trma < 10.0 or self.eval_micros_trma > 131.0:
            prm_trma_grant__issues.append(f"PRM-trma-05: eval_micros={self.eval_micros_trma} outside [10.0, 131.0]")
        if self.permissions_trma_stage not in PRM_TRANSACTION_MANAGER_STATES:
            prm_trma_grant__issues.append(f"PRM-trma-05: invalid stage {self.permissions_trma_stage}")
        return len(prm_trma_grant__issues) == 0, prm_trma_grant__issues


class PermissionsTransactionManagerGrantOverrideProcessor:
    """Transaction & Rollback Manager processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 131
    PRM_GRANT_OVERRIDE_FACTOR = 1.78

    def __init__(self):
        self._prm_trma_grant__registry: Dict[str, PermissionsTransactionManagerGrantOverrideRecord] = {}
        self._prm_trma_grant__audit: List[str] = []

    def upsert_grant_override_trma(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsTransactionManagerGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in transaction_manager."""
        prm_trma_grant__rec = PermissionsTransactionManagerGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_trma_stage=stage,
            eval_micros_trma=float(value),
        )
        self._prm_trma_grant__registry[rec_id] = prm_trma_grant__rec
        self._prm_trma_grant__audit.append(f"PRM:trma:GrantOverride:{rec_id}={value:.2f}")
        return prm_trma_grant__rec

    def smooth_grant_override_series(self, prm_trma_grant__series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over GrantOverride eval_micros time series."""
        if not prm_trma_grant__series:
            return {"entity": "GrantOverride", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        prm_trma_grant__ema = prm_trma_grant__series[0] * self.PRM_GRANT_OVERRIDE_FACTOR
        prm_trma_grant__prev = prm_trma_grant__ema
        for prm_trma_grant__pt in prm_trma_grant__series[1:]:
            prm_trma_grant__prev = prm_trma_grant__ema
            prm_trma_grant__adj = (prm_trma_grant__pt * self.PRM_GRANT_OVERRIDE_FACTOR) + 2.2
            prm_trma_grant__ema = (alpha * prm_trma_grant__adj) + ((1.0 - alpha) * prm_trma_grant__ema)
        return {
            "entity": "GrantOverride",
            "metric": "eval_micros",
            "ema": round(prm_trma_grant__ema, 4),
            "slope": round(prm_trma_grant__ema - prm_trma_grant__prev, 4),
        }

    def filter_grant_override_above_trma(self, min_eval_micros: float = 24.0) -> List[PermissionsTransactionManagerGrantOverrideRecord]:
        """Return GrantOverride records in transaction_manager where eval_micros_trma >= threshold."""
        return [r for r in self._prm_trma_grant__registry.values() if r.eval_micros_trma >= min_eval_micros]

    def export_grant_override_snapshot_trma(self) -> str:
        """Serialize GrantOverride transaction_manager registry state as JSON snapshot."""
        prm_trma_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_trma_stage,
                "eval_micros": r.eval_micros_trma,
                "score": r.compute_grant_override_score_trma(),
            }
            for r in self._prm_trma_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "transaction_manager", "entity": "GrantOverride", "rows": prm_trma_grant__rows}, indent=2)

@dataclass
class PermissionsTransactionManagerDenyCacheRecord:
    """Transaction & Rollback Manager record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_trma_stage: str = "GRANTED"
    scope_depth_trma: float = 21.5
    prm_trma_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "trma", "deny_cache"])
    prm_trma_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_trma(self, weight: float = 1.1) -> float:
        """Evaluate trma weighted scope_depth score for DenyCache."""
        prm_trma_deny_c_raw = (self.scope_depth_trma * weight) + 0.5
        prm_trma_deny_c_clamped = max(21.0, min(160.0, prm_trma_deny_c_raw))
        return round(prm_trma_deny_c_clamped, 4)

    def validate_deny_cache_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache transaction_manager invariants and scope_depth bounds [21.0, 160.0]."""
        prm_trma_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_trma_deny_c_issues.append("PRM-trma-06: missing deny_cache_id")
        if self.scope_depth_trma < 21.0 or self.scope_depth_trma > 160.0:
            prm_trma_deny_c_issues.append(f"PRM-trma-06: scope_depth={self.scope_depth_trma} outside [21.0, 160.0]")
        if self.permissions_trma_stage not in PRM_TRANSACTION_MANAGER_STATES:
            prm_trma_deny_c_issues.append(f"PRM-trma-06: invalid stage {self.permissions_trma_stage}")
        return len(prm_trma_deny_c_issues) == 0, prm_trma_deny_c_issues


class PermissionsTransactionManagerDenyCacheProcessor:
    """Transaction & Rollback Manager processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 160
    PRM_DENY_CACHE_FACTOR = 1.1

    def __init__(self):
        self._prm_trma_deny_c_registry: Dict[str, PermissionsTransactionManagerDenyCacheRecord] = {}
        self._prm_trma_deny_c_audit: List[str] = []

    def upsert_deny_cache_trma(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsTransactionManagerDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in transaction_manager."""
        prm_trma_deny_c_rec = PermissionsTransactionManagerDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_trma_stage=stage,
            scope_depth_trma=float(value),
        )
        self._prm_trma_deny_c_registry[rec_id] = prm_trma_deny_c_rec
        self._prm_trma_deny_c_audit.append(f"PRM:trma:DenyCache:{rec_id}={value:.2f}")
        return prm_trma_deny_c_rec

    def quantiles_deny_cache_band(self, prm_trma_deny_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DenyCache scope_depth."""
        if not prm_trma_deny_c_values:
            return {"entity": "DenyCache", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_trma_deny_c_sorted = sorted(round(v * self.PRM_DENY_CACHE_FACTOR + 0.5, 4) for v in prm_trma_deny_c_values)
        prm_trma_deny_c_k = len(prm_trma_deny_c_sorted) - 1
        prm_trma_deny_c_p25 = prm_trma_deny_c_sorted[int(0.25 * prm_trma_deny_c_k)]
        prm_trma_deny_c_p50 = prm_trma_deny_c_sorted[int(0.50 * prm_trma_deny_c_k)]
        prm_trma_deny_c_p90 = prm_trma_deny_c_sorted[int(0.90 * prm_trma_deny_c_k)]
        return {
            "entity": "DenyCache",
            "metric": "scope_depth",
            "p25": prm_trma_deny_c_p25,
            "p50": prm_trma_deny_c_p50,
            "p90": prm_trma_deny_c_p90,
        }

    def filter_deny_cache_above_trma(self, min_scope_depth: float = 38.5) -> List[PermissionsTransactionManagerDenyCacheRecord]:
        """Return DenyCache records in transaction_manager where scope_depth_trma >= threshold."""
        return [r for r in self._prm_trma_deny_c_registry.values() if r.scope_depth_trma >= min_scope_depth]

    def export_deny_cache_snapshot_trma(self) -> str:
        """Serialize DenyCache transaction_manager registry state as JSON snapshot."""
        prm_trma_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_trma_stage,
                "scope_depth": r.scope_depth_trma,
                "score": r.compute_deny_cache_score_trma(),
            }
            for r in self._prm_trma_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "transaction_manager", "entity": "DenyCache", "rows": prm_trma_deny_c_rows}, indent=2)
