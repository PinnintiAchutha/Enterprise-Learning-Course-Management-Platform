"""Enterprise LMS Permissions: Cryptographic Audit Recorder.

Domain Code: PRM | Module: permissions.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_AUDIT_RECORDER_VERSION = "2.6.7"
PRM_AUDIT_RECORDER_SEED = 307
PRM_AUDIT_RECORDER_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_AUDIT_RECORDER_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsAuditRecorderDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.32
    scope_depth: float = 1.35
    grant_count: float = 47.0
    deny_ratio: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_audit_recorder_307"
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

class PermissionsAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Permissions (PRM)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"prm_audit_recorder_307_genesis").hexdigest()
        self._permissions_blocks: List[Dict[str, Any]] = []

    def append_scope_matrix_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable ScopeMatrix audit block linked to previous SHA-256 digest."""
        prev = self._permissions_blocks[-1]["block_hash"] if self._permissions_blocks else self._genesis
        seq = len(self._permissions_blocks) + 1
        body = {
            "seq": seq,
            "domain": "permissions",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._permissions_blocks.append(body)
        return body

    def verify_role_binding_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full RoleBinding ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._permissions_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class PermissionsAuditRecorderScopeMatrixRecord:
    """Cryptographic Audit Recorder record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_aure_stage: str = "EVALUATED"
    eval_micros_aure: float = 10.8
    prm_aure_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "aure", "scope_matrix"])
    prm_aure_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_aure(self, weight: float = 1.52) -> float:
        """Evaluate aure weighted eval_micros score for ScopeMatrix."""
        prm_aure_scope__raw = (self.eval_micros_aure * weight) + 2.8
        prm_aure_scope__clamped = max(8.0, min(57.0, prm_aure_scope__raw))
        return round(prm_aure_scope__clamped, 4)

    def validate_scope_matrix_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix audit_recorder invariants and eval_micros bounds [8.0, 57.0]."""
        prm_aure_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_aure_scope__issues.append("PRM-aure-01: missing scope_matrix_id")
        if self.eval_micros_aure < 8.0 or self.eval_micros_aure > 57.0:
            prm_aure_scope__issues.append(f"PRM-aure-01: eval_micros={self.eval_micros_aure} outside [8.0, 57.0]")
        if self.permissions_aure_stage not in PRM_AUDIT_RECORDER_STATES:
            prm_aure_scope__issues.append(f"PRM-aure-01: invalid stage {self.permissions_aure_stage}")
        return len(prm_aure_scope__issues) == 0, prm_aure_scope__issues


class PermissionsAuditRecorderScopeMatrixProcessor:
    """Cryptographic Audit Recorder processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 57
    PRM_SCOPE_MATRIX_FACTOR = 1.52

    def __init__(self):
        self._prm_aure_scope__registry: Dict[str, PermissionsAuditRecorderScopeMatrixRecord] = {}
        self._prm_aure_scope__audit: List[str] = []

    def upsert_scope_matrix_aure(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsAuditRecorderScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in audit_recorder."""
        prm_aure_scope__rec = PermissionsAuditRecorderScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_aure_stage=stage,
            eval_micros_aure=float(value),
        )
        self._prm_aure_scope__registry[rec_id] = prm_aure_scope__rec
        self._prm_aure_scope__audit.append(f"PRM:aure:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_aure_scope__rec

    def audit_scope_matrix_drift(self, prm_aure_scope__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScopeMatrix threshold drift and integrity digest."""
        prm_aure_scope__breaches = [x for x in prm_aure_scope__obs if x < 8.0 or x > 57.0]
        prm_aure_scope__digest_src = f"PRM:aure:ScopeMatrix:{len(prm_aure_scope__obs)}:{len(prm_aure_scope__breaches)}"
        prm_aure_scope__digest = hashlib.sha256(prm_aure_scope__digest_src.encode("utf-8")).hexdigest()[:16]
        prm_aure_scope__ratio = round(len(prm_aure_scope__breaches) / float(len(prm_aure_scope__obs)), 4) if prm_aure_scope__obs else 0.0
        return {
            "entity": "ScopeMatrix",
            "total": len(prm_aure_scope__obs),
            "breaches": len(prm_aure_scope__breaches),
            "breach_ratio": prm_aure_scope__ratio,
            "digest": prm_aure_scope__digest,
        }

    def filter_scope_matrix_above_aure(self, min_eval_micros: float = 8.0) -> List[PermissionsAuditRecorderScopeMatrixRecord]:
        """Return ScopeMatrix records in audit_recorder where eval_micros_aure >= threshold."""
        return [r for r in self._prm_aure_scope__registry.values() if r.eval_micros_aure >= min_eval_micros]

    def export_scope_matrix_snapshot_aure(self) -> str:
        """Serialize ScopeMatrix audit_recorder registry state as JSON snapshot."""
        prm_aure_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_aure_stage,
                "eval_micros": r.eval_micros_aure,
                "score": r.compute_scope_matrix_score_aure(),
            }
            for r in self._prm_aure_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "audit_recorder", "entity": "ScopeMatrix", "rows": prm_aure_scope__rows}, indent=2)

@dataclass
class PermissionsAuditRecorderRoleBindingRecord:
    """Cryptographic Audit Recorder record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_aure_stage: str = "GRANTED"
    scope_depth_aure: float = 19.6
    prm_aure_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "aure", "role_binding"])
    prm_aure_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_aure(self, weight: float = 1.69) -> float:
        """Evaluate aure weighted scope_depth score for RoleBinding."""
        prm_aure_role_b_raw = (self.scope_depth_aure * weight) + 0.6
        prm_aure_role_b_clamped = max(19.0, min(86.0, prm_aure_role_b_raw))
        return round(prm_aure_role_b_clamped, 4)

    def validate_role_binding_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding audit_recorder invariants and scope_depth bounds [19.0, 86.0]."""
        prm_aure_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_aure_role_b_issues.append("PRM-aure-02: missing role_binding_id")
        if self.scope_depth_aure < 19.0 or self.scope_depth_aure > 86.0:
            prm_aure_role_b_issues.append(f"PRM-aure-02: scope_depth={self.scope_depth_aure} outside [19.0, 86.0]")
        if self.permissions_aure_stage not in PRM_AUDIT_RECORDER_STATES:
            prm_aure_role_b_issues.append(f"PRM-aure-02: invalid stage {self.permissions_aure_stage}")
        return len(prm_aure_role_b_issues) == 0, prm_aure_role_b_issues


class PermissionsAuditRecorderRoleBindingProcessor:
    """Cryptographic Audit Recorder processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 86
    PRM_ROLE_BINDING_FACTOR = 1.69

    def __init__(self):
        self._prm_aure_role_b_registry: Dict[str, PermissionsAuditRecorderRoleBindingRecord] = {}
        self._prm_aure_role_b_audit: List[str] = []

    def upsert_role_binding_aure(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsAuditRecorderRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in audit_recorder."""
        prm_aure_role_b_rec = PermissionsAuditRecorderRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_aure_stage=stage,
            scope_depth_aure=float(value),
        )
        self._prm_aure_role_b_registry[rec_id] = prm_aure_role_b_rec
        self._prm_aure_role_b_audit.append(f"PRM:aure:RoleBinding:{rec_id}={value:.2f}")
        return prm_aure_role_b_rec

    def entropy_role_binding_buckets(self, prm_aure_role_b_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoleBinding."""
        if not prm_aure_role_b_points:
            return {"entity": "RoleBinding", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        prm_aure_role_b_lo, prm_aure_role_b_hi = min(prm_aure_role_b_points), max(prm_aure_role_b_points)
        prm_aure_role_b_span = (prm_aure_role_b_hi - prm_aure_role_b_lo) or 1.0
        prm_aure_role_b_hist = [0] * bins
        for prm_aure_role_b_p in prm_aure_role_b_points:
            prm_aure_role_b_bi = min(bins - 1, int(((prm_aure_role_b_p - prm_aure_role_b_lo) / prm_aure_role_b_span) * bins))
            prm_aure_role_b_hist[prm_aure_role_b_bi] += 1
        prm_aure_role_b_tot = float(len(prm_aure_role_b_points))
        prm_aure_role_b_ent = -sum((c / prm_aure_role_b_tot) * math.log2(c / prm_aure_role_b_tot) for c in prm_aure_role_b_hist if c > 0)
        return {
            "entity": "RoleBinding",
            "bins": prm_aure_role_b_hist,
            "entropy": round(prm_aure_role_b_ent, 4),
        }

    def filter_role_binding_above_aure(self, min_scope_depth: float = 22.5) -> List[PermissionsAuditRecorderRoleBindingRecord]:
        """Return RoleBinding records in audit_recorder where scope_depth_aure >= threshold."""
        return [r for r in self._prm_aure_role_b_registry.values() if r.scope_depth_aure >= min_scope_depth]

    def export_role_binding_snapshot_aure(self) -> str:
        """Serialize RoleBinding audit_recorder registry state as JSON snapshot."""
        prm_aure_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_aure_stage,
                "scope_depth": r.scope_depth_aure,
                "score": r.compute_role_binding_score_aure(),
            }
            for r in self._prm_aure_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "audit_recorder", "entity": "RoleBinding", "rows": prm_aure_role_b_rows}, indent=2)

@dataclass
class PermissionsAuditRecorderBoundaryGuardRecord:
    """Cryptographic Audit Recorder record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_aure_stage: str = "RESTRICTED"
    grant_count_aure: float = 8.1
    prm_aure_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "aure", "boundary_guard"])
    prm_aure_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_aure(self, weight: float = 1.01) -> float:
        """Evaluate aure weighted grant_count score for BoundaryGuard."""
        prm_aure_bounda_raw = (self.grant_count_aure * weight) + 3.1
        prm_aure_bounda_clamped = max(5.0, min(115.0, prm_aure_bounda_raw))
        return round(prm_aure_bounda_clamped, 4)

    def validate_boundary_guard_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard audit_recorder invariants and grant_count bounds [5.0, 115.0]."""
        prm_aure_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_aure_bounda_issues.append("PRM-aure-03: missing boundary_guard_id")
        if self.grant_count_aure < 5.0 or self.grant_count_aure > 115.0:
            prm_aure_bounda_issues.append(f"PRM-aure-03: grant_count={self.grant_count_aure} outside [5.0, 115.0]")
        if self.permissions_aure_stage not in PRM_AUDIT_RECORDER_STATES:
            prm_aure_bounda_issues.append(f"PRM-aure-03: invalid stage {self.permissions_aure_stage}")
        return len(prm_aure_bounda_issues) == 0, prm_aure_bounda_issues


class PermissionsAuditRecorderBoundaryGuardProcessor:
    """Cryptographic Audit Recorder processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 115
    PRM_BOUNDARY_GUARD_FACTOR = 1.01

    def __init__(self):
        self._prm_aure_bounda_registry: Dict[str, PermissionsAuditRecorderBoundaryGuardRecord] = {}
        self._prm_aure_bounda_audit: List[str] = []

    def upsert_boundary_guard_aure(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsAuditRecorderBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in audit_recorder."""
        prm_aure_bounda_rec = PermissionsAuditRecorderBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_aure_stage=stage,
            grant_count_aure=float(value),
        )
        self._prm_aure_bounda_registry[rec_id] = prm_aure_bounda_rec
        self._prm_aure_bounda_audit.append(f"PRM:aure:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_aure_bounda_rec

    def evaluate_boundary_guard_cohort(self, prm_aure_bounda_samples: List[float]) -> Dict[str, Any]:
        """Compute BoundaryGuard cohort dispersion and z-score outlier count."""
        if not prm_aure_bounda_samples:
            return {"entity": "BoundaryGuard", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        prm_aure_bounda_scaled = [round((v * self.PRM_BOUNDARY_GUARD_FACTOR) + 3.1, 4) for v in prm_aure_bounda_samples]
        prm_aure_bounda_n = len(prm_aure_bounda_scaled)
        prm_aure_bounda_mean = sum(prm_aure_bounda_scaled) / float(prm_aure_bounda_n)
        prm_aure_bounda_var = sum((x - prm_aure_bounda_mean) ** 2 for x in prm_aure_bounda_scaled) / float(prm_aure_bounda_n)
        prm_aure_bounda_std = math.sqrt(prm_aure_bounda_var) or 1e-6
        prm_aure_bounda_outliers = sum(1 for x in prm_aure_bounda_scaled if abs(x - prm_aure_bounda_mean) > 2.0 * prm_aure_bounda_std)
        return {
            "entity": "BoundaryGuard",
            "metric": "grant_count",
            "count": prm_aure_bounda_n,
            "mean": round(prm_aure_bounda_mean, 4),
            "std_dev": round(prm_aure_bounda_std, 4),
            "outliers": prm_aure_bounda_outliers,
        }

    def filter_boundary_guard_above_aure(self, min_grant_count: float = 12.0) -> List[PermissionsAuditRecorderBoundaryGuardRecord]:
        """Return BoundaryGuard records in audit_recorder where grant_count_aure >= threshold."""
        return [r for r in self._prm_aure_bounda_registry.values() if r.grant_count_aure >= min_grant_count]

    def export_boundary_guard_snapshot_aure(self) -> str:
        """Serialize BoundaryGuard audit_recorder registry state as JSON snapshot."""
        prm_aure_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_aure_stage,
                "grant_count": r.grant_count_aure,
                "score": r.compute_boundary_guard_score_aure(),
            }
            for r in self._prm_aure_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "audit_recorder", "entity": "BoundaryGuard", "rows": prm_aure_bounda_rows}, indent=2)

@dataclass
class PermissionsAuditRecorderPolicyTupleRecord:
    """Cryptographic Audit Recorder record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_aure_stage: str = "REVOKED"
    deny_ratio_aure: float = 16.9
    prm_aure_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "aure", "policy_tuple"])
    prm_aure_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_aure(self, weight: float = 1.18) -> float:
        """Evaluate aure weighted deny_ratio score for PolicyTuple."""
        prm_aure_policy_raw = (self.deny_ratio_aure * weight) + 0.9
        prm_aure_policy_clamped = max(16.0, min(144.0, prm_aure_policy_raw))
        return round(prm_aure_policy_clamped, 4)

    def validate_policy_tuple_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple audit_recorder invariants and deny_ratio bounds [16.0, 144.0]."""
        prm_aure_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_aure_policy_issues.append("PRM-aure-04: missing policy_tuple_id")
        if self.deny_ratio_aure < 16.0 or self.deny_ratio_aure > 144.0:
            prm_aure_policy_issues.append(f"PRM-aure-04: deny_ratio={self.deny_ratio_aure} outside [16.0, 144.0]")
        if self.permissions_aure_stage not in PRM_AUDIT_RECORDER_STATES:
            prm_aure_policy_issues.append(f"PRM-aure-04: invalid stage {self.permissions_aure_stage}")
        return len(prm_aure_policy_issues) == 0, prm_aure_policy_issues


class PermissionsAuditRecorderPolicyTupleProcessor:
    """Cryptographic Audit Recorder processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 144
    PRM_POLICY_TUPLE_FACTOR = 1.18

    def __init__(self):
        self._prm_aure_policy_registry: Dict[str, PermissionsAuditRecorderPolicyTupleRecord] = {}
        self._prm_aure_policy_audit: List[str] = []

    def upsert_policy_tuple_aure(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsAuditRecorderPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in audit_recorder."""
        prm_aure_policy_rec = PermissionsAuditRecorderPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_aure_stage=stage,
            deny_ratio_aure=float(value),
        )
        self._prm_aure_policy_registry[rec_id] = prm_aure_policy_rec
        self._prm_aure_policy_audit.append(f"PRM:aure:PolicyTuple:{rec_id}={value:.2f}")
        return prm_aure_policy_rec

    def smooth_policy_tuple_series(self, prm_aure_policy_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over PolicyTuple deny_ratio time series."""
        if not prm_aure_policy_series:
            return {"entity": "PolicyTuple", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        prm_aure_policy_ema = prm_aure_policy_series[0] * self.PRM_POLICY_TUPLE_FACTOR
        prm_aure_policy_prev = prm_aure_policy_ema
        for prm_aure_policy_pt in prm_aure_policy_series[1:]:
            prm_aure_policy_prev = prm_aure_policy_ema
            prm_aure_policy_adj = (prm_aure_policy_pt * self.PRM_POLICY_TUPLE_FACTOR) + 0.9
            prm_aure_policy_ema = (alpha * prm_aure_policy_adj) + ((1.0 - alpha) * prm_aure_policy_ema)
        return {
            "entity": "PolicyTuple",
            "metric": "deny_ratio",
            "ema": round(prm_aure_policy_ema, 4),
            "slope": round(prm_aure_policy_ema - prm_aure_policy_prev, 4),
        }

    def filter_policy_tuple_above_aure(self, min_deny_ratio: float = 26.5) -> List[PermissionsAuditRecorderPolicyTupleRecord]:
        """Return PolicyTuple records in audit_recorder where deny_ratio_aure >= threshold."""
        return [r for r in self._prm_aure_policy_registry.values() if r.deny_ratio_aure >= min_deny_ratio]

    def export_policy_tuple_snapshot_aure(self) -> str:
        """Serialize PolicyTuple audit_recorder registry state as JSON snapshot."""
        prm_aure_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_aure_stage,
                "deny_ratio": r.deny_ratio_aure,
                "score": r.compute_policy_tuple_score_aure(),
            }
            for r in self._prm_aure_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "audit_recorder", "entity": "PolicyTuple", "rows": prm_aure_policy_rows}, indent=2)

@dataclass
class PermissionsAuditRecorderGrantOverrideRecord:
    """Cryptographic Audit Recorder record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_aure_stage: str = "EVALUATED"
    eval_micros_aure: float = 5.4
    prm_aure_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "aure", "grant_override"])
    prm_aure_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_aure(self, weight: float = 1.35) -> float:
        """Evaluate aure weighted eval_micros score for GrantOverride."""
        prm_aure_grant__raw = (self.eval_micros_aure * weight) + 3.4
        prm_aure_grant__clamped = max(2.0, min(173.0, prm_aure_grant__raw))
        return round(prm_aure_grant__clamped, 4)

    def validate_grant_override_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride audit_recorder invariants and eval_micros bounds [2.0, 173.0]."""
        prm_aure_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_aure_grant__issues.append("PRM-aure-05: missing grant_override_id")
        if self.eval_micros_aure < 2.0 or self.eval_micros_aure > 173.0:
            prm_aure_grant__issues.append(f"PRM-aure-05: eval_micros={self.eval_micros_aure} outside [2.0, 173.0]")
        if self.permissions_aure_stage not in PRM_AUDIT_RECORDER_STATES:
            prm_aure_grant__issues.append(f"PRM-aure-05: invalid stage {self.permissions_aure_stage}")
        return len(prm_aure_grant__issues) == 0, prm_aure_grant__issues


class PermissionsAuditRecorderGrantOverrideProcessor:
    """Cryptographic Audit Recorder processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 173
    PRM_GRANT_OVERRIDE_FACTOR = 1.35

    def __init__(self):
        self._prm_aure_grant__registry: Dict[str, PermissionsAuditRecorderGrantOverrideRecord] = {}
        self._prm_aure_grant__audit: List[str] = []

    def upsert_grant_override_aure(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsAuditRecorderGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in audit_recorder."""
        prm_aure_grant__rec = PermissionsAuditRecorderGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_aure_stage=stage,
            eval_micros_aure=float(value),
        )
        self._prm_aure_grant__registry[rec_id] = prm_aure_grant__rec
        self._prm_aure_grant__audit.append(f"PRM:aure:GrantOverride:{rec_id}={value:.2f}")
        return prm_aure_grant__rec

    def quantiles_grant_override_band(self, prm_aure_grant__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GrantOverride eval_micros."""
        if not prm_aure_grant__values:
            return {"entity": "GrantOverride", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_aure_grant__sorted = sorted(round(v * self.PRM_GRANT_OVERRIDE_FACTOR + 3.4, 4) for v in prm_aure_grant__values)
        prm_aure_grant__k = len(prm_aure_grant__sorted) - 1
        prm_aure_grant__p25 = prm_aure_grant__sorted[int(0.25 * prm_aure_grant__k)]
        prm_aure_grant__p50 = prm_aure_grant__sorted[int(0.50 * prm_aure_grant__k)]
        prm_aure_grant__p90 = prm_aure_grant__sorted[int(0.90 * prm_aure_grant__k)]
        return {
            "entity": "GrantOverride",
            "metric": "eval_micros",
            "p25": prm_aure_grant__p25,
            "p50": prm_aure_grant__p50,
            "p90": prm_aure_grant__p90,
        }

    def filter_grant_override_above_aure(self, min_eval_micros: float = 16.0) -> List[PermissionsAuditRecorderGrantOverrideRecord]:
        """Return GrantOverride records in audit_recorder where eval_micros_aure >= threshold."""
        return [r for r in self._prm_aure_grant__registry.values() if r.eval_micros_aure >= min_eval_micros]

    def export_grant_override_snapshot_aure(self) -> str:
        """Serialize GrantOverride audit_recorder registry state as JSON snapshot."""
        prm_aure_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_aure_stage,
                "eval_micros": r.eval_micros_aure,
                "score": r.compute_grant_override_score_aure(),
            }
            for r in self._prm_aure_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "audit_recorder", "entity": "GrantOverride", "rows": prm_aure_grant__rows}, indent=2)

@dataclass
class PermissionsAuditRecorderDenyCacheRecord:
    """Cryptographic Audit Recorder record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_aure_stage: str = "GRANTED"
    scope_depth_aure: float = 14.2
    prm_aure_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "aure", "deny_cache"])
    prm_aure_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_aure(self, weight: float = 1.52) -> float:
        """Evaluate aure weighted scope_depth score for DenyCache."""
        prm_aure_deny_c_raw = (self.scope_depth_aure * weight) + 1.2
        prm_aure_deny_c_clamped = max(13.0, min(52.0, prm_aure_deny_c_raw))
        return round(prm_aure_deny_c_clamped, 4)

    def validate_deny_cache_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache audit_recorder invariants and scope_depth bounds [13.0, 52.0]."""
        prm_aure_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_aure_deny_c_issues.append("PRM-aure-06: missing deny_cache_id")
        if self.scope_depth_aure < 13.0 or self.scope_depth_aure > 52.0:
            prm_aure_deny_c_issues.append(f"PRM-aure-06: scope_depth={self.scope_depth_aure} outside [13.0, 52.0]")
        if self.permissions_aure_stage not in PRM_AUDIT_RECORDER_STATES:
            prm_aure_deny_c_issues.append(f"PRM-aure-06: invalid stage {self.permissions_aure_stage}")
        return len(prm_aure_deny_c_issues) == 0, prm_aure_deny_c_issues


class PermissionsAuditRecorderDenyCacheProcessor:
    """Cryptographic Audit Recorder processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 52
    PRM_DENY_CACHE_FACTOR = 1.52

    def __init__(self):
        self._prm_aure_deny_c_registry: Dict[str, PermissionsAuditRecorderDenyCacheRecord] = {}
        self._prm_aure_deny_c_audit: List[str] = []

    def upsert_deny_cache_aure(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsAuditRecorderDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in audit_recorder."""
        prm_aure_deny_c_rec = PermissionsAuditRecorderDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_aure_stage=stage,
            scope_depth_aure=float(value),
        )
        self._prm_aure_deny_c_registry[rec_id] = prm_aure_deny_c_rec
        self._prm_aure_deny_c_audit.append(f"PRM:aure:DenyCache:{rec_id}={value:.2f}")
        return prm_aure_deny_c_rec

    def audit_deny_cache_drift(self, prm_aure_deny_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DenyCache threshold drift and integrity digest."""
        prm_aure_deny_c_breaches = [x for x in prm_aure_deny_c_obs if x < 13.0 or x > 52.0]
        prm_aure_deny_c_digest_src = f"PRM:aure:DenyCache:{len(prm_aure_deny_c_obs)}:{len(prm_aure_deny_c_breaches)}"
        prm_aure_deny_c_digest = hashlib.sha256(prm_aure_deny_c_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_aure_deny_c_ratio = round(len(prm_aure_deny_c_breaches) / float(len(prm_aure_deny_c_obs)), 4) if prm_aure_deny_c_obs else 0.0
        return {
            "entity": "DenyCache",
            "total": len(prm_aure_deny_c_obs),
            "breaches": len(prm_aure_deny_c_breaches),
            "breach_ratio": prm_aure_deny_c_ratio,
            "digest": prm_aure_deny_c_digest,
        }

    def filter_deny_cache_above_aure(self, min_scope_depth: float = 30.5) -> List[PermissionsAuditRecorderDenyCacheRecord]:
        """Return DenyCache records in audit_recorder where scope_depth_aure >= threshold."""
        return [r for r in self._prm_aure_deny_c_registry.values() if r.scope_depth_aure >= min_scope_depth]

    def export_deny_cache_snapshot_aure(self) -> str:
        """Serialize DenyCache audit_recorder registry state as JSON snapshot."""
        prm_aure_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_aure_stage,
                "scope_depth": r.scope_depth_aure,
                "score": r.compute_deny_cache_score_aure(),
            }
            for r in self._prm_aure_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "audit_recorder", "entity": "DenyCache", "rows": prm_aure_deny_c_rows}, indent=2)
