"""Enterprise LMS Permissions: Domain Event Bus Subscriber.

Domain Code: PRM | Module: permissions.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for ScopeMatrix, RoleBinding, and BoundaryGuard.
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

PRM_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.2"
PRM_EVENT_BUS_SUBSCRIBER_SEED = 272
PRM_EVENT_BUS_SUBSCRIBER_STATES = ('EVALUATED', 'GRANTED', 'RESTRICTED', 'REVOKED')
PRM_EVENT_BUS_SUBSCRIBER_METRICS = ('eval_micros', 'scope_depth', 'grant_count', 'deny_ratio')


@dataclass
class PermissionsEventBusSubscriberDescriptor:
    """Typed descriptor for Permissions ScopeMatrix (PRM)."""
    permissions_uid: str = field(default_factory=lambda: f"PRM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ScopeMatrix"
    lifecycle_state: str = "EVALUATED"
    eval_micros: float = 0.47
    scope_depth: float = 1.1
    grant_count: float = 12.0
    deny_ratio: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["permissions", "prm", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_prm(self) -> str:
        """Generate deterministic SHA-256 signature for ScopeMatrix."""
        raw_str = f"{self.permissions_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.eval_micros:.4f}|prm_event_bus_subscriber_272"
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

class PermissionsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Permissions (PRM)."""

    def __init__(self, capacity: int = 372):
        self.capacity = capacity
        self._permissions_event_bus_subscriber_items: Dict[str, PermissionsEventBusSubscriberDescriptor] = {}
        self._permissions_event_bus_subscriber_events: List[str] = []

    def register_scope_matrix_prm(self, item: PermissionsEventBusSubscriberDescriptor) -> PermissionsEventBusSubscriberDescriptor:
        """Register ScopeMatrix descriptor inside Permissions event_bus_subscriber."""
        uid = item.permissions_uid
        self._permissions_event_bus_subscriber_items[uid] = item
        self._permissions_event_bus_subscriber_events.append(f"PRM:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_role_binding_prm(self) -> Dict[str, Any]:
        """Summarize eval_micros and scope_depth across registered RoleBinding records."""
        items = list(self._permissions_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "permissions", "archetype": "event_bus_subscriber", "count": 0, "eval_micros_avg": 0.0}
        avg_m0 = sum(getattr(it, "eval_micros", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "scope_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "permissions",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "eval_micros_avg": round(avg_m0, 4),
            "scope_depth_avg": round(avg_m1, 4),
        }

@dataclass
class PermissionsEventBusSubscriberScopeMatrixRecord:
    """Domain Event Bus Subscriber record for ScopeMatrix in Permissions (PRM)."""
    scope_matrix_id: str
    permissions_evbusu_stage: str = "EVALUATED"
    eval_micros_evbusu: float = 24.7
    prm_evbusu_scope__tags: List[str] = field(default_factory=lambda: ["PRM", "evbusu", "scope_matrix"])
    prm_evbusu_scope__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_scope_matrix_score_evbusu(self, weight: float = 1.17) -> float:
        """Evaluate evbusu weighted eval_micros score for ScopeMatrix."""
        prm_evbusu_scope__raw = (self.eval_micros_evbusu * weight) + 1.7
        prm_evbusu_scope__clamped = max(23.0, min(172.0, prm_evbusu_scope__raw))
        return round(prm_evbusu_scope__clamped, 4)

    def validate_scope_matrix_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ScopeMatrix event_bus_subscriber invariants and eval_micros bounds [23.0, 172.0]."""
        prm_evbusu_scope__issues: List[str] = []
        if not self.scope_matrix_id:
            prm_evbusu_scope__issues.append("PRM-evbusu-01: missing scope_matrix_id")
        if self.eval_micros_evbusu < 23.0 or self.eval_micros_evbusu > 172.0:
            prm_evbusu_scope__issues.append(f"PRM-evbusu-01: eval_micros={self.eval_micros_evbusu} outside [23.0, 172.0]")
        if self.permissions_evbusu_stage not in PRM_EVENT_BUS_SUBSCRIBER_STATES:
            prm_evbusu_scope__issues.append(f"PRM-evbusu-01: invalid stage {self.permissions_evbusu_stage}")
        return len(prm_evbusu_scope__issues) == 0, prm_evbusu_scope__issues


class PermissionsEventBusSubscriberScopeMatrixProcessor:
    """Domain Event Bus Subscriber processor for ScopeMatrix within Permissions (PRM)."""

    PRM_SCOPE_MATRIX_LIMIT = 172
    PRM_SCOPE_MATRIX_FACTOR = 1.17

    def __init__(self):
        self._prm_evbusu_scope__registry: Dict[str, PermissionsEventBusSubscriberScopeMatrixRecord] = {}
        self._prm_evbusu_scope__audit: List[str] = []

    def upsert_scope_matrix_evbusu(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsEventBusSubscriberScopeMatrixRecord:
        """Create or update ScopeMatrix record with eval_micros in event_bus_subscriber."""
        prm_evbusu_scope__rec = PermissionsEventBusSubscriberScopeMatrixRecord(
            scope_matrix_id=rec_id,
            permissions_evbusu_stage=stage,
            eval_micros_evbusu=float(value),
        )
        self._prm_evbusu_scope__registry[rec_id] = prm_evbusu_scope__rec
        self._prm_evbusu_scope__audit.append(f"PRM:evbusu:ScopeMatrix:{rec_id}={value:.2f}")
        return prm_evbusu_scope__rec

    def audit_scope_matrix_drift(self, prm_evbusu_scope__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScopeMatrix threshold drift and integrity digest."""
        prm_evbusu_scope__breaches = [x for x in prm_evbusu_scope__obs if x < 23.0 or x > 172.0]
        prm_evbusu_scope__digest_src = f"PRM:evbusu:ScopeMatrix:{len(prm_evbusu_scope__obs)}:{len(prm_evbusu_scope__breaches)}"
        prm_evbusu_scope__digest = hashlib.sha256(prm_evbusu_scope__digest_src.encode("utf-8")).hexdigest()[:16]
        prm_evbusu_scope__ratio = round(len(prm_evbusu_scope__breaches) / float(len(prm_evbusu_scope__obs)), 4) if prm_evbusu_scope__obs else 0.0
        return {
            "entity": "ScopeMatrix",
            "total": len(prm_evbusu_scope__obs),
            "breaches": len(prm_evbusu_scope__breaches),
            "breach_ratio": prm_evbusu_scope__ratio,
            "digest": prm_evbusu_scope__digest,
        }

    def filter_scope_matrix_above_evbusu(self, min_eval_micros: float = 23.0) -> List[PermissionsEventBusSubscriberScopeMatrixRecord]:
        """Return ScopeMatrix records in event_bus_subscriber where eval_micros_evbusu >= threshold."""
        return [r for r in self._prm_evbusu_scope__registry.values() if r.eval_micros_evbusu >= min_eval_micros]

    def export_scope_matrix_snapshot_evbusu(self) -> str:
        """Serialize ScopeMatrix event_bus_subscriber registry state as JSON snapshot."""
        prm_evbusu_scope__rows = [
            {
                "id": r.scope_matrix_id,
                "stage": r.permissions_evbusu_stage,
                "eval_micros": r.eval_micros_evbusu,
                "score": r.compute_scope_matrix_score_evbusu(),
            }
            for r in self._prm_evbusu_scope__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "event_bus_subscriber", "entity": "ScopeMatrix", "rows": prm_evbusu_scope__rows}, indent=2)

@dataclass
class PermissionsEventBusSubscriberRoleBindingRecord:
    """Domain Event Bus Subscriber record for RoleBinding in Permissions (PRM)."""
    role_binding_id: str
    permissions_evbusu_stage: str = "GRANTED"
    scope_depth_evbusu: float = 9.7
    prm_evbusu_role_b_tags: List[str] = field(default_factory=lambda: ["PRM", "evbusu", "role_binding"])
    prm_evbusu_role_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_role_binding_score_evbusu(self, weight: float = 1.34) -> float:
        """Evaluate evbusu weighted scope_depth score for RoleBinding."""
        prm_evbusu_role_b_raw = (self.scope_depth_evbusu * weight) + 0.7
        prm_evbusu_role_b_clamped = max(9.0, min(51.0, prm_evbusu_role_b_raw))
        return round(prm_evbusu_role_b_clamped, 4)

    def validate_role_binding_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RoleBinding event_bus_subscriber invariants and scope_depth bounds [9.0, 51.0]."""
        prm_evbusu_role_b_issues: List[str] = []
        if not self.role_binding_id:
            prm_evbusu_role_b_issues.append("PRM-evbusu-02: missing role_binding_id")
        if self.scope_depth_evbusu < 9.0 or self.scope_depth_evbusu > 51.0:
            prm_evbusu_role_b_issues.append(f"PRM-evbusu-02: scope_depth={self.scope_depth_evbusu} outside [9.0, 51.0]")
        if self.permissions_evbusu_stage not in PRM_EVENT_BUS_SUBSCRIBER_STATES:
            prm_evbusu_role_b_issues.append(f"PRM-evbusu-02: invalid stage {self.permissions_evbusu_stage}")
        return len(prm_evbusu_role_b_issues) == 0, prm_evbusu_role_b_issues


class PermissionsEventBusSubscriberRoleBindingProcessor:
    """Domain Event Bus Subscriber processor for RoleBinding within Permissions (PRM)."""

    PRM_ROLE_BINDING_LIMIT = 51
    PRM_ROLE_BINDING_FACTOR = 1.34

    def __init__(self):
        self._prm_evbusu_role_b_registry: Dict[str, PermissionsEventBusSubscriberRoleBindingRecord] = {}
        self._prm_evbusu_role_b_audit: List[str] = []

    def upsert_role_binding_evbusu(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsEventBusSubscriberRoleBindingRecord:
        """Create or update RoleBinding record with scope_depth in event_bus_subscriber."""
        prm_evbusu_role_b_rec = PermissionsEventBusSubscriberRoleBindingRecord(
            role_binding_id=rec_id,
            permissions_evbusu_stage=stage,
            scope_depth_evbusu=float(value),
        )
        self._prm_evbusu_role_b_registry[rec_id] = prm_evbusu_role_b_rec
        self._prm_evbusu_role_b_audit.append(f"PRM:evbusu:RoleBinding:{rec_id}={value:.2f}")
        return prm_evbusu_role_b_rec

    def entropy_role_binding_buckets(self, prm_evbusu_role_b_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoleBinding."""
        if not prm_evbusu_role_b_points:
            return {"entity": "RoleBinding", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        prm_evbusu_role_b_lo, prm_evbusu_role_b_hi = min(prm_evbusu_role_b_points), max(prm_evbusu_role_b_points)
        prm_evbusu_role_b_span = (prm_evbusu_role_b_hi - prm_evbusu_role_b_lo) or 1.0
        prm_evbusu_role_b_hist = [0] * bins
        for prm_evbusu_role_b_p in prm_evbusu_role_b_points:
            prm_evbusu_role_b_bi = min(bins - 1, int(((prm_evbusu_role_b_p - prm_evbusu_role_b_lo) / prm_evbusu_role_b_span) * bins))
            prm_evbusu_role_b_hist[prm_evbusu_role_b_bi] += 1
        prm_evbusu_role_b_tot = float(len(prm_evbusu_role_b_points))
        prm_evbusu_role_b_ent = -sum((c / prm_evbusu_role_b_tot) * math.log2(c / prm_evbusu_role_b_tot) for c in prm_evbusu_role_b_hist if c > 0)
        return {
            "entity": "RoleBinding",
            "bins": prm_evbusu_role_b_hist,
            "entropy": round(prm_evbusu_role_b_ent, 4),
        }

    def filter_role_binding_above_evbusu(self, min_scope_depth: float = 12.5) -> List[PermissionsEventBusSubscriberRoleBindingRecord]:
        """Return RoleBinding records in event_bus_subscriber where scope_depth_evbusu >= threshold."""
        return [r for r in self._prm_evbusu_role_b_registry.values() if r.scope_depth_evbusu >= min_scope_depth]

    def export_role_binding_snapshot_evbusu(self) -> str:
        """Serialize RoleBinding event_bus_subscriber registry state as JSON snapshot."""
        prm_evbusu_role_b_rows = [
            {
                "id": r.role_binding_id,
                "stage": r.permissions_evbusu_stage,
                "scope_depth": r.scope_depth_evbusu,
                "score": r.compute_role_binding_score_evbusu(),
            }
            for r in self._prm_evbusu_role_b_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "event_bus_subscriber", "entity": "RoleBinding", "rows": prm_evbusu_role_b_rows}, indent=2)

@dataclass
class PermissionsEventBusSubscriberBoundaryGuardRecord:
    """Domain Event Bus Subscriber record for BoundaryGuard in Permissions (PRM)."""
    boundary_guard_id: str
    permissions_evbusu_stage: str = "RESTRICTED"
    grant_count_evbusu: float = 24.4
    prm_evbusu_bounda_tags: List[str] = field(default_factory=lambda: ["PRM", "evbusu", "boundary_guard"])
    prm_evbusu_bounda_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_boundary_guard_score_evbusu(self, weight: float = 1.51) -> float:
        """Evaluate evbusu weighted grant_count score for BoundaryGuard."""
        prm_evbusu_bounda_raw = (self.grant_count_evbusu * weight) + 4.4
        prm_evbusu_bounda_clamped = max(20.0, min(80.0, prm_evbusu_bounda_raw))
        return round(prm_evbusu_bounda_clamped, 4)

    def validate_boundary_guard_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify BoundaryGuard event_bus_subscriber invariants and grant_count bounds [20.0, 80.0]."""
        prm_evbusu_bounda_issues: List[str] = []
        if not self.boundary_guard_id:
            prm_evbusu_bounda_issues.append("PRM-evbusu-03: missing boundary_guard_id")
        if self.grant_count_evbusu < 20.0 or self.grant_count_evbusu > 80.0:
            prm_evbusu_bounda_issues.append(f"PRM-evbusu-03: grant_count={self.grant_count_evbusu} outside [20.0, 80.0]")
        if self.permissions_evbusu_stage not in PRM_EVENT_BUS_SUBSCRIBER_STATES:
            prm_evbusu_bounda_issues.append(f"PRM-evbusu-03: invalid stage {self.permissions_evbusu_stage}")
        return len(prm_evbusu_bounda_issues) == 0, prm_evbusu_bounda_issues


class PermissionsEventBusSubscriberBoundaryGuardProcessor:
    """Domain Event Bus Subscriber processor for BoundaryGuard within Permissions (PRM)."""

    PRM_BOUNDARY_GUARD_LIMIT = 80
    PRM_BOUNDARY_GUARD_FACTOR = 1.51

    def __init__(self):
        self._prm_evbusu_bounda_registry: Dict[str, PermissionsEventBusSubscriberBoundaryGuardRecord] = {}
        self._prm_evbusu_bounda_audit: List[str] = []

    def upsert_boundary_guard_evbusu(self, rec_id: str, value: float, stage: str = "RESTRICTED") -> PermissionsEventBusSubscriberBoundaryGuardRecord:
        """Create or update BoundaryGuard record with grant_count in event_bus_subscriber."""
        prm_evbusu_bounda_rec = PermissionsEventBusSubscriberBoundaryGuardRecord(
            boundary_guard_id=rec_id,
            permissions_evbusu_stage=stage,
            grant_count_evbusu=float(value),
        )
        self._prm_evbusu_bounda_registry[rec_id] = prm_evbusu_bounda_rec
        self._prm_evbusu_bounda_audit.append(f"PRM:evbusu:BoundaryGuard:{rec_id}={value:.2f}")
        return prm_evbusu_bounda_rec

    def evaluate_boundary_guard_cohort(self, prm_evbusu_bounda_samples: List[float]) -> Dict[str, Any]:
        """Compute BoundaryGuard cohort dispersion and z-score outlier count."""
        if not prm_evbusu_bounda_samples:
            return {"entity": "BoundaryGuard", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        prm_evbusu_bounda_scaled = [round((v * self.PRM_BOUNDARY_GUARD_FACTOR) + 4.4, 4) for v in prm_evbusu_bounda_samples]
        prm_evbusu_bounda_n = len(prm_evbusu_bounda_scaled)
        prm_evbusu_bounda_mean = sum(prm_evbusu_bounda_scaled) / float(prm_evbusu_bounda_n)
        prm_evbusu_bounda_var = sum((x - prm_evbusu_bounda_mean) ** 2 for x in prm_evbusu_bounda_scaled) / float(prm_evbusu_bounda_n)
        prm_evbusu_bounda_std = math.sqrt(prm_evbusu_bounda_var) or 1e-6
        prm_evbusu_bounda_outliers = sum(1 for x in prm_evbusu_bounda_scaled if abs(x - prm_evbusu_bounda_mean) > 2.0 * prm_evbusu_bounda_std)
        return {
            "entity": "BoundaryGuard",
            "metric": "grant_count",
            "count": prm_evbusu_bounda_n,
            "mean": round(prm_evbusu_bounda_mean, 4),
            "std_dev": round(prm_evbusu_bounda_std, 4),
            "outliers": prm_evbusu_bounda_outliers,
        }

    def filter_boundary_guard_above_evbusu(self, min_grant_count: float = 27.0) -> List[PermissionsEventBusSubscriberBoundaryGuardRecord]:
        """Return BoundaryGuard records in event_bus_subscriber where grant_count_evbusu >= threshold."""
        return [r for r in self._prm_evbusu_bounda_registry.values() if r.grant_count_evbusu >= min_grant_count]

    def export_boundary_guard_snapshot_evbusu(self) -> str:
        """Serialize BoundaryGuard event_bus_subscriber registry state as JSON snapshot."""
        prm_evbusu_bounda_rows = [
            {
                "id": r.boundary_guard_id,
                "stage": r.permissions_evbusu_stage,
                "grant_count": r.grant_count_evbusu,
                "score": r.compute_boundary_guard_score_evbusu(),
            }
            for r in self._prm_evbusu_bounda_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "event_bus_subscriber", "entity": "BoundaryGuard", "rows": prm_evbusu_bounda_rows}, indent=2)

@dataclass
class PermissionsEventBusSubscriberPolicyTupleRecord:
    """Domain Event Bus Subscriber record for PolicyTuple in Permissions (PRM)."""
    policy_tuple_id: str
    permissions_evbusu_stage: str = "REVOKED"
    deny_ratio_evbusu: float = 9.4
    prm_evbusu_policy_tags: List[str] = field(default_factory=lambda: ["PRM", "evbusu", "policy_tuple"])
    prm_evbusu_policy_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_policy_tuple_score_evbusu(self, weight: float = 1.68) -> float:
        """Evaluate evbusu weighted deny_ratio score for PolicyTuple."""
        prm_evbusu_policy_raw = (self.deny_ratio_evbusu * weight) + 3.4
        prm_evbusu_policy_clamped = max(6.0, min(109.0, prm_evbusu_policy_raw))
        return round(prm_evbusu_policy_clamped, 4)

    def validate_policy_tuple_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PolicyTuple event_bus_subscriber invariants and deny_ratio bounds [6.0, 109.0]."""
        prm_evbusu_policy_issues: List[str] = []
        if not self.policy_tuple_id:
            prm_evbusu_policy_issues.append("PRM-evbusu-04: missing policy_tuple_id")
        if self.deny_ratio_evbusu < 6.0 or self.deny_ratio_evbusu > 109.0:
            prm_evbusu_policy_issues.append(f"PRM-evbusu-04: deny_ratio={self.deny_ratio_evbusu} outside [6.0, 109.0]")
        if self.permissions_evbusu_stage not in PRM_EVENT_BUS_SUBSCRIBER_STATES:
            prm_evbusu_policy_issues.append(f"PRM-evbusu-04: invalid stage {self.permissions_evbusu_stage}")
        return len(prm_evbusu_policy_issues) == 0, prm_evbusu_policy_issues


class PermissionsEventBusSubscriberPolicyTupleProcessor:
    """Domain Event Bus Subscriber processor for PolicyTuple within Permissions (PRM)."""

    PRM_POLICY_TUPLE_LIMIT = 109
    PRM_POLICY_TUPLE_FACTOR = 1.68

    def __init__(self):
        self._prm_evbusu_policy_registry: Dict[str, PermissionsEventBusSubscriberPolicyTupleRecord] = {}
        self._prm_evbusu_policy_audit: List[str] = []

    def upsert_policy_tuple_evbusu(self, rec_id: str, value: float, stage: str = "REVOKED") -> PermissionsEventBusSubscriberPolicyTupleRecord:
        """Create or update PolicyTuple record with deny_ratio in event_bus_subscriber."""
        prm_evbusu_policy_rec = PermissionsEventBusSubscriberPolicyTupleRecord(
            policy_tuple_id=rec_id,
            permissions_evbusu_stage=stage,
            deny_ratio_evbusu=float(value),
        )
        self._prm_evbusu_policy_registry[rec_id] = prm_evbusu_policy_rec
        self._prm_evbusu_policy_audit.append(f"PRM:evbusu:PolicyTuple:{rec_id}={value:.2f}")
        return prm_evbusu_policy_rec

    def smooth_policy_tuple_series(self, prm_evbusu_policy_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over PolicyTuple deny_ratio time series."""
        if not prm_evbusu_policy_series:
            return {"entity": "PolicyTuple", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        prm_evbusu_policy_ema = prm_evbusu_policy_series[0] * self.PRM_POLICY_TUPLE_FACTOR
        prm_evbusu_policy_prev = prm_evbusu_policy_ema
        for prm_evbusu_policy_pt in prm_evbusu_policy_series[1:]:
            prm_evbusu_policy_prev = prm_evbusu_policy_ema
            prm_evbusu_policy_adj = (prm_evbusu_policy_pt * self.PRM_POLICY_TUPLE_FACTOR) + 3.4
            prm_evbusu_policy_ema = (alpha * prm_evbusu_policy_adj) + ((1.0 - alpha) * prm_evbusu_policy_ema)
        return {
            "entity": "PolicyTuple",
            "metric": "deny_ratio",
            "ema": round(prm_evbusu_policy_ema, 4),
            "slope": round(prm_evbusu_policy_ema - prm_evbusu_policy_prev, 4),
        }

    def filter_policy_tuple_above_evbusu(self, min_deny_ratio: float = 16.5) -> List[PermissionsEventBusSubscriberPolicyTupleRecord]:
        """Return PolicyTuple records in event_bus_subscriber where deny_ratio_evbusu >= threshold."""
        return [r for r in self._prm_evbusu_policy_registry.values() if r.deny_ratio_evbusu >= min_deny_ratio]

    def export_policy_tuple_snapshot_evbusu(self) -> str:
        """Serialize PolicyTuple event_bus_subscriber registry state as JSON snapshot."""
        prm_evbusu_policy_rows = [
            {
                "id": r.policy_tuple_id,
                "stage": r.permissions_evbusu_stage,
                "deny_ratio": r.deny_ratio_evbusu,
                "score": r.compute_policy_tuple_score_evbusu(),
            }
            for r in self._prm_evbusu_policy_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "event_bus_subscriber", "entity": "PolicyTuple", "rows": prm_evbusu_policy_rows}, indent=2)

@dataclass
class PermissionsEventBusSubscriberGrantOverrideRecord:
    """Domain Event Bus Subscriber record for GrantOverride in Permissions (PRM)."""
    grant_override_id: str
    permissions_evbusu_stage: str = "EVALUATED"
    eval_micros_evbusu: float = 19.4
    prm_evbusu_grant__tags: List[str] = field(default_factory=lambda: ["PRM", "evbusu", "grant_override"])
    prm_evbusu_grant__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_grant_override_score_evbusu(self, weight: float = 1.0) -> float:
        """Evaluate evbusu weighted eval_micros score for GrantOverride."""
        prm_evbusu_grant__raw = (self.eval_micros_evbusu * weight) + 2.4
        prm_evbusu_grant__clamped = max(17.0, min(138.0, prm_evbusu_grant__raw))
        return round(prm_evbusu_grant__clamped, 4)

    def validate_grant_override_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify GrantOverride event_bus_subscriber invariants and eval_micros bounds [17.0, 138.0]."""
        prm_evbusu_grant__issues: List[str] = []
        if not self.grant_override_id:
            prm_evbusu_grant__issues.append("PRM-evbusu-05: missing grant_override_id")
        if self.eval_micros_evbusu < 17.0 or self.eval_micros_evbusu > 138.0:
            prm_evbusu_grant__issues.append(f"PRM-evbusu-05: eval_micros={self.eval_micros_evbusu} outside [17.0, 138.0]")
        if self.permissions_evbusu_stage not in PRM_EVENT_BUS_SUBSCRIBER_STATES:
            prm_evbusu_grant__issues.append(f"PRM-evbusu-05: invalid stage {self.permissions_evbusu_stage}")
        return len(prm_evbusu_grant__issues) == 0, prm_evbusu_grant__issues


class PermissionsEventBusSubscriberGrantOverrideProcessor:
    """Domain Event Bus Subscriber processor for GrantOverride within Permissions (PRM)."""

    PRM_GRANT_OVERRIDE_LIMIT = 138
    PRM_GRANT_OVERRIDE_FACTOR = 1.0

    def __init__(self):
        self._prm_evbusu_grant__registry: Dict[str, PermissionsEventBusSubscriberGrantOverrideRecord] = {}
        self._prm_evbusu_grant__audit: List[str] = []

    def upsert_grant_override_evbusu(self, rec_id: str, value: float, stage: str = "EVALUATED") -> PermissionsEventBusSubscriberGrantOverrideRecord:
        """Create or update GrantOverride record with eval_micros in event_bus_subscriber."""
        prm_evbusu_grant__rec = PermissionsEventBusSubscriberGrantOverrideRecord(
            grant_override_id=rec_id,
            permissions_evbusu_stage=stage,
            eval_micros_evbusu=float(value),
        )
        self._prm_evbusu_grant__registry[rec_id] = prm_evbusu_grant__rec
        self._prm_evbusu_grant__audit.append(f"PRM:evbusu:GrantOverride:{rec_id}={value:.2f}")
        return prm_evbusu_grant__rec

    def quantiles_grant_override_band(self, prm_evbusu_grant__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for GrantOverride eval_micros."""
        if not prm_evbusu_grant__values:
            return {"entity": "GrantOverride", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        prm_evbusu_grant__sorted = sorted(round(v * self.PRM_GRANT_OVERRIDE_FACTOR + 2.4, 4) for v in prm_evbusu_grant__values)
        prm_evbusu_grant__k = len(prm_evbusu_grant__sorted) - 1
        prm_evbusu_grant__p25 = prm_evbusu_grant__sorted[int(0.25 * prm_evbusu_grant__k)]
        prm_evbusu_grant__p50 = prm_evbusu_grant__sorted[int(0.50 * prm_evbusu_grant__k)]
        prm_evbusu_grant__p90 = prm_evbusu_grant__sorted[int(0.90 * prm_evbusu_grant__k)]
        return {
            "entity": "GrantOverride",
            "metric": "eval_micros",
            "p25": prm_evbusu_grant__p25,
            "p50": prm_evbusu_grant__p50,
            "p90": prm_evbusu_grant__p90,
        }

    def filter_grant_override_above_evbusu(self, min_eval_micros: float = 31.0) -> List[PermissionsEventBusSubscriberGrantOverrideRecord]:
        """Return GrantOverride records in event_bus_subscriber where eval_micros_evbusu >= threshold."""
        return [r for r in self._prm_evbusu_grant__registry.values() if r.eval_micros_evbusu >= min_eval_micros]

    def export_grant_override_snapshot_evbusu(self) -> str:
        """Serialize GrantOverride event_bus_subscriber registry state as JSON snapshot."""
        prm_evbusu_grant__rows = [
            {
                "id": r.grant_override_id,
                "stage": r.permissions_evbusu_stage,
                "eval_micros": r.eval_micros_evbusu,
                "score": r.compute_grant_override_score_evbusu(),
            }
            for r in self._prm_evbusu_grant__registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "event_bus_subscriber", "entity": "GrantOverride", "rows": prm_evbusu_grant__rows}, indent=2)

@dataclass
class PermissionsEventBusSubscriberDenyCacheRecord:
    """Domain Event Bus Subscriber record for DenyCache in Permissions (PRM)."""
    deny_cache_id: str
    permissions_evbusu_stage: str = "GRANTED"
    scope_depth_evbusu: float = 4.4
    prm_evbusu_deny_c_tags: List[str] = field(default_factory=lambda: ["PRM", "evbusu", "deny_cache"])
    prm_evbusu_deny_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_deny_cache_score_evbusu(self, weight: float = 1.17) -> float:
        """Evaluate evbusu weighted scope_depth score for DenyCache."""
        prm_evbusu_deny_c_raw = (self.scope_depth_evbusu * weight) + 1.4
        prm_evbusu_deny_c_clamped = max(3.0, min(167.0, prm_evbusu_deny_c_raw))
        return round(prm_evbusu_deny_c_clamped, 4)

    def validate_deny_cache_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DenyCache event_bus_subscriber invariants and scope_depth bounds [3.0, 167.0]."""
        prm_evbusu_deny_c_issues: List[str] = []
        if not self.deny_cache_id:
            prm_evbusu_deny_c_issues.append("PRM-evbusu-06: missing deny_cache_id")
        if self.scope_depth_evbusu < 3.0 or self.scope_depth_evbusu > 167.0:
            prm_evbusu_deny_c_issues.append(f"PRM-evbusu-06: scope_depth={self.scope_depth_evbusu} outside [3.0, 167.0]")
        if self.permissions_evbusu_stage not in PRM_EVENT_BUS_SUBSCRIBER_STATES:
            prm_evbusu_deny_c_issues.append(f"PRM-evbusu-06: invalid stage {self.permissions_evbusu_stage}")
        return len(prm_evbusu_deny_c_issues) == 0, prm_evbusu_deny_c_issues


class PermissionsEventBusSubscriberDenyCacheProcessor:
    """Domain Event Bus Subscriber processor for DenyCache within Permissions (PRM)."""

    PRM_DENY_CACHE_LIMIT = 167
    PRM_DENY_CACHE_FACTOR = 1.17

    def __init__(self):
        self._prm_evbusu_deny_c_registry: Dict[str, PermissionsEventBusSubscriberDenyCacheRecord] = {}
        self._prm_evbusu_deny_c_audit: List[str] = []

    def upsert_deny_cache_evbusu(self, rec_id: str, value: float, stage: str = "GRANTED") -> PermissionsEventBusSubscriberDenyCacheRecord:
        """Create or update DenyCache record with scope_depth in event_bus_subscriber."""
        prm_evbusu_deny_c_rec = PermissionsEventBusSubscriberDenyCacheRecord(
            deny_cache_id=rec_id,
            permissions_evbusu_stage=stage,
            scope_depth_evbusu=float(value),
        )
        self._prm_evbusu_deny_c_registry[rec_id] = prm_evbusu_deny_c_rec
        self._prm_evbusu_deny_c_audit.append(f"PRM:evbusu:DenyCache:{rec_id}={value:.2f}")
        return prm_evbusu_deny_c_rec

    def audit_deny_cache_drift(self, prm_evbusu_deny_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DenyCache threshold drift and integrity digest."""
        prm_evbusu_deny_c_breaches = [x for x in prm_evbusu_deny_c_obs if x < 3.0 or x > 167.0]
        prm_evbusu_deny_c_digest_src = f"PRM:evbusu:DenyCache:{len(prm_evbusu_deny_c_obs)}:{len(prm_evbusu_deny_c_breaches)}"
        prm_evbusu_deny_c_digest = hashlib.sha256(prm_evbusu_deny_c_digest_src.encode("utf-8")).hexdigest()[:16]
        prm_evbusu_deny_c_ratio = round(len(prm_evbusu_deny_c_breaches) / float(len(prm_evbusu_deny_c_obs)), 4) if prm_evbusu_deny_c_obs else 0.0
        return {
            "entity": "DenyCache",
            "total": len(prm_evbusu_deny_c_obs),
            "breaches": len(prm_evbusu_deny_c_breaches),
            "breach_ratio": prm_evbusu_deny_c_ratio,
            "digest": prm_evbusu_deny_c_digest,
        }

    def filter_deny_cache_above_evbusu(self, min_scope_depth: float = 20.5) -> List[PermissionsEventBusSubscriberDenyCacheRecord]:
        """Return DenyCache records in event_bus_subscriber where scope_depth_evbusu >= threshold."""
        return [r for r in self._prm_evbusu_deny_c_registry.values() if r.scope_depth_evbusu >= min_scope_depth]

    def export_deny_cache_snapshot_evbusu(self) -> str:
        """Serialize DenyCache event_bus_subscriber registry state as JSON snapshot."""
        prm_evbusu_deny_c_rows = [
            {
                "id": r.deny_cache_id,
                "stage": r.permissions_evbusu_stage,
                "scope_depth": r.scope_depth_evbusu,
                "score": r.compute_deny_cache_score_evbusu(),
            }
            for r in self._prm_evbusu_deny_c_registry.values()
        ]
        return json.dumps({"domain": "permissions", "module": "event_bus_subscriber", "entity": "DenyCache", "rows": prm_evbusu_deny_c_rows}, indent=2)
