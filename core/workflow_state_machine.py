"""Enterprise LMS Core: Finite State Machine Engine.

Domain Code: COR | Module: core.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for SessionScope, TenantContext, and BaseEntity.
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

COR_WORKFLOW_STATE_MACHINE_VERSION = "2.6.5"
COR_WORKFLOW_STATE_MACHINE_SEED = 485
COR_WORKFLOW_STATE_MACHINE_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_WORKFLOW_STATE_MACHINE_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreWorkflowStateMachineDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.6
    latency_ms: float = 1.25
    uptime_pct: float = 45.0
    error_rate: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_workflow_state_machine_485"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_cor_map(self) -> Dict[str, Any]:
        """Convert SessionScope descriptor to canonical dictionary."""
        return {
            "core_uid": self.core_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "pool_util": self.pool_util,
            "latency_ms": self.latency_ms,
            "uptime_pct": self.uptime_pct,
            "error_rate": self.error_rate,
            "signature": self.signature_cor(),
        }

class CoreWorkflowStateMachineMachine:
    """Deterministic finite state machine for Core (COR)."""

    TRANSITIONS_COR: Dict[str, Set[str]] = {
        "BOOTED": {"READY", "DRAINING"},
        "READY": {"DEGRADED", "DRAINING"},
        "DEGRADED": {"DRAINING", "READY"},
        "DRAINING": set(),
    }

    def __init__(self):
        self._core_states: Dict[str, str] = {}
        self._core_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_session_scope_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_tenant_context(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for TenantContext to target_state."""
        current = self._core_states.get(entity_id, "BOOTED")
        allowed = self.TRANSITIONS_COR.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed core transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked core transition {current} -> {target_state}"
        self._core_states[entity_id] = target_state
        self._core_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class CoreWorkflowStateMachineSessionScopeRecord:
    """Finite State Machine Engine record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_wostma_stage: str = "BOOTED"
    pool_util_wostma: float = 15.5
    cor_wostma_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "wostma", "session_scope"])
    cor_wostma_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_wostma(self, weight: float = 1.6) -> float:
        """Evaluate wostma weighted pool_util score for SessionScope."""
        cor_wostma_sessio_raw = (self.pool_util_wostma * weight) + 4.5
        cor_wostma_sessio_clamped = max(11.0, min(85.0, cor_wostma_sessio_raw))
        return round(cor_wostma_sessio_clamped, 4)

    def validate_session_scope_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope workflow_state_machine invariants and pool_util bounds [11.0, 85.0]."""
        cor_wostma_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_wostma_sessio_issues.append("COR-wostma-01: missing session_scope_id")
        if self.pool_util_wostma < 11.0 or self.pool_util_wostma > 85.0:
            cor_wostma_sessio_issues.append(f"COR-wostma-01: pool_util={self.pool_util_wostma} outside [11.0, 85.0]")
        if self.core_wostma_stage not in COR_WORKFLOW_STATE_MACHINE_STATES:
            cor_wostma_sessio_issues.append(f"COR-wostma-01: invalid stage {self.core_wostma_stage}")
        return len(cor_wostma_sessio_issues) == 0, cor_wostma_sessio_issues


class CoreWorkflowStateMachineSessionScopeProcessor:
    """Finite State Machine Engine processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 85
    COR_SESSION_SCOPE_FACTOR = 1.6

    def __init__(self):
        self._cor_wostma_sessio_registry: Dict[str, CoreWorkflowStateMachineSessionScopeRecord] = {}
        self._cor_wostma_sessio_audit: List[str] = []

    def upsert_session_scope_wostma(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreWorkflowStateMachineSessionScopeRecord:
        """Create or update SessionScope record with pool_util in workflow_state_machine."""
        cor_wostma_sessio_rec = CoreWorkflowStateMachineSessionScopeRecord(
            session_scope_id=rec_id,
            core_wostma_stage=stage,
            pool_util_wostma=float(value),
        )
        self._cor_wostma_sessio_registry[rec_id] = cor_wostma_sessio_rec
        self._cor_wostma_sessio_audit.append(f"COR:wostma:SessionScope:{rec_id}={value:.2f}")
        return cor_wostma_sessio_rec

    def smooth_session_scope_series(self, cor_wostma_sessio_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over SessionScope pool_util time series."""
        if not cor_wostma_sessio_series:
            return {"entity": "SessionScope", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        cor_wostma_sessio_ema = cor_wostma_sessio_series[0] * self.COR_SESSION_SCOPE_FACTOR
        cor_wostma_sessio_prev = cor_wostma_sessio_ema
        for cor_wostma_sessio_pt in cor_wostma_sessio_series[1:]:
            cor_wostma_sessio_prev = cor_wostma_sessio_ema
            cor_wostma_sessio_adj = (cor_wostma_sessio_pt * self.COR_SESSION_SCOPE_FACTOR) + 4.5
            cor_wostma_sessio_ema = (alpha * cor_wostma_sessio_adj) + ((1.0 - alpha) * cor_wostma_sessio_ema)
        return {
            "entity": "SessionScope",
            "metric": "pool_util",
            "ema": round(cor_wostma_sessio_ema, 4),
            "slope": round(cor_wostma_sessio_ema - cor_wostma_sessio_prev, 4),
        }

    def filter_session_scope_above_wostma(self, min_pool_util: float = 11.0) -> List[CoreWorkflowStateMachineSessionScopeRecord]:
        """Return SessionScope records in workflow_state_machine where pool_util_wostma >= threshold."""
        return [r for r in self._cor_wostma_sessio_registry.values() if r.pool_util_wostma >= min_pool_util]

    def export_session_scope_snapshot_wostma(self) -> str:
        """Serialize SessionScope workflow_state_machine registry state as JSON snapshot."""
        cor_wostma_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_wostma_stage,
                "pool_util": r.pool_util_wostma,
                "score": r.compute_session_scope_score_wostma(),
            }
            for r in self._cor_wostma_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "workflow_state_machine", "entity": "SessionScope", "rows": cor_wostma_sessio_rows}, indent=2)

@dataclass
class CoreWorkflowStateMachineTenantContextRecord:
    """Finite State Machine Engine record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_wostma_stage: str = "READY"
    latency_ms_wostma: float = 23.3
    cor_wostma_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "wostma", "tenant_context"])
    cor_wostma_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_wostma(self, weight: float = 1.77) -> float:
        """Evaluate wostma weighted latency_ms score for TenantContext."""
        cor_wostma_tenant_raw = (self.latency_ms_wostma * weight) + 1.3
        cor_wostma_tenant_clamped = max(22.0, min(114.0, cor_wostma_tenant_raw))
        return round(cor_wostma_tenant_clamped, 4)

    def validate_tenant_context_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext workflow_state_machine invariants and latency_ms bounds [22.0, 114.0]."""
        cor_wostma_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_wostma_tenant_issues.append("COR-wostma-02: missing tenant_context_id")
        if self.latency_ms_wostma < 22.0 or self.latency_ms_wostma > 114.0:
            cor_wostma_tenant_issues.append(f"COR-wostma-02: latency_ms={self.latency_ms_wostma} outside [22.0, 114.0]")
        if self.core_wostma_stage not in COR_WORKFLOW_STATE_MACHINE_STATES:
            cor_wostma_tenant_issues.append(f"COR-wostma-02: invalid stage {self.core_wostma_stage}")
        return len(cor_wostma_tenant_issues) == 0, cor_wostma_tenant_issues


class CoreWorkflowStateMachineTenantContextProcessor:
    """Finite State Machine Engine processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 114
    COR_TENANT_CONTEXT_FACTOR = 1.77

    def __init__(self):
        self._cor_wostma_tenant_registry: Dict[str, CoreWorkflowStateMachineTenantContextRecord] = {}
        self._cor_wostma_tenant_audit: List[str] = []

    def upsert_tenant_context_wostma(self, rec_id: str, value: float, stage: str = "READY") -> CoreWorkflowStateMachineTenantContextRecord:
        """Create or update TenantContext record with latency_ms in workflow_state_machine."""
        cor_wostma_tenant_rec = CoreWorkflowStateMachineTenantContextRecord(
            tenant_context_id=rec_id,
            core_wostma_stage=stage,
            latency_ms_wostma=float(value),
        )
        self._cor_wostma_tenant_registry[rec_id] = cor_wostma_tenant_rec
        self._cor_wostma_tenant_audit.append(f"COR:wostma:TenantContext:{rec_id}={value:.2f}")
        return cor_wostma_tenant_rec

    def quantiles_tenant_context_band(self, cor_wostma_tenant_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TenantContext latency_ms."""
        if not cor_wostma_tenant_values:
            return {"entity": "TenantContext", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_wostma_tenant_sorted = sorted(round(v * self.COR_TENANT_CONTEXT_FACTOR + 1.3, 4) for v in cor_wostma_tenant_values)
        cor_wostma_tenant_k = len(cor_wostma_tenant_sorted) - 1
        cor_wostma_tenant_p25 = cor_wostma_tenant_sorted[int(0.25 * cor_wostma_tenant_k)]
        cor_wostma_tenant_p50 = cor_wostma_tenant_sorted[int(0.50 * cor_wostma_tenant_k)]
        cor_wostma_tenant_p90 = cor_wostma_tenant_sorted[int(0.90 * cor_wostma_tenant_k)]
        return {
            "entity": "TenantContext",
            "metric": "latency_ms",
            "p25": cor_wostma_tenant_p25,
            "p50": cor_wostma_tenant_p50,
            "p90": cor_wostma_tenant_p90,
        }

    def filter_tenant_context_above_wostma(self, min_latency_ms: float = 25.5) -> List[CoreWorkflowStateMachineTenantContextRecord]:
        """Return TenantContext records in workflow_state_machine where latency_ms_wostma >= threshold."""
        return [r for r in self._cor_wostma_tenant_registry.values() if r.latency_ms_wostma >= min_latency_ms]

    def export_tenant_context_snapshot_wostma(self) -> str:
        """Serialize TenantContext workflow_state_machine registry state as JSON snapshot."""
        cor_wostma_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_wostma_stage,
                "latency_ms": r.latency_ms_wostma,
                "score": r.compute_tenant_context_score_wostma(),
            }
            for r in self._cor_wostma_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "workflow_state_machine", "entity": "TenantContext", "rows": cor_wostma_tenant_rows}, indent=2)

@dataclass
class CoreWorkflowStateMachineBaseEntityRecord:
    """Finite State Machine Engine record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_wostma_stage: str = "DEGRADED"
    uptime_pct_wostma: float = 10.8
    cor_wostma_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "wostma", "base_entity"])
    cor_wostma_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_wostma(self, weight: float = 1.09) -> float:
        """Evaluate wostma weighted uptime_pct score for BaseEntity."""
        cor_wostma_base_e_raw = (self.uptime_pct_wostma * weight) + 2.8
        cor_wostma_base_e_clamped = max(8.0, min(143.0, cor_wostma_base_e_raw))
        return round(cor_wostma_base_e_clamped, 4)

    def validate_base_entity_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity workflow_state_machine invariants and uptime_pct bounds [8.0, 143.0]."""
        cor_wostma_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_wostma_base_e_issues.append("COR-wostma-03: missing base_entity_id")
        if self.uptime_pct_wostma < 8.0 or self.uptime_pct_wostma > 143.0:
            cor_wostma_base_e_issues.append(f"COR-wostma-03: uptime_pct={self.uptime_pct_wostma} outside [8.0, 143.0]")
        if self.core_wostma_stage not in COR_WORKFLOW_STATE_MACHINE_STATES:
            cor_wostma_base_e_issues.append(f"COR-wostma-03: invalid stage {self.core_wostma_stage}")
        return len(cor_wostma_base_e_issues) == 0, cor_wostma_base_e_issues


class CoreWorkflowStateMachineBaseEntityProcessor:
    """Finite State Machine Engine processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 143
    COR_BASE_ENTITY_FACTOR = 1.09

    def __init__(self):
        self._cor_wostma_base_e_registry: Dict[str, CoreWorkflowStateMachineBaseEntityRecord] = {}
        self._cor_wostma_base_e_audit: List[str] = []

    def upsert_base_entity_wostma(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreWorkflowStateMachineBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in workflow_state_machine."""
        cor_wostma_base_e_rec = CoreWorkflowStateMachineBaseEntityRecord(
            base_entity_id=rec_id,
            core_wostma_stage=stage,
            uptime_pct_wostma=float(value),
        )
        self._cor_wostma_base_e_registry[rec_id] = cor_wostma_base_e_rec
        self._cor_wostma_base_e_audit.append(f"COR:wostma:BaseEntity:{rec_id}={value:.2f}")
        return cor_wostma_base_e_rec

    def audit_base_entity_drift(self, cor_wostma_base_e_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BaseEntity threshold drift and integrity digest."""
        cor_wostma_base_e_breaches = [x for x in cor_wostma_base_e_obs if x < 8.0 or x > 143.0]
        cor_wostma_base_e_digest_src = f"COR:wostma:BaseEntity:{len(cor_wostma_base_e_obs)}:{len(cor_wostma_base_e_breaches)}"
        cor_wostma_base_e_digest = hashlib.sha256(cor_wostma_base_e_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_wostma_base_e_ratio = round(len(cor_wostma_base_e_breaches) / float(len(cor_wostma_base_e_obs)), 4) if cor_wostma_base_e_obs else 0.0
        return {
            "entity": "BaseEntity",
            "total": len(cor_wostma_base_e_obs),
            "breaches": len(cor_wostma_base_e_breaches),
            "breach_ratio": cor_wostma_base_e_ratio,
            "digest": cor_wostma_base_e_digest,
        }

    def filter_base_entity_above_wostma(self, min_uptime_pct: float = 15.0) -> List[CoreWorkflowStateMachineBaseEntityRecord]:
        """Return BaseEntity records in workflow_state_machine where uptime_pct_wostma >= threshold."""
        return [r for r in self._cor_wostma_base_e_registry.values() if r.uptime_pct_wostma >= min_uptime_pct]

    def export_base_entity_snapshot_wostma(self) -> str:
        """Serialize BaseEntity workflow_state_machine registry state as JSON snapshot."""
        cor_wostma_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_wostma_stage,
                "uptime_pct": r.uptime_pct_wostma,
                "score": r.compute_base_entity_score_wostma(),
            }
            for r in self._cor_wostma_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "workflow_state_machine", "entity": "BaseEntity", "rows": cor_wostma_base_e_rows}, indent=2)

@dataclass
class CoreWorkflowStateMachineMiddlewareHookRecord:
    """Finite State Machine Engine record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_wostma_stage: str = "DRAINING"
    error_rate_wostma: float = 23.3
    cor_wostma_middle_tags: List[str] = field(default_factory=lambda: ["COR", "wostma", "middleware_hook"])
    cor_wostma_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_wostma(self, weight: float = 1.26) -> float:
        """Evaluate wostma weighted error_rate score for MiddlewareHook."""
        cor_wostma_middle_raw = (self.error_rate_wostma * weight) + 4.3
        cor_wostma_middle_clamped = max(19.0, min(172.0, cor_wostma_middle_raw))
        return round(cor_wostma_middle_clamped, 4)

    def validate_middleware_hook_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook workflow_state_machine invariants and error_rate bounds [19.0, 172.0]."""
        cor_wostma_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_wostma_middle_issues.append("COR-wostma-04: missing middleware_hook_id")
        if self.error_rate_wostma < 19.0 or self.error_rate_wostma > 172.0:
            cor_wostma_middle_issues.append(f"COR-wostma-04: error_rate={self.error_rate_wostma} outside [19.0, 172.0]")
        if self.core_wostma_stage not in COR_WORKFLOW_STATE_MACHINE_STATES:
            cor_wostma_middle_issues.append(f"COR-wostma-04: invalid stage {self.core_wostma_stage}")
        return len(cor_wostma_middle_issues) == 0, cor_wostma_middle_issues


class CoreWorkflowStateMachineMiddlewareHookProcessor:
    """Finite State Machine Engine processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 172
    COR_MIDDLEWARE_HOOK_FACTOR = 1.26

    def __init__(self):
        self._cor_wostma_middle_registry: Dict[str, CoreWorkflowStateMachineMiddlewareHookRecord] = {}
        self._cor_wostma_middle_audit: List[str] = []

    def upsert_middleware_hook_wostma(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreWorkflowStateMachineMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in workflow_state_machine."""
        cor_wostma_middle_rec = CoreWorkflowStateMachineMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_wostma_stage=stage,
            error_rate_wostma=float(value),
        )
        self._cor_wostma_middle_registry[rec_id] = cor_wostma_middle_rec
        self._cor_wostma_middle_audit.append(f"COR:wostma:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_wostma_middle_rec

    def entropy_middleware_hook_buckets(self, cor_wostma_middle_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for MiddlewareHook."""
        if not cor_wostma_middle_points:
            return {"entity": "MiddlewareHook", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        cor_wostma_middle_lo, cor_wostma_middle_hi = min(cor_wostma_middle_points), max(cor_wostma_middle_points)
        cor_wostma_middle_span = (cor_wostma_middle_hi - cor_wostma_middle_lo) or 1.0
        cor_wostma_middle_hist = [0] * bins
        for cor_wostma_middle_p in cor_wostma_middle_points:
            cor_wostma_middle_bi = min(bins - 1, int(((cor_wostma_middle_p - cor_wostma_middle_lo) / cor_wostma_middle_span) * bins))
            cor_wostma_middle_hist[cor_wostma_middle_bi] += 1
        cor_wostma_middle_tot = float(len(cor_wostma_middle_points))
        cor_wostma_middle_ent = -sum((c / cor_wostma_middle_tot) * math.log2(c / cor_wostma_middle_tot) for c in cor_wostma_middle_hist if c > 0)
        return {
            "entity": "MiddlewareHook",
            "bins": cor_wostma_middle_hist,
            "entropy": round(cor_wostma_middle_ent, 4),
        }

    def filter_middleware_hook_above_wostma(self, min_error_rate: float = 29.5) -> List[CoreWorkflowStateMachineMiddlewareHookRecord]:
        """Return MiddlewareHook records in workflow_state_machine where error_rate_wostma >= threshold."""
        return [r for r in self._cor_wostma_middle_registry.values() if r.error_rate_wostma >= min_error_rate]

    def export_middleware_hook_snapshot_wostma(self) -> str:
        """Serialize MiddlewareHook workflow_state_machine registry state as JSON snapshot."""
        cor_wostma_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_wostma_stage,
                "error_rate": r.error_rate_wostma,
                "score": r.compute_middleware_hook_score_wostma(),
            }
            for r in self._cor_wostma_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "workflow_state_machine", "entity": "MiddlewareHook", "rows": cor_wostma_middle_rows}, indent=2)

@dataclass
class CoreWorkflowStateMachineSecurityTokenRecord:
    """Finite State Machine Engine record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_wostma_stage: str = "BOOTED"
    pool_util_wostma: float = 6.1
    cor_wostma_securi_tags: List[str] = field(default_factory=lambda: ["COR", "wostma", "security_token"])
    cor_wostma_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_wostma(self, weight: float = 1.43) -> float:
        """Evaluate wostma weighted pool_util score for SecurityToken."""
        cor_wostma_securi_raw = (self.pool_util_wostma * weight) + 1.1
        cor_wostma_securi_clamped = max(5.0, min(51.0, cor_wostma_securi_raw))
        return round(cor_wostma_securi_clamped, 4)

    def validate_security_token_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken workflow_state_machine invariants and pool_util bounds [5.0, 51.0]."""
        cor_wostma_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_wostma_securi_issues.append("COR-wostma-05: missing security_token_id")
        if self.pool_util_wostma < 5.0 or self.pool_util_wostma > 51.0:
            cor_wostma_securi_issues.append(f"COR-wostma-05: pool_util={self.pool_util_wostma} outside [5.0, 51.0]")
        if self.core_wostma_stage not in COR_WORKFLOW_STATE_MACHINE_STATES:
            cor_wostma_securi_issues.append(f"COR-wostma-05: invalid stage {self.core_wostma_stage}")
        return len(cor_wostma_securi_issues) == 0, cor_wostma_securi_issues


class CoreWorkflowStateMachineSecurityTokenProcessor:
    """Finite State Machine Engine processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 51
    COR_SECURITY_TOKEN_FACTOR = 1.43

    def __init__(self):
        self._cor_wostma_securi_registry: Dict[str, CoreWorkflowStateMachineSecurityTokenRecord] = {}
        self._cor_wostma_securi_audit: List[str] = []

    def upsert_security_token_wostma(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreWorkflowStateMachineSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in workflow_state_machine."""
        cor_wostma_securi_rec = CoreWorkflowStateMachineSecurityTokenRecord(
            security_token_id=rec_id,
            core_wostma_stage=stage,
            pool_util_wostma=float(value),
        )
        self._cor_wostma_securi_registry[rec_id] = cor_wostma_securi_rec
        self._cor_wostma_securi_audit.append(f"COR:wostma:SecurityToken:{rec_id}={value:.2f}")
        return cor_wostma_securi_rec

    def evaluate_security_token_cohort(self, cor_wostma_securi_samples: List[float]) -> Dict[str, Any]:
        """Compute SecurityToken cohort dispersion and z-score outlier count."""
        if not cor_wostma_securi_samples:
            return {"entity": "SecurityToken", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        cor_wostma_securi_scaled = [round((v * self.COR_SECURITY_TOKEN_FACTOR) + 1.1, 4) for v in cor_wostma_securi_samples]
        cor_wostma_securi_n = len(cor_wostma_securi_scaled)
        cor_wostma_securi_mean = sum(cor_wostma_securi_scaled) / float(cor_wostma_securi_n)
        cor_wostma_securi_var = sum((x - cor_wostma_securi_mean) ** 2 for x in cor_wostma_securi_scaled) / float(cor_wostma_securi_n)
        cor_wostma_securi_std = math.sqrt(cor_wostma_securi_var) or 1e-6
        cor_wostma_securi_outliers = sum(1 for x in cor_wostma_securi_scaled if abs(x - cor_wostma_securi_mean) > 2.0 * cor_wostma_securi_std)
        return {
            "entity": "SecurityToken",
            "metric": "pool_util",
            "count": cor_wostma_securi_n,
            "mean": round(cor_wostma_securi_mean, 4),
            "std_dev": round(cor_wostma_securi_std, 4),
            "outliers": cor_wostma_securi_outliers,
        }

    def filter_security_token_above_wostma(self, min_pool_util: float = 19.0) -> List[CoreWorkflowStateMachineSecurityTokenRecord]:
        """Return SecurityToken records in workflow_state_machine where pool_util_wostma >= threshold."""
        return [r for r in self._cor_wostma_securi_registry.values() if r.pool_util_wostma >= min_pool_util]

    def export_security_token_snapshot_wostma(self) -> str:
        """Serialize SecurityToken workflow_state_machine registry state as JSON snapshot."""
        cor_wostma_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_wostma_stage,
                "pool_util": r.pool_util_wostma,
                "score": r.compute_security_token_score_wostma(),
            }
            for r in self._cor_wostma_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "workflow_state_machine", "entity": "SecurityToken", "rows": cor_wostma_securi_rows}, indent=2)

@dataclass
class CoreWorkflowStateMachineHealthProbeRecord:
    """Finite State Machine Engine record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_wostma_stage: str = "READY"
    latency_ms_wostma: float = 18.6
    cor_wostma_health_tags: List[str] = field(default_factory=lambda: ["COR", "wostma", "health_probe"])
    cor_wostma_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_wostma(self, weight: float = 1.6) -> float:
        """Evaluate wostma weighted latency_ms score for HealthProbe."""
        cor_wostma_health_raw = (self.latency_ms_wostma * weight) + 2.6
        cor_wostma_health_clamped = max(16.0, min(80.0, cor_wostma_health_raw))
        return round(cor_wostma_health_clamped, 4)

    def validate_health_probe_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe workflow_state_machine invariants and latency_ms bounds [16.0, 80.0]."""
        cor_wostma_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_wostma_health_issues.append("COR-wostma-06: missing health_probe_id")
        if self.latency_ms_wostma < 16.0 or self.latency_ms_wostma > 80.0:
            cor_wostma_health_issues.append(f"COR-wostma-06: latency_ms={self.latency_ms_wostma} outside [16.0, 80.0]")
        if self.core_wostma_stage not in COR_WORKFLOW_STATE_MACHINE_STATES:
            cor_wostma_health_issues.append(f"COR-wostma-06: invalid stage {self.core_wostma_stage}")
        return len(cor_wostma_health_issues) == 0, cor_wostma_health_issues


class CoreWorkflowStateMachineHealthProbeProcessor:
    """Finite State Machine Engine processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 80
    COR_HEALTH_PROBE_FACTOR = 1.6

    def __init__(self):
        self._cor_wostma_health_registry: Dict[str, CoreWorkflowStateMachineHealthProbeRecord] = {}
        self._cor_wostma_health_audit: List[str] = []

    def upsert_health_probe_wostma(self, rec_id: str, value: float, stage: str = "READY") -> CoreWorkflowStateMachineHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in workflow_state_machine."""
        cor_wostma_health_rec = CoreWorkflowStateMachineHealthProbeRecord(
            health_probe_id=rec_id,
            core_wostma_stage=stage,
            latency_ms_wostma=float(value),
        )
        self._cor_wostma_health_registry[rec_id] = cor_wostma_health_rec
        self._cor_wostma_health_audit.append(f"COR:wostma:HealthProbe:{rec_id}={value:.2f}")
        return cor_wostma_health_rec

    def smooth_health_probe_series(self, cor_wostma_health_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over HealthProbe latency_ms time series."""
        if not cor_wostma_health_series:
            return {"entity": "HealthProbe", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        cor_wostma_health_ema = cor_wostma_health_series[0] * self.COR_HEALTH_PROBE_FACTOR
        cor_wostma_health_prev = cor_wostma_health_ema
        for cor_wostma_health_pt in cor_wostma_health_series[1:]:
            cor_wostma_health_prev = cor_wostma_health_ema
            cor_wostma_health_adj = (cor_wostma_health_pt * self.COR_HEALTH_PROBE_FACTOR) + 2.6
            cor_wostma_health_ema = (alpha * cor_wostma_health_adj) + ((1.0 - alpha) * cor_wostma_health_ema)
        return {
            "entity": "HealthProbe",
            "metric": "latency_ms",
            "ema": round(cor_wostma_health_ema, 4),
            "slope": round(cor_wostma_health_ema - cor_wostma_health_prev, 4),
        }

    def filter_health_probe_above_wostma(self, min_latency_ms: float = 33.5) -> List[CoreWorkflowStateMachineHealthProbeRecord]:
        """Return HealthProbe records in workflow_state_machine where latency_ms_wostma >= threshold."""
        return [r for r in self._cor_wostma_health_registry.values() if r.latency_ms_wostma >= min_latency_ms]

    def export_health_probe_snapshot_wostma(self) -> str:
        """Serialize HealthProbe workflow_state_machine registry state as JSON snapshot."""
        cor_wostma_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_wostma_stage,
                "latency_ms": r.latency_ms_wostma,
                "score": r.compute_health_probe_score_wostma(),
            }
            for r in self._cor_wostma_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "workflow_state_machine", "entity": "HealthProbe", "rows": cor_wostma_health_rows}, indent=2)
