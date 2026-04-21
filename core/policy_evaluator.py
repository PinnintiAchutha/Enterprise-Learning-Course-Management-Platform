"""Enterprise LMS Core: Institutional Policy Evaluator.

Domain Code: COR | Module: core.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for SessionScope, TenantContext, and BaseEntity.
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

COR_POLICY_EVALUATOR_VERSION = "2.6.0"
COR_POLICY_EVALUATOR_SEED = 450
COR_POLICY_EVALUATOR_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_POLICY_EVALUATOR_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CorePolicyEvaluatorDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.25
    latency_ms: float = 1.0
    uptime_pct: float = 10.0
    error_rate: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_policy_evaluator_450"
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

class CorePolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Core (COR)."""

    def __init__(self, capacity: int = 150):
        self.capacity = capacity
        self._core_policy_evaluator_items: Dict[str, CorePolicyEvaluatorDescriptor] = {}
        self._core_policy_evaluator_events: List[str] = []

    def register_session_scope_cor(self, item: CorePolicyEvaluatorDescriptor) -> CorePolicyEvaluatorDescriptor:
        """Register SessionScope descriptor inside Core policy_evaluator."""
        uid = item.core_uid
        self._core_policy_evaluator_items[uid] = item
        self._core_policy_evaluator_events.append(f"COR:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_tenant_context_cor(self) -> Dict[str, Any]:
        """Summarize pool_util and latency_ms across registered TenantContext records."""
        items = list(self._core_policy_evaluator_items.values())
        if not items:
            return {"domain": "core", "archetype": "policy_evaluator", "count": 0, "pool_util_avg": 0.0}
        avg_m0 = sum(getattr(it, "pool_util", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "latency_ms", 0.0) for it in items) / len(items)
        return {
            "domain": "core",
            "archetype": "policy_evaluator",
            "count": len(items),
            "pool_util_avg": round(avg_m0, 4),
            "latency_ms_avg": round(avg_m1, 4),
        }

@dataclass
class CorePolicyEvaluatorSessionScopeRecord:
    """Institutional Policy Evaluator record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_poev_stage: str = "BOOTED"
    pool_util_poev: float = 4.4
    cor_poev_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "poev", "session_scope"])
    cor_poev_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_poev(self, weight: float = 1.25) -> float:
        """Evaluate poev weighted pool_util score for SessionScope."""
        cor_poev_sessio_raw = (self.pool_util_poev * weight) + 3.4
        cor_poev_sessio_clamped = max(1.0, min(50.0, cor_poev_sessio_raw))
        return round(cor_poev_sessio_clamped, 4)

    def validate_session_scope_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope policy_evaluator invariants and pool_util bounds [1.0, 50.0]."""
        cor_poev_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_poev_sessio_issues.append("COR-poev-01: missing session_scope_id")
        if self.pool_util_poev < 1.0 or self.pool_util_poev > 50.0:
            cor_poev_sessio_issues.append(f"COR-poev-01: pool_util={self.pool_util_poev} outside [1.0, 50.0]")
        if self.core_poev_stage not in COR_POLICY_EVALUATOR_STATES:
            cor_poev_sessio_issues.append(f"COR-poev-01: invalid stage {self.core_poev_stage}")
        return len(cor_poev_sessio_issues) == 0, cor_poev_sessio_issues


class CorePolicyEvaluatorSessionScopeProcessor:
    """Institutional Policy Evaluator processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 50
    COR_SESSION_SCOPE_FACTOR = 1.25

    def __init__(self):
        self._cor_poev_sessio_registry: Dict[str, CorePolicyEvaluatorSessionScopeRecord] = {}
        self._cor_poev_sessio_audit: List[str] = []

    def upsert_session_scope_poev(self, rec_id: str, value: float, stage: str = "BOOTED") -> CorePolicyEvaluatorSessionScopeRecord:
        """Create or update SessionScope record with pool_util in policy_evaluator."""
        cor_poev_sessio_rec = CorePolicyEvaluatorSessionScopeRecord(
            session_scope_id=rec_id,
            core_poev_stage=stage,
            pool_util_poev=float(value),
        )
        self._cor_poev_sessio_registry[rec_id] = cor_poev_sessio_rec
        self._cor_poev_sessio_audit.append(f"COR:poev:SessionScope:{rec_id}={value:.2f}")
        return cor_poev_sessio_rec

    def smooth_session_scope_series(self, cor_poev_sessio_series: List[float], alpha: float = 0.45) -> Dict[str, Any]:
        """Apply exponential smoothing over SessionScope pool_util time series."""
        if not cor_poev_sessio_series:
            return {"entity": "SessionScope", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        cor_poev_sessio_ema = cor_poev_sessio_series[0] * self.COR_SESSION_SCOPE_FACTOR
        cor_poev_sessio_prev = cor_poev_sessio_ema
        for cor_poev_sessio_pt in cor_poev_sessio_series[1:]:
            cor_poev_sessio_prev = cor_poev_sessio_ema
            cor_poev_sessio_adj = (cor_poev_sessio_pt * self.COR_SESSION_SCOPE_FACTOR) + 3.4
            cor_poev_sessio_ema = (alpha * cor_poev_sessio_adj) + ((1.0 - alpha) * cor_poev_sessio_ema)
        return {
            "entity": "SessionScope",
            "metric": "pool_util",
            "ema": round(cor_poev_sessio_ema, 4),
            "slope": round(cor_poev_sessio_ema - cor_poev_sessio_prev, 4),
        }

    def filter_session_scope_above_poev(self, min_pool_util: float = 1.0) -> List[CorePolicyEvaluatorSessionScopeRecord]:
        """Return SessionScope records in policy_evaluator where pool_util_poev >= threshold."""
        return [r for r in self._cor_poev_sessio_registry.values() if r.pool_util_poev >= min_pool_util]

    def export_session_scope_snapshot_poev(self) -> str:
        """Serialize SessionScope policy_evaluator registry state as JSON snapshot."""
        cor_poev_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_poev_stage,
                "pool_util": r.pool_util_poev,
                "score": r.compute_session_scope_score_poev(),
            }
            for r in self._cor_poev_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "policy_evaluator", "entity": "SessionScope", "rows": cor_poev_sessio_rows}, indent=2)

@dataclass
class CorePolicyEvaluatorTenantContextRecord:
    """Institutional Policy Evaluator record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_poev_stage: str = "READY"
    latency_ms_poev: float = 13.4
    cor_poev_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "poev", "tenant_context"])
    cor_poev_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_poev(self, weight: float = 1.42) -> float:
        """Evaluate poev weighted latency_ms score for TenantContext."""
        cor_poev_tenant_raw = (self.latency_ms_poev * weight) + 1.4
        cor_poev_tenant_clamped = max(12.0, min(79.0, cor_poev_tenant_raw))
        return round(cor_poev_tenant_clamped, 4)

    def validate_tenant_context_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext policy_evaluator invariants and latency_ms bounds [12.0, 79.0]."""
        cor_poev_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_poev_tenant_issues.append("COR-poev-02: missing tenant_context_id")
        if self.latency_ms_poev < 12.0 or self.latency_ms_poev > 79.0:
            cor_poev_tenant_issues.append(f"COR-poev-02: latency_ms={self.latency_ms_poev} outside [12.0, 79.0]")
        if self.core_poev_stage not in COR_POLICY_EVALUATOR_STATES:
            cor_poev_tenant_issues.append(f"COR-poev-02: invalid stage {self.core_poev_stage}")
        return len(cor_poev_tenant_issues) == 0, cor_poev_tenant_issues


class CorePolicyEvaluatorTenantContextProcessor:
    """Institutional Policy Evaluator processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 79
    COR_TENANT_CONTEXT_FACTOR = 1.42

    def __init__(self):
        self._cor_poev_tenant_registry: Dict[str, CorePolicyEvaluatorTenantContextRecord] = {}
        self._cor_poev_tenant_audit: List[str] = []

    def upsert_tenant_context_poev(self, rec_id: str, value: float, stage: str = "READY") -> CorePolicyEvaluatorTenantContextRecord:
        """Create or update TenantContext record with latency_ms in policy_evaluator."""
        cor_poev_tenant_rec = CorePolicyEvaluatorTenantContextRecord(
            tenant_context_id=rec_id,
            core_poev_stage=stage,
            latency_ms_poev=float(value),
        )
        self._cor_poev_tenant_registry[rec_id] = cor_poev_tenant_rec
        self._cor_poev_tenant_audit.append(f"COR:poev:TenantContext:{rec_id}={value:.2f}")
        return cor_poev_tenant_rec

    def quantiles_tenant_context_band(self, cor_poev_tenant_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TenantContext latency_ms."""
        if not cor_poev_tenant_values:
            return {"entity": "TenantContext", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_poev_tenant_sorted = sorted(round(v * self.COR_TENANT_CONTEXT_FACTOR + 1.4, 4) for v in cor_poev_tenant_values)
        cor_poev_tenant_k = len(cor_poev_tenant_sorted) - 1
        cor_poev_tenant_p25 = cor_poev_tenant_sorted[int(0.25 * cor_poev_tenant_k)]
        cor_poev_tenant_p50 = cor_poev_tenant_sorted[int(0.50 * cor_poev_tenant_k)]
        cor_poev_tenant_p90 = cor_poev_tenant_sorted[int(0.90 * cor_poev_tenant_k)]
        return {
            "entity": "TenantContext",
            "metric": "latency_ms",
            "p25": cor_poev_tenant_p25,
            "p50": cor_poev_tenant_p50,
            "p90": cor_poev_tenant_p90,
        }

    def filter_tenant_context_above_poev(self, min_latency_ms: float = 15.5) -> List[CorePolicyEvaluatorTenantContextRecord]:
        """Return TenantContext records in policy_evaluator where latency_ms_poev >= threshold."""
        return [r for r in self._cor_poev_tenant_registry.values() if r.latency_ms_poev >= min_latency_ms]

    def export_tenant_context_snapshot_poev(self) -> str:
        """Serialize TenantContext policy_evaluator registry state as JSON snapshot."""
        cor_poev_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_poev_stage,
                "latency_ms": r.latency_ms_poev,
                "score": r.compute_tenant_context_score_poev(),
            }
            for r in self._cor_poev_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "policy_evaluator", "entity": "TenantContext", "rows": cor_poev_tenant_rows}, indent=2)

@dataclass
class CorePolicyEvaluatorBaseEntityRecord:
    """Institutional Policy Evaluator record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_poev_stage: str = "DEGRADED"
    uptime_pct_poev: float = 27.1
    cor_poev_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "poev", "base_entity"])
    cor_poev_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_poev(self, weight: float = 1.59) -> float:
        """Evaluate poev weighted uptime_pct score for BaseEntity."""
        cor_poev_base_e_raw = (self.uptime_pct_poev * weight) + 4.1
        cor_poev_base_e_clamped = max(23.0, min(108.0, cor_poev_base_e_raw))
        return round(cor_poev_base_e_clamped, 4)

    def validate_base_entity_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity policy_evaluator invariants and uptime_pct bounds [23.0, 108.0]."""
        cor_poev_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_poev_base_e_issues.append("COR-poev-03: missing base_entity_id")
        if self.uptime_pct_poev < 23.0 or self.uptime_pct_poev > 108.0:
            cor_poev_base_e_issues.append(f"COR-poev-03: uptime_pct={self.uptime_pct_poev} outside [23.0, 108.0]")
        if self.core_poev_stage not in COR_POLICY_EVALUATOR_STATES:
            cor_poev_base_e_issues.append(f"COR-poev-03: invalid stage {self.core_poev_stage}")
        return len(cor_poev_base_e_issues) == 0, cor_poev_base_e_issues


class CorePolicyEvaluatorBaseEntityProcessor:
    """Institutional Policy Evaluator processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 108
    COR_BASE_ENTITY_FACTOR = 1.59

    def __init__(self):
        self._cor_poev_base_e_registry: Dict[str, CorePolicyEvaluatorBaseEntityRecord] = {}
        self._cor_poev_base_e_audit: List[str] = []

    def upsert_base_entity_poev(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CorePolicyEvaluatorBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in policy_evaluator."""
        cor_poev_base_e_rec = CorePolicyEvaluatorBaseEntityRecord(
            base_entity_id=rec_id,
            core_poev_stage=stage,
            uptime_pct_poev=float(value),
        )
        self._cor_poev_base_e_registry[rec_id] = cor_poev_base_e_rec
        self._cor_poev_base_e_audit.append(f"COR:poev:BaseEntity:{rec_id}={value:.2f}")
        return cor_poev_base_e_rec

    def audit_base_entity_drift(self, cor_poev_base_e_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BaseEntity threshold drift and integrity digest."""
        cor_poev_base_e_breaches = [x for x in cor_poev_base_e_obs if x < 23.0 or x > 108.0]
        cor_poev_base_e_digest_src = f"COR:poev:BaseEntity:{len(cor_poev_base_e_obs)}:{len(cor_poev_base_e_breaches)}"
        cor_poev_base_e_digest = hashlib.sha256(cor_poev_base_e_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_poev_base_e_ratio = round(len(cor_poev_base_e_breaches) / float(len(cor_poev_base_e_obs)), 4) if cor_poev_base_e_obs else 0.0
        return {
            "entity": "BaseEntity",
            "total": len(cor_poev_base_e_obs),
            "breaches": len(cor_poev_base_e_breaches),
            "breach_ratio": cor_poev_base_e_ratio,
            "digest": cor_poev_base_e_digest,
        }

    def filter_base_entity_above_poev(self, min_uptime_pct: float = 30.0) -> List[CorePolicyEvaluatorBaseEntityRecord]:
        """Return BaseEntity records in policy_evaluator where uptime_pct_poev >= threshold."""
        return [r for r in self._cor_poev_base_e_registry.values() if r.uptime_pct_poev >= min_uptime_pct]

    def export_base_entity_snapshot_poev(self) -> str:
        """Serialize BaseEntity policy_evaluator registry state as JSON snapshot."""
        cor_poev_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_poev_stage,
                "uptime_pct": r.uptime_pct_poev,
                "score": r.compute_base_entity_score_poev(),
            }
            for r in self._cor_poev_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "policy_evaluator", "entity": "BaseEntity", "rows": cor_poev_base_e_rows}, indent=2)

@dataclass
class CorePolicyEvaluatorMiddlewareHookRecord:
    """Institutional Policy Evaluator record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_poev_stage: str = "DRAINING"
    error_rate_poev: float = 11.1
    cor_poev_middle_tags: List[str] = field(default_factory=lambda: ["COR", "poev", "middleware_hook"])
    cor_poev_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_poev(self, weight: float = 1.76) -> float:
        """Evaluate poev weighted error_rate score for MiddlewareHook."""
        cor_poev_middle_raw = (self.error_rate_poev * weight) + 2.1
        cor_poev_middle_clamped = max(9.0, min(137.0, cor_poev_middle_raw))
        return round(cor_poev_middle_clamped, 4)

    def validate_middleware_hook_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook policy_evaluator invariants and error_rate bounds [9.0, 137.0]."""
        cor_poev_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_poev_middle_issues.append("COR-poev-04: missing middleware_hook_id")
        if self.error_rate_poev < 9.0 or self.error_rate_poev > 137.0:
            cor_poev_middle_issues.append(f"COR-poev-04: error_rate={self.error_rate_poev} outside [9.0, 137.0]")
        if self.core_poev_stage not in COR_POLICY_EVALUATOR_STATES:
            cor_poev_middle_issues.append(f"COR-poev-04: invalid stage {self.core_poev_stage}")
        return len(cor_poev_middle_issues) == 0, cor_poev_middle_issues


class CorePolicyEvaluatorMiddlewareHookProcessor:
    """Institutional Policy Evaluator processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 137
    COR_MIDDLEWARE_HOOK_FACTOR = 1.76

    def __init__(self):
        self._cor_poev_middle_registry: Dict[str, CorePolicyEvaluatorMiddlewareHookRecord] = {}
        self._cor_poev_middle_audit: List[str] = []

    def upsert_middleware_hook_poev(self, rec_id: str, value: float, stage: str = "DRAINING") -> CorePolicyEvaluatorMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in policy_evaluator."""
        cor_poev_middle_rec = CorePolicyEvaluatorMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_poev_stage=stage,
            error_rate_poev=float(value),
        )
        self._cor_poev_middle_registry[rec_id] = cor_poev_middle_rec
        self._cor_poev_middle_audit.append(f"COR:poev:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_poev_middle_rec

    def entropy_middleware_hook_buckets(self, cor_poev_middle_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for MiddlewareHook."""
        if not cor_poev_middle_points:
            return {"entity": "MiddlewareHook", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        cor_poev_middle_lo, cor_poev_middle_hi = min(cor_poev_middle_points), max(cor_poev_middle_points)
        cor_poev_middle_span = (cor_poev_middle_hi - cor_poev_middle_lo) or 1.0
        cor_poev_middle_hist = [0] * bins
        for cor_poev_middle_p in cor_poev_middle_points:
            cor_poev_middle_bi = min(bins - 1, int(((cor_poev_middle_p - cor_poev_middle_lo) / cor_poev_middle_span) * bins))
            cor_poev_middle_hist[cor_poev_middle_bi] += 1
        cor_poev_middle_tot = float(len(cor_poev_middle_points))
        cor_poev_middle_ent = -sum((c / cor_poev_middle_tot) * math.log2(c / cor_poev_middle_tot) for c in cor_poev_middle_hist if c > 0)
        return {
            "entity": "MiddlewareHook",
            "bins": cor_poev_middle_hist,
            "entropy": round(cor_poev_middle_ent, 4),
        }

    def filter_middleware_hook_above_poev(self, min_error_rate: float = 19.5) -> List[CorePolicyEvaluatorMiddlewareHookRecord]:
        """Return MiddlewareHook records in policy_evaluator where error_rate_poev >= threshold."""
        return [r for r in self._cor_poev_middle_registry.values() if r.error_rate_poev >= min_error_rate]

    def export_middleware_hook_snapshot_poev(self) -> str:
        """Serialize MiddlewareHook policy_evaluator registry state as JSON snapshot."""
        cor_poev_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_poev_stage,
                "error_rate": r.error_rate_poev,
                "score": r.compute_middleware_hook_score_poev(),
            }
            for r in self._cor_poev_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "policy_evaluator", "entity": "MiddlewareHook", "rows": cor_poev_middle_rows}, indent=2)

@dataclass
class CorePolicyEvaluatorSecurityTokenRecord:
    """Institutional Policy Evaluator record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_poev_stage: str = "BOOTED"
    pool_util_poev: float = 20.1
    cor_poev_securi_tags: List[str] = field(default_factory=lambda: ["COR", "poev", "security_token"])
    cor_poev_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_poev(self, weight: float = 1.08) -> float:
        """Evaluate poev weighted pool_util score for SecurityToken."""
        cor_poev_securi_raw = (self.pool_util_poev * weight) + 0.1
        cor_poev_securi_clamped = max(20.0, min(166.0, cor_poev_securi_raw))
        return round(cor_poev_securi_clamped, 4)

    def validate_security_token_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken policy_evaluator invariants and pool_util bounds [20.0, 166.0]."""
        cor_poev_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_poev_securi_issues.append("COR-poev-05: missing security_token_id")
        if self.pool_util_poev < 20.0 or self.pool_util_poev > 166.0:
            cor_poev_securi_issues.append(f"COR-poev-05: pool_util={self.pool_util_poev} outside [20.0, 166.0]")
        if self.core_poev_stage not in COR_POLICY_EVALUATOR_STATES:
            cor_poev_securi_issues.append(f"COR-poev-05: invalid stage {self.core_poev_stage}")
        return len(cor_poev_securi_issues) == 0, cor_poev_securi_issues


class CorePolicyEvaluatorSecurityTokenProcessor:
    """Institutional Policy Evaluator processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 166
    COR_SECURITY_TOKEN_FACTOR = 1.08

    def __init__(self):
        self._cor_poev_securi_registry: Dict[str, CorePolicyEvaluatorSecurityTokenRecord] = {}
        self._cor_poev_securi_audit: List[str] = []

    def upsert_security_token_poev(self, rec_id: str, value: float, stage: str = "BOOTED") -> CorePolicyEvaluatorSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in policy_evaluator."""
        cor_poev_securi_rec = CorePolicyEvaluatorSecurityTokenRecord(
            security_token_id=rec_id,
            core_poev_stage=stage,
            pool_util_poev=float(value),
        )
        self._cor_poev_securi_registry[rec_id] = cor_poev_securi_rec
        self._cor_poev_securi_audit.append(f"COR:poev:SecurityToken:{rec_id}={value:.2f}")
        return cor_poev_securi_rec

    def evaluate_security_token_cohort(self, cor_poev_securi_samples: List[float]) -> Dict[str, Any]:
        """Compute SecurityToken cohort dispersion and z-score outlier count."""
        if not cor_poev_securi_samples:
            return {"entity": "SecurityToken", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        cor_poev_securi_scaled = [round((v * self.COR_SECURITY_TOKEN_FACTOR) + 0.1, 4) for v in cor_poev_securi_samples]
        cor_poev_securi_n = len(cor_poev_securi_scaled)
        cor_poev_securi_mean = sum(cor_poev_securi_scaled) / float(cor_poev_securi_n)
        cor_poev_securi_var = sum((x - cor_poev_securi_mean) ** 2 for x in cor_poev_securi_scaled) / float(cor_poev_securi_n)
        cor_poev_securi_std = math.sqrt(cor_poev_securi_var) or 1e-6
        cor_poev_securi_outliers = sum(1 for x in cor_poev_securi_scaled if abs(x - cor_poev_securi_mean) > 2.0 * cor_poev_securi_std)
        return {
            "entity": "SecurityToken",
            "metric": "pool_util",
            "count": cor_poev_securi_n,
            "mean": round(cor_poev_securi_mean, 4),
            "std_dev": round(cor_poev_securi_std, 4),
            "outliers": cor_poev_securi_outliers,
        }

    def filter_security_token_above_poev(self, min_pool_util: float = 34.0) -> List[CorePolicyEvaluatorSecurityTokenRecord]:
        """Return SecurityToken records in policy_evaluator where pool_util_poev >= threshold."""
        return [r for r in self._cor_poev_securi_registry.values() if r.pool_util_poev >= min_pool_util]

    def export_security_token_snapshot_poev(self) -> str:
        """Serialize SecurityToken policy_evaluator registry state as JSON snapshot."""
        cor_poev_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_poev_stage,
                "pool_util": r.pool_util_poev,
                "score": r.compute_security_token_score_poev(),
            }
            for r in self._cor_poev_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "policy_evaluator", "entity": "SecurityToken", "rows": cor_poev_securi_rows}, indent=2)

@dataclass
class CorePolicyEvaluatorHealthProbeRecord:
    """Institutional Policy Evaluator record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_poev_stage: str = "READY"
    latency_ms_poev: float = 8.8
    cor_poev_health_tags: List[str] = field(default_factory=lambda: ["COR", "poev", "health_probe"])
    cor_poev_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_poev(self, weight: float = 1.25) -> float:
        """Evaluate poev weighted latency_ms score for HealthProbe."""
        cor_poev_health_raw = (self.latency_ms_poev * weight) + 2.8
        cor_poev_health_clamped = max(6.0, min(195.0, cor_poev_health_raw))
        return round(cor_poev_health_clamped, 4)

    def validate_health_probe_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe policy_evaluator invariants and latency_ms bounds [6.0, 195.0]."""
        cor_poev_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_poev_health_issues.append("COR-poev-06: missing health_probe_id")
        if self.latency_ms_poev < 6.0 or self.latency_ms_poev > 195.0:
            cor_poev_health_issues.append(f"COR-poev-06: latency_ms={self.latency_ms_poev} outside [6.0, 195.0]")
        if self.core_poev_stage not in COR_POLICY_EVALUATOR_STATES:
            cor_poev_health_issues.append(f"COR-poev-06: invalid stage {self.core_poev_stage}")
        return len(cor_poev_health_issues) == 0, cor_poev_health_issues


class CorePolicyEvaluatorHealthProbeProcessor:
    """Institutional Policy Evaluator processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 195
    COR_HEALTH_PROBE_FACTOR = 1.25

    def __init__(self):
        self._cor_poev_health_registry: Dict[str, CorePolicyEvaluatorHealthProbeRecord] = {}
        self._cor_poev_health_audit: List[str] = []

    def upsert_health_probe_poev(self, rec_id: str, value: float, stage: str = "READY") -> CorePolicyEvaluatorHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in policy_evaluator."""
        cor_poev_health_rec = CorePolicyEvaluatorHealthProbeRecord(
            health_probe_id=rec_id,
            core_poev_stage=stage,
            latency_ms_poev=float(value),
        )
        self._cor_poev_health_registry[rec_id] = cor_poev_health_rec
        self._cor_poev_health_audit.append(f"COR:poev:HealthProbe:{rec_id}={value:.2f}")
        return cor_poev_health_rec

    def smooth_health_probe_series(self, cor_poev_health_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over HealthProbe latency_ms time series."""
        if not cor_poev_health_series:
            return {"entity": "HealthProbe", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        cor_poev_health_ema = cor_poev_health_series[0] * self.COR_HEALTH_PROBE_FACTOR
        cor_poev_health_prev = cor_poev_health_ema
        for cor_poev_health_pt in cor_poev_health_series[1:]:
            cor_poev_health_prev = cor_poev_health_ema
            cor_poev_health_adj = (cor_poev_health_pt * self.COR_HEALTH_PROBE_FACTOR) + 2.8
            cor_poev_health_ema = (alpha * cor_poev_health_adj) + ((1.0 - alpha) * cor_poev_health_ema)
        return {
            "entity": "HealthProbe",
            "metric": "latency_ms",
            "ema": round(cor_poev_health_ema, 4),
            "slope": round(cor_poev_health_ema - cor_poev_health_prev, 4),
        }

    def filter_health_probe_above_poev(self, min_latency_ms: float = 23.5) -> List[CorePolicyEvaluatorHealthProbeRecord]:
        """Return HealthProbe records in policy_evaluator where latency_ms_poev >= threshold."""
        return [r for r in self._cor_poev_health_registry.values() if r.latency_ms_poev >= min_latency_ms]

    def export_health_probe_snapshot_poev(self) -> str:
        """Serialize HealthProbe policy_evaluator registry state as JSON snapshot."""
        cor_poev_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_poev_stage,
                "latency_ms": r.latency_ms_poev,
                "score": r.compute_health_probe_score_poev(),
            }
            for r in self._cor_poev_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "policy_evaluator", "entity": "HealthProbe", "rows": cor_poev_health_rows}, indent=2)
