"""Enterprise LMS Core: REST API Endpoint Controller.

Domain Code: COR | Module: core.rest_controller
Implements request validation, route dispatch, and structured response envelopes for SessionScope, TenantContext, and BaseEntity.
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

COR_REST_CONTROLLER_VERSION = "2.6.6"
COR_REST_CONTROLLER_SEED = 436
COR_REST_CONTROLLER_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_REST_CONTROLLER_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreRestControllerDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.61
    latency_ms: float = 1.8
    uptime_pct: float = 86.0
    error_rate: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_rest_controller_436"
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

class CoreRestControllerService:
    """Specialized REST API Endpoint Controller controller for Core (COR)."""

    def __init__(self, capacity: int = 136):
        self.capacity = capacity
        self._core_rest_controller_items: Dict[str, CoreRestControllerDescriptor] = {}
        self._core_rest_controller_events: List[str] = []

    def register_session_scope_cor(self, item: CoreRestControllerDescriptor) -> CoreRestControllerDescriptor:
        """Register SessionScope descriptor inside Core rest_controller."""
        uid = item.core_uid
        self._core_rest_controller_items[uid] = item
        self._core_rest_controller_events.append(f"COR:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_tenant_context_cor(self) -> Dict[str, Any]:
        """Summarize pool_util and latency_ms across registered TenantContext records."""
        items = list(self._core_rest_controller_items.values())
        if not items:
            return {"domain": "core", "archetype": "rest_controller", "count": 0, "pool_util_avg": 0.0}
        avg_m0 = sum(getattr(it, "pool_util", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "latency_ms", 0.0) for it in items) / len(items)
        return {
            "domain": "core",
            "archetype": "rest_controller",
            "count": len(items),
            "pool_util_avg": round(avg_m0, 4),
            "latency_ms_avg": round(avg_m1, 4),
        }

@dataclass
class CoreRestControllerSessionScopeRecord:
    """REST API Endpoint Controller record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_reco_stage: str = "BOOTED"
    pool_util_reco: float = 15.9
    cor_reco_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "reco", "session_scope"])
    cor_reco_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_reco(self, weight: float = 1.11) -> float:
        """Evaluate reco weighted pool_util score for SessionScope."""
        cor_reco_sessio_raw = (self.pool_util_reco * weight) + 3.9
        cor_reco_sessio_clamped = max(12.0, min(186.0, cor_reco_sessio_raw))
        return round(cor_reco_sessio_clamped, 4)

    def validate_session_scope_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope rest_controller invariants and pool_util bounds [12.0, 186.0]."""
        cor_reco_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_reco_sessio_issues.append("COR-reco-01: missing session_scope_id")
        if self.pool_util_reco < 12.0 or self.pool_util_reco > 186.0:
            cor_reco_sessio_issues.append(f"COR-reco-01: pool_util={self.pool_util_reco} outside [12.0, 186.0]")
        if self.core_reco_stage not in COR_REST_CONTROLLER_STATES:
            cor_reco_sessio_issues.append(f"COR-reco-01: invalid stage {self.core_reco_stage}")
        return len(cor_reco_sessio_issues) == 0, cor_reco_sessio_issues


class CoreRestControllerSessionScopeProcessor:
    """REST API Endpoint Controller processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 186
    COR_SESSION_SCOPE_FACTOR = 1.11

    def __init__(self):
        self._cor_reco_sessio_registry: Dict[str, CoreRestControllerSessionScopeRecord] = {}
        self._cor_reco_sessio_audit: List[str] = []

    def upsert_session_scope_reco(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreRestControllerSessionScopeRecord:
        """Create or update SessionScope record with pool_util in rest_controller."""
        cor_reco_sessio_rec = CoreRestControllerSessionScopeRecord(
            session_scope_id=rec_id,
            core_reco_stage=stage,
            pool_util_reco=float(value),
        )
        self._cor_reco_sessio_registry[rec_id] = cor_reco_sessio_rec
        self._cor_reco_sessio_audit.append(f"COR:reco:SessionScope:{rec_id}={value:.2f}")
        return cor_reco_sessio_rec

    def entropy_session_scope_buckets(self, cor_reco_sessio_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SessionScope."""
        if not cor_reco_sessio_points:
            return {"entity": "SessionScope", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        cor_reco_sessio_lo, cor_reco_sessio_hi = min(cor_reco_sessio_points), max(cor_reco_sessio_points)
        cor_reco_sessio_span = (cor_reco_sessio_hi - cor_reco_sessio_lo) or 1.0
        cor_reco_sessio_hist = [0] * bins
        for cor_reco_sessio_p in cor_reco_sessio_points:
            cor_reco_sessio_bi = min(bins - 1, int(((cor_reco_sessio_p - cor_reco_sessio_lo) / cor_reco_sessio_span) * bins))
            cor_reco_sessio_hist[cor_reco_sessio_bi] += 1
        cor_reco_sessio_tot = float(len(cor_reco_sessio_points))
        cor_reco_sessio_ent = -sum((c / cor_reco_sessio_tot) * math.log2(c / cor_reco_sessio_tot) for c in cor_reco_sessio_hist if c > 0)
        return {
            "entity": "SessionScope",
            "bins": cor_reco_sessio_hist,
            "entropy": round(cor_reco_sessio_ent, 4),
        }

    def filter_session_scope_above_reco(self, min_pool_util: float = 12.0) -> List[CoreRestControllerSessionScopeRecord]:
        """Return SessionScope records in rest_controller where pool_util_reco >= threshold."""
        return [r for r in self._cor_reco_sessio_registry.values() if r.pool_util_reco >= min_pool_util]

    def export_session_scope_snapshot_reco(self) -> str:
        """Serialize SessionScope rest_controller registry state as JSON snapshot."""
        cor_reco_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_reco_stage,
                "pool_util": r.pool_util_reco,
                "score": r.compute_session_scope_score_reco(),
            }
            for r in self._cor_reco_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "rest_controller", "entity": "SessionScope", "rows": cor_reco_sessio_rows}, indent=2)

@dataclass
class CoreRestControllerTenantContextRecord:
    """REST API Endpoint Controller record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_reco_stage: str = "READY"
    latency_ms_reco: float = 23.5
    cor_reco_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "reco", "tenant_context"])
    cor_reco_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_reco(self, weight: float = 1.28) -> float:
        """Evaluate reco weighted latency_ms score for TenantContext."""
        cor_reco_tenant_raw = (self.latency_ms_reco * weight) + 0.5
        cor_reco_tenant_clamped = max(23.0, min(65.0, cor_reco_tenant_raw))
        return round(cor_reco_tenant_clamped, 4)

    def validate_tenant_context_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext rest_controller invariants and latency_ms bounds [23.0, 65.0]."""
        cor_reco_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_reco_tenant_issues.append("COR-reco-02: missing tenant_context_id")
        if self.latency_ms_reco < 23.0 or self.latency_ms_reco > 65.0:
            cor_reco_tenant_issues.append(f"COR-reco-02: latency_ms={self.latency_ms_reco} outside [23.0, 65.0]")
        if self.core_reco_stage not in COR_REST_CONTROLLER_STATES:
            cor_reco_tenant_issues.append(f"COR-reco-02: invalid stage {self.core_reco_stage}")
        return len(cor_reco_tenant_issues) == 0, cor_reco_tenant_issues


class CoreRestControllerTenantContextProcessor:
    """REST API Endpoint Controller processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 65
    COR_TENANT_CONTEXT_FACTOR = 1.28

    def __init__(self):
        self._cor_reco_tenant_registry: Dict[str, CoreRestControllerTenantContextRecord] = {}
        self._cor_reco_tenant_audit: List[str] = []

    def upsert_tenant_context_reco(self, rec_id: str, value: float, stage: str = "READY") -> CoreRestControllerTenantContextRecord:
        """Create or update TenantContext record with latency_ms in rest_controller."""
        cor_reco_tenant_rec = CoreRestControllerTenantContextRecord(
            tenant_context_id=rec_id,
            core_reco_stage=stage,
            latency_ms_reco=float(value),
        )
        self._cor_reco_tenant_registry[rec_id] = cor_reco_tenant_rec
        self._cor_reco_tenant_audit.append(f"COR:reco:TenantContext:{rec_id}={value:.2f}")
        return cor_reco_tenant_rec

    def evaluate_tenant_context_cohort(self, cor_reco_tenant_samples: List[float]) -> Dict[str, Any]:
        """Compute TenantContext cohort dispersion and z-score outlier count."""
        if not cor_reco_tenant_samples:
            return {"entity": "TenantContext", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        cor_reco_tenant_scaled = [round((v * self.COR_TENANT_CONTEXT_FACTOR) + 0.5, 4) for v in cor_reco_tenant_samples]
        cor_reco_tenant_n = len(cor_reco_tenant_scaled)
        cor_reco_tenant_mean = sum(cor_reco_tenant_scaled) / float(cor_reco_tenant_n)
        cor_reco_tenant_var = sum((x - cor_reco_tenant_mean) ** 2 for x in cor_reco_tenant_scaled) / float(cor_reco_tenant_n)
        cor_reco_tenant_std = math.sqrt(cor_reco_tenant_var) or 1e-6
        cor_reco_tenant_outliers = sum(1 for x in cor_reco_tenant_scaled if abs(x - cor_reco_tenant_mean) > 2.0 * cor_reco_tenant_std)
        return {
            "entity": "TenantContext",
            "metric": "latency_ms",
            "count": cor_reco_tenant_n,
            "mean": round(cor_reco_tenant_mean, 4),
            "std_dev": round(cor_reco_tenant_std, 4),
            "outliers": cor_reco_tenant_outliers,
        }

    def filter_tenant_context_above_reco(self, min_latency_ms: float = 26.5) -> List[CoreRestControllerTenantContextRecord]:
        """Return TenantContext records in rest_controller where latency_ms_reco >= threshold."""
        return [r for r in self._cor_reco_tenant_registry.values() if r.latency_ms_reco >= min_latency_ms]

    def export_tenant_context_snapshot_reco(self) -> str:
        """Serialize TenantContext rest_controller registry state as JSON snapshot."""
        cor_reco_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_reco_stage,
                "latency_ms": r.latency_ms_reco,
                "score": r.compute_tenant_context_score_reco(),
            }
            for r in self._cor_reco_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "rest_controller", "entity": "TenantContext", "rows": cor_reco_tenant_rows}, indent=2)

@dataclass
class CoreRestControllerBaseEntityRecord:
    """REST API Endpoint Controller record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_reco_stage: str = "DEGRADED"
    uptime_pct_reco: float = 10.8
    cor_reco_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "reco", "base_entity"])
    cor_reco_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_reco(self, weight: float = 1.45) -> float:
        """Evaluate reco weighted uptime_pct score for BaseEntity."""
        cor_reco_base_e_raw = (self.uptime_pct_reco * weight) + 1.8
        cor_reco_base_e_clamped = max(9.0, min(94.0, cor_reco_base_e_raw))
        return round(cor_reco_base_e_clamped, 4)

    def validate_base_entity_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity rest_controller invariants and uptime_pct bounds [9.0, 94.0]."""
        cor_reco_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_reco_base_e_issues.append("COR-reco-03: missing base_entity_id")
        if self.uptime_pct_reco < 9.0 or self.uptime_pct_reco > 94.0:
            cor_reco_base_e_issues.append(f"COR-reco-03: uptime_pct={self.uptime_pct_reco} outside [9.0, 94.0]")
        if self.core_reco_stage not in COR_REST_CONTROLLER_STATES:
            cor_reco_base_e_issues.append(f"COR-reco-03: invalid stage {self.core_reco_stage}")
        return len(cor_reco_base_e_issues) == 0, cor_reco_base_e_issues


class CoreRestControllerBaseEntityProcessor:
    """REST API Endpoint Controller processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 94
    COR_BASE_ENTITY_FACTOR = 1.45

    def __init__(self):
        self._cor_reco_base_e_registry: Dict[str, CoreRestControllerBaseEntityRecord] = {}
        self._cor_reco_base_e_audit: List[str] = []

    def upsert_base_entity_reco(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreRestControllerBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in rest_controller."""
        cor_reco_base_e_rec = CoreRestControllerBaseEntityRecord(
            base_entity_id=rec_id,
            core_reco_stage=stage,
            uptime_pct_reco=float(value),
        )
        self._cor_reco_base_e_registry[rec_id] = cor_reco_base_e_rec
        self._cor_reco_base_e_audit.append(f"COR:reco:BaseEntity:{rec_id}={value:.2f}")
        return cor_reco_base_e_rec

    def smooth_base_entity_series(self, cor_reco_base_e_series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over BaseEntity uptime_pct time series."""
        if not cor_reco_base_e_series:
            return {"entity": "BaseEntity", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        cor_reco_base_e_ema = cor_reco_base_e_series[0] * self.COR_BASE_ENTITY_FACTOR
        cor_reco_base_e_prev = cor_reco_base_e_ema
        for cor_reco_base_e_pt in cor_reco_base_e_series[1:]:
            cor_reco_base_e_prev = cor_reco_base_e_ema
            cor_reco_base_e_adj = (cor_reco_base_e_pt * self.COR_BASE_ENTITY_FACTOR) + 1.8
            cor_reco_base_e_ema = (alpha * cor_reco_base_e_adj) + ((1.0 - alpha) * cor_reco_base_e_ema)
        return {
            "entity": "BaseEntity",
            "metric": "uptime_pct",
            "ema": round(cor_reco_base_e_ema, 4),
            "slope": round(cor_reco_base_e_ema - cor_reco_base_e_prev, 4),
        }

    def filter_base_entity_above_reco(self, min_uptime_pct: float = 16.0) -> List[CoreRestControllerBaseEntityRecord]:
        """Return BaseEntity records in rest_controller where uptime_pct_reco >= threshold."""
        return [r for r in self._cor_reco_base_e_registry.values() if r.uptime_pct_reco >= min_uptime_pct]

    def export_base_entity_snapshot_reco(self) -> str:
        """Serialize BaseEntity rest_controller registry state as JSON snapshot."""
        cor_reco_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_reco_stage,
                "uptime_pct": r.uptime_pct_reco,
                "score": r.compute_base_entity_score_reco(),
            }
            for r in self._cor_reco_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "rest_controller", "entity": "BaseEntity", "rows": cor_reco_base_e_rows}, indent=2)

@dataclass
class CoreRestControllerMiddlewareHookRecord:
    """REST API Endpoint Controller record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_reco_stage: str = "DRAINING"
    error_rate_reco: float = 23.1
    cor_reco_middle_tags: List[str] = field(default_factory=lambda: ["COR", "reco", "middleware_hook"])
    cor_reco_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_reco(self, weight: float = 1.62) -> float:
        """Evaluate reco weighted error_rate score for MiddlewareHook."""
        cor_reco_middle_raw = (self.error_rate_reco * weight) + 3.1
        cor_reco_middle_clamped = max(20.0, min(123.0, cor_reco_middle_raw))
        return round(cor_reco_middle_clamped, 4)

    def validate_middleware_hook_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook rest_controller invariants and error_rate bounds [20.0, 123.0]."""
        cor_reco_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_reco_middle_issues.append("COR-reco-04: missing middleware_hook_id")
        if self.error_rate_reco < 20.0 or self.error_rate_reco > 123.0:
            cor_reco_middle_issues.append(f"COR-reco-04: error_rate={self.error_rate_reco} outside [20.0, 123.0]")
        if self.core_reco_stage not in COR_REST_CONTROLLER_STATES:
            cor_reco_middle_issues.append(f"COR-reco-04: invalid stage {self.core_reco_stage}")
        return len(cor_reco_middle_issues) == 0, cor_reco_middle_issues


class CoreRestControllerMiddlewareHookProcessor:
    """REST API Endpoint Controller processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 123
    COR_MIDDLEWARE_HOOK_FACTOR = 1.62

    def __init__(self):
        self._cor_reco_middle_registry: Dict[str, CoreRestControllerMiddlewareHookRecord] = {}
        self._cor_reco_middle_audit: List[str] = []

    def upsert_middleware_hook_reco(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreRestControllerMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in rest_controller."""
        cor_reco_middle_rec = CoreRestControllerMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_reco_stage=stage,
            error_rate_reco=float(value),
        )
        self._cor_reco_middle_registry[rec_id] = cor_reco_middle_rec
        self._cor_reco_middle_audit.append(f"COR:reco:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_reco_middle_rec

    def quantiles_middleware_hook_band(self, cor_reco_middle_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MiddlewareHook error_rate."""
        if not cor_reco_middle_values:
            return {"entity": "MiddlewareHook", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_reco_middle_sorted = sorted(round(v * self.COR_MIDDLEWARE_HOOK_FACTOR + 3.1, 4) for v in cor_reco_middle_values)
        cor_reco_middle_k = len(cor_reco_middle_sorted) - 1
        cor_reco_middle_p25 = cor_reco_middle_sorted[int(0.25 * cor_reco_middle_k)]
        cor_reco_middle_p50 = cor_reco_middle_sorted[int(0.50 * cor_reco_middle_k)]
        cor_reco_middle_p90 = cor_reco_middle_sorted[int(0.90 * cor_reco_middle_k)]
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "p25": cor_reco_middle_p25,
            "p50": cor_reco_middle_p50,
            "p90": cor_reco_middle_p90,
        }

    def filter_middleware_hook_above_reco(self, min_error_rate: float = 30.5) -> List[CoreRestControllerMiddlewareHookRecord]:
        """Return MiddlewareHook records in rest_controller where error_rate_reco >= threshold."""
        return [r for r in self._cor_reco_middle_registry.values() if r.error_rate_reco >= min_error_rate]

    def export_middleware_hook_snapshot_reco(self) -> str:
        """Serialize MiddlewareHook rest_controller registry state as JSON snapshot."""
        cor_reco_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_reco_stage,
                "error_rate": r.error_rate_reco,
                "score": r.compute_middleware_hook_score_reco(),
            }
            for r in self._cor_reco_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "rest_controller", "entity": "MiddlewareHook", "rows": cor_reco_middle_rows}, indent=2)

@dataclass
class CoreRestControllerSecurityTokenRecord:
    """REST API Endpoint Controller record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_reco_stage: str = "BOOTED"
    pool_util_reco: float = 10.4
    cor_reco_securi_tags: List[str] = field(default_factory=lambda: ["COR", "reco", "security_token"])
    cor_reco_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_reco(self, weight: float = 1.79) -> float:
        """Evaluate reco weighted pool_util score for SecurityToken."""
        cor_reco_securi_raw = (self.pool_util_reco * weight) + 4.4
        cor_reco_securi_clamped = max(6.0, min(152.0, cor_reco_securi_raw))
        return round(cor_reco_securi_clamped, 4)

    def validate_security_token_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken rest_controller invariants and pool_util bounds [6.0, 152.0]."""
        cor_reco_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_reco_securi_issues.append("COR-reco-05: missing security_token_id")
        if self.pool_util_reco < 6.0 or self.pool_util_reco > 152.0:
            cor_reco_securi_issues.append(f"COR-reco-05: pool_util={self.pool_util_reco} outside [6.0, 152.0]")
        if self.core_reco_stage not in COR_REST_CONTROLLER_STATES:
            cor_reco_securi_issues.append(f"COR-reco-05: invalid stage {self.core_reco_stage}")
        return len(cor_reco_securi_issues) == 0, cor_reco_securi_issues


class CoreRestControllerSecurityTokenProcessor:
    """REST API Endpoint Controller processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 152
    COR_SECURITY_TOKEN_FACTOR = 1.79

    def __init__(self):
        self._cor_reco_securi_registry: Dict[str, CoreRestControllerSecurityTokenRecord] = {}
        self._cor_reco_securi_audit: List[str] = []

    def upsert_security_token_reco(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreRestControllerSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in rest_controller."""
        cor_reco_securi_rec = CoreRestControllerSecurityTokenRecord(
            security_token_id=rec_id,
            core_reco_stage=stage,
            pool_util_reco=float(value),
        )
        self._cor_reco_securi_registry[rec_id] = cor_reco_securi_rec
        self._cor_reco_securi_audit.append(f"COR:reco:SecurityToken:{rec_id}={value:.2f}")
        return cor_reco_securi_rec

    def audit_security_token_drift(self, cor_reco_securi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SecurityToken threshold drift and integrity digest."""
        cor_reco_securi_breaches = [x for x in cor_reco_securi_obs if x < 6.0 or x > 152.0]
        cor_reco_securi_digest_src = f"COR:reco:SecurityToken:{len(cor_reco_securi_obs)}:{len(cor_reco_securi_breaches)}"
        cor_reco_securi_digest = hashlib.sha256(cor_reco_securi_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_reco_securi_ratio = round(len(cor_reco_securi_breaches) / float(len(cor_reco_securi_obs)), 4) if cor_reco_securi_obs else 0.0
        return {
            "entity": "SecurityToken",
            "total": len(cor_reco_securi_obs),
            "breaches": len(cor_reco_securi_breaches),
            "breach_ratio": cor_reco_securi_ratio,
            "digest": cor_reco_securi_digest,
        }

    def filter_security_token_above_reco(self, min_pool_util: float = 20.0) -> List[CoreRestControllerSecurityTokenRecord]:
        """Return SecurityToken records in rest_controller where pool_util_reco >= threshold."""
        return [r for r in self._cor_reco_securi_registry.values() if r.pool_util_reco >= min_pool_util]

    def export_security_token_snapshot_reco(self) -> str:
        """Serialize SecurityToken rest_controller registry state as JSON snapshot."""
        cor_reco_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_reco_stage,
                "pool_util": r.pool_util_reco,
                "score": r.compute_security_token_score_reco(),
            }
            for r in self._cor_reco_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "rest_controller", "entity": "SecurityToken", "rows": cor_reco_securi_rows}, indent=2)

@dataclass
class CoreRestControllerHealthProbeRecord:
    """REST API Endpoint Controller record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_reco_stage: str = "READY"
    latency_ms_reco: float = 18.0
    cor_reco_health_tags: List[str] = field(default_factory=lambda: ["COR", "reco", "health_probe"])
    cor_reco_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_reco(self, weight: float = 1.11) -> float:
        """Evaluate reco weighted latency_ms score for HealthProbe."""
        cor_reco_health_raw = (self.latency_ms_reco * weight) + 1.0
        cor_reco_health_clamped = max(17.0, min(181.0, cor_reco_health_raw))
        return round(cor_reco_health_clamped, 4)

    def validate_health_probe_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe rest_controller invariants and latency_ms bounds [17.0, 181.0]."""
        cor_reco_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_reco_health_issues.append("COR-reco-06: missing health_probe_id")
        if self.latency_ms_reco < 17.0 or self.latency_ms_reco > 181.0:
            cor_reco_health_issues.append(f"COR-reco-06: latency_ms={self.latency_ms_reco} outside [17.0, 181.0]")
        if self.core_reco_stage not in COR_REST_CONTROLLER_STATES:
            cor_reco_health_issues.append(f"COR-reco-06: invalid stage {self.core_reco_stage}")
        return len(cor_reco_health_issues) == 0, cor_reco_health_issues


class CoreRestControllerHealthProbeProcessor:
    """REST API Endpoint Controller processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 181
    COR_HEALTH_PROBE_FACTOR = 1.11

    def __init__(self):
        self._cor_reco_health_registry: Dict[str, CoreRestControllerHealthProbeRecord] = {}
        self._cor_reco_health_audit: List[str] = []

    def upsert_health_probe_reco(self, rec_id: str, value: float, stage: str = "READY") -> CoreRestControllerHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in rest_controller."""
        cor_reco_health_rec = CoreRestControllerHealthProbeRecord(
            health_probe_id=rec_id,
            core_reco_stage=stage,
            latency_ms_reco=float(value),
        )
        self._cor_reco_health_registry[rec_id] = cor_reco_health_rec
        self._cor_reco_health_audit.append(f"COR:reco:HealthProbe:{rec_id}={value:.2f}")
        return cor_reco_health_rec

    def entropy_health_probe_buckets(self, cor_reco_health_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for HealthProbe."""
        if not cor_reco_health_points:
            return {"entity": "HealthProbe", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        cor_reco_health_lo, cor_reco_health_hi = min(cor_reco_health_points), max(cor_reco_health_points)
        cor_reco_health_span = (cor_reco_health_hi - cor_reco_health_lo) or 1.0
        cor_reco_health_hist = [0] * bins
        for cor_reco_health_p in cor_reco_health_points:
            cor_reco_health_bi = min(bins - 1, int(((cor_reco_health_p - cor_reco_health_lo) / cor_reco_health_span) * bins))
            cor_reco_health_hist[cor_reco_health_bi] += 1
        cor_reco_health_tot = float(len(cor_reco_health_points))
        cor_reco_health_ent = -sum((c / cor_reco_health_tot) * math.log2(c / cor_reco_health_tot) for c in cor_reco_health_hist if c > 0)
        return {
            "entity": "HealthProbe",
            "bins": cor_reco_health_hist,
            "entropy": round(cor_reco_health_ent, 4),
        }

    def filter_health_probe_above_reco(self, min_latency_ms: float = 34.5) -> List[CoreRestControllerHealthProbeRecord]:
        """Return HealthProbe records in rest_controller where latency_ms_reco >= threshold."""
        return [r for r in self._cor_reco_health_registry.values() if r.latency_ms_reco >= min_latency_ms]

    def export_health_probe_snapshot_reco(self) -> str:
        """Serialize HealthProbe rest_controller registry state as JSON snapshot."""
        cor_reco_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_reco_stage,
                "latency_ms": r.latency_ms_reco,
                "score": r.compute_health_probe_score_reco(),
            }
            for r in self._cor_reco_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "rest_controller", "entity": "HealthProbe", "rows": cor_reco_health_rows}, indent=2)
