"""Enterprise LMS Core: Business Invariant Validator.

Domain Code: COR | Module: core.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for SessionScope, TenantContext, and BaseEntity.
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

COR_VALIDATION_PIPELINE_VERSION = "2.6.1"
COR_VALIDATION_PIPELINE_SEED = 401
COR_VALIDATION_PIPELINE_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_VALIDATION_PIPELINE_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreValidationPipelineDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.26
    latency_ms: float = 1.55
    uptime_pct: float = 51.0
    error_rate: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_validation_pipeline_401"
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

class CoreValidationPipelineService:
    """Specialized Business Invariant Validator controller for Core (COR)."""

    def __init__(self, capacity: int = 101):
        self.capacity = capacity
        self._core_validation_pipeline_items: Dict[str, CoreValidationPipelineDescriptor] = {}
        self._core_validation_pipeline_events: List[str] = []

    def register_session_scope_cor(self, item: CoreValidationPipelineDescriptor) -> CoreValidationPipelineDescriptor:
        """Register SessionScope descriptor inside Core validation_pipeline."""
        uid = item.core_uid
        self._core_validation_pipeline_items[uid] = item
        self._core_validation_pipeline_events.append(f"COR:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_tenant_context_cor(self) -> Dict[str, Any]:
        """Summarize pool_util and latency_ms across registered TenantContext records."""
        items = list(self._core_validation_pipeline_items.values())
        if not items:
            return {"domain": "core", "archetype": "validation_pipeline", "count": 0, "pool_util_avg": 0.0}
        avg_m0 = sum(getattr(it, "pool_util", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "latency_ms", 0.0) for it in items) / len(items)
        return {
            "domain": "core",
            "archetype": "validation_pipeline",
            "count": len(items),
            "pool_util_avg": round(avg_m0, 4),
            "latency_ms_avg": round(avg_m1, 4),
        }

@dataclass
class CoreValidationPipelineSessionScopeRecord:
    """Business Invariant Validator record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_vapi_stage: str = "BOOTED"
    pool_util_vapi: float = 4.8
    cor_vapi_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "vapi", "session_scope"])
    cor_vapi_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_vapi(self, weight: float = 1.61) -> float:
        """Evaluate vapi weighted pool_util score for SessionScope."""
        cor_vapi_sessio_raw = (self.pool_util_vapi * weight) + 2.8
        cor_vapi_sessio_clamped = max(2.0, min(151.0, cor_vapi_sessio_raw))
        return round(cor_vapi_sessio_clamped, 4)

    def validate_session_scope_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope validation_pipeline invariants and pool_util bounds [2.0, 151.0]."""
        cor_vapi_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_vapi_sessio_issues.append("COR-vapi-01: missing session_scope_id")
        if self.pool_util_vapi < 2.0 or self.pool_util_vapi > 151.0:
            cor_vapi_sessio_issues.append(f"COR-vapi-01: pool_util={self.pool_util_vapi} outside [2.0, 151.0]")
        if self.core_vapi_stage not in COR_VALIDATION_PIPELINE_STATES:
            cor_vapi_sessio_issues.append(f"COR-vapi-01: invalid stage {self.core_vapi_stage}")
        return len(cor_vapi_sessio_issues) == 0, cor_vapi_sessio_issues


class CoreValidationPipelineSessionScopeProcessor:
    """Business Invariant Validator processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 151
    COR_SESSION_SCOPE_FACTOR = 1.61

    def __init__(self):
        self._cor_vapi_sessio_registry: Dict[str, CoreValidationPipelineSessionScopeRecord] = {}
        self._cor_vapi_sessio_audit: List[str] = []

    def upsert_session_scope_vapi(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreValidationPipelineSessionScopeRecord:
        """Create or update SessionScope record with pool_util in validation_pipeline."""
        cor_vapi_sessio_rec = CoreValidationPipelineSessionScopeRecord(
            session_scope_id=rec_id,
            core_vapi_stage=stage,
            pool_util_vapi=float(value),
        )
        self._cor_vapi_sessio_registry[rec_id] = cor_vapi_sessio_rec
        self._cor_vapi_sessio_audit.append(f"COR:vapi:SessionScope:{rec_id}={value:.2f}")
        return cor_vapi_sessio_rec

    def entropy_session_scope_buckets(self, cor_vapi_sessio_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SessionScope."""
        if not cor_vapi_sessio_points:
            return {"entity": "SessionScope", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        cor_vapi_sessio_lo, cor_vapi_sessio_hi = min(cor_vapi_sessio_points), max(cor_vapi_sessio_points)
        cor_vapi_sessio_span = (cor_vapi_sessio_hi - cor_vapi_sessio_lo) or 1.0
        cor_vapi_sessio_hist = [0] * bins
        for cor_vapi_sessio_p in cor_vapi_sessio_points:
            cor_vapi_sessio_bi = min(bins - 1, int(((cor_vapi_sessio_p - cor_vapi_sessio_lo) / cor_vapi_sessio_span) * bins))
            cor_vapi_sessio_hist[cor_vapi_sessio_bi] += 1
        cor_vapi_sessio_tot = float(len(cor_vapi_sessio_points))
        cor_vapi_sessio_ent = -sum((c / cor_vapi_sessio_tot) * math.log2(c / cor_vapi_sessio_tot) for c in cor_vapi_sessio_hist if c > 0)
        return {
            "entity": "SessionScope",
            "bins": cor_vapi_sessio_hist,
            "entropy": round(cor_vapi_sessio_ent, 4),
        }

    def filter_session_scope_above_vapi(self, min_pool_util: float = 2.0) -> List[CoreValidationPipelineSessionScopeRecord]:
        """Return SessionScope records in validation_pipeline where pool_util_vapi >= threshold."""
        return [r for r in self._cor_vapi_sessio_registry.values() if r.pool_util_vapi >= min_pool_util]

    def export_session_scope_snapshot_vapi(self) -> str:
        """Serialize SessionScope validation_pipeline registry state as JSON snapshot."""
        cor_vapi_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_vapi_stage,
                "pool_util": r.pool_util_vapi,
                "score": r.compute_session_scope_score_vapi(),
            }
            for r in self._cor_vapi_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "validation_pipeline", "entity": "SessionScope", "rows": cor_vapi_sessio_rows}, indent=2)

@dataclass
class CoreValidationPipelineTenantContextRecord:
    """Business Invariant Validator record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_vapi_stage: str = "READY"
    latency_ms_vapi: float = 13.6
    cor_vapi_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "vapi", "tenant_context"])
    cor_vapi_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_vapi(self, weight: float = 1.78) -> float:
        """Evaluate vapi weighted latency_ms score for TenantContext."""
        cor_vapi_tenant_raw = (self.latency_ms_vapi * weight) + 0.6
        cor_vapi_tenant_clamped = max(13.0, min(180.0, cor_vapi_tenant_raw))
        return round(cor_vapi_tenant_clamped, 4)

    def validate_tenant_context_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext validation_pipeline invariants and latency_ms bounds [13.0, 180.0]."""
        cor_vapi_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_vapi_tenant_issues.append("COR-vapi-02: missing tenant_context_id")
        if self.latency_ms_vapi < 13.0 or self.latency_ms_vapi > 180.0:
            cor_vapi_tenant_issues.append(f"COR-vapi-02: latency_ms={self.latency_ms_vapi} outside [13.0, 180.0]")
        if self.core_vapi_stage not in COR_VALIDATION_PIPELINE_STATES:
            cor_vapi_tenant_issues.append(f"COR-vapi-02: invalid stage {self.core_vapi_stage}")
        return len(cor_vapi_tenant_issues) == 0, cor_vapi_tenant_issues


class CoreValidationPipelineTenantContextProcessor:
    """Business Invariant Validator processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 180
    COR_TENANT_CONTEXT_FACTOR = 1.78

    def __init__(self):
        self._cor_vapi_tenant_registry: Dict[str, CoreValidationPipelineTenantContextRecord] = {}
        self._cor_vapi_tenant_audit: List[str] = []

    def upsert_tenant_context_vapi(self, rec_id: str, value: float, stage: str = "READY") -> CoreValidationPipelineTenantContextRecord:
        """Create or update TenantContext record with latency_ms in validation_pipeline."""
        cor_vapi_tenant_rec = CoreValidationPipelineTenantContextRecord(
            tenant_context_id=rec_id,
            core_vapi_stage=stage,
            latency_ms_vapi=float(value),
        )
        self._cor_vapi_tenant_registry[rec_id] = cor_vapi_tenant_rec
        self._cor_vapi_tenant_audit.append(f"COR:vapi:TenantContext:{rec_id}={value:.2f}")
        return cor_vapi_tenant_rec

    def evaluate_tenant_context_cohort(self, cor_vapi_tenant_samples: List[float]) -> Dict[str, Any]:
        """Compute TenantContext cohort dispersion and z-score outlier count."""
        if not cor_vapi_tenant_samples:
            return {"entity": "TenantContext", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        cor_vapi_tenant_scaled = [round((v * self.COR_TENANT_CONTEXT_FACTOR) + 0.6, 4) for v in cor_vapi_tenant_samples]
        cor_vapi_tenant_n = len(cor_vapi_tenant_scaled)
        cor_vapi_tenant_mean = sum(cor_vapi_tenant_scaled) / float(cor_vapi_tenant_n)
        cor_vapi_tenant_var = sum((x - cor_vapi_tenant_mean) ** 2 for x in cor_vapi_tenant_scaled) / float(cor_vapi_tenant_n)
        cor_vapi_tenant_std = math.sqrt(cor_vapi_tenant_var) or 1e-6
        cor_vapi_tenant_outliers = sum(1 for x in cor_vapi_tenant_scaled if abs(x - cor_vapi_tenant_mean) > 2.0 * cor_vapi_tenant_std)
        return {
            "entity": "TenantContext",
            "metric": "latency_ms",
            "count": cor_vapi_tenant_n,
            "mean": round(cor_vapi_tenant_mean, 4),
            "std_dev": round(cor_vapi_tenant_std, 4),
            "outliers": cor_vapi_tenant_outliers,
        }

    def filter_tenant_context_above_vapi(self, min_latency_ms: float = 16.5) -> List[CoreValidationPipelineTenantContextRecord]:
        """Return TenantContext records in validation_pipeline where latency_ms_vapi >= threshold."""
        return [r for r in self._cor_vapi_tenant_registry.values() if r.latency_ms_vapi >= min_latency_ms]

    def export_tenant_context_snapshot_vapi(self) -> str:
        """Serialize TenantContext validation_pipeline registry state as JSON snapshot."""
        cor_vapi_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_vapi_stage,
                "latency_ms": r.latency_ms_vapi,
                "score": r.compute_tenant_context_score_vapi(),
            }
            for r in self._cor_vapi_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "validation_pipeline", "entity": "TenantContext", "rows": cor_vapi_tenant_rows}, indent=2)

@dataclass
class CoreValidationPipelineBaseEntityRecord:
    """Business Invariant Validator record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_vapi_stage: str = "DEGRADED"
    uptime_pct_vapi: float = 27.1
    cor_vapi_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "vapi", "base_entity"])
    cor_vapi_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_vapi(self, weight: float = 1.1) -> float:
        """Evaluate vapi weighted uptime_pct score for BaseEntity."""
        cor_vapi_base_e_raw = (self.uptime_pct_vapi * weight) + 3.1
        cor_vapi_base_e_clamped = max(24.0, min(59.0, cor_vapi_base_e_raw))
        return round(cor_vapi_base_e_clamped, 4)

    def validate_base_entity_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity validation_pipeline invariants and uptime_pct bounds [24.0, 59.0]."""
        cor_vapi_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_vapi_base_e_issues.append("COR-vapi-03: missing base_entity_id")
        if self.uptime_pct_vapi < 24.0 or self.uptime_pct_vapi > 59.0:
            cor_vapi_base_e_issues.append(f"COR-vapi-03: uptime_pct={self.uptime_pct_vapi} outside [24.0, 59.0]")
        if self.core_vapi_stage not in COR_VALIDATION_PIPELINE_STATES:
            cor_vapi_base_e_issues.append(f"COR-vapi-03: invalid stage {self.core_vapi_stage}")
        return len(cor_vapi_base_e_issues) == 0, cor_vapi_base_e_issues


class CoreValidationPipelineBaseEntityProcessor:
    """Business Invariant Validator processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 59
    COR_BASE_ENTITY_FACTOR = 1.1

    def __init__(self):
        self._cor_vapi_base_e_registry: Dict[str, CoreValidationPipelineBaseEntityRecord] = {}
        self._cor_vapi_base_e_audit: List[str] = []

    def upsert_base_entity_vapi(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreValidationPipelineBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in validation_pipeline."""
        cor_vapi_base_e_rec = CoreValidationPipelineBaseEntityRecord(
            base_entity_id=rec_id,
            core_vapi_stage=stage,
            uptime_pct_vapi=float(value),
        )
        self._cor_vapi_base_e_registry[rec_id] = cor_vapi_base_e_rec
        self._cor_vapi_base_e_audit.append(f"COR:vapi:BaseEntity:{rec_id}={value:.2f}")
        return cor_vapi_base_e_rec

    def smooth_base_entity_series(self, cor_vapi_base_e_series: List[float], alpha: float = 0.58) -> Dict[str, Any]:
        """Apply exponential smoothing over BaseEntity uptime_pct time series."""
        if not cor_vapi_base_e_series:
            return {"entity": "BaseEntity", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        cor_vapi_base_e_ema = cor_vapi_base_e_series[0] * self.COR_BASE_ENTITY_FACTOR
        cor_vapi_base_e_prev = cor_vapi_base_e_ema
        for cor_vapi_base_e_pt in cor_vapi_base_e_series[1:]:
            cor_vapi_base_e_prev = cor_vapi_base_e_ema
            cor_vapi_base_e_adj = (cor_vapi_base_e_pt * self.COR_BASE_ENTITY_FACTOR) + 3.1
            cor_vapi_base_e_ema = (alpha * cor_vapi_base_e_adj) + ((1.0 - alpha) * cor_vapi_base_e_ema)
        return {
            "entity": "BaseEntity",
            "metric": "uptime_pct",
            "ema": round(cor_vapi_base_e_ema, 4),
            "slope": round(cor_vapi_base_e_ema - cor_vapi_base_e_prev, 4),
        }

    def filter_base_entity_above_vapi(self, min_uptime_pct: float = 31.0) -> List[CoreValidationPipelineBaseEntityRecord]:
        """Return BaseEntity records in validation_pipeline where uptime_pct_vapi >= threshold."""
        return [r for r in self._cor_vapi_base_e_registry.values() if r.uptime_pct_vapi >= min_uptime_pct]

    def export_base_entity_snapshot_vapi(self) -> str:
        """Serialize BaseEntity validation_pipeline registry state as JSON snapshot."""
        cor_vapi_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_vapi_stage,
                "uptime_pct": r.uptime_pct_vapi,
                "score": r.compute_base_entity_score_vapi(),
            }
            for r in self._cor_vapi_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "validation_pipeline", "entity": "BaseEntity", "rows": cor_vapi_base_e_rows}, indent=2)

@dataclass
class CoreValidationPipelineMiddlewareHookRecord:
    """Business Invariant Validator record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_vapi_stage: str = "DRAINING"
    error_rate_vapi: float = 10.9
    cor_vapi_middle_tags: List[str] = field(default_factory=lambda: ["COR", "vapi", "middleware_hook"])
    cor_vapi_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_vapi(self, weight: float = 1.27) -> float:
        """Evaluate vapi weighted error_rate score for MiddlewareHook."""
        cor_vapi_middle_raw = (self.error_rate_vapi * weight) + 0.9
        cor_vapi_middle_clamped = max(10.0, min(88.0, cor_vapi_middle_raw))
        return round(cor_vapi_middle_clamped, 4)

    def validate_middleware_hook_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook validation_pipeline invariants and error_rate bounds [10.0, 88.0]."""
        cor_vapi_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_vapi_middle_issues.append("COR-vapi-04: missing middleware_hook_id")
        if self.error_rate_vapi < 10.0 or self.error_rate_vapi > 88.0:
            cor_vapi_middle_issues.append(f"COR-vapi-04: error_rate={self.error_rate_vapi} outside [10.0, 88.0]")
        if self.core_vapi_stage not in COR_VALIDATION_PIPELINE_STATES:
            cor_vapi_middle_issues.append(f"COR-vapi-04: invalid stage {self.core_vapi_stage}")
        return len(cor_vapi_middle_issues) == 0, cor_vapi_middle_issues


class CoreValidationPipelineMiddlewareHookProcessor:
    """Business Invariant Validator processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 88
    COR_MIDDLEWARE_HOOK_FACTOR = 1.27

    def __init__(self):
        self._cor_vapi_middle_registry: Dict[str, CoreValidationPipelineMiddlewareHookRecord] = {}
        self._cor_vapi_middle_audit: List[str] = []

    def upsert_middleware_hook_vapi(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreValidationPipelineMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in validation_pipeline."""
        cor_vapi_middle_rec = CoreValidationPipelineMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_vapi_stage=stage,
            error_rate_vapi=float(value),
        )
        self._cor_vapi_middle_registry[rec_id] = cor_vapi_middle_rec
        self._cor_vapi_middle_audit.append(f"COR:vapi:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_vapi_middle_rec

    def quantiles_middleware_hook_band(self, cor_vapi_middle_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MiddlewareHook error_rate."""
        if not cor_vapi_middle_values:
            return {"entity": "MiddlewareHook", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_vapi_middle_sorted = sorted(round(v * self.COR_MIDDLEWARE_HOOK_FACTOR + 0.9, 4) for v in cor_vapi_middle_values)
        cor_vapi_middle_k = len(cor_vapi_middle_sorted) - 1
        cor_vapi_middle_p25 = cor_vapi_middle_sorted[int(0.25 * cor_vapi_middle_k)]
        cor_vapi_middle_p50 = cor_vapi_middle_sorted[int(0.50 * cor_vapi_middle_k)]
        cor_vapi_middle_p90 = cor_vapi_middle_sorted[int(0.90 * cor_vapi_middle_k)]
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "p25": cor_vapi_middle_p25,
            "p50": cor_vapi_middle_p50,
            "p90": cor_vapi_middle_p90,
        }

    def filter_middleware_hook_above_vapi(self, min_error_rate: float = 20.5) -> List[CoreValidationPipelineMiddlewareHookRecord]:
        """Return MiddlewareHook records in validation_pipeline where error_rate_vapi >= threshold."""
        return [r for r in self._cor_vapi_middle_registry.values() if r.error_rate_vapi >= min_error_rate]

    def export_middleware_hook_snapshot_vapi(self) -> str:
        """Serialize MiddlewareHook validation_pipeline registry state as JSON snapshot."""
        cor_vapi_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_vapi_stage,
                "error_rate": r.error_rate_vapi,
                "score": r.compute_middleware_hook_score_vapi(),
            }
            for r in self._cor_vapi_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "validation_pipeline", "entity": "MiddlewareHook", "rows": cor_vapi_middle_rows}, indent=2)

@dataclass
class CoreValidationPipelineSecurityTokenRecord:
    """Business Invariant Validator record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_vapi_stage: str = "BOOTED"
    pool_util_vapi: float = 24.4
    cor_vapi_securi_tags: List[str] = field(default_factory=lambda: ["COR", "vapi", "security_token"])
    cor_vapi_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_vapi(self, weight: float = 1.44) -> float:
        """Evaluate vapi weighted pool_util score for SecurityToken."""
        cor_vapi_securi_raw = (self.pool_util_vapi * weight) + 3.4
        cor_vapi_securi_clamped = max(21.0, min(117.0, cor_vapi_securi_raw))
        return round(cor_vapi_securi_clamped, 4)

    def validate_security_token_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken validation_pipeline invariants and pool_util bounds [21.0, 117.0]."""
        cor_vapi_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_vapi_securi_issues.append("COR-vapi-05: missing security_token_id")
        if self.pool_util_vapi < 21.0 or self.pool_util_vapi > 117.0:
            cor_vapi_securi_issues.append(f"COR-vapi-05: pool_util={self.pool_util_vapi} outside [21.0, 117.0]")
        if self.core_vapi_stage not in COR_VALIDATION_PIPELINE_STATES:
            cor_vapi_securi_issues.append(f"COR-vapi-05: invalid stage {self.core_vapi_stage}")
        return len(cor_vapi_securi_issues) == 0, cor_vapi_securi_issues


class CoreValidationPipelineSecurityTokenProcessor:
    """Business Invariant Validator processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 117
    COR_SECURITY_TOKEN_FACTOR = 1.44

    def __init__(self):
        self._cor_vapi_securi_registry: Dict[str, CoreValidationPipelineSecurityTokenRecord] = {}
        self._cor_vapi_securi_audit: List[str] = []

    def upsert_security_token_vapi(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreValidationPipelineSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in validation_pipeline."""
        cor_vapi_securi_rec = CoreValidationPipelineSecurityTokenRecord(
            security_token_id=rec_id,
            core_vapi_stage=stage,
            pool_util_vapi=float(value),
        )
        self._cor_vapi_securi_registry[rec_id] = cor_vapi_securi_rec
        self._cor_vapi_securi_audit.append(f"COR:vapi:SecurityToken:{rec_id}={value:.2f}")
        return cor_vapi_securi_rec

    def audit_security_token_drift(self, cor_vapi_securi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SecurityToken threshold drift and integrity digest."""
        cor_vapi_securi_breaches = [x for x in cor_vapi_securi_obs if x < 21.0 or x > 117.0]
        cor_vapi_securi_digest_src = f"COR:vapi:SecurityToken:{len(cor_vapi_securi_obs)}:{len(cor_vapi_securi_breaches)}"
        cor_vapi_securi_digest = hashlib.sha256(cor_vapi_securi_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_vapi_securi_ratio = round(len(cor_vapi_securi_breaches) / float(len(cor_vapi_securi_obs)), 4) if cor_vapi_securi_obs else 0.0
        return {
            "entity": "SecurityToken",
            "total": len(cor_vapi_securi_obs),
            "breaches": len(cor_vapi_securi_breaches),
            "breach_ratio": cor_vapi_securi_ratio,
            "digest": cor_vapi_securi_digest,
        }

    def filter_security_token_above_vapi(self, min_pool_util: float = 35.0) -> List[CoreValidationPipelineSecurityTokenRecord]:
        """Return SecurityToken records in validation_pipeline where pool_util_vapi >= threshold."""
        return [r for r in self._cor_vapi_securi_registry.values() if r.pool_util_vapi >= min_pool_util]

    def export_security_token_snapshot_vapi(self) -> str:
        """Serialize SecurityToken validation_pipeline registry state as JSON snapshot."""
        cor_vapi_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_vapi_stage,
                "pool_util": r.pool_util_vapi,
                "score": r.compute_security_token_score_vapi(),
            }
            for r in self._cor_vapi_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "validation_pipeline", "entity": "SecurityToken", "rows": cor_vapi_securi_rows}, indent=2)

@dataclass
class CoreValidationPipelineHealthProbeRecord:
    """Business Invariant Validator record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_vapi_stage: str = "READY"
    latency_ms_vapi: float = 8.2
    cor_vapi_health_tags: List[str] = field(default_factory=lambda: ["COR", "vapi", "health_probe"])
    cor_vapi_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_vapi(self, weight: float = 1.61) -> float:
        """Evaluate vapi weighted latency_ms score for HealthProbe."""
        cor_vapi_health_raw = (self.latency_ms_vapi * weight) + 1.2
        cor_vapi_health_clamped = max(7.0, min(146.0, cor_vapi_health_raw))
        return round(cor_vapi_health_clamped, 4)

    def validate_health_probe_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe validation_pipeline invariants and latency_ms bounds [7.0, 146.0]."""
        cor_vapi_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_vapi_health_issues.append("COR-vapi-06: missing health_probe_id")
        if self.latency_ms_vapi < 7.0 or self.latency_ms_vapi > 146.0:
            cor_vapi_health_issues.append(f"COR-vapi-06: latency_ms={self.latency_ms_vapi} outside [7.0, 146.0]")
        if self.core_vapi_stage not in COR_VALIDATION_PIPELINE_STATES:
            cor_vapi_health_issues.append(f"COR-vapi-06: invalid stage {self.core_vapi_stage}")
        return len(cor_vapi_health_issues) == 0, cor_vapi_health_issues


class CoreValidationPipelineHealthProbeProcessor:
    """Business Invariant Validator processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 146
    COR_HEALTH_PROBE_FACTOR = 1.61

    def __init__(self):
        self._cor_vapi_health_registry: Dict[str, CoreValidationPipelineHealthProbeRecord] = {}
        self._cor_vapi_health_audit: List[str] = []

    def upsert_health_probe_vapi(self, rec_id: str, value: float, stage: str = "READY") -> CoreValidationPipelineHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in validation_pipeline."""
        cor_vapi_health_rec = CoreValidationPipelineHealthProbeRecord(
            health_probe_id=rec_id,
            core_vapi_stage=stage,
            latency_ms_vapi=float(value),
        )
        self._cor_vapi_health_registry[rec_id] = cor_vapi_health_rec
        self._cor_vapi_health_audit.append(f"COR:vapi:HealthProbe:{rec_id}={value:.2f}")
        return cor_vapi_health_rec

    def entropy_health_probe_buckets(self, cor_vapi_health_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for HealthProbe."""
        if not cor_vapi_health_points:
            return {"entity": "HealthProbe", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        cor_vapi_health_lo, cor_vapi_health_hi = min(cor_vapi_health_points), max(cor_vapi_health_points)
        cor_vapi_health_span = (cor_vapi_health_hi - cor_vapi_health_lo) or 1.0
        cor_vapi_health_hist = [0] * bins
        for cor_vapi_health_p in cor_vapi_health_points:
            cor_vapi_health_bi = min(bins - 1, int(((cor_vapi_health_p - cor_vapi_health_lo) / cor_vapi_health_span) * bins))
            cor_vapi_health_hist[cor_vapi_health_bi] += 1
        cor_vapi_health_tot = float(len(cor_vapi_health_points))
        cor_vapi_health_ent = -sum((c / cor_vapi_health_tot) * math.log2(c / cor_vapi_health_tot) for c in cor_vapi_health_hist if c > 0)
        return {
            "entity": "HealthProbe",
            "bins": cor_vapi_health_hist,
            "entropy": round(cor_vapi_health_ent, 4),
        }

    def filter_health_probe_above_vapi(self, min_latency_ms: float = 24.5) -> List[CoreValidationPipelineHealthProbeRecord]:
        """Return HealthProbe records in validation_pipeline where latency_ms_vapi >= threshold."""
        return [r for r in self._cor_vapi_health_registry.values() if r.latency_ms_vapi >= min_latency_ms]

    def export_health_probe_snapshot_vapi(self) -> str:
        """Serialize HealthProbe validation_pipeline registry state as JSON snapshot."""
        cor_vapi_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_vapi_stage,
                "latency_ms": r.latency_ms_vapi,
                "score": r.compute_health_probe_score_vapi(),
            }
            for r in self._cor_vapi_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "validation_pipeline", "entity": "HealthProbe", "rows": cor_vapi_health_rows}, indent=2)
