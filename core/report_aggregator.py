"""Enterprise LMS Core: Analytical Report Aggregator.

Domain Code: COR | Module: core.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for SessionScope, TenantContext, and BaseEntity.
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

COR_REPORT_AGGREGATOR_VERSION = "2.6.5"
COR_REPORT_AGGREGATOR_SEED = 415
COR_REPORT_AGGREGATOR_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_REPORT_AGGREGATOR_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreReportAggregatorDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.4
    latency_ms: float = 2.25
    uptime_pct: float = 65.0
    error_rate: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_report_aggregator_415"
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

class CoreReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Core (COR)."""

    def __init__(self, capacity: int = 115):
        self.capacity = capacity
        self._core_report_aggregator_items: Dict[str, CoreReportAggregatorDescriptor] = {}
        self._core_report_aggregator_events: List[str] = []

    def register_session_scope_cor(self, item: CoreReportAggregatorDescriptor) -> CoreReportAggregatorDescriptor:
        """Register SessionScope descriptor inside Core report_aggregator."""
        uid = item.core_uid
        self._core_report_aggregator_items[uid] = item
        self._core_report_aggregator_events.append(f"COR:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_tenant_context_cor(self) -> Dict[str, Any]:
        """Summarize pool_util and latency_ms across registered TenantContext records."""
        items = list(self._core_report_aggregator_items.values())
        if not items:
            return {"domain": "core", "archetype": "report_aggregator", "count": 0, "pool_util_avg": 0.0}
        avg_m0 = sum(getattr(it, "pool_util", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "latency_ms", 0.0) for it in items) / len(items)
        return {
            "domain": "core",
            "archetype": "report_aggregator",
            "count": len(items),
            "pool_util_avg": round(avg_m0, 4),
            "latency_ms_avg": round(avg_m1, 4),
        }

@dataclass
class CoreReportAggregatorSessionScopeRecord:
    """Analytical Report Aggregator record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_reag_stage: str = "BOOTED"
    pool_util_reag: float = 18.3
    cor_reag_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "reag", "session_scope"])
    cor_reag_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_reag(self, weight: float = 1.75) -> float:
        """Evaluate reag weighted pool_util score for SessionScope."""
        cor_reag_sessio_raw = (self.pool_util_reag * weight) + 2.3
        cor_reag_sessio_clamped = max(16.0, min(165.0, cor_reag_sessio_raw))
        return round(cor_reag_sessio_clamped, 4)

    def validate_session_scope_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope report_aggregator invariants and pool_util bounds [16.0, 165.0]."""
        cor_reag_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_reag_sessio_issues.append("COR-reag-01: missing session_scope_id")
        if self.pool_util_reag < 16.0 or self.pool_util_reag > 165.0:
            cor_reag_sessio_issues.append(f"COR-reag-01: pool_util={self.pool_util_reag} outside [16.0, 165.0]")
        if self.core_reag_stage not in COR_REPORT_AGGREGATOR_STATES:
            cor_reag_sessio_issues.append(f"COR-reag-01: invalid stage {self.core_reag_stage}")
        return len(cor_reag_sessio_issues) == 0, cor_reag_sessio_issues


class CoreReportAggregatorSessionScopeProcessor:
    """Analytical Report Aggregator processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 165
    COR_SESSION_SCOPE_FACTOR = 1.75

    def __init__(self):
        self._cor_reag_sessio_registry: Dict[str, CoreReportAggregatorSessionScopeRecord] = {}
        self._cor_reag_sessio_audit: List[str] = []

    def upsert_session_scope_reag(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreReportAggregatorSessionScopeRecord:
        """Create or update SessionScope record with pool_util in report_aggregator."""
        cor_reag_sessio_rec = CoreReportAggregatorSessionScopeRecord(
            session_scope_id=rec_id,
            core_reag_stage=stage,
            pool_util_reag=float(value),
        )
        self._cor_reag_sessio_registry[rec_id] = cor_reag_sessio_rec
        self._cor_reag_sessio_audit.append(f"COR:reag:SessionScope:{rec_id}={value:.2f}")
        return cor_reag_sessio_rec

    def smooth_session_scope_series(self, cor_reag_sessio_series: List[float], alpha: float = 0.7) -> Dict[str, Any]:
        """Apply exponential smoothing over SessionScope pool_util time series."""
        if not cor_reag_sessio_series:
            return {"entity": "SessionScope", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cor_reag_sessio_ema = cor_reag_sessio_series[0] * self.COR_SESSION_SCOPE_FACTOR
        cor_reag_sessio_prev = cor_reag_sessio_ema
        for cor_reag_sessio_pt in cor_reag_sessio_series[1:]:
            cor_reag_sessio_prev = cor_reag_sessio_ema
            cor_reag_sessio_adj = (cor_reag_sessio_pt * self.COR_SESSION_SCOPE_FACTOR) + 2.3
            cor_reag_sessio_ema = (alpha * cor_reag_sessio_adj) + ((1.0 - alpha) * cor_reag_sessio_ema)
        return {
            "entity": "SessionScope",
            "metric": "pool_util",
            "ema": round(cor_reag_sessio_ema, 4),
            "slope": round(cor_reag_sessio_ema - cor_reag_sessio_prev, 4),
        }

    def filter_session_scope_above_reag(self, min_pool_util: float = 16.0) -> List[CoreReportAggregatorSessionScopeRecord]:
        """Return SessionScope records in report_aggregator where pool_util_reag >= threshold."""
        return [r for r in self._cor_reag_sessio_registry.values() if r.pool_util_reag >= min_pool_util]

    def export_session_scope_snapshot_reag(self) -> str:
        """Serialize SessionScope report_aggregator registry state as JSON snapshot."""
        cor_reag_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_reag_stage,
                "pool_util": r.pool_util_reag,
                "score": r.compute_session_scope_score_reag(),
            }
            for r in self._cor_reag_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "report_aggregator", "entity": "SessionScope", "rows": cor_reag_sessio_rows}, indent=2)

@dataclass
class CoreReportAggregatorTenantContextRecord:
    """Analytical Report Aggregator record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_reag_stage: str = "READY"
    latency_ms_reag: float = 3.5
    cor_reag_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "reag", "tenant_context"])
    cor_reag_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_reag(self, weight: float = 1.07) -> float:
        """Evaluate reag weighted latency_ms score for TenantContext."""
        cor_reag_tenant_raw = (self.latency_ms_reag * weight) + 1.5
        cor_reag_tenant_clamped = max(2.0, min(194.0, cor_reag_tenant_raw))
        return round(cor_reag_tenant_clamped, 4)

    def validate_tenant_context_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext report_aggregator invariants and latency_ms bounds [2.0, 194.0]."""
        cor_reag_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_reag_tenant_issues.append("COR-reag-02: missing tenant_context_id")
        if self.latency_ms_reag < 2.0 or self.latency_ms_reag > 194.0:
            cor_reag_tenant_issues.append(f"COR-reag-02: latency_ms={self.latency_ms_reag} outside [2.0, 194.0]")
        if self.core_reag_stage not in COR_REPORT_AGGREGATOR_STATES:
            cor_reag_tenant_issues.append(f"COR-reag-02: invalid stage {self.core_reag_stage}")
        return len(cor_reag_tenant_issues) == 0, cor_reag_tenant_issues


class CoreReportAggregatorTenantContextProcessor:
    """Analytical Report Aggregator processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 194
    COR_TENANT_CONTEXT_FACTOR = 1.07

    def __init__(self):
        self._cor_reag_tenant_registry: Dict[str, CoreReportAggregatorTenantContextRecord] = {}
        self._cor_reag_tenant_audit: List[str] = []

    def upsert_tenant_context_reag(self, rec_id: str, value: float, stage: str = "READY") -> CoreReportAggregatorTenantContextRecord:
        """Create or update TenantContext record with latency_ms in report_aggregator."""
        cor_reag_tenant_rec = CoreReportAggregatorTenantContextRecord(
            tenant_context_id=rec_id,
            core_reag_stage=stage,
            latency_ms_reag=float(value),
        )
        self._cor_reag_tenant_registry[rec_id] = cor_reag_tenant_rec
        self._cor_reag_tenant_audit.append(f"COR:reag:TenantContext:{rec_id}={value:.2f}")
        return cor_reag_tenant_rec

    def quantiles_tenant_context_band(self, cor_reag_tenant_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TenantContext latency_ms."""
        if not cor_reag_tenant_values:
            return {"entity": "TenantContext", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_reag_tenant_sorted = sorted(round(v * self.COR_TENANT_CONTEXT_FACTOR + 1.5, 4) for v in cor_reag_tenant_values)
        cor_reag_tenant_k = len(cor_reag_tenant_sorted) - 1
        cor_reag_tenant_p25 = cor_reag_tenant_sorted[int(0.25 * cor_reag_tenant_k)]
        cor_reag_tenant_p50 = cor_reag_tenant_sorted[int(0.50 * cor_reag_tenant_k)]
        cor_reag_tenant_p90 = cor_reag_tenant_sorted[int(0.90 * cor_reag_tenant_k)]
        return {
            "entity": "TenantContext",
            "metric": "latency_ms",
            "p25": cor_reag_tenant_p25,
            "p50": cor_reag_tenant_p50,
            "p90": cor_reag_tenant_p90,
        }

    def filter_tenant_context_above_reag(self, min_latency_ms: float = 5.5) -> List[CoreReportAggregatorTenantContextRecord]:
        """Return TenantContext records in report_aggregator where latency_ms_reag >= threshold."""
        return [r for r in self._cor_reag_tenant_registry.values() if r.latency_ms_reag >= min_latency_ms]

    def export_tenant_context_snapshot_reag(self) -> str:
        """Serialize TenantContext report_aggregator registry state as JSON snapshot."""
        cor_reag_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_reag_stage,
                "latency_ms": r.latency_ms_reag,
                "score": r.compute_tenant_context_score_reag(),
            }
            for r in self._cor_reag_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "report_aggregator", "entity": "TenantContext", "rows": cor_reag_tenant_rows}, indent=2)

@dataclass
class CoreReportAggregatorBaseEntityRecord:
    """Analytical Report Aggregator record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_reag_stage: str = "DEGRADED"
    uptime_pct_reag: float = 13.7
    cor_reag_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "reag", "base_entity"])
    cor_reag_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_reag(self, weight: float = 1.24) -> float:
        """Evaluate reag weighted uptime_pct score for BaseEntity."""
        cor_reag_base_e_raw = (self.uptime_pct_reag * weight) + 0.7
        cor_reag_base_e_clamped = max(13.0, min(73.0, cor_reag_base_e_raw))
        return round(cor_reag_base_e_clamped, 4)

    def validate_base_entity_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity report_aggregator invariants and uptime_pct bounds [13.0, 73.0]."""
        cor_reag_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_reag_base_e_issues.append("COR-reag-03: missing base_entity_id")
        if self.uptime_pct_reag < 13.0 or self.uptime_pct_reag > 73.0:
            cor_reag_base_e_issues.append(f"COR-reag-03: uptime_pct={self.uptime_pct_reag} outside [13.0, 73.0]")
        if self.core_reag_stage not in COR_REPORT_AGGREGATOR_STATES:
            cor_reag_base_e_issues.append(f"COR-reag-03: invalid stage {self.core_reag_stage}")
        return len(cor_reag_base_e_issues) == 0, cor_reag_base_e_issues


class CoreReportAggregatorBaseEntityProcessor:
    """Analytical Report Aggregator processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 73
    COR_BASE_ENTITY_FACTOR = 1.24

    def __init__(self):
        self._cor_reag_base_e_registry: Dict[str, CoreReportAggregatorBaseEntityRecord] = {}
        self._cor_reag_base_e_audit: List[str] = []

    def upsert_base_entity_reag(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreReportAggregatorBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in report_aggregator."""
        cor_reag_base_e_rec = CoreReportAggregatorBaseEntityRecord(
            base_entity_id=rec_id,
            core_reag_stage=stage,
            uptime_pct_reag=float(value),
        )
        self._cor_reag_base_e_registry[rec_id] = cor_reag_base_e_rec
        self._cor_reag_base_e_audit.append(f"COR:reag:BaseEntity:{rec_id}={value:.2f}")
        return cor_reag_base_e_rec

    def audit_base_entity_drift(self, cor_reag_base_e_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BaseEntity threshold drift and integrity digest."""
        cor_reag_base_e_breaches = [x for x in cor_reag_base_e_obs if x < 13.0 or x > 73.0]
        cor_reag_base_e_digest_src = f"COR:reag:BaseEntity:{len(cor_reag_base_e_obs)}:{len(cor_reag_base_e_breaches)}"
        cor_reag_base_e_digest = hashlib.sha256(cor_reag_base_e_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_reag_base_e_ratio = round(len(cor_reag_base_e_breaches) / float(len(cor_reag_base_e_obs)), 4) if cor_reag_base_e_obs else 0.0
        return {
            "entity": "BaseEntity",
            "total": len(cor_reag_base_e_obs),
            "breaches": len(cor_reag_base_e_breaches),
            "breach_ratio": cor_reag_base_e_ratio,
            "digest": cor_reag_base_e_digest,
        }

    def filter_base_entity_above_reag(self, min_uptime_pct: float = 20.0) -> List[CoreReportAggregatorBaseEntityRecord]:
        """Return BaseEntity records in report_aggregator where uptime_pct_reag >= threshold."""
        return [r for r in self._cor_reag_base_e_registry.values() if r.uptime_pct_reag >= min_uptime_pct]

    def export_base_entity_snapshot_reag(self) -> str:
        """Serialize BaseEntity report_aggregator registry state as JSON snapshot."""
        cor_reag_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_reag_stage,
                "uptime_pct": r.uptime_pct_reag,
                "score": r.compute_base_entity_score_reag(),
            }
            for r in self._cor_reag_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "report_aggregator", "entity": "BaseEntity", "rows": cor_reag_base_e_rows}, indent=2)

@dataclass
class CoreReportAggregatorMiddlewareHookRecord:
    """Analytical Report Aggregator record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_reag_stage: str = "DRAINING"
    error_rate_reag: float = 28.6
    cor_reag_middle_tags: List[str] = field(default_factory=lambda: ["COR", "reag", "middleware_hook"])
    cor_reag_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_reag(self, weight: float = 1.41) -> float:
        """Evaluate reag weighted error_rate score for MiddlewareHook."""
        cor_reag_middle_raw = (self.error_rate_reag * weight) + 4.6
        cor_reag_middle_clamped = max(24.0, min(102.0, cor_reag_middle_raw))
        return round(cor_reag_middle_clamped, 4)

    def validate_middleware_hook_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook report_aggregator invariants and error_rate bounds [24.0, 102.0]."""
        cor_reag_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_reag_middle_issues.append("COR-reag-04: missing middleware_hook_id")
        if self.error_rate_reag < 24.0 or self.error_rate_reag > 102.0:
            cor_reag_middle_issues.append(f"COR-reag-04: error_rate={self.error_rate_reag} outside [24.0, 102.0]")
        if self.core_reag_stage not in COR_REPORT_AGGREGATOR_STATES:
            cor_reag_middle_issues.append(f"COR-reag-04: invalid stage {self.core_reag_stage}")
        return len(cor_reag_middle_issues) == 0, cor_reag_middle_issues


class CoreReportAggregatorMiddlewareHookProcessor:
    """Analytical Report Aggregator processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 102
    COR_MIDDLEWARE_HOOK_FACTOR = 1.41

    def __init__(self):
        self._cor_reag_middle_registry: Dict[str, CoreReportAggregatorMiddlewareHookRecord] = {}
        self._cor_reag_middle_audit: List[str] = []

    def upsert_middleware_hook_reag(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreReportAggregatorMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in report_aggregator."""
        cor_reag_middle_rec = CoreReportAggregatorMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_reag_stage=stage,
            error_rate_reag=float(value),
        )
        self._cor_reag_middle_registry[rec_id] = cor_reag_middle_rec
        self._cor_reag_middle_audit.append(f"COR:reag:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_reag_middle_rec

    def entropy_middleware_hook_buckets(self, cor_reag_middle_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for MiddlewareHook."""
        if not cor_reag_middle_points:
            return {"entity": "MiddlewareHook", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        cor_reag_middle_lo, cor_reag_middle_hi = min(cor_reag_middle_points), max(cor_reag_middle_points)
        cor_reag_middle_span = (cor_reag_middle_hi - cor_reag_middle_lo) or 1.0
        cor_reag_middle_hist = [0] * bins
        for cor_reag_middle_p in cor_reag_middle_points:
            cor_reag_middle_bi = min(bins - 1, int(((cor_reag_middle_p - cor_reag_middle_lo) / cor_reag_middle_span) * bins))
            cor_reag_middle_hist[cor_reag_middle_bi] += 1
        cor_reag_middle_tot = float(len(cor_reag_middle_points))
        cor_reag_middle_ent = -sum((c / cor_reag_middle_tot) * math.log2(c / cor_reag_middle_tot) for c in cor_reag_middle_hist if c > 0)
        return {
            "entity": "MiddlewareHook",
            "bins": cor_reag_middle_hist,
            "entropy": round(cor_reag_middle_ent, 4),
        }

    def filter_middleware_hook_above_reag(self, min_error_rate: float = 34.5) -> List[CoreReportAggregatorMiddlewareHookRecord]:
        """Return MiddlewareHook records in report_aggregator where error_rate_reag >= threshold."""
        return [r for r in self._cor_reag_middle_registry.values() if r.error_rate_reag >= min_error_rate]

    def export_middleware_hook_snapshot_reag(self) -> str:
        """Serialize MiddlewareHook report_aggregator registry state as JSON snapshot."""
        cor_reag_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_reag_stage,
                "error_rate": r.error_rate_reag,
                "score": r.compute_middleware_hook_score_reag(),
            }
            for r in self._cor_reag_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "report_aggregator", "entity": "MiddlewareHook", "rows": cor_reag_middle_rows}, indent=2)

@dataclass
class CoreReportAggregatorSecurityTokenRecord:
    """Analytical Report Aggregator record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_reag_stage: str = "BOOTED"
    pool_util_reag: float = 13.8
    cor_reag_securi_tags: List[str] = field(default_factory=lambda: ["COR", "reag", "security_token"])
    cor_reag_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_reag(self, weight: float = 1.58) -> float:
        """Evaluate reag weighted pool_util score for SecurityToken."""
        cor_reag_securi_raw = (self.pool_util_reag * weight) + 3.8
        cor_reag_securi_clamped = max(10.0, min(131.0, cor_reag_securi_raw))
        return round(cor_reag_securi_clamped, 4)

    def validate_security_token_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken report_aggregator invariants and pool_util bounds [10.0, 131.0]."""
        cor_reag_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_reag_securi_issues.append("COR-reag-05: missing security_token_id")
        if self.pool_util_reag < 10.0 or self.pool_util_reag > 131.0:
            cor_reag_securi_issues.append(f"COR-reag-05: pool_util={self.pool_util_reag} outside [10.0, 131.0]")
        if self.core_reag_stage not in COR_REPORT_AGGREGATOR_STATES:
            cor_reag_securi_issues.append(f"COR-reag-05: invalid stage {self.core_reag_stage}")
        return len(cor_reag_securi_issues) == 0, cor_reag_securi_issues


class CoreReportAggregatorSecurityTokenProcessor:
    """Analytical Report Aggregator processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 131
    COR_SECURITY_TOKEN_FACTOR = 1.58

    def __init__(self):
        self._cor_reag_securi_registry: Dict[str, CoreReportAggregatorSecurityTokenRecord] = {}
        self._cor_reag_securi_audit: List[str] = []

    def upsert_security_token_reag(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreReportAggregatorSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in report_aggregator."""
        cor_reag_securi_rec = CoreReportAggregatorSecurityTokenRecord(
            security_token_id=rec_id,
            core_reag_stage=stage,
            pool_util_reag=float(value),
        )
        self._cor_reag_securi_registry[rec_id] = cor_reag_securi_rec
        self._cor_reag_securi_audit.append(f"COR:reag:SecurityToken:{rec_id}={value:.2f}")
        return cor_reag_securi_rec

    def evaluate_security_token_cohort(self, cor_reag_securi_samples: List[float]) -> Dict[str, Any]:
        """Compute SecurityToken cohort dispersion and z-score outlier count."""
        if not cor_reag_securi_samples:
            return {"entity": "SecurityToken", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        cor_reag_securi_scaled = [round((v * self.COR_SECURITY_TOKEN_FACTOR) + 3.8, 4) for v in cor_reag_securi_samples]
        cor_reag_securi_n = len(cor_reag_securi_scaled)
        cor_reag_securi_mean = sum(cor_reag_securi_scaled) / float(cor_reag_securi_n)
        cor_reag_securi_var = sum((x - cor_reag_securi_mean) ** 2 for x in cor_reag_securi_scaled) / float(cor_reag_securi_n)
        cor_reag_securi_std = math.sqrt(cor_reag_securi_var) or 1e-6
        cor_reag_securi_outliers = sum(1 for x in cor_reag_securi_scaled if abs(x - cor_reag_securi_mean) > 2.0 * cor_reag_securi_std)
        return {
            "entity": "SecurityToken",
            "metric": "pool_util",
            "count": cor_reag_securi_n,
            "mean": round(cor_reag_securi_mean, 4),
            "std_dev": round(cor_reag_securi_std, 4),
            "outliers": cor_reag_securi_outliers,
        }

    def filter_security_token_above_reag(self, min_pool_util: float = 24.0) -> List[CoreReportAggregatorSecurityTokenRecord]:
        """Return SecurityToken records in report_aggregator where pool_util_reag >= threshold."""
        return [r for r in self._cor_reag_securi_registry.values() if r.pool_util_reag >= min_pool_util]

    def export_security_token_snapshot_reag(self) -> str:
        """Serialize SecurityToken report_aggregator registry state as JSON snapshot."""
        cor_reag_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_reag_stage,
                "pool_util": r.pool_util_reag,
                "score": r.compute_security_token_score_reag(),
            }
            for r in self._cor_reag_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "report_aggregator", "entity": "SecurityToken", "rows": cor_reag_securi_rows}, indent=2)

@dataclass
class CoreReportAggregatorHealthProbeRecord:
    """Analytical Report Aggregator record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_reag_stage: str = "READY"
    latency_ms_reag: float = 24.0
    cor_reag_health_tags: List[str] = field(default_factory=lambda: ["COR", "reag", "health_probe"])
    cor_reag_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_reag(self, weight: float = 1.75) -> float:
        """Evaluate reag weighted latency_ms score for HealthProbe."""
        cor_reag_health_raw = (self.latency_ms_reag * weight) + 3.0
        cor_reag_health_clamped = max(21.0, min(160.0, cor_reag_health_raw))
        return round(cor_reag_health_clamped, 4)

    def validate_health_probe_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe report_aggregator invariants and latency_ms bounds [21.0, 160.0]."""
        cor_reag_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_reag_health_issues.append("COR-reag-06: missing health_probe_id")
        if self.latency_ms_reag < 21.0 or self.latency_ms_reag > 160.0:
            cor_reag_health_issues.append(f"COR-reag-06: latency_ms={self.latency_ms_reag} outside [21.0, 160.0]")
        if self.core_reag_stage not in COR_REPORT_AGGREGATOR_STATES:
            cor_reag_health_issues.append(f"COR-reag-06: invalid stage {self.core_reag_stage}")
        return len(cor_reag_health_issues) == 0, cor_reag_health_issues


class CoreReportAggregatorHealthProbeProcessor:
    """Analytical Report Aggregator processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 160
    COR_HEALTH_PROBE_FACTOR = 1.75

    def __init__(self):
        self._cor_reag_health_registry: Dict[str, CoreReportAggregatorHealthProbeRecord] = {}
        self._cor_reag_health_audit: List[str] = []

    def upsert_health_probe_reag(self, rec_id: str, value: float, stage: str = "READY") -> CoreReportAggregatorHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in report_aggregator."""
        cor_reag_health_rec = CoreReportAggregatorHealthProbeRecord(
            health_probe_id=rec_id,
            core_reag_stage=stage,
            latency_ms_reag=float(value),
        )
        self._cor_reag_health_registry[rec_id] = cor_reag_health_rec
        self._cor_reag_health_audit.append(f"COR:reag:HealthProbe:{rec_id}={value:.2f}")
        return cor_reag_health_rec

    def smooth_health_probe_series(self, cor_reag_health_series: List[float], alpha: float = 0.15) -> Dict[str, Any]:
        """Apply exponential smoothing over HealthProbe latency_ms time series."""
        if not cor_reag_health_series:
            return {"entity": "HealthProbe", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cor_reag_health_ema = cor_reag_health_series[0] * self.COR_HEALTH_PROBE_FACTOR
        cor_reag_health_prev = cor_reag_health_ema
        for cor_reag_health_pt in cor_reag_health_series[1:]:
            cor_reag_health_prev = cor_reag_health_ema
            cor_reag_health_adj = (cor_reag_health_pt * self.COR_HEALTH_PROBE_FACTOR) + 3.0
            cor_reag_health_ema = (alpha * cor_reag_health_adj) + ((1.0 - alpha) * cor_reag_health_ema)
        return {
            "entity": "HealthProbe",
            "metric": "latency_ms",
            "ema": round(cor_reag_health_ema, 4),
            "slope": round(cor_reag_health_ema - cor_reag_health_prev, 4),
        }

    def filter_health_probe_above_reag(self, min_latency_ms: float = 38.5) -> List[CoreReportAggregatorHealthProbeRecord]:
        """Return HealthProbe records in report_aggregator where latency_ms_reag >= threshold."""
        return [r for r in self._cor_reag_health_registry.values() if r.latency_ms_reag >= min_latency_ms]

    def export_health_probe_snapshot_reag(self) -> str:
        """Serialize HealthProbe report_aggregator registry state as JSON snapshot."""
        cor_reag_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_reag_stage,
                "latency_ms": r.latency_ms_reag,
                "score": r.compute_health_probe_score_reag(),
            }
            for r in self._cor_reag_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "report_aggregator", "entity": "HealthProbe", "rows": cor_reag_health_rows}, indent=2)
