"""Enterprise LMS Core: Performance Telemetry Collector.

Domain Code: COR | Module: core.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for SessionScope, TenantContext, and BaseEntity.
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

COR_TELEMETRY_COLLECTOR_VERSION = "2.6.7"
COR_TELEMETRY_COLLECTOR_SEED = 457
COR_TELEMETRY_COLLECTOR_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_TELEMETRY_COLLECTOR_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreTelemetryCollectorDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.32
    latency_ms: float = 1.35
    uptime_pct: float = 17.0
    error_rate: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_telemetry_collector_457"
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

class CoreTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Core (COR)."""

    def __init__(self, window_limit: int = 357):
        self.window_limit = window_limit
        self._core_samples: Dict[str, List[float]] = defaultdict(list)
        self._core_counters: Dict[str, int] = defaultdict(int)

    def record_session_scope_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._core_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._core_counters[operation] += 1

    def percentiles_tenant_context(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for TenantContext."""
        vals = sorted(self._core_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class CoreTelemetryCollectorSessionScopeRecord:
    """Performance Telemetry Collector record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_teco_stage: str = "BOOTED"
    pool_util_teco: float = 8.8
    cor_teco_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "teco", "session_scope"])
    cor_teco_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_teco(self, weight: float = 1.32) -> float:
        """Evaluate teco weighted pool_util score for SessionScope."""
        cor_teco_sessio_raw = (self.pool_util_teco * weight) + 0.8
        cor_teco_sessio_clamped = max(8.0, min(57.0, cor_teco_sessio_raw))
        return round(cor_teco_sessio_clamped, 4)

    def validate_session_scope_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope telemetry_collector invariants and pool_util bounds [8.0, 57.0]."""
        cor_teco_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_teco_sessio_issues.append("COR-teco-01: missing session_scope_id")
        if self.pool_util_teco < 8.0 or self.pool_util_teco > 57.0:
            cor_teco_sessio_issues.append(f"COR-teco-01: pool_util={self.pool_util_teco} outside [8.0, 57.0]")
        if self.core_teco_stage not in COR_TELEMETRY_COLLECTOR_STATES:
            cor_teco_sessio_issues.append(f"COR-teco-01: invalid stage {self.core_teco_stage}")
        return len(cor_teco_sessio_issues) == 0, cor_teco_sessio_issues


class CoreTelemetryCollectorSessionScopeProcessor:
    """Performance Telemetry Collector processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 57
    COR_SESSION_SCOPE_FACTOR = 1.32

    def __init__(self):
        self._cor_teco_sessio_registry: Dict[str, CoreTelemetryCollectorSessionScopeRecord] = {}
        self._cor_teco_sessio_audit: List[str] = []

    def upsert_session_scope_teco(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreTelemetryCollectorSessionScopeRecord:
        """Create or update SessionScope record with pool_util in telemetry_collector."""
        cor_teco_sessio_rec = CoreTelemetryCollectorSessionScopeRecord(
            session_scope_id=rec_id,
            core_teco_stage=stage,
            pool_util_teco=float(value),
        )
        self._cor_teco_sessio_registry[rec_id] = cor_teco_sessio_rec
        self._cor_teco_sessio_audit.append(f"COR:teco:SessionScope:{rec_id}={value:.2f}")
        return cor_teco_sessio_rec

    def quantiles_session_scope_band(self, cor_teco_sessio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SessionScope pool_util."""
        if not cor_teco_sessio_values:
            return {"entity": "SessionScope", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_teco_sessio_sorted = sorted(round(v * self.COR_SESSION_SCOPE_FACTOR + 0.8, 4) for v in cor_teco_sessio_values)
        cor_teco_sessio_k = len(cor_teco_sessio_sorted) - 1
        cor_teco_sessio_p25 = cor_teco_sessio_sorted[int(0.25 * cor_teco_sessio_k)]
        cor_teco_sessio_p50 = cor_teco_sessio_sorted[int(0.50 * cor_teco_sessio_k)]
        cor_teco_sessio_p90 = cor_teco_sessio_sorted[int(0.90 * cor_teco_sessio_k)]
        return {
            "entity": "SessionScope",
            "metric": "pool_util",
            "p25": cor_teco_sessio_p25,
            "p50": cor_teco_sessio_p50,
            "p90": cor_teco_sessio_p90,
        }

    def filter_session_scope_above_teco(self, min_pool_util: float = 8.0) -> List[CoreTelemetryCollectorSessionScopeRecord]:
        """Return SessionScope records in telemetry_collector where pool_util_teco >= threshold."""
        return [r for r in self._cor_teco_sessio_registry.values() if r.pool_util_teco >= min_pool_util]

    def export_session_scope_snapshot_teco(self) -> str:
        """Serialize SessionScope telemetry_collector registry state as JSON snapshot."""
        cor_teco_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_teco_stage,
                "pool_util": r.pool_util_teco,
                "score": r.compute_session_scope_score_teco(),
            }
            for r in self._cor_teco_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "telemetry_collector", "entity": "SessionScope", "rows": cor_teco_sessio_rows}, indent=2)

@dataclass
class CoreTelemetryCollectorTenantContextRecord:
    """Performance Telemetry Collector record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_teco_stage: str = "READY"
    latency_ms_teco: float = 23.2
    cor_teco_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "teco", "tenant_context"])
    cor_teco_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_teco(self, weight: float = 1.49) -> float:
        """Evaluate teco weighted latency_ms score for TenantContext."""
        cor_teco_tenant_raw = (self.latency_ms_teco * weight) + 4.2
        cor_teco_tenant_clamped = max(19.0, min(86.0, cor_teco_tenant_raw))
        return round(cor_teco_tenant_clamped, 4)

    def validate_tenant_context_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext telemetry_collector invariants and latency_ms bounds [19.0, 86.0]."""
        cor_teco_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_teco_tenant_issues.append("COR-teco-02: missing tenant_context_id")
        if self.latency_ms_teco < 19.0 or self.latency_ms_teco > 86.0:
            cor_teco_tenant_issues.append(f"COR-teco-02: latency_ms={self.latency_ms_teco} outside [19.0, 86.0]")
        if self.core_teco_stage not in COR_TELEMETRY_COLLECTOR_STATES:
            cor_teco_tenant_issues.append(f"COR-teco-02: invalid stage {self.core_teco_stage}")
        return len(cor_teco_tenant_issues) == 0, cor_teco_tenant_issues


class CoreTelemetryCollectorTenantContextProcessor:
    """Performance Telemetry Collector processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 86
    COR_TENANT_CONTEXT_FACTOR = 1.49

    def __init__(self):
        self._cor_teco_tenant_registry: Dict[str, CoreTelemetryCollectorTenantContextRecord] = {}
        self._cor_teco_tenant_audit: List[str] = []

    def upsert_tenant_context_teco(self, rec_id: str, value: float, stage: str = "READY") -> CoreTelemetryCollectorTenantContextRecord:
        """Create or update TenantContext record with latency_ms in telemetry_collector."""
        cor_teco_tenant_rec = CoreTelemetryCollectorTenantContextRecord(
            tenant_context_id=rec_id,
            core_teco_stage=stage,
            latency_ms_teco=float(value),
        )
        self._cor_teco_tenant_registry[rec_id] = cor_teco_tenant_rec
        self._cor_teco_tenant_audit.append(f"COR:teco:TenantContext:{rec_id}={value:.2f}")
        return cor_teco_tenant_rec

    def audit_tenant_context_drift(self, cor_teco_tenant_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TenantContext threshold drift and integrity digest."""
        cor_teco_tenant_breaches = [x for x in cor_teco_tenant_obs if x < 19.0 or x > 86.0]
        cor_teco_tenant_digest_src = f"COR:teco:TenantContext:{len(cor_teco_tenant_obs)}:{len(cor_teco_tenant_breaches)}"
        cor_teco_tenant_digest = hashlib.sha256(cor_teco_tenant_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_teco_tenant_ratio = round(len(cor_teco_tenant_breaches) / float(len(cor_teco_tenant_obs)), 4) if cor_teco_tenant_obs else 0.0
        return {
            "entity": "TenantContext",
            "total": len(cor_teco_tenant_obs),
            "breaches": len(cor_teco_tenant_breaches),
            "breach_ratio": cor_teco_tenant_ratio,
            "digest": cor_teco_tenant_digest,
        }

    def filter_tenant_context_above_teco(self, min_latency_ms: float = 22.5) -> List[CoreTelemetryCollectorTenantContextRecord]:
        """Return TenantContext records in telemetry_collector where latency_ms_teco >= threshold."""
        return [r for r in self._cor_teco_tenant_registry.values() if r.latency_ms_teco >= min_latency_ms]

    def export_tenant_context_snapshot_teco(self) -> str:
        """Serialize TenantContext telemetry_collector registry state as JSON snapshot."""
        cor_teco_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_teco_stage,
                "latency_ms": r.latency_ms_teco,
                "score": r.compute_tenant_context_score_teco(),
            }
            for r in self._cor_teco_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "telemetry_collector", "entity": "TenantContext", "rows": cor_teco_tenant_rows}, indent=2)

@dataclass
class CoreTelemetryCollectorBaseEntityRecord:
    """Performance Telemetry Collector record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_teco_stage: str = "DEGRADED"
    uptime_pct_teco: float = 7.9
    cor_teco_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "teco", "base_entity"])
    cor_teco_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_teco(self, weight: float = 1.66) -> float:
        """Evaluate teco weighted uptime_pct score for BaseEntity."""
        cor_teco_base_e_raw = (self.uptime_pct_teco * weight) + 2.9
        cor_teco_base_e_clamped = max(5.0, min(115.0, cor_teco_base_e_raw))
        return round(cor_teco_base_e_clamped, 4)

    def validate_base_entity_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity telemetry_collector invariants and uptime_pct bounds [5.0, 115.0]."""
        cor_teco_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_teco_base_e_issues.append("COR-teco-03: missing base_entity_id")
        if self.uptime_pct_teco < 5.0 or self.uptime_pct_teco > 115.0:
            cor_teco_base_e_issues.append(f"COR-teco-03: uptime_pct={self.uptime_pct_teco} outside [5.0, 115.0]")
        if self.core_teco_stage not in COR_TELEMETRY_COLLECTOR_STATES:
            cor_teco_base_e_issues.append(f"COR-teco-03: invalid stage {self.core_teco_stage}")
        return len(cor_teco_base_e_issues) == 0, cor_teco_base_e_issues


class CoreTelemetryCollectorBaseEntityProcessor:
    """Performance Telemetry Collector processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 115
    COR_BASE_ENTITY_FACTOR = 1.66

    def __init__(self):
        self._cor_teco_base_e_registry: Dict[str, CoreTelemetryCollectorBaseEntityRecord] = {}
        self._cor_teco_base_e_audit: List[str] = []

    def upsert_base_entity_teco(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreTelemetryCollectorBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in telemetry_collector."""
        cor_teco_base_e_rec = CoreTelemetryCollectorBaseEntityRecord(
            base_entity_id=rec_id,
            core_teco_stage=stage,
            uptime_pct_teco=float(value),
        )
        self._cor_teco_base_e_registry[rec_id] = cor_teco_base_e_rec
        self._cor_teco_base_e_audit.append(f"COR:teco:BaseEntity:{rec_id}={value:.2f}")
        return cor_teco_base_e_rec

    def entropy_base_entity_buckets(self, cor_teco_base_e_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for BaseEntity."""
        if not cor_teco_base_e_points:
            return {"entity": "BaseEntity", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        cor_teco_base_e_lo, cor_teco_base_e_hi = min(cor_teco_base_e_points), max(cor_teco_base_e_points)
        cor_teco_base_e_span = (cor_teco_base_e_hi - cor_teco_base_e_lo) or 1.0
        cor_teco_base_e_hist = [0] * bins
        for cor_teco_base_e_p in cor_teco_base_e_points:
            cor_teco_base_e_bi = min(bins - 1, int(((cor_teco_base_e_p - cor_teco_base_e_lo) / cor_teco_base_e_span) * bins))
            cor_teco_base_e_hist[cor_teco_base_e_bi] += 1
        cor_teco_base_e_tot = float(len(cor_teco_base_e_points))
        cor_teco_base_e_ent = -sum((c / cor_teco_base_e_tot) * math.log2(c / cor_teco_base_e_tot) for c in cor_teco_base_e_hist if c > 0)
        return {
            "entity": "BaseEntity",
            "bins": cor_teco_base_e_hist,
            "entropy": round(cor_teco_base_e_ent, 4),
        }

    def filter_base_entity_above_teco(self, min_uptime_pct: float = 12.0) -> List[CoreTelemetryCollectorBaseEntityRecord]:
        """Return BaseEntity records in telemetry_collector where uptime_pct_teco >= threshold."""
        return [r for r in self._cor_teco_base_e_registry.values() if r.uptime_pct_teco >= min_uptime_pct]

    def export_base_entity_snapshot_teco(self) -> str:
        """Serialize BaseEntity telemetry_collector registry state as JSON snapshot."""
        cor_teco_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_teco_stage,
                "uptime_pct": r.uptime_pct_teco,
                "score": r.compute_base_entity_score_teco(),
            }
            for r in self._cor_teco_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "telemetry_collector", "entity": "BaseEntity", "rows": cor_teco_base_e_rows}, indent=2)

@dataclass
class CoreTelemetryCollectorMiddlewareHookRecord:
    """Performance Telemetry Collector record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_teco_stage: str = "DRAINING"
    error_rate_teco: float = 17.6
    cor_teco_middle_tags: List[str] = field(default_factory=lambda: ["COR", "teco", "middleware_hook"])
    cor_teco_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_teco(self, weight: float = 1.83) -> float:
        """Evaluate teco weighted error_rate score for MiddlewareHook."""
        cor_teco_middle_raw = (self.error_rate_teco * weight) + 1.6
        cor_teco_middle_clamped = max(16.0, min(144.0, cor_teco_middle_raw))
        return round(cor_teco_middle_clamped, 4)

    def validate_middleware_hook_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook telemetry_collector invariants and error_rate bounds [16.0, 144.0]."""
        cor_teco_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_teco_middle_issues.append("COR-teco-04: missing middleware_hook_id")
        if self.error_rate_teco < 16.0 or self.error_rate_teco > 144.0:
            cor_teco_middle_issues.append(f"COR-teco-04: error_rate={self.error_rate_teco} outside [16.0, 144.0]")
        if self.core_teco_stage not in COR_TELEMETRY_COLLECTOR_STATES:
            cor_teco_middle_issues.append(f"COR-teco-04: invalid stage {self.core_teco_stage}")
        return len(cor_teco_middle_issues) == 0, cor_teco_middle_issues


class CoreTelemetryCollectorMiddlewareHookProcessor:
    """Performance Telemetry Collector processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 144
    COR_MIDDLEWARE_HOOK_FACTOR = 1.83

    def __init__(self):
        self._cor_teco_middle_registry: Dict[str, CoreTelemetryCollectorMiddlewareHookRecord] = {}
        self._cor_teco_middle_audit: List[str] = []

    def upsert_middleware_hook_teco(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreTelemetryCollectorMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in telemetry_collector."""
        cor_teco_middle_rec = CoreTelemetryCollectorMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_teco_stage=stage,
            error_rate_teco=float(value),
        )
        self._cor_teco_middle_registry[rec_id] = cor_teco_middle_rec
        self._cor_teco_middle_audit.append(f"COR:teco:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_teco_middle_rec

    def evaluate_middleware_hook_cohort(self, cor_teco_middle_samples: List[float]) -> Dict[str, Any]:
        """Compute MiddlewareHook cohort dispersion and z-score outlier count."""
        if not cor_teco_middle_samples:
            return {"entity": "MiddlewareHook", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        cor_teco_middle_scaled = [round((v * self.COR_MIDDLEWARE_HOOK_FACTOR) + 1.6, 4) for v in cor_teco_middle_samples]
        cor_teco_middle_n = len(cor_teco_middle_scaled)
        cor_teco_middle_mean = sum(cor_teco_middle_scaled) / float(cor_teco_middle_n)
        cor_teco_middle_var = sum((x - cor_teco_middle_mean) ** 2 for x in cor_teco_middle_scaled) / float(cor_teco_middle_n)
        cor_teco_middle_std = math.sqrt(cor_teco_middle_var) or 1e-6
        cor_teco_middle_outliers = sum(1 for x in cor_teco_middle_scaled if abs(x - cor_teco_middle_mean) > 2.0 * cor_teco_middle_std)
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "count": cor_teco_middle_n,
            "mean": round(cor_teco_middle_mean, 4),
            "std_dev": round(cor_teco_middle_std, 4),
            "outliers": cor_teco_middle_outliers,
        }

    def filter_middleware_hook_above_teco(self, min_error_rate: float = 26.5) -> List[CoreTelemetryCollectorMiddlewareHookRecord]:
        """Return MiddlewareHook records in telemetry_collector where error_rate_teco >= threshold."""
        return [r for r in self._cor_teco_middle_registry.values() if r.error_rate_teco >= min_error_rate]

    def export_middleware_hook_snapshot_teco(self) -> str:
        """Serialize MiddlewareHook telemetry_collector registry state as JSON snapshot."""
        cor_teco_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_teco_stage,
                "error_rate": r.error_rate_teco,
                "score": r.compute_middleware_hook_score_teco(),
            }
            for r in self._cor_teco_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "telemetry_collector", "entity": "MiddlewareHook", "rows": cor_teco_middle_rows}, indent=2)

@dataclass
class CoreTelemetryCollectorSecurityTokenRecord:
    """Performance Telemetry Collector record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_teco_stage: str = "BOOTED"
    pool_util_teco: float = 2.3
    cor_teco_securi_tags: List[str] = field(default_factory=lambda: ["COR", "teco", "security_token"])
    cor_teco_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_teco(self, weight: float = 1.15) -> float:
        """Evaluate teco weighted pool_util score for SecurityToken."""
        cor_teco_securi_raw = (self.pool_util_teco * weight) + 0.3
        cor_teco_securi_clamped = max(2.0, min(173.0, cor_teco_securi_raw))
        return round(cor_teco_securi_clamped, 4)

    def validate_security_token_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken telemetry_collector invariants and pool_util bounds [2.0, 173.0]."""
        cor_teco_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_teco_securi_issues.append("COR-teco-05: missing security_token_id")
        if self.pool_util_teco < 2.0 or self.pool_util_teco > 173.0:
            cor_teco_securi_issues.append(f"COR-teco-05: pool_util={self.pool_util_teco} outside [2.0, 173.0]")
        if self.core_teco_stage not in COR_TELEMETRY_COLLECTOR_STATES:
            cor_teco_securi_issues.append(f"COR-teco-05: invalid stage {self.core_teco_stage}")
        return len(cor_teco_securi_issues) == 0, cor_teco_securi_issues


class CoreTelemetryCollectorSecurityTokenProcessor:
    """Performance Telemetry Collector processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 173
    COR_SECURITY_TOKEN_FACTOR = 1.15

    def __init__(self):
        self._cor_teco_securi_registry: Dict[str, CoreTelemetryCollectorSecurityTokenRecord] = {}
        self._cor_teco_securi_audit: List[str] = []

    def upsert_security_token_teco(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreTelemetryCollectorSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in telemetry_collector."""
        cor_teco_securi_rec = CoreTelemetryCollectorSecurityTokenRecord(
            security_token_id=rec_id,
            core_teco_stage=stage,
            pool_util_teco=float(value),
        )
        self._cor_teco_securi_registry[rec_id] = cor_teco_securi_rec
        self._cor_teco_securi_audit.append(f"COR:teco:SecurityToken:{rec_id}={value:.2f}")
        return cor_teco_securi_rec

    def smooth_security_token_series(self, cor_teco_securi_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over SecurityToken pool_util time series."""
        if not cor_teco_securi_series:
            return {"entity": "SecurityToken", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        cor_teco_securi_ema = cor_teco_securi_series[0] * self.COR_SECURITY_TOKEN_FACTOR
        cor_teco_securi_prev = cor_teco_securi_ema
        for cor_teco_securi_pt in cor_teco_securi_series[1:]:
            cor_teco_securi_prev = cor_teco_securi_ema
            cor_teco_securi_adj = (cor_teco_securi_pt * self.COR_SECURITY_TOKEN_FACTOR) + 0.3
            cor_teco_securi_ema = (alpha * cor_teco_securi_adj) + ((1.0 - alpha) * cor_teco_securi_ema)
        return {
            "entity": "SecurityToken",
            "metric": "pool_util",
            "ema": round(cor_teco_securi_ema, 4),
            "slope": round(cor_teco_securi_ema - cor_teco_securi_prev, 4),
        }

    def filter_security_token_above_teco(self, min_pool_util: float = 16.0) -> List[CoreTelemetryCollectorSecurityTokenRecord]:
        """Return SecurityToken records in telemetry_collector where pool_util_teco >= threshold."""
        return [r for r in self._cor_teco_securi_registry.values() if r.pool_util_teco >= min_pool_util]

    def export_security_token_snapshot_teco(self) -> str:
        """Serialize SecurityToken telemetry_collector registry state as JSON snapshot."""
        cor_teco_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_teco_stage,
                "pool_util": r.pool_util_teco,
                "score": r.compute_security_token_score_teco(),
            }
            for r in self._cor_teco_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "telemetry_collector", "entity": "SecurityToken", "rows": cor_teco_securi_rows}, indent=2)

@dataclass
class CoreTelemetryCollectorHealthProbeRecord:
    """Performance Telemetry Collector record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_teco_stage: str = "READY"
    latency_ms_teco: float = 16.7
    cor_teco_health_tags: List[str] = field(default_factory=lambda: ["COR", "teco", "health_probe"])
    cor_teco_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_teco(self, weight: float = 1.32) -> float:
        """Evaluate teco weighted latency_ms score for HealthProbe."""
        cor_teco_health_raw = (self.latency_ms_teco * weight) + 3.7
        cor_teco_health_clamped = max(13.0, min(52.0, cor_teco_health_raw))
        return round(cor_teco_health_clamped, 4)

    def validate_health_probe_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe telemetry_collector invariants and latency_ms bounds [13.0, 52.0]."""
        cor_teco_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_teco_health_issues.append("COR-teco-06: missing health_probe_id")
        if self.latency_ms_teco < 13.0 or self.latency_ms_teco > 52.0:
            cor_teco_health_issues.append(f"COR-teco-06: latency_ms={self.latency_ms_teco} outside [13.0, 52.0]")
        if self.core_teco_stage not in COR_TELEMETRY_COLLECTOR_STATES:
            cor_teco_health_issues.append(f"COR-teco-06: invalid stage {self.core_teco_stage}")
        return len(cor_teco_health_issues) == 0, cor_teco_health_issues


class CoreTelemetryCollectorHealthProbeProcessor:
    """Performance Telemetry Collector processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 52
    COR_HEALTH_PROBE_FACTOR = 1.32

    def __init__(self):
        self._cor_teco_health_registry: Dict[str, CoreTelemetryCollectorHealthProbeRecord] = {}
        self._cor_teco_health_audit: List[str] = []

    def upsert_health_probe_teco(self, rec_id: str, value: float, stage: str = "READY") -> CoreTelemetryCollectorHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in telemetry_collector."""
        cor_teco_health_rec = CoreTelemetryCollectorHealthProbeRecord(
            health_probe_id=rec_id,
            core_teco_stage=stage,
            latency_ms_teco=float(value),
        )
        self._cor_teco_health_registry[rec_id] = cor_teco_health_rec
        self._cor_teco_health_audit.append(f"COR:teco:HealthProbe:{rec_id}={value:.2f}")
        return cor_teco_health_rec

    def quantiles_health_probe_band(self, cor_teco_health_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HealthProbe latency_ms."""
        if not cor_teco_health_values:
            return {"entity": "HealthProbe", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_teco_health_sorted = sorted(round(v * self.COR_HEALTH_PROBE_FACTOR + 3.7, 4) for v in cor_teco_health_values)
        cor_teco_health_k = len(cor_teco_health_sorted) - 1
        cor_teco_health_p25 = cor_teco_health_sorted[int(0.25 * cor_teco_health_k)]
        cor_teco_health_p50 = cor_teco_health_sorted[int(0.50 * cor_teco_health_k)]
        cor_teco_health_p90 = cor_teco_health_sorted[int(0.90 * cor_teco_health_k)]
        return {
            "entity": "HealthProbe",
            "metric": "latency_ms",
            "p25": cor_teco_health_p25,
            "p50": cor_teco_health_p50,
            "p90": cor_teco_health_p90,
        }

    def filter_health_probe_above_teco(self, min_latency_ms: float = 30.5) -> List[CoreTelemetryCollectorHealthProbeRecord]:
        """Return HealthProbe records in telemetry_collector where latency_ms_teco >= threshold."""
        return [r for r in self._cor_teco_health_registry.values() if r.latency_ms_teco >= min_latency_ms]

    def export_health_probe_snapshot_teco(self) -> str:
        """Serialize HealthProbe telemetry_collector registry state as JSON snapshot."""
        cor_teco_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_teco_stage,
                "latency_ms": r.latency_ms_teco,
                "score": r.compute_health_probe_score_teco(),
            }
            for r in self._cor_teco_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "telemetry_collector", "entity": "HealthProbe", "rows": cor_teco_health_rows}, indent=2)
