"""Enterprise LMS Core: Business Intelligence Data Connector.

Domain Code: COR | Module: core.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for SessionScope, TenantContext, and BaseEntity.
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

COR_BI_CONNECTOR_VERSION = "2.6.9"
COR_BI_CONNECTOR_SEED = 499
COR_BI_CONNECTOR_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_BI_CONNECTOR_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreBiConnectorDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.74
    latency_ms: float = 1.95
    uptime_pct: float = 59.0
    error_rate: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_bi_connector_499"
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

class CoreBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Core (COR)."""

    def __init__(self, capacity: int = 199):
        self.capacity = capacity
        self._core_bi_connector_items: Dict[str, CoreBiConnectorDescriptor] = {}
        self._core_bi_connector_events: List[str] = []

    def register_session_scope_cor(self, item: CoreBiConnectorDescriptor) -> CoreBiConnectorDescriptor:
        """Register SessionScope descriptor inside Core bi_connector."""
        uid = item.core_uid
        self._core_bi_connector_items[uid] = item
        self._core_bi_connector_events.append(f"COR:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_tenant_context_cor(self) -> Dict[str, Any]:
        """Summarize pool_util and latency_ms across registered TenantContext records."""
        items = list(self._core_bi_connector_items.values())
        if not items:
            return {"domain": "core", "archetype": "bi_connector", "count": 0, "pool_util_avg": 0.0}
        avg_m0 = sum(getattr(it, "pool_util", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "latency_ms", 0.0) for it in items) / len(items)
        return {
            "domain": "core",
            "archetype": "bi_connector",
            "count": len(items),
            "pool_util_avg": round(avg_m0, 4),
            "latency_ms_avg": round(avg_m1, 4),
        }

@dataclass
class CoreBiConnectorSessionScopeRecord:
    """Business Intelligence Data Connector record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_bico_stage: str = "BOOTED"
    pool_util_bico: float = 29.0
    cor_bico_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "bico", "session_scope"])
    cor_bico_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_bico(self, weight: float = 1.74) -> float:
        """Evaluate bico weighted pool_util score for SessionScope."""
        cor_bico_sessio_raw = (self.pool_util_bico * weight) + 4.0
        cor_bico_sessio_clamped = max(25.0, min(99.0, cor_bico_sessio_raw))
        return round(cor_bico_sessio_clamped, 4)

    def validate_session_scope_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope bi_connector invariants and pool_util bounds [25.0, 99.0]."""
        cor_bico_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_bico_sessio_issues.append("COR-bico-01: missing session_scope_id")
        if self.pool_util_bico < 25.0 or self.pool_util_bico > 99.0:
            cor_bico_sessio_issues.append(f"COR-bico-01: pool_util={self.pool_util_bico} outside [25.0, 99.0]")
        if self.core_bico_stage not in COR_BI_CONNECTOR_STATES:
            cor_bico_sessio_issues.append(f"COR-bico-01: invalid stage {self.core_bico_stage}")
        return len(cor_bico_sessio_issues) == 0, cor_bico_sessio_issues


class CoreBiConnectorSessionScopeProcessor:
    """Business Intelligence Data Connector processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 99
    COR_SESSION_SCOPE_FACTOR = 1.74

    def __init__(self):
        self._cor_bico_sessio_registry: Dict[str, CoreBiConnectorSessionScopeRecord] = {}
        self._cor_bico_sessio_audit: List[str] = []

    def upsert_session_scope_bico(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreBiConnectorSessionScopeRecord:
        """Create or update SessionScope record with pool_util in bi_connector."""
        cor_bico_sessio_rec = CoreBiConnectorSessionScopeRecord(
            session_scope_id=rec_id,
            core_bico_stage=stage,
            pool_util_bico=float(value),
        )
        self._cor_bico_sessio_registry[rec_id] = cor_bico_sessio_rec
        self._cor_bico_sessio_audit.append(f"COR:bico:SessionScope:{rec_id}={value:.2f}")
        return cor_bico_sessio_rec

    def audit_session_scope_drift(self, cor_bico_sessio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SessionScope threshold drift and integrity digest."""
        cor_bico_sessio_breaches = [x for x in cor_bico_sessio_obs if x < 25.0 or x > 99.0]
        cor_bico_sessio_digest_src = f"COR:bico:SessionScope:{len(cor_bico_sessio_obs)}:{len(cor_bico_sessio_breaches)}"
        cor_bico_sessio_digest = hashlib.sha256(cor_bico_sessio_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_bico_sessio_ratio = round(len(cor_bico_sessio_breaches) / float(len(cor_bico_sessio_obs)), 4) if cor_bico_sessio_obs else 0.0
        return {
            "entity": "SessionScope",
            "total": len(cor_bico_sessio_obs),
            "breaches": len(cor_bico_sessio_breaches),
            "breach_ratio": cor_bico_sessio_ratio,
            "digest": cor_bico_sessio_digest,
        }

    def filter_session_scope_above_bico(self, min_pool_util: float = 25.0) -> List[CoreBiConnectorSessionScopeRecord]:
        """Return SessionScope records in bi_connector where pool_util_bico >= threshold."""
        return [r for r in self._cor_bico_sessio_registry.values() if r.pool_util_bico >= min_pool_util]

    def export_session_scope_snapshot_bico(self) -> str:
        """Serialize SessionScope bi_connector registry state as JSON snapshot."""
        cor_bico_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_bico_stage,
                "pool_util": r.pool_util_bico,
                "score": r.compute_session_scope_score_bico(),
            }
            for r in self._cor_bico_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "bi_connector", "entity": "SessionScope", "rows": cor_bico_sessio_rows}, indent=2)

@dataclass
class CoreBiConnectorTenantContextRecord:
    """Business Intelligence Data Connector record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_bico_stage: str = "READY"
    latency_ms_bico: float = 13.2
    cor_bico_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "bico", "tenant_context"])
    cor_bico_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_bico(self, weight: float = 1.06) -> float:
        """Evaluate bico weighted latency_ms score for TenantContext."""
        cor_bico_tenant_raw = (self.latency_ms_bico * weight) + 2.2
        cor_bico_tenant_clamped = max(11.0, min(128.0, cor_bico_tenant_raw))
        return round(cor_bico_tenant_clamped, 4)

    def validate_tenant_context_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext bi_connector invariants and latency_ms bounds [11.0, 128.0]."""
        cor_bico_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_bico_tenant_issues.append("COR-bico-02: missing tenant_context_id")
        if self.latency_ms_bico < 11.0 or self.latency_ms_bico > 128.0:
            cor_bico_tenant_issues.append(f"COR-bico-02: latency_ms={self.latency_ms_bico} outside [11.0, 128.0]")
        if self.core_bico_stage not in COR_BI_CONNECTOR_STATES:
            cor_bico_tenant_issues.append(f"COR-bico-02: invalid stage {self.core_bico_stage}")
        return len(cor_bico_tenant_issues) == 0, cor_bico_tenant_issues


class CoreBiConnectorTenantContextProcessor:
    """Business Intelligence Data Connector processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 128
    COR_TENANT_CONTEXT_FACTOR = 1.06

    def __init__(self):
        self._cor_bico_tenant_registry: Dict[str, CoreBiConnectorTenantContextRecord] = {}
        self._cor_bico_tenant_audit: List[str] = []

    def upsert_tenant_context_bico(self, rec_id: str, value: float, stage: str = "READY") -> CoreBiConnectorTenantContextRecord:
        """Create or update TenantContext record with latency_ms in bi_connector."""
        cor_bico_tenant_rec = CoreBiConnectorTenantContextRecord(
            tenant_context_id=rec_id,
            core_bico_stage=stage,
            latency_ms_bico=float(value),
        )
        self._cor_bico_tenant_registry[rec_id] = cor_bico_tenant_rec
        self._cor_bico_tenant_audit.append(f"COR:bico:TenantContext:{rec_id}={value:.2f}")
        return cor_bico_tenant_rec

    def entropy_tenant_context_buckets(self, cor_bico_tenant_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TenantContext."""
        if not cor_bico_tenant_points:
            return {"entity": "TenantContext", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        cor_bico_tenant_lo, cor_bico_tenant_hi = min(cor_bico_tenant_points), max(cor_bico_tenant_points)
        cor_bico_tenant_span = (cor_bico_tenant_hi - cor_bico_tenant_lo) or 1.0
        cor_bico_tenant_hist = [0] * bins
        for cor_bico_tenant_p in cor_bico_tenant_points:
            cor_bico_tenant_bi = min(bins - 1, int(((cor_bico_tenant_p - cor_bico_tenant_lo) / cor_bico_tenant_span) * bins))
            cor_bico_tenant_hist[cor_bico_tenant_bi] += 1
        cor_bico_tenant_tot = float(len(cor_bico_tenant_points))
        cor_bico_tenant_ent = -sum((c / cor_bico_tenant_tot) * math.log2(c / cor_bico_tenant_tot) for c in cor_bico_tenant_hist if c > 0)
        return {
            "entity": "TenantContext",
            "bins": cor_bico_tenant_hist,
            "entropy": round(cor_bico_tenant_ent, 4),
        }

    def filter_tenant_context_above_bico(self, min_latency_ms: float = 14.5) -> List[CoreBiConnectorTenantContextRecord]:
        """Return TenantContext records in bi_connector where latency_ms_bico >= threshold."""
        return [r for r in self._cor_bico_tenant_registry.values() if r.latency_ms_bico >= min_latency_ms]

    def export_tenant_context_snapshot_bico(self) -> str:
        """Serialize TenantContext bi_connector registry state as JSON snapshot."""
        cor_bico_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_bico_stage,
                "latency_ms": r.latency_ms_bico,
                "score": r.compute_tenant_context_score_bico(),
            }
            for r in self._cor_bico_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "bi_connector", "entity": "TenantContext", "rows": cor_bico_tenant_rows}, indent=2)

@dataclass
class CoreBiConnectorBaseEntityRecord:
    """Business Intelligence Data Connector record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_bico_stage: str = "DEGRADED"
    uptime_pct_bico: float = 22.4
    cor_bico_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "bico", "base_entity"])
    cor_bico_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_bico(self, weight: float = 1.23) -> float:
        """Evaluate bico weighted uptime_pct score for BaseEntity."""
        cor_bico_base_e_raw = (self.uptime_pct_bico * weight) + 0.4
        cor_bico_base_e_clamped = max(22.0, min(157.0, cor_bico_base_e_raw))
        return round(cor_bico_base_e_clamped, 4)

    def validate_base_entity_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity bi_connector invariants and uptime_pct bounds [22.0, 157.0]."""
        cor_bico_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_bico_base_e_issues.append("COR-bico-03: missing base_entity_id")
        if self.uptime_pct_bico < 22.0 or self.uptime_pct_bico > 157.0:
            cor_bico_base_e_issues.append(f"COR-bico-03: uptime_pct={self.uptime_pct_bico} outside [22.0, 157.0]")
        if self.core_bico_stage not in COR_BI_CONNECTOR_STATES:
            cor_bico_base_e_issues.append(f"COR-bico-03: invalid stage {self.core_bico_stage}")
        return len(cor_bico_base_e_issues) == 0, cor_bico_base_e_issues


class CoreBiConnectorBaseEntityProcessor:
    """Business Intelligence Data Connector processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 157
    COR_BASE_ENTITY_FACTOR = 1.23

    def __init__(self):
        self._cor_bico_base_e_registry: Dict[str, CoreBiConnectorBaseEntityRecord] = {}
        self._cor_bico_base_e_audit: List[str] = []

    def upsert_base_entity_bico(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreBiConnectorBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in bi_connector."""
        cor_bico_base_e_rec = CoreBiConnectorBaseEntityRecord(
            base_entity_id=rec_id,
            core_bico_stage=stage,
            uptime_pct_bico=float(value),
        )
        self._cor_bico_base_e_registry[rec_id] = cor_bico_base_e_rec
        self._cor_bico_base_e_audit.append(f"COR:bico:BaseEntity:{rec_id}={value:.2f}")
        return cor_bico_base_e_rec

    def evaluate_base_entity_cohort(self, cor_bico_base_e_samples: List[float]) -> Dict[str, Any]:
        """Compute BaseEntity cohort dispersion and z-score outlier count."""
        if not cor_bico_base_e_samples:
            return {"entity": "BaseEntity", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        cor_bico_base_e_scaled = [round((v * self.COR_BASE_ENTITY_FACTOR) + 0.4, 4) for v in cor_bico_base_e_samples]
        cor_bico_base_e_n = len(cor_bico_base_e_scaled)
        cor_bico_base_e_mean = sum(cor_bico_base_e_scaled) / float(cor_bico_base_e_n)
        cor_bico_base_e_var = sum((x - cor_bico_base_e_mean) ** 2 for x in cor_bico_base_e_scaled) / float(cor_bico_base_e_n)
        cor_bico_base_e_std = math.sqrt(cor_bico_base_e_var) or 1e-6
        cor_bico_base_e_outliers = sum(1 for x in cor_bico_base_e_scaled if abs(x - cor_bico_base_e_mean) > 2.0 * cor_bico_base_e_std)
        return {
            "entity": "BaseEntity",
            "metric": "uptime_pct",
            "count": cor_bico_base_e_n,
            "mean": round(cor_bico_base_e_mean, 4),
            "std_dev": round(cor_bico_base_e_std, 4),
            "outliers": cor_bico_base_e_outliers,
        }

    def filter_base_entity_above_bico(self, min_uptime_pct: float = 29.0) -> List[CoreBiConnectorBaseEntityRecord]:
        """Return BaseEntity records in bi_connector where uptime_pct_bico >= threshold."""
        return [r for r in self._cor_bico_base_e_registry.values() if r.uptime_pct_bico >= min_uptime_pct]

    def export_base_entity_snapshot_bico(self) -> str:
        """Serialize BaseEntity bi_connector registry state as JSON snapshot."""
        cor_bico_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_bico_stage,
                "uptime_pct": r.uptime_pct_bico,
                "score": r.compute_base_entity_score_bico(),
            }
            for r in self._cor_bico_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "bi_connector", "entity": "BaseEntity", "rows": cor_bico_base_e_rows}, indent=2)

@dataclass
class CoreBiConnectorMiddlewareHookRecord:
    """Business Intelligence Data Connector record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_bico_stage: str = "DRAINING"
    error_rate_bico: float = 11.3
    cor_bico_middle_tags: List[str] = field(default_factory=lambda: ["COR", "bico", "middleware_hook"])
    cor_bico_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_bico(self, weight: float = 1.4) -> float:
        """Evaluate bico weighted error_rate score for MiddlewareHook."""
        cor_bico_middle_raw = (self.error_rate_bico * weight) + 3.3
        cor_bico_middle_clamped = max(8.0, min(186.0, cor_bico_middle_raw))
        return round(cor_bico_middle_clamped, 4)

    def validate_middleware_hook_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook bi_connector invariants and error_rate bounds [8.0, 186.0]."""
        cor_bico_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_bico_middle_issues.append("COR-bico-04: missing middleware_hook_id")
        if self.error_rate_bico < 8.0 or self.error_rate_bico > 186.0:
            cor_bico_middle_issues.append(f"COR-bico-04: error_rate={self.error_rate_bico} outside [8.0, 186.0]")
        if self.core_bico_stage not in COR_BI_CONNECTOR_STATES:
            cor_bico_middle_issues.append(f"COR-bico-04: invalid stage {self.core_bico_stage}")
        return len(cor_bico_middle_issues) == 0, cor_bico_middle_issues


class CoreBiConnectorMiddlewareHookProcessor:
    """Business Intelligence Data Connector processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 186
    COR_MIDDLEWARE_HOOK_FACTOR = 1.4

    def __init__(self):
        self._cor_bico_middle_registry: Dict[str, CoreBiConnectorMiddlewareHookRecord] = {}
        self._cor_bico_middle_audit: List[str] = []

    def upsert_middleware_hook_bico(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreBiConnectorMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in bi_connector."""
        cor_bico_middle_rec = CoreBiConnectorMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_bico_stage=stage,
            error_rate_bico=float(value),
        )
        self._cor_bico_middle_registry[rec_id] = cor_bico_middle_rec
        self._cor_bico_middle_audit.append(f"COR:bico:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_bico_middle_rec

    def smooth_middleware_hook_series(self, cor_bico_middle_series: List[float], alpha: float = 0.37) -> Dict[str, Any]:
        """Apply exponential smoothing over MiddlewareHook error_rate time series."""
        if not cor_bico_middle_series:
            return {"entity": "MiddlewareHook", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        cor_bico_middle_ema = cor_bico_middle_series[0] * self.COR_MIDDLEWARE_HOOK_FACTOR
        cor_bico_middle_prev = cor_bico_middle_ema
        for cor_bico_middle_pt in cor_bico_middle_series[1:]:
            cor_bico_middle_prev = cor_bico_middle_ema
            cor_bico_middle_adj = (cor_bico_middle_pt * self.COR_MIDDLEWARE_HOOK_FACTOR) + 3.3
            cor_bico_middle_ema = (alpha * cor_bico_middle_adj) + ((1.0 - alpha) * cor_bico_middle_ema)
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "ema": round(cor_bico_middle_ema, 4),
            "slope": round(cor_bico_middle_ema - cor_bico_middle_prev, 4),
        }

    def filter_middleware_hook_above_bico(self, min_error_rate: float = 18.5) -> List[CoreBiConnectorMiddlewareHookRecord]:
        """Return MiddlewareHook records in bi_connector where error_rate_bico >= threshold."""
        return [r for r in self._cor_bico_middle_registry.values() if r.error_rate_bico >= min_error_rate]

    def export_middleware_hook_snapshot_bico(self) -> str:
        """Serialize MiddlewareHook bi_connector registry state as JSON snapshot."""
        cor_bico_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_bico_stage,
                "error_rate": r.error_rate_bico,
                "score": r.compute_middleware_hook_score_bico(),
            }
            for r in self._cor_bico_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "bi_connector", "entity": "MiddlewareHook", "rows": cor_bico_middle_rows}, indent=2)

@dataclass
class CoreBiConnectorSecurityTokenRecord:
    """Business Intelligence Data Connector record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_bico_stage: str = "BOOTED"
    pool_util_bico: float = 20.5
    cor_bico_securi_tags: List[str] = field(default_factory=lambda: ["COR", "bico", "security_token"])
    cor_bico_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_bico(self, weight: float = 1.57) -> float:
        """Evaluate bico weighted pool_util score for SecurityToken."""
        cor_bico_securi_raw = (self.pool_util_bico * weight) + 1.5
        cor_bico_securi_clamped = max(19.0, min(65.0, cor_bico_securi_raw))
        return round(cor_bico_securi_clamped, 4)

    def validate_security_token_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken bi_connector invariants and pool_util bounds [19.0, 65.0]."""
        cor_bico_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_bico_securi_issues.append("COR-bico-05: missing security_token_id")
        if self.pool_util_bico < 19.0 or self.pool_util_bico > 65.0:
            cor_bico_securi_issues.append(f"COR-bico-05: pool_util={self.pool_util_bico} outside [19.0, 65.0]")
        if self.core_bico_stage not in COR_BI_CONNECTOR_STATES:
            cor_bico_securi_issues.append(f"COR-bico-05: invalid stage {self.core_bico_stage}")
        return len(cor_bico_securi_issues) == 0, cor_bico_securi_issues


class CoreBiConnectorSecurityTokenProcessor:
    """Business Intelligence Data Connector processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 65
    COR_SECURITY_TOKEN_FACTOR = 1.57

    def __init__(self):
        self._cor_bico_securi_registry: Dict[str, CoreBiConnectorSecurityTokenRecord] = {}
        self._cor_bico_securi_audit: List[str] = []

    def upsert_security_token_bico(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreBiConnectorSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in bi_connector."""
        cor_bico_securi_rec = CoreBiConnectorSecurityTokenRecord(
            security_token_id=rec_id,
            core_bico_stage=stage,
            pool_util_bico=float(value),
        )
        self._cor_bico_securi_registry[rec_id] = cor_bico_securi_rec
        self._cor_bico_securi_audit.append(f"COR:bico:SecurityToken:{rec_id}={value:.2f}")
        return cor_bico_securi_rec

    def quantiles_security_token_band(self, cor_bico_securi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SecurityToken pool_util."""
        if not cor_bico_securi_values:
            return {"entity": "SecurityToken", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_bico_securi_sorted = sorted(round(v * self.COR_SECURITY_TOKEN_FACTOR + 1.5, 4) for v in cor_bico_securi_values)
        cor_bico_securi_k = len(cor_bico_securi_sorted) - 1
        cor_bico_securi_p25 = cor_bico_securi_sorted[int(0.25 * cor_bico_securi_k)]
        cor_bico_securi_p50 = cor_bico_securi_sorted[int(0.50 * cor_bico_securi_k)]
        cor_bico_securi_p90 = cor_bico_securi_sorted[int(0.90 * cor_bico_securi_k)]
        return {
            "entity": "SecurityToken",
            "metric": "pool_util",
            "p25": cor_bico_securi_p25,
            "p50": cor_bico_securi_p50,
            "p90": cor_bico_securi_p90,
        }

    def filter_security_token_above_bico(self, min_pool_util: float = 33.0) -> List[CoreBiConnectorSecurityTokenRecord]:
        """Return SecurityToken records in bi_connector where pool_util_bico >= threshold."""
        return [r for r in self._cor_bico_securi_registry.values() if r.pool_util_bico >= min_pool_util]

    def export_security_token_snapshot_bico(self) -> str:
        """Serialize SecurityToken bi_connector registry state as JSON snapshot."""
        cor_bico_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_bico_stage,
                "pool_util": r.pool_util_bico,
                "score": r.compute_security_token_score_bico(),
            }
            for r in self._cor_bico_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "bi_connector", "entity": "SecurityToken", "rows": cor_bico_securi_rows}, indent=2)

@dataclass
class CoreBiConnectorHealthProbeRecord:
    """Business Intelligence Data Connector record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_bico_stage: str = "READY"
    latency_ms_bico: float = 9.4
    cor_bico_health_tags: List[str] = field(default_factory=lambda: ["COR", "bico", "health_probe"])
    cor_bico_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_bico(self, weight: float = 1.74) -> float:
        """Evaluate bico weighted latency_ms score for HealthProbe."""
        cor_bico_health_raw = (self.latency_ms_bico * weight) + 4.4
        cor_bico_health_clamped = max(5.0, min(94.0, cor_bico_health_raw))
        return round(cor_bico_health_clamped, 4)

    def validate_health_probe_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe bi_connector invariants and latency_ms bounds [5.0, 94.0]."""
        cor_bico_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_bico_health_issues.append("COR-bico-06: missing health_probe_id")
        if self.latency_ms_bico < 5.0 or self.latency_ms_bico > 94.0:
            cor_bico_health_issues.append(f"COR-bico-06: latency_ms={self.latency_ms_bico} outside [5.0, 94.0]")
        if self.core_bico_stage not in COR_BI_CONNECTOR_STATES:
            cor_bico_health_issues.append(f"COR-bico-06: invalid stage {self.core_bico_stage}")
        return len(cor_bico_health_issues) == 0, cor_bico_health_issues


class CoreBiConnectorHealthProbeProcessor:
    """Business Intelligence Data Connector processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 94
    COR_HEALTH_PROBE_FACTOR = 1.74

    def __init__(self):
        self._cor_bico_health_registry: Dict[str, CoreBiConnectorHealthProbeRecord] = {}
        self._cor_bico_health_audit: List[str] = []

    def upsert_health_probe_bico(self, rec_id: str, value: float, stage: str = "READY") -> CoreBiConnectorHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in bi_connector."""
        cor_bico_health_rec = CoreBiConnectorHealthProbeRecord(
            health_probe_id=rec_id,
            core_bico_stage=stage,
            latency_ms_bico=float(value),
        )
        self._cor_bico_health_registry[rec_id] = cor_bico_health_rec
        self._cor_bico_health_audit.append(f"COR:bico:HealthProbe:{rec_id}={value:.2f}")
        return cor_bico_health_rec

    def audit_health_probe_drift(self, cor_bico_health_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HealthProbe threshold drift and integrity digest."""
        cor_bico_health_breaches = [x for x in cor_bico_health_obs if x < 5.0 or x > 94.0]
        cor_bico_health_digest_src = f"COR:bico:HealthProbe:{len(cor_bico_health_obs)}:{len(cor_bico_health_breaches)}"
        cor_bico_health_digest = hashlib.sha256(cor_bico_health_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_bico_health_ratio = round(len(cor_bico_health_breaches) / float(len(cor_bico_health_obs)), 4) if cor_bico_health_obs else 0.0
        return {
            "entity": "HealthProbe",
            "total": len(cor_bico_health_obs),
            "breaches": len(cor_bico_health_breaches),
            "breach_ratio": cor_bico_health_ratio,
            "digest": cor_bico_health_digest,
        }

    def filter_health_probe_above_bico(self, min_latency_ms: float = 22.5) -> List[CoreBiConnectorHealthProbeRecord]:
        """Return HealthProbe records in bi_connector where latency_ms_bico >= threshold."""
        return [r for r in self._cor_bico_health_registry.values() if r.latency_ms_bico >= min_latency_ms]

    def export_health_probe_snapshot_bico(self) -> str:
        """Serialize HealthProbe bi_connector registry state as JSON snapshot."""
        cor_bico_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_bico_stage,
                "latency_ms": r.latency_ms_bico,
                "score": r.compute_health_probe_score_bico(),
            }
            for r in self._cor_bico_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "bi_connector", "entity": "HealthProbe", "rows": cor_bico_health_rows}, indent=2)
