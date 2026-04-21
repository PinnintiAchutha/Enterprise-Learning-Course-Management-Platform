"""Enterprise LMS Core: Domain Event Bus Subscriber.

Domain Code: COR | Module: core.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for SessionScope, TenantContext, and BaseEntity.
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

COR_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.4"
COR_EVENT_BUS_SUBSCRIBER_SEED = 394
COR_EVENT_BUS_SUBSCRIBER_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_EVENT_BUS_SUBSCRIBER_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreEventBusSubscriberDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.69
    latency_ms: float = 1.2
    uptime_pct: float = 44.0
    error_rate: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_event_bus_subscriber_394"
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

class CoreEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Core (COR)."""

    def __init__(self, capacity: int = 494):
        self.capacity = capacity
        self._core_event_bus_subscriber_items: Dict[str, CoreEventBusSubscriberDescriptor] = {}
        self._core_event_bus_subscriber_events: List[str] = []

    def register_session_scope_cor(self, item: CoreEventBusSubscriberDescriptor) -> CoreEventBusSubscriberDescriptor:
        """Register SessionScope descriptor inside Core event_bus_subscriber."""
        uid = item.core_uid
        self._core_event_bus_subscriber_items[uid] = item
        self._core_event_bus_subscriber_events.append(f"COR:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_tenant_context_cor(self) -> Dict[str, Any]:
        """Summarize pool_util and latency_ms across registered TenantContext records."""
        items = list(self._core_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "core", "archetype": "event_bus_subscriber", "count": 0, "pool_util_avg": 0.0}
        avg_m0 = sum(getattr(it, "pool_util", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "latency_ms", 0.0) for it in items) / len(items)
        return {
            "domain": "core",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "pool_util_avg": round(avg_m0, 4),
            "latency_ms_avg": round(avg_m1, 4),
        }

@dataclass
class CoreEventBusSubscriberSessionScopeRecord:
    """Domain Event Bus Subscriber record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_evbusu_stage: str = "BOOTED"
    pool_util_evbusu: float = 20.7
    cor_evbusu_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "evbusu", "session_scope"])
    cor_evbusu_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_evbusu(self, weight: float = 1.54) -> float:
        """Evaluate evbusu weighted pool_util score for SessionScope."""
        cor_evbusu_sessio_raw = (self.pool_util_evbusu * weight) + 0.7
        cor_evbusu_sessio_clamped = max(20.0, min(144.0, cor_evbusu_sessio_raw))
        return round(cor_evbusu_sessio_clamped, 4)

    def validate_session_scope_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope event_bus_subscriber invariants and pool_util bounds [20.0, 144.0]."""
        cor_evbusu_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_evbusu_sessio_issues.append("COR-evbusu-01: missing session_scope_id")
        if self.pool_util_evbusu < 20.0 or self.pool_util_evbusu > 144.0:
            cor_evbusu_sessio_issues.append(f"COR-evbusu-01: pool_util={self.pool_util_evbusu} outside [20.0, 144.0]")
        if self.core_evbusu_stage not in COR_EVENT_BUS_SUBSCRIBER_STATES:
            cor_evbusu_sessio_issues.append(f"COR-evbusu-01: invalid stage {self.core_evbusu_stage}")
        return len(cor_evbusu_sessio_issues) == 0, cor_evbusu_sessio_issues


class CoreEventBusSubscriberSessionScopeProcessor:
    """Domain Event Bus Subscriber processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 144
    COR_SESSION_SCOPE_FACTOR = 1.54

    def __init__(self):
        self._cor_evbusu_sessio_registry: Dict[str, CoreEventBusSubscriberSessionScopeRecord] = {}
        self._cor_evbusu_sessio_audit: List[str] = []

    def upsert_session_scope_evbusu(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreEventBusSubscriberSessionScopeRecord:
        """Create or update SessionScope record with pool_util in event_bus_subscriber."""
        cor_evbusu_sessio_rec = CoreEventBusSubscriberSessionScopeRecord(
            session_scope_id=rec_id,
            core_evbusu_stage=stage,
            pool_util_evbusu=float(value),
        )
        self._cor_evbusu_sessio_registry[rec_id] = cor_evbusu_sessio_rec
        self._cor_evbusu_sessio_audit.append(f"COR:evbusu:SessionScope:{rec_id}={value:.2f}")
        return cor_evbusu_sessio_rec

    def audit_session_scope_drift(self, cor_evbusu_sessio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SessionScope threshold drift and integrity digest."""
        cor_evbusu_sessio_breaches = [x for x in cor_evbusu_sessio_obs if x < 20.0 or x > 144.0]
        cor_evbusu_sessio_digest_src = f"COR:evbusu:SessionScope:{len(cor_evbusu_sessio_obs)}:{len(cor_evbusu_sessio_breaches)}"
        cor_evbusu_sessio_digest = hashlib.sha256(cor_evbusu_sessio_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_evbusu_sessio_ratio = round(len(cor_evbusu_sessio_breaches) / float(len(cor_evbusu_sessio_obs)), 4) if cor_evbusu_sessio_obs else 0.0
        return {
            "entity": "SessionScope",
            "total": len(cor_evbusu_sessio_obs),
            "breaches": len(cor_evbusu_sessio_breaches),
            "breach_ratio": cor_evbusu_sessio_ratio,
            "digest": cor_evbusu_sessio_digest,
        }

    def filter_session_scope_above_evbusu(self, min_pool_util: float = 20.0) -> List[CoreEventBusSubscriberSessionScopeRecord]:
        """Return SessionScope records in event_bus_subscriber where pool_util_evbusu >= threshold."""
        return [r for r in self._cor_evbusu_sessio_registry.values() if r.pool_util_evbusu >= min_pool_util]

    def export_session_scope_snapshot_evbusu(self) -> str:
        """Serialize SessionScope event_bus_subscriber registry state as JSON snapshot."""
        cor_evbusu_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_evbusu_stage,
                "pool_util": r.pool_util_evbusu,
                "score": r.compute_session_scope_score_evbusu(),
            }
            for r in self._cor_evbusu_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "event_bus_subscriber", "entity": "SessionScope", "rows": cor_evbusu_sessio_rows}, indent=2)

@dataclass
class CoreEventBusSubscriberTenantContextRecord:
    """Domain Event Bus Subscriber record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_evbusu_stage: str = "READY"
    latency_ms_evbusu: float = 8.5
    cor_evbusu_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "evbusu", "tenant_context"])
    cor_evbusu_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_evbusu(self, weight: float = 1.71) -> float:
        """Evaluate evbusu weighted latency_ms score for TenantContext."""
        cor_evbusu_tenant_raw = (self.latency_ms_evbusu * weight) + 2.5
        cor_evbusu_tenant_clamped = max(6.0, min(173.0, cor_evbusu_tenant_raw))
        return round(cor_evbusu_tenant_clamped, 4)

    def validate_tenant_context_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext event_bus_subscriber invariants and latency_ms bounds [6.0, 173.0]."""
        cor_evbusu_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_evbusu_tenant_issues.append("COR-evbusu-02: missing tenant_context_id")
        if self.latency_ms_evbusu < 6.0 or self.latency_ms_evbusu > 173.0:
            cor_evbusu_tenant_issues.append(f"COR-evbusu-02: latency_ms={self.latency_ms_evbusu} outside [6.0, 173.0]")
        if self.core_evbusu_stage not in COR_EVENT_BUS_SUBSCRIBER_STATES:
            cor_evbusu_tenant_issues.append(f"COR-evbusu-02: invalid stage {self.core_evbusu_stage}")
        return len(cor_evbusu_tenant_issues) == 0, cor_evbusu_tenant_issues


class CoreEventBusSubscriberTenantContextProcessor:
    """Domain Event Bus Subscriber processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 173
    COR_TENANT_CONTEXT_FACTOR = 1.71

    def __init__(self):
        self._cor_evbusu_tenant_registry: Dict[str, CoreEventBusSubscriberTenantContextRecord] = {}
        self._cor_evbusu_tenant_audit: List[str] = []

    def upsert_tenant_context_evbusu(self, rec_id: str, value: float, stage: str = "READY") -> CoreEventBusSubscriberTenantContextRecord:
        """Create or update TenantContext record with latency_ms in event_bus_subscriber."""
        cor_evbusu_tenant_rec = CoreEventBusSubscriberTenantContextRecord(
            tenant_context_id=rec_id,
            core_evbusu_stage=stage,
            latency_ms_evbusu=float(value),
        )
        self._cor_evbusu_tenant_registry[rec_id] = cor_evbusu_tenant_rec
        self._cor_evbusu_tenant_audit.append(f"COR:evbusu:TenantContext:{rec_id}={value:.2f}")
        return cor_evbusu_tenant_rec

    def entropy_tenant_context_buckets(self, cor_evbusu_tenant_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TenantContext."""
        if not cor_evbusu_tenant_points:
            return {"entity": "TenantContext", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        cor_evbusu_tenant_lo, cor_evbusu_tenant_hi = min(cor_evbusu_tenant_points), max(cor_evbusu_tenant_points)
        cor_evbusu_tenant_span = (cor_evbusu_tenant_hi - cor_evbusu_tenant_lo) or 1.0
        cor_evbusu_tenant_hist = [0] * bins
        for cor_evbusu_tenant_p in cor_evbusu_tenant_points:
            cor_evbusu_tenant_bi = min(bins - 1, int(((cor_evbusu_tenant_p - cor_evbusu_tenant_lo) / cor_evbusu_tenant_span) * bins))
            cor_evbusu_tenant_hist[cor_evbusu_tenant_bi] += 1
        cor_evbusu_tenant_tot = float(len(cor_evbusu_tenant_points))
        cor_evbusu_tenant_ent = -sum((c / cor_evbusu_tenant_tot) * math.log2(c / cor_evbusu_tenant_tot) for c in cor_evbusu_tenant_hist if c > 0)
        return {
            "entity": "TenantContext",
            "bins": cor_evbusu_tenant_hist,
            "entropy": round(cor_evbusu_tenant_ent, 4),
        }

    def filter_tenant_context_above_evbusu(self, min_latency_ms: float = 9.5) -> List[CoreEventBusSubscriberTenantContextRecord]:
        """Return TenantContext records in event_bus_subscriber where latency_ms_evbusu >= threshold."""
        return [r for r in self._cor_evbusu_tenant_registry.values() if r.latency_ms_evbusu >= min_latency_ms]

    def export_tenant_context_snapshot_evbusu(self) -> str:
        """Serialize TenantContext event_bus_subscriber registry state as JSON snapshot."""
        cor_evbusu_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_evbusu_stage,
                "latency_ms": r.latency_ms_evbusu,
                "score": r.compute_tenant_context_score_evbusu(),
            }
            for r in self._cor_evbusu_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "event_bus_subscriber", "entity": "TenantContext", "rows": cor_evbusu_tenant_rows}, indent=2)

@dataclass
class CoreEventBusSubscriberBaseEntityRecord:
    """Domain Event Bus Subscriber record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_evbusu_stage: str = "DEGRADED"
    uptime_pct_evbusu: float = 21.3
    cor_evbusu_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "evbusu", "base_entity"])
    cor_evbusu_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_evbusu(self, weight: float = 1.03) -> float:
        """Evaluate evbusu weighted uptime_pct score for BaseEntity."""
        cor_evbusu_base_e_raw = (self.uptime_pct_evbusu * weight) + 4.3
        cor_evbusu_base_e_clamped = max(17.0, min(52.0, cor_evbusu_base_e_raw))
        return round(cor_evbusu_base_e_clamped, 4)

    def validate_base_entity_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity event_bus_subscriber invariants and uptime_pct bounds [17.0, 52.0]."""
        cor_evbusu_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_evbusu_base_e_issues.append("COR-evbusu-03: missing base_entity_id")
        if self.uptime_pct_evbusu < 17.0 or self.uptime_pct_evbusu > 52.0:
            cor_evbusu_base_e_issues.append(f"COR-evbusu-03: uptime_pct={self.uptime_pct_evbusu} outside [17.0, 52.0]")
        if self.core_evbusu_stage not in COR_EVENT_BUS_SUBSCRIBER_STATES:
            cor_evbusu_base_e_issues.append(f"COR-evbusu-03: invalid stage {self.core_evbusu_stage}")
        return len(cor_evbusu_base_e_issues) == 0, cor_evbusu_base_e_issues


class CoreEventBusSubscriberBaseEntityProcessor:
    """Domain Event Bus Subscriber processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 52
    COR_BASE_ENTITY_FACTOR = 1.03

    def __init__(self):
        self._cor_evbusu_base_e_registry: Dict[str, CoreEventBusSubscriberBaseEntityRecord] = {}
        self._cor_evbusu_base_e_audit: List[str] = []

    def upsert_base_entity_evbusu(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreEventBusSubscriberBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in event_bus_subscriber."""
        cor_evbusu_base_e_rec = CoreEventBusSubscriberBaseEntityRecord(
            base_entity_id=rec_id,
            core_evbusu_stage=stage,
            uptime_pct_evbusu=float(value),
        )
        self._cor_evbusu_base_e_registry[rec_id] = cor_evbusu_base_e_rec
        self._cor_evbusu_base_e_audit.append(f"COR:evbusu:BaseEntity:{rec_id}={value:.2f}")
        return cor_evbusu_base_e_rec

    def evaluate_base_entity_cohort(self, cor_evbusu_base_e_samples: List[float]) -> Dict[str, Any]:
        """Compute BaseEntity cohort dispersion and z-score outlier count."""
        if not cor_evbusu_base_e_samples:
            return {"entity": "BaseEntity", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        cor_evbusu_base_e_scaled = [round((v * self.COR_BASE_ENTITY_FACTOR) + 4.3, 4) for v in cor_evbusu_base_e_samples]
        cor_evbusu_base_e_n = len(cor_evbusu_base_e_scaled)
        cor_evbusu_base_e_mean = sum(cor_evbusu_base_e_scaled) / float(cor_evbusu_base_e_n)
        cor_evbusu_base_e_var = sum((x - cor_evbusu_base_e_mean) ** 2 for x in cor_evbusu_base_e_scaled) / float(cor_evbusu_base_e_n)
        cor_evbusu_base_e_std = math.sqrt(cor_evbusu_base_e_var) or 1e-6
        cor_evbusu_base_e_outliers = sum(1 for x in cor_evbusu_base_e_scaled if abs(x - cor_evbusu_base_e_mean) > 2.0 * cor_evbusu_base_e_std)
        return {
            "entity": "BaseEntity",
            "metric": "uptime_pct",
            "count": cor_evbusu_base_e_n,
            "mean": round(cor_evbusu_base_e_mean, 4),
            "std_dev": round(cor_evbusu_base_e_std, 4),
            "outliers": cor_evbusu_base_e_outliers,
        }

    def filter_base_entity_above_evbusu(self, min_uptime_pct: float = 24.0) -> List[CoreEventBusSubscriberBaseEntityRecord]:
        """Return BaseEntity records in event_bus_subscriber where uptime_pct_evbusu >= threshold."""
        return [r for r in self._cor_evbusu_base_e_registry.values() if r.uptime_pct_evbusu >= min_uptime_pct]

    def export_base_entity_snapshot_evbusu(self) -> str:
        """Serialize BaseEntity event_bus_subscriber registry state as JSON snapshot."""
        cor_evbusu_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_evbusu_stage,
                "uptime_pct": r.uptime_pct_evbusu,
                "score": r.compute_base_entity_score_evbusu(),
            }
            for r in self._cor_evbusu_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "event_bus_subscriber", "entity": "BaseEntity", "rows": cor_evbusu_base_e_rows}, indent=2)

@dataclass
class CoreEventBusSubscriberMiddlewareHookRecord:
    """Domain Event Bus Subscriber record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_evbusu_stage: str = "DRAINING"
    error_rate_evbusu: float = 4.4
    cor_evbusu_middle_tags: List[str] = field(default_factory=lambda: ["COR", "evbusu", "middleware_hook"])
    cor_evbusu_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_evbusu(self, weight: float = 1.2) -> float:
        """Evaluate evbusu weighted error_rate score for MiddlewareHook."""
        cor_evbusu_middle_raw = (self.error_rate_evbusu * weight) + 1.4
        cor_evbusu_middle_clamped = max(3.0, min(81.0, cor_evbusu_middle_raw))
        return round(cor_evbusu_middle_clamped, 4)

    def validate_middleware_hook_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook event_bus_subscriber invariants and error_rate bounds [3.0, 81.0]."""
        cor_evbusu_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_evbusu_middle_issues.append("COR-evbusu-04: missing middleware_hook_id")
        if self.error_rate_evbusu < 3.0 or self.error_rate_evbusu > 81.0:
            cor_evbusu_middle_issues.append(f"COR-evbusu-04: error_rate={self.error_rate_evbusu} outside [3.0, 81.0]")
        if self.core_evbusu_stage not in COR_EVENT_BUS_SUBSCRIBER_STATES:
            cor_evbusu_middle_issues.append(f"COR-evbusu-04: invalid stage {self.core_evbusu_stage}")
        return len(cor_evbusu_middle_issues) == 0, cor_evbusu_middle_issues


class CoreEventBusSubscriberMiddlewareHookProcessor:
    """Domain Event Bus Subscriber processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 81
    COR_MIDDLEWARE_HOOK_FACTOR = 1.2

    def __init__(self):
        self._cor_evbusu_middle_registry: Dict[str, CoreEventBusSubscriberMiddlewareHookRecord] = {}
        self._cor_evbusu_middle_audit: List[str] = []

    def upsert_middleware_hook_evbusu(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreEventBusSubscriberMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in event_bus_subscriber."""
        cor_evbusu_middle_rec = CoreEventBusSubscriberMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_evbusu_stage=stage,
            error_rate_evbusu=float(value),
        )
        self._cor_evbusu_middle_registry[rec_id] = cor_evbusu_middle_rec
        self._cor_evbusu_middle_audit.append(f"COR:evbusu:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_evbusu_middle_rec

    def smooth_middleware_hook_series(self, cor_evbusu_middle_series: List[float], alpha: float = 0.52) -> Dict[str, Any]:
        """Apply exponential smoothing over MiddlewareHook error_rate time series."""
        if not cor_evbusu_middle_series:
            return {"entity": "MiddlewareHook", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        cor_evbusu_middle_ema = cor_evbusu_middle_series[0] * self.COR_MIDDLEWARE_HOOK_FACTOR
        cor_evbusu_middle_prev = cor_evbusu_middle_ema
        for cor_evbusu_middle_pt in cor_evbusu_middle_series[1:]:
            cor_evbusu_middle_prev = cor_evbusu_middle_ema
            cor_evbusu_middle_adj = (cor_evbusu_middle_pt * self.COR_MIDDLEWARE_HOOK_FACTOR) + 1.4
            cor_evbusu_middle_ema = (alpha * cor_evbusu_middle_adj) + ((1.0 - alpha) * cor_evbusu_middle_ema)
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "ema": round(cor_evbusu_middle_ema, 4),
            "slope": round(cor_evbusu_middle_ema - cor_evbusu_middle_prev, 4),
        }

    def filter_middleware_hook_above_evbusu(self, min_error_rate: float = 13.5) -> List[CoreEventBusSubscriberMiddlewareHookRecord]:
        """Return MiddlewareHook records in event_bus_subscriber where error_rate_evbusu >= threshold."""
        return [r for r in self._cor_evbusu_middle_registry.values() if r.error_rate_evbusu >= min_error_rate]

    def export_middleware_hook_snapshot_evbusu(self) -> str:
        """Serialize MiddlewareHook event_bus_subscriber registry state as JSON snapshot."""
        cor_evbusu_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_evbusu_stage,
                "error_rate": r.error_rate_evbusu,
                "score": r.compute_middleware_hook_score_evbusu(),
            }
            for r in self._cor_evbusu_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "event_bus_subscriber", "entity": "MiddlewareHook", "rows": cor_evbusu_middle_rows}, indent=2)

@dataclass
class CoreEventBusSubscriberSecurityTokenRecord:
    """Domain Event Bus Subscriber record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_evbusu_stage: str = "BOOTED"
    pool_util_evbusu: float = 17.2
    cor_evbusu_securi_tags: List[str] = field(default_factory=lambda: ["COR", "evbusu", "security_token"])
    cor_evbusu_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_evbusu(self, weight: float = 1.37) -> float:
        """Evaluate evbusu weighted pool_util score for SecurityToken."""
        cor_evbusu_securi_raw = (self.pool_util_evbusu * weight) + 3.2
        cor_evbusu_securi_clamped = max(14.0, min(110.0, cor_evbusu_securi_raw))
        return round(cor_evbusu_securi_clamped, 4)

    def validate_security_token_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken event_bus_subscriber invariants and pool_util bounds [14.0, 110.0]."""
        cor_evbusu_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_evbusu_securi_issues.append("COR-evbusu-05: missing security_token_id")
        if self.pool_util_evbusu < 14.0 or self.pool_util_evbusu > 110.0:
            cor_evbusu_securi_issues.append(f"COR-evbusu-05: pool_util={self.pool_util_evbusu} outside [14.0, 110.0]")
        if self.core_evbusu_stage not in COR_EVENT_BUS_SUBSCRIBER_STATES:
            cor_evbusu_securi_issues.append(f"COR-evbusu-05: invalid stage {self.core_evbusu_stage}")
        return len(cor_evbusu_securi_issues) == 0, cor_evbusu_securi_issues


class CoreEventBusSubscriberSecurityTokenProcessor:
    """Domain Event Bus Subscriber processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 110
    COR_SECURITY_TOKEN_FACTOR = 1.37

    def __init__(self):
        self._cor_evbusu_securi_registry: Dict[str, CoreEventBusSubscriberSecurityTokenRecord] = {}
        self._cor_evbusu_securi_audit: List[str] = []

    def upsert_security_token_evbusu(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreEventBusSubscriberSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in event_bus_subscriber."""
        cor_evbusu_securi_rec = CoreEventBusSubscriberSecurityTokenRecord(
            security_token_id=rec_id,
            core_evbusu_stage=stage,
            pool_util_evbusu=float(value),
        )
        self._cor_evbusu_securi_registry[rec_id] = cor_evbusu_securi_rec
        self._cor_evbusu_securi_audit.append(f"COR:evbusu:SecurityToken:{rec_id}={value:.2f}")
        return cor_evbusu_securi_rec

    def quantiles_security_token_band(self, cor_evbusu_securi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SecurityToken pool_util."""
        if not cor_evbusu_securi_values:
            return {"entity": "SecurityToken", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_evbusu_securi_sorted = sorted(round(v * self.COR_SECURITY_TOKEN_FACTOR + 3.2, 4) for v in cor_evbusu_securi_values)
        cor_evbusu_securi_k = len(cor_evbusu_securi_sorted) - 1
        cor_evbusu_securi_p25 = cor_evbusu_securi_sorted[int(0.25 * cor_evbusu_securi_k)]
        cor_evbusu_securi_p50 = cor_evbusu_securi_sorted[int(0.50 * cor_evbusu_securi_k)]
        cor_evbusu_securi_p90 = cor_evbusu_securi_sorted[int(0.90 * cor_evbusu_securi_k)]
        return {
            "entity": "SecurityToken",
            "metric": "pool_util",
            "p25": cor_evbusu_securi_p25,
            "p50": cor_evbusu_securi_p50,
            "p90": cor_evbusu_securi_p90,
        }

    def filter_security_token_above_evbusu(self, min_pool_util: float = 28.0) -> List[CoreEventBusSubscriberSecurityTokenRecord]:
        """Return SecurityToken records in event_bus_subscriber where pool_util_evbusu >= threshold."""
        return [r for r in self._cor_evbusu_securi_registry.values() if r.pool_util_evbusu >= min_pool_util]

    def export_security_token_snapshot_evbusu(self) -> str:
        """Serialize SecurityToken event_bus_subscriber registry state as JSON snapshot."""
        cor_evbusu_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_evbusu_stage,
                "pool_util": r.pool_util_evbusu,
                "score": r.compute_security_token_score_evbusu(),
            }
            for r in self._cor_evbusu_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "event_bus_subscriber", "entity": "SecurityToken", "rows": cor_evbusu_securi_rows}, indent=2)

@dataclass
class CoreEventBusSubscriberHealthProbeRecord:
    """Domain Event Bus Subscriber record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_evbusu_stage: str = "READY"
    latency_ms_evbusu: float = 25.3
    cor_evbusu_health_tags: List[str] = field(default_factory=lambda: ["COR", "evbusu", "health_probe"])
    cor_evbusu_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_evbusu(self, weight: float = 1.54) -> float:
        """Evaluate evbusu weighted latency_ms score for HealthProbe."""
        cor_evbusu_health_raw = (self.latency_ms_evbusu * weight) + 0.3
        cor_evbusu_health_clamped = max(25.0, min(139.0, cor_evbusu_health_raw))
        return round(cor_evbusu_health_clamped, 4)

    def validate_health_probe_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe event_bus_subscriber invariants and latency_ms bounds [25.0, 139.0]."""
        cor_evbusu_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_evbusu_health_issues.append("COR-evbusu-06: missing health_probe_id")
        if self.latency_ms_evbusu < 25.0 or self.latency_ms_evbusu > 139.0:
            cor_evbusu_health_issues.append(f"COR-evbusu-06: latency_ms={self.latency_ms_evbusu} outside [25.0, 139.0]")
        if self.core_evbusu_stage not in COR_EVENT_BUS_SUBSCRIBER_STATES:
            cor_evbusu_health_issues.append(f"COR-evbusu-06: invalid stage {self.core_evbusu_stage}")
        return len(cor_evbusu_health_issues) == 0, cor_evbusu_health_issues


class CoreEventBusSubscriberHealthProbeProcessor:
    """Domain Event Bus Subscriber processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 139
    COR_HEALTH_PROBE_FACTOR = 1.54

    def __init__(self):
        self._cor_evbusu_health_registry: Dict[str, CoreEventBusSubscriberHealthProbeRecord] = {}
        self._cor_evbusu_health_audit: List[str] = []

    def upsert_health_probe_evbusu(self, rec_id: str, value: float, stage: str = "READY") -> CoreEventBusSubscriberHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in event_bus_subscriber."""
        cor_evbusu_health_rec = CoreEventBusSubscriberHealthProbeRecord(
            health_probe_id=rec_id,
            core_evbusu_stage=stage,
            latency_ms_evbusu=float(value),
        )
        self._cor_evbusu_health_registry[rec_id] = cor_evbusu_health_rec
        self._cor_evbusu_health_audit.append(f"COR:evbusu:HealthProbe:{rec_id}={value:.2f}")
        return cor_evbusu_health_rec

    def audit_health_probe_drift(self, cor_evbusu_health_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HealthProbe threshold drift and integrity digest."""
        cor_evbusu_health_breaches = [x for x in cor_evbusu_health_obs if x < 25.0 or x > 139.0]
        cor_evbusu_health_digest_src = f"COR:evbusu:HealthProbe:{len(cor_evbusu_health_obs)}:{len(cor_evbusu_health_breaches)}"
        cor_evbusu_health_digest = hashlib.sha256(cor_evbusu_health_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_evbusu_health_ratio = round(len(cor_evbusu_health_breaches) / float(len(cor_evbusu_health_obs)), 4) if cor_evbusu_health_obs else 0.0
        return {
            "entity": "HealthProbe",
            "total": len(cor_evbusu_health_obs),
            "breaches": len(cor_evbusu_health_breaches),
            "breach_ratio": cor_evbusu_health_ratio,
            "digest": cor_evbusu_health_digest,
        }

    def filter_health_probe_above_evbusu(self, min_latency_ms: float = 42.5) -> List[CoreEventBusSubscriberHealthProbeRecord]:
        """Return HealthProbe records in event_bus_subscriber where latency_ms_evbusu >= threshold."""
        return [r for r in self._cor_evbusu_health_registry.values() if r.latency_ms_evbusu >= min_latency_ms]

    def export_health_probe_snapshot_evbusu(self) -> str:
        """Serialize HealthProbe event_bus_subscriber registry state as JSON snapshot."""
        cor_evbusu_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_evbusu_stage,
                "latency_ms": r.latency_ms_evbusu,
                "score": r.compute_health_probe_score_evbusu(),
            }
            for r in self._cor_evbusu_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "event_bus_subscriber", "entity": "HealthProbe", "rows": cor_evbusu_health_rows}, indent=2)
