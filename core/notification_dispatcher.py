"""Enterprise LMS Core: Alert & Notification Dispatcher.

Domain Code: COR | Module: core.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for SessionScope, TenantContext, and BaseEntity.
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

COR_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
COR_NOTIFICATION_DISPATCHER_SEED = 492
COR_NOTIFICATION_DISPATCHER_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_NOTIFICATION_DISPATCHER_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreNotificationDispatcherDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.67
    latency_ms: float = 1.6
    uptime_pct: float = 52.0
    error_rate: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_notification_dispatcher_492"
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

class CoreNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Core (COR)."""

    def __init__(self, capacity: int = 192):
        self.capacity = capacity
        self._core_notification_dispatcher_items: Dict[str, CoreNotificationDispatcherDescriptor] = {}
        self._core_notification_dispatcher_events: List[str] = []

    def register_session_scope_cor(self, item: CoreNotificationDispatcherDescriptor) -> CoreNotificationDispatcherDescriptor:
        """Register SessionScope descriptor inside Core notification_dispatcher."""
        uid = item.core_uid
        self._core_notification_dispatcher_items[uid] = item
        self._core_notification_dispatcher_events.append(f"COR:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_tenant_context_cor(self) -> Dict[str, Any]:
        """Summarize pool_util and latency_ms across registered TenantContext records."""
        items = list(self._core_notification_dispatcher_items.values())
        if not items:
            return {"domain": "core", "archetype": "notification_dispatcher", "count": 0, "pool_util_avg": 0.0}
        avg_m0 = sum(getattr(it, "pool_util", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "latency_ms", 0.0) for it in items) / len(items)
        return {
            "domain": "core",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "pool_util_avg": round(avg_m0, 4),
            "latency_ms_avg": round(avg_m1, 4),
        }

@dataclass
class CoreNotificationDispatcherSessionScopeRecord:
    """Alert & Notification Dispatcher record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_nodi_stage: str = "BOOTED"
    pool_util_nodi: float = 19.9
    cor_nodi_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "nodi", "session_scope"])
    cor_nodi_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_nodi(self, weight: float = 1.67) -> float:
        """Evaluate nodi weighted pool_util score for SessionScope."""
        cor_nodi_sessio_raw = (self.pool_util_nodi * weight) + 1.9
        cor_nodi_sessio_clamped = max(18.0, min(92.0, cor_nodi_sessio_raw))
        return round(cor_nodi_sessio_clamped, 4)

    def validate_session_scope_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope notification_dispatcher invariants and pool_util bounds [18.0, 92.0]."""
        cor_nodi_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_nodi_sessio_issues.append("COR-nodi-01: missing session_scope_id")
        if self.pool_util_nodi < 18.0 or self.pool_util_nodi > 92.0:
            cor_nodi_sessio_issues.append(f"COR-nodi-01: pool_util={self.pool_util_nodi} outside [18.0, 92.0]")
        if self.core_nodi_stage not in COR_NOTIFICATION_DISPATCHER_STATES:
            cor_nodi_sessio_issues.append(f"COR-nodi-01: invalid stage {self.core_nodi_stage}")
        return len(cor_nodi_sessio_issues) == 0, cor_nodi_sessio_issues


class CoreNotificationDispatcherSessionScopeProcessor:
    """Alert & Notification Dispatcher processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 92
    COR_SESSION_SCOPE_FACTOR = 1.67

    def __init__(self):
        self._cor_nodi_sessio_registry: Dict[str, CoreNotificationDispatcherSessionScopeRecord] = {}
        self._cor_nodi_sessio_audit: List[str] = []

    def upsert_session_scope_nodi(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreNotificationDispatcherSessionScopeRecord:
        """Create or update SessionScope record with pool_util in notification_dispatcher."""
        cor_nodi_sessio_rec = CoreNotificationDispatcherSessionScopeRecord(
            session_scope_id=rec_id,
            core_nodi_stage=stage,
            pool_util_nodi=float(value),
        )
        self._cor_nodi_sessio_registry[rec_id] = cor_nodi_sessio_rec
        self._cor_nodi_sessio_audit.append(f"COR:nodi:SessionScope:{rec_id}={value:.2f}")
        return cor_nodi_sessio_rec

    def quantiles_session_scope_band(self, cor_nodi_sessio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SessionScope pool_util."""
        if not cor_nodi_sessio_values:
            return {"entity": "SessionScope", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_nodi_sessio_sorted = sorted(round(v * self.COR_SESSION_SCOPE_FACTOR + 1.9, 4) for v in cor_nodi_sessio_values)
        cor_nodi_sessio_k = len(cor_nodi_sessio_sorted) - 1
        cor_nodi_sessio_p25 = cor_nodi_sessio_sorted[int(0.25 * cor_nodi_sessio_k)]
        cor_nodi_sessio_p50 = cor_nodi_sessio_sorted[int(0.50 * cor_nodi_sessio_k)]
        cor_nodi_sessio_p90 = cor_nodi_sessio_sorted[int(0.90 * cor_nodi_sessio_k)]
        return {
            "entity": "SessionScope",
            "metric": "pool_util",
            "p25": cor_nodi_sessio_p25,
            "p50": cor_nodi_sessio_p50,
            "p90": cor_nodi_sessio_p90,
        }

    def filter_session_scope_above_nodi(self, min_pool_util: float = 18.0) -> List[CoreNotificationDispatcherSessionScopeRecord]:
        """Return SessionScope records in notification_dispatcher where pool_util_nodi >= threshold."""
        return [r for r in self._cor_nodi_sessio_registry.values() if r.pool_util_nodi >= min_pool_util]

    def export_session_scope_snapshot_nodi(self) -> str:
        """Serialize SessionScope notification_dispatcher registry state as JSON snapshot."""
        cor_nodi_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_nodi_stage,
                "pool_util": r.pool_util_nodi,
                "score": r.compute_session_scope_score_nodi(),
            }
            for r in self._cor_nodi_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "notification_dispatcher", "entity": "SessionScope", "rows": cor_nodi_sessio_rows}, indent=2)

@dataclass
class CoreNotificationDispatcherTenantContextRecord:
    """Alert & Notification Dispatcher record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_nodi_stage: str = "READY"
    latency_ms_nodi: float = 8.1
    cor_nodi_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "nodi", "tenant_context"])
    cor_nodi_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_nodi(self, weight: float = 1.84) -> float:
        """Evaluate nodi weighted latency_ms score for TenantContext."""
        cor_nodi_tenant_raw = (self.latency_ms_nodi * weight) + 4.1
        cor_nodi_tenant_clamped = max(4.0, min(121.0, cor_nodi_tenant_raw))
        return round(cor_nodi_tenant_clamped, 4)

    def validate_tenant_context_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext notification_dispatcher invariants and latency_ms bounds [4.0, 121.0]."""
        cor_nodi_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_nodi_tenant_issues.append("COR-nodi-02: missing tenant_context_id")
        if self.latency_ms_nodi < 4.0 or self.latency_ms_nodi > 121.0:
            cor_nodi_tenant_issues.append(f"COR-nodi-02: latency_ms={self.latency_ms_nodi} outside [4.0, 121.0]")
        if self.core_nodi_stage not in COR_NOTIFICATION_DISPATCHER_STATES:
            cor_nodi_tenant_issues.append(f"COR-nodi-02: invalid stage {self.core_nodi_stage}")
        return len(cor_nodi_tenant_issues) == 0, cor_nodi_tenant_issues


class CoreNotificationDispatcherTenantContextProcessor:
    """Alert & Notification Dispatcher processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 121
    COR_TENANT_CONTEXT_FACTOR = 1.84

    def __init__(self):
        self._cor_nodi_tenant_registry: Dict[str, CoreNotificationDispatcherTenantContextRecord] = {}
        self._cor_nodi_tenant_audit: List[str] = []

    def upsert_tenant_context_nodi(self, rec_id: str, value: float, stage: str = "READY") -> CoreNotificationDispatcherTenantContextRecord:
        """Create or update TenantContext record with latency_ms in notification_dispatcher."""
        cor_nodi_tenant_rec = CoreNotificationDispatcherTenantContextRecord(
            tenant_context_id=rec_id,
            core_nodi_stage=stage,
            latency_ms_nodi=float(value),
        )
        self._cor_nodi_tenant_registry[rec_id] = cor_nodi_tenant_rec
        self._cor_nodi_tenant_audit.append(f"COR:nodi:TenantContext:{rec_id}={value:.2f}")
        return cor_nodi_tenant_rec

    def audit_tenant_context_drift(self, cor_nodi_tenant_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TenantContext threshold drift and integrity digest."""
        cor_nodi_tenant_breaches = [x for x in cor_nodi_tenant_obs if x < 4.0 or x > 121.0]
        cor_nodi_tenant_digest_src = f"COR:nodi:TenantContext:{len(cor_nodi_tenant_obs)}:{len(cor_nodi_tenant_breaches)}"
        cor_nodi_tenant_digest = hashlib.sha256(cor_nodi_tenant_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_nodi_tenant_ratio = round(len(cor_nodi_tenant_breaches) / float(len(cor_nodi_tenant_obs)), 4) if cor_nodi_tenant_obs else 0.0
        return {
            "entity": "TenantContext",
            "total": len(cor_nodi_tenant_obs),
            "breaches": len(cor_nodi_tenant_breaches),
            "breach_ratio": cor_nodi_tenant_ratio,
            "digest": cor_nodi_tenant_digest,
        }

    def filter_tenant_context_above_nodi(self, min_latency_ms: float = 7.5) -> List[CoreNotificationDispatcherTenantContextRecord]:
        """Return TenantContext records in notification_dispatcher where latency_ms_nodi >= threshold."""
        return [r for r in self._cor_nodi_tenant_registry.values() if r.latency_ms_nodi >= min_latency_ms]

    def export_tenant_context_snapshot_nodi(self) -> str:
        """Serialize TenantContext notification_dispatcher registry state as JSON snapshot."""
        cor_nodi_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_nodi_stage,
                "latency_ms": r.latency_ms_nodi,
                "score": r.compute_tenant_context_score_nodi(),
            }
            for r in self._cor_nodi_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "notification_dispatcher", "entity": "TenantContext", "rows": cor_nodi_tenant_rows}, indent=2)

@dataclass
class CoreNotificationDispatcherBaseEntityRecord:
    """Alert & Notification Dispatcher record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_nodi_stage: str = "DEGRADED"
    uptime_pct_nodi: float = 16.6
    cor_nodi_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "nodi", "base_entity"])
    cor_nodi_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_nodi(self, weight: float = 1.16) -> float:
        """Evaluate nodi weighted uptime_pct score for BaseEntity."""
        cor_nodi_base_e_raw = (self.uptime_pct_nodi * weight) + 1.6
        cor_nodi_base_e_clamped = max(15.0, min(150.0, cor_nodi_base_e_raw))
        return round(cor_nodi_base_e_clamped, 4)

    def validate_base_entity_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity notification_dispatcher invariants and uptime_pct bounds [15.0, 150.0]."""
        cor_nodi_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_nodi_base_e_issues.append("COR-nodi-03: missing base_entity_id")
        if self.uptime_pct_nodi < 15.0 or self.uptime_pct_nodi > 150.0:
            cor_nodi_base_e_issues.append(f"COR-nodi-03: uptime_pct={self.uptime_pct_nodi} outside [15.0, 150.0]")
        if self.core_nodi_stage not in COR_NOTIFICATION_DISPATCHER_STATES:
            cor_nodi_base_e_issues.append(f"COR-nodi-03: invalid stage {self.core_nodi_stage}")
        return len(cor_nodi_base_e_issues) == 0, cor_nodi_base_e_issues


class CoreNotificationDispatcherBaseEntityProcessor:
    """Alert & Notification Dispatcher processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 150
    COR_BASE_ENTITY_FACTOR = 1.16

    def __init__(self):
        self._cor_nodi_base_e_registry: Dict[str, CoreNotificationDispatcherBaseEntityRecord] = {}
        self._cor_nodi_base_e_audit: List[str] = []

    def upsert_base_entity_nodi(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreNotificationDispatcherBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in notification_dispatcher."""
        cor_nodi_base_e_rec = CoreNotificationDispatcherBaseEntityRecord(
            base_entity_id=rec_id,
            core_nodi_stage=stage,
            uptime_pct_nodi=float(value),
        )
        self._cor_nodi_base_e_registry[rec_id] = cor_nodi_base_e_rec
        self._cor_nodi_base_e_audit.append(f"COR:nodi:BaseEntity:{rec_id}={value:.2f}")
        return cor_nodi_base_e_rec

    def entropy_base_entity_buckets(self, cor_nodi_base_e_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for BaseEntity."""
        if not cor_nodi_base_e_points:
            return {"entity": "BaseEntity", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        cor_nodi_base_e_lo, cor_nodi_base_e_hi = min(cor_nodi_base_e_points), max(cor_nodi_base_e_points)
        cor_nodi_base_e_span = (cor_nodi_base_e_hi - cor_nodi_base_e_lo) or 1.0
        cor_nodi_base_e_hist = [0] * bins
        for cor_nodi_base_e_p in cor_nodi_base_e_points:
            cor_nodi_base_e_bi = min(bins - 1, int(((cor_nodi_base_e_p - cor_nodi_base_e_lo) / cor_nodi_base_e_span) * bins))
            cor_nodi_base_e_hist[cor_nodi_base_e_bi] += 1
        cor_nodi_base_e_tot = float(len(cor_nodi_base_e_points))
        cor_nodi_base_e_ent = -sum((c / cor_nodi_base_e_tot) * math.log2(c / cor_nodi_base_e_tot) for c in cor_nodi_base_e_hist if c > 0)
        return {
            "entity": "BaseEntity",
            "bins": cor_nodi_base_e_hist,
            "entropy": round(cor_nodi_base_e_ent, 4),
        }

    def filter_base_entity_above_nodi(self, min_uptime_pct: float = 22.0) -> List[CoreNotificationDispatcherBaseEntityRecord]:
        """Return BaseEntity records in notification_dispatcher where uptime_pct_nodi >= threshold."""
        return [r for r in self._cor_nodi_base_e_registry.values() if r.uptime_pct_nodi >= min_uptime_pct]

    def export_base_entity_snapshot_nodi(self) -> str:
        """Serialize BaseEntity notification_dispatcher registry state as JSON snapshot."""
        cor_nodi_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_nodi_stage,
                "uptime_pct": r.uptime_pct_nodi,
                "score": r.compute_base_entity_score_nodi(),
            }
            for r in self._cor_nodi_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "notification_dispatcher", "entity": "BaseEntity", "rows": cor_nodi_base_e_rows}, indent=2)

@dataclass
class CoreNotificationDispatcherMiddlewareHookRecord:
    """Alert & Notification Dispatcher record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_nodi_stage: str = "DRAINING"
    error_rate_nodi: float = 4.8
    cor_nodi_middle_tags: List[str] = field(default_factory=lambda: ["COR", "nodi", "middleware_hook"])
    cor_nodi_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_nodi(self, weight: float = 1.33) -> float:
        """Evaluate nodi weighted error_rate score for MiddlewareHook."""
        cor_nodi_middle_raw = (self.error_rate_nodi * weight) + 3.8
        cor_nodi_middle_clamped = max(1.0, min(179.0, cor_nodi_middle_raw))
        return round(cor_nodi_middle_clamped, 4)

    def validate_middleware_hook_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook notification_dispatcher invariants and error_rate bounds [1.0, 179.0]."""
        cor_nodi_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_nodi_middle_issues.append("COR-nodi-04: missing middleware_hook_id")
        if self.error_rate_nodi < 1.0 or self.error_rate_nodi > 179.0:
            cor_nodi_middle_issues.append(f"COR-nodi-04: error_rate={self.error_rate_nodi} outside [1.0, 179.0]")
        if self.core_nodi_stage not in COR_NOTIFICATION_DISPATCHER_STATES:
            cor_nodi_middle_issues.append(f"COR-nodi-04: invalid stage {self.core_nodi_stage}")
        return len(cor_nodi_middle_issues) == 0, cor_nodi_middle_issues


class CoreNotificationDispatcherMiddlewareHookProcessor:
    """Alert & Notification Dispatcher processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 179
    COR_MIDDLEWARE_HOOK_FACTOR = 1.33

    def __init__(self):
        self._cor_nodi_middle_registry: Dict[str, CoreNotificationDispatcherMiddlewareHookRecord] = {}
        self._cor_nodi_middle_audit: List[str] = []

    def upsert_middleware_hook_nodi(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreNotificationDispatcherMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in notification_dispatcher."""
        cor_nodi_middle_rec = CoreNotificationDispatcherMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_nodi_stage=stage,
            error_rate_nodi=float(value),
        )
        self._cor_nodi_middle_registry[rec_id] = cor_nodi_middle_rec
        self._cor_nodi_middle_audit.append(f"COR:nodi:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_nodi_middle_rec

    def evaluate_middleware_hook_cohort(self, cor_nodi_middle_samples: List[float]) -> Dict[str, Any]:
        """Compute MiddlewareHook cohort dispersion and z-score outlier count."""
        if not cor_nodi_middle_samples:
            return {"entity": "MiddlewareHook", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        cor_nodi_middle_scaled = [round((v * self.COR_MIDDLEWARE_HOOK_FACTOR) + 3.8, 4) for v in cor_nodi_middle_samples]
        cor_nodi_middle_n = len(cor_nodi_middle_scaled)
        cor_nodi_middle_mean = sum(cor_nodi_middle_scaled) / float(cor_nodi_middle_n)
        cor_nodi_middle_var = sum((x - cor_nodi_middle_mean) ** 2 for x in cor_nodi_middle_scaled) / float(cor_nodi_middle_n)
        cor_nodi_middle_std = math.sqrt(cor_nodi_middle_var) or 1e-6
        cor_nodi_middle_outliers = sum(1 for x in cor_nodi_middle_scaled if abs(x - cor_nodi_middle_mean) > 2.0 * cor_nodi_middle_std)
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "count": cor_nodi_middle_n,
            "mean": round(cor_nodi_middle_mean, 4),
            "std_dev": round(cor_nodi_middle_std, 4),
            "outliers": cor_nodi_middle_outliers,
        }

    def filter_middleware_hook_above_nodi(self, min_error_rate: float = 11.5) -> List[CoreNotificationDispatcherMiddlewareHookRecord]:
        """Return MiddlewareHook records in notification_dispatcher where error_rate_nodi >= threshold."""
        return [r for r in self._cor_nodi_middle_registry.values() if r.error_rate_nodi >= min_error_rate]

    def export_middleware_hook_snapshot_nodi(self) -> str:
        """Serialize MiddlewareHook notification_dispatcher registry state as JSON snapshot."""
        cor_nodi_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_nodi_stage,
                "error_rate": r.error_rate_nodi,
                "score": r.compute_middleware_hook_score_nodi(),
            }
            for r in self._cor_nodi_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "notification_dispatcher", "entity": "MiddlewareHook", "rows": cor_nodi_middle_rows}, indent=2)

@dataclass
class CoreNotificationDispatcherSecurityTokenRecord:
    """Alert & Notification Dispatcher record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_nodi_stage: str = "BOOTED"
    pool_util_nodi: float = 13.3
    cor_nodi_securi_tags: List[str] = field(default_factory=lambda: ["COR", "nodi", "security_token"])
    cor_nodi_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_nodi(self, weight: float = 1.5) -> float:
        """Evaluate nodi weighted pool_util score for SecurityToken."""
        cor_nodi_securi_raw = (self.pool_util_nodi * weight) + 1.3
        cor_nodi_securi_clamped = max(12.0, min(58.0, cor_nodi_securi_raw))
        return round(cor_nodi_securi_clamped, 4)

    def validate_security_token_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken notification_dispatcher invariants and pool_util bounds [12.0, 58.0]."""
        cor_nodi_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_nodi_securi_issues.append("COR-nodi-05: missing security_token_id")
        if self.pool_util_nodi < 12.0 or self.pool_util_nodi > 58.0:
            cor_nodi_securi_issues.append(f"COR-nodi-05: pool_util={self.pool_util_nodi} outside [12.0, 58.0]")
        if self.core_nodi_stage not in COR_NOTIFICATION_DISPATCHER_STATES:
            cor_nodi_securi_issues.append(f"COR-nodi-05: invalid stage {self.core_nodi_stage}")
        return len(cor_nodi_securi_issues) == 0, cor_nodi_securi_issues


class CoreNotificationDispatcherSecurityTokenProcessor:
    """Alert & Notification Dispatcher processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 58
    COR_SECURITY_TOKEN_FACTOR = 1.5

    def __init__(self):
        self._cor_nodi_securi_registry: Dict[str, CoreNotificationDispatcherSecurityTokenRecord] = {}
        self._cor_nodi_securi_audit: List[str] = []

    def upsert_security_token_nodi(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreNotificationDispatcherSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in notification_dispatcher."""
        cor_nodi_securi_rec = CoreNotificationDispatcherSecurityTokenRecord(
            security_token_id=rec_id,
            core_nodi_stage=stage,
            pool_util_nodi=float(value),
        )
        self._cor_nodi_securi_registry[rec_id] = cor_nodi_securi_rec
        self._cor_nodi_securi_audit.append(f"COR:nodi:SecurityToken:{rec_id}={value:.2f}")
        return cor_nodi_securi_rec

    def smooth_security_token_series(self, cor_nodi_securi_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over SecurityToken pool_util time series."""
        if not cor_nodi_securi_series:
            return {"entity": "SecurityToken", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        cor_nodi_securi_ema = cor_nodi_securi_series[0] * self.COR_SECURITY_TOKEN_FACTOR
        cor_nodi_securi_prev = cor_nodi_securi_ema
        for cor_nodi_securi_pt in cor_nodi_securi_series[1:]:
            cor_nodi_securi_prev = cor_nodi_securi_ema
            cor_nodi_securi_adj = (cor_nodi_securi_pt * self.COR_SECURITY_TOKEN_FACTOR) + 1.3
            cor_nodi_securi_ema = (alpha * cor_nodi_securi_adj) + ((1.0 - alpha) * cor_nodi_securi_ema)
        return {
            "entity": "SecurityToken",
            "metric": "pool_util",
            "ema": round(cor_nodi_securi_ema, 4),
            "slope": round(cor_nodi_securi_ema - cor_nodi_securi_prev, 4),
        }

    def filter_security_token_above_nodi(self, min_pool_util: float = 26.0) -> List[CoreNotificationDispatcherSecurityTokenRecord]:
        """Return SecurityToken records in notification_dispatcher where pool_util_nodi >= threshold."""
        return [r for r in self._cor_nodi_securi_registry.values() if r.pool_util_nodi >= min_pool_util]

    def export_security_token_snapshot_nodi(self) -> str:
        """Serialize SecurityToken notification_dispatcher registry state as JSON snapshot."""
        cor_nodi_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_nodi_stage,
                "pool_util": r.pool_util_nodi,
                "score": r.compute_security_token_score_nodi(),
            }
            for r in self._cor_nodi_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "notification_dispatcher", "entity": "SecurityToken", "rows": cor_nodi_securi_rows}, indent=2)

@dataclass
class CoreNotificationDispatcherHealthProbeRecord:
    """Alert & Notification Dispatcher record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_nodi_stage: str = "READY"
    latency_ms_nodi: float = 26.5
    cor_nodi_health_tags: List[str] = field(default_factory=lambda: ["COR", "nodi", "health_probe"])
    cor_nodi_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_nodi(self, weight: float = 1.67) -> float:
        """Evaluate nodi weighted latency_ms score for HealthProbe."""
        cor_nodi_health_raw = (self.latency_ms_nodi * weight) + 3.5
        cor_nodi_health_clamped = max(23.0, min(87.0, cor_nodi_health_raw))
        return round(cor_nodi_health_clamped, 4)

    def validate_health_probe_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe notification_dispatcher invariants and latency_ms bounds [23.0, 87.0]."""
        cor_nodi_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_nodi_health_issues.append("COR-nodi-06: missing health_probe_id")
        if self.latency_ms_nodi < 23.0 or self.latency_ms_nodi > 87.0:
            cor_nodi_health_issues.append(f"COR-nodi-06: latency_ms={self.latency_ms_nodi} outside [23.0, 87.0]")
        if self.core_nodi_stage not in COR_NOTIFICATION_DISPATCHER_STATES:
            cor_nodi_health_issues.append(f"COR-nodi-06: invalid stage {self.core_nodi_stage}")
        return len(cor_nodi_health_issues) == 0, cor_nodi_health_issues


class CoreNotificationDispatcherHealthProbeProcessor:
    """Alert & Notification Dispatcher processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 87
    COR_HEALTH_PROBE_FACTOR = 1.67

    def __init__(self):
        self._cor_nodi_health_registry: Dict[str, CoreNotificationDispatcherHealthProbeRecord] = {}
        self._cor_nodi_health_audit: List[str] = []

    def upsert_health_probe_nodi(self, rec_id: str, value: float, stage: str = "READY") -> CoreNotificationDispatcherHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in notification_dispatcher."""
        cor_nodi_health_rec = CoreNotificationDispatcherHealthProbeRecord(
            health_probe_id=rec_id,
            core_nodi_stage=stage,
            latency_ms_nodi=float(value),
        )
        self._cor_nodi_health_registry[rec_id] = cor_nodi_health_rec
        self._cor_nodi_health_audit.append(f"COR:nodi:HealthProbe:{rec_id}={value:.2f}")
        return cor_nodi_health_rec

    def quantiles_health_probe_band(self, cor_nodi_health_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HealthProbe latency_ms."""
        if not cor_nodi_health_values:
            return {"entity": "HealthProbe", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_nodi_health_sorted = sorted(round(v * self.COR_HEALTH_PROBE_FACTOR + 3.5, 4) for v in cor_nodi_health_values)
        cor_nodi_health_k = len(cor_nodi_health_sorted) - 1
        cor_nodi_health_p25 = cor_nodi_health_sorted[int(0.25 * cor_nodi_health_k)]
        cor_nodi_health_p50 = cor_nodi_health_sorted[int(0.50 * cor_nodi_health_k)]
        cor_nodi_health_p90 = cor_nodi_health_sorted[int(0.90 * cor_nodi_health_k)]
        return {
            "entity": "HealthProbe",
            "metric": "latency_ms",
            "p25": cor_nodi_health_p25,
            "p50": cor_nodi_health_p50,
            "p90": cor_nodi_health_p90,
        }

    def filter_health_probe_above_nodi(self, min_latency_ms: float = 40.5) -> List[CoreNotificationDispatcherHealthProbeRecord]:
        """Return HealthProbe records in notification_dispatcher where latency_ms_nodi >= threshold."""
        return [r for r in self._cor_nodi_health_registry.values() if r.latency_ms_nodi >= min_latency_ms]

    def export_health_probe_snapshot_nodi(self) -> str:
        """Serialize HealthProbe notification_dispatcher registry state as JSON snapshot."""
        cor_nodi_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_nodi_stage,
                "latency_ms": r.latency_ms_nodi,
                "score": r.compute_health_probe_score_nodi(),
            }
            for r in self._cor_nodi_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "notification_dispatcher", "entity": "HealthProbe", "rows": cor_nodi_health_rows}, indent=2)
