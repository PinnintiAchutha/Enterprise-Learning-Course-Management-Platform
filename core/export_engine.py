"""Enterprise LMS Core: Multi-Format Export Engine.

Domain Code: COR | Module: core.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for SessionScope, TenantContext, and BaseEntity.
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

COR_EXPORT_ENGINE_VERSION = "2.6.4"
COR_EXPORT_ENGINE_SEED = 464
COR_EXPORT_ENGINE_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_EXPORT_ENGINE_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreExportEngineDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.39
    latency_ms: float = 1.7
    uptime_pct: float = 24.0
    error_rate: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_export_engine_464"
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

class CoreExportEngineService:
    """Specialized Multi-Format Export Engine controller for Core (COR)."""

    def __init__(self, capacity: int = 164):
        self.capacity = capacity
        self._core_export_engine_items: Dict[str, CoreExportEngineDescriptor] = {}
        self._core_export_engine_events: List[str] = []

    def register_session_scope_cor(self, item: CoreExportEngineDescriptor) -> CoreExportEngineDescriptor:
        """Register SessionScope descriptor inside Core export_engine."""
        uid = item.core_uid
        self._core_export_engine_items[uid] = item
        self._core_export_engine_events.append(f"COR:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_tenant_context_cor(self) -> Dict[str, Any]:
        """Summarize pool_util and latency_ms across registered TenantContext records."""
        items = list(self._core_export_engine_items.values())
        if not items:
            return {"domain": "core", "archetype": "export_engine", "count": 0, "pool_util_avg": 0.0}
        avg_m0 = sum(getattr(it, "pool_util", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "latency_ms", 0.0) for it in items) / len(items)
        return {
            "domain": "core",
            "archetype": "export_engine",
            "count": len(items),
            "pool_util_avg": round(avg_m0, 4),
            "latency_ms_avg": round(avg_m1, 4),
        }

@dataclass
class CoreExportEngineSessionScopeRecord:
    """Multi-Format Export Engine record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_exen_stage: str = "BOOTED"
    pool_util_exen: float = 17.9
    cor_exen_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "exen", "session_scope"])
    cor_exen_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_exen(self, weight: float = 1.39) -> float:
        """Evaluate exen weighted pool_util score for SessionScope."""
        cor_exen_sessio_raw = (self.pool_util_exen * weight) + 2.9
        cor_exen_sessio_clamped = max(15.0, min(64.0, cor_exen_sessio_raw))
        return round(cor_exen_sessio_clamped, 4)

    def validate_session_scope_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope export_engine invariants and pool_util bounds [15.0, 64.0]."""
        cor_exen_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_exen_sessio_issues.append("COR-exen-01: missing session_scope_id")
        if self.pool_util_exen < 15.0 or self.pool_util_exen > 64.0:
            cor_exen_sessio_issues.append(f"COR-exen-01: pool_util={self.pool_util_exen} outside [15.0, 64.0]")
        if self.core_exen_stage not in COR_EXPORT_ENGINE_STATES:
            cor_exen_sessio_issues.append(f"COR-exen-01: invalid stage {self.core_exen_stage}")
        return len(cor_exen_sessio_issues) == 0, cor_exen_sessio_issues


class CoreExportEngineSessionScopeProcessor:
    """Multi-Format Export Engine processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 64
    COR_SESSION_SCOPE_FACTOR = 1.39

    def __init__(self):
        self._cor_exen_sessio_registry: Dict[str, CoreExportEngineSessionScopeRecord] = {}
        self._cor_exen_sessio_audit: List[str] = []

    def upsert_session_scope_exen(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreExportEngineSessionScopeRecord:
        """Create or update SessionScope record with pool_util in export_engine."""
        cor_exen_sessio_rec = CoreExportEngineSessionScopeRecord(
            session_scope_id=rec_id,
            core_exen_stage=stage,
            pool_util_exen=float(value),
        )
        self._cor_exen_sessio_registry[rec_id] = cor_exen_sessio_rec
        self._cor_exen_sessio_audit.append(f"COR:exen:SessionScope:{rec_id}={value:.2f}")
        return cor_exen_sessio_rec

    def audit_session_scope_drift(self, cor_exen_sessio_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SessionScope threshold drift and integrity digest."""
        cor_exen_sessio_breaches = [x for x in cor_exen_sessio_obs if x < 15.0 or x > 64.0]
        cor_exen_sessio_digest_src = f"COR:exen:SessionScope:{len(cor_exen_sessio_obs)}:{len(cor_exen_sessio_breaches)}"
        cor_exen_sessio_digest = hashlib.sha256(cor_exen_sessio_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_exen_sessio_ratio = round(len(cor_exen_sessio_breaches) / float(len(cor_exen_sessio_obs)), 4) if cor_exen_sessio_obs else 0.0
        return {
            "entity": "SessionScope",
            "total": len(cor_exen_sessio_obs),
            "breaches": len(cor_exen_sessio_breaches),
            "breach_ratio": cor_exen_sessio_ratio,
            "digest": cor_exen_sessio_digest,
        }

    def filter_session_scope_above_exen(self, min_pool_util: float = 15.0) -> List[CoreExportEngineSessionScopeRecord]:
        """Return SessionScope records in export_engine where pool_util_exen >= threshold."""
        return [r for r in self._cor_exen_sessio_registry.values() if r.pool_util_exen >= min_pool_util]

    def export_session_scope_snapshot_exen(self) -> str:
        """Serialize SessionScope export_engine registry state as JSON snapshot."""
        cor_exen_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_exen_stage,
                "pool_util": r.pool_util_exen,
                "score": r.compute_session_scope_score_exen(),
            }
            for r in self._cor_exen_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "export_engine", "entity": "SessionScope", "rows": cor_exen_sessio_rows}, indent=2)

@dataclass
class CoreExportEngineTenantContextRecord:
    """Multi-Format Export Engine record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_exen_stage: str = "READY"
    latency_ms_exen: float = 3.3
    cor_exen_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "exen", "tenant_context"])
    cor_exen_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_exen(self, weight: float = 1.56) -> float:
        """Evaluate exen weighted latency_ms score for TenantContext."""
        cor_exen_tenant_raw = (self.latency_ms_exen * weight) + 2.3
        cor_exen_tenant_clamped = max(1.0, min(93.0, cor_exen_tenant_raw))
        return round(cor_exen_tenant_clamped, 4)

    def validate_tenant_context_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext export_engine invariants and latency_ms bounds [1.0, 93.0]."""
        cor_exen_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_exen_tenant_issues.append("COR-exen-02: missing tenant_context_id")
        if self.latency_ms_exen < 1.0 or self.latency_ms_exen > 93.0:
            cor_exen_tenant_issues.append(f"COR-exen-02: latency_ms={self.latency_ms_exen} outside [1.0, 93.0]")
        if self.core_exen_stage not in COR_EXPORT_ENGINE_STATES:
            cor_exen_tenant_issues.append(f"COR-exen-02: invalid stage {self.core_exen_stage}")
        return len(cor_exen_tenant_issues) == 0, cor_exen_tenant_issues


class CoreExportEngineTenantContextProcessor:
    """Multi-Format Export Engine processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 93
    COR_TENANT_CONTEXT_FACTOR = 1.56

    def __init__(self):
        self._cor_exen_tenant_registry: Dict[str, CoreExportEngineTenantContextRecord] = {}
        self._cor_exen_tenant_audit: List[str] = []

    def upsert_tenant_context_exen(self, rec_id: str, value: float, stage: str = "READY") -> CoreExportEngineTenantContextRecord:
        """Create or update TenantContext record with latency_ms in export_engine."""
        cor_exen_tenant_rec = CoreExportEngineTenantContextRecord(
            tenant_context_id=rec_id,
            core_exen_stage=stage,
            latency_ms_exen=float(value),
        )
        self._cor_exen_tenant_registry[rec_id] = cor_exen_tenant_rec
        self._cor_exen_tenant_audit.append(f"COR:exen:TenantContext:{rec_id}={value:.2f}")
        return cor_exen_tenant_rec

    def entropy_tenant_context_buckets(self, cor_exen_tenant_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TenantContext."""
        if not cor_exen_tenant_points:
            return {"entity": "TenantContext", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        cor_exen_tenant_lo, cor_exen_tenant_hi = min(cor_exen_tenant_points), max(cor_exen_tenant_points)
        cor_exen_tenant_span = (cor_exen_tenant_hi - cor_exen_tenant_lo) or 1.0
        cor_exen_tenant_hist = [0] * bins
        for cor_exen_tenant_p in cor_exen_tenant_points:
            cor_exen_tenant_bi = min(bins - 1, int(((cor_exen_tenant_p - cor_exen_tenant_lo) / cor_exen_tenant_span) * bins))
            cor_exen_tenant_hist[cor_exen_tenant_bi] += 1
        cor_exen_tenant_tot = float(len(cor_exen_tenant_points))
        cor_exen_tenant_ent = -sum((c / cor_exen_tenant_tot) * math.log2(c / cor_exen_tenant_tot) for c in cor_exen_tenant_hist if c > 0)
        return {
            "entity": "TenantContext",
            "bins": cor_exen_tenant_hist,
            "entropy": round(cor_exen_tenant_ent, 4),
        }

    def filter_tenant_context_above_exen(self, min_latency_ms: float = 4.5) -> List[CoreExportEngineTenantContextRecord]:
        """Return TenantContext records in export_engine where latency_ms_exen >= threshold."""
        return [r for r in self._cor_exen_tenant_registry.values() if r.latency_ms_exen >= min_latency_ms]

    def export_tenant_context_snapshot_exen(self) -> str:
        """Serialize TenantContext export_engine registry state as JSON snapshot."""
        cor_exen_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_exen_stage,
                "latency_ms": r.latency_ms_exen,
                "score": r.compute_tenant_context_score_exen(),
            }
            for r in self._cor_exen_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "export_engine", "entity": "TenantContext", "rows": cor_exen_tenant_rows}, indent=2)

@dataclass
class CoreExportEngineBaseEntityRecord:
    """Multi-Format Export Engine record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_exen_stage: str = "DEGRADED"
    uptime_pct_exen: float = 13.7
    cor_exen_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "exen", "base_entity"])
    cor_exen_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_exen(self, weight: float = 1.73) -> float:
        """Evaluate exen weighted uptime_pct score for BaseEntity."""
        cor_exen_base_e_raw = (self.uptime_pct_exen * weight) + 1.7
        cor_exen_base_e_clamped = max(12.0, min(122.0, cor_exen_base_e_raw))
        return round(cor_exen_base_e_clamped, 4)

    def validate_base_entity_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity export_engine invariants and uptime_pct bounds [12.0, 122.0]."""
        cor_exen_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_exen_base_e_issues.append("COR-exen-03: missing base_entity_id")
        if self.uptime_pct_exen < 12.0 or self.uptime_pct_exen > 122.0:
            cor_exen_base_e_issues.append(f"COR-exen-03: uptime_pct={self.uptime_pct_exen} outside [12.0, 122.0]")
        if self.core_exen_stage not in COR_EXPORT_ENGINE_STATES:
            cor_exen_base_e_issues.append(f"COR-exen-03: invalid stage {self.core_exen_stage}")
        return len(cor_exen_base_e_issues) == 0, cor_exen_base_e_issues


class CoreExportEngineBaseEntityProcessor:
    """Multi-Format Export Engine processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 122
    COR_BASE_ENTITY_FACTOR = 1.73

    def __init__(self):
        self._cor_exen_base_e_registry: Dict[str, CoreExportEngineBaseEntityRecord] = {}
        self._cor_exen_base_e_audit: List[str] = []

    def upsert_base_entity_exen(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreExportEngineBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in export_engine."""
        cor_exen_base_e_rec = CoreExportEngineBaseEntityRecord(
            base_entity_id=rec_id,
            core_exen_stage=stage,
            uptime_pct_exen=float(value),
        )
        self._cor_exen_base_e_registry[rec_id] = cor_exen_base_e_rec
        self._cor_exen_base_e_audit.append(f"COR:exen:BaseEntity:{rec_id}={value:.2f}")
        return cor_exen_base_e_rec

    def evaluate_base_entity_cohort(self, cor_exen_base_e_samples: List[float]) -> Dict[str, Any]:
        """Compute BaseEntity cohort dispersion and z-score outlier count."""
        if not cor_exen_base_e_samples:
            return {"entity": "BaseEntity", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        cor_exen_base_e_scaled = [round((v * self.COR_BASE_ENTITY_FACTOR) + 1.7, 4) for v in cor_exen_base_e_samples]
        cor_exen_base_e_n = len(cor_exen_base_e_scaled)
        cor_exen_base_e_mean = sum(cor_exen_base_e_scaled) / float(cor_exen_base_e_n)
        cor_exen_base_e_var = sum((x - cor_exen_base_e_mean) ** 2 for x in cor_exen_base_e_scaled) / float(cor_exen_base_e_n)
        cor_exen_base_e_std = math.sqrt(cor_exen_base_e_var) or 1e-6
        cor_exen_base_e_outliers = sum(1 for x in cor_exen_base_e_scaled if abs(x - cor_exen_base_e_mean) > 2.0 * cor_exen_base_e_std)
        return {
            "entity": "BaseEntity",
            "metric": "uptime_pct",
            "count": cor_exen_base_e_n,
            "mean": round(cor_exen_base_e_mean, 4),
            "std_dev": round(cor_exen_base_e_std, 4),
            "outliers": cor_exen_base_e_outliers,
        }

    def filter_base_entity_above_exen(self, min_uptime_pct: float = 19.0) -> List[CoreExportEngineBaseEntityRecord]:
        """Return BaseEntity records in export_engine where uptime_pct_exen >= threshold."""
        return [r for r in self._cor_exen_base_e_registry.values() if r.uptime_pct_exen >= min_uptime_pct]

    def export_base_entity_snapshot_exen(self) -> str:
        """Serialize BaseEntity export_engine registry state as JSON snapshot."""
        cor_exen_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_exen_stage,
                "uptime_pct": r.uptime_pct_exen,
                "score": r.compute_base_entity_score_exen(),
            }
            for r in self._cor_exen_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "export_engine", "entity": "BaseEntity", "rows": cor_exen_base_e_rows}, indent=2)

@dataclass
class CoreExportEngineMiddlewareHookRecord:
    """Multi-Format Export Engine record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_exen_stage: str = "DRAINING"
    error_rate_exen: float = 24.1
    cor_exen_middle_tags: List[str] = field(default_factory=lambda: ["COR", "exen", "middleware_hook"])
    cor_exen_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_exen(self, weight: float = 1.05) -> float:
        """Evaluate exen weighted error_rate score for MiddlewareHook."""
        cor_exen_middle_raw = (self.error_rate_exen * weight) + 1.1
        cor_exen_middle_clamped = max(23.0, min(151.0, cor_exen_middle_raw))
        return round(cor_exen_middle_clamped, 4)

    def validate_middleware_hook_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook export_engine invariants and error_rate bounds [23.0, 151.0]."""
        cor_exen_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_exen_middle_issues.append("COR-exen-04: missing middleware_hook_id")
        if self.error_rate_exen < 23.0 or self.error_rate_exen > 151.0:
            cor_exen_middle_issues.append(f"COR-exen-04: error_rate={self.error_rate_exen} outside [23.0, 151.0]")
        if self.core_exen_stage not in COR_EXPORT_ENGINE_STATES:
            cor_exen_middle_issues.append(f"COR-exen-04: invalid stage {self.core_exen_stage}")
        return len(cor_exen_middle_issues) == 0, cor_exen_middle_issues


class CoreExportEngineMiddlewareHookProcessor:
    """Multi-Format Export Engine processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 151
    COR_MIDDLEWARE_HOOK_FACTOR = 1.05

    def __init__(self):
        self._cor_exen_middle_registry: Dict[str, CoreExportEngineMiddlewareHookRecord] = {}
        self._cor_exen_middle_audit: List[str] = []

    def upsert_middleware_hook_exen(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreExportEngineMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in export_engine."""
        cor_exen_middle_rec = CoreExportEngineMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_exen_stage=stage,
            error_rate_exen=float(value),
        )
        self._cor_exen_middle_registry[rec_id] = cor_exen_middle_rec
        self._cor_exen_middle_audit.append(f"COR:exen:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_exen_middle_rec

    def smooth_middleware_hook_series(self, cor_exen_middle_series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over MiddlewareHook error_rate time series."""
        if not cor_exen_middle_series:
            return {"entity": "MiddlewareHook", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        cor_exen_middle_ema = cor_exen_middle_series[0] * self.COR_MIDDLEWARE_HOOK_FACTOR
        cor_exen_middle_prev = cor_exen_middle_ema
        for cor_exen_middle_pt in cor_exen_middle_series[1:]:
            cor_exen_middle_prev = cor_exen_middle_ema
            cor_exen_middle_adj = (cor_exen_middle_pt * self.COR_MIDDLEWARE_HOOK_FACTOR) + 1.1
            cor_exen_middle_ema = (alpha * cor_exen_middle_adj) + ((1.0 - alpha) * cor_exen_middle_ema)
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "ema": round(cor_exen_middle_ema, 4),
            "slope": round(cor_exen_middle_ema - cor_exen_middle_prev, 4),
        }

    def filter_middleware_hook_above_exen(self, min_error_rate: float = 33.5) -> List[CoreExportEngineMiddlewareHookRecord]:
        """Return MiddlewareHook records in export_engine where error_rate_exen >= threshold."""
        return [r for r in self._cor_exen_middle_registry.values() if r.error_rate_exen >= min_error_rate]

    def export_middleware_hook_snapshot_exen(self) -> str:
        """Serialize MiddlewareHook export_engine registry state as JSON snapshot."""
        cor_exen_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_exen_stage,
                "error_rate": r.error_rate_exen,
                "score": r.compute_middleware_hook_score_exen(),
            }
            for r in self._cor_exen_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "export_engine", "entity": "MiddlewareHook", "rows": cor_exen_middle_rows}, indent=2)

@dataclass
class CoreExportEngineSecurityTokenRecord:
    """Multi-Format Export Engine record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_exen_stage: str = "BOOTED"
    pool_util_exen: float = 9.5
    cor_exen_securi_tags: List[str] = field(default_factory=lambda: ["COR", "exen", "security_token"])
    cor_exen_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_exen(self, weight: float = 1.22) -> float:
        """Evaluate exen weighted pool_util score for SecurityToken."""
        cor_exen_securi_raw = (self.pool_util_exen * weight) + 0.5
        cor_exen_securi_clamped = max(9.0, min(180.0, cor_exen_securi_raw))
        return round(cor_exen_securi_clamped, 4)

    def validate_security_token_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken export_engine invariants and pool_util bounds [9.0, 180.0]."""
        cor_exen_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_exen_securi_issues.append("COR-exen-05: missing security_token_id")
        if self.pool_util_exen < 9.0 or self.pool_util_exen > 180.0:
            cor_exen_securi_issues.append(f"COR-exen-05: pool_util={self.pool_util_exen} outside [9.0, 180.0]")
        if self.core_exen_stage not in COR_EXPORT_ENGINE_STATES:
            cor_exen_securi_issues.append(f"COR-exen-05: invalid stage {self.core_exen_stage}")
        return len(cor_exen_securi_issues) == 0, cor_exen_securi_issues


class CoreExportEngineSecurityTokenProcessor:
    """Multi-Format Export Engine processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 180
    COR_SECURITY_TOKEN_FACTOR = 1.22

    def __init__(self):
        self._cor_exen_securi_registry: Dict[str, CoreExportEngineSecurityTokenRecord] = {}
        self._cor_exen_securi_audit: List[str] = []

    def upsert_security_token_exen(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreExportEngineSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in export_engine."""
        cor_exen_securi_rec = CoreExportEngineSecurityTokenRecord(
            security_token_id=rec_id,
            core_exen_stage=stage,
            pool_util_exen=float(value),
        )
        self._cor_exen_securi_registry[rec_id] = cor_exen_securi_rec
        self._cor_exen_securi_audit.append(f"COR:exen:SecurityToken:{rec_id}={value:.2f}")
        return cor_exen_securi_rec

    def quantiles_security_token_band(self, cor_exen_securi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SecurityToken pool_util."""
        if not cor_exen_securi_values:
            return {"entity": "SecurityToken", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_exen_securi_sorted = sorted(round(v * self.COR_SECURITY_TOKEN_FACTOR + 0.5, 4) for v in cor_exen_securi_values)
        cor_exen_securi_k = len(cor_exen_securi_sorted) - 1
        cor_exen_securi_p25 = cor_exen_securi_sorted[int(0.25 * cor_exen_securi_k)]
        cor_exen_securi_p50 = cor_exen_securi_sorted[int(0.50 * cor_exen_securi_k)]
        cor_exen_securi_p90 = cor_exen_securi_sorted[int(0.90 * cor_exen_securi_k)]
        return {
            "entity": "SecurityToken",
            "metric": "pool_util",
            "p25": cor_exen_securi_p25,
            "p50": cor_exen_securi_p50,
            "p90": cor_exen_securi_p90,
        }

    def filter_security_token_above_exen(self, min_pool_util: float = 23.0) -> List[CoreExportEngineSecurityTokenRecord]:
        """Return SecurityToken records in export_engine where pool_util_exen >= threshold."""
        return [r for r in self._cor_exen_securi_registry.values() if r.pool_util_exen >= min_pool_util]

    def export_security_token_snapshot_exen(self) -> str:
        """Serialize SecurityToken export_engine registry state as JSON snapshot."""
        cor_exen_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_exen_stage,
                "pool_util": r.pool_util_exen,
                "score": r.compute_security_token_score_exen(),
            }
            for r in self._cor_exen_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "export_engine", "entity": "SecurityToken", "rows": cor_exen_securi_rows}, indent=2)

@dataclass
class CoreExportEngineHealthProbeRecord:
    """Multi-Format Export Engine record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_exen_stage: str = "READY"
    latency_ms_exen: float = 24.6
    cor_exen_health_tags: List[str] = field(default_factory=lambda: ["COR", "exen", "health_probe"])
    cor_exen_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_exen(self, weight: float = 1.39) -> float:
        """Evaluate exen weighted latency_ms score for HealthProbe."""
        cor_exen_health_raw = (self.latency_ms_exen * weight) + 4.6
        cor_exen_health_clamped = max(20.0, min(59.0, cor_exen_health_raw))
        return round(cor_exen_health_clamped, 4)

    def validate_health_probe_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe export_engine invariants and latency_ms bounds [20.0, 59.0]."""
        cor_exen_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_exen_health_issues.append("COR-exen-06: missing health_probe_id")
        if self.latency_ms_exen < 20.0 or self.latency_ms_exen > 59.0:
            cor_exen_health_issues.append(f"COR-exen-06: latency_ms={self.latency_ms_exen} outside [20.0, 59.0]")
        if self.core_exen_stage not in COR_EXPORT_ENGINE_STATES:
            cor_exen_health_issues.append(f"COR-exen-06: invalid stage {self.core_exen_stage}")
        return len(cor_exen_health_issues) == 0, cor_exen_health_issues


class CoreExportEngineHealthProbeProcessor:
    """Multi-Format Export Engine processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 59
    COR_HEALTH_PROBE_FACTOR = 1.39

    def __init__(self):
        self._cor_exen_health_registry: Dict[str, CoreExportEngineHealthProbeRecord] = {}
        self._cor_exen_health_audit: List[str] = []

    def upsert_health_probe_exen(self, rec_id: str, value: float, stage: str = "READY") -> CoreExportEngineHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in export_engine."""
        cor_exen_health_rec = CoreExportEngineHealthProbeRecord(
            health_probe_id=rec_id,
            core_exen_stage=stage,
            latency_ms_exen=float(value),
        )
        self._cor_exen_health_registry[rec_id] = cor_exen_health_rec
        self._cor_exen_health_audit.append(f"COR:exen:HealthProbe:{rec_id}={value:.2f}")
        return cor_exen_health_rec

    def audit_health_probe_drift(self, cor_exen_health_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HealthProbe threshold drift and integrity digest."""
        cor_exen_health_breaches = [x for x in cor_exen_health_obs if x < 20.0 or x > 59.0]
        cor_exen_health_digest_src = f"COR:exen:HealthProbe:{len(cor_exen_health_obs)}:{len(cor_exen_health_breaches)}"
        cor_exen_health_digest = hashlib.sha256(cor_exen_health_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_exen_health_ratio = round(len(cor_exen_health_breaches) / float(len(cor_exen_health_obs)), 4) if cor_exen_health_obs else 0.0
        return {
            "entity": "HealthProbe",
            "total": len(cor_exen_health_obs),
            "breaches": len(cor_exen_health_breaches),
            "breach_ratio": cor_exen_health_ratio,
            "digest": cor_exen_health_digest,
        }

    def filter_health_probe_above_exen(self, min_latency_ms: float = 37.5) -> List[CoreExportEngineHealthProbeRecord]:
        """Return HealthProbe records in export_engine where latency_ms_exen >= threshold."""
        return [r for r in self._cor_exen_health_registry.values() if r.latency_ms_exen >= min_latency_ms]

    def export_health_probe_snapshot_exen(self) -> str:
        """Serialize HealthProbe export_engine registry state as JSON snapshot."""
        cor_exen_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_exen_stage,
                "latency_ms": r.latency_ms_exen,
                "score": r.compute_health_probe_score_exen(),
            }
            for r in self._cor_exen_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "export_engine", "entity": "HealthProbe", "rows": cor_exen_health_rows}, indent=2)
