"""Enterprise LMS Core: Security Boundary Interceptor.

Domain Code: COR | Module: core.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for SessionScope, TenantContext, and BaseEntity.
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

COR_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
COR_SECURITY_INTERCEPTOR_SEED = 471
COR_SECURITY_INTERCEPTOR_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_SECURITY_INTERCEPTOR_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreSecurityInterceptorDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.46
    latency_ms: float = 2.05
    uptime_pct: float = 31.0
    error_rate: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_security_interceptor_471"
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

class CoreSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Core (COR)."""

    def __init__(self, capacity: float = 51.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._core_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_session_scope_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for SessionScope actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._core_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._core_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._core_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_tenant_context_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from TenantContext input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class CoreSecurityInterceptorSessionScopeRecord:
    """Security Boundary Interceptor record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_sein_stage: str = "BOOTED"
    pool_util_sein: float = 22.3
    cor_sein_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "session_scope"])
    cor_sein_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_sein(self, weight: float = 1.46) -> float:
        """Evaluate sein weighted pool_util score for SessionScope."""
        cor_sein_sessio_raw = (self.pool_util_sein * weight) + 0.3
        cor_sein_sessio_clamped = max(22.0, min(71.0, cor_sein_sessio_raw))
        return round(cor_sein_sessio_clamped, 4)

    def validate_session_scope_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope security_interceptor invariants and pool_util bounds [22.0, 71.0]."""
        cor_sein_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_sein_sessio_issues.append("COR-sein-01: missing session_scope_id")
        if self.pool_util_sein < 22.0 or self.pool_util_sein > 71.0:
            cor_sein_sessio_issues.append(f"COR-sein-01: pool_util={self.pool_util_sein} outside [22.0, 71.0]")
        if self.core_sein_stage not in COR_SECURITY_INTERCEPTOR_STATES:
            cor_sein_sessio_issues.append(f"COR-sein-01: invalid stage {self.core_sein_stage}")
        return len(cor_sein_sessio_issues) == 0, cor_sein_sessio_issues


class CoreSecurityInterceptorSessionScopeProcessor:
    """Security Boundary Interceptor processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 71
    COR_SESSION_SCOPE_FACTOR = 1.46

    def __init__(self):
        self._cor_sein_sessio_registry: Dict[str, CoreSecurityInterceptorSessionScopeRecord] = {}
        self._cor_sein_sessio_audit: List[str] = []

    def upsert_session_scope_sein(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreSecurityInterceptorSessionScopeRecord:
        """Create or update SessionScope record with pool_util in security_interceptor."""
        cor_sein_sessio_rec = CoreSecurityInterceptorSessionScopeRecord(
            session_scope_id=rec_id,
            core_sein_stage=stage,
            pool_util_sein=float(value),
        )
        self._cor_sein_sessio_registry[rec_id] = cor_sein_sessio_rec
        self._cor_sein_sessio_audit.append(f"COR:sein:SessionScope:{rec_id}={value:.2f}")
        return cor_sein_sessio_rec

    def entropy_session_scope_buckets(self, cor_sein_sessio_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SessionScope."""
        if not cor_sein_sessio_points:
            return {"entity": "SessionScope", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cor_sein_sessio_lo, cor_sein_sessio_hi = min(cor_sein_sessio_points), max(cor_sein_sessio_points)
        cor_sein_sessio_span = (cor_sein_sessio_hi - cor_sein_sessio_lo) or 1.0
        cor_sein_sessio_hist = [0] * bins
        for cor_sein_sessio_p in cor_sein_sessio_points:
            cor_sein_sessio_bi = min(bins - 1, int(((cor_sein_sessio_p - cor_sein_sessio_lo) / cor_sein_sessio_span) * bins))
            cor_sein_sessio_hist[cor_sein_sessio_bi] += 1
        cor_sein_sessio_tot = float(len(cor_sein_sessio_points))
        cor_sein_sessio_ent = -sum((c / cor_sein_sessio_tot) * math.log2(c / cor_sein_sessio_tot) for c in cor_sein_sessio_hist if c > 0)
        return {
            "entity": "SessionScope",
            "bins": cor_sein_sessio_hist,
            "entropy": round(cor_sein_sessio_ent, 4),
        }

    def filter_session_scope_above_sein(self, min_pool_util: float = 22.0) -> List[CoreSecurityInterceptorSessionScopeRecord]:
        """Return SessionScope records in security_interceptor where pool_util_sein >= threshold."""
        return [r for r in self._cor_sein_sessio_registry.values() if r.pool_util_sein >= min_pool_util]

    def export_session_scope_snapshot_sein(self) -> str:
        """Serialize SessionScope security_interceptor registry state as JSON snapshot."""
        cor_sein_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_sein_stage,
                "pool_util": r.pool_util_sein,
                "score": r.compute_session_scope_score_sein(),
            }
            for r in self._cor_sein_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "security_interceptor", "entity": "SessionScope", "rows": cor_sein_sessio_rows}, indent=2)

@dataclass
class CoreSecurityInterceptorTenantContextRecord:
    """Security Boundary Interceptor record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_sein_stage: str = "READY"
    latency_ms_sein: float = 8.4
    cor_sein_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "tenant_context"])
    cor_sein_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_sein(self, weight: float = 1.63) -> float:
        """Evaluate sein weighted latency_ms score for TenantContext."""
        cor_sein_tenant_raw = (self.latency_ms_sein * weight) + 0.4
        cor_sein_tenant_clamped = max(8.0, min(100.0, cor_sein_tenant_raw))
        return round(cor_sein_tenant_clamped, 4)

    def validate_tenant_context_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext security_interceptor invariants and latency_ms bounds [8.0, 100.0]."""
        cor_sein_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_sein_tenant_issues.append("COR-sein-02: missing tenant_context_id")
        if self.latency_ms_sein < 8.0 or self.latency_ms_sein > 100.0:
            cor_sein_tenant_issues.append(f"COR-sein-02: latency_ms={self.latency_ms_sein} outside [8.0, 100.0]")
        if self.core_sein_stage not in COR_SECURITY_INTERCEPTOR_STATES:
            cor_sein_tenant_issues.append(f"COR-sein-02: invalid stage {self.core_sein_stage}")
        return len(cor_sein_tenant_issues) == 0, cor_sein_tenant_issues


class CoreSecurityInterceptorTenantContextProcessor:
    """Security Boundary Interceptor processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 100
    COR_TENANT_CONTEXT_FACTOR = 1.63

    def __init__(self):
        self._cor_sein_tenant_registry: Dict[str, CoreSecurityInterceptorTenantContextRecord] = {}
        self._cor_sein_tenant_audit: List[str] = []

    def upsert_tenant_context_sein(self, rec_id: str, value: float, stage: str = "READY") -> CoreSecurityInterceptorTenantContextRecord:
        """Create or update TenantContext record with latency_ms in security_interceptor."""
        cor_sein_tenant_rec = CoreSecurityInterceptorTenantContextRecord(
            tenant_context_id=rec_id,
            core_sein_stage=stage,
            latency_ms_sein=float(value),
        )
        self._cor_sein_tenant_registry[rec_id] = cor_sein_tenant_rec
        self._cor_sein_tenant_audit.append(f"COR:sein:TenantContext:{rec_id}={value:.2f}")
        return cor_sein_tenant_rec

    def evaluate_tenant_context_cohort(self, cor_sein_tenant_samples: List[float]) -> Dict[str, Any]:
        """Compute TenantContext cohort dispersion and z-score outlier count."""
        if not cor_sein_tenant_samples:
            return {"entity": "TenantContext", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cor_sein_tenant_scaled = [round((v * self.COR_TENANT_CONTEXT_FACTOR) + 0.4, 4) for v in cor_sein_tenant_samples]
        cor_sein_tenant_n = len(cor_sein_tenant_scaled)
        cor_sein_tenant_mean = sum(cor_sein_tenant_scaled) / float(cor_sein_tenant_n)
        cor_sein_tenant_var = sum((x - cor_sein_tenant_mean) ** 2 for x in cor_sein_tenant_scaled) / float(cor_sein_tenant_n)
        cor_sein_tenant_std = math.sqrt(cor_sein_tenant_var) or 1e-6
        cor_sein_tenant_outliers = sum(1 for x in cor_sein_tenant_scaled if abs(x - cor_sein_tenant_mean) > 2.0 * cor_sein_tenant_std)
        return {
            "entity": "TenantContext",
            "metric": "latency_ms",
            "count": cor_sein_tenant_n,
            "mean": round(cor_sein_tenant_mean, 4),
            "std_dev": round(cor_sein_tenant_std, 4),
            "outliers": cor_sein_tenant_outliers,
        }

    def filter_tenant_context_above_sein(self, min_latency_ms: float = 11.5) -> List[CoreSecurityInterceptorTenantContextRecord]:
        """Return TenantContext records in security_interceptor where latency_ms_sein >= threshold."""
        return [r for r in self._cor_sein_tenant_registry.values() if r.latency_ms_sein >= min_latency_ms]

    def export_tenant_context_snapshot_sein(self) -> str:
        """Serialize TenantContext security_interceptor registry state as JSON snapshot."""
        cor_sein_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_sein_stage,
                "latency_ms": r.latency_ms_sein,
                "score": r.compute_tenant_context_score_sein(),
            }
            for r in self._cor_sein_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "security_interceptor", "entity": "TenantContext", "rows": cor_sein_tenant_rows}, indent=2)

@dataclass
class CoreSecurityInterceptorBaseEntityRecord:
    """Security Boundary Interceptor record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_sein_stage: str = "DEGRADED"
    uptime_pct_sein: float = 19.5
    cor_sein_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "base_entity"])
    cor_sein_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_sein(self, weight: float = 1.8) -> float:
        """Evaluate sein weighted uptime_pct score for BaseEntity."""
        cor_sein_base_e_raw = (self.uptime_pct_sein * weight) + 0.5
        cor_sein_base_e_clamped = max(19.0, min(129.0, cor_sein_base_e_raw))
        return round(cor_sein_base_e_clamped, 4)

    def validate_base_entity_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity security_interceptor invariants and uptime_pct bounds [19.0, 129.0]."""
        cor_sein_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_sein_base_e_issues.append("COR-sein-03: missing base_entity_id")
        if self.uptime_pct_sein < 19.0 or self.uptime_pct_sein > 129.0:
            cor_sein_base_e_issues.append(f"COR-sein-03: uptime_pct={self.uptime_pct_sein} outside [19.0, 129.0]")
        if self.core_sein_stage not in COR_SECURITY_INTERCEPTOR_STATES:
            cor_sein_base_e_issues.append(f"COR-sein-03: invalid stage {self.core_sein_stage}")
        return len(cor_sein_base_e_issues) == 0, cor_sein_base_e_issues


class CoreSecurityInterceptorBaseEntityProcessor:
    """Security Boundary Interceptor processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 129
    COR_BASE_ENTITY_FACTOR = 1.8

    def __init__(self):
        self._cor_sein_base_e_registry: Dict[str, CoreSecurityInterceptorBaseEntityRecord] = {}
        self._cor_sein_base_e_audit: List[str] = []

    def upsert_base_entity_sein(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreSecurityInterceptorBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in security_interceptor."""
        cor_sein_base_e_rec = CoreSecurityInterceptorBaseEntityRecord(
            base_entity_id=rec_id,
            core_sein_stage=stage,
            uptime_pct_sein=float(value),
        )
        self._cor_sein_base_e_registry[rec_id] = cor_sein_base_e_rec
        self._cor_sein_base_e_audit.append(f"COR:sein:BaseEntity:{rec_id}={value:.2f}")
        return cor_sein_base_e_rec

    def smooth_base_entity_series(self, cor_sein_base_e_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over BaseEntity uptime_pct time series."""
        if not cor_sein_base_e_series:
            return {"entity": "BaseEntity", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cor_sein_base_e_ema = cor_sein_base_e_series[0] * self.COR_BASE_ENTITY_FACTOR
        cor_sein_base_e_prev = cor_sein_base_e_ema
        for cor_sein_base_e_pt in cor_sein_base_e_series[1:]:
            cor_sein_base_e_prev = cor_sein_base_e_ema
            cor_sein_base_e_adj = (cor_sein_base_e_pt * self.COR_BASE_ENTITY_FACTOR) + 0.5
            cor_sein_base_e_ema = (alpha * cor_sein_base_e_adj) + ((1.0 - alpha) * cor_sein_base_e_ema)
        return {
            "entity": "BaseEntity",
            "metric": "uptime_pct",
            "ema": round(cor_sein_base_e_ema, 4),
            "slope": round(cor_sein_base_e_ema - cor_sein_base_e_prev, 4),
        }

    def filter_base_entity_above_sein(self, min_uptime_pct: float = 26.0) -> List[CoreSecurityInterceptorBaseEntityRecord]:
        """Return BaseEntity records in security_interceptor where uptime_pct_sein >= threshold."""
        return [r for r in self._cor_sein_base_e_registry.values() if r.uptime_pct_sein >= min_uptime_pct]

    def export_base_entity_snapshot_sein(self) -> str:
        """Serialize BaseEntity security_interceptor registry state as JSON snapshot."""
        cor_sein_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_sein_stage,
                "uptime_pct": r.uptime_pct_sein,
                "score": r.compute_base_entity_score_sein(),
            }
            for r in self._cor_sein_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "security_interceptor", "entity": "BaseEntity", "rows": cor_sein_base_e_rows}, indent=2)

@dataclass
class CoreSecurityInterceptorMiddlewareHookRecord:
    """Security Boundary Interceptor record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_sein_stage: str = "DRAINING"
    error_rate_sein: float = 5.6
    cor_sein_middle_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "middleware_hook"])
    cor_sein_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_sein(self, weight: float = 1.12) -> float:
        """Evaluate sein weighted error_rate score for MiddlewareHook."""
        cor_sein_middle_raw = (self.error_rate_sein * weight) + 0.6
        cor_sein_middle_clamped = max(5.0, min(158.0, cor_sein_middle_raw))
        return round(cor_sein_middle_clamped, 4)

    def validate_middleware_hook_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook security_interceptor invariants and error_rate bounds [5.0, 158.0]."""
        cor_sein_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_sein_middle_issues.append("COR-sein-04: missing middleware_hook_id")
        if self.error_rate_sein < 5.0 or self.error_rate_sein > 158.0:
            cor_sein_middle_issues.append(f"COR-sein-04: error_rate={self.error_rate_sein} outside [5.0, 158.0]")
        if self.core_sein_stage not in COR_SECURITY_INTERCEPTOR_STATES:
            cor_sein_middle_issues.append(f"COR-sein-04: invalid stage {self.core_sein_stage}")
        return len(cor_sein_middle_issues) == 0, cor_sein_middle_issues


class CoreSecurityInterceptorMiddlewareHookProcessor:
    """Security Boundary Interceptor processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 158
    COR_MIDDLEWARE_HOOK_FACTOR = 1.12

    def __init__(self):
        self._cor_sein_middle_registry: Dict[str, CoreSecurityInterceptorMiddlewareHookRecord] = {}
        self._cor_sein_middle_audit: List[str] = []

    def upsert_middleware_hook_sein(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreSecurityInterceptorMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in security_interceptor."""
        cor_sein_middle_rec = CoreSecurityInterceptorMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_sein_stage=stage,
            error_rate_sein=float(value),
        )
        self._cor_sein_middle_registry[rec_id] = cor_sein_middle_rec
        self._cor_sein_middle_audit.append(f"COR:sein:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_sein_middle_rec

    def quantiles_middleware_hook_band(self, cor_sein_middle_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MiddlewareHook error_rate."""
        if not cor_sein_middle_values:
            return {"entity": "MiddlewareHook", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_sein_middle_sorted = sorted(round(v * self.COR_MIDDLEWARE_HOOK_FACTOR + 0.6, 4) for v in cor_sein_middle_values)
        cor_sein_middle_k = len(cor_sein_middle_sorted) - 1
        cor_sein_middle_p25 = cor_sein_middle_sorted[int(0.25 * cor_sein_middle_k)]
        cor_sein_middle_p50 = cor_sein_middle_sorted[int(0.50 * cor_sein_middle_k)]
        cor_sein_middle_p90 = cor_sein_middle_sorted[int(0.90 * cor_sein_middle_k)]
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "p25": cor_sein_middle_p25,
            "p50": cor_sein_middle_p50,
            "p90": cor_sein_middle_p90,
        }

    def filter_middleware_hook_above_sein(self, min_error_rate: float = 15.5) -> List[CoreSecurityInterceptorMiddlewareHookRecord]:
        """Return MiddlewareHook records in security_interceptor where error_rate_sein >= threshold."""
        return [r for r in self._cor_sein_middle_registry.values() if r.error_rate_sein >= min_error_rate]

    def export_middleware_hook_snapshot_sein(self) -> str:
        """Serialize MiddlewareHook security_interceptor registry state as JSON snapshot."""
        cor_sein_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_sein_stage,
                "error_rate": r.error_rate_sein,
                "score": r.compute_middleware_hook_score_sein(),
            }
            for r in self._cor_sein_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "security_interceptor", "entity": "MiddlewareHook", "rows": cor_sein_middle_rows}, indent=2)

@dataclass
class CoreSecurityInterceptorSecurityTokenRecord:
    """Security Boundary Interceptor record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_sein_stage: str = "BOOTED"
    pool_util_sein: float = 16.7
    cor_sein_securi_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "security_token"])
    cor_sein_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted pool_util score for SecurityToken."""
        cor_sein_securi_raw = (self.pool_util_sein * weight) + 0.7
        cor_sein_securi_clamped = max(16.0, min(187.0, cor_sein_securi_raw))
        return round(cor_sein_securi_clamped, 4)

    def validate_security_token_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken security_interceptor invariants and pool_util bounds [16.0, 187.0]."""
        cor_sein_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_sein_securi_issues.append("COR-sein-05: missing security_token_id")
        if self.pool_util_sein < 16.0 or self.pool_util_sein > 187.0:
            cor_sein_securi_issues.append(f"COR-sein-05: pool_util={self.pool_util_sein} outside [16.0, 187.0]")
        if self.core_sein_stage not in COR_SECURITY_INTERCEPTOR_STATES:
            cor_sein_securi_issues.append(f"COR-sein-05: invalid stage {self.core_sein_stage}")
        return len(cor_sein_securi_issues) == 0, cor_sein_securi_issues


class CoreSecurityInterceptorSecurityTokenProcessor:
    """Security Boundary Interceptor processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 187
    COR_SECURITY_TOKEN_FACTOR = 1.29

    def __init__(self):
        self._cor_sein_securi_registry: Dict[str, CoreSecurityInterceptorSecurityTokenRecord] = {}
        self._cor_sein_securi_audit: List[str] = []

    def upsert_security_token_sein(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreSecurityInterceptorSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in security_interceptor."""
        cor_sein_securi_rec = CoreSecurityInterceptorSecurityTokenRecord(
            security_token_id=rec_id,
            core_sein_stage=stage,
            pool_util_sein=float(value),
        )
        self._cor_sein_securi_registry[rec_id] = cor_sein_securi_rec
        self._cor_sein_securi_audit.append(f"COR:sein:SecurityToken:{rec_id}={value:.2f}")
        return cor_sein_securi_rec

    def audit_security_token_drift(self, cor_sein_securi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SecurityToken threshold drift and integrity digest."""
        cor_sein_securi_breaches = [x for x in cor_sein_securi_obs if x < 16.0 or x > 187.0]
        cor_sein_securi_digest_src = f"COR:sein:SecurityToken:{len(cor_sein_securi_obs)}:{len(cor_sein_securi_breaches)}"
        cor_sein_securi_digest = hashlib.sha256(cor_sein_securi_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_sein_securi_ratio = round(len(cor_sein_securi_breaches) / float(len(cor_sein_securi_obs)), 4) if cor_sein_securi_obs else 0.0
        return {
            "entity": "SecurityToken",
            "total": len(cor_sein_securi_obs),
            "breaches": len(cor_sein_securi_breaches),
            "breach_ratio": cor_sein_securi_ratio,
            "digest": cor_sein_securi_digest,
        }

    def filter_security_token_above_sein(self, min_pool_util: float = 30.0) -> List[CoreSecurityInterceptorSecurityTokenRecord]:
        """Return SecurityToken records in security_interceptor where pool_util_sein >= threshold."""
        return [r for r in self._cor_sein_securi_registry.values() if r.pool_util_sein >= min_pool_util]

    def export_security_token_snapshot_sein(self) -> str:
        """Serialize SecurityToken security_interceptor registry state as JSON snapshot."""
        cor_sein_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_sein_stage,
                "pool_util": r.pool_util_sein,
                "score": r.compute_security_token_score_sein(),
            }
            for r in self._cor_sein_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "security_interceptor", "entity": "SecurityToken", "rows": cor_sein_securi_rows}, indent=2)

@dataclass
class CoreSecurityInterceptorHealthProbeRecord:
    """Security Boundary Interceptor record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_sein_stage: str = "READY"
    latency_ms_sein: float = 2.8
    cor_sein_health_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "health_probe"])
    cor_sein_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_sein(self, weight: float = 1.46) -> float:
        """Evaluate sein weighted latency_ms score for HealthProbe."""
        cor_sein_health_raw = (self.latency_ms_sein * weight) + 0.8
        cor_sein_health_clamped = max(2.0, min(66.0, cor_sein_health_raw))
        return round(cor_sein_health_clamped, 4)

    def validate_health_probe_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe security_interceptor invariants and latency_ms bounds [2.0, 66.0]."""
        cor_sein_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_sein_health_issues.append("COR-sein-06: missing health_probe_id")
        if self.latency_ms_sein < 2.0 or self.latency_ms_sein > 66.0:
            cor_sein_health_issues.append(f"COR-sein-06: latency_ms={self.latency_ms_sein} outside [2.0, 66.0]")
        if self.core_sein_stage not in COR_SECURITY_INTERCEPTOR_STATES:
            cor_sein_health_issues.append(f"COR-sein-06: invalid stage {self.core_sein_stage}")
        return len(cor_sein_health_issues) == 0, cor_sein_health_issues


class CoreSecurityInterceptorHealthProbeProcessor:
    """Security Boundary Interceptor processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 66
    COR_HEALTH_PROBE_FACTOR = 1.46

    def __init__(self):
        self._cor_sein_health_registry: Dict[str, CoreSecurityInterceptorHealthProbeRecord] = {}
        self._cor_sein_health_audit: List[str] = []

    def upsert_health_probe_sein(self, rec_id: str, value: float, stage: str = "READY") -> CoreSecurityInterceptorHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in security_interceptor."""
        cor_sein_health_rec = CoreSecurityInterceptorHealthProbeRecord(
            health_probe_id=rec_id,
            core_sein_stage=stage,
            latency_ms_sein=float(value),
        )
        self._cor_sein_health_registry[rec_id] = cor_sein_health_rec
        self._cor_sein_health_audit.append(f"COR:sein:HealthProbe:{rec_id}={value:.2f}")
        return cor_sein_health_rec

    def entropy_health_probe_buckets(self, cor_sein_health_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for HealthProbe."""
        if not cor_sein_health_points:
            return {"entity": "HealthProbe", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cor_sein_health_lo, cor_sein_health_hi = min(cor_sein_health_points), max(cor_sein_health_points)
        cor_sein_health_span = (cor_sein_health_hi - cor_sein_health_lo) or 1.0
        cor_sein_health_hist = [0] * bins
        for cor_sein_health_p in cor_sein_health_points:
            cor_sein_health_bi = min(bins - 1, int(((cor_sein_health_p - cor_sein_health_lo) / cor_sein_health_span) * bins))
            cor_sein_health_hist[cor_sein_health_bi] += 1
        cor_sein_health_tot = float(len(cor_sein_health_points))
        cor_sein_health_ent = -sum((c / cor_sein_health_tot) * math.log2(c / cor_sein_health_tot) for c in cor_sein_health_hist if c > 0)
        return {
            "entity": "HealthProbe",
            "bins": cor_sein_health_hist,
            "entropy": round(cor_sein_health_ent, 4),
        }

    def filter_health_probe_above_sein(self, min_latency_ms: float = 19.5) -> List[CoreSecurityInterceptorHealthProbeRecord]:
        """Return HealthProbe records in security_interceptor where latency_ms_sein >= threshold."""
        return [r for r in self._cor_sein_health_registry.values() if r.latency_ms_sein >= min_latency_ms]

    def export_health_probe_snapshot_sein(self) -> str:
        """Serialize HealthProbe security_interceptor registry state as JSON snapshot."""
        cor_sein_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_sein_stage,
                "latency_ms": r.latency_ms_sein,
                "score": r.compute_health_probe_score_sein(),
            }
            for r in self._cor_sein_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "security_interceptor", "entity": "HealthProbe", "rows": cor_sein_health_rows}, indent=2)
