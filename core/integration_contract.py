"""Enterprise LMS Core: API Integration Contract.

Domain Code: COR | Module: core.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for SessionScope, TenantContext, and BaseEntity.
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

COR_INTEGRATION_CONTRACT_VERSION = "2.6.6"
COR_INTEGRATION_CONTRACT_SEED = 506
COR_INTEGRATION_CONTRACT_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_INTEGRATION_CONTRACT_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreIntegrationContractDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.31
    latency_ms: float = 2.3
    uptime_pct: float = 66.0
    error_rate: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_integration_contract_506"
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

class CoreIntegrationContractService:
    """Specialized API Integration Contract controller for Core (COR)."""

    def __init__(self, capacity: int = 206):
        self.capacity = capacity
        self._core_integration_contract_items: Dict[str, CoreIntegrationContractDescriptor] = {}
        self._core_integration_contract_events: List[str] = []

    def register_session_scope_cor(self, item: CoreIntegrationContractDescriptor) -> CoreIntegrationContractDescriptor:
        """Register SessionScope descriptor inside Core integration_contract."""
        uid = item.core_uid
        self._core_integration_contract_items[uid] = item
        self._core_integration_contract_events.append(f"COR:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_tenant_context_cor(self) -> Dict[str, Any]:
        """Summarize pool_util and latency_ms across registered TenantContext records."""
        items = list(self._core_integration_contract_items.values())
        if not items:
            return {"domain": "core", "archetype": "integration_contract", "count": 0, "pool_util_avg": 0.0}
        avg_m0 = sum(getattr(it, "pool_util", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "latency_ms", 0.0) for it in items) / len(items)
        return {
            "domain": "core",
            "archetype": "integration_contract",
            "count": len(items),
            "pool_util_avg": round(avg_m0, 4),
            "latency_ms_avg": round(avg_m1, 4),
        }

@dataclass
class CoreIntegrationContractSessionScopeRecord:
    """API Integration Contract record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_inco_stage: str = "BOOTED"
    pool_util_inco: float = 8.4
    cor_inco_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "inco", "session_scope"])
    cor_inco_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_inco(self, weight: float = 1.81) -> float:
        """Evaluate inco weighted pool_util score for SessionScope."""
        cor_inco_sessio_raw = (self.pool_util_inco * weight) + 1.4
        cor_inco_sessio_clamped = max(7.0, min(106.0, cor_inco_sessio_raw))
        return round(cor_inco_sessio_clamped, 4)

    def validate_session_scope_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope integration_contract invariants and pool_util bounds [7.0, 106.0]."""
        cor_inco_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_inco_sessio_issues.append("COR-inco-01: missing session_scope_id")
        if self.pool_util_inco < 7.0 or self.pool_util_inco > 106.0:
            cor_inco_sessio_issues.append(f"COR-inco-01: pool_util={self.pool_util_inco} outside [7.0, 106.0]")
        if self.core_inco_stage not in COR_INTEGRATION_CONTRACT_STATES:
            cor_inco_sessio_issues.append(f"COR-inco-01: invalid stage {self.core_inco_stage}")
        return len(cor_inco_sessio_issues) == 0, cor_inco_sessio_issues


class CoreIntegrationContractSessionScopeProcessor:
    """API Integration Contract processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 106
    COR_SESSION_SCOPE_FACTOR = 1.81

    def __init__(self):
        self._cor_inco_sessio_registry: Dict[str, CoreIntegrationContractSessionScopeRecord] = {}
        self._cor_inco_sessio_audit: List[str] = []

    def upsert_session_scope_inco(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreIntegrationContractSessionScopeRecord:
        """Create or update SessionScope record with pool_util in integration_contract."""
        cor_inco_sessio_rec = CoreIntegrationContractSessionScopeRecord(
            session_scope_id=rec_id,
            core_inco_stage=stage,
            pool_util_inco=float(value),
        )
        self._cor_inco_sessio_registry[rec_id] = cor_inco_sessio_rec
        self._cor_inco_sessio_audit.append(f"COR:inco:SessionScope:{rec_id}={value:.2f}")
        return cor_inco_sessio_rec

    def entropy_session_scope_buckets(self, cor_inco_sessio_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SessionScope."""
        if not cor_inco_sessio_points:
            return {"entity": "SessionScope", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        cor_inco_sessio_lo, cor_inco_sessio_hi = min(cor_inco_sessio_points), max(cor_inco_sessio_points)
        cor_inco_sessio_span = (cor_inco_sessio_hi - cor_inco_sessio_lo) or 1.0
        cor_inco_sessio_hist = [0] * bins
        for cor_inco_sessio_p in cor_inco_sessio_points:
            cor_inco_sessio_bi = min(bins - 1, int(((cor_inco_sessio_p - cor_inco_sessio_lo) / cor_inco_sessio_span) * bins))
            cor_inco_sessio_hist[cor_inco_sessio_bi] += 1
        cor_inco_sessio_tot = float(len(cor_inco_sessio_points))
        cor_inco_sessio_ent = -sum((c / cor_inco_sessio_tot) * math.log2(c / cor_inco_sessio_tot) for c in cor_inco_sessio_hist if c > 0)
        return {
            "entity": "SessionScope",
            "bins": cor_inco_sessio_hist,
            "entropy": round(cor_inco_sessio_ent, 4),
        }

    def filter_session_scope_above_inco(self, min_pool_util: float = 7.0) -> List[CoreIntegrationContractSessionScopeRecord]:
        """Return SessionScope records in integration_contract where pool_util_inco >= threshold."""
        return [r for r in self._cor_inco_sessio_registry.values() if r.pool_util_inco >= min_pool_util]

    def export_session_scope_snapshot_inco(self) -> str:
        """Serialize SessionScope integration_contract registry state as JSON snapshot."""
        cor_inco_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_inco_stage,
                "pool_util": r.pool_util_inco,
                "score": r.compute_session_scope_score_inco(),
            }
            for r in self._cor_inco_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "integration_contract", "entity": "SessionScope", "rows": cor_inco_sessio_rows}, indent=2)

@dataclass
class CoreIntegrationContractTenantContextRecord:
    """API Integration Contract record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_inco_stage: str = "READY"
    latency_ms_inco: float = 18.3
    cor_inco_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "inco", "tenant_context"])
    cor_inco_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_inco(self, weight: float = 1.13) -> float:
        """Evaluate inco weighted latency_ms score for TenantContext."""
        cor_inco_tenant_raw = (self.latency_ms_inco * weight) + 0.3
        cor_inco_tenant_clamped = max(18.0, min(135.0, cor_inco_tenant_raw))
        return round(cor_inco_tenant_clamped, 4)

    def validate_tenant_context_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext integration_contract invariants and latency_ms bounds [18.0, 135.0]."""
        cor_inco_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_inco_tenant_issues.append("COR-inco-02: missing tenant_context_id")
        if self.latency_ms_inco < 18.0 or self.latency_ms_inco > 135.0:
            cor_inco_tenant_issues.append(f"COR-inco-02: latency_ms={self.latency_ms_inco} outside [18.0, 135.0]")
        if self.core_inco_stage not in COR_INTEGRATION_CONTRACT_STATES:
            cor_inco_tenant_issues.append(f"COR-inco-02: invalid stage {self.core_inco_stage}")
        return len(cor_inco_tenant_issues) == 0, cor_inco_tenant_issues


class CoreIntegrationContractTenantContextProcessor:
    """API Integration Contract processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 135
    COR_TENANT_CONTEXT_FACTOR = 1.13

    def __init__(self):
        self._cor_inco_tenant_registry: Dict[str, CoreIntegrationContractTenantContextRecord] = {}
        self._cor_inco_tenant_audit: List[str] = []

    def upsert_tenant_context_inco(self, rec_id: str, value: float, stage: str = "READY") -> CoreIntegrationContractTenantContextRecord:
        """Create or update TenantContext record with latency_ms in integration_contract."""
        cor_inco_tenant_rec = CoreIntegrationContractTenantContextRecord(
            tenant_context_id=rec_id,
            core_inco_stage=stage,
            latency_ms_inco=float(value),
        )
        self._cor_inco_tenant_registry[rec_id] = cor_inco_tenant_rec
        self._cor_inco_tenant_audit.append(f"COR:inco:TenantContext:{rec_id}={value:.2f}")
        return cor_inco_tenant_rec

    def evaluate_tenant_context_cohort(self, cor_inco_tenant_samples: List[float]) -> Dict[str, Any]:
        """Compute TenantContext cohort dispersion and z-score outlier count."""
        if not cor_inco_tenant_samples:
            return {"entity": "TenantContext", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        cor_inco_tenant_scaled = [round((v * self.COR_TENANT_CONTEXT_FACTOR) + 0.3, 4) for v in cor_inco_tenant_samples]
        cor_inco_tenant_n = len(cor_inco_tenant_scaled)
        cor_inco_tenant_mean = sum(cor_inco_tenant_scaled) / float(cor_inco_tenant_n)
        cor_inco_tenant_var = sum((x - cor_inco_tenant_mean) ** 2 for x in cor_inco_tenant_scaled) / float(cor_inco_tenant_n)
        cor_inco_tenant_std = math.sqrt(cor_inco_tenant_var) or 1e-6
        cor_inco_tenant_outliers = sum(1 for x in cor_inco_tenant_scaled if abs(x - cor_inco_tenant_mean) > 2.0 * cor_inco_tenant_std)
        return {
            "entity": "TenantContext",
            "metric": "latency_ms",
            "count": cor_inco_tenant_n,
            "mean": round(cor_inco_tenant_mean, 4),
            "std_dev": round(cor_inco_tenant_std, 4),
            "outliers": cor_inco_tenant_outliers,
        }

    def filter_tenant_context_above_inco(self, min_latency_ms: float = 21.5) -> List[CoreIntegrationContractTenantContextRecord]:
        """Return TenantContext records in integration_contract where latency_ms_inco >= threshold."""
        return [r for r in self._cor_inco_tenant_registry.values() if r.latency_ms_inco >= min_latency_ms]

    def export_tenant_context_snapshot_inco(self) -> str:
        """Serialize TenantContext integration_contract registry state as JSON snapshot."""
        cor_inco_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_inco_stage,
                "latency_ms": r.latency_ms_inco,
                "score": r.compute_tenant_context_score_inco(),
            }
            for r in self._cor_inco_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "integration_contract", "entity": "TenantContext", "rows": cor_inco_tenant_rows}, indent=2)

@dataclass
class CoreIntegrationContractBaseEntityRecord:
    """API Integration Contract record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_inco_stage: str = "DEGRADED"
    uptime_pct_inco: float = 7.9
    cor_inco_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "inco", "base_entity"])
    cor_inco_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_inco(self, weight: float = 1.3) -> float:
        """Evaluate inco weighted uptime_pct score for BaseEntity."""
        cor_inco_base_e_raw = (self.uptime_pct_inco * weight) + 3.9
        cor_inco_base_e_clamped = max(4.0, min(164.0, cor_inco_base_e_raw))
        return round(cor_inco_base_e_clamped, 4)

    def validate_base_entity_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity integration_contract invariants and uptime_pct bounds [4.0, 164.0]."""
        cor_inco_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_inco_base_e_issues.append("COR-inco-03: missing base_entity_id")
        if self.uptime_pct_inco < 4.0 or self.uptime_pct_inco > 164.0:
            cor_inco_base_e_issues.append(f"COR-inco-03: uptime_pct={self.uptime_pct_inco} outside [4.0, 164.0]")
        if self.core_inco_stage not in COR_INTEGRATION_CONTRACT_STATES:
            cor_inco_base_e_issues.append(f"COR-inco-03: invalid stage {self.core_inco_stage}")
        return len(cor_inco_base_e_issues) == 0, cor_inco_base_e_issues


class CoreIntegrationContractBaseEntityProcessor:
    """API Integration Contract processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 164
    COR_BASE_ENTITY_FACTOR = 1.3

    def __init__(self):
        self._cor_inco_base_e_registry: Dict[str, CoreIntegrationContractBaseEntityRecord] = {}
        self._cor_inco_base_e_audit: List[str] = []

    def upsert_base_entity_inco(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreIntegrationContractBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in integration_contract."""
        cor_inco_base_e_rec = CoreIntegrationContractBaseEntityRecord(
            base_entity_id=rec_id,
            core_inco_stage=stage,
            uptime_pct_inco=float(value),
        )
        self._cor_inco_base_e_registry[rec_id] = cor_inco_base_e_rec
        self._cor_inco_base_e_audit.append(f"COR:inco:BaseEntity:{rec_id}={value:.2f}")
        return cor_inco_base_e_rec

    def smooth_base_entity_series(self, cor_inco_base_e_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over BaseEntity uptime_pct time series."""
        if not cor_inco_base_e_series:
            return {"entity": "BaseEntity", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        cor_inco_base_e_ema = cor_inco_base_e_series[0] * self.COR_BASE_ENTITY_FACTOR
        cor_inco_base_e_prev = cor_inco_base_e_ema
        for cor_inco_base_e_pt in cor_inco_base_e_series[1:]:
            cor_inco_base_e_prev = cor_inco_base_e_ema
            cor_inco_base_e_adj = (cor_inco_base_e_pt * self.COR_BASE_ENTITY_FACTOR) + 3.9
            cor_inco_base_e_ema = (alpha * cor_inco_base_e_adj) + ((1.0 - alpha) * cor_inco_base_e_ema)
        return {
            "entity": "BaseEntity",
            "metric": "uptime_pct",
            "ema": round(cor_inco_base_e_ema, 4),
            "slope": round(cor_inco_base_e_ema - cor_inco_base_e_prev, 4),
        }

    def filter_base_entity_above_inco(self, min_uptime_pct: float = 11.0) -> List[CoreIntegrationContractBaseEntityRecord]:
        """Return BaseEntity records in integration_contract where uptime_pct_inco >= threshold."""
        return [r for r in self._cor_inco_base_e_registry.values() if r.uptime_pct_inco >= min_uptime_pct]

    def export_base_entity_snapshot_inco(self) -> str:
        """Serialize BaseEntity integration_contract registry state as JSON snapshot."""
        cor_inco_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_inco_stage,
                "uptime_pct": r.uptime_pct_inco,
                "score": r.compute_base_entity_score_inco(),
            }
            for r in self._cor_inco_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "integration_contract", "entity": "BaseEntity", "rows": cor_inco_base_e_rows}, indent=2)

@dataclass
class CoreIntegrationContractMiddlewareHookRecord:
    """API Integration Contract record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_inco_stage: str = "DRAINING"
    error_rate_inco: float = 17.8
    cor_inco_middle_tags: List[str] = field(default_factory=lambda: ["COR", "inco", "middleware_hook"])
    cor_inco_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_inco(self, weight: float = 1.47) -> float:
        """Evaluate inco weighted error_rate score for MiddlewareHook."""
        cor_inco_middle_raw = (self.error_rate_inco * weight) + 2.8
        cor_inco_middle_clamped = max(15.0, min(193.0, cor_inco_middle_raw))
        return round(cor_inco_middle_clamped, 4)

    def validate_middleware_hook_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook integration_contract invariants and error_rate bounds [15.0, 193.0]."""
        cor_inco_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_inco_middle_issues.append("COR-inco-04: missing middleware_hook_id")
        if self.error_rate_inco < 15.0 or self.error_rate_inco > 193.0:
            cor_inco_middle_issues.append(f"COR-inco-04: error_rate={self.error_rate_inco} outside [15.0, 193.0]")
        if self.core_inco_stage not in COR_INTEGRATION_CONTRACT_STATES:
            cor_inco_middle_issues.append(f"COR-inco-04: invalid stage {self.core_inco_stage}")
        return len(cor_inco_middle_issues) == 0, cor_inco_middle_issues


class CoreIntegrationContractMiddlewareHookProcessor:
    """API Integration Contract processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 193
    COR_MIDDLEWARE_HOOK_FACTOR = 1.47

    def __init__(self):
        self._cor_inco_middle_registry: Dict[str, CoreIntegrationContractMiddlewareHookRecord] = {}
        self._cor_inco_middle_audit: List[str] = []

    def upsert_middleware_hook_inco(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreIntegrationContractMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in integration_contract."""
        cor_inco_middle_rec = CoreIntegrationContractMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_inco_stage=stage,
            error_rate_inco=float(value),
        )
        self._cor_inco_middle_registry[rec_id] = cor_inco_middle_rec
        self._cor_inco_middle_audit.append(f"COR:inco:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_inco_middle_rec

    def quantiles_middleware_hook_band(self, cor_inco_middle_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MiddlewareHook error_rate."""
        if not cor_inco_middle_values:
            return {"entity": "MiddlewareHook", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_inco_middle_sorted = sorted(round(v * self.COR_MIDDLEWARE_HOOK_FACTOR + 2.8, 4) for v in cor_inco_middle_values)
        cor_inco_middle_k = len(cor_inco_middle_sorted) - 1
        cor_inco_middle_p25 = cor_inco_middle_sorted[int(0.25 * cor_inco_middle_k)]
        cor_inco_middle_p50 = cor_inco_middle_sorted[int(0.50 * cor_inco_middle_k)]
        cor_inco_middle_p90 = cor_inco_middle_sorted[int(0.90 * cor_inco_middle_k)]
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "p25": cor_inco_middle_p25,
            "p50": cor_inco_middle_p50,
            "p90": cor_inco_middle_p90,
        }

    def filter_middleware_hook_above_inco(self, min_error_rate: float = 25.5) -> List[CoreIntegrationContractMiddlewareHookRecord]:
        """Return MiddlewareHook records in integration_contract where error_rate_inco >= threshold."""
        return [r for r in self._cor_inco_middle_registry.values() if r.error_rate_inco >= min_error_rate]

    def export_middleware_hook_snapshot_inco(self) -> str:
        """Serialize MiddlewareHook integration_contract registry state as JSON snapshot."""
        cor_inco_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_inco_stage,
                "error_rate": r.error_rate_inco,
                "score": r.compute_middleware_hook_score_inco(),
            }
            for r in self._cor_inco_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "integration_contract", "entity": "MiddlewareHook", "rows": cor_inco_middle_rows}, indent=2)

@dataclass
class CoreIntegrationContractSecurityTokenRecord:
    """API Integration Contract record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_inco_stage: str = "BOOTED"
    pool_util_inco: float = 2.7
    cor_inco_securi_tags: List[str] = field(default_factory=lambda: ["COR", "inco", "security_token"])
    cor_inco_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_inco(self, weight: float = 1.64) -> float:
        """Evaluate inco weighted pool_util score for SecurityToken."""
        cor_inco_securi_raw = (self.pool_util_inco * weight) + 1.7
        cor_inco_securi_clamped = max(1.0, min(72.0, cor_inco_securi_raw))
        return round(cor_inco_securi_clamped, 4)

    def validate_security_token_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken integration_contract invariants and pool_util bounds [1.0, 72.0]."""
        cor_inco_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_inco_securi_issues.append("COR-inco-05: missing security_token_id")
        if self.pool_util_inco < 1.0 or self.pool_util_inco > 72.0:
            cor_inco_securi_issues.append(f"COR-inco-05: pool_util={self.pool_util_inco} outside [1.0, 72.0]")
        if self.core_inco_stage not in COR_INTEGRATION_CONTRACT_STATES:
            cor_inco_securi_issues.append(f"COR-inco-05: invalid stage {self.core_inco_stage}")
        return len(cor_inco_securi_issues) == 0, cor_inco_securi_issues


class CoreIntegrationContractSecurityTokenProcessor:
    """API Integration Contract processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 72
    COR_SECURITY_TOKEN_FACTOR = 1.64

    def __init__(self):
        self._cor_inco_securi_registry: Dict[str, CoreIntegrationContractSecurityTokenRecord] = {}
        self._cor_inco_securi_audit: List[str] = []

    def upsert_security_token_inco(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreIntegrationContractSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in integration_contract."""
        cor_inco_securi_rec = CoreIntegrationContractSecurityTokenRecord(
            security_token_id=rec_id,
            core_inco_stage=stage,
            pool_util_inco=float(value),
        )
        self._cor_inco_securi_registry[rec_id] = cor_inco_securi_rec
        self._cor_inco_securi_audit.append(f"COR:inco:SecurityToken:{rec_id}={value:.2f}")
        return cor_inco_securi_rec

    def audit_security_token_drift(self, cor_inco_securi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SecurityToken threshold drift and integrity digest."""
        cor_inco_securi_breaches = [x for x in cor_inco_securi_obs if x < 1.0 or x > 72.0]
        cor_inco_securi_digest_src = f"COR:inco:SecurityToken:{len(cor_inco_securi_obs)}:{len(cor_inco_securi_breaches)}"
        cor_inco_securi_digest = hashlib.sha256(cor_inco_securi_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_inco_securi_ratio = round(len(cor_inco_securi_breaches) / float(len(cor_inco_securi_obs)), 4) if cor_inco_securi_obs else 0.0
        return {
            "entity": "SecurityToken",
            "total": len(cor_inco_securi_obs),
            "breaches": len(cor_inco_securi_breaches),
            "breach_ratio": cor_inco_securi_ratio,
            "digest": cor_inco_securi_digest,
        }

    def filter_security_token_above_inco(self, min_pool_util: float = 15.0) -> List[CoreIntegrationContractSecurityTokenRecord]:
        """Return SecurityToken records in integration_contract where pool_util_inco >= threshold."""
        return [r for r in self._cor_inco_securi_registry.values() if r.pool_util_inco >= min_pool_util]

    def export_security_token_snapshot_inco(self) -> str:
        """Serialize SecurityToken integration_contract registry state as JSON snapshot."""
        cor_inco_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_inco_stage,
                "pool_util": r.pool_util_inco,
                "score": r.compute_security_token_score_inco(),
            }
            for r in self._cor_inco_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "integration_contract", "entity": "SecurityToken", "rows": cor_inco_securi_rows}, indent=2)

@dataclass
class CoreIntegrationContractHealthProbeRecord:
    """API Integration Contract record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_inco_stage: str = "READY"
    latency_ms_inco: float = 12.6
    cor_inco_health_tags: List[str] = field(default_factory=lambda: ["COR", "inco", "health_probe"])
    cor_inco_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_inco(self, weight: float = 1.81) -> float:
        """Evaluate inco weighted latency_ms score for HealthProbe."""
        cor_inco_health_raw = (self.latency_ms_inco * weight) + 0.6
        cor_inco_health_clamped = max(12.0, min(101.0, cor_inco_health_raw))
        return round(cor_inco_health_clamped, 4)

    def validate_health_probe_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe integration_contract invariants and latency_ms bounds [12.0, 101.0]."""
        cor_inco_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_inco_health_issues.append("COR-inco-06: missing health_probe_id")
        if self.latency_ms_inco < 12.0 or self.latency_ms_inco > 101.0:
            cor_inco_health_issues.append(f"COR-inco-06: latency_ms={self.latency_ms_inco} outside [12.0, 101.0]")
        if self.core_inco_stage not in COR_INTEGRATION_CONTRACT_STATES:
            cor_inco_health_issues.append(f"COR-inco-06: invalid stage {self.core_inco_stage}")
        return len(cor_inco_health_issues) == 0, cor_inco_health_issues


class CoreIntegrationContractHealthProbeProcessor:
    """API Integration Contract processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 101
    COR_HEALTH_PROBE_FACTOR = 1.81

    def __init__(self):
        self._cor_inco_health_registry: Dict[str, CoreIntegrationContractHealthProbeRecord] = {}
        self._cor_inco_health_audit: List[str] = []

    def upsert_health_probe_inco(self, rec_id: str, value: float, stage: str = "READY") -> CoreIntegrationContractHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in integration_contract."""
        cor_inco_health_rec = CoreIntegrationContractHealthProbeRecord(
            health_probe_id=rec_id,
            core_inco_stage=stage,
            latency_ms_inco=float(value),
        )
        self._cor_inco_health_registry[rec_id] = cor_inco_health_rec
        self._cor_inco_health_audit.append(f"COR:inco:HealthProbe:{rec_id}={value:.2f}")
        return cor_inco_health_rec

    def entropy_health_probe_buckets(self, cor_inco_health_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for HealthProbe."""
        if not cor_inco_health_points:
            return {"entity": "HealthProbe", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        cor_inco_health_lo, cor_inco_health_hi = min(cor_inco_health_points), max(cor_inco_health_points)
        cor_inco_health_span = (cor_inco_health_hi - cor_inco_health_lo) or 1.0
        cor_inco_health_hist = [0] * bins
        for cor_inco_health_p in cor_inco_health_points:
            cor_inco_health_bi = min(bins - 1, int(((cor_inco_health_p - cor_inco_health_lo) / cor_inco_health_span) * bins))
            cor_inco_health_hist[cor_inco_health_bi] += 1
        cor_inco_health_tot = float(len(cor_inco_health_points))
        cor_inco_health_ent = -sum((c / cor_inco_health_tot) * math.log2(c / cor_inco_health_tot) for c in cor_inco_health_hist if c > 0)
        return {
            "entity": "HealthProbe",
            "bins": cor_inco_health_hist,
            "entropy": round(cor_inco_health_ent, 4),
        }

    def filter_health_probe_above_inco(self, min_latency_ms: float = 29.5) -> List[CoreIntegrationContractHealthProbeRecord]:
        """Return HealthProbe records in integration_contract where latency_ms_inco >= threshold."""
        return [r for r in self._cor_inco_health_registry.values() if r.latency_ms_inco >= min_latency_ms]

    def export_health_probe_snapshot_inco(self) -> str:
        """Serialize HealthProbe integration_contract registry state as JSON snapshot."""
        cor_inco_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_inco_stage,
                "latency_ms": r.latency_ms_inco,
                "score": r.compute_health_probe_score_inco(),
            }
            for r in self._cor_inco_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "integration_contract", "entity": "HealthProbe", "rows": cor_inco_health_rows}, indent=2)
