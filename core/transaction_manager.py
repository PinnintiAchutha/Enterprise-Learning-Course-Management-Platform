"""Enterprise LMS Core: Transaction & Rollback Manager.

Domain Code: COR | Module: core.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for SessionScope, TenantContext, and BaseEntity.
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

COR_TRANSACTION_MANAGER_VERSION = "2.6.7"
COR_TRANSACTION_MANAGER_SEED = 387
COR_TRANSACTION_MANAGER_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_TRANSACTION_MANAGER_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreTransactionManagerDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.62
    latency_ms: float = 2.35
    uptime_pct: float = 37.0
    error_rate: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_transaction_manager_387"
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

class CoreTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Core (COR)."""

    def __init__(self):
        self._core_locks: Dict[str, str] = {}
        self._core_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_session_scope_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on SessionScope resource_key for tx_id."""
        holder = self._core_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._core_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._core_journal)
        return True

    def record_tenant_context_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._core_journal.append((tx_id, key, dict(previous_state)))

    def rollback_tenant_context(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo TenantContext mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._core_journal) > mark:
            j_tx, j_key, prev = self._core_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._core_locks.items() if v == tx_id]:
            del self._core_locks[rk]
        return reverted

@dataclass
class CoreTransactionManagerSessionScopeRecord:
    """Transaction & Rollback Manager record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_trma_stage: str = "BOOTED"
    pool_util_trma: float = 16.3
    cor_trma_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "trma", "session_scope"])
    cor_trma_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_trma(self, weight: float = 1.47) -> float:
        """Evaluate trma weighted pool_util score for SessionScope."""
        cor_trma_sessio_raw = (self.pool_util_trma * weight) + 3.3
        cor_trma_sessio_clamped = max(13.0, min(137.0, cor_trma_sessio_raw))
        return round(cor_trma_sessio_clamped, 4)

    def validate_session_scope_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope transaction_manager invariants and pool_util bounds [13.0, 137.0]."""
        cor_trma_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_trma_sessio_issues.append("COR-trma-01: missing session_scope_id")
        if self.pool_util_trma < 13.0 or self.pool_util_trma > 137.0:
            cor_trma_sessio_issues.append(f"COR-trma-01: pool_util={self.pool_util_trma} outside [13.0, 137.0]")
        if self.core_trma_stage not in COR_TRANSACTION_MANAGER_STATES:
            cor_trma_sessio_issues.append(f"COR-trma-01: invalid stage {self.core_trma_stage}")
        return len(cor_trma_sessio_issues) == 0, cor_trma_sessio_issues


class CoreTransactionManagerSessionScopeProcessor:
    """Transaction & Rollback Manager processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 137
    COR_SESSION_SCOPE_FACTOR = 1.47

    def __init__(self):
        self._cor_trma_sessio_registry: Dict[str, CoreTransactionManagerSessionScopeRecord] = {}
        self._cor_trma_sessio_audit: List[str] = []

    def upsert_session_scope_trma(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreTransactionManagerSessionScopeRecord:
        """Create or update SessionScope record with pool_util in transaction_manager."""
        cor_trma_sessio_rec = CoreTransactionManagerSessionScopeRecord(
            session_scope_id=rec_id,
            core_trma_stage=stage,
            pool_util_trma=float(value),
        )
        self._cor_trma_sessio_registry[rec_id] = cor_trma_sessio_rec
        self._cor_trma_sessio_audit.append(f"COR:trma:SessionScope:{rec_id}={value:.2f}")
        return cor_trma_sessio_rec

    def quantiles_session_scope_band(self, cor_trma_sessio_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SessionScope pool_util."""
        if not cor_trma_sessio_values:
            return {"entity": "SessionScope", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_trma_sessio_sorted = sorted(round(v * self.COR_SESSION_SCOPE_FACTOR + 3.3, 4) for v in cor_trma_sessio_values)
        cor_trma_sessio_k = len(cor_trma_sessio_sorted) - 1
        cor_trma_sessio_p25 = cor_trma_sessio_sorted[int(0.25 * cor_trma_sessio_k)]
        cor_trma_sessio_p50 = cor_trma_sessio_sorted[int(0.50 * cor_trma_sessio_k)]
        cor_trma_sessio_p90 = cor_trma_sessio_sorted[int(0.90 * cor_trma_sessio_k)]
        return {
            "entity": "SessionScope",
            "metric": "pool_util",
            "p25": cor_trma_sessio_p25,
            "p50": cor_trma_sessio_p50,
            "p90": cor_trma_sessio_p90,
        }

    def filter_session_scope_above_trma(self, min_pool_util: float = 13.0) -> List[CoreTransactionManagerSessionScopeRecord]:
        """Return SessionScope records in transaction_manager where pool_util_trma >= threshold."""
        return [r for r in self._cor_trma_sessio_registry.values() if r.pool_util_trma >= min_pool_util]

    def export_session_scope_snapshot_trma(self) -> str:
        """Serialize SessionScope transaction_manager registry state as JSON snapshot."""
        cor_trma_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_trma_stage,
                "pool_util": r.pool_util_trma,
                "score": r.compute_session_scope_score_trma(),
            }
            for r in self._cor_trma_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "transaction_manager", "entity": "SessionScope", "rows": cor_trma_sessio_rows}, indent=2)

@dataclass
class CoreTransactionManagerTenantContextRecord:
    """Transaction & Rollback Manager record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_trma_stage: str = "READY"
    latency_ms_trma: float = 28.4
    cor_trma_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "trma", "tenant_context"])
    cor_trma_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_trma(self, weight: float = 1.64) -> float:
        """Evaluate trma weighted latency_ms score for TenantContext."""
        cor_trma_tenant_raw = (self.latency_ms_trma * weight) + 4.4
        cor_trma_tenant_clamped = max(24.0, min(166.0, cor_trma_tenant_raw))
        return round(cor_trma_tenant_clamped, 4)

    def validate_tenant_context_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext transaction_manager invariants and latency_ms bounds [24.0, 166.0]."""
        cor_trma_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_trma_tenant_issues.append("COR-trma-02: missing tenant_context_id")
        if self.latency_ms_trma < 24.0 or self.latency_ms_trma > 166.0:
            cor_trma_tenant_issues.append(f"COR-trma-02: latency_ms={self.latency_ms_trma} outside [24.0, 166.0]")
        if self.core_trma_stage not in COR_TRANSACTION_MANAGER_STATES:
            cor_trma_tenant_issues.append(f"COR-trma-02: invalid stage {self.core_trma_stage}")
        return len(cor_trma_tenant_issues) == 0, cor_trma_tenant_issues


class CoreTransactionManagerTenantContextProcessor:
    """Transaction & Rollback Manager processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 166
    COR_TENANT_CONTEXT_FACTOR = 1.64

    def __init__(self):
        self._cor_trma_tenant_registry: Dict[str, CoreTransactionManagerTenantContextRecord] = {}
        self._cor_trma_tenant_audit: List[str] = []

    def upsert_tenant_context_trma(self, rec_id: str, value: float, stage: str = "READY") -> CoreTransactionManagerTenantContextRecord:
        """Create or update TenantContext record with latency_ms in transaction_manager."""
        cor_trma_tenant_rec = CoreTransactionManagerTenantContextRecord(
            tenant_context_id=rec_id,
            core_trma_stage=stage,
            latency_ms_trma=float(value),
        )
        self._cor_trma_tenant_registry[rec_id] = cor_trma_tenant_rec
        self._cor_trma_tenant_audit.append(f"COR:trma:TenantContext:{rec_id}={value:.2f}")
        return cor_trma_tenant_rec

    def audit_tenant_context_drift(self, cor_trma_tenant_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TenantContext threshold drift and integrity digest."""
        cor_trma_tenant_breaches = [x for x in cor_trma_tenant_obs if x < 24.0 or x > 166.0]
        cor_trma_tenant_digest_src = f"COR:trma:TenantContext:{len(cor_trma_tenant_obs)}:{len(cor_trma_tenant_breaches)}"
        cor_trma_tenant_digest = hashlib.sha256(cor_trma_tenant_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_trma_tenant_ratio = round(len(cor_trma_tenant_breaches) / float(len(cor_trma_tenant_obs)), 4) if cor_trma_tenant_obs else 0.0
        return {
            "entity": "TenantContext",
            "total": len(cor_trma_tenant_obs),
            "breaches": len(cor_trma_tenant_breaches),
            "breach_ratio": cor_trma_tenant_ratio,
            "digest": cor_trma_tenant_digest,
        }

    def filter_tenant_context_above_trma(self, min_latency_ms: float = 27.5) -> List[CoreTransactionManagerTenantContextRecord]:
        """Return TenantContext records in transaction_manager where latency_ms_trma >= threshold."""
        return [r for r in self._cor_trma_tenant_registry.values() if r.latency_ms_trma >= min_latency_ms]

    def export_tenant_context_snapshot_trma(self) -> str:
        """Serialize TenantContext transaction_manager registry state as JSON snapshot."""
        cor_trma_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_trma_stage,
                "latency_ms": r.latency_ms_trma,
                "score": r.compute_tenant_context_score_trma(),
            }
            for r in self._cor_trma_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "transaction_manager", "entity": "TenantContext", "rows": cor_trma_tenant_rows}, indent=2)

@dataclass
class CoreTransactionManagerBaseEntityRecord:
    """Transaction & Rollback Manager record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_trma_stage: str = "DEGRADED"
    uptime_pct_trma: float = 10.8
    cor_trma_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "trma", "base_entity"])
    cor_trma_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_trma(self, weight: float = 1.81) -> float:
        """Evaluate trma weighted uptime_pct score for BaseEntity."""
        cor_trma_base_e_raw = (self.uptime_pct_trma * weight) + 0.8
        cor_trma_base_e_clamped = max(10.0, min(195.0, cor_trma_base_e_raw))
        return round(cor_trma_base_e_clamped, 4)

    def validate_base_entity_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity transaction_manager invariants and uptime_pct bounds [10.0, 195.0]."""
        cor_trma_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_trma_base_e_issues.append("COR-trma-03: missing base_entity_id")
        if self.uptime_pct_trma < 10.0 or self.uptime_pct_trma > 195.0:
            cor_trma_base_e_issues.append(f"COR-trma-03: uptime_pct={self.uptime_pct_trma} outside [10.0, 195.0]")
        if self.core_trma_stage not in COR_TRANSACTION_MANAGER_STATES:
            cor_trma_base_e_issues.append(f"COR-trma-03: invalid stage {self.core_trma_stage}")
        return len(cor_trma_base_e_issues) == 0, cor_trma_base_e_issues


class CoreTransactionManagerBaseEntityProcessor:
    """Transaction & Rollback Manager processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 195
    COR_BASE_ENTITY_FACTOR = 1.81

    def __init__(self):
        self._cor_trma_base_e_registry: Dict[str, CoreTransactionManagerBaseEntityRecord] = {}
        self._cor_trma_base_e_audit: List[str] = []

    def upsert_base_entity_trma(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreTransactionManagerBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in transaction_manager."""
        cor_trma_base_e_rec = CoreTransactionManagerBaseEntityRecord(
            base_entity_id=rec_id,
            core_trma_stage=stage,
            uptime_pct_trma=float(value),
        )
        self._cor_trma_base_e_registry[rec_id] = cor_trma_base_e_rec
        self._cor_trma_base_e_audit.append(f"COR:trma:BaseEntity:{rec_id}={value:.2f}")
        return cor_trma_base_e_rec

    def entropy_base_entity_buckets(self, cor_trma_base_e_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for BaseEntity."""
        if not cor_trma_base_e_points:
            return {"entity": "BaseEntity", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        cor_trma_base_e_lo, cor_trma_base_e_hi = min(cor_trma_base_e_points), max(cor_trma_base_e_points)
        cor_trma_base_e_span = (cor_trma_base_e_hi - cor_trma_base_e_lo) or 1.0
        cor_trma_base_e_hist = [0] * bins
        for cor_trma_base_e_p in cor_trma_base_e_points:
            cor_trma_base_e_bi = min(bins - 1, int(((cor_trma_base_e_p - cor_trma_base_e_lo) / cor_trma_base_e_span) * bins))
            cor_trma_base_e_hist[cor_trma_base_e_bi] += 1
        cor_trma_base_e_tot = float(len(cor_trma_base_e_points))
        cor_trma_base_e_ent = -sum((c / cor_trma_base_e_tot) * math.log2(c / cor_trma_base_e_tot) for c in cor_trma_base_e_hist if c > 0)
        return {
            "entity": "BaseEntity",
            "bins": cor_trma_base_e_hist,
            "entropy": round(cor_trma_base_e_ent, 4),
        }

    def filter_base_entity_above_trma(self, min_uptime_pct: float = 17.0) -> List[CoreTransactionManagerBaseEntityRecord]:
        """Return BaseEntity records in transaction_manager where uptime_pct_trma >= threshold."""
        return [r for r in self._cor_trma_base_e_registry.values() if r.uptime_pct_trma >= min_uptime_pct]

    def export_base_entity_snapshot_trma(self) -> str:
        """Serialize BaseEntity transaction_manager registry state as JSON snapshot."""
        cor_trma_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_trma_stage,
                "uptime_pct": r.uptime_pct_trma,
                "score": r.compute_base_entity_score_trma(),
            }
            for r in self._cor_trma_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "transaction_manager", "entity": "BaseEntity", "rows": cor_trma_base_e_rows}, indent=2)

@dataclass
class CoreTransactionManagerMiddlewareHookRecord:
    """Transaction & Rollback Manager record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_trma_stage: str = "DRAINING"
    error_rate_trma: float = 22.9
    cor_trma_middle_tags: List[str] = field(default_factory=lambda: ["COR", "trma", "middleware_hook"])
    cor_trma_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_trma(self, weight: float = 1.13) -> float:
        """Evaluate trma weighted error_rate score for MiddlewareHook."""
        cor_trma_middle_raw = (self.error_rate_trma * weight) + 1.9
        cor_trma_middle_clamped = max(21.0, min(74.0, cor_trma_middle_raw))
        return round(cor_trma_middle_clamped, 4)

    def validate_middleware_hook_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook transaction_manager invariants and error_rate bounds [21.0, 74.0]."""
        cor_trma_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_trma_middle_issues.append("COR-trma-04: missing middleware_hook_id")
        if self.error_rate_trma < 21.0 or self.error_rate_trma > 74.0:
            cor_trma_middle_issues.append(f"COR-trma-04: error_rate={self.error_rate_trma} outside [21.0, 74.0]")
        if self.core_trma_stage not in COR_TRANSACTION_MANAGER_STATES:
            cor_trma_middle_issues.append(f"COR-trma-04: invalid stage {self.core_trma_stage}")
        return len(cor_trma_middle_issues) == 0, cor_trma_middle_issues


class CoreTransactionManagerMiddlewareHookProcessor:
    """Transaction & Rollback Manager processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 74
    COR_MIDDLEWARE_HOOK_FACTOR = 1.13

    def __init__(self):
        self._cor_trma_middle_registry: Dict[str, CoreTransactionManagerMiddlewareHookRecord] = {}
        self._cor_trma_middle_audit: List[str] = []

    def upsert_middleware_hook_trma(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreTransactionManagerMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in transaction_manager."""
        cor_trma_middle_rec = CoreTransactionManagerMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_trma_stage=stage,
            error_rate_trma=float(value),
        )
        self._cor_trma_middle_registry[rec_id] = cor_trma_middle_rec
        self._cor_trma_middle_audit.append(f"COR:trma:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_trma_middle_rec

    def evaluate_middleware_hook_cohort(self, cor_trma_middle_samples: List[float]) -> Dict[str, Any]:
        """Compute MiddlewareHook cohort dispersion and z-score outlier count."""
        if not cor_trma_middle_samples:
            return {"entity": "MiddlewareHook", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        cor_trma_middle_scaled = [round((v * self.COR_MIDDLEWARE_HOOK_FACTOR) + 1.9, 4) for v in cor_trma_middle_samples]
        cor_trma_middle_n = len(cor_trma_middle_scaled)
        cor_trma_middle_mean = sum(cor_trma_middle_scaled) / float(cor_trma_middle_n)
        cor_trma_middle_var = sum((x - cor_trma_middle_mean) ** 2 for x in cor_trma_middle_scaled) / float(cor_trma_middle_n)
        cor_trma_middle_std = math.sqrt(cor_trma_middle_var) or 1e-6
        cor_trma_middle_outliers = sum(1 for x in cor_trma_middle_scaled if abs(x - cor_trma_middle_mean) > 2.0 * cor_trma_middle_std)
        return {
            "entity": "MiddlewareHook",
            "metric": "error_rate",
            "count": cor_trma_middle_n,
            "mean": round(cor_trma_middle_mean, 4),
            "std_dev": round(cor_trma_middle_std, 4),
            "outliers": cor_trma_middle_outliers,
        }

    def filter_middleware_hook_above_trma(self, min_error_rate: float = 31.5) -> List[CoreTransactionManagerMiddlewareHookRecord]:
        """Return MiddlewareHook records in transaction_manager where error_rate_trma >= threshold."""
        return [r for r in self._cor_trma_middle_registry.values() if r.error_rate_trma >= min_error_rate]

    def export_middleware_hook_snapshot_trma(self) -> str:
        """Serialize MiddlewareHook transaction_manager registry state as JSON snapshot."""
        cor_trma_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_trma_stage,
                "error_rate": r.error_rate_trma,
                "score": r.compute_middleware_hook_score_trma(),
            }
            for r in self._cor_trma_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "transaction_manager", "entity": "MiddlewareHook", "rows": cor_trma_middle_rows}, indent=2)

@dataclass
class CoreTransactionManagerSecurityTokenRecord:
    """Transaction & Rollback Manager record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_trma_stage: str = "BOOTED"
    pool_util_trma: float = 10.0
    cor_trma_securi_tags: List[str] = field(default_factory=lambda: ["COR", "trma", "security_token"])
    cor_trma_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_trma(self, weight: float = 1.3) -> float:
        """Evaluate trma weighted pool_util score for SecurityToken."""
        cor_trma_securi_raw = (self.pool_util_trma * weight) + 3.0
        cor_trma_securi_clamped = max(7.0, min(103.0, cor_trma_securi_raw))
        return round(cor_trma_securi_clamped, 4)

    def validate_security_token_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken transaction_manager invariants and pool_util bounds [7.0, 103.0]."""
        cor_trma_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_trma_securi_issues.append("COR-trma-05: missing security_token_id")
        if self.pool_util_trma < 7.0 or self.pool_util_trma > 103.0:
            cor_trma_securi_issues.append(f"COR-trma-05: pool_util={self.pool_util_trma} outside [7.0, 103.0]")
        if self.core_trma_stage not in COR_TRANSACTION_MANAGER_STATES:
            cor_trma_securi_issues.append(f"COR-trma-05: invalid stage {self.core_trma_stage}")
        return len(cor_trma_securi_issues) == 0, cor_trma_securi_issues


class CoreTransactionManagerSecurityTokenProcessor:
    """Transaction & Rollback Manager processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 103
    COR_SECURITY_TOKEN_FACTOR = 1.3

    def __init__(self):
        self._cor_trma_securi_registry: Dict[str, CoreTransactionManagerSecurityTokenRecord] = {}
        self._cor_trma_securi_audit: List[str] = []

    def upsert_security_token_trma(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreTransactionManagerSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in transaction_manager."""
        cor_trma_securi_rec = CoreTransactionManagerSecurityTokenRecord(
            security_token_id=rec_id,
            core_trma_stage=stage,
            pool_util_trma=float(value),
        )
        self._cor_trma_securi_registry[rec_id] = cor_trma_securi_rec
        self._cor_trma_securi_audit.append(f"COR:trma:SecurityToken:{rec_id}={value:.2f}")
        return cor_trma_securi_rec

    def smooth_security_token_series(self, cor_trma_securi_series: List[float], alpha: float = 0.46) -> Dict[str, Any]:
        """Apply exponential smoothing over SecurityToken pool_util time series."""
        if not cor_trma_securi_series:
            return {"entity": "SecurityToken", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        cor_trma_securi_ema = cor_trma_securi_series[0] * self.COR_SECURITY_TOKEN_FACTOR
        cor_trma_securi_prev = cor_trma_securi_ema
        for cor_trma_securi_pt in cor_trma_securi_series[1:]:
            cor_trma_securi_prev = cor_trma_securi_ema
            cor_trma_securi_adj = (cor_trma_securi_pt * self.COR_SECURITY_TOKEN_FACTOR) + 3.0
            cor_trma_securi_ema = (alpha * cor_trma_securi_adj) + ((1.0 - alpha) * cor_trma_securi_ema)
        return {
            "entity": "SecurityToken",
            "metric": "pool_util",
            "ema": round(cor_trma_securi_ema, 4),
            "slope": round(cor_trma_securi_ema - cor_trma_securi_prev, 4),
        }

    def filter_security_token_above_trma(self, min_pool_util: float = 21.0) -> List[CoreTransactionManagerSecurityTokenRecord]:
        """Return SecurityToken records in transaction_manager where pool_util_trma >= threshold."""
        return [r for r in self._cor_trma_securi_registry.values() if r.pool_util_trma >= min_pool_util]

    def export_security_token_snapshot_trma(self) -> str:
        """Serialize SecurityToken transaction_manager registry state as JSON snapshot."""
        cor_trma_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_trma_stage,
                "pool_util": r.pool_util_trma,
                "score": r.compute_security_token_score_trma(),
            }
            for r in self._cor_trma_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "transaction_manager", "entity": "SecurityToken", "rows": cor_trma_securi_rows}, indent=2)

@dataclass
class CoreTransactionManagerHealthProbeRecord:
    """Transaction & Rollback Manager record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_trma_stage: str = "READY"
    latency_ms_trma: float = 22.1
    cor_trma_health_tags: List[str] = field(default_factory=lambda: ["COR", "trma", "health_probe"])
    cor_trma_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_trma(self, weight: float = 1.47) -> float:
        """Evaluate trma weighted latency_ms score for HealthProbe."""
        cor_trma_health_raw = (self.latency_ms_trma * weight) + 4.1
        cor_trma_health_clamped = max(18.0, min(132.0, cor_trma_health_raw))
        return round(cor_trma_health_clamped, 4)

    def validate_health_probe_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe transaction_manager invariants and latency_ms bounds [18.0, 132.0]."""
        cor_trma_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_trma_health_issues.append("COR-trma-06: missing health_probe_id")
        if self.latency_ms_trma < 18.0 or self.latency_ms_trma > 132.0:
            cor_trma_health_issues.append(f"COR-trma-06: latency_ms={self.latency_ms_trma} outside [18.0, 132.0]")
        if self.core_trma_stage not in COR_TRANSACTION_MANAGER_STATES:
            cor_trma_health_issues.append(f"COR-trma-06: invalid stage {self.core_trma_stage}")
        return len(cor_trma_health_issues) == 0, cor_trma_health_issues


class CoreTransactionManagerHealthProbeProcessor:
    """Transaction & Rollback Manager processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 132
    COR_HEALTH_PROBE_FACTOR = 1.47

    def __init__(self):
        self._cor_trma_health_registry: Dict[str, CoreTransactionManagerHealthProbeRecord] = {}
        self._cor_trma_health_audit: List[str] = []

    def upsert_health_probe_trma(self, rec_id: str, value: float, stage: str = "READY") -> CoreTransactionManagerHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in transaction_manager."""
        cor_trma_health_rec = CoreTransactionManagerHealthProbeRecord(
            health_probe_id=rec_id,
            core_trma_stage=stage,
            latency_ms_trma=float(value),
        )
        self._cor_trma_health_registry[rec_id] = cor_trma_health_rec
        self._cor_trma_health_audit.append(f"COR:trma:HealthProbe:{rec_id}={value:.2f}")
        return cor_trma_health_rec

    def quantiles_health_probe_band(self, cor_trma_health_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HealthProbe latency_ms."""
        if not cor_trma_health_values:
            return {"entity": "HealthProbe", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_trma_health_sorted = sorted(round(v * self.COR_HEALTH_PROBE_FACTOR + 4.1, 4) for v in cor_trma_health_values)
        cor_trma_health_k = len(cor_trma_health_sorted) - 1
        cor_trma_health_p25 = cor_trma_health_sorted[int(0.25 * cor_trma_health_k)]
        cor_trma_health_p50 = cor_trma_health_sorted[int(0.50 * cor_trma_health_k)]
        cor_trma_health_p90 = cor_trma_health_sorted[int(0.90 * cor_trma_health_k)]
        return {
            "entity": "HealthProbe",
            "metric": "latency_ms",
            "p25": cor_trma_health_p25,
            "p50": cor_trma_health_p50,
            "p90": cor_trma_health_p90,
        }

    def filter_health_probe_above_trma(self, min_latency_ms: float = 35.5) -> List[CoreTransactionManagerHealthProbeRecord]:
        """Return HealthProbe records in transaction_manager where latency_ms_trma >= threshold."""
        return [r for r in self._cor_trma_health_registry.values() if r.latency_ms_trma >= min_latency_ms]

    def export_health_probe_snapshot_trma(self) -> str:
        """Serialize HealthProbe transaction_manager registry state as JSON snapshot."""
        cor_trma_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_trma_stage,
                "latency_ms": r.latency_ms_trma,
                "score": r.compute_health_probe_score_trma(),
            }
            for r in self._cor_trma_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "transaction_manager", "entity": "HealthProbe", "rows": cor_trma_health_rows}, indent=2)
