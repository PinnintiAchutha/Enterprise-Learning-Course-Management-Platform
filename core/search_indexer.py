"""Enterprise LMS Core: Full-Text Search Indexer.

Domain Code: COR | Module: core.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for SessionScope, TenantContext, and BaseEntity.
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

COR_SEARCH_INDEXER_VERSION = "2.6.8"
COR_SEARCH_INDEXER_SEED = 478
COR_SEARCH_INDEXER_STATES = ('BOOTED', 'READY', 'DEGRADED', 'DRAINING')
COR_SEARCH_INDEXER_METRICS = ('pool_util', 'latency_ms', 'uptime_pct', 'error_rate')


@dataclass
class CoreSearchIndexerDescriptor:
    """Typed descriptor for Core SessionScope (COR)."""
    core_uid: str = field(default_factory=lambda: f"COR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SessionScope"
    lifecycle_state: str = "BOOTED"
    pool_util: float = 0.53
    latency_ms: float = 2.4
    uptime_pct: float = 38.0
    error_rate: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["core", "cor", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cor(self) -> str:
        """Generate deterministic SHA-256 signature for SessionScope."""
        raw_str = f"{self.core_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.pool_util:.4f}|cor_search_indexer_478"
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

class CoreSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Core (COR)."""

    def __init__(self):
        self._core_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_cor(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_session_scope(self, doc_id: str, text: str) -> int:
        """Index SessionScope document text into inverted postings."""
        tokens = self._tokenize_cor(text)
        self._core_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_tenant_context(self, query: str, limit: int = 23) -> List[Tuple[str, float]]:
        """Rank matching TenantContext documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_cor(query)
        n_docs = len(self._core_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class CoreSearchIndexerSessionScopeRecord:
    """Full-Text Search Indexer record for SessionScope in Core (COR)."""
    session_scope_id: str
    core_sein_stage: str = "BOOTED"
    pool_util_sein: float = 6.4
    cor_sein_sessio_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "session_scope"])
    cor_sein_sessio_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_session_scope_score_sein(self, weight: float = 1.53) -> float:
        """Evaluate sein weighted pool_util score for SessionScope."""
        cor_sein_sessio_raw = (self.pool_util_sein * weight) + 2.4
        cor_sein_sessio_clamped = max(4.0, min(78.0, cor_sein_sessio_raw))
        return round(cor_sein_sessio_clamped, 4)

    def validate_session_scope_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SessionScope search_indexer invariants and pool_util bounds [4.0, 78.0]."""
        cor_sein_sessio_issues: List[str] = []
        if not self.session_scope_id:
            cor_sein_sessio_issues.append("COR-sein-01: missing session_scope_id")
        if self.pool_util_sein < 4.0 or self.pool_util_sein > 78.0:
            cor_sein_sessio_issues.append(f"COR-sein-01: pool_util={self.pool_util_sein} outside [4.0, 78.0]")
        if self.core_sein_stage not in COR_SEARCH_INDEXER_STATES:
            cor_sein_sessio_issues.append(f"COR-sein-01: invalid stage {self.core_sein_stage}")
        return len(cor_sein_sessio_issues) == 0, cor_sein_sessio_issues


class CoreSearchIndexerSessionScopeProcessor:
    """Full-Text Search Indexer processor for SessionScope within Core (COR)."""

    COR_SESSION_SCOPE_LIMIT = 78
    COR_SESSION_SCOPE_FACTOR = 1.53

    def __init__(self):
        self._cor_sein_sessio_registry: Dict[str, CoreSearchIndexerSessionScopeRecord] = {}
        self._cor_sein_sessio_audit: List[str] = []

    def upsert_session_scope_sein(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreSearchIndexerSessionScopeRecord:
        """Create or update SessionScope record with pool_util in search_indexer."""
        cor_sein_sessio_rec = CoreSearchIndexerSessionScopeRecord(
            session_scope_id=rec_id,
            core_sein_stage=stage,
            pool_util_sein=float(value),
        )
        self._cor_sein_sessio_registry[rec_id] = cor_sein_sessio_rec
        self._cor_sein_sessio_audit.append(f"COR:sein:SessionScope:{rec_id}={value:.2f}")
        return cor_sein_sessio_rec

    def evaluate_session_scope_cohort(self, cor_sein_sessio_samples: List[float]) -> Dict[str, Any]:
        """Compute SessionScope cohort dispersion and z-score outlier count."""
        if not cor_sein_sessio_samples:
            return {"entity": "SessionScope", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cor_sein_sessio_scaled = [round((v * self.COR_SESSION_SCOPE_FACTOR) + 2.4, 4) for v in cor_sein_sessio_samples]
        cor_sein_sessio_n = len(cor_sein_sessio_scaled)
        cor_sein_sessio_mean = sum(cor_sein_sessio_scaled) / float(cor_sein_sessio_n)
        cor_sein_sessio_var = sum((x - cor_sein_sessio_mean) ** 2 for x in cor_sein_sessio_scaled) / float(cor_sein_sessio_n)
        cor_sein_sessio_std = math.sqrt(cor_sein_sessio_var) or 1e-6
        cor_sein_sessio_outliers = sum(1 for x in cor_sein_sessio_scaled if abs(x - cor_sein_sessio_mean) > 2.0 * cor_sein_sessio_std)
        return {
            "entity": "SessionScope",
            "metric": "pool_util",
            "count": cor_sein_sessio_n,
            "mean": round(cor_sein_sessio_mean, 4),
            "std_dev": round(cor_sein_sessio_std, 4),
            "outliers": cor_sein_sessio_outliers,
        }

    def filter_session_scope_above_sein(self, min_pool_util: float = 4.0) -> List[CoreSearchIndexerSessionScopeRecord]:
        """Return SessionScope records in search_indexer where pool_util_sein >= threshold."""
        return [r for r in self._cor_sein_sessio_registry.values() if r.pool_util_sein >= min_pool_util]

    def export_session_scope_snapshot_sein(self) -> str:
        """Serialize SessionScope search_indexer registry state as JSON snapshot."""
        cor_sein_sessio_rows = [
            {
                "id": r.session_scope_id,
                "stage": r.core_sein_stage,
                "pool_util": r.pool_util_sein,
                "score": r.compute_session_scope_score_sein(),
            }
            for r in self._cor_sein_sessio_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "search_indexer", "entity": "SessionScope", "rows": cor_sein_sessio_rows}, indent=2)

@dataclass
class CoreSearchIndexerTenantContextRecord:
    """Full-Text Search Indexer record for TenantContext in Core (COR)."""
    tenant_context_id: str
    core_sein_stage: str = "READY"
    latency_ms_sein: float = 18.2
    cor_sein_tenant_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "tenant_context"])
    cor_sein_tenant_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tenant_context_score_sein(self, weight: float = 1.7) -> float:
        """Evaluate sein weighted latency_ms score for TenantContext."""
        cor_sein_tenant_raw = (self.latency_ms_sein * weight) + 3.2
        cor_sein_tenant_clamped = max(15.0, min(107.0, cor_sein_tenant_raw))
        return round(cor_sein_tenant_clamped, 4)

    def validate_tenant_context_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TenantContext search_indexer invariants and latency_ms bounds [15.0, 107.0]."""
        cor_sein_tenant_issues: List[str] = []
        if not self.tenant_context_id:
            cor_sein_tenant_issues.append("COR-sein-02: missing tenant_context_id")
        if self.latency_ms_sein < 15.0 or self.latency_ms_sein > 107.0:
            cor_sein_tenant_issues.append(f"COR-sein-02: latency_ms={self.latency_ms_sein} outside [15.0, 107.0]")
        if self.core_sein_stage not in COR_SEARCH_INDEXER_STATES:
            cor_sein_tenant_issues.append(f"COR-sein-02: invalid stage {self.core_sein_stage}")
        return len(cor_sein_tenant_issues) == 0, cor_sein_tenant_issues


class CoreSearchIndexerTenantContextProcessor:
    """Full-Text Search Indexer processor for TenantContext within Core (COR)."""

    COR_TENANT_CONTEXT_LIMIT = 107
    COR_TENANT_CONTEXT_FACTOR = 1.7

    def __init__(self):
        self._cor_sein_tenant_registry: Dict[str, CoreSearchIndexerTenantContextRecord] = {}
        self._cor_sein_tenant_audit: List[str] = []

    def upsert_tenant_context_sein(self, rec_id: str, value: float, stage: str = "READY") -> CoreSearchIndexerTenantContextRecord:
        """Create or update TenantContext record with latency_ms in search_indexer."""
        cor_sein_tenant_rec = CoreSearchIndexerTenantContextRecord(
            tenant_context_id=rec_id,
            core_sein_stage=stage,
            latency_ms_sein=float(value),
        )
        self._cor_sein_tenant_registry[rec_id] = cor_sein_tenant_rec
        self._cor_sein_tenant_audit.append(f"COR:sein:TenantContext:{rec_id}={value:.2f}")
        return cor_sein_tenant_rec

    def smooth_tenant_context_series(self, cor_sein_tenant_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over TenantContext latency_ms time series."""
        if not cor_sein_tenant_series:
            return {"entity": "TenantContext", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        cor_sein_tenant_ema = cor_sein_tenant_series[0] * self.COR_TENANT_CONTEXT_FACTOR
        cor_sein_tenant_prev = cor_sein_tenant_ema
        for cor_sein_tenant_pt in cor_sein_tenant_series[1:]:
            cor_sein_tenant_prev = cor_sein_tenant_ema
            cor_sein_tenant_adj = (cor_sein_tenant_pt * self.COR_TENANT_CONTEXT_FACTOR) + 3.2
            cor_sein_tenant_ema = (alpha * cor_sein_tenant_adj) + ((1.0 - alpha) * cor_sein_tenant_ema)
        return {
            "entity": "TenantContext",
            "metric": "latency_ms",
            "ema": round(cor_sein_tenant_ema, 4),
            "slope": round(cor_sein_tenant_ema - cor_sein_tenant_prev, 4),
        }

    def filter_tenant_context_above_sein(self, min_latency_ms: float = 18.5) -> List[CoreSearchIndexerTenantContextRecord]:
        """Return TenantContext records in search_indexer where latency_ms_sein >= threshold."""
        return [r for r in self._cor_sein_tenant_registry.values() if r.latency_ms_sein >= min_latency_ms]

    def export_tenant_context_snapshot_sein(self) -> str:
        """Serialize TenantContext search_indexer registry state as JSON snapshot."""
        cor_sein_tenant_rows = [
            {
                "id": r.tenant_context_id,
                "stage": r.core_sein_stage,
                "latency_ms": r.latency_ms_sein,
                "score": r.compute_tenant_context_score_sein(),
            }
            for r in self._cor_sein_tenant_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "search_indexer", "entity": "TenantContext", "rows": cor_sein_tenant_rows}, indent=2)

@dataclass
class CoreSearchIndexerBaseEntityRecord:
    """Full-Text Search Indexer record for BaseEntity in Core (COR)."""
    base_entity_id: str
    core_sein_stage: str = "DEGRADED"
    uptime_pct_sein: float = 5.0
    cor_sein_base_e_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "base_entity"])
    cor_sein_base_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_base_entity_score_sein(self, weight: float = 1.02) -> float:
        """Evaluate sein weighted uptime_pct score for BaseEntity."""
        cor_sein_base_e_raw = (self.uptime_pct_sein * weight) + 4.0
        cor_sein_base_e_clamped = max(1.0, min(136.0, cor_sein_base_e_raw))
        return round(cor_sein_base_e_clamped, 4)

    def validate_base_entity_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BaseEntity search_indexer invariants and uptime_pct bounds [1.0, 136.0]."""
        cor_sein_base_e_issues: List[str] = []
        if not self.base_entity_id:
            cor_sein_base_e_issues.append("COR-sein-03: missing base_entity_id")
        if self.uptime_pct_sein < 1.0 or self.uptime_pct_sein > 136.0:
            cor_sein_base_e_issues.append(f"COR-sein-03: uptime_pct={self.uptime_pct_sein} outside [1.0, 136.0]")
        if self.core_sein_stage not in COR_SEARCH_INDEXER_STATES:
            cor_sein_base_e_issues.append(f"COR-sein-03: invalid stage {self.core_sein_stage}")
        return len(cor_sein_base_e_issues) == 0, cor_sein_base_e_issues


class CoreSearchIndexerBaseEntityProcessor:
    """Full-Text Search Indexer processor for BaseEntity within Core (COR)."""

    COR_BASE_ENTITY_LIMIT = 136
    COR_BASE_ENTITY_FACTOR = 1.02

    def __init__(self):
        self._cor_sein_base_e_registry: Dict[str, CoreSearchIndexerBaseEntityRecord] = {}
        self._cor_sein_base_e_audit: List[str] = []

    def upsert_base_entity_sein(self, rec_id: str, value: float, stage: str = "DEGRADED") -> CoreSearchIndexerBaseEntityRecord:
        """Create or update BaseEntity record with uptime_pct in search_indexer."""
        cor_sein_base_e_rec = CoreSearchIndexerBaseEntityRecord(
            base_entity_id=rec_id,
            core_sein_stage=stage,
            uptime_pct_sein=float(value),
        )
        self._cor_sein_base_e_registry[rec_id] = cor_sein_base_e_rec
        self._cor_sein_base_e_audit.append(f"COR:sein:BaseEntity:{rec_id}={value:.2f}")
        return cor_sein_base_e_rec

    def quantiles_base_entity_band(self, cor_sein_base_e_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BaseEntity uptime_pct."""
        if not cor_sein_base_e_values:
            return {"entity": "BaseEntity", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cor_sein_base_e_sorted = sorted(round(v * self.COR_BASE_ENTITY_FACTOR + 4.0, 4) for v in cor_sein_base_e_values)
        cor_sein_base_e_k = len(cor_sein_base_e_sorted) - 1
        cor_sein_base_e_p25 = cor_sein_base_e_sorted[int(0.25 * cor_sein_base_e_k)]
        cor_sein_base_e_p50 = cor_sein_base_e_sorted[int(0.50 * cor_sein_base_e_k)]
        cor_sein_base_e_p90 = cor_sein_base_e_sorted[int(0.90 * cor_sein_base_e_k)]
        return {
            "entity": "BaseEntity",
            "metric": "uptime_pct",
            "p25": cor_sein_base_e_p25,
            "p50": cor_sein_base_e_p50,
            "p90": cor_sein_base_e_p90,
        }

    def filter_base_entity_above_sein(self, min_uptime_pct: float = 8.0) -> List[CoreSearchIndexerBaseEntityRecord]:
        """Return BaseEntity records in search_indexer where uptime_pct_sein >= threshold."""
        return [r for r in self._cor_sein_base_e_registry.values() if r.uptime_pct_sein >= min_uptime_pct]

    def export_base_entity_snapshot_sein(self) -> str:
        """Serialize BaseEntity search_indexer registry state as JSON snapshot."""
        cor_sein_base_e_rows = [
            {
                "id": r.base_entity_id,
                "stage": r.core_sein_stage,
                "uptime_pct": r.uptime_pct_sein,
                "score": r.compute_base_entity_score_sein(),
            }
            for r in self._cor_sein_base_e_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "search_indexer", "entity": "BaseEntity", "rows": cor_sein_base_e_rows}, indent=2)

@dataclass
class CoreSearchIndexerMiddlewareHookRecord:
    """Full-Text Search Indexer record for MiddlewareHook in Core (COR)."""
    middleware_hook_id: str
    core_sein_stage: str = "DRAINING"
    error_rate_sein: float = 12.1
    cor_sein_middle_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "middleware_hook"])
    cor_sein_middle_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_middleware_hook_score_sein(self, weight: float = 1.19) -> float:
        """Evaluate sein weighted error_rate score for MiddlewareHook."""
        cor_sein_middle_raw = (self.error_rate_sein * weight) + 0.1
        cor_sein_middle_clamped = max(12.0, min(165.0, cor_sein_middle_raw))
        return round(cor_sein_middle_clamped, 4)

    def validate_middleware_hook_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MiddlewareHook search_indexer invariants and error_rate bounds [12.0, 165.0]."""
        cor_sein_middle_issues: List[str] = []
        if not self.middleware_hook_id:
            cor_sein_middle_issues.append("COR-sein-04: missing middleware_hook_id")
        if self.error_rate_sein < 12.0 or self.error_rate_sein > 165.0:
            cor_sein_middle_issues.append(f"COR-sein-04: error_rate={self.error_rate_sein} outside [12.0, 165.0]")
        if self.core_sein_stage not in COR_SEARCH_INDEXER_STATES:
            cor_sein_middle_issues.append(f"COR-sein-04: invalid stage {self.core_sein_stage}")
        return len(cor_sein_middle_issues) == 0, cor_sein_middle_issues


class CoreSearchIndexerMiddlewareHookProcessor:
    """Full-Text Search Indexer processor for MiddlewareHook within Core (COR)."""

    COR_MIDDLEWARE_HOOK_LIMIT = 165
    COR_MIDDLEWARE_HOOK_FACTOR = 1.19

    def __init__(self):
        self._cor_sein_middle_registry: Dict[str, CoreSearchIndexerMiddlewareHookRecord] = {}
        self._cor_sein_middle_audit: List[str] = []

    def upsert_middleware_hook_sein(self, rec_id: str, value: float, stage: str = "DRAINING") -> CoreSearchIndexerMiddlewareHookRecord:
        """Create or update MiddlewareHook record with error_rate in search_indexer."""
        cor_sein_middle_rec = CoreSearchIndexerMiddlewareHookRecord(
            middleware_hook_id=rec_id,
            core_sein_stage=stage,
            error_rate_sein=float(value),
        )
        self._cor_sein_middle_registry[rec_id] = cor_sein_middle_rec
        self._cor_sein_middle_audit.append(f"COR:sein:MiddlewareHook:{rec_id}={value:.2f}")
        return cor_sein_middle_rec

    def audit_middleware_hook_drift(self, cor_sein_middle_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MiddlewareHook threshold drift and integrity digest."""
        cor_sein_middle_breaches = [x for x in cor_sein_middle_obs if x < 12.0 or x > 165.0]
        cor_sein_middle_digest_src = f"COR:sein:MiddlewareHook:{len(cor_sein_middle_obs)}:{len(cor_sein_middle_breaches)}"
        cor_sein_middle_digest = hashlib.sha256(cor_sein_middle_digest_src.encode("utf-8")).hexdigest()[:16]
        cor_sein_middle_ratio = round(len(cor_sein_middle_breaches) / float(len(cor_sein_middle_obs)), 4) if cor_sein_middle_obs else 0.0
        return {
            "entity": "MiddlewareHook",
            "total": len(cor_sein_middle_obs),
            "breaches": len(cor_sein_middle_breaches),
            "breach_ratio": cor_sein_middle_ratio,
            "digest": cor_sein_middle_digest,
        }

    def filter_middleware_hook_above_sein(self, min_error_rate: float = 22.5) -> List[CoreSearchIndexerMiddlewareHookRecord]:
        """Return MiddlewareHook records in search_indexer where error_rate_sein >= threshold."""
        return [r for r in self._cor_sein_middle_registry.values() if r.error_rate_sein >= min_error_rate]

    def export_middleware_hook_snapshot_sein(self) -> str:
        """Serialize MiddlewareHook search_indexer registry state as JSON snapshot."""
        cor_sein_middle_rows = [
            {
                "id": r.middleware_hook_id,
                "stage": r.core_sein_stage,
                "error_rate": r.error_rate_sein,
                "score": r.compute_middleware_hook_score_sein(),
            }
            for r in self._cor_sein_middle_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "search_indexer", "entity": "MiddlewareHook", "rows": cor_sein_middle_rows}, indent=2)

@dataclass
class CoreSearchIndexerSecurityTokenRecord:
    """Full-Text Search Indexer record for SecurityToken in Core (COR)."""
    security_token_id: str
    core_sein_stage: str = "BOOTED"
    pool_util_sein: float = 23.9
    cor_sein_securi_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "security_token"])
    cor_sein_securi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_security_token_score_sein(self, weight: float = 1.36) -> float:
        """Evaluate sein weighted pool_util score for SecurityToken."""
        cor_sein_securi_raw = (self.pool_util_sein * weight) + 0.9
        cor_sein_securi_clamped = max(23.0, min(194.0, cor_sein_securi_raw))
        return round(cor_sein_securi_clamped, 4)

    def validate_security_token_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SecurityToken search_indexer invariants and pool_util bounds [23.0, 194.0]."""
        cor_sein_securi_issues: List[str] = []
        if not self.security_token_id:
            cor_sein_securi_issues.append("COR-sein-05: missing security_token_id")
        if self.pool_util_sein < 23.0 or self.pool_util_sein > 194.0:
            cor_sein_securi_issues.append(f"COR-sein-05: pool_util={self.pool_util_sein} outside [23.0, 194.0]")
        if self.core_sein_stage not in COR_SEARCH_INDEXER_STATES:
            cor_sein_securi_issues.append(f"COR-sein-05: invalid stage {self.core_sein_stage}")
        return len(cor_sein_securi_issues) == 0, cor_sein_securi_issues


class CoreSearchIndexerSecurityTokenProcessor:
    """Full-Text Search Indexer processor for SecurityToken within Core (COR)."""

    COR_SECURITY_TOKEN_LIMIT = 194
    COR_SECURITY_TOKEN_FACTOR = 1.36

    def __init__(self):
        self._cor_sein_securi_registry: Dict[str, CoreSearchIndexerSecurityTokenRecord] = {}
        self._cor_sein_securi_audit: List[str] = []

    def upsert_security_token_sein(self, rec_id: str, value: float, stage: str = "BOOTED") -> CoreSearchIndexerSecurityTokenRecord:
        """Create or update SecurityToken record with pool_util in search_indexer."""
        cor_sein_securi_rec = CoreSearchIndexerSecurityTokenRecord(
            security_token_id=rec_id,
            core_sein_stage=stage,
            pool_util_sein=float(value),
        )
        self._cor_sein_securi_registry[rec_id] = cor_sein_securi_rec
        self._cor_sein_securi_audit.append(f"COR:sein:SecurityToken:{rec_id}={value:.2f}")
        return cor_sein_securi_rec

    def entropy_security_token_buckets(self, cor_sein_securi_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SecurityToken."""
        if not cor_sein_securi_points:
            return {"entity": "SecurityToken", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        cor_sein_securi_lo, cor_sein_securi_hi = min(cor_sein_securi_points), max(cor_sein_securi_points)
        cor_sein_securi_span = (cor_sein_securi_hi - cor_sein_securi_lo) or 1.0
        cor_sein_securi_hist = [0] * bins
        for cor_sein_securi_p in cor_sein_securi_points:
            cor_sein_securi_bi = min(bins - 1, int(((cor_sein_securi_p - cor_sein_securi_lo) / cor_sein_securi_span) * bins))
            cor_sein_securi_hist[cor_sein_securi_bi] += 1
        cor_sein_securi_tot = float(len(cor_sein_securi_points))
        cor_sein_securi_ent = -sum((c / cor_sein_securi_tot) * math.log2(c / cor_sein_securi_tot) for c in cor_sein_securi_hist if c > 0)
        return {
            "entity": "SecurityToken",
            "bins": cor_sein_securi_hist,
            "entropy": round(cor_sein_securi_ent, 4),
        }

    def filter_security_token_above_sein(self, min_pool_util: float = 37.0) -> List[CoreSearchIndexerSecurityTokenRecord]:
        """Return SecurityToken records in search_indexer where pool_util_sein >= threshold."""
        return [r for r in self._cor_sein_securi_registry.values() if r.pool_util_sein >= min_pool_util]

    def export_security_token_snapshot_sein(self) -> str:
        """Serialize SecurityToken search_indexer registry state as JSON snapshot."""
        cor_sein_securi_rows = [
            {
                "id": r.security_token_id,
                "stage": r.core_sein_stage,
                "pool_util": r.pool_util_sein,
                "score": r.compute_security_token_score_sein(),
            }
            for r in self._cor_sein_securi_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "search_indexer", "entity": "SecurityToken", "rows": cor_sein_securi_rows}, indent=2)

@dataclass
class CoreSearchIndexerHealthProbeRecord:
    """Full-Text Search Indexer record for HealthProbe in Core (COR)."""
    health_probe_id: str
    core_sein_stage: str = "READY"
    latency_ms_sein: float = 10.7
    cor_sein_health_tags: List[str] = field(default_factory=lambda: ["COR", "sein", "health_probe"])
    cor_sein_health_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_health_probe_score_sein(self, weight: float = 1.53) -> float:
        """Evaluate sein weighted latency_ms score for HealthProbe."""
        cor_sein_health_raw = (self.latency_ms_sein * weight) + 1.7
        cor_sein_health_clamped = max(9.0, min(73.0, cor_sein_health_raw))
        return round(cor_sein_health_clamped, 4)

    def validate_health_probe_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify HealthProbe search_indexer invariants and latency_ms bounds [9.0, 73.0]."""
        cor_sein_health_issues: List[str] = []
        if not self.health_probe_id:
            cor_sein_health_issues.append("COR-sein-06: missing health_probe_id")
        if self.latency_ms_sein < 9.0 or self.latency_ms_sein > 73.0:
            cor_sein_health_issues.append(f"COR-sein-06: latency_ms={self.latency_ms_sein} outside [9.0, 73.0]")
        if self.core_sein_stage not in COR_SEARCH_INDEXER_STATES:
            cor_sein_health_issues.append(f"COR-sein-06: invalid stage {self.core_sein_stage}")
        return len(cor_sein_health_issues) == 0, cor_sein_health_issues


class CoreSearchIndexerHealthProbeProcessor:
    """Full-Text Search Indexer processor for HealthProbe within Core (COR)."""

    COR_HEALTH_PROBE_LIMIT = 73
    COR_HEALTH_PROBE_FACTOR = 1.53

    def __init__(self):
        self._cor_sein_health_registry: Dict[str, CoreSearchIndexerHealthProbeRecord] = {}
        self._cor_sein_health_audit: List[str] = []

    def upsert_health_probe_sein(self, rec_id: str, value: float, stage: str = "READY") -> CoreSearchIndexerHealthProbeRecord:
        """Create or update HealthProbe record with latency_ms in search_indexer."""
        cor_sein_health_rec = CoreSearchIndexerHealthProbeRecord(
            health_probe_id=rec_id,
            core_sein_stage=stage,
            latency_ms_sein=float(value),
        )
        self._cor_sein_health_registry[rec_id] = cor_sein_health_rec
        self._cor_sein_health_audit.append(f"COR:sein:HealthProbe:{rec_id}={value:.2f}")
        return cor_sein_health_rec

    def evaluate_health_probe_cohort(self, cor_sein_health_samples: List[float]) -> Dict[str, Any]:
        """Compute HealthProbe cohort dispersion and z-score outlier count."""
        if not cor_sein_health_samples:
            return {"entity": "HealthProbe", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        cor_sein_health_scaled = [round((v * self.COR_HEALTH_PROBE_FACTOR) + 1.7, 4) for v in cor_sein_health_samples]
        cor_sein_health_n = len(cor_sein_health_scaled)
        cor_sein_health_mean = sum(cor_sein_health_scaled) / float(cor_sein_health_n)
        cor_sein_health_var = sum((x - cor_sein_health_mean) ** 2 for x in cor_sein_health_scaled) / float(cor_sein_health_n)
        cor_sein_health_std = math.sqrt(cor_sein_health_var) or 1e-6
        cor_sein_health_outliers = sum(1 for x in cor_sein_health_scaled if abs(x - cor_sein_health_mean) > 2.0 * cor_sein_health_std)
        return {
            "entity": "HealthProbe",
            "metric": "latency_ms",
            "count": cor_sein_health_n,
            "mean": round(cor_sein_health_mean, 4),
            "std_dev": round(cor_sein_health_std, 4),
            "outliers": cor_sein_health_outliers,
        }

    def filter_health_probe_above_sein(self, min_latency_ms: float = 26.5) -> List[CoreSearchIndexerHealthProbeRecord]:
        """Return HealthProbe records in search_indexer where latency_ms_sein >= threshold."""
        return [r for r in self._cor_sein_health_registry.values() if r.latency_ms_sein >= min_latency_ms]

    def export_health_probe_snapshot_sein(self) -> str:
        """Serialize HealthProbe search_indexer registry state as JSON snapshot."""
        cor_sein_health_rows = [
            {
                "id": r.health_probe_id,
                "stage": r.core_sein_stage,
                "latency_ms": r.latency_ms_sein,
                "score": r.compute_health_probe_score_sein(),
            }
            for r in self._cor_sein_health_registry.values()
        ]
        return json.dumps({"domain": "core", "module": "search_indexer", "entity": "HealthProbe", "rows": cor_sein_health_rows}, indent=2)
