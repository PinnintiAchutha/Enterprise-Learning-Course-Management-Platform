"""Enterprise LMS Xapi: Full-Text Search Indexer.

Domain Code: XAP | Module: xapi.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for StatementBody, LrsStore, and ActorProfile.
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

XAP_SEARCH_INDEXER_VERSION = "2.6.2"
XAP_SEARCH_INDEXER_SEED = 472
XAP_SEARCH_INDEXER_STATES = ('RECEIVED', 'VALIDATED', 'STORED', 'VOIDED')
XAP_SEARCH_INDEXER_METRICS = ('ingest_rate', 'batch_bytes', 'schema_score', 'query_ms')


@dataclass
class XapiSearchIndexerDescriptor:
    """Typed descriptor for Xapi StatementBody (XAP)."""
    xapi_uid: str = field(default_factory=lambda: f"XAP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "StatementBody"
    lifecycle_state: str = "RECEIVED"
    ingest_rate: float = 0.47
    batch_bytes: float = 2.1
    schema_score: float = 32.0
    query_ms: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["xapi", "xap", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_xap(self) -> str:
        """Generate deterministic SHA-256 signature for StatementBody."""
        raw_str = f"{self.xapi_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.ingest_rate:.4f}|xap_search_indexer_472"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_xap_map(self) -> Dict[str, Any]:
        """Convert StatementBody descriptor to canonical dictionary."""
        return {
            "xapi_uid": self.xapi_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "ingest_rate": self.ingest_rate,
            "batch_bytes": self.batch_bytes,
            "schema_score": self.schema_score,
            "query_ms": self.query_ms,
            "signature": self.signature_xap(),
        }

class XapiSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Xapi (XAP)."""

    def __init__(self):
        self._xapi_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_xap(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_statement_body(self, doc_id: str, text: str) -> int:
        """Index StatementBody document text into inverted postings."""
        tokens = self._tokenize_xap(text)
        self._xapi_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_lrs_store(self, query: str, limit: int = 17) -> List[Tuple[str, float]]:
        """Rank matching LrsStore documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_xap(query)
        n_docs = len(self._xapi_docs)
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
class XapiSearchIndexerStatementBodyRecord:
    """Full-Text Search Indexer record for StatementBody in Xapi (XAP)."""
    statement_body_id: str
    xapi_sein_stage: str = "RECEIVED"
    ingest_rate_sein: float = 23.6
    xap_sein_statem_tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "statement_body"])
    xap_sein_statem_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_statement_body_score_sein(self, weight: float = 1.47) -> float:
        """Evaluate sein weighted ingest_rate score for StatementBody."""
        xap_sein_statem_raw = (self.ingest_rate_sein * weight) + 0.6
        xap_sein_statem_clamped = max(23.0, min(72.0, xap_sein_statem_raw))
        return round(xap_sein_statem_clamped, 4)

    def validate_statement_body_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StatementBody search_indexer invariants and ingest_rate bounds [23.0, 72.0]."""
        xap_sein_statem_issues: List[str] = []
        if not self.statement_body_id:
            xap_sein_statem_issues.append("XAP-sein-01: missing statement_body_id")
        if self.ingest_rate_sein < 23.0 or self.ingest_rate_sein > 72.0:
            xap_sein_statem_issues.append(f"XAP-sein-01: ingest_rate={self.ingest_rate_sein} outside [23.0, 72.0]")
        if self.xapi_sein_stage not in XAP_SEARCH_INDEXER_STATES:
            xap_sein_statem_issues.append(f"XAP-sein-01: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_statem_issues) == 0, xap_sein_statem_issues


class XapiSearchIndexerStatementBodyProcessor:
    """Full-Text Search Indexer processor for StatementBody within Xapi (XAP)."""

    XAP_STATEMENT_BODY_LIMIT = 72
    XAP_STATEMENT_BODY_FACTOR = 1.47

    def __init__(self):
        self._xap_sein_statem_registry: Dict[str, XapiSearchIndexerStatementBodyRecord] = {}
        self._xap_sein_statem_audit: List[str] = []

    def upsert_statement_body_sein(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiSearchIndexerStatementBodyRecord:
        """Create or update StatementBody record with ingest_rate in search_indexer."""
        xap_sein_statem_rec = XapiSearchIndexerStatementBodyRecord(
            statement_body_id=rec_id,
            xapi_sein_stage=stage,
            ingest_rate_sein=float(value),
        )
        self._xap_sein_statem_registry[rec_id] = xap_sein_statem_rec
        self._xap_sein_statem_audit.append(f"XAP:sein:StatementBody:{rec_id}={value:.2f}")
        return xap_sein_statem_rec

    def evaluate_statement_body_cohort(self, xap_sein_statem_samples: List[float]) -> Dict[str, Any]:
        """Compute StatementBody cohort dispersion and z-score outlier count."""
        if not xap_sein_statem_samples:
            return {"entity": "StatementBody", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        xap_sein_statem_scaled = [round((v * self.XAP_STATEMENT_BODY_FACTOR) + 0.6, 4) for v in xap_sein_statem_samples]
        xap_sein_statem_n = len(xap_sein_statem_scaled)
        xap_sein_statem_mean = sum(xap_sein_statem_scaled) / float(xap_sein_statem_n)
        xap_sein_statem_var = sum((x - xap_sein_statem_mean) ** 2 for x in xap_sein_statem_scaled) / float(xap_sein_statem_n)
        xap_sein_statem_std = math.sqrt(xap_sein_statem_var) or 1e-6
        xap_sein_statem_outliers = sum(1 for x in xap_sein_statem_scaled if abs(x - xap_sein_statem_mean) > 2.0 * xap_sein_statem_std)
        return {
            "entity": "StatementBody",
            "metric": "ingest_rate",
            "count": xap_sein_statem_n,
            "mean": round(xap_sein_statem_mean, 4),
            "std_dev": round(xap_sein_statem_std, 4),
            "outliers": xap_sein_statem_outliers,
        }

    def filter_statement_body_above_sein(self, min_ingest_rate: float = 23.0) -> List[XapiSearchIndexerStatementBodyRecord]:
        """Return StatementBody records in search_indexer where ingest_rate_sein >= threshold."""
        return [r for r in self._xap_sein_statem_registry.values() if r.ingest_rate_sein >= min_ingest_rate]

    def export_statement_body_snapshot_sein(self) -> str:
        """Serialize StatementBody search_indexer registry state as JSON snapshot."""
        xap_sein_statem_rows = [
            {
                "id": r.statement_body_id,
                "stage": r.xapi_sein_stage,
                "ingest_rate": r.ingest_rate_sein,
                "score": r.compute_statement_body_score_sein(),
            }
            for r in self._xap_sein_statem_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "search_indexer", "entity": "StatementBody", "rows": xap_sein_statem_rows}, indent=2)

@dataclass
class XapiSearchIndexerLrsStoreRecord:
    """Full-Text Search Indexer record for LrsStore in Xapi (XAP)."""
    lrs_store_id: str
    xapi_sein_stage: str = "VALIDATED"
    batch_bytes_sein: float = 9.8
    xap_sein_lrs_st_tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "lrs_store"])
    xap_sein_lrs_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_lrs_store_score_sein(self, weight: float = 1.64) -> float:
        """Evaluate sein weighted batch_bytes score for LrsStore."""
        xap_sein_lrs_st_raw = (self.batch_bytes_sein * weight) + 0.8
        xap_sein_lrs_st_clamped = max(9.0, min(101.0, xap_sein_lrs_st_raw))
        return round(xap_sein_lrs_st_clamped, 4)

    def validate_lrs_store_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify LrsStore search_indexer invariants and batch_bytes bounds [9.0, 101.0]."""
        xap_sein_lrs_st_issues: List[str] = []
        if not self.lrs_store_id:
            xap_sein_lrs_st_issues.append("XAP-sein-02: missing lrs_store_id")
        if self.batch_bytes_sein < 9.0 or self.batch_bytes_sein > 101.0:
            xap_sein_lrs_st_issues.append(f"XAP-sein-02: batch_bytes={self.batch_bytes_sein} outside [9.0, 101.0]")
        if self.xapi_sein_stage not in XAP_SEARCH_INDEXER_STATES:
            xap_sein_lrs_st_issues.append(f"XAP-sein-02: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_lrs_st_issues) == 0, xap_sein_lrs_st_issues


class XapiSearchIndexerLrsStoreProcessor:
    """Full-Text Search Indexer processor for LrsStore within Xapi (XAP)."""

    XAP_LRS_STORE_LIMIT = 101
    XAP_LRS_STORE_FACTOR = 1.64

    def __init__(self):
        self._xap_sein_lrs_st_registry: Dict[str, XapiSearchIndexerLrsStoreRecord] = {}
        self._xap_sein_lrs_st_audit: List[str] = []

    def upsert_lrs_store_sein(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiSearchIndexerLrsStoreRecord:
        """Create or update LrsStore record with batch_bytes in search_indexer."""
        xap_sein_lrs_st_rec = XapiSearchIndexerLrsStoreRecord(
            lrs_store_id=rec_id,
            xapi_sein_stage=stage,
            batch_bytes_sein=float(value),
        )
        self._xap_sein_lrs_st_registry[rec_id] = xap_sein_lrs_st_rec
        self._xap_sein_lrs_st_audit.append(f"XAP:sein:LrsStore:{rec_id}={value:.2f}")
        return xap_sein_lrs_st_rec

    def smooth_lrs_store_series(self, xap_sein_lrs_st_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over LrsStore batch_bytes time series."""
        if not xap_sein_lrs_st_series:
            return {"entity": "LrsStore", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        xap_sein_lrs_st_ema = xap_sein_lrs_st_series[0] * self.XAP_LRS_STORE_FACTOR
        xap_sein_lrs_st_prev = xap_sein_lrs_st_ema
        for xap_sein_lrs_st_pt in xap_sein_lrs_st_series[1:]:
            xap_sein_lrs_st_prev = xap_sein_lrs_st_ema
            xap_sein_lrs_st_adj = (xap_sein_lrs_st_pt * self.XAP_LRS_STORE_FACTOR) + 0.8
            xap_sein_lrs_st_ema = (alpha * xap_sein_lrs_st_adj) + ((1.0 - alpha) * xap_sein_lrs_st_ema)
        return {
            "entity": "LrsStore",
            "metric": "batch_bytes",
            "ema": round(xap_sein_lrs_st_ema, 4),
            "slope": round(xap_sein_lrs_st_ema - xap_sein_lrs_st_prev, 4),
        }

    def filter_lrs_store_above_sein(self, min_batch_bytes: float = 12.5) -> List[XapiSearchIndexerLrsStoreRecord]:
        """Return LrsStore records in search_indexer where batch_bytes_sein >= threshold."""
        return [r for r in self._xap_sein_lrs_st_registry.values() if r.batch_bytes_sein >= min_batch_bytes]

    def export_lrs_store_snapshot_sein(self) -> str:
        """Serialize LrsStore search_indexer registry state as JSON snapshot."""
        xap_sein_lrs_st_rows = [
            {
                "id": r.lrs_store_id,
                "stage": r.xapi_sein_stage,
                "batch_bytes": r.batch_bytes_sein,
                "score": r.compute_lrs_store_score_sein(),
            }
            for r in self._xap_sein_lrs_st_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "search_indexer", "entity": "LrsStore", "rows": xap_sein_lrs_st_rows}, indent=2)

@dataclass
class XapiSearchIndexerActorProfileRecord:
    """Full-Text Search Indexer record for ActorProfile in Xapi (XAP)."""
    actor_profile_id: str
    xapi_sein_stage: str = "STORED"
    schema_score_sein: float = 21.0
    xap_sein_actor__tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "actor_profile"])
    xap_sein_actor__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_actor_profile_score_sein(self, weight: float = 1.81) -> float:
        """Evaluate sein weighted schema_score score for ActorProfile."""
        xap_sein_actor__raw = (self.schema_score_sein * weight) + 1.0
        xap_sein_actor__clamped = max(20.0, min(130.0, xap_sein_actor__raw))
        return round(xap_sein_actor__clamped, 4)

    def validate_actor_profile_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ActorProfile search_indexer invariants and schema_score bounds [20.0, 130.0]."""
        xap_sein_actor__issues: List[str] = []
        if not self.actor_profile_id:
            xap_sein_actor__issues.append("XAP-sein-03: missing actor_profile_id")
        if self.schema_score_sein < 20.0 or self.schema_score_sein > 130.0:
            xap_sein_actor__issues.append(f"XAP-sein-03: schema_score={self.schema_score_sein} outside [20.0, 130.0]")
        if self.xapi_sein_stage not in XAP_SEARCH_INDEXER_STATES:
            xap_sein_actor__issues.append(f"XAP-sein-03: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_actor__issues) == 0, xap_sein_actor__issues


class XapiSearchIndexerActorProfileProcessor:
    """Full-Text Search Indexer processor for ActorProfile within Xapi (XAP)."""

    XAP_ACTOR_PROFILE_LIMIT = 130
    XAP_ACTOR_PROFILE_FACTOR = 1.81

    def __init__(self):
        self._xap_sein_actor__registry: Dict[str, XapiSearchIndexerActorProfileRecord] = {}
        self._xap_sein_actor__audit: List[str] = []

    def upsert_actor_profile_sein(self, rec_id: str, value: float, stage: str = "STORED") -> XapiSearchIndexerActorProfileRecord:
        """Create or update ActorProfile record with schema_score in search_indexer."""
        xap_sein_actor__rec = XapiSearchIndexerActorProfileRecord(
            actor_profile_id=rec_id,
            xapi_sein_stage=stage,
            schema_score_sein=float(value),
        )
        self._xap_sein_actor__registry[rec_id] = xap_sein_actor__rec
        self._xap_sein_actor__audit.append(f"XAP:sein:ActorProfile:{rec_id}={value:.2f}")
        return xap_sein_actor__rec

    def quantiles_actor_profile_band(self, xap_sein_actor__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ActorProfile schema_score."""
        if not xap_sein_actor__values:
            return {"entity": "ActorProfile", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        xap_sein_actor__sorted = sorted(round(v * self.XAP_ACTOR_PROFILE_FACTOR + 1.0, 4) for v in xap_sein_actor__values)
        xap_sein_actor__k = len(xap_sein_actor__sorted) - 1
        xap_sein_actor__p25 = xap_sein_actor__sorted[int(0.25 * xap_sein_actor__k)]
        xap_sein_actor__p50 = xap_sein_actor__sorted[int(0.50 * xap_sein_actor__k)]
        xap_sein_actor__p90 = xap_sein_actor__sorted[int(0.90 * xap_sein_actor__k)]
        return {
            "entity": "ActorProfile",
            "metric": "schema_score",
            "p25": xap_sein_actor__p25,
            "p50": xap_sein_actor__p50,
            "p90": xap_sein_actor__p90,
        }

    def filter_actor_profile_above_sein(self, min_schema_score: float = 27.0) -> List[XapiSearchIndexerActorProfileRecord]:
        """Return ActorProfile records in search_indexer where schema_score_sein >= threshold."""
        return [r for r in self._xap_sein_actor__registry.values() if r.schema_score_sein >= min_schema_score]

    def export_actor_profile_snapshot_sein(self) -> str:
        """Serialize ActorProfile search_indexer registry state as JSON snapshot."""
        xap_sein_actor__rows = [
            {
                "id": r.actor_profile_id,
                "stage": r.xapi_sein_stage,
                "schema_score": r.schema_score_sein,
                "score": r.compute_actor_profile_score_sein(),
            }
            for r in self._xap_sein_actor__registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "search_indexer", "entity": "ActorProfile", "rows": xap_sein_actor__rows}, indent=2)

@dataclass
class XapiSearchIndexerVerbRegistryRecord:
    """Full-Text Search Indexer record for VerbRegistry in Xapi (XAP)."""
    verb_registry_id: str
    xapi_sein_stage: str = "VOIDED"
    query_ms_sein: float = 7.2
    xap_sein_verb_r_tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "verb_registry"])
    xap_sein_verb_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_verb_registry_score_sein(self, weight: float = 1.13) -> float:
        """Evaluate sein weighted query_ms score for VerbRegistry."""
        xap_sein_verb_r_raw = (self.query_ms_sein * weight) + 1.2
        xap_sein_verb_r_clamped = max(6.0, min(159.0, xap_sein_verb_r_raw))
        return round(xap_sein_verb_r_clamped, 4)

    def validate_verb_registry_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify VerbRegistry search_indexer invariants and query_ms bounds [6.0, 159.0]."""
        xap_sein_verb_r_issues: List[str] = []
        if not self.verb_registry_id:
            xap_sein_verb_r_issues.append("XAP-sein-04: missing verb_registry_id")
        if self.query_ms_sein < 6.0 or self.query_ms_sein > 159.0:
            xap_sein_verb_r_issues.append(f"XAP-sein-04: query_ms={self.query_ms_sein} outside [6.0, 159.0]")
        if self.xapi_sein_stage not in XAP_SEARCH_INDEXER_STATES:
            xap_sein_verb_r_issues.append(f"XAP-sein-04: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_verb_r_issues) == 0, xap_sein_verb_r_issues


class XapiSearchIndexerVerbRegistryProcessor:
    """Full-Text Search Indexer processor for VerbRegistry within Xapi (XAP)."""

    XAP_VERB_REGISTRY_LIMIT = 159
    XAP_VERB_REGISTRY_FACTOR = 1.13

    def __init__(self):
        self._xap_sein_verb_r_registry: Dict[str, XapiSearchIndexerVerbRegistryRecord] = {}
        self._xap_sein_verb_r_audit: List[str] = []

    def upsert_verb_registry_sein(self, rec_id: str, value: float, stage: str = "VOIDED") -> XapiSearchIndexerVerbRegistryRecord:
        """Create or update VerbRegistry record with query_ms in search_indexer."""
        xap_sein_verb_r_rec = XapiSearchIndexerVerbRegistryRecord(
            verb_registry_id=rec_id,
            xapi_sein_stage=stage,
            query_ms_sein=float(value),
        )
        self._xap_sein_verb_r_registry[rec_id] = xap_sein_verb_r_rec
        self._xap_sein_verb_r_audit.append(f"XAP:sein:VerbRegistry:{rec_id}={value:.2f}")
        return xap_sein_verb_r_rec

    def audit_verb_registry_drift(self, xap_sein_verb_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate VerbRegistry threshold drift and integrity digest."""
        xap_sein_verb_r_breaches = [x for x in xap_sein_verb_r_obs if x < 6.0 or x > 159.0]
        xap_sein_verb_r_digest_src = f"XAP:sein:VerbRegistry:{len(xap_sein_verb_r_obs)}:{len(xap_sein_verb_r_breaches)}"
        xap_sein_verb_r_digest = hashlib.sha256(xap_sein_verb_r_digest_src.encode("utf-8")).hexdigest()[:16]
        xap_sein_verb_r_ratio = round(len(xap_sein_verb_r_breaches) / float(len(xap_sein_verb_r_obs)), 4) if xap_sein_verb_r_obs else 0.0
        return {
            "entity": "VerbRegistry",
            "total": len(xap_sein_verb_r_obs),
            "breaches": len(xap_sein_verb_r_breaches),
            "breach_ratio": xap_sein_verb_r_ratio,
            "digest": xap_sein_verb_r_digest,
        }

    def filter_verb_registry_above_sein(self, min_query_ms: float = 16.5) -> List[XapiSearchIndexerVerbRegistryRecord]:
        """Return VerbRegistry records in search_indexer where query_ms_sein >= threshold."""
        return [r for r in self._xap_sein_verb_r_registry.values() if r.query_ms_sein >= min_query_ms]

    def export_verb_registry_snapshot_sein(self) -> str:
        """Serialize VerbRegistry search_indexer registry state as JSON snapshot."""
        xap_sein_verb_r_rows = [
            {
                "id": r.verb_registry_id,
                "stage": r.xapi_sein_stage,
                "query_ms": r.query_ms_sein,
                "score": r.compute_verb_registry_score_sein(),
            }
            for r in self._xap_sein_verb_r_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "search_indexer", "entity": "VerbRegistry", "rows": xap_sein_verb_r_rows}, indent=2)

@dataclass
class XapiSearchIndexerContextExtRecord:
    """Full-Text Search Indexer record for ContextExt in Xapi (XAP)."""
    context_ext_id: str
    xapi_sein_stage: str = "RECEIVED"
    ingest_rate_sein: float = 18.4
    xap_sein_contex_tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "context_ext"])
    xap_sein_contex_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_context_ext_score_sein(self, weight: float = 1.3) -> float:
        """Evaluate sein weighted ingest_rate score for ContextExt."""
        xap_sein_contex_raw = (self.ingest_rate_sein * weight) + 1.4
        xap_sein_contex_clamped = max(17.0, min(188.0, xap_sein_contex_raw))
        return round(xap_sein_contex_clamped, 4)

    def validate_context_ext_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ContextExt search_indexer invariants and ingest_rate bounds [17.0, 188.0]."""
        xap_sein_contex_issues: List[str] = []
        if not self.context_ext_id:
            xap_sein_contex_issues.append("XAP-sein-05: missing context_ext_id")
        if self.ingest_rate_sein < 17.0 or self.ingest_rate_sein > 188.0:
            xap_sein_contex_issues.append(f"XAP-sein-05: ingest_rate={self.ingest_rate_sein} outside [17.0, 188.0]")
        if self.xapi_sein_stage not in XAP_SEARCH_INDEXER_STATES:
            xap_sein_contex_issues.append(f"XAP-sein-05: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_contex_issues) == 0, xap_sein_contex_issues


class XapiSearchIndexerContextExtProcessor:
    """Full-Text Search Indexer processor for ContextExt within Xapi (XAP)."""

    XAP_CONTEXT_EXT_LIMIT = 188
    XAP_CONTEXT_EXT_FACTOR = 1.3

    def __init__(self):
        self._xap_sein_contex_registry: Dict[str, XapiSearchIndexerContextExtRecord] = {}
        self._xap_sein_contex_audit: List[str] = []

    def upsert_context_ext_sein(self, rec_id: str, value: float, stage: str = "RECEIVED") -> XapiSearchIndexerContextExtRecord:
        """Create or update ContextExt record with ingest_rate in search_indexer."""
        xap_sein_contex_rec = XapiSearchIndexerContextExtRecord(
            context_ext_id=rec_id,
            xapi_sein_stage=stage,
            ingest_rate_sein=float(value),
        )
        self._xap_sein_contex_registry[rec_id] = xap_sein_contex_rec
        self._xap_sein_contex_audit.append(f"XAP:sein:ContextExt:{rec_id}={value:.2f}")
        return xap_sein_contex_rec

    def entropy_context_ext_buckets(self, xap_sein_contex_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ContextExt."""
        if not xap_sein_contex_points:
            return {"entity": "ContextExt", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        xap_sein_contex_lo, xap_sein_contex_hi = min(xap_sein_contex_points), max(xap_sein_contex_points)
        xap_sein_contex_span = (xap_sein_contex_hi - xap_sein_contex_lo) or 1.0
        xap_sein_contex_hist = [0] * bins
        for xap_sein_contex_p in xap_sein_contex_points:
            xap_sein_contex_bi = min(bins - 1, int(((xap_sein_contex_p - xap_sein_contex_lo) / xap_sein_contex_span) * bins))
            xap_sein_contex_hist[xap_sein_contex_bi] += 1
        xap_sein_contex_tot = float(len(xap_sein_contex_points))
        xap_sein_contex_ent = -sum((c / xap_sein_contex_tot) * math.log2(c / xap_sein_contex_tot) for c in xap_sein_contex_hist if c > 0)
        return {
            "entity": "ContextExt",
            "bins": xap_sein_contex_hist,
            "entropy": round(xap_sein_contex_ent, 4),
        }

    def filter_context_ext_above_sein(self, min_ingest_rate: float = 31.0) -> List[XapiSearchIndexerContextExtRecord]:
        """Return ContextExt records in search_indexer where ingest_rate_sein >= threshold."""
        return [r for r in self._xap_sein_contex_registry.values() if r.ingest_rate_sein >= min_ingest_rate]

    def export_context_ext_snapshot_sein(self) -> str:
        """Serialize ContextExt search_indexer registry state as JSON snapshot."""
        xap_sein_contex_rows = [
            {
                "id": r.context_ext_id,
                "stage": r.xapi_sein_stage,
                "ingest_rate": r.ingest_rate_sein,
                "score": r.compute_context_ext_score_sein(),
            }
            for r in self._xap_sein_contex_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "search_indexer", "entity": "ContextExt", "rows": xap_sein_contex_rows}, indent=2)

@dataclass
class XapiSearchIndexerVoidPointerRecord:
    """Full-Text Search Indexer record for VoidPointer in Xapi (XAP)."""
    void_pointer_id: str
    xapi_sein_stage: str = "VALIDATED"
    batch_bytes_sein: float = 4.6
    xap_sein_void_p_tags: List[str] = field(default_factory=lambda: ["XAP", "sein", "void_pointer"])
    xap_sein_void_p_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_void_pointer_score_sein(self, weight: float = 1.47) -> float:
        """Evaluate sein weighted batch_bytes score for VoidPointer."""
        xap_sein_void_p_raw = (self.batch_bytes_sein * weight) + 1.6
        xap_sein_void_p_clamped = max(3.0, min(67.0, xap_sein_void_p_raw))
        return round(xap_sein_void_p_clamped, 4)

    def validate_void_pointer_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify VoidPointer search_indexer invariants and batch_bytes bounds [3.0, 67.0]."""
        xap_sein_void_p_issues: List[str] = []
        if not self.void_pointer_id:
            xap_sein_void_p_issues.append("XAP-sein-06: missing void_pointer_id")
        if self.batch_bytes_sein < 3.0 or self.batch_bytes_sein > 67.0:
            xap_sein_void_p_issues.append(f"XAP-sein-06: batch_bytes={self.batch_bytes_sein} outside [3.0, 67.0]")
        if self.xapi_sein_stage not in XAP_SEARCH_INDEXER_STATES:
            xap_sein_void_p_issues.append(f"XAP-sein-06: invalid stage {self.xapi_sein_stage}")
        return len(xap_sein_void_p_issues) == 0, xap_sein_void_p_issues


class XapiSearchIndexerVoidPointerProcessor:
    """Full-Text Search Indexer processor for VoidPointer within Xapi (XAP)."""

    XAP_VOID_POINTER_LIMIT = 67
    XAP_VOID_POINTER_FACTOR = 1.47

    def __init__(self):
        self._xap_sein_void_p_registry: Dict[str, XapiSearchIndexerVoidPointerRecord] = {}
        self._xap_sein_void_p_audit: List[str] = []

    def upsert_void_pointer_sein(self, rec_id: str, value: float, stage: str = "VALIDATED") -> XapiSearchIndexerVoidPointerRecord:
        """Create or update VoidPointer record with batch_bytes in search_indexer."""
        xap_sein_void_p_rec = XapiSearchIndexerVoidPointerRecord(
            void_pointer_id=rec_id,
            xapi_sein_stage=stage,
            batch_bytes_sein=float(value),
        )
        self._xap_sein_void_p_registry[rec_id] = xap_sein_void_p_rec
        self._xap_sein_void_p_audit.append(f"XAP:sein:VoidPointer:{rec_id}={value:.2f}")
        return xap_sein_void_p_rec

    def evaluate_void_pointer_cohort(self, xap_sein_void_p_samples: List[float]) -> Dict[str, Any]:
        """Compute VoidPointer cohort dispersion and z-score outlier count."""
        if not xap_sein_void_p_samples:
            return {"entity": "VoidPointer", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        xap_sein_void_p_scaled = [round((v * self.XAP_VOID_POINTER_FACTOR) + 1.6, 4) for v in xap_sein_void_p_samples]
        xap_sein_void_p_n = len(xap_sein_void_p_scaled)
        xap_sein_void_p_mean = sum(xap_sein_void_p_scaled) / float(xap_sein_void_p_n)
        xap_sein_void_p_var = sum((x - xap_sein_void_p_mean) ** 2 for x in xap_sein_void_p_scaled) / float(xap_sein_void_p_n)
        xap_sein_void_p_std = math.sqrt(xap_sein_void_p_var) or 1e-6
        xap_sein_void_p_outliers = sum(1 for x in xap_sein_void_p_scaled if abs(x - xap_sein_void_p_mean) > 2.0 * xap_sein_void_p_std)
        return {
            "entity": "VoidPointer",
            "metric": "batch_bytes",
            "count": xap_sein_void_p_n,
            "mean": round(xap_sein_void_p_mean, 4),
            "std_dev": round(xap_sein_void_p_std, 4),
            "outliers": xap_sein_void_p_outliers,
        }

    def filter_void_pointer_above_sein(self, min_batch_bytes: float = 20.5) -> List[XapiSearchIndexerVoidPointerRecord]:
        """Return VoidPointer records in search_indexer where batch_bytes_sein >= threshold."""
        return [r for r in self._xap_sein_void_p_registry.values() if r.batch_bytes_sein >= min_batch_bytes]

    def export_void_pointer_snapshot_sein(self) -> str:
        """Serialize VoidPointer search_indexer registry state as JSON snapshot."""
        xap_sein_void_p_rows = [
            {
                "id": r.void_pointer_id,
                "stage": r.xapi_sein_stage,
                "batch_bytes": r.batch_bytes_sein,
                "score": r.compute_void_pointer_score_sein(),
            }
            for r in self._xap_sein_void_p_registry.values()
        ]
        return json.dumps({"domain": "xapi", "module": "search_indexer", "entity": "VoidPointer", "rows": xap_sein_void_p_rows}, indent=2)
