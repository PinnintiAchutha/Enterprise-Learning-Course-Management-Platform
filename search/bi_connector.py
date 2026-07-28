"""Enterprise LMS Search: Business Intelligence Data Connector.

Domain Code: SRC | Module: search.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_BI_CONNECTOR_VERSION = "2.6.9"
SRC_BI_CONNECTOR_SEED = 439
SRC_BI_CONNECTOR_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_BI_CONNECTOR_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchBiConnectorDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.64
    edit_dist: float = 1.95
    query_ms: float = 89.0
    recall_pct: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["search", "src", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_bi_connector_439"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_src_map(self) -> Dict[str, Any]:
        """Convert InvertedPosting descriptor to canonical dictionary."""
        return {
            "search_uid": self.search_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "bm25_score": self.bm25_score,
            "edit_dist": self.edit_dist,
            "query_ms": self.query_ms,
            "recall_pct": self.recall_pct,
            "signature": self.signature_src(),
        }

class SearchBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Search (SRC)."""

    def __init__(self, capacity: int = 139):
        self.capacity = capacity
        self._search_bi_connector_items: Dict[str, SearchBiConnectorDescriptor] = {}
        self._search_bi_connector_events: List[str] = []

    def register_inverted_posting_src(self, item: SearchBiConnectorDescriptor) -> SearchBiConnectorDescriptor:
        """Register InvertedPosting descriptor inside Search bi_connector."""
        uid = item.search_uid
        self._search_bi_connector_items[uid] = item
        self._search_bi_connector_events.append(f"SRC:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_tf_idf_vector_src(self) -> Dict[str, Any]:
        """Summarize bm25_score and edit_dist across registered TfIdfVector records."""
        items = list(self._search_bi_connector_items.values())
        if not items:
            return {"domain": "search", "archetype": "bi_connector", "count": 0, "bm25_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "bm25_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "edit_dist", 0.0) for it in items) / len(items)
        return {
            "domain": "search",
            "archetype": "bi_connector",
            "count": len(items),
            "bm25_score_avg": round(avg_m0, 4),
            "edit_dist_avg": round(avg_m1, 4),
        }

@dataclass
class SearchBiConnectorInvertedPostingRecord:
    """Business Intelligence Data Connector record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_bico_stage: str = "TOKENIZED"
    bm25_score_bico: float = 15.1
    src_bico_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "bico", "inverted_posting"])
    src_bico_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_bico(self, weight: float = 1.14) -> float:
        """Evaluate bico weighted bm25_score score for InvertedPosting."""
        src_bico_invert_raw = (self.bm25_score_bico * weight) + 0.1
        src_bico_invert_clamped = max(15.0, min(189.0, src_bico_invert_raw))
        return round(src_bico_invert_clamped, 4)

    def validate_inverted_posting_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting bi_connector invariants and bm25_score bounds [15.0, 189.0]."""
        src_bico_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_bico_invert_issues.append("SRC-bico-01: missing inverted_posting_id")
        if self.bm25_score_bico < 15.0 or self.bm25_score_bico > 189.0:
            src_bico_invert_issues.append(f"SRC-bico-01: bm25_score={self.bm25_score_bico} outside [15.0, 189.0]")
        if self.search_bico_stage not in SRC_BI_CONNECTOR_STATES:
            src_bico_invert_issues.append(f"SRC-bico-01: invalid stage {self.search_bico_stage}")
        return len(src_bico_invert_issues) == 0, src_bico_invert_issues


class SearchBiConnectorInvertedPostingProcessor:
    """Business Intelligence Data Connector processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 189
    SRC_INVERTED_POSTING_FACTOR = 1.14

    def __init__(self):
        self._src_bico_invert_registry: Dict[str, SearchBiConnectorInvertedPostingRecord] = {}
        self._src_bico_invert_audit: List[str] = []

    def upsert_inverted_posting_bico(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchBiConnectorInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in bi_connector."""
        src_bico_invert_rec = SearchBiConnectorInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_bico_stage=stage,
            bm25_score_bico=float(value),
        )
        self._src_bico_invert_registry[rec_id] = src_bico_invert_rec
        self._src_bico_invert_audit.append(f"SRC:bico:InvertedPosting:{rec_id}={value:.2f}")
        return src_bico_invert_rec

    def audit_inverted_posting_drift(self, src_bico_invert_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InvertedPosting threshold drift and integrity digest."""
        src_bico_invert_breaches = [x for x in src_bico_invert_obs if x < 15.0 or x > 189.0]
        src_bico_invert_digest_src = f"SRC:bico:InvertedPosting:{len(src_bico_invert_obs)}:{len(src_bico_invert_breaches)}"
        src_bico_invert_digest = hashlib.sha256(src_bico_invert_digest_src.encode("utf-8")).hexdigest()[:16]
        src_bico_invert_ratio = round(len(src_bico_invert_breaches) / float(len(src_bico_invert_obs)), 4) if src_bico_invert_obs else 0.0
        return {
            "entity": "InvertedPosting",
            "total": len(src_bico_invert_obs),
            "breaches": len(src_bico_invert_breaches),
            "breach_ratio": src_bico_invert_ratio,
            "digest": src_bico_invert_digest,
        }

    def filter_inverted_posting_above_bico(self, min_bm25_score: float = 15.0) -> List[SearchBiConnectorInvertedPostingRecord]:
        """Return InvertedPosting records in bi_connector where bm25_score_bico >= threshold."""
        return [r for r in self._src_bico_invert_registry.values() if r.bm25_score_bico >= min_bm25_score]

    def export_inverted_posting_snapshot_bico(self) -> str:
        """Serialize InvertedPosting bi_connector registry state as JSON snapshot."""
        src_bico_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_bico_stage,
                "bm25_score": r.bm25_score_bico,
                "score": r.compute_inverted_posting_score_bico(),
            }
            for r in self._src_bico_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "bi_connector", "entity": "InvertedPosting", "rows": src_bico_invert_rows}, indent=2)

@dataclass
class SearchBiConnectorTfIdfVectorRecord:
    """Business Intelligence Data Connector record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_bico_stage: str = "INDEXED"
    edit_dist_bico: float = 2.7
    src_bico_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "bico", "tf_idf_vector"])
    src_bico_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_bico(self, weight: float = 1.31) -> float:
        """Evaluate bico weighted edit_dist score for TfIdfVector."""
        src_bico_tf_idf_raw = (self.edit_dist_bico * weight) + 1.7
        src_bico_tf_idf_clamped = max(1.0, min(68.0, src_bico_tf_idf_raw))
        return round(src_bico_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector bi_connector invariants and edit_dist bounds [1.0, 68.0]."""
        src_bico_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_bico_tf_idf_issues.append("SRC-bico-02: missing tf_idf_vector_id")
        if self.edit_dist_bico < 1.0 or self.edit_dist_bico > 68.0:
            src_bico_tf_idf_issues.append(f"SRC-bico-02: edit_dist={self.edit_dist_bico} outside [1.0, 68.0]")
        if self.search_bico_stage not in SRC_BI_CONNECTOR_STATES:
            src_bico_tf_idf_issues.append(f"SRC-bico-02: invalid stage {self.search_bico_stage}")
        return len(src_bico_tf_idf_issues) == 0, src_bico_tf_idf_issues


class SearchBiConnectorTfIdfVectorProcessor:
    """Business Intelligence Data Connector processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 68
    SRC_TF_IDF_VECTOR_FACTOR = 1.31

    def __init__(self):
        self._src_bico_tf_idf_registry: Dict[str, SearchBiConnectorTfIdfVectorRecord] = {}
        self._src_bico_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_bico(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchBiConnectorTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in bi_connector."""
        src_bico_tf_idf_rec = SearchBiConnectorTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_bico_stage=stage,
            edit_dist_bico=float(value),
        )
        self._src_bico_tf_idf_registry[rec_id] = src_bico_tf_idf_rec
        self._src_bico_tf_idf_audit.append(f"SRC:bico:TfIdfVector:{rec_id}={value:.2f}")
        return src_bico_tf_idf_rec

    def entropy_tf_idf_vector_buckets(self, src_bico_tf_idf_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TfIdfVector."""
        if not src_bico_tf_idf_points:
            return {"entity": "TfIdfVector", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        src_bico_tf_idf_lo, src_bico_tf_idf_hi = min(src_bico_tf_idf_points), max(src_bico_tf_idf_points)
        src_bico_tf_idf_span = (src_bico_tf_idf_hi - src_bico_tf_idf_lo) or 1.0
        src_bico_tf_idf_hist = [0] * bins
        for src_bico_tf_idf_p in src_bico_tf_idf_points:
            src_bico_tf_idf_bi = min(bins - 1, int(((src_bico_tf_idf_p - src_bico_tf_idf_lo) / src_bico_tf_idf_span) * bins))
            src_bico_tf_idf_hist[src_bico_tf_idf_bi] += 1
        src_bico_tf_idf_tot = float(len(src_bico_tf_idf_points))
        src_bico_tf_idf_ent = -sum((c / src_bico_tf_idf_tot) * math.log2(c / src_bico_tf_idf_tot) for c in src_bico_tf_idf_hist if c > 0)
        return {
            "entity": "TfIdfVector",
            "bins": src_bico_tf_idf_hist,
            "entropy": round(src_bico_tf_idf_ent, 4),
        }

    def filter_tf_idf_vector_above_bico(self, min_edit_dist: float = 4.5) -> List[SearchBiConnectorTfIdfVectorRecord]:
        """Return TfIdfVector records in bi_connector where edit_dist_bico >= threshold."""
        return [r for r in self._src_bico_tf_idf_registry.values() if r.edit_dist_bico >= min_edit_dist]

    def export_tf_idf_vector_snapshot_bico(self) -> str:
        """Serialize TfIdfVector bi_connector registry state as JSON snapshot."""
        src_bico_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_bico_stage,
                "edit_dist": r.edit_dist_bico,
                "score": r.compute_tf_idf_vector_score_bico(),
            }
            for r in self._src_bico_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "bi_connector", "entity": "TfIdfVector", "rows": src_bico_tf_idf_rows}, indent=2)

@dataclass
class SearchBiConnectorFuzzyTriGramRecord:
    """Business Intelligence Data Connector record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_bico_stage: str = "RANKED"
    query_ms_bico: float = 15.3
    src_bico_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "bico", "fuzzy_tri_gram"])
    src_bico_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_bico(self, weight: float = 1.48) -> float:
        """Evaluate bico weighted query_ms score for FuzzyTriGram."""
        src_bico_fuzzy__raw = (self.query_ms_bico * weight) + 3.3
        src_bico_fuzzy__clamped = max(12.0, min(97.0, src_bico_fuzzy__raw))
        return round(src_bico_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram bi_connector invariants and query_ms bounds [12.0, 97.0]."""
        src_bico_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_bico_fuzzy__issues.append("SRC-bico-03: missing fuzzy_tri_gram_id")
        if self.query_ms_bico < 12.0 or self.query_ms_bico > 97.0:
            src_bico_fuzzy__issues.append(f"SRC-bico-03: query_ms={self.query_ms_bico} outside [12.0, 97.0]")
        if self.search_bico_stage not in SRC_BI_CONNECTOR_STATES:
            src_bico_fuzzy__issues.append(f"SRC-bico-03: invalid stage {self.search_bico_stage}")
        return len(src_bico_fuzzy__issues) == 0, src_bico_fuzzy__issues


class SearchBiConnectorFuzzyTriGramProcessor:
    """Business Intelligence Data Connector processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 97
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.48

    def __init__(self):
        self._src_bico_fuzzy__registry: Dict[str, SearchBiConnectorFuzzyTriGramRecord] = {}
        self._src_bico_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_bico(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchBiConnectorFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in bi_connector."""
        src_bico_fuzzy__rec = SearchBiConnectorFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_bico_stage=stage,
            query_ms_bico=float(value),
        )
        self._src_bico_fuzzy__registry[rec_id] = src_bico_fuzzy__rec
        self._src_bico_fuzzy__audit.append(f"SRC:bico:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_bico_fuzzy__rec

    def evaluate_fuzzy_tri_gram_cohort(self, src_bico_fuzzy__samples: List[float]) -> Dict[str, Any]:
        """Compute FuzzyTriGram cohort dispersion and z-score outlier count."""
        if not src_bico_fuzzy__samples:
            return {"entity": "FuzzyTriGram", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        src_bico_fuzzy__scaled = [round((v * self.SRC_FUZZY_TRI_GRAM_FACTOR) + 3.3, 4) for v in src_bico_fuzzy__samples]
        src_bico_fuzzy__n = len(src_bico_fuzzy__scaled)
        src_bico_fuzzy__mean = sum(src_bico_fuzzy__scaled) / float(src_bico_fuzzy__n)
        src_bico_fuzzy__var = sum((x - src_bico_fuzzy__mean) ** 2 for x in src_bico_fuzzy__scaled) / float(src_bico_fuzzy__n)
        src_bico_fuzzy__std = math.sqrt(src_bico_fuzzy__var) or 1e-6
        src_bico_fuzzy__outliers = sum(1 for x in src_bico_fuzzy__scaled if abs(x - src_bico_fuzzy__mean) > 2.0 * src_bico_fuzzy__std)
        return {
            "entity": "FuzzyTriGram",
            "metric": "query_ms",
            "count": src_bico_fuzzy__n,
            "mean": round(src_bico_fuzzy__mean, 4),
            "std_dev": round(src_bico_fuzzy__std, 4),
            "outliers": src_bico_fuzzy__outliers,
        }

    def filter_fuzzy_tri_gram_above_bico(self, min_query_ms: float = 19.0) -> List[SearchBiConnectorFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in bi_connector where query_ms_bico >= threshold."""
        return [r for r in self._src_bico_fuzzy__registry.values() if r.query_ms_bico >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_bico(self) -> str:
        """Serialize FuzzyTriGram bi_connector registry state as JSON snapshot."""
        src_bico_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_bico_stage,
                "query_ms": r.query_ms_bico,
                "score": r.compute_fuzzy_tri_gram_score_bico(),
            }
            for r in self._src_bico_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "bi_connector", "entity": "FuzzyTriGram", "rows": src_bico_fuzzy__rows}, indent=2)

@dataclass
class SearchBiConnectorFacetBucketRecord:
    """Business Intelligence Data Connector record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_bico_stage: str = "CACHED"
    recall_pct_bico: float = 23.2
    src_bico_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "bico", "facet_bucket"])
    src_bico_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_bico(self, weight: float = 1.65) -> float:
        """Evaluate bico weighted recall_pct score for FacetBucket."""
        src_bico_facet__raw = (self.recall_pct_bico * weight) + 0.2
        src_bico_facet__clamped = max(23.0, min(126.0, src_bico_facet__raw))
        return round(src_bico_facet__clamped, 4)

    def validate_facet_bucket_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket bi_connector invariants and recall_pct bounds [23.0, 126.0]."""
        src_bico_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_bico_facet__issues.append("SRC-bico-04: missing facet_bucket_id")
        if self.recall_pct_bico < 23.0 or self.recall_pct_bico > 126.0:
            src_bico_facet__issues.append(f"SRC-bico-04: recall_pct={self.recall_pct_bico} outside [23.0, 126.0]")
        if self.search_bico_stage not in SRC_BI_CONNECTOR_STATES:
            src_bico_facet__issues.append(f"SRC-bico-04: invalid stage {self.search_bico_stage}")
        return len(src_bico_facet__issues) == 0, src_bico_facet__issues


class SearchBiConnectorFacetBucketProcessor:
    """Business Intelligence Data Connector processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 126
    SRC_FACET_BUCKET_FACTOR = 1.65

    def __init__(self):
        self._src_bico_facet__registry: Dict[str, SearchBiConnectorFacetBucketRecord] = {}
        self._src_bico_facet__audit: List[str] = []

    def upsert_facet_bucket_bico(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchBiConnectorFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in bi_connector."""
        src_bico_facet__rec = SearchBiConnectorFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_bico_stage=stage,
            recall_pct_bico=float(value),
        )
        self._src_bico_facet__registry[rec_id] = src_bico_facet__rec
        self._src_bico_facet__audit.append(f"SRC:bico:FacetBucket:{rec_id}={value:.2f}")
        return src_bico_facet__rec

    def smooth_facet_bucket_series(self, src_bico_facet__series: List[float], alpha: float = 0.37) -> Dict[str, Any]:
        """Apply exponential smoothing over FacetBucket recall_pct time series."""
        if not src_bico_facet__series:
            return {"entity": "FacetBucket", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        src_bico_facet__ema = src_bico_facet__series[0] * self.SRC_FACET_BUCKET_FACTOR
        src_bico_facet__prev = src_bico_facet__ema
        for src_bico_facet__pt in src_bico_facet__series[1:]:
            src_bico_facet__prev = src_bico_facet__ema
            src_bico_facet__adj = (src_bico_facet__pt * self.SRC_FACET_BUCKET_FACTOR) + 0.2
            src_bico_facet__ema = (alpha * src_bico_facet__adj) + ((1.0 - alpha) * src_bico_facet__ema)
        return {
            "entity": "FacetBucket",
            "metric": "recall_pct",
            "ema": round(src_bico_facet__ema, 4),
            "slope": round(src_bico_facet__ema - src_bico_facet__prev, 4),
        }

    def filter_facet_bucket_above_bico(self, min_recall_pct: float = 33.5) -> List[SearchBiConnectorFacetBucketRecord]:
        """Return FacetBucket records in bi_connector where recall_pct_bico >= threshold."""
        return [r for r in self._src_bico_facet__registry.values() if r.recall_pct_bico >= min_recall_pct]

    def export_facet_bucket_snapshot_bico(self) -> str:
        """Serialize FacetBucket bi_connector registry state as JSON snapshot."""
        src_bico_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_bico_stage,
                "recall_pct": r.recall_pct_bico,
                "score": r.compute_facet_bucket_score_bico(),
            }
            for r in self._src_bico_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "bi_connector", "entity": "FacetBucket", "rows": src_bico_facet__rows}, indent=2)

@dataclass
class SearchBiConnectorRankBoosterRecord:
    """Business Intelligence Data Connector record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_bico_stage: str = "TOKENIZED"
    bm25_score_bico: float = 10.8
    src_bico_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "bico", "rank_booster"])
    src_bico_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_bico(self, weight: float = 1.82) -> float:
        """Evaluate bico weighted bm25_score score for RankBooster."""
        src_bico_rank_b_raw = (self.bm25_score_bico * weight) + 1.8
        src_bico_rank_b_clamped = max(9.0, min(155.0, src_bico_rank_b_raw))
        return round(src_bico_rank_b_clamped, 4)

    def validate_rank_booster_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster bi_connector invariants and bm25_score bounds [9.0, 155.0]."""
        src_bico_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_bico_rank_b_issues.append("SRC-bico-05: missing rank_booster_id")
        if self.bm25_score_bico < 9.0 or self.bm25_score_bico > 155.0:
            src_bico_rank_b_issues.append(f"SRC-bico-05: bm25_score={self.bm25_score_bico} outside [9.0, 155.0]")
        if self.search_bico_stage not in SRC_BI_CONNECTOR_STATES:
            src_bico_rank_b_issues.append(f"SRC-bico-05: invalid stage {self.search_bico_stage}")
        return len(src_bico_rank_b_issues) == 0, src_bico_rank_b_issues


class SearchBiConnectorRankBoosterProcessor:
    """Business Intelligence Data Connector processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 155
    SRC_RANK_BOOSTER_FACTOR = 1.82

    def __init__(self):
        self._src_bico_rank_b_registry: Dict[str, SearchBiConnectorRankBoosterRecord] = {}
        self._src_bico_rank_b_audit: List[str] = []

    def upsert_rank_booster_bico(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchBiConnectorRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in bi_connector."""
        src_bico_rank_b_rec = SearchBiConnectorRankBoosterRecord(
            rank_booster_id=rec_id,
            search_bico_stage=stage,
            bm25_score_bico=float(value),
        )
        self._src_bico_rank_b_registry[rec_id] = src_bico_rank_b_rec
        self._src_bico_rank_b_audit.append(f"SRC:bico:RankBooster:{rec_id}={value:.2f}")
        return src_bico_rank_b_rec

    def quantiles_rank_booster_band(self, src_bico_rank_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RankBooster bm25_score."""
        if not src_bico_rank_b_values:
            return {"entity": "RankBooster", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_bico_rank_b_sorted = sorted(round(v * self.SRC_RANK_BOOSTER_FACTOR + 1.8, 4) for v in src_bico_rank_b_values)
        src_bico_rank_b_k = len(src_bico_rank_b_sorted) - 1
        src_bico_rank_b_p25 = src_bico_rank_b_sorted[int(0.25 * src_bico_rank_b_k)]
        src_bico_rank_b_p50 = src_bico_rank_b_sorted[int(0.50 * src_bico_rank_b_k)]
        src_bico_rank_b_p90 = src_bico_rank_b_sorted[int(0.90 * src_bico_rank_b_k)]
        return {
            "entity": "RankBooster",
            "metric": "bm25_score",
            "p25": src_bico_rank_b_p25,
            "p50": src_bico_rank_b_p50,
            "p90": src_bico_rank_b_p90,
        }

    def filter_rank_booster_above_bico(self, min_bm25_score: float = 23.0) -> List[SearchBiConnectorRankBoosterRecord]:
        """Return RankBooster records in bi_connector where bm25_score_bico >= threshold."""
        return [r for r in self._src_bico_rank_b_registry.values() if r.bm25_score_bico >= min_bm25_score]

    def export_rank_booster_snapshot_bico(self) -> str:
        """Serialize RankBooster bi_connector registry state as JSON snapshot."""
        src_bico_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_bico_stage,
                "bm25_score": r.bm25_score_bico,
                "score": r.compute_rank_booster_score_bico(),
            }
            for r in self._src_bico_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "bi_connector", "entity": "RankBooster", "rows": src_bico_rank_b_rows}, indent=2)

@dataclass
class SearchBiConnectorQueryAstRecord:
    """Business Intelligence Data Connector record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_bico_stage: str = "INDEXED"
    edit_dist_bico: float = 23.4
    src_bico_query__tags: List[str] = field(default_factory=lambda: ["SRC", "bico", "query_ast"])
    src_bico_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_bico(self, weight: float = 1.14) -> float:
        """Evaluate bico weighted edit_dist score for QueryAst."""
        src_bico_query__raw = (self.edit_dist_bico * weight) + 3.4
        src_bico_query__clamped = max(20.0, min(184.0, src_bico_query__raw))
        return round(src_bico_query__clamped, 4)

    def validate_query_ast_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst bi_connector invariants and edit_dist bounds [20.0, 184.0]."""
        src_bico_query__issues: List[str] = []
        if not self.query_ast_id:
            src_bico_query__issues.append("SRC-bico-06: missing query_ast_id")
        if self.edit_dist_bico < 20.0 or self.edit_dist_bico > 184.0:
            src_bico_query__issues.append(f"SRC-bico-06: edit_dist={self.edit_dist_bico} outside [20.0, 184.0]")
        if self.search_bico_stage not in SRC_BI_CONNECTOR_STATES:
            src_bico_query__issues.append(f"SRC-bico-06: invalid stage {self.search_bico_stage}")
        return len(src_bico_query__issues) == 0, src_bico_query__issues


class SearchBiConnectorQueryAstProcessor:
    """Business Intelligence Data Connector processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 184
    SRC_QUERY_AST_FACTOR = 1.14

    def __init__(self):
        self._src_bico_query__registry: Dict[str, SearchBiConnectorQueryAstRecord] = {}
        self._src_bico_query__audit: List[str] = []

    def upsert_query_ast_bico(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchBiConnectorQueryAstRecord:
        """Create or update QueryAst record with edit_dist in bi_connector."""
        src_bico_query__rec = SearchBiConnectorQueryAstRecord(
            query_ast_id=rec_id,
            search_bico_stage=stage,
            edit_dist_bico=float(value),
        )
        self._src_bico_query__registry[rec_id] = src_bico_query__rec
        self._src_bico_query__audit.append(f"SRC:bico:QueryAst:{rec_id}={value:.2f}")
        return src_bico_query__rec

    def audit_query_ast_drift(self, src_bico_query__obs: List[float]) -> Dict[str, Any]:
        """Evaluate QueryAst threshold drift and integrity digest."""
        src_bico_query__breaches = [x for x in src_bico_query__obs if x < 20.0 or x > 184.0]
        src_bico_query__digest_src = f"SRC:bico:QueryAst:{len(src_bico_query__obs)}:{len(src_bico_query__breaches)}"
        src_bico_query__digest = hashlib.sha256(src_bico_query__digest_src.encode("utf-8")).hexdigest()[:16]
        src_bico_query__ratio = round(len(src_bico_query__breaches) / float(len(src_bico_query__obs)), 4) if src_bico_query__obs else 0.0
        return {
            "entity": "QueryAst",
            "total": len(src_bico_query__obs),
            "breaches": len(src_bico_query__breaches),
            "breach_ratio": src_bico_query__ratio,
            "digest": src_bico_query__digest,
        }

    def filter_query_ast_above_bico(self, min_edit_dist: float = 37.5) -> List[SearchBiConnectorQueryAstRecord]:
        """Return QueryAst records in bi_connector where edit_dist_bico >= threshold."""
        return [r for r in self._src_bico_query__registry.values() if r.edit_dist_bico >= min_edit_dist]

    def export_query_ast_snapshot_bico(self) -> str:
        """Serialize QueryAst bi_connector registry state as JSON snapshot."""
        src_bico_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_bico_stage,
                "edit_dist": r.edit_dist_bico,
                "score": r.compute_query_ast_score_bico(),
            }
            for r in self._src_bico_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "bi_connector", "entity": "QueryAst", "rows": src_bico_query__rows}, indent=2)
