"""Enterprise LMS Search: Analytical Report Aggregator.

Domain Code: SRC | Module: search.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_REPORT_AGGREGATOR_VERSION = "2.6.5"
SRC_REPORT_AGGREGATOR_SEED = 355
SRC_REPORT_AGGREGATOR_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_REPORT_AGGREGATOR_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchReportAggregatorDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.3
    edit_dist: float = 2.25
    query_ms: float = 95.0
    recall_pct: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["search", "src", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_report_aggregator_355"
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

class SearchReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Search (SRC)."""

    def __init__(self, capacity: int = 455):
        self.capacity = capacity
        self._search_report_aggregator_items: Dict[str, SearchReportAggregatorDescriptor] = {}
        self._search_report_aggregator_events: List[str] = []

    def register_inverted_posting_src(self, item: SearchReportAggregatorDescriptor) -> SearchReportAggregatorDescriptor:
        """Register InvertedPosting descriptor inside Search report_aggregator."""
        uid = item.search_uid
        self._search_report_aggregator_items[uid] = item
        self._search_report_aggregator_events.append(f"SRC:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_tf_idf_vector_src(self) -> Dict[str, Any]:
        """Summarize bm25_score and edit_dist across registered TfIdfVector records."""
        items = list(self._search_report_aggregator_items.values())
        if not items:
            return {"domain": "search", "archetype": "report_aggregator", "count": 0, "bm25_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "bm25_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "edit_dist", 0.0) for it in items) / len(items)
        return {
            "domain": "search",
            "archetype": "report_aggregator",
            "count": len(items),
            "bm25_score_avg": round(avg_m0, 4),
            "edit_dist_avg": round(avg_m1, 4),
        }

@dataclass
class SearchReportAggregatorInvertedPostingRecord:
    """Analytical Report Aggregator record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_reag_stage: str = "TOKENIZED"
    bm25_score_reag: float = 9.1
    src_reag_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "reag", "inverted_posting"])
    src_reag_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_reag(self, weight: float = 1.15) -> float:
        """Evaluate reag weighted bm25_score score for InvertedPosting."""
        src_reag_invert_raw = (self.bm25_score_reag * weight) + 3.1
        src_reag_invert_clamped = max(6.0, min(105.0, src_reag_invert_raw))
        return round(src_reag_invert_clamped, 4)

    def validate_inverted_posting_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting report_aggregator invariants and bm25_score bounds [6.0, 105.0]."""
        src_reag_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_reag_invert_issues.append("SRC-reag-01: missing inverted_posting_id")
        if self.bm25_score_reag < 6.0 or self.bm25_score_reag > 105.0:
            src_reag_invert_issues.append(f"SRC-reag-01: bm25_score={self.bm25_score_reag} outside [6.0, 105.0]")
        if self.search_reag_stage not in SRC_REPORT_AGGREGATOR_STATES:
            src_reag_invert_issues.append(f"SRC-reag-01: invalid stage {self.search_reag_stage}")
        return len(src_reag_invert_issues) == 0, src_reag_invert_issues


class SearchReportAggregatorInvertedPostingProcessor:
    """Analytical Report Aggregator processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 105
    SRC_INVERTED_POSTING_FACTOR = 1.15

    def __init__(self):
        self._src_reag_invert_registry: Dict[str, SearchReportAggregatorInvertedPostingRecord] = {}
        self._src_reag_invert_audit: List[str] = []

    def upsert_inverted_posting_reag(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchReportAggregatorInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in report_aggregator."""
        src_reag_invert_rec = SearchReportAggregatorInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_reag_stage=stage,
            bm25_score_reag=float(value),
        )
        self._src_reag_invert_registry[rec_id] = src_reag_invert_rec
        self._src_reag_invert_audit.append(f"SRC:reag:InvertedPosting:{rec_id}={value:.2f}")
        return src_reag_invert_rec

    def smooth_inverted_posting_series(self, src_reag_invert_series: List[float], alpha: float = 0.7) -> Dict[str, Any]:
        """Apply exponential smoothing over InvertedPosting bm25_score time series."""
        if not src_reag_invert_series:
            return {"entity": "InvertedPosting", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        src_reag_invert_ema = src_reag_invert_series[0] * self.SRC_INVERTED_POSTING_FACTOR
        src_reag_invert_prev = src_reag_invert_ema
        for src_reag_invert_pt in src_reag_invert_series[1:]:
            src_reag_invert_prev = src_reag_invert_ema
            src_reag_invert_adj = (src_reag_invert_pt * self.SRC_INVERTED_POSTING_FACTOR) + 3.1
            src_reag_invert_ema = (alpha * src_reag_invert_adj) + ((1.0 - alpha) * src_reag_invert_ema)
        return {
            "entity": "InvertedPosting",
            "metric": "bm25_score",
            "ema": round(src_reag_invert_ema, 4),
            "slope": round(src_reag_invert_ema - src_reag_invert_prev, 4),
        }

    def filter_inverted_posting_above_reag(self, min_bm25_score: float = 6.0) -> List[SearchReportAggregatorInvertedPostingRecord]:
        """Return InvertedPosting records in report_aggregator where bm25_score_reag >= threshold."""
        return [r for r in self._src_reag_invert_registry.values() if r.bm25_score_reag >= min_bm25_score]

    def export_inverted_posting_snapshot_reag(self) -> str:
        """Serialize InvertedPosting report_aggregator registry state as JSON snapshot."""
        src_reag_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_reag_stage,
                "bm25_score": r.bm25_score_reag,
                "score": r.compute_inverted_posting_score_reag(),
            }
            for r in self._src_reag_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "report_aggregator", "entity": "InvertedPosting", "rows": src_reag_invert_rows}, indent=2)

@dataclass
class SearchReportAggregatorTfIdfVectorRecord:
    """Analytical Report Aggregator record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_reag_stage: str = "INDEXED"
    edit_dist_reag: float = 18.0
    src_reag_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "reag", "tf_idf_vector"])
    src_reag_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_reag(self, weight: float = 1.32) -> float:
        """Evaluate reag weighted edit_dist score for TfIdfVector."""
        src_reag_tf_idf_raw = (self.edit_dist_reag * weight) + 1.0
        src_reag_tf_idf_clamped = max(17.0, min(134.0, src_reag_tf_idf_raw))
        return round(src_reag_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector report_aggregator invariants and edit_dist bounds [17.0, 134.0]."""
        src_reag_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_reag_tf_idf_issues.append("SRC-reag-02: missing tf_idf_vector_id")
        if self.edit_dist_reag < 17.0 or self.edit_dist_reag > 134.0:
            src_reag_tf_idf_issues.append(f"SRC-reag-02: edit_dist={self.edit_dist_reag} outside [17.0, 134.0]")
        if self.search_reag_stage not in SRC_REPORT_AGGREGATOR_STATES:
            src_reag_tf_idf_issues.append(f"SRC-reag-02: invalid stage {self.search_reag_stage}")
        return len(src_reag_tf_idf_issues) == 0, src_reag_tf_idf_issues


class SearchReportAggregatorTfIdfVectorProcessor:
    """Analytical Report Aggregator processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 134
    SRC_TF_IDF_VECTOR_FACTOR = 1.32

    def __init__(self):
        self._src_reag_tf_idf_registry: Dict[str, SearchReportAggregatorTfIdfVectorRecord] = {}
        self._src_reag_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_reag(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchReportAggregatorTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in report_aggregator."""
        src_reag_tf_idf_rec = SearchReportAggregatorTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_reag_stage=stage,
            edit_dist_reag=float(value),
        )
        self._src_reag_tf_idf_registry[rec_id] = src_reag_tf_idf_rec
        self._src_reag_tf_idf_audit.append(f"SRC:reag:TfIdfVector:{rec_id}={value:.2f}")
        return src_reag_tf_idf_rec

    def quantiles_tf_idf_vector_band(self, src_reag_tf_idf_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TfIdfVector edit_dist."""
        if not src_reag_tf_idf_values:
            return {"entity": "TfIdfVector", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_reag_tf_idf_sorted = sorted(round(v * self.SRC_TF_IDF_VECTOR_FACTOR + 1.0, 4) for v in src_reag_tf_idf_values)
        src_reag_tf_idf_k = len(src_reag_tf_idf_sorted) - 1
        src_reag_tf_idf_p25 = src_reag_tf_idf_sorted[int(0.25 * src_reag_tf_idf_k)]
        src_reag_tf_idf_p50 = src_reag_tf_idf_sorted[int(0.50 * src_reag_tf_idf_k)]
        src_reag_tf_idf_p90 = src_reag_tf_idf_sorted[int(0.90 * src_reag_tf_idf_k)]
        return {
            "entity": "TfIdfVector",
            "metric": "edit_dist",
            "p25": src_reag_tf_idf_p25,
            "p50": src_reag_tf_idf_p50,
            "p90": src_reag_tf_idf_p90,
        }

    def filter_tf_idf_vector_above_reag(self, min_edit_dist: float = 20.5) -> List[SearchReportAggregatorTfIdfVectorRecord]:
        """Return TfIdfVector records in report_aggregator where edit_dist_reag >= threshold."""
        return [r for r in self._src_reag_tf_idf_registry.values() if r.edit_dist_reag >= min_edit_dist]

    def export_tf_idf_vector_snapshot_reag(self) -> str:
        """Serialize TfIdfVector report_aggregator registry state as JSON snapshot."""
        src_reag_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_reag_stage,
                "edit_dist": r.edit_dist_reag,
                "score": r.compute_tf_idf_vector_score_reag(),
            }
            for r in self._src_reag_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "report_aggregator", "entity": "TfIdfVector", "rows": src_reag_tf_idf_rows}, indent=2)

@dataclass
class SearchReportAggregatorFuzzyTriGramRecord:
    """Analytical Report Aggregator record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_reag_stage: str = "RANKED"
    query_ms_reag: float = 6.6
    src_reag_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "reag", "fuzzy_tri_gram"])
    src_reag_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_reag(self, weight: float = 1.49) -> float:
        """Evaluate reag weighted query_ms score for FuzzyTriGram."""
        src_reag_fuzzy__raw = (self.query_ms_reag * weight) + 3.6
        src_reag_fuzzy__clamped = max(3.0, min(163.0, src_reag_fuzzy__raw))
        return round(src_reag_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram report_aggregator invariants and query_ms bounds [3.0, 163.0]."""
        src_reag_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_reag_fuzzy__issues.append("SRC-reag-03: missing fuzzy_tri_gram_id")
        if self.query_ms_reag < 3.0 or self.query_ms_reag > 163.0:
            src_reag_fuzzy__issues.append(f"SRC-reag-03: query_ms={self.query_ms_reag} outside [3.0, 163.0]")
        if self.search_reag_stage not in SRC_REPORT_AGGREGATOR_STATES:
            src_reag_fuzzy__issues.append(f"SRC-reag-03: invalid stage {self.search_reag_stage}")
        return len(src_reag_fuzzy__issues) == 0, src_reag_fuzzy__issues


class SearchReportAggregatorFuzzyTriGramProcessor:
    """Analytical Report Aggregator processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 163
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.49

    def __init__(self):
        self._src_reag_fuzzy__registry: Dict[str, SearchReportAggregatorFuzzyTriGramRecord] = {}
        self._src_reag_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_reag(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchReportAggregatorFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in report_aggregator."""
        src_reag_fuzzy__rec = SearchReportAggregatorFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_reag_stage=stage,
            query_ms_reag=float(value),
        )
        self._src_reag_fuzzy__registry[rec_id] = src_reag_fuzzy__rec
        self._src_reag_fuzzy__audit.append(f"SRC:reag:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_reag_fuzzy__rec

    def audit_fuzzy_tri_gram_drift(self, src_reag_fuzzy__obs: List[float]) -> Dict[str, Any]:
        """Evaluate FuzzyTriGram threshold drift and integrity digest."""
        src_reag_fuzzy__breaches = [x for x in src_reag_fuzzy__obs if x < 3.0 or x > 163.0]
        src_reag_fuzzy__digest_src = f"SRC:reag:FuzzyTriGram:{len(src_reag_fuzzy__obs)}:{len(src_reag_fuzzy__breaches)}"
        src_reag_fuzzy__digest = hashlib.sha256(src_reag_fuzzy__digest_src.encode("utf-8")).hexdigest()[:16]
        src_reag_fuzzy__ratio = round(len(src_reag_fuzzy__breaches) / float(len(src_reag_fuzzy__obs)), 4) if src_reag_fuzzy__obs else 0.0
        return {
            "entity": "FuzzyTriGram",
            "total": len(src_reag_fuzzy__obs),
            "breaches": len(src_reag_fuzzy__breaches),
            "breach_ratio": src_reag_fuzzy__ratio,
            "digest": src_reag_fuzzy__digest,
        }

    def filter_fuzzy_tri_gram_above_reag(self, min_query_ms: float = 10.0) -> List[SearchReportAggregatorFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in report_aggregator where query_ms_reag >= threshold."""
        return [r for r in self._src_reag_fuzzy__registry.values() if r.query_ms_reag >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_reag(self) -> str:
        """Serialize FuzzyTriGram report_aggregator registry state as JSON snapshot."""
        src_reag_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_reag_stage,
                "query_ms": r.query_ms_reag,
                "score": r.compute_fuzzy_tri_gram_score_reag(),
            }
            for r in self._src_reag_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "report_aggregator", "entity": "FuzzyTriGram", "rows": src_reag_fuzzy__rows}, indent=2)

@dataclass
class SearchReportAggregatorFacetBucketRecord:
    """Analytical Report Aggregator record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_reag_stage: str = "CACHED"
    recall_pct_reag: float = 15.5
    src_reag_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "reag", "facet_bucket"])
    src_reag_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_reag(self, weight: float = 1.66) -> float:
        """Evaluate reag weighted recall_pct score for FacetBucket."""
        src_reag_facet__raw = (self.recall_pct_reag * weight) + 1.5
        src_reag_facet__clamped = max(14.0, min(192.0, src_reag_facet__raw))
        return round(src_reag_facet__clamped, 4)

    def validate_facet_bucket_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket report_aggregator invariants and recall_pct bounds [14.0, 192.0]."""
        src_reag_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_reag_facet__issues.append("SRC-reag-04: missing facet_bucket_id")
        if self.recall_pct_reag < 14.0 or self.recall_pct_reag > 192.0:
            src_reag_facet__issues.append(f"SRC-reag-04: recall_pct={self.recall_pct_reag} outside [14.0, 192.0]")
        if self.search_reag_stage not in SRC_REPORT_AGGREGATOR_STATES:
            src_reag_facet__issues.append(f"SRC-reag-04: invalid stage {self.search_reag_stage}")
        return len(src_reag_facet__issues) == 0, src_reag_facet__issues


class SearchReportAggregatorFacetBucketProcessor:
    """Analytical Report Aggregator processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 192
    SRC_FACET_BUCKET_FACTOR = 1.66

    def __init__(self):
        self._src_reag_facet__registry: Dict[str, SearchReportAggregatorFacetBucketRecord] = {}
        self._src_reag_facet__audit: List[str] = []

    def upsert_facet_bucket_reag(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchReportAggregatorFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in report_aggregator."""
        src_reag_facet__rec = SearchReportAggregatorFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_reag_stage=stage,
            recall_pct_reag=float(value),
        )
        self._src_reag_facet__registry[rec_id] = src_reag_facet__rec
        self._src_reag_facet__audit.append(f"SRC:reag:FacetBucket:{rec_id}={value:.2f}")
        return src_reag_facet__rec

    def entropy_facet_bucket_buckets(self, src_reag_facet__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for FacetBucket."""
        if not src_reag_facet__points:
            return {"entity": "FacetBucket", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        src_reag_facet__lo, src_reag_facet__hi = min(src_reag_facet__points), max(src_reag_facet__points)
        src_reag_facet__span = (src_reag_facet__hi - src_reag_facet__lo) or 1.0
        src_reag_facet__hist = [0] * bins
        for src_reag_facet__p in src_reag_facet__points:
            src_reag_facet__bi = min(bins - 1, int(((src_reag_facet__p - src_reag_facet__lo) / src_reag_facet__span) * bins))
            src_reag_facet__hist[src_reag_facet__bi] += 1
        src_reag_facet__tot = float(len(src_reag_facet__points))
        src_reag_facet__ent = -sum((c / src_reag_facet__tot) * math.log2(c / src_reag_facet__tot) for c in src_reag_facet__hist if c > 0)
        return {
            "entity": "FacetBucket",
            "bins": src_reag_facet__hist,
            "entropy": round(src_reag_facet__ent, 4),
        }

    def filter_facet_bucket_above_reag(self, min_recall_pct: float = 24.5) -> List[SearchReportAggregatorFacetBucketRecord]:
        """Return FacetBucket records in report_aggregator where recall_pct_reag >= threshold."""
        return [r for r in self._src_reag_facet__registry.values() if r.recall_pct_reag >= min_recall_pct]

    def export_facet_bucket_snapshot_reag(self) -> str:
        """Serialize FacetBucket report_aggregator registry state as JSON snapshot."""
        src_reag_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_reag_stage,
                "recall_pct": r.recall_pct_reag,
                "score": r.compute_facet_bucket_score_reag(),
            }
            for r in self._src_reag_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "report_aggregator", "entity": "FacetBucket", "rows": src_reag_facet__rows}, indent=2)

@dataclass
class SearchReportAggregatorRankBoosterRecord:
    """Analytical Report Aggregator record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_reag_stage: str = "TOKENIZED"
    bm25_score_reag: float = 29.1
    src_reag_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "reag", "rank_booster"])
    src_reag_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_reag(self, weight: float = 1.83) -> float:
        """Evaluate reag weighted bm25_score score for RankBooster."""
        src_reag_rank_b_raw = (self.bm25_score_reag * weight) + 4.1
        src_reag_rank_b_clamped = max(25.0, min(71.0, src_reag_rank_b_raw))
        return round(src_reag_rank_b_clamped, 4)

    def validate_rank_booster_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster report_aggregator invariants and bm25_score bounds [25.0, 71.0]."""
        src_reag_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_reag_rank_b_issues.append("SRC-reag-05: missing rank_booster_id")
        if self.bm25_score_reag < 25.0 or self.bm25_score_reag > 71.0:
            src_reag_rank_b_issues.append(f"SRC-reag-05: bm25_score={self.bm25_score_reag} outside [25.0, 71.0]")
        if self.search_reag_stage not in SRC_REPORT_AGGREGATOR_STATES:
            src_reag_rank_b_issues.append(f"SRC-reag-05: invalid stage {self.search_reag_stage}")
        return len(src_reag_rank_b_issues) == 0, src_reag_rank_b_issues


class SearchReportAggregatorRankBoosterProcessor:
    """Analytical Report Aggregator processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 71
    SRC_RANK_BOOSTER_FACTOR = 1.83

    def __init__(self):
        self._src_reag_rank_b_registry: Dict[str, SearchReportAggregatorRankBoosterRecord] = {}
        self._src_reag_rank_b_audit: List[str] = []

    def upsert_rank_booster_reag(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchReportAggregatorRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in report_aggregator."""
        src_reag_rank_b_rec = SearchReportAggregatorRankBoosterRecord(
            rank_booster_id=rec_id,
            search_reag_stage=stage,
            bm25_score_reag=float(value),
        )
        self._src_reag_rank_b_registry[rec_id] = src_reag_rank_b_rec
        self._src_reag_rank_b_audit.append(f"SRC:reag:RankBooster:{rec_id}={value:.2f}")
        return src_reag_rank_b_rec

    def evaluate_rank_booster_cohort(self, src_reag_rank_b_samples: List[float]) -> Dict[str, Any]:
        """Compute RankBooster cohort dispersion and z-score outlier count."""
        if not src_reag_rank_b_samples:
            return {"entity": "RankBooster", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        src_reag_rank_b_scaled = [round((v * self.SRC_RANK_BOOSTER_FACTOR) + 4.1, 4) for v in src_reag_rank_b_samples]
        src_reag_rank_b_n = len(src_reag_rank_b_scaled)
        src_reag_rank_b_mean = sum(src_reag_rank_b_scaled) / float(src_reag_rank_b_n)
        src_reag_rank_b_var = sum((x - src_reag_rank_b_mean) ** 2 for x in src_reag_rank_b_scaled) / float(src_reag_rank_b_n)
        src_reag_rank_b_std = math.sqrt(src_reag_rank_b_var) or 1e-6
        src_reag_rank_b_outliers = sum(1 for x in src_reag_rank_b_scaled if abs(x - src_reag_rank_b_mean) > 2.0 * src_reag_rank_b_std)
        return {
            "entity": "RankBooster",
            "metric": "bm25_score",
            "count": src_reag_rank_b_n,
            "mean": round(src_reag_rank_b_mean, 4),
            "std_dev": round(src_reag_rank_b_std, 4),
            "outliers": src_reag_rank_b_outliers,
        }

    def filter_rank_booster_above_reag(self, min_bm25_score: float = 39.0) -> List[SearchReportAggregatorRankBoosterRecord]:
        """Return RankBooster records in report_aggregator where bm25_score_reag >= threshold."""
        return [r for r in self._src_reag_rank_b_registry.values() if r.bm25_score_reag >= min_bm25_score]

    def export_rank_booster_snapshot_reag(self) -> str:
        """Serialize RankBooster report_aggregator registry state as JSON snapshot."""
        src_reag_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_reag_stage,
                "bm25_score": r.bm25_score_reag,
                "score": r.compute_rank_booster_score_reag(),
            }
            for r in self._src_reag_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "report_aggregator", "entity": "RankBooster", "rows": src_reag_rank_b_rows}, indent=2)

@dataclass
class SearchReportAggregatorQueryAstRecord:
    """Analytical Report Aggregator record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_reag_stage: str = "INDEXED"
    edit_dist_reag: float = 13.0
    src_reag_query__tags: List[str] = field(default_factory=lambda: ["SRC", "reag", "query_ast"])
    src_reag_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_reag(self, weight: float = 1.15) -> float:
        """Evaluate reag weighted edit_dist score for QueryAst."""
        src_reag_query__raw = (self.edit_dist_reag * weight) + 2.0
        src_reag_query__clamped = max(11.0, min(100.0, src_reag_query__raw))
        return round(src_reag_query__clamped, 4)

    def validate_query_ast_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst report_aggregator invariants and edit_dist bounds [11.0, 100.0]."""
        src_reag_query__issues: List[str] = []
        if not self.query_ast_id:
            src_reag_query__issues.append("SRC-reag-06: missing query_ast_id")
        if self.edit_dist_reag < 11.0 or self.edit_dist_reag > 100.0:
            src_reag_query__issues.append(f"SRC-reag-06: edit_dist={self.edit_dist_reag} outside [11.0, 100.0]")
        if self.search_reag_stage not in SRC_REPORT_AGGREGATOR_STATES:
            src_reag_query__issues.append(f"SRC-reag-06: invalid stage {self.search_reag_stage}")
        return len(src_reag_query__issues) == 0, src_reag_query__issues


class SearchReportAggregatorQueryAstProcessor:
    """Analytical Report Aggregator processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 100
    SRC_QUERY_AST_FACTOR = 1.15

    def __init__(self):
        self._src_reag_query__registry: Dict[str, SearchReportAggregatorQueryAstRecord] = {}
        self._src_reag_query__audit: List[str] = []

    def upsert_query_ast_reag(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchReportAggregatorQueryAstRecord:
        """Create or update QueryAst record with edit_dist in report_aggregator."""
        src_reag_query__rec = SearchReportAggregatorQueryAstRecord(
            query_ast_id=rec_id,
            search_reag_stage=stage,
            edit_dist_reag=float(value),
        )
        self._src_reag_query__registry[rec_id] = src_reag_query__rec
        self._src_reag_query__audit.append(f"SRC:reag:QueryAst:{rec_id}={value:.2f}")
        return src_reag_query__rec

    def smooth_query_ast_series(self, src_reag_query__series: List[float], alpha: float = 0.15) -> Dict[str, Any]:
        """Apply exponential smoothing over QueryAst edit_dist time series."""
        if not src_reag_query__series:
            return {"entity": "QueryAst", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        src_reag_query__ema = src_reag_query__series[0] * self.SRC_QUERY_AST_FACTOR
        src_reag_query__prev = src_reag_query__ema
        for src_reag_query__pt in src_reag_query__series[1:]:
            src_reag_query__prev = src_reag_query__ema
            src_reag_query__adj = (src_reag_query__pt * self.SRC_QUERY_AST_FACTOR) + 2.0
            src_reag_query__ema = (alpha * src_reag_query__adj) + ((1.0 - alpha) * src_reag_query__ema)
        return {
            "entity": "QueryAst",
            "metric": "edit_dist",
            "ema": round(src_reag_query__ema, 4),
            "slope": round(src_reag_query__ema - src_reag_query__prev, 4),
        }

    def filter_query_ast_above_reag(self, min_edit_dist: float = 28.5) -> List[SearchReportAggregatorQueryAstRecord]:
        """Return QueryAst records in report_aggregator where edit_dist_reag >= threshold."""
        return [r for r in self._src_reag_query__registry.values() if r.edit_dist_reag >= min_edit_dist]

    def export_query_ast_snapshot_reag(self) -> str:
        """Serialize QueryAst report_aggregator registry state as JSON snapshot."""
        src_reag_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_reag_stage,
                "edit_dist": r.edit_dist_reag,
                "score": r.compute_query_ast_score_reag(),
            }
            for r in self._src_reag_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "report_aggregator", "entity": "QueryAst", "rows": src_reag_query__rows}, indent=2)
