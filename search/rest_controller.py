"""Enterprise LMS Search: REST API Endpoint Controller.

Domain Code: SRC | Module: search.rest_controller
Implements request validation, route dispatch, and structured response envelopes for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_REST_CONTROLLER_VERSION = "2.6.6"
SRC_REST_CONTROLLER_SEED = 376
SRC_REST_CONTROLLER_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_REST_CONTROLLER_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchRestControllerDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.51
    edit_dist: float = 1.8
    query_ms: float = 26.0
    recall_pct: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["search", "src", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_rest_controller_376"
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

class SearchRestControllerService:
    """Specialized REST API Endpoint Controller controller for Search (SRC)."""

    def __init__(self, capacity: int = 476):
        self.capacity = capacity
        self._search_rest_controller_items: Dict[str, SearchRestControllerDescriptor] = {}
        self._search_rest_controller_events: List[str] = []

    def register_inverted_posting_src(self, item: SearchRestControllerDescriptor) -> SearchRestControllerDescriptor:
        """Register InvertedPosting descriptor inside Search rest_controller."""
        uid = item.search_uid
        self._search_rest_controller_items[uid] = item
        self._search_rest_controller_events.append(f"SRC:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_tf_idf_vector_src(self) -> Dict[str, Any]:
        """Summarize bm25_score and edit_dist across registered TfIdfVector records."""
        items = list(self._search_rest_controller_items.values())
        if not items:
            return {"domain": "search", "archetype": "rest_controller", "count": 0, "bm25_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "bm25_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "edit_dist", 0.0) for it in items) / len(items)
        return {
            "domain": "search",
            "archetype": "rest_controller",
            "count": len(items),
            "bm25_score_avg": round(avg_m0, 4),
            "edit_dist_avg": round(avg_m1, 4),
        }

@dataclass
class SearchRestControllerInvertedPostingRecord:
    """REST API Endpoint Controller record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_reco_stage: str = "TOKENIZED"
    bm25_score_reco: float = 2.0
    src_reco_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "reco", "inverted_posting"])
    src_reco_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_reco(self, weight: float = 1.36) -> float:
        """Evaluate reco weighted bm25_score score for InvertedPosting."""
        src_reco_invert_raw = (self.bm25_score_reco * weight) + 0.0
        src_reco_invert_clamped = max(2.0, min(126.0, src_reco_invert_raw))
        return round(src_reco_invert_clamped, 4)

    def validate_inverted_posting_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting rest_controller invariants and bm25_score bounds [2.0, 126.0]."""
        src_reco_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_reco_invert_issues.append("SRC-reco-01: missing inverted_posting_id")
        if self.bm25_score_reco < 2.0 or self.bm25_score_reco > 126.0:
            src_reco_invert_issues.append(f"SRC-reco-01: bm25_score={self.bm25_score_reco} outside [2.0, 126.0]")
        if self.search_reco_stage not in SRC_REST_CONTROLLER_STATES:
            src_reco_invert_issues.append(f"SRC-reco-01: invalid stage {self.search_reco_stage}")
        return len(src_reco_invert_issues) == 0, src_reco_invert_issues


class SearchRestControllerInvertedPostingProcessor:
    """REST API Endpoint Controller processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 126
    SRC_INVERTED_POSTING_FACTOR = 1.36

    def __init__(self):
        self._src_reco_invert_registry: Dict[str, SearchRestControllerInvertedPostingRecord] = {}
        self._src_reco_invert_audit: List[str] = []

    def upsert_inverted_posting_reco(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchRestControllerInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in rest_controller."""
        src_reco_invert_rec = SearchRestControllerInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_reco_stage=stage,
            bm25_score_reco=float(value),
        )
        self._src_reco_invert_registry[rec_id] = src_reco_invert_rec
        self._src_reco_invert_audit.append(f"SRC:reco:InvertedPosting:{rec_id}={value:.2f}")
        return src_reco_invert_rec

    def entropy_inverted_posting_buckets(self, src_reco_invert_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for InvertedPosting."""
        if not src_reco_invert_points:
            return {"entity": "InvertedPosting", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        src_reco_invert_lo, src_reco_invert_hi = min(src_reco_invert_points), max(src_reco_invert_points)
        src_reco_invert_span = (src_reco_invert_hi - src_reco_invert_lo) or 1.0
        src_reco_invert_hist = [0] * bins
        for src_reco_invert_p in src_reco_invert_points:
            src_reco_invert_bi = min(bins - 1, int(((src_reco_invert_p - src_reco_invert_lo) / src_reco_invert_span) * bins))
            src_reco_invert_hist[src_reco_invert_bi] += 1
        src_reco_invert_tot = float(len(src_reco_invert_points))
        src_reco_invert_ent = -sum((c / src_reco_invert_tot) * math.log2(c / src_reco_invert_tot) for c in src_reco_invert_hist if c > 0)
        return {
            "entity": "InvertedPosting",
            "bins": src_reco_invert_hist,
            "entropy": round(src_reco_invert_ent, 4),
        }

    def filter_inverted_posting_above_reco(self, min_bm25_score: float = 2.0) -> List[SearchRestControllerInvertedPostingRecord]:
        """Return InvertedPosting records in rest_controller where bm25_score_reco >= threshold."""
        return [r for r in self._src_reco_invert_registry.values() if r.bm25_score_reco >= min_bm25_score]

    def export_inverted_posting_snapshot_reco(self) -> str:
        """Serialize InvertedPosting rest_controller registry state as JSON snapshot."""
        src_reco_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_reco_stage,
                "bm25_score": r.bm25_score_reco,
                "score": r.compute_inverted_posting_score_reco(),
            }
            for r in self._src_reco_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "rest_controller", "entity": "InvertedPosting", "rows": src_reco_invert_rows}, indent=2)

@dataclass
class SearchRestControllerTfIdfVectorRecord:
    """REST API Endpoint Controller record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_reco_stage: str = "INDEXED"
    edit_dist_reco: float = 13.0
    src_reco_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "reco", "tf_idf_vector"])
    src_reco_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_reco(self, weight: float = 1.53) -> float:
        """Evaluate reco weighted edit_dist score for TfIdfVector."""
        src_reco_tf_idf_raw = (self.edit_dist_reco * weight) + 0.0
        src_reco_tf_idf_clamped = max(13.0, min(155.0, src_reco_tf_idf_raw))
        return round(src_reco_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector rest_controller invariants and edit_dist bounds [13.0, 155.0]."""
        src_reco_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_reco_tf_idf_issues.append("SRC-reco-02: missing tf_idf_vector_id")
        if self.edit_dist_reco < 13.0 or self.edit_dist_reco > 155.0:
            src_reco_tf_idf_issues.append(f"SRC-reco-02: edit_dist={self.edit_dist_reco} outside [13.0, 155.0]")
        if self.search_reco_stage not in SRC_REST_CONTROLLER_STATES:
            src_reco_tf_idf_issues.append(f"SRC-reco-02: invalid stage {self.search_reco_stage}")
        return len(src_reco_tf_idf_issues) == 0, src_reco_tf_idf_issues


class SearchRestControllerTfIdfVectorProcessor:
    """REST API Endpoint Controller processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 155
    SRC_TF_IDF_VECTOR_FACTOR = 1.53

    def __init__(self):
        self._src_reco_tf_idf_registry: Dict[str, SearchRestControllerTfIdfVectorRecord] = {}
        self._src_reco_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_reco(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchRestControllerTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in rest_controller."""
        src_reco_tf_idf_rec = SearchRestControllerTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_reco_stage=stage,
            edit_dist_reco=float(value),
        )
        self._src_reco_tf_idf_registry[rec_id] = src_reco_tf_idf_rec
        self._src_reco_tf_idf_audit.append(f"SRC:reco:TfIdfVector:{rec_id}={value:.2f}")
        return src_reco_tf_idf_rec

    def evaluate_tf_idf_vector_cohort(self, src_reco_tf_idf_samples: List[float]) -> Dict[str, Any]:
        """Compute TfIdfVector cohort dispersion and z-score outlier count."""
        if not src_reco_tf_idf_samples:
            return {"entity": "TfIdfVector", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        src_reco_tf_idf_scaled = [round((v * self.SRC_TF_IDF_VECTOR_FACTOR) + 0.0, 4) for v in src_reco_tf_idf_samples]
        src_reco_tf_idf_n = len(src_reco_tf_idf_scaled)
        src_reco_tf_idf_mean = sum(src_reco_tf_idf_scaled) / float(src_reco_tf_idf_n)
        src_reco_tf_idf_var = sum((x - src_reco_tf_idf_mean) ** 2 for x in src_reco_tf_idf_scaled) / float(src_reco_tf_idf_n)
        src_reco_tf_idf_std = math.sqrt(src_reco_tf_idf_var) or 1e-6
        src_reco_tf_idf_outliers = sum(1 for x in src_reco_tf_idf_scaled if abs(x - src_reco_tf_idf_mean) > 2.0 * src_reco_tf_idf_std)
        return {
            "entity": "TfIdfVector",
            "metric": "edit_dist",
            "count": src_reco_tf_idf_n,
            "mean": round(src_reco_tf_idf_mean, 4),
            "std_dev": round(src_reco_tf_idf_std, 4),
            "outliers": src_reco_tf_idf_outliers,
        }

    def filter_tf_idf_vector_above_reco(self, min_edit_dist: float = 16.5) -> List[SearchRestControllerTfIdfVectorRecord]:
        """Return TfIdfVector records in rest_controller where edit_dist_reco >= threshold."""
        return [r for r in self._src_reco_tf_idf_registry.values() if r.edit_dist_reco >= min_edit_dist]

    def export_tf_idf_vector_snapshot_reco(self) -> str:
        """Serialize TfIdfVector rest_controller registry state as JSON snapshot."""
        src_reco_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_reco_stage,
                "edit_dist": r.edit_dist_reco,
                "score": r.compute_tf_idf_vector_score_reco(),
            }
            for r in self._src_reco_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "rest_controller", "entity": "TfIdfVector", "rows": src_reco_tf_idf_rows}, indent=2)

@dataclass
class SearchRestControllerFuzzyTriGramRecord:
    """REST API Endpoint Controller record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_reco_stage: str = "RANKED"
    query_ms_reco: float = 24.0
    src_reco_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "reco", "fuzzy_tri_gram"])
    src_reco_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_reco(self, weight: float = 1.7) -> float:
        """Evaluate reco weighted query_ms score for FuzzyTriGram."""
        src_reco_fuzzy__raw = (self.query_ms_reco * weight) + 0.0
        src_reco_fuzzy__clamped = max(24.0, min(184.0, src_reco_fuzzy__raw))
        return round(src_reco_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram rest_controller invariants and query_ms bounds [24.0, 184.0]."""
        src_reco_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_reco_fuzzy__issues.append("SRC-reco-03: missing fuzzy_tri_gram_id")
        if self.query_ms_reco < 24.0 or self.query_ms_reco > 184.0:
            src_reco_fuzzy__issues.append(f"SRC-reco-03: query_ms={self.query_ms_reco} outside [24.0, 184.0]")
        if self.search_reco_stage not in SRC_REST_CONTROLLER_STATES:
            src_reco_fuzzy__issues.append(f"SRC-reco-03: invalid stage {self.search_reco_stage}")
        return len(src_reco_fuzzy__issues) == 0, src_reco_fuzzy__issues


class SearchRestControllerFuzzyTriGramProcessor:
    """REST API Endpoint Controller processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 184
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.7

    def __init__(self):
        self._src_reco_fuzzy__registry: Dict[str, SearchRestControllerFuzzyTriGramRecord] = {}
        self._src_reco_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_reco(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchRestControllerFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in rest_controller."""
        src_reco_fuzzy__rec = SearchRestControllerFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_reco_stage=stage,
            query_ms_reco=float(value),
        )
        self._src_reco_fuzzy__registry[rec_id] = src_reco_fuzzy__rec
        self._src_reco_fuzzy__audit.append(f"SRC:reco:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_reco_fuzzy__rec

    def smooth_fuzzy_tri_gram_series(self, src_reco_fuzzy__series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over FuzzyTriGram query_ms time series."""
        if not src_reco_fuzzy__series:
            return {"entity": "FuzzyTriGram", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        src_reco_fuzzy__ema = src_reco_fuzzy__series[0] * self.SRC_FUZZY_TRI_GRAM_FACTOR
        src_reco_fuzzy__prev = src_reco_fuzzy__ema
        for src_reco_fuzzy__pt in src_reco_fuzzy__series[1:]:
            src_reco_fuzzy__prev = src_reco_fuzzy__ema
            src_reco_fuzzy__adj = (src_reco_fuzzy__pt * self.SRC_FUZZY_TRI_GRAM_FACTOR) + 0.0
            src_reco_fuzzy__ema = (alpha * src_reco_fuzzy__adj) + ((1.0 - alpha) * src_reco_fuzzy__ema)
        return {
            "entity": "FuzzyTriGram",
            "metric": "query_ms",
            "ema": round(src_reco_fuzzy__ema, 4),
            "slope": round(src_reco_fuzzy__ema - src_reco_fuzzy__prev, 4),
        }

    def filter_fuzzy_tri_gram_above_reco(self, min_query_ms: float = 31.0) -> List[SearchRestControllerFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in rest_controller where query_ms_reco >= threshold."""
        return [r for r in self._src_reco_fuzzy__registry.values() if r.query_ms_reco >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_reco(self) -> str:
        """Serialize FuzzyTriGram rest_controller registry state as JSON snapshot."""
        src_reco_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_reco_stage,
                "query_ms": r.query_ms_reco,
                "score": r.compute_fuzzy_tri_gram_score_reco(),
            }
            for r in self._src_reco_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "rest_controller", "entity": "FuzzyTriGram", "rows": src_reco_fuzzy__rows}, indent=2)

@dataclass
class SearchRestControllerFacetBucketRecord:
    """REST API Endpoint Controller record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_reco_stage: str = "CACHED"
    recall_pct_reco: float = 10.0
    src_reco_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "reco", "facet_bucket"])
    src_reco_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_reco(self, weight: float = 1.02) -> float:
        """Evaluate reco weighted recall_pct score for FacetBucket."""
        src_reco_facet__raw = (self.recall_pct_reco * weight) + 0.0
        src_reco_facet__clamped = max(10.0, min(63.0, src_reco_facet__raw))
        return round(src_reco_facet__clamped, 4)

    def validate_facet_bucket_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket rest_controller invariants and recall_pct bounds [10.0, 63.0]."""
        src_reco_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_reco_facet__issues.append("SRC-reco-04: missing facet_bucket_id")
        if self.recall_pct_reco < 10.0 or self.recall_pct_reco > 63.0:
            src_reco_facet__issues.append(f"SRC-reco-04: recall_pct={self.recall_pct_reco} outside [10.0, 63.0]")
        if self.search_reco_stage not in SRC_REST_CONTROLLER_STATES:
            src_reco_facet__issues.append(f"SRC-reco-04: invalid stage {self.search_reco_stage}")
        return len(src_reco_facet__issues) == 0, src_reco_facet__issues


class SearchRestControllerFacetBucketProcessor:
    """REST API Endpoint Controller processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 63
    SRC_FACET_BUCKET_FACTOR = 1.02

    def __init__(self):
        self._src_reco_facet__registry: Dict[str, SearchRestControllerFacetBucketRecord] = {}
        self._src_reco_facet__audit: List[str] = []

    def upsert_facet_bucket_reco(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchRestControllerFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in rest_controller."""
        src_reco_facet__rec = SearchRestControllerFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_reco_stage=stage,
            recall_pct_reco=float(value),
        )
        self._src_reco_facet__registry[rec_id] = src_reco_facet__rec
        self._src_reco_facet__audit.append(f"SRC:reco:FacetBucket:{rec_id}={value:.2f}")
        return src_reco_facet__rec

    def quantiles_facet_bucket_band(self, src_reco_facet__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FacetBucket recall_pct."""
        if not src_reco_facet__values:
            return {"entity": "FacetBucket", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_reco_facet__sorted = sorted(round(v * self.SRC_FACET_BUCKET_FACTOR + 0.0, 4) for v in src_reco_facet__values)
        src_reco_facet__k = len(src_reco_facet__sorted) - 1
        src_reco_facet__p25 = src_reco_facet__sorted[int(0.25 * src_reco_facet__k)]
        src_reco_facet__p50 = src_reco_facet__sorted[int(0.50 * src_reco_facet__k)]
        src_reco_facet__p90 = src_reco_facet__sorted[int(0.90 * src_reco_facet__k)]
        return {
            "entity": "FacetBucket",
            "metric": "recall_pct",
            "p25": src_reco_facet__p25,
            "p50": src_reco_facet__p50,
            "p90": src_reco_facet__p90,
        }

    def filter_facet_bucket_above_reco(self, min_recall_pct: float = 20.5) -> List[SearchRestControllerFacetBucketRecord]:
        """Return FacetBucket records in rest_controller where recall_pct_reco >= threshold."""
        return [r for r in self._src_reco_facet__registry.values() if r.recall_pct_reco >= min_recall_pct]

    def export_facet_bucket_snapshot_reco(self) -> str:
        """Serialize FacetBucket rest_controller registry state as JSON snapshot."""
        src_reco_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_reco_stage,
                "recall_pct": r.recall_pct_reco,
                "score": r.compute_facet_bucket_score_reco(),
            }
            for r in self._src_reco_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "rest_controller", "entity": "FacetBucket", "rows": src_reco_facet__rows}, indent=2)

@dataclass
class SearchRestControllerRankBoosterRecord:
    """REST API Endpoint Controller record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_reco_stage: str = "TOKENIZED"
    bm25_score_reco: float = 21.0
    src_reco_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "reco", "rank_booster"])
    src_reco_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_reco(self, weight: float = 1.19) -> float:
        """Evaluate reco weighted bm25_score score for RankBooster."""
        src_reco_rank_b_raw = (self.bm25_score_reco * weight) + 0.0
        src_reco_rank_b_clamped = max(21.0, min(92.0, src_reco_rank_b_raw))
        return round(src_reco_rank_b_clamped, 4)

    def validate_rank_booster_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster rest_controller invariants and bm25_score bounds [21.0, 92.0]."""
        src_reco_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_reco_rank_b_issues.append("SRC-reco-05: missing rank_booster_id")
        if self.bm25_score_reco < 21.0 or self.bm25_score_reco > 92.0:
            src_reco_rank_b_issues.append(f"SRC-reco-05: bm25_score={self.bm25_score_reco} outside [21.0, 92.0]")
        if self.search_reco_stage not in SRC_REST_CONTROLLER_STATES:
            src_reco_rank_b_issues.append(f"SRC-reco-05: invalid stage {self.search_reco_stage}")
        return len(src_reco_rank_b_issues) == 0, src_reco_rank_b_issues


class SearchRestControllerRankBoosterProcessor:
    """REST API Endpoint Controller processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 92
    SRC_RANK_BOOSTER_FACTOR = 1.19

    def __init__(self):
        self._src_reco_rank_b_registry: Dict[str, SearchRestControllerRankBoosterRecord] = {}
        self._src_reco_rank_b_audit: List[str] = []

    def upsert_rank_booster_reco(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchRestControllerRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in rest_controller."""
        src_reco_rank_b_rec = SearchRestControllerRankBoosterRecord(
            rank_booster_id=rec_id,
            search_reco_stage=stage,
            bm25_score_reco=float(value),
        )
        self._src_reco_rank_b_registry[rec_id] = src_reco_rank_b_rec
        self._src_reco_rank_b_audit.append(f"SRC:reco:RankBooster:{rec_id}={value:.2f}")
        return src_reco_rank_b_rec

    def audit_rank_booster_drift(self, src_reco_rank_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RankBooster threshold drift and integrity digest."""
        src_reco_rank_b_breaches = [x for x in src_reco_rank_b_obs if x < 21.0 or x > 92.0]
        src_reco_rank_b_digest_src = f"SRC:reco:RankBooster:{len(src_reco_rank_b_obs)}:{len(src_reco_rank_b_breaches)}"
        src_reco_rank_b_digest = hashlib.sha256(src_reco_rank_b_digest_src.encode("utf-8")).hexdigest()[:16]
        src_reco_rank_b_ratio = round(len(src_reco_rank_b_breaches) / float(len(src_reco_rank_b_obs)), 4) if src_reco_rank_b_obs else 0.0
        return {
            "entity": "RankBooster",
            "total": len(src_reco_rank_b_obs),
            "breaches": len(src_reco_rank_b_breaches),
            "breach_ratio": src_reco_rank_b_ratio,
            "digest": src_reco_rank_b_digest,
        }

    def filter_rank_booster_above_reco(self, min_bm25_score: float = 35.0) -> List[SearchRestControllerRankBoosterRecord]:
        """Return RankBooster records in rest_controller where bm25_score_reco >= threshold."""
        return [r for r in self._src_reco_rank_b_registry.values() if r.bm25_score_reco >= min_bm25_score]

    def export_rank_booster_snapshot_reco(self) -> str:
        """Serialize RankBooster rest_controller registry state as JSON snapshot."""
        src_reco_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_reco_stage,
                "bm25_score": r.bm25_score_reco,
                "score": r.compute_rank_booster_score_reco(),
            }
            for r in self._src_reco_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "rest_controller", "entity": "RankBooster", "rows": src_reco_rank_b_rows}, indent=2)

@dataclass
class SearchRestControllerQueryAstRecord:
    """REST API Endpoint Controller record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_reco_stage: str = "INDEXED"
    edit_dist_reco: float = 7.0
    src_reco_query__tags: List[str] = field(default_factory=lambda: ["SRC", "reco", "query_ast"])
    src_reco_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_reco(self, weight: float = 1.36) -> float:
        """Evaluate reco weighted edit_dist score for QueryAst."""
        src_reco_query__raw = (self.edit_dist_reco * weight) + 0.0
        src_reco_query__clamped = max(7.0, min(121.0, src_reco_query__raw))
        return round(src_reco_query__clamped, 4)

    def validate_query_ast_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst rest_controller invariants and edit_dist bounds [7.0, 121.0]."""
        src_reco_query__issues: List[str] = []
        if not self.query_ast_id:
            src_reco_query__issues.append("SRC-reco-06: missing query_ast_id")
        if self.edit_dist_reco < 7.0 or self.edit_dist_reco > 121.0:
            src_reco_query__issues.append(f"SRC-reco-06: edit_dist={self.edit_dist_reco} outside [7.0, 121.0]")
        if self.search_reco_stage not in SRC_REST_CONTROLLER_STATES:
            src_reco_query__issues.append(f"SRC-reco-06: invalid stage {self.search_reco_stage}")
        return len(src_reco_query__issues) == 0, src_reco_query__issues


class SearchRestControllerQueryAstProcessor:
    """REST API Endpoint Controller processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 121
    SRC_QUERY_AST_FACTOR = 1.36

    def __init__(self):
        self._src_reco_query__registry: Dict[str, SearchRestControllerQueryAstRecord] = {}
        self._src_reco_query__audit: List[str] = []

    def upsert_query_ast_reco(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchRestControllerQueryAstRecord:
        """Create or update QueryAst record with edit_dist in rest_controller."""
        src_reco_query__rec = SearchRestControllerQueryAstRecord(
            query_ast_id=rec_id,
            search_reco_stage=stage,
            edit_dist_reco=float(value),
        )
        self._src_reco_query__registry[rec_id] = src_reco_query__rec
        self._src_reco_query__audit.append(f"SRC:reco:QueryAst:{rec_id}={value:.2f}")
        return src_reco_query__rec

    def entropy_query_ast_buckets(self, src_reco_query__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QueryAst."""
        if not src_reco_query__points:
            return {"entity": "QueryAst", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        src_reco_query__lo, src_reco_query__hi = min(src_reco_query__points), max(src_reco_query__points)
        src_reco_query__span = (src_reco_query__hi - src_reco_query__lo) or 1.0
        src_reco_query__hist = [0] * bins
        for src_reco_query__p in src_reco_query__points:
            src_reco_query__bi = min(bins - 1, int(((src_reco_query__p - src_reco_query__lo) / src_reco_query__span) * bins))
            src_reco_query__hist[src_reco_query__bi] += 1
        src_reco_query__tot = float(len(src_reco_query__points))
        src_reco_query__ent = -sum((c / src_reco_query__tot) * math.log2(c / src_reco_query__tot) for c in src_reco_query__hist if c > 0)
        return {
            "entity": "QueryAst",
            "bins": src_reco_query__hist,
            "entropy": round(src_reco_query__ent, 4),
        }

    def filter_query_ast_above_reco(self, min_edit_dist: float = 24.5) -> List[SearchRestControllerQueryAstRecord]:
        """Return QueryAst records in rest_controller where edit_dist_reco >= threshold."""
        return [r for r in self._src_reco_query__registry.values() if r.edit_dist_reco >= min_edit_dist]

    def export_query_ast_snapshot_reco(self) -> str:
        """Serialize QueryAst rest_controller registry state as JSON snapshot."""
        src_reco_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_reco_stage,
                "edit_dist": r.edit_dist_reco,
                "score": r.compute_query_ast_score_reco(),
            }
            for r in self._src_reco_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "rest_controller", "entity": "QueryAst", "rows": src_reco_query__rows}, indent=2)
