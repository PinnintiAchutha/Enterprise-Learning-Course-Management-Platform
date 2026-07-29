"""Enterprise LMS Search: Business Invariant Validator.

Domain Code: SRC | Module: search.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_VALIDATION_PIPELINE_VERSION = "2.6.1"
SRC_VALIDATION_PIPELINE_SEED = 341
SRC_VALIDATION_PIPELINE_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_VALIDATION_PIPELINE_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchValidationPipelineDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.66
    edit_dist: float = 1.55
    query_ms: float = 81.0
    recall_pct: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["search", "src", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_validation_pipeline_341"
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

class SearchValidationPipelineService:
    """Specialized Business Invariant Validator controller for Search (SRC)."""

    def __init__(self, capacity: int = 441):
        self.capacity = capacity
        self._search_validation_pipeline_items: Dict[str, SearchValidationPipelineDescriptor] = {}
        self._search_validation_pipeline_events: List[str] = []

    def register_inverted_posting_src(self, item: SearchValidationPipelineDescriptor) -> SearchValidationPipelineDescriptor:
        """Register InvertedPosting descriptor inside Search validation_pipeline."""
        uid = item.search_uid
        self._search_validation_pipeline_items[uid] = item
        self._search_validation_pipeline_events.append(f"SRC:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_tf_idf_vector_src(self) -> Dict[str, Any]:
        """Summarize bm25_score and edit_dist across registered TfIdfVector records."""
        items = list(self._search_validation_pipeline_items.values())
        if not items:
            return {"domain": "search", "archetype": "validation_pipeline", "count": 0, "bm25_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "bm25_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "edit_dist", 0.0) for it in items) / len(items)
        return {
            "domain": "search",
            "archetype": "validation_pipeline",
            "count": len(items),
            "bm25_score_avg": round(avg_m0, 4),
            "edit_dist_avg": round(avg_m1, 4),
        }

@dataclass
class SearchValidationPipelineInvertedPostingRecord:
    """Business Invariant Validator record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_vapi_stage: str = "TOKENIZED"
    bm25_score_vapi: float = 20.6
    src_vapi_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "vapi", "inverted_posting"])
    src_vapi_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_vapi(self, weight: float = 1.01) -> float:
        """Evaluate vapi weighted bm25_score score for InvertedPosting."""
        src_vapi_invert_raw = (self.bm25_score_vapi * weight) + 3.6
        src_vapi_invert_clamped = max(17.0, min(91.0, src_vapi_invert_raw))
        return round(src_vapi_invert_clamped, 4)

    def validate_inverted_posting_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting validation_pipeline invariants and bm25_score bounds [17.0, 91.0]."""
        src_vapi_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_vapi_invert_issues.append("SRC-vapi-01: missing inverted_posting_id")
        if self.bm25_score_vapi < 17.0 or self.bm25_score_vapi > 91.0:
            src_vapi_invert_issues.append(f"SRC-vapi-01: bm25_score={self.bm25_score_vapi} outside [17.0, 91.0]")
        if self.search_vapi_stage not in SRC_VALIDATION_PIPELINE_STATES:
            src_vapi_invert_issues.append(f"SRC-vapi-01: invalid stage {self.search_vapi_stage}")
        return len(src_vapi_invert_issues) == 0, src_vapi_invert_issues


class SearchValidationPipelineInvertedPostingProcessor:
    """Business Invariant Validator processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 91
    SRC_INVERTED_POSTING_FACTOR = 1.01

    def __init__(self):
        self._src_vapi_invert_registry: Dict[str, SearchValidationPipelineInvertedPostingRecord] = {}
        self._src_vapi_invert_audit: List[str] = []

    def upsert_inverted_posting_vapi(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchValidationPipelineInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in validation_pipeline."""
        src_vapi_invert_rec = SearchValidationPipelineInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_vapi_stage=stage,
            bm25_score_vapi=float(value),
        )
        self._src_vapi_invert_registry[rec_id] = src_vapi_invert_rec
        self._src_vapi_invert_audit.append(f"SRC:vapi:InvertedPosting:{rec_id}={value:.2f}")
        return src_vapi_invert_rec

    def entropy_inverted_posting_buckets(self, src_vapi_invert_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for InvertedPosting."""
        if not src_vapi_invert_points:
            return {"entity": "InvertedPosting", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        src_vapi_invert_lo, src_vapi_invert_hi = min(src_vapi_invert_points), max(src_vapi_invert_points)
        src_vapi_invert_span = (src_vapi_invert_hi - src_vapi_invert_lo) or 1.0
        src_vapi_invert_hist = [0] * bins
        for src_vapi_invert_p in src_vapi_invert_points:
            src_vapi_invert_bi = min(bins - 1, int(((src_vapi_invert_p - src_vapi_invert_lo) / src_vapi_invert_span) * bins))
            src_vapi_invert_hist[src_vapi_invert_bi] += 1
        src_vapi_invert_tot = float(len(src_vapi_invert_points))
        src_vapi_invert_ent = -sum((c / src_vapi_invert_tot) * math.log2(c / src_vapi_invert_tot) for c in src_vapi_invert_hist if c > 0)
        return {
            "entity": "InvertedPosting",
            "bins": src_vapi_invert_hist,
            "entropy": round(src_vapi_invert_ent, 4),
        }

    def filter_inverted_posting_above_vapi(self, min_bm25_score: float = 17.0) -> List[SearchValidationPipelineInvertedPostingRecord]:
        """Return InvertedPosting records in validation_pipeline where bm25_score_vapi >= threshold."""
        return [r for r in self._src_vapi_invert_registry.values() if r.bm25_score_vapi >= min_bm25_score]

    def export_inverted_posting_snapshot_vapi(self) -> str:
        """Serialize InvertedPosting validation_pipeline registry state as JSON snapshot."""
        src_vapi_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_vapi_stage,
                "bm25_score": r.bm25_score_vapi,
                "score": r.compute_inverted_posting_score_vapi(),
            }
            for r in self._src_vapi_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "validation_pipeline", "entity": "InvertedPosting", "rows": src_vapi_invert_rows}, indent=2)

@dataclass
class SearchValidationPipelineTfIdfVectorRecord:
    """Business Invariant Validator record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_vapi_stage: str = "INDEXED"
    edit_dist_vapi: float = 3.1
    src_vapi_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "vapi", "tf_idf_vector"])
    src_vapi_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_vapi(self, weight: float = 1.18) -> float:
        """Evaluate vapi weighted edit_dist score for TfIdfVector."""
        src_vapi_tf_idf_raw = (self.edit_dist_vapi * weight) + 0.1
        src_vapi_tf_idf_clamped = max(3.0, min(120.0, src_vapi_tf_idf_raw))
        return round(src_vapi_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector validation_pipeline invariants and edit_dist bounds [3.0, 120.0]."""
        src_vapi_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_vapi_tf_idf_issues.append("SRC-vapi-02: missing tf_idf_vector_id")
        if self.edit_dist_vapi < 3.0 or self.edit_dist_vapi > 120.0:
            src_vapi_tf_idf_issues.append(f"SRC-vapi-02: edit_dist={self.edit_dist_vapi} outside [3.0, 120.0]")
        if self.search_vapi_stage not in SRC_VALIDATION_PIPELINE_STATES:
            src_vapi_tf_idf_issues.append(f"SRC-vapi-02: invalid stage {self.search_vapi_stage}")
        return len(src_vapi_tf_idf_issues) == 0, src_vapi_tf_idf_issues


class SearchValidationPipelineTfIdfVectorProcessor:
    """Business Invariant Validator processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 120
    SRC_TF_IDF_VECTOR_FACTOR = 1.18

    def __init__(self):
        self._src_vapi_tf_idf_registry: Dict[str, SearchValidationPipelineTfIdfVectorRecord] = {}
        self._src_vapi_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_vapi(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchValidationPipelineTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in validation_pipeline."""
        src_vapi_tf_idf_rec = SearchValidationPipelineTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_vapi_stage=stage,
            edit_dist_vapi=float(value),
        )
        self._src_vapi_tf_idf_registry[rec_id] = src_vapi_tf_idf_rec
        self._src_vapi_tf_idf_audit.append(f"SRC:vapi:TfIdfVector:{rec_id}={value:.2f}")
        return src_vapi_tf_idf_rec

    def evaluate_tf_idf_vector_cohort(self, src_vapi_tf_idf_samples: List[float]) -> Dict[str, Any]:
        """Compute TfIdfVector cohort dispersion and z-score outlier count."""
        if not src_vapi_tf_idf_samples:
            return {"entity": "TfIdfVector", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        src_vapi_tf_idf_scaled = [round((v * self.SRC_TF_IDF_VECTOR_FACTOR) + 0.1, 4) for v in src_vapi_tf_idf_samples]
        src_vapi_tf_idf_n = len(src_vapi_tf_idf_scaled)
        src_vapi_tf_idf_mean = sum(src_vapi_tf_idf_scaled) / float(src_vapi_tf_idf_n)
        src_vapi_tf_idf_var = sum((x - src_vapi_tf_idf_mean) ** 2 for x in src_vapi_tf_idf_scaled) / float(src_vapi_tf_idf_n)
        src_vapi_tf_idf_std = math.sqrt(src_vapi_tf_idf_var) or 1e-6
        src_vapi_tf_idf_outliers = sum(1 for x in src_vapi_tf_idf_scaled if abs(x - src_vapi_tf_idf_mean) > 2.0 * src_vapi_tf_idf_std)
        return {
            "entity": "TfIdfVector",
            "metric": "edit_dist",
            "count": src_vapi_tf_idf_n,
            "mean": round(src_vapi_tf_idf_mean, 4),
            "std_dev": round(src_vapi_tf_idf_std, 4),
            "outliers": src_vapi_tf_idf_outliers,
        }

    def filter_tf_idf_vector_above_vapi(self, min_edit_dist: float = 6.5) -> List[SearchValidationPipelineTfIdfVectorRecord]:
        """Return TfIdfVector records in validation_pipeline where edit_dist_vapi >= threshold."""
        return [r for r in self._src_vapi_tf_idf_registry.values() if r.edit_dist_vapi >= min_edit_dist]

    def export_tf_idf_vector_snapshot_vapi(self) -> str:
        """Serialize TfIdfVector validation_pipeline registry state as JSON snapshot."""
        src_vapi_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_vapi_stage,
                "edit_dist": r.edit_dist_vapi,
                "score": r.compute_tf_idf_vector_score_vapi(),
            }
            for r in self._src_vapi_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "validation_pipeline", "entity": "TfIdfVector", "rows": src_vapi_tf_idf_rows}, indent=2)

@dataclass
class SearchValidationPipelineFuzzyTriGramRecord:
    """Business Invariant Validator record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_vapi_stage: str = "RANKED"
    query_ms_vapi: float = 15.3
    src_vapi_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "vapi", "fuzzy_tri_gram"])
    src_vapi_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_vapi(self, weight: float = 1.35) -> float:
        """Evaluate vapi weighted query_ms score for FuzzyTriGram."""
        src_vapi_fuzzy__raw = (self.query_ms_vapi * weight) + 1.3
        src_vapi_fuzzy__clamped = max(14.0, min(149.0, src_vapi_fuzzy__raw))
        return round(src_vapi_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram validation_pipeline invariants and query_ms bounds [14.0, 149.0]."""
        src_vapi_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_vapi_fuzzy__issues.append("SRC-vapi-03: missing fuzzy_tri_gram_id")
        if self.query_ms_vapi < 14.0 or self.query_ms_vapi > 149.0:
            src_vapi_fuzzy__issues.append(f"SRC-vapi-03: query_ms={self.query_ms_vapi} outside [14.0, 149.0]")
        if self.search_vapi_stage not in SRC_VALIDATION_PIPELINE_STATES:
            src_vapi_fuzzy__issues.append(f"SRC-vapi-03: invalid stage {self.search_vapi_stage}")
        return len(src_vapi_fuzzy__issues) == 0, src_vapi_fuzzy__issues


class SearchValidationPipelineFuzzyTriGramProcessor:
    """Business Invariant Validator processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 149
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.35

    def __init__(self):
        self._src_vapi_fuzzy__registry: Dict[str, SearchValidationPipelineFuzzyTriGramRecord] = {}
        self._src_vapi_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_vapi(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchValidationPipelineFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in validation_pipeline."""
        src_vapi_fuzzy__rec = SearchValidationPipelineFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_vapi_stage=stage,
            query_ms_vapi=float(value),
        )
        self._src_vapi_fuzzy__registry[rec_id] = src_vapi_fuzzy__rec
        self._src_vapi_fuzzy__audit.append(f"SRC:vapi:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_vapi_fuzzy__rec

    def smooth_fuzzy_tri_gram_series(self, src_vapi_fuzzy__series: List[float], alpha: float = 0.58) -> Dict[str, Any]:
        """Apply exponential smoothing over FuzzyTriGram query_ms time series."""
        if not src_vapi_fuzzy__series:
            return {"entity": "FuzzyTriGram", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        src_vapi_fuzzy__ema = src_vapi_fuzzy__series[0] * self.SRC_FUZZY_TRI_GRAM_FACTOR
        src_vapi_fuzzy__prev = src_vapi_fuzzy__ema
        for src_vapi_fuzzy__pt in src_vapi_fuzzy__series[1:]:
            src_vapi_fuzzy__prev = src_vapi_fuzzy__ema
            src_vapi_fuzzy__adj = (src_vapi_fuzzy__pt * self.SRC_FUZZY_TRI_GRAM_FACTOR) + 1.3
            src_vapi_fuzzy__ema = (alpha * src_vapi_fuzzy__adj) + ((1.0 - alpha) * src_vapi_fuzzy__ema)
        return {
            "entity": "FuzzyTriGram",
            "metric": "query_ms",
            "ema": round(src_vapi_fuzzy__ema, 4),
            "slope": round(src_vapi_fuzzy__ema - src_vapi_fuzzy__prev, 4),
        }

    def filter_fuzzy_tri_gram_above_vapi(self, min_query_ms: float = 21.0) -> List[SearchValidationPipelineFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in validation_pipeline where query_ms_vapi >= threshold."""
        return [r for r in self._src_vapi_fuzzy__registry.values() if r.query_ms_vapi >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_vapi(self) -> str:
        """Serialize FuzzyTriGram validation_pipeline registry state as JSON snapshot."""
        src_vapi_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_vapi_stage,
                "query_ms": r.query_ms_vapi,
                "score": r.compute_fuzzy_tri_gram_score_vapi(),
            }
            for r in self._src_vapi_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "validation_pipeline", "entity": "FuzzyTriGram", "rows": src_vapi_fuzzy__rows}, indent=2)

@dataclass
class SearchValidationPipelineFacetBucketRecord:
    """Business Invariant Validator record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_vapi_stage: str = "CACHED"
    recall_pct_vapi: float = 27.5
    src_vapi_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "vapi", "facet_bucket"])
    src_vapi_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_vapi(self, weight: float = 1.52) -> float:
        """Evaluate vapi weighted recall_pct score for FacetBucket."""
        src_vapi_facet__raw = (self.recall_pct_vapi * weight) + 2.5
        src_vapi_facet__clamped = max(25.0, min(178.0, src_vapi_facet__raw))
        return round(src_vapi_facet__clamped, 4)

    def validate_facet_bucket_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket validation_pipeline invariants and recall_pct bounds [25.0, 178.0]."""
        src_vapi_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_vapi_facet__issues.append("SRC-vapi-04: missing facet_bucket_id")
        if self.recall_pct_vapi < 25.0 or self.recall_pct_vapi > 178.0:
            src_vapi_facet__issues.append(f"SRC-vapi-04: recall_pct={self.recall_pct_vapi} outside [25.0, 178.0]")
        if self.search_vapi_stage not in SRC_VALIDATION_PIPELINE_STATES:
            src_vapi_facet__issues.append(f"SRC-vapi-04: invalid stage {self.search_vapi_stage}")
        return len(src_vapi_facet__issues) == 0, src_vapi_facet__issues


class SearchValidationPipelineFacetBucketProcessor:
    """Business Invariant Validator processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 178
    SRC_FACET_BUCKET_FACTOR = 1.52

    def __init__(self):
        self._src_vapi_facet__registry: Dict[str, SearchValidationPipelineFacetBucketRecord] = {}
        self._src_vapi_facet__audit: List[str] = []

    def upsert_facet_bucket_vapi(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchValidationPipelineFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in validation_pipeline."""
        src_vapi_facet__rec = SearchValidationPipelineFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_vapi_stage=stage,
            recall_pct_vapi=float(value),
        )
        self._src_vapi_facet__registry[rec_id] = src_vapi_facet__rec
        self._src_vapi_facet__audit.append(f"SRC:vapi:FacetBucket:{rec_id}={value:.2f}")
        return src_vapi_facet__rec

    def quantiles_facet_bucket_band(self, src_vapi_facet__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FacetBucket recall_pct."""
        if not src_vapi_facet__values:
            return {"entity": "FacetBucket", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_vapi_facet__sorted = sorted(round(v * self.SRC_FACET_BUCKET_FACTOR + 2.5, 4) for v in src_vapi_facet__values)
        src_vapi_facet__k = len(src_vapi_facet__sorted) - 1
        src_vapi_facet__p25 = src_vapi_facet__sorted[int(0.25 * src_vapi_facet__k)]
        src_vapi_facet__p50 = src_vapi_facet__sorted[int(0.50 * src_vapi_facet__k)]
        src_vapi_facet__p90 = src_vapi_facet__sorted[int(0.90 * src_vapi_facet__k)]
        return {
            "entity": "FacetBucket",
            "metric": "recall_pct",
            "p25": src_vapi_facet__p25,
            "p50": src_vapi_facet__p50,
            "p90": src_vapi_facet__p90,
        }

    def filter_facet_bucket_above_vapi(self, min_recall_pct: float = 35.5) -> List[SearchValidationPipelineFacetBucketRecord]:
        """Return FacetBucket records in validation_pipeline where recall_pct_vapi >= threshold."""
        return [r for r in self._src_vapi_facet__registry.values() if r.recall_pct_vapi >= min_recall_pct]

    def export_facet_bucket_snapshot_vapi(self) -> str:
        """Serialize FacetBucket validation_pipeline registry state as JSON snapshot."""
        src_vapi_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_vapi_stage,
                "recall_pct": r.recall_pct_vapi,
                "score": r.compute_facet_bucket_score_vapi(),
            }
            for r in self._src_vapi_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "validation_pipeline", "entity": "FacetBucket", "rows": src_vapi_facet__rows}, indent=2)

@dataclass
class SearchValidationPipelineRankBoosterRecord:
    """Business Invariant Validator record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_vapi_stage: str = "TOKENIZED"
    bm25_score_vapi: float = 14.7
    src_vapi_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "vapi", "rank_booster"])
    src_vapi_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_vapi(self, weight: float = 1.69) -> float:
        """Evaluate vapi weighted bm25_score score for RankBooster."""
        src_vapi_rank_b_raw = (self.bm25_score_vapi * weight) + 3.7
        src_vapi_rank_b_clamped = max(11.0, min(57.0, src_vapi_rank_b_raw))
        return round(src_vapi_rank_b_clamped, 4)

    def validate_rank_booster_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster validation_pipeline invariants and bm25_score bounds [11.0, 57.0]."""
        src_vapi_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_vapi_rank_b_issues.append("SRC-vapi-05: missing rank_booster_id")
        if self.bm25_score_vapi < 11.0 or self.bm25_score_vapi > 57.0:
            src_vapi_rank_b_issues.append(f"SRC-vapi-05: bm25_score={self.bm25_score_vapi} outside [11.0, 57.0]")
        if self.search_vapi_stage not in SRC_VALIDATION_PIPELINE_STATES:
            src_vapi_rank_b_issues.append(f"SRC-vapi-05: invalid stage {self.search_vapi_stage}")
        return len(src_vapi_rank_b_issues) == 0, src_vapi_rank_b_issues


class SearchValidationPipelineRankBoosterProcessor:
    """Business Invariant Validator processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 57
    SRC_RANK_BOOSTER_FACTOR = 1.69

    def __init__(self):
        self._src_vapi_rank_b_registry: Dict[str, SearchValidationPipelineRankBoosterRecord] = {}
        self._src_vapi_rank_b_audit: List[str] = []

    def upsert_rank_booster_vapi(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchValidationPipelineRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in validation_pipeline."""
        src_vapi_rank_b_rec = SearchValidationPipelineRankBoosterRecord(
            rank_booster_id=rec_id,
            search_vapi_stage=stage,
            bm25_score_vapi=float(value),
        )
        self._src_vapi_rank_b_registry[rec_id] = src_vapi_rank_b_rec
        self._src_vapi_rank_b_audit.append(f"SRC:vapi:RankBooster:{rec_id}={value:.2f}")
        return src_vapi_rank_b_rec

    def audit_rank_booster_drift(self, src_vapi_rank_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RankBooster threshold drift and integrity digest."""
        src_vapi_rank_b_breaches = [x for x in src_vapi_rank_b_obs if x < 11.0 or x > 57.0]
        src_vapi_rank_b_digest_src = f"SRC:vapi:RankBooster:{len(src_vapi_rank_b_obs)}:{len(src_vapi_rank_b_breaches)}"
        src_vapi_rank_b_digest = hashlib.sha256(src_vapi_rank_b_digest_src.encode("utf-8")).hexdigest()[:16]
        src_vapi_rank_b_ratio = round(len(src_vapi_rank_b_breaches) / float(len(src_vapi_rank_b_obs)), 4) if src_vapi_rank_b_obs else 0.0
        return {
            "entity": "RankBooster",
            "total": len(src_vapi_rank_b_obs),
            "breaches": len(src_vapi_rank_b_breaches),
            "breach_ratio": src_vapi_rank_b_ratio,
            "digest": src_vapi_rank_b_digest,
        }

    def filter_rank_booster_above_vapi(self, min_bm25_score: float = 25.0) -> List[SearchValidationPipelineRankBoosterRecord]:
        """Return RankBooster records in validation_pipeline where bm25_score_vapi >= threshold."""
        return [r for r in self._src_vapi_rank_b_registry.values() if r.bm25_score_vapi >= min_bm25_score]

    def export_rank_booster_snapshot_vapi(self) -> str:
        """Serialize RankBooster validation_pipeline registry state as JSON snapshot."""
        src_vapi_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_vapi_stage,
                "bm25_score": r.bm25_score_vapi,
                "score": r.compute_rank_booster_score_vapi(),
            }
            for r in self._src_vapi_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "validation_pipeline", "entity": "RankBooster", "rows": src_vapi_rank_b_rows}, indent=2)

@dataclass
class SearchValidationPipelineQueryAstRecord:
    """Business Invariant Validator record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_vapi_stage: str = "INDEXED"
    edit_dist_vapi: float = 22.2
    src_vapi_query__tags: List[str] = field(default_factory=lambda: ["SRC", "vapi", "query_ast"])
    src_vapi_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_vapi(self, weight: float = 1.01) -> float:
        """Evaluate vapi weighted edit_dist score for QueryAst."""
        src_vapi_query__raw = (self.edit_dist_vapi * weight) + 0.2
        src_vapi_query__clamped = max(22.0, min(86.0, src_vapi_query__raw))
        return round(src_vapi_query__clamped, 4)

    def validate_query_ast_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst validation_pipeline invariants and edit_dist bounds [22.0, 86.0]."""
        src_vapi_query__issues: List[str] = []
        if not self.query_ast_id:
            src_vapi_query__issues.append("SRC-vapi-06: missing query_ast_id")
        if self.edit_dist_vapi < 22.0 or self.edit_dist_vapi > 86.0:
            src_vapi_query__issues.append(f"SRC-vapi-06: edit_dist={self.edit_dist_vapi} outside [22.0, 86.0]")
        if self.search_vapi_stage not in SRC_VALIDATION_PIPELINE_STATES:
            src_vapi_query__issues.append(f"SRC-vapi-06: invalid stage {self.search_vapi_stage}")
        return len(src_vapi_query__issues) == 0, src_vapi_query__issues


class SearchValidationPipelineQueryAstProcessor:
    """Business Invariant Validator processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 86
    SRC_QUERY_AST_FACTOR = 1.01

    def __init__(self):
        self._src_vapi_query__registry: Dict[str, SearchValidationPipelineQueryAstRecord] = {}
        self._src_vapi_query__audit: List[str] = []

    def upsert_query_ast_vapi(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchValidationPipelineQueryAstRecord:
        """Create or update QueryAst record with edit_dist in validation_pipeline."""
        src_vapi_query__rec = SearchValidationPipelineQueryAstRecord(
            query_ast_id=rec_id,
            search_vapi_stage=stage,
            edit_dist_vapi=float(value),
        )
        self._src_vapi_query__registry[rec_id] = src_vapi_query__rec
        self._src_vapi_query__audit.append(f"SRC:vapi:QueryAst:{rec_id}={value:.2f}")
        return src_vapi_query__rec

    def entropy_query_ast_buckets(self, src_vapi_query__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QueryAst."""
        if not src_vapi_query__points:
            return {"entity": "QueryAst", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        src_vapi_query__lo, src_vapi_query__hi = min(src_vapi_query__points), max(src_vapi_query__points)
        src_vapi_query__span = (src_vapi_query__hi - src_vapi_query__lo) or 1.0
        src_vapi_query__hist = [0] * bins
        for src_vapi_query__p in src_vapi_query__points:
            src_vapi_query__bi = min(bins - 1, int(((src_vapi_query__p - src_vapi_query__lo) / src_vapi_query__span) * bins))
            src_vapi_query__hist[src_vapi_query__bi] += 1
        src_vapi_query__tot = float(len(src_vapi_query__points))
        src_vapi_query__ent = -sum((c / src_vapi_query__tot) * math.log2(c / src_vapi_query__tot) for c in src_vapi_query__hist if c > 0)
        return {
            "entity": "QueryAst",
            "bins": src_vapi_query__hist,
            "entropy": round(src_vapi_query__ent, 4),
        }

    def filter_query_ast_above_vapi(self, min_edit_dist: float = 39.5) -> List[SearchValidationPipelineQueryAstRecord]:
        """Return QueryAst records in validation_pipeline where edit_dist_vapi >= threshold."""
        return [r for r in self._src_vapi_query__registry.values() if r.edit_dist_vapi >= min_edit_dist]

    def export_query_ast_snapshot_vapi(self) -> str:
        """Serialize QueryAst validation_pipeline registry state as JSON snapshot."""
        src_vapi_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_vapi_stage,
                "edit_dist": r.edit_dist_vapi,
                "score": r.compute_query_ast_score_vapi(),
            }
            for r in self._src_vapi_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "validation_pipeline", "entity": "QueryAst", "rows": src_vapi_query__rows}, indent=2)
