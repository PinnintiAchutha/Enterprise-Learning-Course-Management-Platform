"""Enterprise LMS Search: ETL Data Transformer.

Domain Code: SRC | Module: search.data_transformer
Implements field normalization, enrichment mapping, and schema projection for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_DATA_TRANSFORMER_VERSION = "2.6.8"
SRC_DATA_TRANSFORMER_SEED = 348
SRC_DATA_TRANSFORMER_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_DATA_TRANSFORMER_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchDataTransformerDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.73
    edit_dist: float = 1.9
    query_ms: float = 88.0
    recall_pct: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["search", "src", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_data_transformer_348"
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

class SearchDataTransformerService:
    """Specialized ETL Data Transformer controller for Search (SRC)."""

    def __init__(self, capacity: int = 448):
        self.capacity = capacity
        self._search_data_transformer_items: Dict[str, SearchDataTransformerDescriptor] = {}
        self._search_data_transformer_events: List[str] = []

    def register_inverted_posting_src(self, item: SearchDataTransformerDescriptor) -> SearchDataTransformerDescriptor:
        """Register InvertedPosting descriptor inside Search data_transformer."""
        uid = item.search_uid
        self._search_data_transformer_items[uid] = item
        self._search_data_transformer_events.append(f"SRC:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_tf_idf_vector_src(self) -> Dict[str, Any]:
        """Summarize bm25_score and edit_dist across registered TfIdfVector records."""
        items = list(self._search_data_transformer_items.values())
        if not items:
            return {"domain": "search", "archetype": "data_transformer", "count": 0, "bm25_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "bm25_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "edit_dist", 0.0) for it in items) / len(items)
        return {
            "domain": "search",
            "archetype": "data_transformer",
            "count": len(items),
            "bm25_score_avg": round(avg_m0, 4),
            "edit_dist_avg": round(avg_m1, 4),
        }

@dataclass
class SearchDataTransformerInvertedPostingRecord:
    """ETL Data Transformer record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_datr_stage: str = "TOKENIZED"
    bm25_score_datr: float = 25.0
    src_datr_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "datr", "inverted_posting"])
    src_datr_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_datr(self, weight: float = 1.08) -> float:
        """Evaluate datr weighted bm25_score score for InvertedPosting."""
        src_datr_invert_raw = (self.bm25_score_datr * weight) + 1.0
        src_datr_invert_clamped = max(24.0, min(98.0, src_datr_invert_raw))
        return round(src_datr_invert_clamped, 4)

    def validate_inverted_posting_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting data_transformer invariants and bm25_score bounds [24.0, 98.0]."""
        src_datr_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_datr_invert_issues.append("SRC-datr-01: missing inverted_posting_id")
        if self.bm25_score_datr < 24.0 or self.bm25_score_datr > 98.0:
            src_datr_invert_issues.append(f"SRC-datr-01: bm25_score={self.bm25_score_datr} outside [24.0, 98.0]")
        if self.search_datr_stage not in SRC_DATA_TRANSFORMER_STATES:
            src_datr_invert_issues.append(f"SRC-datr-01: invalid stage {self.search_datr_stage}")
        return len(src_datr_invert_issues) == 0, src_datr_invert_issues


class SearchDataTransformerInvertedPostingProcessor:
    """ETL Data Transformer processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 98
    SRC_INVERTED_POSTING_FACTOR = 1.08

    def __init__(self):
        self._src_datr_invert_registry: Dict[str, SearchDataTransformerInvertedPostingRecord] = {}
        self._src_datr_invert_audit: List[str] = []

    def upsert_inverted_posting_datr(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchDataTransformerInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in data_transformer."""
        src_datr_invert_rec = SearchDataTransformerInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_datr_stage=stage,
            bm25_score_datr=float(value),
        )
        self._src_datr_invert_registry[rec_id] = src_datr_invert_rec
        self._src_datr_invert_audit.append(f"SRC:datr:InvertedPosting:{rec_id}={value:.2f}")
        return src_datr_invert_rec

    def evaluate_inverted_posting_cohort(self, src_datr_invert_samples: List[float]) -> Dict[str, Any]:
        """Compute InvertedPosting cohort dispersion and z-score outlier count."""
        if not src_datr_invert_samples:
            return {"entity": "InvertedPosting", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        src_datr_invert_scaled = [round((v * self.SRC_INVERTED_POSTING_FACTOR) + 1.0, 4) for v in src_datr_invert_samples]
        src_datr_invert_n = len(src_datr_invert_scaled)
        src_datr_invert_mean = sum(src_datr_invert_scaled) / float(src_datr_invert_n)
        src_datr_invert_var = sum((x - src_datr_invert_mean) ** 2 for x in src_datr_invert_scaled) / float(src_datr_invert_n)
        src_datr_invert_std = math.sqrt(src_datr_invert_var) or 1e-6
        src_datr_invert_outliers = sum(1 for x in src_datr_invert_scaled if abs(x - src_datr_invert_mean) > 2.0 * src_datr_invert_std)
        return {
            "entity": "InvertedPosting",
            "metric": "bm25_score",
            "count": src_datr_invert_n,
            "mean": round(src_datr_invert_mean, 4),
            "std_dev": round(src_datr_invert_std, 4),
            "outliers": src_datr_invert_outliers,
        }

    def filter_inverted_posting_above_datr(self, min_bm25_score: float = 24.0) -> List[SearchDataTransformerInvertedPostingRecord]:
        """Return InvertedPosting records in data_transformer where bm25_score_datr >= threshold."""
        return [r for r in self._src_datr_invert_registry.values() if r.bm25_score_datr >= min_bm25_score]

    def export_inverted_posting_snapshot_datr(self) -> str:
        """Serialize InvertedPosting data_transformer registry state as JSON snapshot."""
        src_datr_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_datr_stage,
                "bm25_score": r.bm25_score_datr,
                "score": r.compute_inverted_posting_score_datr(),
            }
            for r in self._src_datr_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "data_transformer", "entity": "InvertedPosting", "rows": src_datr_invert_rows}, indent=2)

@dataclass
class SearchDataTransformerTfIdfVectorRecord:
    """ETL Data Transformer record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_datr_stage: str = "INDEXED"
    edit_dist_datr: float = 12.9
    src_datr_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "datr", "tf_idf_vector"])
    src_datr_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_datr(self, weight: float = 1.25) -> float:
        """Evaluate datr weighted edit_dist score for TfIdfVector."""
        src_datr_tf_idf_raw = (self.edit_dist_datr * weight) + 2.9
        src_datr_tf_idf_clamped = max(10.0, min(127.0, src_datr_tf_idf_raw))
        return round(src_datr_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector data_transformer invariants and edit_dist bounds [10.0, 127.0]."""
        src_datr_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_datr_tf_idf_issues.append("SRC-datr-02: missing tf_idf_vector_id")
        if self.edit_dist_datr < 10.0 or self.edit_dist_datr > 127.0:
            src_datr_tf_idf_issues.append(f"SRC-datr-02: edit_dist={self.edit_dist_datr} outside [10.0, 127.0]")
        if self.search_datr_stage not in SRC_DATA_TRANSFORMER_STATES:
            src_datr_tf_idf_issues.append(f"SRC-datr-02: invalid stage {self.search_datr_stage}")
        return len(src_datr_tf_idf_issues) == 0, src_datr_tf_idf_issues


class SearchDataTransformerTfIdfVectorProcessor:
    """ETL Data Transformer processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 127
    SRC_TF_IDF_VECTOR_FACTOR = 1.25

    def __init__(self):
        self._src_datr_tf_idf_registry: Dict[str, SearchDataTransformerTfIdfVectorRecord] = {}
        self._src_datr_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_datr(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchDataTransformerTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in data_transformer."""
        src_datr_tf_idf_rec = SearchDataTransformerTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_datr_stage=stage,
            edit_dist_datr=float(value),
        )
        self._src_datr_tf_idf_registry[rec_id] = src_datr_tf_idf_rec
        self._src_datr_tf_idf_audit.append(f"SRC:datr:TfIdfVector:{rec_id}={value:.2f}")
        return src_datr_tf_idf_rec

    def smooth_tf_idf_vector_series(self, src_datr_tf_idf_series: List[float], alpha: float = 0.64) -> Dict[str, Any]:
        """Apply exponential smoothing over TfIdfVector edit_dist time series."""
        if not src_datr_tf_idf_series:
            return {"entity": "TfIdfVector", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        src_datr_tf_idf_ema = src_datr_tf_idf_series[0] * self.SRC_TF_IDF_VECTOR_FACTOR
        src_datr_tf_idf_prev = src_datr_tf_idf_ema
        for src_datr_tf_idf_pt in src_datr_tf_idf_series[1:]:
            src_datr_tf_idf_prev = src_datr_tf_idf_ema
            src_datr_tf_idf_adj = (src_datr_tf_idf_pt * self.SRC_TF_IDF_VECTOR_FACTOR) + 2.9
            src_datr_tf_idf_ema = (alpha * src_datr_tf_idf_adj) + ((1.0 - alpha) * src_datr_tf_idf_ema)
        return {
            "entity": "TfIdfVector",
            "metric": "edit_dist",
            "ema": round(src_datr_tf_idf_ema, 4),
            "slope": round(src_datr_tf_idf_ema - src_datr_tf_idf_prev, 4),
        }

    def filter_tf_idf_vector_above_datr(self, min_edit_dist: float = 13.5) -> List[SearchDataTransformerTfIdfVectorRecord]:
        """Return TfIdfVector records in data_transformer where edit_dist_datr >= threshold."""
        return [r for r in self._src_datr_tf_idf_registry.values() if r.edit_dist_datr >= min_edit_dist]

    def export_tf_idf_vector_snapshot_datr(self) -> str:
        """Serialize TfIdfVector data_transformer registry state as JSON snapshot."""
        src_datr_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_datr_stage,
                "edit_dist": r.edit_dist_datr,
                "score": r.compute_tf_idf_vector_score_datr(),
            }
            for r in self._src_datr_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "data_transformer", "entity": "TfIdfVector", "rows": src_datr_tf_idf_rows}, indent=2)

@dataclass
class SearchDataTransformerFuzzyTriGramRecord:
    """ETL Data Transformer record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_datr_stage: str = "RANKED"
    query_ms_datr: float = 21.1
    src_datr_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "datr", "fuzzy_tri_gram"])
    src_datr_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_datr(self, weight: float = 1.42) -> float:
        """Evaluate datr weighted query_ms score for FuzzyTriGram."""
        src_datr_fuzzy__raw = (self.query_ms_datr * weight) + 0.1
        src_datr_fuzzy__clamped = max(21.0, min(156.0, src_datr_fuzzy__raw))
        return round(src_datr_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram data_transformer invariants and query_ms bounds [21.0, 156.0]."""
        src_datr_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_datr_fuzzy__issues.append("SRC-datr-03: missing fuzzy_tri_gram_id")
        if self.query_ms_datr < 21.0 or self.query_ms_datr > 156.0:
            src_datr_fuzzy__issues.append(f"SRC-datr-03: query_ms={self.query_ms_datr} outside [21.0, 156.0]")
        if self.search_datr_stage not in SRC_DATA_TRANSFORMER_STATES:
            src_datr_fuzzy__issues.append(f"SRC-datr-03: invalid stage {self.search_datr_stage}")
        return len(src_datr_fuzzy__issues) == 0, src_datr_fuzzy__issues


class SearchDataTransformerFuzzyTriGramProcessor:
    """ETL Data Transformer processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 156
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.42

    def __init__(self):
        self._src_datr_fuzzy__registry: Dict[str, SearchDataTransformerFuzzyTriGramRecord] = {}
        self._src_datr_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_datr(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchDataTransformerFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in data_transformer."""
        src_datr_fuzzy__rec = SearchDataTransformerFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_datr_stage=stage,
            query_ms_datr=float(value),
        )
        self._src_datr_fuzzy__registry[rec_id] = src_datr_fuzzy__rec
        self._src_datr_fuzzy__audit.append(f"SRC:datr:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_datr_fuzzy__rec

    def quantiles_fuzzy_tri_gram_band(self, src_datr_fuzzy__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FuzzyTriGram query_ms."""
        if not src_datr_fuzzy__values:
            return {"entity": "FuzzyTriGram", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_datr_fuzzy__sorted = sorted(round(v * self.SRC_FUZZY_TRI_GRAM_FACTOR + 0.1, 4) for v in src_datr_fuzzy__values)
        src_datr_fuzzy__k = len(src_datr_fuzzy__sorted) - 1
        src_datr_fuzzy__p25 = src_datr_fuzzy__sorted[int(0.25 * src_datr_fuzzy__k)]
        src_datr_fuzzy__p50 = src_datr_fuzzy__sorted[int(0.50 * src_datr_fuzzy__k)]
        src_datr_fuzzy__p90 = src_datr_fuzzy__sorted[int(0.90 * src_datr_fuzzy__k)]
        return {
            "entity": "FuzzyTriGram",
            "metric": "query_ms",
            "p25": src_datr_fuzzy__p25,
            "p50": src_datr_fuzzy__p50,
            "p90": src_datr_fuzzy__p90,
        }

    def filter_fuzzy_tri_gram_above_datr(self, min_query_ms: float = 28.0) -> List[SearchDataTransformerFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in data_transformer where query_ms_datr >= threshold."""
        return [r for r in self._src_datr_fuzzy__registry.values() if r.query_ms_datr >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_datr(self) -> str:
        """Serialize FuzzyTriGram data_transformer registry state as JSON snapshot."""
        src_datr_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_datr_stage,
                "query_ms": r.query_ms_datr,
                "score": r.compute_fuzzy_tri_gram_score_datr(),
            }
            for r in self._src_datr_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "data_transformer", "entity": "FuzzyTriGram", "rows": src_datr_fuzzy__rows}, indent=2)

@dataclass
class SearchDataTransformerFacetBucketRecord:
    """ETL Data Transformer record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_datr_stage: str = "CACHED"
    recall_pct_datr: float = 9.0
    src_datr_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "datr", "facet_bucket"])
    src_datr_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_datr(self, weight: float = 1.59) -> float:
        """Evaluate datr weighted recall_pct score for FacetBucket."""
        src_datr_facet__raw = (self.recall_pct_datr * weight) + 2.0
        src_datr_facet__clamped = max(7.0, min(185.0, src_datr_facet__raw))
        return round(src_datr_facet__clamped, 4)

    def validate_facet_bucket_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket data_transformer invariants and recall_pct bounds [7.0, 185.0]."""
        src_datr_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_datr_facet__issues.append("SRC-datr-04: missing facet_bucket_id")
        if self.recall_pct_datr < 7.0 or self.recall_pct_datr > 185.0:
            src_datr_facet__issues.append(f"SRC-datr-04: recall_pct={self.recall_pct_datr} outside [7.0, 185.0]")
        if self.search_datr_stage not in SRC_DATA_TRANSFORMER_STATES:
            src_datr_facet__issues.append(f"SRC-datr-04: invalid stage {self.search_datr_stage}")
        return len(src_datr_facet__issues) == 0, src_datr_facet__issues


class SearchDataTransformerFacetBucketProcessor:
    """ETL Data Transformer processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 185
    SRC_FACET_BUCKET_FACTOR = 1.59

    def __init__(self):
        self._src_datr_facet__registry: Dict[str, SearchDataTransformerFacetBucketRecord] = {}
        self._src_datr_facet__audit: List[str] = []

    def upsert_facet_bucket_datr(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchDataTransformerFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in data_transformer."""
        src_datr_facet__rec = SearchDataTransformerFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_datr_stage=stage,
            recall_pct_datr=float(value),
        )
        self._src_datr_facet__registry[rec_id] = src_datr_facet__rec
        self._src_datr_facet__audit.append(f"SRC:datr:FacetBucket:{rec_id}={value:.2f}")
        return src_datr_facet__rec

    def audit_facet_bucket_drift(self, src_datr_facet__obs: List[float]) -> Dict[str, Any]:
        """Evaluate FacetBucket threshold drift and integrity digest."""
        src_datr_facet__breaches = [x for x in src_datr_facet__obs if x < 7.0 or x > 185.0]
        src_datr_facet__digest_src = f"SRC:datr:FacetBucket:{len(src_datr_facet__obs)}:{len(src_datr_facet__breaches)}"
        src_datr_facet__digest = hashlib.sha256(src_datr_facet__digest_src.encode("utf-8")).hexdigest()[:16]
        src_datr_facet__ratio = round(len(src_datr_facet__breaches) / float(len(src_datr_facet__obs)), 4) if src_datr_facet__obs else 0.0
        return {
            "entity": "FacetBucket",
            "total": len(src_datr_facet__obs),
            "breaches": len(src_datr_facet__breaches),
            "breach_ratio": src_datr_facet__ratio,
            "digest": src_datr_facet__digest,
        }

    def filter_facet_bucket_above_datr(self, min_recall_pct: float = 17.5) -> List[SearchDataTransformerFacetBucketRecord]:
        """Return FacetBucket records in data_transformer where recall_pct_datr >= threshold."""
        return [r for r in self._src_datr_facet__registry.values() if r.recall_pct_datr >= min_recall_pct]

    def export_facet_bucket_snapshot_datr(self) -> str:
        """Serialize FacetBucket data_transformer registry state as JSON snapshot."""
        src_datr_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_datr_stage,
                "recall_pct": r.recall_pct_datr,
                "score": r.compute_facet_bucket_score_datr(),
            }
            for r in self._src_datr_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "data_transformer", "entity": "FacetBucket", "rows": src_datr_facet__rows}, indent=2)

@dataclass
class SearchDataTransformerRankBoosterRecord:
    """ETL Data Transformer record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_datr_stage: str = "TOKENIZED"
    bm25_score_datr: float = 21.9
    src_datr_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "datr", "rank_booster"])
    src_datr_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_datr(self, weight: float = 1.76) -> float:
        """Evaluate datr weighted bm25_score score for RankBooster."""
        src_datr_rank_b_raw = (self.bm25_score_datr * weight) + 3.9
        src_datr_rank_b_clamped = max(18.0, min(64.0, src_datr_rank_b_raw))
        return round(src_datr_rank_b_clamped, 4)

    def validate_rank_booster_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster data_transformer invariants and bm25_score bounds [18.0, 64.0]."""
        src_datr_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_datr_rank_b_issues.append("SRC-datr-05: missing rank_booster_id")
        if self.bm25_score_datr < 18.0 or self.bm25_score_datr > 64.0:
            src_datr_rank_b_issues.append(f"SRC-datr-05: bm25_score={self.bm25_score_datr} outside [18.0, 64.0]")
        if self.search_datr_stage not in SRC_DATA_TRANSFORMER_STATES:
            src_datr_rank_b_issues.append(f"SRC-datr-05: invalid stage {self.search_datr_stage}")
        return len(src_datr_rank_b_issues) == 0, src_datr_rank_b_issues


class SearchDataTransformerRankBoosterProcessor:
    """ETL Data Transformer processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 64
    SRC_RANK_BOOSTER_FACTOR = 1.76

    def __init__(self):
        self._src_datr_rank_b_registry: Dict[str, SearchDataTransformerRankBoosterRecord] = {}
        self._src_datr_rank_b_audit: List[str] = []

    def upsert_rank_booster_datr(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchDataTransformerRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in data_transformer."""
        src_datr_rank_b_rec = SearchDataTransformerRankBoosterRecord(
            rank_booster_id=rec_id,
            search_datr_stage=stage,
            bm25_score_datr=float(value),
        )
        self._src_datr_rank_b_registry[rec_id] = src_datr_rank_b_rec
        self._src_datr_rank_b_audit.append(f"SRC:datr:RankBooster:{rec_id}={value:.2f}")
        return src_datr_rank_b_rec

    def entropy_rank_booster_buckets(self, src_datr_rank_b_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RankBooster."""
        if not src_datr_rank_b_points:
            return {"entity": "RankBooster", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        src_datr_rank_b_lo, src_datr_rank_b_hi = min(src_datr_rank_b_points), max(src_datr_rank_b_points)
        src_datr_rank_b_span = (src_datr_rank_b_hi - src_datr_rank_b_lo) or 1.0
        src_datr_rank_b_hist = [0] * bins
        for src_datr_rank_b_p in src_datr_rank_b_points:
            src_datr_rank_b_bi = min(bins - 1, int(((src_datr_rank_b_p - src_datr_rank_b_lo) / src_datr_rank_b_span) * bins))
            src_datr_rank_b_hist[src_datr_rank_b_bi] += 1
        src_datr_rank_b_tot = float(len(src_datr_rank_b_points))
        src_datr_rank_b_ent = -sum((c / src_datr_rank_b_tot) * math.log2(c / src_datr_rank_b_tot) for c in src_datr_rank_b_hist if c > 0)
        return {
            "entity": "RankBooster",
            "bins": src_datr_rank_b_hist,
            "entropy": round(src_datr_rank_b_ent, 4),
        }

    def filter_rank_booster_above_datr(self, min_bm25_score: float = 32.0) -> List[SearchDataTransformerRankBoosterRecord]:
        """Return RankBooster records in data_transformer where bm25_score_datr >= threshold."""
        return [r for r in self._src_datr_rank_b_registry.values() if r.bm25_score_datr >= min_bm25_score]

    def export_rank_booster_snapshot_datr(self) -> str:
        """Serialize RankBooster data_transformer registry state as JSON snapshot."""
        src_datr_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_datr_stage,
                "bm25_score": r.bm25_score_datr,
                "score": r.compute_rank_booster_score_datr(),
            }
            for r in self._src_datr_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "data_transformer", "entity": "RankBooster", "rows": src_datr_rank_b_rows}, indent=2)

@dataclass
class SearchDataTransformerQueryAstRecord:
    """ETL Data Transformer record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_datr_stage: str = "INDEXED"
    edit_dist_datr: float = 5.1
    src_datr_query__tags: List[str] = field(default_factory=lambda: ["SRC", "datr", "query_ast"])
    src_datr_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_datr(self, weight: float = 1.08) -> float:
        """Evaluate datr weighted edit_dist score for QueryAst."""
        src_datr_query__raw = (self.edit_dist_datr * weight) + 1.1
        src_datr_query__clamped = max(4.0, min(93.0, src_datr_query__raw))
        return round(src_datr_query__clamped, 4)

    def validate_query_ast_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst data_transformer invariants and edit_dist bounds [4.0, 93.0]."""
        src_datr_query__issues: List[str] = []
        if not self.query_ast_id:
            src_datr_query__issues.append("SRC-datr-06: missing query_ast_id")
        if self.edit_dist_datr < 4.0 or self.edit_dist_datr > 93.0:
            src_datr_query__issues.append(f"SRC-datr-06: edit_dist={self.edit_dist_datr} outside [4.0, 93.0]")
        if self.search_datr_stage not in SRC_DATA_TRANSFORMER_STATES:
            src_datr_query__issues.append(f"SRC-datr-06: invalid stage {self.search_datr_stage}")
        return len(src_datr_query__issues) == 0, src_datr_query__issues


class SearchDataTransformerQueryAstProcessor:
    """ETL Data Transformer processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 93
    SRC_QUERY_AST_FACTOR = 1.08

    def __init__(self):
        self._src_datr_query__registry: Dict[str, SearchDataTransformerQueryAstRecord] = {}
        self._src_datr_query__audit: List[str] = []

    def upsert_query_ast_datr(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchDataTransformerQueryAstRecord:
        """Create or update QueryAst record with edit_dist in data_transformer."""
        src_datr_query__rec = SearchDataTransformerQueryAstRecord(
            query_ast_id=rec_id,
            search_datr_stage=stage,
            edit_dist_datr=float(value),
        )
        self._src_datr_query__registry[rec_id] = src_datr_query__rec
        self._src_datr_query__audit.append(f"SRC:datr:QueryAst:{rec_id}={value:.2f}")
        return src_datr_query__rec

    def evaluate_query_ast_cohort(self, src_datr_query__samples: List[float]) -> Dict[str, Any]:
        """Compute QueryAst cohort dispersion and z-score outlier count."""
        if not src_datr_query__samples:
            return {"entity": "QueryAst", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        src_datr_query__scaled = [round((v * self.SRC_QUERY_AST_FACTOR) + 1.1, 4) for v in src_datr_query__samples]
        src_datr_query__n = len(src_datr_query__scaled)
        src_datr_query__mean = sum(src_datr_query__scaled) / float(src_datr_query__n)
        src_datr_query__var = sum((x - src_datr_query__mean) ** 2 for x in src_datr_query__scaled) / float(src_datr_query__n)
        src_datr_query__std = math.sqrt(src_datr_query__var) or 1e-6
        src_datr_query__outliers = sum(1 for x in src_datr_query__scaled if abs(x - src_datr_query__mean) > 2.0 * src_datr_query__std)
        return {
            "entity": "QueryAst",
            "metric": "edit_dist",
            "count": src_datr_query__n,
            "mean": round(src_datr_query__mean, 4),
            "std_dev": round(src_datr_query__std, 4),
            "outliers": src_datr_query__outliers,
        }

    def filter_query_ast_above_datr(self, min_edit_dist: float = 21.5) -> List[SearchDataTransformerQueryAstRecord]:
        """Return QueryAst records in data_transformer where edit_dist_datr >= threshold."""
        return [r for r in self._src_datr_query__registry.values() if r.edit_dist_datr >= min_edit_dist]

    def export_query_ast_snapshot_datr(self) -> str:
        """Serialize QueryAst data_transformer registry state as JSON snapshot."""
        src_datr_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_datr_stage,
                "edit_dist": r.edit_dist_datr,
                "score": r.compute_query_ast_score_datr(),
            }
            for r in self._src_datr_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "data_transformer", "entity": "QueryAst", "rows": src_datr_query__rows}, indent=2)
