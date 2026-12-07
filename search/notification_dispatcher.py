"""Enterprise LMS Search: Alert & Notification Dispatcher.

Domain Code: SRC | Module: search.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
SRC_NOTIFICATION_DISPATCHER_SEED = 432
SRC_NOTIFICATION_DISPATCHER_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_NOTIFICATION_DISPATCHER_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchNotificationDispatcherDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.57
    edit_dist: float = 1.6
    query_ms: float = 82.0
    recall_pct: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["search", "src", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_notification_dispatcher_432"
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

class SearchNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Search (SRC)."""

    def __init__(self, capacity: int = 132):
        self.capacity = capacity
        self._search_notification_dispatcher_items: Dict[str, SearchNotificationDispatcherDescriptor] = {}
        self._search_notification_dispatcher_events: List[str] = []

    def register_inverted_posting_src(self, item: SearchNotificationDispatcherDescriptor) -> SearchNotificationDispatcherDescriptor:
        """Register InvertedPosting descriptor inside Search notification_dispatcher."""
        uid = item.search_uid
        self._search_notification_dispatcher_items[uid] = item
        self._search_notification_dispatcher_events.append(f"SRC:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_tf_idf_vector_src(self) -> Dict[str, Any]:
        """Summarize bm25_score and edit_dist across registered TfIdfVector records."""
        items = list(self._search_notification_dispatcher_items.values())
        if not items:
            return {"domain": "search", "archetype": "notification_dispatcher", "count": 0, "bm25_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "bm25_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "edit_dist", 0.0) for it in items) / len(items)
        return {
            "domain": "search",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "bm25_score_avg": round(avg_m0, 4),
            "edit_dist_avg": round(avg_m1, 4),
        }

@dataclass
class SearchNotificationDispatcherInvertedPostingRecord:
    """Alert & Notification Dispatcher record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_nodi_stage: str = "TOKENIZED"
    bm25_score_nodi: float = 10.7
    src_nodi_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "nodi", "inverted_posting"])
    src_nodi_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_nodi(self, weight: float = 1.07) -> float:
        """Evaluate nodi weighted bm25_score score for InvertedPosting."""
        src_nodi_invert_raw = (self.bm25_score_nodi * weight) + 2.7
        src_nodi_invert_clamped = max(8.0, min(182.0, src_nodi_invert_raw))
        return round(src_nodi_invert_clamped, 4)

    def validate_inverted_posting_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting notification_dispatcher invariants and bm25_score bounds [8.0, 182.0]."""
        src_nodi_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_nodi_invert_issues.append("SRC-nodi-01: missing inverted_posting_id")
        if self.bm25_score_nodi < 8.0 or self.bm25_score_nodi > 182.0:
            src_nodi_invert_issues.append(f"SRC-nodi-01: bm25_score={self.bm25_score_nodi} outside [8.0, 182.0]")
        if self.search_nodi_stage not in SRC_NOTIFICATION_DISPATCHER_STATES:
            src_nodi_invert_issues.append(f"SRC-nodi-01: invalid stage {self.search_nodi_stage}")
        return len(src_nodi_invert_issues) == 0, src_nodi_invert_issues


class SearchNotificationDispatcherInvertedPostingProcessor:
    """Alert & Notification Dispatcher processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 182
    SRC_INVERTED_POSTING_FACTOR = 1.07

    def __init__(self):
        self._src_nodi_invert_registry: Dict[str, SearchNotificationDispatcherInvertedPostingRecord] = {}
        self._src_nodi_invert_audit: List[str] = []

    def upsert_inverted_posting_nodi(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchNotificationDispatcherInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in notification_dispatcher."""
        src_nodi_invert_rec = SearchNotificationDispatcherInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_nodi_stage=stage,
            bm25_score_nodi=float(value),
        )
        self._src_nodi_invert_registry[rec_id] = src_nodi_invert_rec
        self._src_nodi_invert_audit.append(f"SRC:nodi:InvertedPosting:{rec_id}={value:.2f}")
        return src_nodi_invert_rec

    def quantiles_inverted_posting_band(self, src_nodi_invert_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InvertedPosting bm25_score."""
        if not src_nodi_invert_values:
            return {"entity": "InvertedPosting", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_nodi_invert_sorted = sorted(round(v * self.SRC_INVERTED_POSTING_FACTOR + 2.7, 4) for v in src_nodi_invert_values)
        src_nodi_invert_k = len(src_nodi_invert_sorted) - 1
        src_nodi_invert_p25 = src_nodi_invert_sorted[int(0.25 * src_nodi_invert_k)]
        src_nodi_invert_p50 = src_nodi_invert_sorted[int(0.50 * src_nodi_invert_k)]
        src_nodi_invert_p90 = src_nodi_invert_sorted[int(0.90 * src_nodi_invert_k)]
        return {
            "entity": "InvertedPosting",
            "metric": "bm25_score",
            "p25": src_nodi_invert_p25,
            "p50": src_nodi_invert_p50,
            "p90": src_nodi_invert_p90,
        }

    def filter_inverted_posting_above_nodi(self, min_bm25_score: float = 8.0) -> List[SearchNotificationDispatcherInvertedPostingRecord]:
        """Return InvertedPosting records in notification_dispatcher where bm25_score_nodi >= threshold."""
        return [r for r in self._src_nodi_invert_registry.values() if r.bm25_score_nodi >= min_bm25_score]

    def export_inverted_posting_snapshot_nodi(self) -> str:
        """Serialize InvertedPosting notification_dispatcher registry state as JSON snapshot."""
        src_nodi_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_nodi_stage,
                "bm25_score": r.bm25_score_nodi,
                "score": r.compute_inverted_posting_score_nodi(),
            }
            for r in self._src_nodi_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "notification_dispatcher", "entity": "InvertedPosting", "rows": src_nodi_invert_rows}, indent=2)

@dataclass
class SearchNotificationDispatcherTfIdfVectorRecord:
    """Alert & Notification Dispatcher record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_nodi_stage: str = "INDEXED"
    edit_dist_nodi: float = 22.6
    src_nodi_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "nodi", "tf_idf_vector"])
    src_nodi_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_nodi(self, weight: float = 1.24) -> float:
        """Evaluate nodi weighted edit_dist score for TfIdfVector."""
        src_nodi_tf_idf_raw = (self.edit_dist_nodi * weight) + 3.6
        src_nodi_tf_idf_clamped = max(19.0, min(61.0, src_nodi_tf_idf_raw))
        return round(src_nodi_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector notification_dispatcher invariants and edit_dist bounds [19.0, 61.0]."""
        src_nodi_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_nodi_tf_idf_issues.append("SRC-nodi-02: missing tf_idf_vector_id")
        if self.edit_dist_nodi < 19.0 or self.edit_dist_nodi > 61.0:
            src_nodi_tf_idf_issues.append(f"SRC-nodi-02: edit_dist={self.edit_dist_nodi} outside [19.0, 61.0]")
        if self.search_nodi_stage not in SRC_NOTIFICATION_DISPATCHER_STATES:
            src_nodi_tf_idf_issues.append(f"SRC-nodi-02: invalid stage {self.search_nodi_stage}")
        return len(src_nodi_tf_idf_issues) == 0, src_nodi_tf_idf_issues


class SearchNotificationDispatcherTfIdfVectorProcessor:
    """Alert & Notification Dispatcher processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 61
    SRC_TF_IDF_VECTOR_FACTOR = 1.24

    def __init__(self):
        self._src_nodi_tf_idf_registry: Dict[str, SearchNotificationDispatcherTfIdfVectorRecord] = {}
        self._src_nodi_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_nodi(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchNotificationDispatcherTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in notification_dispatcher."""
        src_nodi_tf_idf_rec = SearchNotificationDispatcherTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_nodi_stage=stage,
            edit_dist_nodi=float(value),
        )
        self._src_nodi_tf_idf_registry[rec_id] = src_nodi_tf_idf_rec
        self._src_nodi_tf_idf_audit.append(f"SRC:nodi:TfIdfVector:{rec_id}={value:.2f}")
        return src_nodi_tf_idf_rec

    def audit_tf_idf_vector_drift(self, src_nodi_tf_idf_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TfIdfVector threshold drift and integrity digest."""
        src_nodi_tf_idf_breaches = [x for x in src_nodi_tf_idf_obs if x < 19.0 or x > 61.0]
        src_nodi_tf_idf_digest_src = f"SRC:nodi:TfIdfVector:{len(src_nodi_tf_idf_obs)}:{len(src_nodi_tf_idf_breaches)}"
        src_nodi_tf_idf_digest = hashlib.sha256(src_nodi_tf_idf_digest_src.encode("utf-8")).hexdigest()[:16]
        src_nodi_tf_idf_ratio = round(len(src_nodi_tf_idf_breaches) / float(len(src_nodi_tf_idf_obs)), 4) if src_nodi_tf_idf_obs else 0.0
        return {
            "entity": "TfIdfVector",
            "total": len(src_nodi_tf_idf_obs),
            "breaches": len(src_nodi_tf_idf_breaches),
            "breach_ratio": src_nodi_tf_idf_ratio,
            "digest": src_nodi_tf_idf_digest,
        }

    def filter_tf_idf_vector_above_nodi(self, min_edit_dist: float = 22.5) -> List[SearchNotificationDispatcherTfIdfVectorRecord]:
        """Return TfIdfVector records in notification_dispatcher where edit_dist_nodi >= threshold."""
        return [r for r in self._src_nodi_tf_idf_registry.values() if r.edit_dist_nodi >= min_edit_dist]

    def export_tf_idf_vector_snapshot_nodi(self) -> str:
        """Serialize TfIdfVector notification_dispatcher registry state as JSON snapshot."""
        src_nodi_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_nodi_stage,
                "edit_dist": r.edit_dist_nodi,
                "score": r.compute_tf_idf_vector_score_nodi(),
            }
            for r in self._src_nodi_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "notification_dispatcher", "entity": "TfIdfVector", "rows": src_nodi_tf_idf_rows}, indent=2)

@dataclass
class SearchNotificationDispatcherFuzzyTriGramRecord:
    """Alert & Notification Dispatcher record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_nodi_stage: str = "RANKED"
    query_ms_nodi: float = 9.5
    src_nodi_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "nodi", "fuzzy_tri_gram"])
    src_nodi_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_nodi(self, weight: float = 1.41) -> float:
        """Evaluate nodi weighted query_ms score for FuzzyTriGram."""
        src_nodi_fuzzy__raw = (self.query_ms_nodi * weight) + 4.5
        src_nodi_fuzzy__clamped = max(5.0, min(90.0, src_nodi_fuzzy__raw))
        return round(src_nodi_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram notification_dispatcher invariants and query_ms bounds [5.0, 90.0]."""
        src_nodi_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_nodi_fuzzy__issues.append("SRC-nodi-03: missing fuzzy_tri_gram_id")
        if self.query_ms_nodi < 5.0 or self.query_ms_nodi > 90.0:
            src_nodi_fuzzy__issues.append(f"SRC-nodi-03: query_ms={self.query_ms_nodi} outside [5.0, 90.0]")
        if self.search_nodi_stage not in SRC_NOTIFICATION_DISPATCHER_STATES:
            src_nodi_fuzzy__issues.append(f"SRC-nodi-03: invalid stage {self.search_nodi_stage}")
        return len(src_nodi_fuzzy__issues) == 0, src_nodi_fuzzy__issues


class SearchNotificationDispatcherFuzzyTriGramProcessor:
    """Alert & Notification Dispatcher processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 90
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.41

    def __init__(self):
        self._src_nodi_fuzzy__registry: Dict[str, SearchNotificationDispatcherFuzzyTriGramRecord] = {}
        self._src_nodi_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_nodi(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchNotificationDispatcherFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in notification_dispatcher."""
        src_nodi_fuzzy__rec = SearchNotificationDispatcherFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_nodi_stage=stage,
            query_ms_nodi=float(value),
        )
        self._src_nodi_fuzzy__registry[rec_id] = src_nodi_fuzzy__rec
        self._src_nodi_fuzzy__audit.append(f"SRC:nodi:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_nodi_fuzzy__rec

    def entropy_fuzzy_tri_gram_buckets(self, src_nodi_fuzzy__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for FuzzyTriGram."""
        if not src_nodi_fuzzy__points:
            return {"entity": "FuzzyTriGram", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        src_nodi_fuzzy__lo, src_nodi_fuzzy__hi = min(src_nodi_fuzzy__points), max(src_nodi_fuzzy__points)
        src_nodi_fuzzy__span = (src_nodi_fuzzy__hi - src_nodi_fuzzy__lo) or 1.0
        src_nodi_fuzzy__hist = [0] * bins
        for src_nodi_fuzzy__p in src_nodi_fuzzy__points:
            src_nodi_fuzzy__bi = min(bins - 1, int(((src_nodi_fuzzy__p - src_nodi_fuzzy__lo) / src_nodi_fuzzy__span) * bins))
            src_nodi_fuzzy__hist[src_nodi_fuzzy__bi] += 1
        src_nodi_fuzzy__tot = float(len(src_nodi_fuzzy__points))
        src_nodi_fuzzy__ent = -sum((c / src_nodi_fuzzy__tot) * math.log2(c / src_nodi_fuzzy__tot) for c in src_nodi_fuzzy__hist if c > 0)
        return {
            "entity": "FuzzyTriGram",
            "bins": src_nodi_fuzzy__hist,
            "entropy": round(src_nodi_fuzzy__ent, 4),
        }

    def filter_fuzzy_tri_gram_above_nodi(self, min_query_ms: float = 12.0) -> List[SearchNotificationDispatcherFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in notification_dispatcher where query_ms_nodi >= threshold."""
        return [r for r in self._src_nodi_fuzzy__registry.values() if r.query_ms_nodi >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_nodi(self) -> str:
        """Serialize FuzzyTriGram notification_dispatcher registry state as JSON snapshot."""
        src_nodi_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_nodi_stage,
                "query_ms": r.query_ms_nodi,
                "score": r.compute_fuzzy_tri_gram_score_nodi(),
            }
            for r in self._src_nodi_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "notification_dispatcher", "entity": "FuzzyTriGram", "rows": src_nodi_fuzzy__rows}, indent=2)

@dataclass
class SearchNotificationDispatcherFacetBucketRecord:
    """Alert & Notification Dispatcher record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_nodi_stage: str = "CACHED"
    recall_pct_nodi: float = 16.7
    src_nodi_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "nodi", "facet_bucket"])
    src_nodi_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_nodi(self, weight: float = 1.58) -> float:
        """Evaluate nodi weighted recall_pct score for FacetBucket."""
        src_nodi_facet__raw = (self.recall_pct_nodi * weight) + 0.7
        src_nodi_facet__clamped = max(16.0, min(119.0, src_nodi_facet__raw))
        return round(src_nodi_facet__clamped, 4)

    def validate_facet_bucket_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket notification_dispatcher invariants and recall_pct bounds [16.0, 119.0]."""
        src_nodi_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_nodi_facet__issues.append("SRC-nodi-04: missing facet_bucket_id")
        if self.recall_pct_nodi < 16.0 or self.recall_pct_nodi > 119.0:
            src_nodi_facet__issues.append(f"SRC-nodi-04: recall_pct={self.recall_pct_nodi} outside [16.0, 119.0]")
        if self.search_nodi_stage not in SRC_NOTIFICATION_DISPATCHER_STATES:
            src_nodi_facet__issues.append(f"SRC-nodi-04: invalid stage {self.search_nodi_stage}")
        return len(src_nodi_facet__issues) == 0, src_nodi_facet__issues


class SearchNotificationDispatcherFacetBucketProcessor:
    """Alert & Notification Dispatcher processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 119
    SRC_FACET_BUCKET_FACTOR = 1.58

    def __init__(self):
        self._src_nodi_facet__registry: Dict[str, SearchNotificationDispatcherFacetBucketRecord] = {}
        self._src_nodi_facet__audit: List[str] = []

    def upsert_facet_bucket_nodi(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchNotificationDispatcherFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in notification_dispatcher."""
        src_nodi_facet__rec = SearchNotificationDispatcherFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_nodi_stage=stage,
            recall_pct_nodi=float(value),
        )
        self._src_nodi_facet__registry[rec_id] = src_nodi_facet__rec
        self._src_nodi_facet__audit.append(f"SRC:nodi:FacetBucket:{rec_id}={value:.2f}")
        return src_nodi_facet__rec

    def evaluate_facet_bucket_cohort(self, src_nodi_facet__samples: List[float]) -> Dict[str, Any]:
        """Compute FacetBucket cohort dispersion and z-score outlier count."""
        if not src_nodi_facet__samples:
            return {"entity": "FacetBucket", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        src_nodi_facet__scaled = [round((v * self.SRC_FACET_BUCKET_FACTOR) + 0.7, 4) for v in src_nodi_facet__samples]
        src_nodi_facet__n = len(src_nodi_facet__scaled)
        src_nodi_facet__mean = sum(src_nodi_facet__scaled) / float(src_nodi_facet__n)
        src_nodi_facet__var = sum((x - src_nodi_facet__mean) ** 2 for x in src_nodi_facet__scaled) / float(src_nodi_facet__n)
        src_nodi_facet__std = math.sqrt(src_nodi_facet__var) or 1e-6
        src_nodi_facet__outliers = sum(1 for x in src_nodi_facet__scaled if abs(x - src_nodi_facet__mean) > 2.0 * src_nodi_facet__std)
        return {
            "entity": "FacetBucket",
            "metric": "recall_pct",
            "count": src_nodi_facet__n,
            "mean": round(src_nodi_facet__mean, 4),
            "std_dev": round(src_nodi_facet__std, 4),
            "outliers": src_nodi_facet__outliers,
        }

    def filter_facet_bucket_above_nodi(self, min_recall_pct: float = 26.5) -> List[SearchNotificationDispatcherFacetBucketRecord]:
        """Return FacetBucket records in notification_dispatcher where recall_pct_nodi >= threshold."""
        return [r for r in self._src_nodi_facet__registry.values() if r.recall_pct_nodi >= min_recall_pct]

    def export_facet_bucket_snapshot_nodi(self) -> str:
        """Serialize FacetBucket notification_dispatcher registry state as JSON snapshot."""
        src_nodi_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_nodi_stage,
                "recall_pct": r.recall_pct_nodi,
                "score": r.compute_facet_bucket_score_nodi(),
            }
            for r in self._src_nodi_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "notification_dispatcher", "entity": "FacetBucket", "rows": src_nodi_facet__rows}, indent=2)

@dataclass
class SearchNotificationDispatcherRankBoosterRecord:
    """Alert & Notification Dispatcher record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_nodi_stage: str = "TOKENIZED"
    bm25_score_nodi: float = 3.6
    src_nodi_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "nodi", "rank_booster"])
    src_nodi_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_nodi(self, weight: float = 1.75) -> float:
        """Evaluate nodi weighted bm25_score score for RankBooster."""
        src_nodi_rank_b_raw = (self.bm25_score_nodi * weight) + 1.6
        src_nodi_rank_b_clamped = max(2.0, min(148.0, src_nodi_rank_b_raw))
        return round(src_nodi_rank_b_clamped, 4)

    def validate_rank_booster_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster notification_dispatcher invariants and bm25_score bounds [2.0, 148.0]."""
        src_nodi_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_nodi_rank_b_issues.append("SRC-nodi-05: missing rank_booster_id")
        if self.bm25_score_nodi < 2.0 or self.bm25_score_nodi > 148.0:
            src_nodi_rank_b_issues.append(f"SRC-nodi-05: bm25_score={self.bm25_score_nodi} outside [2.0, 148.0]")
        if self.search_nodi_stage not in SRC_NOTIFICATION_DISPATCHER_STATES:
            src_nodi_rank_b_issues.append(f"SRC-nodi-05: invalid stage {self.search_nodi_stage}")
        return len(src_nodi_rank_b_issues) == 0, src_nodi_rank_b_issues


class SearchNotificationDispatcherRankBoosterProcessor:
    """Alert & Notification Dispatcher processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 148
    SRC_RANK_BOOSTER_FACTOR = 1.75

    def __init__(self):
        self._src_nodi_rank_b_registry: Dict[str, SearchNotificationDispatcherRankBoosterRecord] = {}
        self._src_nodi_rank_b_audit: List[str] = []

    def upsert_rank_booster_nodi(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchNotificationDispatcherRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in notification_dispatcher."""
        src_nodi_rank_b_rec = SearchNotificationDispatcherRankBoosterRecord(
            rank_booster_id=rec_id,
            search_nodi_stage=stage,
            bm25_score_nodi=float(value),
        )
        self._src_nodi_rank_b_registry[rec_id] = src_nodi_rank_b_rec
        self._src_nodi_rank_b_audit.append(f"SRC:nodi:RankBooster:{rec_id}={value:.2f}")
        return src_nodi_rank_b_rec

    def smooth_rank_booster_series(self, src_nodi_rank_b_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over RankBooster bm25_score time series."""
        if not src_nodi_rank_b_series:
            return {"entity": "RankBooster", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        src_nodi_rank_b_ema = src_nodi_rank_b_series[0] * self.SRC_RANK_BOOSTER_FACTOR
        src_nodi_rank_b_prev = src_nodi_rank_b_ema
        for src_nodi_rank_b_pt in src_nodi_rank_b_series[1:]:
            src_nodi_rank_b_prev = src_nodi_rank_b_ema
            src_nodi_rank_b_adj = (src_nodi_rank_b_pt * self.SRC_RANK_BOOSTER_FACTOR) + 1.6
            src_nodi_rank_b_ema = (alpha * src_nodi_rank_b_adj) + ((1.0 - alpha) * src_nodi_rank_b_ema)
        return {
            "entity": "RankBooster",
            "metric": "bm25_score",
            "ema": round(src_nodi_rank_b_ema, 4),
            "slope": round(src_nodi_rank_b_ema - src_nodi_rank_b_prev, 4),
        }

    def filter_rank_booster_above_nodi(self, min_bm25_score: float = 16.0) -> List[SearchNotificationDispatcherRankBoosterRecord]:
        """Return RankBooster records in notification_dispatcher where bm25_score_nodi >= threshold."""
        return [r for r in self._src_nodi_rank_b_registry.values() if r.bm25_score_nodi >= min_bm25_score]

    def export_rank_booster_snapshot_nodi(self) -> str:
        """Serialize RankBooster notification_dispatcher registry state as JSON snapshot."""
        src_nodi_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_nodi_stage,
                "bm25_score": r.bm25_score_nodi,
                "score": r.compute_rank_booster_score_nodi(),
            }
            for r in self._src_nodi_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "notification_dispatcher", "entity": "RankBooster", "rows": src_nodi_rank_b_rows}, indent=2)

@dataclass
class SearchNotificationDispatcherQueryAstRecord:
    """Alert & Notification Dispatcher record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_nodi_stage: str = "INDEXED"
    edit_dist_nodi: float = 15.5
    src_nodi_query__tags: List[str] = field(default_factory=lambda: ["SRC", "nodi", "query_ast"])
    src_nodi_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_nodi(self, weight: float = 1.07) -> float:
        """Evaluate nodi weighted edit_dist score for QueryAst."""
        src_nodi_query__raw = (self.edit_dist_nodi * weight) + 2.5
        src_nodi_query__clamped = max(13.0, min(177.0, src_nodi_query__raw))
        return round(src_nodi_query__clamped, 4)

    def validate_query_ast_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst notification_dispatcher invariants and edit_dist bounds [13.0, 177.0]."""
        src_nodi_query__issues: List[str] = []
        if not self.query_ast_id:
            src_nodi_query__issues.append("SRC-nodi-06: missing query_ast_id")
        if self.edit_dist_nodi < 13.0 or self.edit_dist_nodi > 177.0:
            src_nodi_query__issues.append(f"SRC-nodi-06: edit_dist={self.edit_dist_nodi} outside [13.0, 177.0]")
        if self.search_nodi_stage not in SRC_NOTIFICATION_DISPATCHER_STATES:
            src_nodi_query__issues.append(f"SRC-nodi-06: invalid stage {self.search_nodi_stage}")
        return len(src_nodi_query__issues) == 0, src_nodi_query__issues


class SearchNotificationDispatcherQueryAstProcessor:
    """Alert & Notification Dispatcher processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 177
    SRC_QUERY_AST_FACTOR = 1.07

    def __init__(self):
        self._src_nodi_query__registry: Dict[str, SearchNotificationDispatcherQueryAstRecord] = {}
        self._src_nodi_query__audit: List[str] = []

    def upsert_query_ast_nodi(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchNotificationDispatcherQueryAstRecord:
        """Create or update QueryAst record with edit_dist in notification_dispatcher."""
        src_nodi_query__rec = SearchNotificationDispatcherQueryAstRecord(
            query_ast_id=rec_id,
            search_nodi_stage=stage,
            edit_dist_nodi=float(value),
        )
        self._src_nodi_query__registry[rec_id] = src_nodi_query__rec
        self._src_nodi_query__audit.append(f"SRC:nodi:QueryAst:{rec_id}={value:.2f}")
        return src_nodi_query__rec

    def quantiles_query_ast_band(self, src_nodi_query__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for QueryAst edit_dist."""
        if not src_nodi_query__values:
            return {"entity": "QueryAst", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_nodi_query__sorted = sorted(round(v * self.SRC_QUERY_AST_FACTOR + 2.5, 4) for v in src_nodi_query__values)
        src_nodi_query__k = len(src_nodi_query__sorted) - 1
        src_nodi_query__p25 = src_nodi_query__sorted[int(0.25 * src_nodi_query__k)]
        src_nodi_query__p50 = src_nodi_query__sorted[int(0.50 * src_nodi_query__k)]
        src_nodi_query__p90 = src_nodi_query__sorted[int(0.90 * src_nodi_query__k)]
        return {
            "entity": "QueryAst",
            "metric": "edit_dist",
            "p25": src_nodi_query__p25,
            "p50": src_nodi_query__p50,
            "p90": src_nodi_query__p90,
        }

    def filter_query_ast_above_nodi(self, min_edit_dist: float = 30.5) -> List[SearchNotificationDispatcherQueryAstRecord]:
        """Return QueryAst records in notification_dispatcher where edit_dist_nodi >= threshold."""
        return [r for r in self._src_nodi_query__registry.values() if r.edit_dist_nodi >= min_edit_dist]

    def export_query_ast_snapshot_nodi(self) -> str:
        """Serialize QueryAst notification_dispatcher registry state as JSON snapshot."""
        src_nodi_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_nodi_stage,
                "edit_dist": r.edit_dist_nodi,
                "score": r.compute_query_ast_score_nodi(),
            }
            for r in self._src_nodi_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "notification_dispatcher", "entity": "QueryAst", "rows": src_nodi_query__rows}, indent=2)
