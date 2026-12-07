"""Enterprise LMS Search: Domain Event Bus Subscriber.

Domain Code: SRC | Module: search.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.4"
SRC_EVENT_BUS_SUBSCRIBER_SEED = 334
SRC_EVENT_BUS_SUBSCRIBER_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_EVENT_BUS_SUBSCRIBER_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchEventBusSubscriberDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.59
    edit_dist: float = 1.2
    query_ms: float = 74.0
    recall_pct: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["search", "src", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_event_bus_subscriber_334"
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

class SearchEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Search (SRC)."""

    def __init__(self, capacity: int = 434):
        self.capacity = capacity
        self._search_event_bus_subscriber_items: Dict[str, SearchEventBusSubscriberDescriptor] = {}
        self._search_event_bus_subscriber_events: List[str] = []

    def register_inverted_posting_src(self, item: SearchEventBusSubscriberDescriptor) -> SearchEventBusSubscriberDescriptor:
        """Register InvertedPosting descriptor inside Search event_bus_subscriber."""
        uid = item.search_uid
        self._search_event_bus_subscriber_items[uid] = item
        self._search_event_bus_subscriber_events.append(f"SRC:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_tf_idf_vector_src(self) -> Dict[str, Any]:
        """Summarize bm25_score and edit_dist across registered TfIdfVector records."""
        items = list(self._search_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "search", "archetype": "event_bus_subscriber", "count": 0, "bm25_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "bm25_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "edit_dist", 0.0) for it in items) / len(items)
        return {
            "domain": "search",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "bm25_score_avg": round(avg_m0, 4),
            "edit_dist_avg": round(avg_m1, 4),
        }

@dataclass
class SearchEventBusSubscriberInvertedPostingRecord:
    """Domain Event Bus Subscriber record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_evbusu_stage: str = "TOKENIZED"
    bm25_score_evbusu: float = 11.5
    src_evbusu_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "evbusu", "inverted_posting"])
    src_evbusu_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_evbusu(self, weight: float = 1.79) -> float:
        """Evaluate evbusu weighted bm25_score score for InvertedPosting."""
        src_evbusu_invert_raw = (self.bm25_score_evbusu * weight) + 1.5
        src_evbusu_invert_clamped = max(10.0, min(84.0, src_evbusu_invert_raw))
        return round(src_evbusu_invert_clamped, 4)

    def validate_inverted_posting_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting event_bus_subscriber invariants and bm25_score bounds [10.0, 84.0]."""
        src_evbusu_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_evbusu_invert_issues.append("SRC-evbusu-01: missing inverted_posting_id")
        if self.bm25_score_evbusu < 10.0 or self.bm25_score_evbusu > 84.0:
            src_evbusu_invert_issues.append(f"SRC-evbusu-01: bm25_score={self.bm25_score_evbusu} outside [10.0, 84.0]")
        if self.search_evbusu_stage not in SRC_EVENT_BUS_SUBSCRIBER_STATES:
            src_evbusu_invert_issues.append(f"SRC-evbusu-01: invalid stage {self.search_evbusu_stage}")
        return len(src_evbusu_invert_issues) == 0, src_evbusu_invert_issues


class SearchEventBusSubscriberInvertedPostingProcessor:
    """Domain Event Bus Subscriber processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 84
    SRC_INVERTED_POSTING_FACTOR = 1.79

    def __init__(self):
        self._src_evbusu_invert_registry: Dict[str, SearchEventBusSubscriberInvertedPostingRecord] = {}
        self._src_evbusu_invert_audit: List[str] = []

    def upsert_inverted_posting_evbusu(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchEventBusSubscriberInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in event_bus_subscriber."""
        src_evbusu_invert_rec = SearchEventBusSubscriberInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_evbusu_stage=stage,
            bm25_score_evbusu=float(value),
        )
        self._src_evbusu_invert_registry[rec_id] = src_evbusu_invert_rec
        self._src_evbusu_invert_audit.append(f"SRC:evbusu:InvertedPosting:{rec_id}={value:.2f}")
        return src_evbusu_invert_rec

    def audit_inverted_posting_drift(self, src_evbusu_invert_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InvertedPosting threshold drift and integrity digest."""
        src_evbusu_invert_breaches = [x for x in src_evbusu_invert_obs if x < 10.0 or x > 84.0]
        src_evbusu_invert_digest_src = f"SRC:evbusu:InvertedPosting:{len(src_evbusu_invert_obs)}:{len(src_evbusu_invert_breaches)}"
        src_evbusu_invert_digest = hashlib.sha256(src_evbusu_invert_digest_src.encode("utf-8")).hexdigest()[:16]
        src_evbusu_invert_ratio = round(len(src_evbusu_invert_breaches) / float(len(src_evbusu_invert_obs)), 4) if src_evbusu_invert_obs else 0.0
        return {
            "entity": "InvertedPosting",
            "total": len(src_evbusu_invert_obs),
            "breaches": len(src_evbusu_invert_breaches),
            "breach_ratio": src_evbusu_invert_ratio,
            "digest": src_evbusu_invert_digest,
        }

    def filter_inverted_posting_above_evbusu(self, min_bm25_score: float = 10.0) -> List[SearchEventBusSubscriberInvertedPostingRecord]:
        """Return InvertedPosting records in event_bus_subscriber where bm25_score_evbusu >= threshold."""
        return [r for r in self._src_evbusu_invert_registry.values() if r.bm25_score_evbusu >= min_bm25_score]

    def export_inverted_posting_snapshot_evbusu(self) -> str:
        """Serialize InvertedPosting event_bus_subscriber registry state as JSON snapshot."""
        src_evbusu_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_evbusu_stage,
                "bm25_score": r.bm25_score_evbusu,
                "score": r.compute_inverted_posting_score_evbusu(),
            }
            for r in self._src_evbusu_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "event_bus_subscriber", "entity": "InvertedPosting", "rows": src_evbusu_invert_rows}, indent=2)

@dataclass
class SearchEventBusSubscriberTfIdfVectorRecord:
    """Domain Event Bus Subscriber record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_evbusu_stage: str = "INDEXED"
    edit_dist_evbusu: float = 23.0
    src_evbusu_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "evbusu", "tf_idf_vector"])
    src_evbusu_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_evbusu(self, weight: float = 1.11) -> float:
        """Evaluate evbusu weighted edit_dist score for TfIdfVector."""
        src_evbusu_tf_idf_raw = (self.edit_dist_evbusu * weight) + 2.0
        src_evbusu_tf_idf_clamped = max(21.0, min(113.0, src_evbusu_tf_idf_raw))
        return round(src_evbusu_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector event_bus_subscriber invariants and edit_dist bounds [21.0, 113.0]."""
        src_evbusu_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_evbusu_tf_idf_issues.append("SRC-evbusu-02: missing tf_idf_vector_id")
        if self.edit_dist_evbusu < 21.0 or self.edit_dist_evbusu > 113.0:
            src_evbusu_tf_idf_issues.append(f"SRC-evbusu-02: edit_dist={self.edit_dist_evbusu} outside [21.0, 113.0]")
        if self.search_evbusu_stage not in SRC_EVENT_BUS_SUBSCRIBER_STATES:
            src_evbusu_tf_idf_issues.append(f"SRC-evbusu-02: invalid stage {self.search_evbusu_stage}")
        return len(src_evbusu_tf_idf_issues) == 0, src_evbusu_tf_idf_issues


class SearchEventBusSubscriberTfIdfVectorProcessor:
    """Domain Event Bus Subscriber processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 113
    SRC_TF_IDF_VECTOR_FACTOR = 1.11

    def __init__(self):
        self._src_evbusu_tf_idf_registry: Dict[str, SearchEventBusSubscriberTfIdfVectorRecord] = {}
        self._src_evbusu_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_evbusu(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchEventBusSubscriberTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in event_bus_subscriber."""
        src_evbusu_tf_idf_rec = SearchEventBusSubscriberTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_evbusu_stage=stage,
            edit_dist_evbusu=float(value),
        )
        self._src_evbusu_tf_idf_registry[rec_id] = src_evbusu_tf_idf_rec
        self._src_evbusu_tf_idf_audit.append(f"SRC:evbusu:TfIdfVector:{rec_id}={value:.2f}")
        return src_evbusu_tf_idf_rec

    def entropy_tf_idf_vector_buckets(self, src_evbusu_tf_idf_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TfIdfVector."""
        if not src_evbusu_tf_idf_points:
            return {"entity": "TfIdfVector", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        src_evbusu_tf_idf_lo, src_evbusu_tf_idf_hi = min(src_evbusu_tf_idf_points), max(src_evbusu_tf_idf_points)
        src_evbusu_tf_idf_span = (src_evbusu_tf_idf_hi - src_evbusu_tf_idf_lo) or 1.0
        src_evbusu_tf_idf_hist = [0] * bins
        for src_evbusu_tf_idf_p in src_evbusu_tf_idf_points:
            src_evbusu_tf_idf_bi = min(bins - 1, int(((src_evbusu_tf_idf_p - src_evbusu_tf_idf_lo) / src_evbusu_tf_idf_span) * bins))
            src_evbusu_tf_idf_hist[src_evbusu_tf_idf_bi] += 1
        src_evbusu_tf_idf_tot = float(len(src_evbusu_tf_idf_points))
        src_evbusu_tf_idf_ent = -sum((c / src_evbusu_tf_idf_tot) * math.log2(c / src_evbusu_tf_idf_tot) for c in src_evbusu_tf_idf_hist if c > 0)
        return {
            "entity": "TfIdfVector",
            "bins": src_evbusu_tf_idf_hist,
            "entropy": round(src_evbusu_tf_idf_ent, 4),
        }

    def filter_tf_idf_vector_above_evbusu(self, min_edit_dist: float = 24.5) -> List[SearchEventBusSubscriberTfIdfVectorRecord]:
        """Return TfIdfVector records in event_bus_subscriber where edit_dist_evbusu >= threshold."""
        return [r for r in self._src_evbusu_tf_idf_registry.values() if r.edit_dist_evbusu >= min_edit_dist]

    def export_tf_idf_vector_snapshot_evbusu(self) -> str:
        """Serialize TfIdfVector event_bus_subscriber registry state as JSON snapshot."""
        src_evbusu_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_evbusu_stage,
                "edit_dist": r.edit_dist_evbusu,
                "score": r.compute_tf_idf_vector_score_evbusu(),
            }
            for r in self._src_evbusu_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "event_bus_subscriber", "entity": "TfIdfVector", "rows": src_evbusu_tf_idf_rows}, indent=2)

@dataclass
class SearchEventBusSubscriberFuzzyTriGramRecord:
    """Domain Event Bus Subscriber record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_evbusu_stage: str = "RANKED"
    query_ms_evbusu: float = 9.5
    src_evbusu_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "evbusu", "fuzzy_tri_gram"])
    src_evbusu_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_evbusu(self, weight: float = 1.28) -> float:
        """Evaluate evbusu weighted query_ms score for FuzzyTriGram."""
        src_evbusu_fuzzy__raw = (self.query_ms_evbusu * weight) + 2.5
        src_evbusu_fuzzy__clamped = max(7.0, min(142.0, src_evbusu_fuzzy__raw))
        return round(src_evbusu_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram event_bus_subscriber invariants and query_ms bounds [7.0, 142.0]."""
        src_evbusu_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_evbusu_fuzzy__issues.append("SRC-evbusu-03: missing fuzzy_tri_gram_id")
        if self.query_ms_evbusu < 7.0 or self.query_ms_evbusu > 142.0:
            src_evbusu_fuzzy__issues.append(f"SRC-evbusu-03: query_ms={self.query_ms_evbusu} outside [7.0, 142.0]")
        if self.search_evbusu_stage not in SRC_EVENT_BUS_SUBSCRIBER_STATES:
            src_evbusu_fuzzy__issues.append(f"SRC-evbusu-03: invalid stage {self.search_evbusu_stage}")
        return len(src_evbusu_fuzzy__issues) == 0, src_evbusu_fuzzy__issues


class SearchEventBusSubscriberFuzzyTriGramProcessor:
    """Domain Event Bus Subscriber processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 142
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.28

    def __init__(self):
        self._src_evbusu_fuzzy__registry: Dict[str, SearchEventBusSubscriberFuzzyTriGramRecord] = {}
        self._src_evbusu_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_evbusu(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchEventBusSubscriberFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in event_bus_subscriber."""
        src_evbusu_fuzzy__rec = SearchEventBusSubscriberFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_evbusu_stage=stage,
            query_ms_evbusu=float(value),
        )
        self._src_evbusu_fuzzy__registry[rec_id] = src_evbusu_fuzzy__rec
        self._src_evbusu_fuzzy__audit.append(f"SRC:evbusu:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_evbusu_fuzzy__rec

    def evaluate_fuzzy_tri_gram_cohort(self, src_evbusu_fuzzy__samples: List[float]) -> Dict[str, Any]:
        """Compute FuzzyTriGram cohort dispersion and z-score outlier count."""
        if not src_evbusu_fuzzy__samples:
            return {"entity": "FuzzyTriGram", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        src_evbusu_fuzzy__scaled = [round((v * self.SRC_FUZZY_TRI_GRAM_FACTOR) + 2.5, 4) for v in src_evbusu_fuzzy__samples]
        src_evbusu_fuzzy__n = len(src_evbusu_fuzzy__scaled)
        src_evbusu_fuzzy__mean = sum(src_evbusu_fuzzy__scaled) / float(src_evbusu_fuzzy__n)
        src_evbusu_fuzzy__var = sum((x - src_evbusu_fuzzy__mean) ** 2 for x in src_evbusu_fuzzy__scaled) / float(src_evbusu_fuzzy__n)
        src_evbusu_fuzzy__std = math.sqrt(src_evbusu_fuzzy__var) or 1e-6
        src_evbusu_fuzzy__outliers = sum(1 for x in src_evbusu_fuzzy__scaled if abs(x - src_evbusu_fuzzy__mean) > 2.0 * src_evbusu_fuzzy__std)
        return {
            "entity": "FuzzyTriGram",
            "metric": "query_ms",
            "count": src_evbusu_fuzzy__n,
            "mean": round(src_evbusu_fuzzy__mean, 4),
            "std_dev": round(src_evbusu_fuzzy__std, 4),
            "outliers": src_evbusu_fuzzy__outliers,
        }

    def filter_fuzzy_tri_gram_above_evbusu(self, min_query_ms: float = 14.0) -> List[SearchEventBusSubscriberFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in event_bus_subscriber where query_ms_evbusu >= threshold."""
        return [r for r in self._src_evbusu_fuzzy__registry.values() if r.query_ms_evbusu >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_evbusu(self) -> str:
        """Serialize FuzzyTriGram event_bus_subscriber registry state as JSON snapshot."""
        src_evbusu_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_evbusu_stage,
                "query_ms": r.query_ms_evbusu,
                "score": r.compute_fuzzy_tri_gram_score_evbusu(),
            }
            for r in self._src_evbusu_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "event_bus_subscriber", "entity": "FuzzyTriGram", "rows": src_evbusu_fuzzy__rows}, indent=2)

@dataclass
class SearchEventBusSubscriberFacetBucketRecord:
    """Domain Event Bus Subscriber record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_evbusu_stage: str = "CACHED"
    recall_pct_evbusu: float = 21.0
    src_evbusu_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "evbusu", "facet_bucket"])
    src_evbusu_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_evbusu(self, weight: float = 1.45) -> float:
        """Evaluate evbusu weighted recall_pct score for FacetBucket."""
        src_evbusu_facet__raw = (self.recall_pct_evbusu * weight) + 3.0
        src_evbusu_facet__clamped = max(18.0, min(171.0, src_evbusu_facet__raw))
        return round(src_evbusu_facet__clamped, 4)

    def validate_facet_bucket_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket event_bus_subscriber invariants and recall_pct bounds [18.0, 171.0]."""
        src_evbusu_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_evbusu_facet__issues.append("SRC-evbusu-04: missing facet_bucket_id")
        if self.recall_pct_evbusu < 18.0 or self.recall_pct_evbusu > 171.0:
            src_evbusu_facet__issues.append(f"SRC-evbusu-04: recall_pct={self.recall_pct_evbusu} outside [18.0, 171.0]")
        if self.search_evbusu_stage not in SRC_EVENT_BUS_SUBSCRIBER_STATES:
            src_evbusu_facet__issues.append(f"SRC-evbusu-04: invalid stage {self.search_evbusu_stage}")
        return len(src_evbusu_facet__issues) == 0, src_evbusu_facet__issues


class SearchEventBusSubscriberFacetBucketProcessor:
    """Domain Event Bus Subscriber processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 171
    SRC_FACET_BUCKET_FACTOR = 1.45

    def __init__(self):
        self._src_evbusu_facet__registry: Dict[str, SearchEventBusSubscriberFacetBucketRecord] = {}
        self._src_evbusu_facet__audit: List[str] = []

    def upsert_facet_bucket_evbusu(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchEventBusSubscriberFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in event_bus_subscriber."""
        src_evbusu_facet__rec = SearchEventBusSubscriberFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_evbusu_stage=stage,
            recall_pct_evbusu=float(value),
        )
        self._src_evbusu_facet__registry[rec_id] = src_evbusu_facet__rec
        self._src_evbusu_facet__audit.append(f"SRC:evbusu:FacetBucket:{rec_id}={value:.2f}")
        return src_evbusu_facet__rec

    def smooth_facet_bucket_series(self, src_evbusu_facet__series: List[float], alpha: float = 0.52) -> Dict[str, Any]:
        """Apply exponential smoothing over FacetBucket recall_pct time series."""
        if not src_evbusu_facet__series:
            return {"entity": "FacetBucket", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        src_evbusu_facet__ema = src_evbusu_facet__series[0] * self.SRC_FACET_BUCKET_FACTOR
        src_evbusu_facet__prev = src_evbusu_facet__ema
        for src_evbusu_facet__pt in src_evbusu_facet__series[1:]:
            src_evbusu_facet__prev = src_evbusu_facet__ema
            src_evbusu_facet__adj = (src_evbusu_facet__pt * self.SRC_FACET_BUCKET_FACTOR) + 3.0
            src_evbusu_facet__ema = (alpha * src_evbusu_facet__adj) + ((1.0 - alpha) * src_evbusu_facet__ema)
        return {
            "entity": "FacetBucket",
            "metric": "recall_pct",
            "ema": round(src_evbusu_facet__ema, 4),
            "slope": round(src_evbusu_facet__ema - src_evbusu_facet__prev, 4),
        }

    def filter_facet_bucket_above_evbusu(self, min_recall_pct: float = 28.5) -> List[SearchEventBusSubscriberFacetBucketRecord]:
        """Return FacetBucket records in event_bus_subscriber where recall_pct_evbusu >= threshold."""
        return [r for r in self._src_evbusu_facet__registry.values() if r.recall_pct_evbusu >= min_recall_pct]

    def export_facet_bucket_snapshot_evbusu(self) -> str:
        """Serialize FacetBucket event_bus_subscriber registry state as JSON snapshot."""
        src_evbusu_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_evbusu_stage,
                "recall_pct": r.recall_pct_evbusu,
                "score": r.compute_facet_bucket_score_evbusu(),
            }
            for r in self._src_evbusu_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "event_bus_subscriber", "entity": "FacetBucket", "rows": src_evbusu_facet__rows}, indent=2)

@dataclass
class SearchEventBusSubscriberRankBoosterRecord:
    """Domain Event Bus Subscriber record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_evbusu_stage: str = "TOKENIZED"
    bm25_score_evbusu: float = 7.5
    src_evbusu_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "evbusu", "rank_booster"])
    src_evbusu_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_evbusu(self, weight: float = 1.62) -> float:
        """Evaluate evbusu weighted bm25_score score for RankBooster."""
        src_evbusu_rank_b_raw = (self.bm25_score_evbusu * weight) + 3.5
        src_evbusu_rank_b_clamped = max(4.0, min(50.0, src_evbusu_rank_b_raw))
        return round(src_evbusu_rank_b_clamped, 4)

    def validate_rank_booster_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster event_bus_subscriber invariants and bm25_score bounds [4.0, 50.0]."""
        src_evbusu_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_evbusu_rank_b_issues.append("SRC-evbusu-05: missing rank_booster_id")
        if self.bm25_score_evbusu < 4.0 or self.bm25_score_evbusu > 50.0:
            src_evbusu_rank_b_issues.append(f"SRC-evbusu-05: bm25_score={self.bm25_score_evbusu} outside [4.0, 50.0]")
        if self.search_evbusu_stage not in SRC_EVENT_BUS_SUBSCRIBER_STATES:
            src_evbusu_rank_b_issues.append(f"SRC-evbusu-05: invalid stage {self.search_evbusu_stage}")
        return len(src_evbusu_rank_b_issues) == 0, src_evbusu_rank_b_issues


class SearchEventBusSubscriberRankBoosterProcessor:
    """Domain Event Bus Subscriber processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 50
    SRC_RANK_BOOSTER_FACTOR = 1.62

    def __init__(self):
        self._src_evbusu_rank_b_registry: Dict[str, SearchEventBusSubscriberRankBoosterRecord] = {}
        self._src_evbusu_rank_b_audit: List[str] = []

    def upsert_rank_booster_evbusu(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchEventBusSubscriberRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in event_bus_subscriber."""
        src_evbusu_rank_b_rec = SearchEventBusSubscriberRankBoosterRecord(
            rank_booster_id=rec_id,
            search_evbusu_stage=stage,
            bm25_score_evbusu=float(value),
        )
        self._src_evbusu_rank_b_registry[rec_id] = src_evbusu_rank_b_rec
        self._src_evbusu_rank_b_audit.append(f"SRC:evbusu:RankBooster:{rec_id}={value:.2f}")
        return src_evbusu_rank_b_rec

    def quantiles_rank_booster_band(self, src_evbusu_rank_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RankBooster bm25_score."""
        if not src_evbusu_rank_b_values:
            return {"entity": "RankBooster", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_evbusu_rank_b_sorted = sorted(round(v * self.SRC_RANK_BOOSTER_FACTOR + 3.5, 4) for v in src_evbusu_rank_b_values)
        src_evbusu_rank_b_k = len(src_evbusu_rank_b_sorted) - 1
        src_evbusu_rank_b_p25 = src_evbusu_rank_b_sorted[int(0.25 * src_evbusu_rank_b_k)]
        src_evbusu_rank_b_p50 = src_evbusu_rank_b_sorted[int(0.50 * src_evbusu_rank_b_k)]
        src_evbusu_rank_b_p90 = src_evbusu_rank_b_sorted[int(0.90 * src_evbusu_rank_b_k)]
        return {
            "entity": "RankBooster",
            "metric": "bm25_score",
            "p25": src_evbusu_rank_b_p25,
            "p50": src_evbusu_rank_b_p50,
            "p90": src_evbusu_rank_b_p90,
        }

    def filter_rank_booster_above_evbusu(self, min_bm25_score: float = 18.0) -> List[SearchEventBusSubscriberRankBoosterRecord]:
        """Return RankBooster records in event_bus_subscriber where bm25_score_evbusu >= threshold."""
        return [r for r in self._src_evbusu_rank_b_registry.values() if r.bm25_score_evbusu >= min_bm25_score]

    def export_rank_booster_snapshot_evbusu(self) -> str:
        """Serialize RankBooster event_bus_subscriber registry state as JSON snapshot."""
        src_evbusu_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_evbusu_stage,
                "bm25_score": r.bm25_score_evbusu,
                "score": r.compute_rank_booster_score_evbusu(),
            }
            for r in self._src_evbusu_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "event_bus_subscriber", "entity": "RankBooster", "rows": src_evbusu_rank_b_rows}, indent=2)

@dataclass
class SearchEventBusSubscriberQueryAstRecord:
    """Domain Event Bus Subscriber record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_evbusu_stage: str = "INDEXED"
    edit_dist_evbusu: float = 19.0
    src_evbusu_query__tags: List[str] = field(default_factory=lambda: ["SRC", "evbusu", "query_ast"])
    src_evbusu_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_evbusu(self, weight: float = 1.79) -> float:
        """Evaluate evbusu weighted edit_dist score for QueryAst."""
        src_evbusu_query__raw = (self.edit_dist_evbusu * weight) + 4.0
        src_evbusu_query__clamped = max(15.0, min(79.0, src_evbusu_query__raw))
        return round(src_evbusu_query__clamped, 4)

    def validate_query_ast_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst event_bus_subscriber invariants and edit_dist bounds [15.0, 79.0]."""
        src_evbusu_query__issues: List[str] = []
        if not self.query_ast_id:
            src_evbusu_query__issues.append("SRC-evbusu-06: missing query_ast_id")
        if self.edit_dist_evbusu < 15.0 or self.edit_dist_evbusu > 79.0:
            src_evbusu_query__issues.append(f"SRC-evbusu-06: edit_dist={self.edit_dist_evbusu} outside [15.0, 79.0]")
        if self.search_evbusu_stage not in SRC_EVENT_BUS_SUBSCRIBER_STATES:
            src_evbusu_query__issues.append(f"SRC-evbusu-06: invalid stage {self.search_evbusu_stage}")
        return len(src_evbusu_query__issues) == 0, src_evbusu_query__issues


class SearchEventBusSubscriberQueryAstProcessor:
    """Domain Event Bus Subscriber processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 79
    SRC_QUERY_AST_FACTOR = 1.79

    def __init__(self):
        self._src_evbusu_query__registry: Dict[str, SearchEventBusSubscriberQueryAstRecord] = {}
        self._src_evbusu_query__audit: List[str] = []

    def upsert_query_ast_evbusu(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchEventBusSubscriberQueryAstRecord:
        """Create or update QueryAst record with edit_dist in event_bus_subscriber."""
        src_evbusu_query__rec = SearchEventBusSubscriberQueryAstRecord(
            query_ast_id=rec_id,
            search_evbusu_stage=stage,
            edit_dist_evbusu=float(value),
        )
        self._src_evbusu_query__registry[rec_id] = src_evbusu_query__rec
        self._src_evbusu_query__audit.append(f"SRC:evbusu:QueryAst:{rec_id}={value:.2f}")
        return src_evbusu_query__rec

    def audit_query_ast_drift(self, src_evbusu_query__obs: List[float]) -> Dict[str, Any]:
        """Evaluate QueryAst threshold drift and integrity digest."""
        src_evbusu_query__breaches = [x for x in src_evbusu_query__obs if x < 15.0 or x > 79.0]
        src_evbusu_query__digest_src = f"SRC:evbusu:QueryAst:{len(src_evbusu_query__obs)}:{len(src_evbusu_query__breaches)}"
        src_evbusu_query__digest = hashlib.sha256(src_evbusu_query__digest_src.encode("utf-8")).hexdigest()[:16]
        src_evbusu_query__ratio = round(len(src_evbusu_query__breaches) / float(len(src_evbusu_query__obs)), 4) if src_evbusu_query__obs else 0.0
        return {
            "entity": "QueryAst",
            "total": len(src_evbusu_query__obs),
            "breaches": len(src_evbusu_query__breaches),
            "breach_ratio": src_evbusu_query__ratio,
            "digest": src_evbusu_query__digest,
        }

    def filter_query_ast_above_evbusu(self, min_edit_dist: float = 32.5) -> List[SearchEventBusSubscriberQueryAstRecord]:
        """Return QueryAst records in event_bus_subscriber where edit_dist_evbusu >= threshold."""
        return [r for r in self._src_evbusu_query__registry.values() if r.edit_dist_evbusu >= min_edit_dist]

    def export_query_ast_snapshot_evbusu(self) -> str:
        """Serialize QueryAst event_bus_subscriber registry state as JSON snapshot."""
        src_evbusu_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_evbusu_stage,
                "edit_dist": r.edit_dist_evbusu,
                "score": r.compute_query_ast_score_evbusu(),
            }
            for r in self._src_evbusu_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "event_bus_subscriber", "entity": "QueryAst", "rows": src_evbusu_query__rows}, indent=2)
