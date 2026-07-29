"""Enterprise LMS Search: Performance Telemetry Collector.

Domain Code: SRC | Module: search.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_TELEMETRY_COLLECTOR_VERSION = "2.6.7"
SRC_TELEMETRY_COLLECTOR_SEED = 397
SRC_TELEMETRY_COLLECTOR_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_TELEMETRY_COLLECTOR_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchTelemetryCollectorDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.72
    edit_dist: float = 1.35
    query_ms: float = 47.0
    recall_pct: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["search", "src", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_telemetry_collector_397"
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

class SearchTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Search (SRC)."""

    def __init__(self, window_limit: int = 297):
        self.window_limit = window_limit
        self._search_samples: Dict[str, List[float]] = defaultdict(list)
        self._search_counters: Dict[str, int] = defaultdict(int)

    def record_inverted_posting_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._search_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._search_counters[operation] += 1

    def percentiles_tf_idf_vector(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for TfIdfVector."""
        vals = sorted(self._search_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class SearchTelemetryCollectorInvertedPostingRecord:
    """Performance Telemetry Collector record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_teco_stage: str = "TOKENIZED"
    bm25_score_teco: float = 24.6
    src_teco_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "teco", "inverted_posting"])
    src_teco_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_teco(self, weight: float = 1.57) -> float:
        """Evaluate teco weighted bm25_score score for InvertedPosting."""
        src_teco_invert_raw = (self.bm25_score_teco * weight) + 1.6
        src_teco_invert_clamped = max(23.0, min(147.0, src_teco_invert_raw))
        return round(src_teco_invert_clamped, 4)

    def validate_inverted_posting_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting telemetry_collector invariants and bm25_score bounds [23.0, 147.0]."""
        src_teco_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_teco_invert_issues.append("SRC-teco-01: missing inverted_posting_id")
        if self.bm25_score_teco < 23.0 or self.bm25_score_teco > 147.0:
            src_teco_invert_issues.append(f"SRC-teco-01: bm25_score={self.bm25_score_teco} outside [23.0, 147.0]")
        if self.search_teco_stage not in SRC_TELEMETRY_COLLECTOR_STATES:
            src_teco_invert_issues.append(f"SRC-teco-01: invalid stage {self.search_teco_stage}")
        return len(src_teco_invert_issues) == 0, src_teco_invert_issues


class SearchTelemetryCollectorInvertedPostingProcessor:
    """Performance Telemetry Collector processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 147
    SRC_INVERTED_POSTING_FACTOR = 1.57

    def __init__(self):
        self._src_teco_invert_registry: Dict[str, SearchTelemetryCollectorInvertedPostingRecord] = {}
        self._src_teco_invert_audit: List[str] = []

    def upsert_inverted_posting_teco(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchTelemetryCollectorInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in telemetry_collector."""
        src_teco_invert_rec = SearchTelemetryCollectorInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_teco_stage=stage,
            bm25_score_teco=float(value),
        )
        self._src_teco_invert_registry[rec_id] = src_teco_invert_rec
        self._src_teco_invert_audit.append(f"SRC:teco:InvertedPosting:{rec_id}={value:.2f}")
        return src_teco_invert_rec

    def quantiles_inverted_posting_band(self, src_teco_invert_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InvertedPosting bm25_score."""
        if not src_teco_invert_values:
            return {"entity": "InvertedPosting", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_teco_invert_sorted = sorted(round(v * self.SRC_INVERTED_POSTING_FACTOR + 1.6, 4) for v in src_teco_invert_values)
        src_teco_invert_k = len(src_teco_invert_sorted) - 1
        src_teco_invert_p25 = src_teco_invert_sorted[int(0.25 * src_teco_invert_k)]
        src_teco_invert_p50 = src_teco_invert_sorted[int(0.50 * src_teco_invert_k)]
        src_teco_invert_p90 = src_teco_invert_sorted[int(0.90 * src_teco_invert_k)]
        return {
            "entity": "InvertedPosting",
            "metric": "bm25_score",
            "p25": src_teco_invert_p25,
            "p50": src_teco_invert_p50,
            "p90": src_teco_invert_p90,
        }

    def filter_inverted_posting_above_teco(self, min_bm25_score: float = 23.0) -> List[SearchTelemetryCollectorInvertedPostingRecord]:
        """Return InvertedPosting records in telemetry_collector where bm25_score_teco >= threshold."""
        return [r for r in self._src_teco_invert_registry.values() if r.bm25_score_teco >= min_bm25_score]

    def export_inverted_posting_snapshot_teco(self) -> str:
        """Serialize InvertedPosting telemetry_collector registry state as JSON snapshot."""
        src_teco_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_teco_stage,
                "bm25_score": r.bm25_score_teco,
                "score": r.compute_inverted_posting_score_teco(),
            }
            for r in self._src_teco_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "telemetry_collector", "entity": "InvertedPosting", "rows": src_teco_invert_rows}, indent=2)

@dataclass
class SearchTelemetryCollectorTfIdfVectorRecord:
    """Performance Telemetry Collector record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_teco_stage: str = "INDEXED"
    edit_dist_teco: float = 12.7
    src_teco_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "teco", "tf_idf_vector"])
    src_teco_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_teco(self, weight: float = 1.74) -> float:
        """Evaluate teco weighted edit_dist score for TfIdfVector."""
        src_teco_tf_idf_raw = (self.edit_dist_teco * weight) + 3.7
        src_teco_tf_idf_clamped = max(9.0, min(176.0, src_teco_tf_idf_raw))
        return round(src_teco_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector telemetry_collector invariants and edit_dist bounds [9.0, 176.0]."""
        src_teco_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_teco_tf_idf_issues.append("SRC-teco-02: missing tf_idf_vector_id")
        if self.edit_dist_teco < 9.0 or self.edit_dist_teco > 176.0:
            src_teco_tf_idf_issues.append(f"SRC-teco-02: edit_dist={self.edit_dist_teco} outside [9.0, 176.0]")
        if self.search_teco_stage not in SRC_TELEMETRY_COLLECTOR_STATES:
            src_teco_tf_idf_issues.append(f"SRC-teco-02: invalid stage {self.search_teco_stage}")
        return len(src_teco_tf_idf_issues) == 0, src_teco_tf_idf_issues


class SearchTelemetryCollectorTfIdfVectorProcessor:
    """Performance Telemetry Collector processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 176
    SRC_TF_IDF_VECTOR_FACTOR = 1.74

    def __init__(self):
        self._src_teco_tf_idf_registry: Dict[str, SearchTelemetryCollectorTfIdfVectorRecord] = {}
        self._src_teco_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_teco(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchTelemetryCollectorTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in telemetry_collector."""
        src_teco_tf_idf_rec = SearchTelemetryCollectorTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_teco_stage=stage,
            edit_dist_teco=float(value),
        )
        self._src_teco_tf_idf_registry[rec_id] = src_teco_tf_idf_rec
        self._src_teco_tf_idf_audit.append(f"SRC:teco:TfIdfVector:{rec_id}={value:.2f}")
        return src_teco_tf_idf_rec

    def audit_tf_idf_vector_drift(self, src_teco_tf_idf_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TfIdfVector threshold drift and integrity digest."""
        src_teco_tf_idf_breaches = [x for x in src_teco_tf_idf_obs if x < 9.0 or x > 176.0]
        src_teco_tf_idf_digest_src = f"SRC:teco:TfIdfVector:{len(src_teco_tf_idf_obs)}:{len(src_teco_tf_idf_breaches)}"
        src_teco_tf_idf_digest = hashlib.sha256(src_teco_tf_idf_digest_src.encode("utf-8")).hexdigest()[:16]
        src_teco_tf_idf_ratio = round(len(src_teco_tf_idf_breaches) / float(len(src_teco_tf_idf_obs)), 4) if src_teco_tf_idf_obs else 0.0
        return {
            "entity": "TfIdfVector",
            "total": len(src_teco_tf_idf_obs),
            "breaches": len(src_teco_tf_idf_breaches),
            "breach_ratio": src_teco_tf_idf_ratio,
            "digest": src_teco_tf_idf_digest,
        }

    def filter_tf_idf_vector_above_teco(self, min_edit_dist: float = 12.5) -> List[SearchTelemetryCollectorTfIdfVectorRecord]:
        """Return TfIdfVector records in telemetry_collector where edit_dist_teco >= threshold."""
        return [r for r in self._src_teco_tf_idf_registry.values() if r.edit_dist_teco >= min_edit_dist]

    def export_tf_idf_vector_snapshot_teco(self) -> str:
        """Serialize TfIdfVector telemetry_collector registry state as JSON snapshot."""
        src_teco_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_teco_stage,
                "edit_dist": r.edit_dist_teco,
                "score": r.compute_tf_idf_vector_score_teco(),
            }
            for r in self._src_teco_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "telemetry_collector", "entity": "TfIdfVector", "rows": src_teco_tf_idf_rows}, indent=2)

@dataclass
class SearchTelemetryCollectorFuzzyTriGramRecord:
    """Performance Telemetry Collector record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_teco_stage: str = "RANKED"
    query_ms_teco: float = 21.1
    src_teco_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "teco", "fuzzy_tri_gram"])
    src_teco_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_teco(self, weight: float = 1.06) -> float:
        """Evaluate teco weighted query_ms score for FuzzyTriGram."""
        src_teco_fuzzy__raw = (self.query_ms_teco * weight) + 1.1
        src_teco_fuzzy__clamped = max(20.0, min(55.0, src_teco_fuzzy__raw))
        return round(src_teco_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram telemetry_collector invariants and query_ms bounds [20.0, 55.0]."""
        src_teco_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_teco_fuzzy__issues.append("SRC-teco-03: missing fuzzy_tri_gram_id")
        if self.query_ms_teco < 20.0 or self.query_ms_teco > 55.0:
            src_teco_fuzzy__issues.append(f"SRC-teco-03: query_ms={self.query_ms_teco} outside [20.0, 55.0]")
        if self.search_teco_stage not in SRC_TELEMETRY_COLLECTOR_STATES:
            src_teco_fuzzy__issues.append(f"SRC-teco-03: invalid stage {self.search_teco_stage}")
        return len(src_teco_fuzzy__issues) == 0, src_teco_fuzzy__issues


class SearchTelemetryCollectorFuzzyTriGramProcessor:
    """Performance Telemetry Collector processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 55
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.06

    def __init__(self):
        self._src_teco_fuzzy__registry: Dict[str, SearchTelemetryCollectorFuzzyTriGramRecord] = {}
        self._src_teco_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_teco(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchTelemetryCollectorFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in telemetry_collector."""
        src_teco_fuzzy__rec = SearchTelemetryCollectorFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_teco_stage=stage,
            query_ms_teco=float(value),
        )
        self._src_teco_fuzzy__registry[rec_id] = src_teco_fuzzy__rec
        self._src_teco_fuzzy__audit.append(f"SRC:teco:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_teco_fuzzy__rec

    def entropy_fuzzy_tri_gram_buckets(self, src_teco_fuzzy__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for FuzzyTriGram."""
        if not src_teco_fuzzy__points:
            return {"entity": "FuzzyTriGram", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        src_teco_fuzzy__lo, src_teco_fuzzy__hi = min(src_teco_fuzzy__points), max(src_teco_fuzzy__points)
        src_teco_fuzzy__span = (src_teco_fuzzy__hi - src_teco_fuzzy__lo) or 1.0
        src_teco_fuzzy__hist = [0] * bins
        for src_teco_fuzzy__p in src_teco_fuzzy__points:
            src_teco_fuzzy__bi = min(bins - 1, int(((src_teco_fuzzy__p - src_teco_fuzzy__lo) / src_teco_fuzzy__span) * bins))
            src_teco_fuzzy__hist[src_teco_fuzzy__bi] += 1
        src_teco_fuzzy__tot = float(len(src_teco_fuzzy__points))
        src_teco_fuzzy__ent = -sum((c / src_teco_fuzzy__tot) * math.log2(c / src_teco_fuzzy__tot) for c in src_teco_fuzzy__hist if c > 0)
        return {
            "entity": "FuzzyTriGram",
            "bins": src_teco_fuzzy__hist,
            "entropy": round(src_teco_fuzzy__ent, 4),
        }

    def filter_fuzzy_tri_gram_above_teco(self, min_query_ms: float = 27.0) -> List[SearchTelemetryCollectorFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in telemetry_collector where query_ms_teco >= threshold."""
        return [r for r in self._src_teco_fuzzy__registry.values() if r.query_ms_teco >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_teco(self) -> str:
        """Serialize FuzzyTriGram telemetry_collector registry state as JSON snapshot."""
        src_teco_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_teco_stage,
                "query_ms": r.query_ms_teco,
                "score": r.compute_fuzzy_tri_gram_score_teco(),
            }
            for r in self._src_teco_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "telemetry_collector", "entity": "FuzzyTriGram", "rows": src_teco_fuzzy__rows}, indent=2)

@dataclass
class SearchTelemetryCollectorFacetBucketRecord:
    """Performance Telemetry Collector record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_teco_stage: str = "CACHED"
    recall_pct_teco: float = 9.2
    src_teco_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "teco", "facet_bucket"])
    src_teco_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_teco(self, weight: float = 1.23) -> float:
        """Evaluate teco weighted recall_pct score for FacetBucket."""
        src_teco_facet__raw = (self.recall_pct_teco * weight) + 3.2
        src_teco_facet__clamped = max(6.0, min(84.0, src_teco_facet__raw))
        return round(src_teco_facet__clamped, 4)

    def validate_facet_bucket_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket telemetry_collector invariants and recall_pct bounds [6.0, 84.0]."""
        src_teco_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_teco_facet__issues.append("SRC-teco-04: missing facet_bucket_id")
        if self.recall_pct_teco < 6.0 or self.recall_pct_teco > 84.0:
            src_teco_facet__issues.append(f"SRC-teco-04: recall_pct={self.recall_pct_teco} outside [6.0, 84.0]")
        if self.search_teco_stage not in SRC_TELEMETRY_COLLECTOR_STATES:
            src_teco_facet__issues.append(f"SRC-teco-04: invalid stage {self.search_teco_stage}")
        return len(src_teco_facet__issues) == 0, src_teco_facet__issues


class SearchTelemetryCollectorFacetBucketProcessor:
    """Performance Telemetry Collector processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 84
    SRC_FACET_BUCKET_FACTOR = 1.23

    def __init__(self):
        self._src_teco_facet__registry: Dict[str, SearchTelemetryCollectorFacetBucketRecord] = {}
        self._src_teco_facet__audit: List[str] = []

    def upsert_facet_bucket_teco(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchTelemetryCollectorFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in telemetry_collector."""
        src_teco_facet__rec = SearchTelemetryCollectorFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_teco_stage=stage,
            recall_pct_teco=float(value),
        )
        self._src_teco_facet__registry[rec_id] = src_teco_facet__rec
        self._src_teco_facet__audit.append(f"SRC:teco:FacetBucket:{rec_id}={value:.2f}")
        return src_teco_facet__rec

    def evaluate_facet_bucket_cohort(self, src_teco_facet__samples: List[float]) -> Dict[str, Any]:
        """Compute FacetBucket cohort dispersion and z-score outlier count."""
        if not src_teco_facet__samples:
            return {"entity": "FacetBucket", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        src_teco_facet__scaled = [round((v * self.SRC_FACET_BUCKET_FACTOR) + 3.2, 4) for v in src_teco_facet__samples]
        src_teco_facet__n = len(src_teco_facet__scaled)
        src_teco_facet__mean = sum(src_teco_facet__scaled) / float(src_teco_facet__n)
        src_teco_facet__var = sum((x - src_teco_facet__mean) ** 2 for x in src_teco_facet__scaled) / float(src_teco_facet__n)
        src_teco_facet__std = math.sqrt(src_teco_facet__var) or 1e-6
        src_teco_facet__outliers = sum(1 for x in src_teco_facet__scaled if abs(x - src_teco_facet__mean) > 2.0 * src_teco_facet__std)
        return {
            "entity": "FacetBucket",
            "metric": "recall_pct",
            "count": src_teco_facet__n,
            "mean": round(src_teco_facet__mean, 4),
            "std_dev": round(src_teco_facet__std, 4),
            "outliers": src_teco_facet__outliers,
        }

    def filter_facet_bucket_above_teco(self, min_recall_pct: float = 16.5) -> List[SearchTelemetryCollectorFacetBucketRecord]:
        """Return FacetBucket records in telemetry_collector where recall_pct_teco >= threshold."""
        return [r for r in self._src_teco_facet__registry.values() if r.recall_pct_teco >= min_recall_pct]

    def export_facet_bucket_snapshot_teco(self) -> str:
        """Serialize FacetBucket telemetry_collector registry state as JSON snapshot."""
        src_teco_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_teco_stage,
                "recall_pct": r.recall_pct_teco,
                "score": r.compute_facet_bucket_score_teco(),
            }
            for r in self._src_teco_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "telemetry_collector", "entity": "FacetBucket", "rows": src_teco_facet__rows}, indent=2)

@dataclass
class SearchTelemetryCollectorRankBoosterRecord:
    """Performance Telemetry Collector record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_teco_stage: str = "TOKENIZED"
    bm25_score_teco: float = 17.6
    src_teco_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "teco", "rank_booster"])
    src_teco_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_teco(self, weight: float = 1.4) -> float:
        """Evaluate teco weighted bm25_score score for RankBooster."""
        src_teco_rank_b_raw = (self.bm25_score_teco * weight) + 0.6
        src_teco_rank_b_clamped = max(17.0, min(113.0, src_teco_rank_b_raw))
        return round(src_teco_rank_b_clamped, 4)

    def validate_rank_booster_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster telemetry_collector invariants and bm25_score bounds [17.0, 113.0]."""
        src_teco_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_teco_rank_b_issues.append("SRC-teco-05: missing rank_booster_id")
        if self.bm25_score_teco < 17.0 or self.bm25_score_teco > 113.0:
            src_teco_rank_b_issues.append(f"SRC-teco-05: bm25_score={self.bm25_score_teco} outside [17.0, 113.0]")
        if self.search_teco_stage not in SRC_TELEMETRY_COLLECTOR_STATES:
            src_teco_rank_b_issues.append(f"SRC-teco-05: invalid stage {self.search_teco_stage}")
        return len(src_teco_rank_b_issues) == 0, src_teco_rank_b_issues


class SearchTelemetryCollectorRankBoosterProcessor:
    """Performance Telemetry Collector processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 113
    SRC_RANK_BOOSTER_FACTOR = 1.4

    def __init__(self):
        self._src_teco_rank_b_registry: Dict[str, SearchTelemetryCollectorRankBoosterRecord] = {}
        self._src_teco_rank_b_audit: List[str] = []

    def upsert_rank_booster_teco(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchTelemetryCollectorRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in telemetry_collector."""
        src_teco_rank_b_rec = SearchTelemetryCollectorRankBoosterRecord(
            rank_booster_id=rec_id,
            search_teco_stage=stage,
            bm25_score_teco=float(value),
        )
        self._src_teco_rank_b_registry[rec_id] = src_teco_rank_b_rec
        self._src_teco_rank_b_audit.append(f"SRC:teco:RankBooster:{rec_id}={value:.2f}")
        return src_teco_rank_b_rec

    def smooth_rank_booster_series(self, src_teco_rank_b_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over RankBooster bm25_score time series."""
        if not src_teco_rank_b_series:
            return {"entity": "RankBooster", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        src_teco_rank_b_ema = src_teco_rank_b_series[0] * self.SRC_RANK_BOOSTER_FACTOR
        src_teco_rank_b_prev = src_teco_rank_b_ema
        for src_teco_rank_b_pt in src_teco_rank_b_series[1:]:
            src_teco_rank_b_prev = src_teco_rank_b_ema
            src_teco_rank_b_adj = (src_teco_rank_b_pt * self.SRC_RANK_BOOSTER_FACTOR) + 0.6
            src_teco_rank_b_ema = (alpha * src_teco_rank_b_adj) + ((1.0 - alpha) * src_teco_rank_b_ema)
        return {
            "entity": "RankBooster",
            "metric": "bm25_score",
            "ema": round(src_teco_rank_b_ema, 4),
            "slope": round(src_teco_rank_b_ema - src_teco_rank_b_prev, 4),
        }

    def filter_rank_booster_above_teco(self, min_bm25_score: float = 31.0) -> List[SearchTelemetryCollectorRankBoosterRecord]:
        """Return RankBooster records in telemetry_collector where bm25_score_teco >= threshold."""
        return [r for r in self._src_teco_rank_b_registry.values() if r.bm25_score_teco >= min_bm25_score]

    def export_rank_booster_snapshot_teco(self) -> str:
        """Serialize RankBooster telemetry_collector registry state as JSON snapshot."""
        src_teco_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_teco_stage,
                "bm25_score": r.bm25_score_teco,
                "score": r.compute_rank_booster_score_teco(),
            }
            for r in self._src_teco_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "telemetry_collector", "entity": "RankBooster", "rows": src_teco_rank_b_rows}, indent=2)

@dataclass
class SearchTelemetryCollectorQueryAstRecord:
    """Performance Telemetry Collector record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_teco_stage: str = "INDEXED"
    edit_dist_teco: float = 5.7
    src_teco_query__tags: List[str] = field(default_factory=lambda: ["SRC", "teco", "query_ast"])
    src_teco_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_teco(self, weight: float = 1.57) -> float:
        """Evaluate teco weighted edit_dist score for QueryAst."""
        src_teco_query__raw = (self.edit_dist_teco * weight) + 2.7
        src_teco_query__clamped = max(3.0, min(142.0, src_teco_query__raw))
        return round(src_teco_query__clamped, 4)

    def validate_query_ast_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst telemetry_collector invariants and edit_dist bounds [3.0, 142.0]."""
        src_teco_query__issues: List[str] = []
        if not self.query_ast_id:
            src_teco_query__issues.append("SRC-teco-06: missing query_ast_id")
        if self.edit_dist_teco < 3.0 or self.edit_dist_teco > 142.0:
            src_teco_query__issues.append(f"SRC-teco-06: edit_dist={self.edit_dist_teco} outside [3.0, 142.0]")
        if self.search_teco_stage not in SRC_TELEMETRY_COLLECTOR_STATES:
            src_teco_query__issues.append(f"SRC-teco-06: invalid stage {self.search_teco_stage}")
        return len(src_teco_query__issues) == 0, src_teco_query__issues


class SearchTelemetryCollectorQueryAstProcessor:
    """Performance Telemetry Collector processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 142
    SRC_QUERY_AST_FACTOR = 1.57

    def __init__(self):
        self._src_teco_query__registry: Dict[str, SearchTelemetryCollectorQueryAstRecord] = {}
        self._src_teco_query__audit: List[str] = []

    def upsert_query_ast_teco(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchTelemetryCollectorQueryAstRecord:
        """Create or update QueryAst record with edit_dist in telemetry_collector."""
        src_teco_query__rec = SearchTelemetryCollectorQueryAstRecord(
            query_ast_id=rec_id,
            search_teco_stage=stage,
            edit_dist_teco=float(value),
        )
        self._src_teco_query__registry[rec_id] = src_teco_query__rec
        self._src_teco_query__audit.append(f"SRC:teco:QueryAst:{rec_id}={value:.2f}")
        return src_teco_query__rec

    def quantiles_query_ast_band(self, src_teco_query__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for QueryAst edit_dist."""
        if not src_teco_query__values:
            return {"entity": "QueryAst", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_teco_query__sorted = sorted(round(v * self.SRC_QUERY_AST_FACTOR + 2.7, 4) for v in src_teco_query__values)
        src_teco_query__k = len(src_teco_query__sorted) - 1
        src_teco_query__p25 = src_teco_query__sorted[int(0.25 * src_teco_query__k)]
        src_teco_query__p50 = src_teco_query__sorted[int(0.50 * src_teco_query__k)]
        src_teco_query__p90 = src_teco_query__sorted[int(0.90 * src_teco_query__k)]
        return {
            "entity": "QueryAst",
            "metric": "edit_dist",
            "p25": src_teco_query__p25,
            "p50": src_teco_query__p50,
            "p90": src_teco_query__p90,
        }

    def filter_query_ast_above_teco(self, min_edit_dist: float = 20.5) -> List[SearchTelemetryCollectorQueryAstRecord]:
        """Return QueryAst records in telemetry_collector where edit_dist_teco >= threshold."""
        return [r for r in self._src_teco_query__registry.values() if r.edit_dist_teco >= min_edit_dist]

    def export_query_ast_snapshot_teco(self) -> str:
        """Serialize QueryAst telemetry_collector registry state as JSON snapshot."""
        src_teco_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_teco_stage,
                "edit_dist": r.edit_dist_teco,
                "score": r.compute_query_ast_score_teco(),
            }
            for r in self._src_teco_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "telemetry_collector", "entity": "QueryAst", "rows": src_teco_query__rows}, indent=2)
