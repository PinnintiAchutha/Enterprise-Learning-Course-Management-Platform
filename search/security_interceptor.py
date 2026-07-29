"""Enterprise LMS Search: Security Boundary Interceptor.

Domain Code: SRC | Module: search.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
SRC_SECURITY_INTERCEPTOR_SEED = 411
SRC_SECURITY_INTERCEPTOR_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_SECURITY_INTERCEPTOR_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchSecurityInterceptorDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.36
    edit_dist: float = 2.05
    query_ms: float = 61.0
    recall_pct: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["search", "src", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_security_interceptor_411"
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

class SearchSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Search (SRC)."""

    def __init__(self, capacity: float = 31.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._search_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_inverted_posting_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for InvertedPosting actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._search_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._search_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._search_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_tf_idf_vector_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from TfIdfVector input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class SearchSecurityInterceptorInvertedPostingRecord:
    """Security Boundary Interceptor record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_sein_stage: str = "TOKENIZED"
    bm25_score_sein: float = 13.1
    src_sein_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "inverted_posting"])
    src_sein_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_sein(self, weight: float = 1.71) -> float:
        """Evaluate sein weighted bm25_score score for InvertedPosting."""
        src_sein_invert_raw = (self.bm25_score_sein * weight) + 1.1
        src_sein_invert_clamped = max(12.0, min(161.0, src_sein_invert_raw))
        return round(src_sein_invert_clamped, 4)

    def validate_inverted_posting_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting security_interceptor invariants and bm25_score bounds [12.0, 161.0]."""
        src_sein_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_sein_invert_issues.append("SRC-sein-01: missing inverted_posting_id")
        if self.bm25_score_sein < 12.0 or self.bm25_score_sein > 161.0:
            src_sein_invert_issues.append(f"SRC-sein-01: bm25_score={self.bm25_score_sein} outside [12.0, 161.0]")
        if self.search_sein_stage not in SRC_SECURITY_INTERCEPTOR_STATES:
            src_sein_invert_issues.append(f"SRC-sein-01: invalid stage {self.search_sein_stage}")
        return len(src_sein_invert_issues) == 0, src_sein_invert_issues


class SearchSecurityInterceptorInvertedPostingProcessor:
    """Security Boundary Interceptor processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 161
    SRC_INVERTED_POSTING_FACTOR = 1.71

    def __init__(self):
        self._src_sein_invert_registry: Dict[str, SearchSecurityInterceptorInvertedPostingRecord] = {}
        self._src_sein_invert_audit: List[str] = []

    def upsert_inverted_posting_sein(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchSecurityInterceptorInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in security_interceptor."""
        src_sein_invert_rec = SearchSecurityInterceptorInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_sein_stage=stage,
            bm25_score_sein=float(value),
        )
        self._src_sein_invert_registry[rec_id] = src_sein_invert_rec
        self._src_sein_invert_audit.append(f"SRC:sein:InvertedPosting:{rec_id}={value:.2f}")
        return src_sein_invert_rec

    def entropy_inverted_posting_buckets(self, src_sein_invert_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for InvertedPosting."""
        if not src_sein_invert_points:
            return {"entity": "InvertedPosting", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        src_sein_invert_lo, src_sein_invert_hi = min(src_sein_invert_points), max(src_sein_invert_points)
        src_sein_invert_span = (src_sein_invert_hi - src_sein_invert_lo) or 1.0
        src_sein_invert_hist = [0] * bins
        for src_sein_invert_p in src_sein_invert_points:
            src_sein_invert_bi = min(bins - 1, int(((src_sein_invert_p - src_sein_invert_lo) / src_sein_invert_span) * bins))
            src_sein_invert_hist[src_sein_invert_bi] += 1
        src_sein_invert_tot = float(len(src_sein_invert_points))
        src_sein_invert_ent = -sum((c / src_sein_invert_tot) * math.log2(c / src_sein_invert_tot) for c in src_sein_invert_hist if c > 0)
        return {
            "entity": "InvertedPosting",
            "bins": src_sein_invert_hist,
            "entropy": round(src_sein_invert_ent, 4),
        }

    def filter_inverted_posting_above_sein(self, min_bm25_score: float = 12.0) -> List[SearchSecurityInterceptorInvertedPostingRecord]:
        """Return InvertedPosting records in security_interceptor where bm25_score_sein >= threshold."""
        return [r for r in self._src_sein_invert_registry.values() if r.bm25_score_sein >= min_bm25_score]

    def export_inverted_posting_snapshot_sein(self) -> str:
        """Serialize InvertedPosting security_interceptor registry state as JSON snapshot."""
        src_sein_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_sein_stage,
                "bm25_score": r.bm25_score_sein,
                "score": r.compute_inverted_posting_score_sein(),
            }
            for r in self._src_sein_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "security_interceptor", "entity": "InvertedPosting", "rows": src_sein_invert_rows}, indent=2)

@dataclass
class SearchSecurityInterceptorTfIdfVectorRecord:
    """Security Boundary Interceptor record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_sein_stage: str = "INDEXED"
    edit_dist_sein: float = 27.6
    src_sein_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "tf_idf_vector"])
    src_sein_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_sein(self, weight: float = 1.03) -> float:
        """Evaluate sein weighted edit_dist score for TfIdfVector."""
        src_sein_tf_idf_raw = (self.edit_dist_sein * weight) + 4.6
        src_sein_tf_idf_clamped = max(23.0, min(190.0, src_sein_tf_idf_raw))
        return round(src_sein_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector security_interceptor invariants and edit_dist bounds [23.0, 190.0]."""
        src_sein_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_sein_tf_idf_issues.append("SRC-sein-02: missing tf_idf_vector_id")
        if self.edit_dist_sein < 23.0 or self.edit_dist_sein > 190.0:
            src_sein_tf_idf_issues.append(f"SRC-sein-02: edit_dist={self.edit_dist_sein} outside [23.0, 190.0]")
        if self.search_sein_stage not in SRC_SECURITY_INTERCEPTOR_STATES:
            src_sein_tf_idf_issues.append(f"SRC-sein-02: invalid stage {self.search_sein_stage}")
        return len(src_sein_tf_idf_issues) == 0, src_sein_tf_idf_issues


class SearchSecurityInterceptorTfIdfVectorProcessor:
    """Security Boundary Interceptor processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 190
    SRC_TF_IDF_VECTOR_FACTOR = 1.03

    def __init__(self):
        self._src_sein_tf_idf_registry: Dict[str, SearchSecurityInterceptorTfIdfVectorRecord] = {}
        self._src_sein_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_sein(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchSecurityInterceptorTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in security_interceptor."""
        src_sein_tf_idf_rec = SearchSecurityInterceptorTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_sein_stage=stage,
            edit_dist_sein=float(value),
        )
        self._src_sein_tf_idf_registry[rec_id] = src_sein_tf_idf_rec
        self._src_sein_tf_idf_audit.append(f"SRC:sein:TfIdfVector:{rec_id}={value:.2f}")
        return src_sein_tf_idf_rec

    def evaluate_tf_idf_vector_cohort(self, src_sein_tf_idf_samples: List[float]) -> Dict[str, Any]:
        """Compute TfIdfVector cohort dispersion and z-score outlier count."""
        if not src_sein_tf_idf_samples:
            return {"entity": "TfIdfVector", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        src_sein_tf_idf_scaled = [round((v * self.SRC_TF_IDF_VECTOR_FACTOR) + 4.6, 4) for v in src_sein_tf_idf_samples]
        src_sein_tf_idf_n = len(src_sein_tf_idf_scaled)
        src_sein_tf_idf_mean = sum(src_sein_tf_idf_scaled) / float(src_sein_tf_idf_n)
        src_sein_tf_idf_var = sum((x - src_sein_tf_idf_mean) ** 2 for x in src_sein_tf_idf_scaled) / float(src_sein_tf_idf_n)
        src_sein_tf_idf_std = math.sqrt(src_sein_tf_idf_var) or 1e-6
        src_sein_tf_idf_outliers = sum(1 for x in src_sein_tf_idf_scaled if abs(x - src_sein_tf_idf_mean) > 2.0 * src_sein_tf_idf_std)
        return {
            "entity": "TfIdfVector",
            "metric": "edit_dist",
            "count": src_sein_tf_idf_n,
            "mean": round(src_sein_tf_idf_mean, 4),
            "std_dev": round(src_sein_tf_idf_std, 4),
            "outliers": src_sein_tf_idf_outliers,
        }

    def filter_tf_idf_vector_above_sein(self, min_edit_dist: float = 26.5) -> List[SearchSecurityInterceptorTfIdfVectorRecord]:
        """Return TfIdfVector records in security_interceptor where edit_dist_sein >= threshold."""
        return [r for r in self._src_sein_tf_idf_registry.values() if r.edit_dist_sein >= min_edit_dist]

    def export_tf_idf_vector_snapshot_sein(self) -> str:
        """Serialize TfIdfVector security_interceptor registry state as JSON snapshot."""
        src_sein_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_sein_stage,
                "edit_dist": r.edit_dist_sein,
                "score": r.compute_tf_idf_vector_score_sein(),
            }
            for r in self._src_sein_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "security_interceptor", "entity": "TfIdfVector", "rows": src_sein_tf_idf_rows}, indent=2)

@dataclass
class SearchSecurityInterceptorFuzzyTriGramRecord:
    """Security Boundary Interceptor record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_sein_stage: str = "RANKED"
    query_ms_sein: float = 12.4
    src_sein_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "fuzzy_tri_gram"])
    src_sein_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_sein(self, weight: float = 1.2) -> float:
        """Evaluate sein weighted query_ms score for FuzzyTriGram."""
        src_sein_fuzzy__raw = (self.query_ms_sein * weight) + 3.4
        src_sein_fuzzy__clamped = max(9.0, min(69.0, src_sein_fuzzy__raw))
        return round(src_sein_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram security_interceptor invariants and query_ms bounds [9.0, 69.0]."""
        src_sein_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_sein_fuzzy__issues.append("SRC-sein-03: missing fuzzy_tri_gram_id")
        if self.query_ms_sein < 9.0 or self.query_ms_sein > 69.0:
            src_sein_fuzzy__issues.append(f"SRC-sein-03: query_ms={self.query_ms_sein} outside [9.0, 69.0]")
        if self.search_sein_stage not in SRC_SECURITY_INTERCEPTOR_STATES:
            src_sein_fuzzy__issues.append(f"SRC-sein-03: invalid stage {self.search_sein_stage}")
        return len(src_sein_fuzzy__issues) == 0, src_sein_fuzzy__issues


class SearchSecurityInterceptorFuzzyTriGramProcessor:
    """Security Boundary Interceptor processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 69
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.2

    def __init__(self):
        self._src_sein_fuzzy__registry: Dict[str, SearchSecurityInterceptorFuzzyTriGramRecord] = {}
        self._src_sein_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_sein(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchSecurityInterceptorFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in security_interceptor."""
        src_sein_fuzzy__rec = SearchSecurityInterceptorFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_sein_stage=stage,
            query_ms_sein=float(value),
        )
        self._src_sein_fuzzy__registry[rec_id] = src_sein_fuzzy__rec
        self._src_sein_fuzzy__audit.append(f"SRC:sein:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_sein_fuzzy__rec

    def smooth_fuzzy_tri_gram_series(self, src_sein_fuzzy__series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over FuzzyTriGram query_ms time series."""
        if not src_sein_fuzzy__series:
            return {"entity": "FuzzyTriGram", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        src_sein_fuzzy__ema = src_sein_fuzzy__series[0] * self.SRC_FUZZY_TRI_GRAM_FACTOR
        src_sein_fuzzy__prev = src_sein_fuzzy__ema
        for src_sein_fuzzy__pt in src_sein_fuzzy__series[1:]:
            src_sein_fuzzy__prev = src_sein_fuzzy__ema
            src_sein_fuzzy__adj = (src_sein_fuzzy__pt * self.SRC_FUZZY_TRI_GRAM_FACTOR) + 3.4
            src_sein_fuzzy__ema = (alpha * src_sein_fuzzy__adj) + ((1.0 - alpha) * src_sein_fuzzy__ema)
        return {
            "entity": "FuzzyTriGram",
            "metric": "query_ms",
            "ema": round(src_sein_fuzzy__ema, 4),
            "slope": round(src_sein_fuzzy__ema - src_sein_fuzzy__prev, 4),
        }

    def filter_fuzzy_tri_gram_above_sein(self, min_query_ms: float = 16.0) -> List[SearchSecurityInterceptorFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in security_interceptor where query_ms_sein >= threshold."""
        return [r for r in self._src_sein_fuzzy__registry.values() if r.query_ms_sein >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_sein(self) -> str:
        """Serialize FuzzyTriGram security_interceptor registry state as JSON snapshot."""
        src_sein_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_sein_stage,
                "query_ms": r.query_ms_sein,
                "score": r.compute_fuzzy_tri_gram_score_sein(),
            }
            for r in self._src_sein_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "security_interceptor", "entity": "FuzzyTriGram", "rows": src_sein_fuzzy__rows}, indent=2)

@dataclass
class SearchSecurityInterceptorFacetBucketRecord:
    """Security Boundary Interceptor record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_sein_stage: str = "CACHED"
    recall_pct_sein: float = 22.2
    src_sein_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "facet_bucket"])
    src_sein_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_sein(self, weight: float = 1.37) -> float:
        """Evaluate sein weighted recall_pct score for FacetBucket."""
        src_sein_facet__raw = (self.recall_pct_sein * weight) + 2.2
        src_sein_facet__clamped = max(20.0, min(98.0, src_sein_facet__raw))
        return round(src_sein_facet__clamped, 4)

    def validate_facet_bucket_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket security_interceptor invariants and recall_pct bounds [20.0, 98.0]."""
        src_sein_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_sein_facet__issues.append("SRC-sein-04: missing facet_bucket_id")
        if self.recall_pct_sein < 20.0 or self.recall_pct_sein > 98.0:
            src_sein_facet__issues.append(f"SRC-sein-04: recall_pct={self.recall_pct_sein} outside [20.0, 98.0]")
        if self.search_sein_stage not in SRC_SECURITY_INTERCEPTOR_STATES:
            src_sein_facet__issues.append(f"SRC-sein-04: invalid stage {self.search_sein_stage}")
        return len(src_sein_facet__issues) == 0, src_sein_facet__issues


class SearchSecurityInterceptorFacetBucketProcessor:
    """Security Boundary Interceptor processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 98
    SRC_FACET_BUCKET_FACTOR = 1.37

    def __init__(self):
        self._src_sein_facet__registry: Dict[str, SearchSecurityInterceptorFacetBucketRecord] = {}
        self._src_sein_facet__audit: List[str] = []

    def upsert_facet_bucket_sein(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchSecurityInterceptorFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in security_interceptor."""
        src_sein_facet__rec = SearchSecurityInterceptorFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_sein_stage=stage,
            recall_pct_sein=float(value),
        )
        self._src_sein_facet__registry[rec_id] = src_sein_facet__rec
        self._src_sein_facet__audit.append(f"SRC:sein:FacetBucket:{rec_id}={value:.2f}")
        return src_sein_facet__rec

    def quantiles_facet_bucket_band(self, src_sein_facet__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FacetBucket recall_pct."""
        if not src_sein_facet__values:
            return {"entity": "FacetBucket", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_sein_facet__sorted = sorted(round(v * self.SRC_FACET_BUCKET_FACTOR + 2.2, 4) for v in src_sein_facet__values)
        src_sein_facet__k = len(src_sein_facet__sorted) - 1
        src_sein_facet__p25 = src_sein_facet__sorted[int(0.25 * src_sein_facet__k)]
        src_sein_facet__p50 = src_sein_facet__sorted[int(0.50 * src_sein_facet__k)]
        src_sein_facet__p90 = src_sein_facet__sorted[int(0.90 * src_sein_facet__k)]
        return {
            "entity": "FacetBucket",
            "metric": "recall_pct",
            "p25": src_sein_facet__p25,
            "p50": src_sein_facet__p50,
            "p90": src_sein_facet__p90,
        }

    def filter_facet_bucket_above_sein(self, min_recall_pct: float = 30.5) -> List[SearchSecurityInterceptorFacetBucketRecord]:
        """Return FacetBucket records in security_interceptor where recall_pct_sein >= threshold."""
        return [r for r in self._src_sein_facet__registry.values() if r.recall_pct_sein >= min_recall_pct]

    def export_facet_bucket_snapshot_sein(self) -> str:
        """Serialize FacetBucket security_interceptor registry state as JSON snapshot."""
        src_sein_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_sein_stage,
                "recall_pct": r.recall_pct_sein,
                "score": r.compute_facet_bucket_score_sein(),
            }
            for r in self._src_sein_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "security_interceptor", "entity": "FacetBucket", "rows": src_sein_facet__rows}, indent=2)

@dataclass
class SearchSecurityInterceptorRankBoosterRecord:
    """Security Boundary Interceptor record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_sein_stage: str = "TOKENIZED"
    bm25_score_sein: float = 7.0
    src_sein_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "rank_booster"])
    src_sein_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_sein(self, weight: float = 1.54) -> float:
        """Evaluate sein weighted bm25_score score for RankBooster."""
        src_sein_rank_b_raw = (self.bm25_score_sein * weight) + 1.0
        src_sein_rank_b_clamped = max(6.0, min(127.0, src_sein_rank_b_raw))
        return round(src_sein_rank_b_clamped, 4)

    def validate_rank_booster_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster security_interceptor invariants and bm25_score bounds [6.0, 127.0]."""
        src_sein_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_sein_rank_b_issues.append("SRC-sein-05: missing rank_booster_id")
        if self.bm25_score_sein < 6.0 or self.bm25_score_sein > 127.0:
            src_sein_rank_b_issues.append(f"SRC-sein-05: bm25_score={self.bm25_score_sein} outside [6.0, 127.0]")
        if self.search_sein_stage not in SRC_SECURITY_INTERCEPTOR_STATES:
            src_sein_rank_b_issues.append(f"SRC-sein-05: invalid stage {self.search_sein_stage}")
        return len(src_sein_rank_b_issues) == 0, src_sein_rank_b_issues


class SearchSecurityInterceptorRankBoosterProcessor:
    """Security Boundary Interceptor processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 127
    SRC_RANK_BOOSTER_FACTOR = 1.54

    def __init__(self):
        self._src_sein_rank_b_registry: Dict[str, SearchSecurityInterceptorRankBoosterRecord] = {}
        self._src_sein_rank_b_audit: List[str] = []

    def upsert_rank_booster_sein(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchSecurityInterceptorRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in security_interceptor."""
        src_sein_rank_b_rec = SearchSecurityInterceptorRankBoosterRecord(
            rank_booster_id=rec_id,
            search_sein_stage=stage,
            bm25_score_sein=float(value),
        )
        self._src_sein_rank_b_registry[rec_id] = src_sein_rank_b_rec
        self._src_sein_rank_b_audit.append(f"SRC:sein:RankBooster:{rec_id}={value:.2f}")
        return src_sein_rank_b_rec

    def audit_rank_booster_drift(self, src_sein_rank_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RankBooster threshold drift and integrity digest."""
        src_sein_rank_b_breaches = [x for x in src_sein_rank_b_obs if x < 6.0 or x > 127.0]
        src_sein_rank_b_digest_src = f"SRC:sein:RankBooster:{len(src_sein_rank_b_obs)}:{len(src_sein_rank_b_breaches)}"
        src_sein_rank_b_digest = hashlib.sha256(src_sein_rank_b_digest_src.encode("utf-8")).hexdigest()[:16]
        src_sein_rank_b_ratio = round(len(src_sein_rank_b_breaches) / float(len(src_sein_rank_b_obs)), 4) if src_sein_rank_b_obs else 0.0
        return {
            "entity": "RankBooster",
            "total": len(src_sein_rank_b_obs),
            "breaches": len(src_sein_rank_b_breaches),
            "breach_ratio": src_sein_rank_b_ratio,
            "digest": src_sein_rank_b_digest,
        }

    def filter_rank_booster_above_sein(self, min_bm25_score: float = 20.0) -> List[SearchSecurityInterceptorRankBoosterRecord]:
        """Return RankBooster records in security_interceptor where bm25_score_sein >= threshold."""
        return [r for r in self._src_sein_rank_b_registry.values() if r.bm25_score_sein >= min_bm25_score]

    def export_rank_booster_snapshot_sein(self) -> str:
        """Serialize RankBooster security_interceptor registry state as JSON snapshot."""
        src_sein_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_sein_stage,
                "bm25_score": r.bm25_score_sein,
                "score": r.compute_rank_booster_score_sein(),
            }
            for r in self._src_sein_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "security_interceptor", "entity": "RankBooster", "rows": src_sein_rank_b_rows}, indent=2)

@dataclass
class SearchSecurityInterceptorQueryAstRecord:
    """Security Boundary Interceptor record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_sein_stage: str = "INDEXED"
    edit_dist_sein: float = 21.5
    src_sein_query__tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "query_ast"])
    src_sein_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_sein(self, weight: float = 1.71) -> float:
        """Evaluate sein weighted edit_dist score for QueryAst."""
        src_sein_query__raw = (self.edit_dist_sein * weight) + 4.5
        src_sein_query__clamped = max(17.0, min(156.0, src_sein_query__raw))
        return round(src_sein_query__clamped, 4)

    def validate_query_ast_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst security_interceptor invariants and edit_dist bounds [17.0, 156.0]."""
        src_sein_query__issues: List[str] = []
        if not self.query_ast_id:
            src_sein_query__issues.append("SRC-sein-06: missing query_ast_id")
        if self.edit_dist_sein < 17.0 or self.edit_dist_sein > 156.0:
            src_sein_query__issues.append(f"SRC-sein-06: edit_dist={self.edit_dist_sein} outside [17.0, 156.0]")
        if self.search_sein_stage not in SRC_SECURITY_INTERCEPTOR_STATES:
            src_sein_query__issues.append(f"SRC-sein-06: invalid stage {self.search_sein_stage}")
        return len(src_sein_query__issues) == 0, src_sein_query__issues


class SearchSecurityInterceptorQueryAstProcessor:
    """Security Boundary Interceptor processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 156
    SRC_QUERY_AST_FACTOR = 1.71

    def __init__(self):
        self._src_sein_query__registry: Dict[str, SearchSecurityInterceptorQueryAstRecord] = {}
        self._src_sein_query__audit: List[str] = []

    def upsert_query_ast_sein(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchSecurityInterceptorQueryAstRecord:
        """Create or update QueryAst record with edit_dist in security_interceptor."""
        src_sein_query__rec = SearchSecurityInterceptorQueryAstRecord(
            query_ast_id=rec_id,
            search_sein_stage=stage,
            edit_dist_sein=float(value),
        )
        self._src_sein_query__registry[rec_id] = src_sein_query__rec
        self._src_sein_query__audit.append(f"SRC:sein:QueryAst:{rec_id}={value:.2f}")
        return src_sein_query__rec

    def entropy_query_ast_buckets(self, src_sein_query__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QueryAst."""
        if not src_sein_query__points:
            return {"entity": "QueryAst", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        src_sein_query__lo, src_sein_query__hi = min(src_sein_query__points), max(src_sein_query__points)
        src_sein_query__span = (src_sein_query__hi - src_sein_query__lo) or 1.0
        src_sein_query__hist = [0] * bins
        for src_sein_query__p in src_sein_query__points:
            src_sein_query__bi = min(bins - 1, int(((src_sein_query__p - src_sein_query__lo) / src_sein_query__span) * bins))
            src_sein_query__hist[src_sein_query__bi] += 1
        src_sein_query__tot = float(len(src_sein_query__points))
        src_sein_query__ent = -sum((c / src_sein_query__tot) * math.log2(c / src_sein_query__tot) for c in src_sein_query__hist if c > 0)
        return {
            "entity": "QueryAst",
            "bins": src_sein_query__hist,
            "entropy": round(src_sein_query__ent, 4),
        }

    def filter_query_ast_above_sein(self, min_edit_dist: float = 34.5) -> List[SearchSecurityInterceptorQueryAstRecord]:
        """Return QueryAst records in security_interceptor where edit_dist_sein >= threshold."""
        return [r for r in self._src_sein_query__registry.values() if r.edit_dist_sein >= min_edit_dist]

    def export_query_ast_snapshot_sein(self) -> str:
        """Serialize QueryAst security_interceptor registry state as JSON snapshot."""
        src_sein_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_sein_stage,
                "edit_dist": r.edit_dist_sein,
                "score": r.compute_query_ast_score_sein(),
            }
            for r in self._src_sein_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "security_interceptor", "entity": "QueryAst", "rows": src_sein_query__rows}, indent=2)
