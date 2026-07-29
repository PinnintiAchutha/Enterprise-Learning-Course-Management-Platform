"""Enterprise LMS Search: Institutional Policy Evaluator.

Domain Code: SRC | Module: search.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_POLICY_EVALUATOR_VERSION = "2.6.0"
SRC_POLICY_EVALUATOR_SEED = 390
SRC_POLICY_EVALUATOR_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_POLICY_EVALUATOR_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchPolicyEvaluatorDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.65
    edit_dist: float = 1.0
    query_ms: float = 40.0
    recall_pct: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["search", "src", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_policy_evaluator_390"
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

class SearchPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Search (SRC)."""

    def __init__(self, capacity: int = 490):
        self.capacity = capacity
        self._search_policy_evaluator_items: Dict[str, SearchPolicyEvaluatorDescriptor] = {}
        self._search_policy_evaluator_events: List[str] = []

    def register_inverted_posting_src(self, item: SearchPolicyEvaluatorDescriptor) -> SearchPolicyEvaluatorDescriptor:
        """Register InvertedPosting descriptor inside Search policy_evaluator."""
        uid = item.search_uid
        self._search_policy_evaluator_items[uid] = item
        self._search_policy_evaluator_events.append(f"SRC:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_tf_idf_vector_src(self) -> Dict[str, Any]:
        """Summarize bm25_score and edit_dist across registered TfIdfVector records."""
        items = list(self._search_policy_evaluator_items.values())
        if not items:
            return {"domain": "search", "archetype": "policy_evaluator", "count": 0, "bm25_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "bm25_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "edit_dist", 0.0) for it in items) / len(items)
        return {
            "domain": "search",
            "archetype": "policy_evaluator",
            "count": len(items),
            "bm25_score_avg": round(avg_m0, 4),
            "edit_dist_avg": round(avg_m1, 4),
        }

@dataclass
class SearchPolicyEvaluatorInvertedPostingRecord:
    """Institutional Policy Evaluator record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_poev_stage: str = "TOKENIZED"
    bm25_score_poev: float = 20.2
    src_poev_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "poev", "inverted_posting"])
    src_poev_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_poev(self, weight: float = 1.5) -> float:
        """Evaluate poev weighted bm25_score score for InvertedPosting."""
        src_poev_invert_raw = (self.bm25_score_poev * weight) + 4.2
        src_poev_invert_clamped = max(16.0, min(140.0, src_poev_invert_raw))
        return round(src_poev_invert_clamped, 4)

    def validate_inverted_posting_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting policy_evaluator invariants and bm25_score bounds [16.0, 140.0]."""
        src_poev_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_poev_invert_issues.append("SRC-poev-01: missing inverted_posting_id")
        if self.bm25_score_poev < 16.0 or self.bm25_score_poev > 140.0:
            src_poev_invert_issues.append(f"SRC-poev-01: bm25_score={self.bm25_score_poev} outside [16.0, 140.0]")
        if self.search_poev_stage not in SRC_POLICY_EVALUATOR_STATES:
            src_poev_invert_issues.append(f"SRC-poev-01: invalid stage {self.search_poev_stage}")
        return len(src_poev_invert_issues) == 0, src_poev_invert_issues


class SearchPolicyEvaluatorInvertedPostingProcessor:
    """Institutional Policy Evaluator processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 140
    SRC_INVERTED_POSTING_FACTOR = 1.5

    def __init__(self):
        self._src_poev_invert_registry: Dict[str, SearchPolicyEvaluatorInvertedPostingRecord] = {}
        self._src_poev_invert_audit: List[str] = []

    def upsert_inverted_posting_poev(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchPolicyEvaluatorInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in policy_evaluator."""
        src_poev_invert_rec = SearchPolicyEvaluatorInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_poev_stage=stage,
            bm25_score_poev=float(value),
        )
        self._src_poev_invert_registry[rec_id] = src_poev_invert_rec
        self._src_poev_invert_audit.append(f"SRC:poev:InvertedPosting:{rec_id}={value:.2f}")
        return src_poev_invert_rec

    def smooth_inverted_posting_series(self, src_poev_invert_series: List[float], alpha: float = 0.45) -> Dict[str, Any]:
        """Apply exponential smoothing over InvertedPosting bm25_score time series."""
        if not src_poev_invert_series:
            return {"entity": "InvertedPosting", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        src_poev_invert_ema = src_poev_invert_series[0] * self.SRC_INVERTED_POSTING_FACTOR
        src_poev_invert_prev = src_poev_invert_ema
        for src_poev_invert_pt in src_poev_invert_series[1:]:
            src_poev_invert_prev = src_poev_invert_ema
            src_poev_invert_adj = (src_poev_invert_pt * self.SRC_INVERTED_POSTING_FACTOR) + 4.2
            src_poev_invert_ema = (alpha * src_poev_invert_adj) + ((1.0 - alpha) * src_poev_invert_ema)
        return {
            "entity": "InvertedPosting",
            "metric": "bm25_score",
            "ema": round(src_poev_invert_ema, 4),
            "slope": round(src_poev_invert_ema - src_poev_invert_prev, 4),
        }

    def filter_inverted_posting_above_poev(self, min_bm25_score: float = 16.0) -> List[SearchPolicyEvaluatorInvertedPostingRecord]:
        """Return InvertedPosting records in policy_evaluator where bm25_score_poev >= threshold."""
        return [r for r in self._src_poev_invert_registry.values() if r.bm25_score_poev >= min_bm25_score]

    def export_inverted_posting_snapshot_poev(self) -> str:
        """Serialize InvertedPosting policy_evaluator registry state as JSON snapshot."""
        src_poev_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_poev_stage,
                "bm25_score": r.bm25_score_poev,
                "score": r.compute_inverted_posting_score_poev(),
            }
            for r in self._src_poev_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "policy_evaluator", "entity": "InvertedPosting", "rows": src_poev_invert_rows}, indent=2)

@dataclass
class SearchPolicyEvaluatorTfIdfVectorRecord:
    """Institutional Policy Evaluator record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_poev_stage: str = "INDEXED"
    edit_dist_poev: float = 2.9
    src_poev_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "poev", "tf_idf_vector"])
    src_poev_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_poev(self, weight: float = 1.67) -> float:
        """Evaluate poev weighted edit_dist score for TfIdfVector."""
        src_poev_tf_idf_raw = (self.edit_dist_poev * weight) + 0.9
        src_poev_tf_idf_clamped = max(2.0, min(169.0, src_poev_tf_idf_raw))
        return round(src_poev_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector policy_evaluator invariants and edit_dist bounds [2.0, 169.0]."""
        src_poev_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_poev_tf_idf_issues.append("SRC-poev-02: missing tf_idf_vector_id")
        if self.edit_dist_poev < 2.0 or self.edit_dist_poev > 169.0:
            src_poev_tf_idf_issues.append(f"SRC-poev-02: edit_dist={self.edit_dist_poev} outside [2.0, 169.0]")
        if self.search_poev_stage not in SRC_POLICY_EVALUATOR_STATES:
            src_poev_tf_idf_issues.append(f"SRC-poev-02: invalid stage {self.search_poev_stage}")
        return len(src_poev_tf_idf_issues) == 0, src_poev_tf_idf_issues


class SearchPolicyEvaluatorTfIdfVectorProcessor:
    """Institutional Policy Evaluator processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 169
    SRC_TF_IDF_VECTOR_FACTOR = 1.67

    def __init__(self):
        self._src_poev_tf_idf_registry: Dict[str, SearchPolicyEvaluatorTfIdfVectorRecord] = {}
        self._src_poev_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_poev(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchPolicyEvaluatorTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in policy_evaluator."""
        src_poev_tf_idf_rec = SearchPolicyEvaluatorTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_poev_stage=stage,
            edit_dist_poev=float(value),
        )
        self._src_poev_tf_idf_registry[rec_id] = src_poev_tf_idf_rec
        self._src_poev_tf_idf_audit.append(f"SRC:poev:TfIdfVector:{rec_id}={value:.2f}")
        return src_poev_tf_idf_rec

    def quantiles_tf_idf_vector_band(self, src_poev_tf_idf_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TfIdfVector edit_dist."""
        if not src_poev_tf_idf_values:
            return {"entity": "TfIdfVector", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_poev_tf_idf_sorted = sorted(round(v * self.SRC_TF_IDF_VECTOR_FACTOR + 0.9, 4) for v in src_poev_tf_idf_values)
        src_poev_tf_idf_k = len(src_poev_tf_idf_sorted) - 1
        src_poev_tf_idf_p25 = src_poev_tf_idf_sorted[int(0.25 * src_poev_tf_idf_k)]
        src_poev_tf_idf_p50 = src_poev_tf_idf_sorted[int(0.50 * src_poev_tf_idf_k)]
        src_poev_tf_idf_p90 = src_poev_tf_idf_sorted[int(0.90 * src_poev_tf_idf_k)]
        return {
            "entity": "TfIdfVector",
            "metric": "edit_dist",
            "p25": src_poev_tf_idf_p25,
            "p50": src_poev_tf_idf_p50,
            "p90": src_poev_tf_idf_p90,
        }

    def filter_tf_idf_vector_above_poev(self, min_edit_dist: float = 5.5) -> List[SearchPolicyEvaluatorTfIdfVectorRecord]:
        """Return TfIdfVector records in policy_evaluator where edit_dist_poev >= threshold."""
        return [r for r in self._src_poev_tf_idf_registry.values() if r.edit_dist_poev >= min_edit_dist]

    def export_tf_idf_vector_snapshot_poev(self) -> str:
        """Serialize TfIdfVector policy_evaluator registry state as JSON snapshot."""
        src_poev_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_poev_stage,
                "edit_dist": r.edit_dist_poev,
                "score": r.compute_tf_idf_vector_score_poev(),
            }
            for r in self._src_poev_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "policy_evaluator", "entity": "TfIdfVector", "rows": src_poev_tf_idf_rows}, indent=2)

@dataclass
class SearchPolicyEvaluatorFuzzyTriGramRecord:
    """Institutional Policy Evaluator record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_poev_stage: str = "RANKED"
    query_ms_poev: float = 15.3
    src_poev_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "poev", "fuzzy_tri_gram"])
    src_poev_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_poev(self, weight: float = 1.84) -> float:
        """Evaluate poev weighted query_ms score for FuzzyTriGram."""
        src_poev_fuzzy__raw = (self.query_ms_poev * weight) + 2.3
        src_poev_fuzzy__clamped = max(13.0, min(198.0, src_poev_fuzzy__raw))
        return round(src_poev_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram policy_evaluator invariants and query_ms bounds [13.0, 198.0]."""
        src_poev_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_poev_fuzzy__issues.append("SRC-poev-03: missing fuzzy_tri_gram_id")
        if self.query_ms_poev < 13.0 or self.query_ms_poev > 198.0:
            src_poev_fuzzy__issues.append(f"SRC-poev-03: query_ms={self.query_ms_poev} outside [13.0, 198.0]")
        if self.search_poev_stage not in SRC_POLICY_EVALUATOR_STATES:
            src_poev_fuzzy__issues.append(f"SRC-poev-03: invalid stage {self.search_poev_stage}")
        return len(src_poev_fuzzy__issues) == 0, src_poev_fuzzy__issues


class SearchPolicyEvaluatorFuzzyTriGramProcessor:
    """Institutional Policy Evaluator processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 198
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.84

    def __init__(self):
        self._src_poev_fuzzy__registry: Dict[str, SearchPolicyEvaluatorFuzzyTriGramRecord] = {}
        self._src_poev_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_poev(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchPolicyEvaluatorFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in policy_evaluator."""
        src_poev_fuzzy__rec = SearchPolicyEvaluatorFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_poev_stage=stage,
            query_ms_poev=float(value),
        )
        self._src_poev_fuzzy__registry[rec_id] = src_poev_fuzzy__rec
        self._src_poev_fuzzy__audit.append(f"SRC:poev:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_poev_fuzzy__rec

    def audit_fuzzy_tri_gram_drift(self, src_poev_fuzzy__obs: List[float]) -> Dict[str, Any]:
        """Evaluate FuzzyTriGram threshold drift and integrity digest."""
        src_poev_fuzzy__breaches = [x for x in src_poev_fuzzy__obs if x < 13.0 or x > 198.0]
        src_poev_fuzzy__digest_src = f"SRC:poev:FuzzyTriGram:{len(src_poev_fuzzy__obs)}:{len(src_poev_fuzzy__breaches)}"
        src_poev_fuzzy__digest = hashlib.sha256(src_poev_fuzzy__digest_src.encode("utf-8")).hexdigest()[:16]
        src_poev_fuzzy__ratio = round(len(src_poev_fuzzy__breaches) / float(len(src_poev_fuzzy__obs)), 4) if src_poev_fuzzy__obs else 0.0
        return {
            "entity": "FuzzyTriGram",
            "total": len(src_poev_fuzzy__obs),
            "breaches": len(src_poev_fuzzy__breaches),
            "breach_ratio": src_poev_fuzzy__ratio,
            "digest": src_poev_fuzzy__digest,
        }

    def filter_fuzzy_tri_gram_above_poev(self, min_query_ms: float = 20.0) -> List[SearchPolicyEvaluatorFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in policy_evaluator where query_ms_poev >= threshold."""
        return [r for r in self._src_poev_fuzzy__registry.values() if r.query_ms_poev >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_poev(self) -> str:
        """Serialize FuzzyTriGram policy_evaluator registry state as JSON snapshot."""
        src_poev_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_poev_stage,
                "query_ms": r.query_ms_poev,
                "score": r.compute_fuzzy_tri_gram_score_poev(),
            }
            for r in self._src_poev_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "policy_evaluator", "entity": "FuzzyTriGram", "rows": src_poev_fuzzy__rows}, indent=2)

@dataclass
class SearchPolicyEvaluatorFacetBucketRecord:
    """Institutional Policy Evaluator record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_poev_stage: str = "CACHED"
    recall_pct_poev: float = 27.7
    src_poev_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "poev", "facet_bucket"])
    src_poev_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_poev(self, weight: float = 1.16) -> float:
        """Evaluate poev weighted recall_pct score for FacetBucket."""
        src_poev_facet__raw = (self.recall_pct_poev * weight) + 3.7
        src_poev_facet__clamped = max(24.0, min(77.0, src_poev_facet__raw))
        return round(src_poev_facet__clamped, 4)

    def validate_facet_bucket_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket policy_evaluator invariants and recall_pct bounds [24.0, 77.0]."""
        src_poev_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_poev_facet__issues.append("SRC-poev-04: missing facet_bucket_id")
        if self.recall_pct_poev < 24.0 or self.recall_pct_poev > 77.0:
            src_poev_facet__issues.append(f"SRC-poev-04: recall_pct={self.recall_pct_poev} outside [24.0, 77.0]")
        if self.search_poev_stage not in SRC_POLICY_EVALUATOR_STATES:
            src_poev_facet__issues.append(f"SRC-poev-04: invalid stage {self.search_poev_stage}")
        return len(src_poev_facet__issues) == 0, src_poev_facet__issues


class SearchPolicyEvaluatorFacetBucketProcessor:
    """Institutional Policy Evaluator processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 77
    SRC_FACET_BUCKET_FACTOR = 1.16

    def __init__(self):
        self._src_poev_facet__registry: Dict[str, SearchPolicyEvaluatorFacetBucketRecord] = {}
        self._src_poev_facet__audit: List[str] = []

    def upsert_facet_bucket_poev(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchPolicyEvaluatorFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in policy_evaluator."""
        src_poev_facet__rec = SearchPolicyEvaluatorFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_poev_stage=stage,
            recall_pct_poev=float(value),
        )
        self._src_poev_facet__registry[rec_id] = src_poev_facet__rec
        self._src_poev_facet__audit.append(f"SRC:poev:FacetBucket:{rec_id}={value:.2f}")
        return src_poev_facet__rec

    def entropy_facet_bucket_buckets(self, src_poev_facet__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for FacetBucket."""
        if not src_poev_facet__points:
            return {"entity": "FacetBucket", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        src_poev_facet__lo, src_poev_facet__hi = min(src_poev_facet__points), max(src_poev_facet__points)
        src_poev_facet__span = (src_poev_facet__hi - src_poev_facet__lo) or 1.0
        src_poev_facet__hist = [0] * bins
        for src_poev_facet__p in src_poev_facet__points:
            src_poev_facet__bi = min(bins - 1, int(((src_poev_facet__p - src_poev_facet__lo) / src_poev_facet__span) * bins))
            src_poev_facet__hist[src_poev_facet__bi] += 1
        src_poev_facet__tot = float(len(src_poev_facet__points))
        src_poev_facet__ent = -sum((c / src_poev_facet__tot) * math.log2(c / src_poev_facet__tot) for c in src_poev_facet__hist if c > 0)
        return {
            "entity": "FacetBucket",
            "bins": src_poev_facet__hist,
            "entropy": round(src_poev_facet__ent, 4),
        }

    def filter_facet_bucket_above_poev(self, min_recall_pct: float = 34.5) -> List[SearchPolicyEvaluatorFacetBucketRecord]:
        """Return FacetBucket records in policy_evaluator where recall_pct_poev >= threshold."""
        return [r for r in self._src_poev_facet__registry.values() if r.recall_pct_poev >= min_recall_pct]

    def export_facet_bucket_snapshot_poev(self) -> str:
        """Serialize FacetBucket policy_evaluator registry state as JSON snapshot."""
        src_poev_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_poev_stage,
                "recall_pct": r.recall_pct_poev,
                "score": r.compute_facet_bucket_score_poev(),
            }
            for r in self._src_poev_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "policy_evaluator", "entity": "FacetBucket", "rows": src_poev_facet__rows}, indent=2)

@dataclass
class SearchPolicyEvaluatorRankBoosterRecord:
    """Institutional Policy Evaluator record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_poev_stage: str = "TOKENIZED"
    bm25_score_poev: float = 10.4
    src_poev_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "poev", "rank_booster"])
    src_poev_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_poev(self, weight: float = 1.33) -> float:
        """Evaluate poev weighted bm25_score score for RankBooster."""
        src_poev_rank_b_raw = (self.bm25_score_poev * weight) + 0.4
        src_poev_rank_b_clamped = max(10.0, min(106.0, src_poev_rank_b_raw))
        return round(src_poev_rank_b_clamped, 4)

    def validate_rank_booster_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster policy_evaluator invariants and bm25_score bounds [10.0, 106.0]."""
        src_poev_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_poev_rank_b_issues.append("SRC-poev-05: missing rank_booster_id")
        if self.bm25_score_poev < 10.0 or self.bm25_score_poev > 106.0:
            src_poev_rank_b_issues.append(f"SRC-poev-05: bm25_score={self.bm25_score_poev} outside [10.0, 106.0]")
        if self.search_poev_stage not in SRC_POLICY_EVALUATOR_STATES:
            src_poev_rank_b_issues.append(f"SRC-poev-05: invalid stage {self.search_poev_stage}")
        return len(src_poev_rank_b_issues) == 0, src_poev_rank_b_issues


class SearchPolicyEvaluatorRankBoosterProcessor:
    """Institutional Policy Evaluator processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 106
    SRC_RANK_BOOSTER_FACTOR = 1.33

    def __init__(self):
        self._src_poev_rank_b_registry: Dict[str, SearchPolicyEvaluatorRankBoosterRecord] = {}
        self._src_poev_rank_b_audit: List[str] = []

    def upsert_rank_booster_poev(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchPolicyEvaluatorRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in policy_evaluator."""
        src_poev_rank_b_rec = SearchPolicyEvaluatorRankBoosterRecord(
            rank_booster_id=rec_id,
            search_poev_stage=stage,
            bm25_score_poev=float(value),
        )
        self._src_poev_rank_b_registry[rec_id] = src_poev_rank_b_rec
        self._src_poev_rank_b_audit.append(f"SRC:poev:RankBooster:{rec_id}={value:.2f}")
        return src_poev_rank_b_rec

    def evaluate_rank_booster_cohort(self, src_poev_rank_b_samples: List[float]) -> Dict[str, Any]:
        """Compute RankBooster cohort dispersion and z-score outlier count."""
        if not src_poev_rank_b_samples:
            return {"entity": "RankBooster", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        src_poev_rank_b_scaled = [round((v * self.SRC_RANK_BOOSTER_FACTOR) + 0.4, 4) for v in src_poev_rank_b_samples]
        src_poev_rank_b_n = len(src_poev_rank_b_scaled)
        src_poev_rank_b_mean = sum(src_poev_rank_b_scaled) / float(src_poev_rank_b_n)
        src_poev_rank_b_var = sum((x - src_poev_rank_b_mean) ** 2 for x in src_poev_rank_b_scaled) / float(src_poev_rank_b_n)
        src_poev_rank_b_std = math.sqrt(src_poev_rank_b_var) or 1e-6
        src_poev_rank_b_outliers = sum(1 for x in src_poev_rank_b_scaled if abs(x - src_poev_rank_b_mean) > 2.0 * src_poev_rank_b_std)
        return {
            "entity": "RankBooster",
            "metric": "bm25_score",
            "count": src_poev_rank_b_n,
            "mean": round(src_poev_rank_b_mean, 4),
            "std_dev": round(src_poev_rank_b_std, 4),
            "outliers": src_poev_rank_b_outliers,
        }

    def filter_rank_booster_above_poev(self, min_bm25_score: float = 24.0) -> List[SearchPolicyEvaluatorRankBoosterRecord]:
        """Return RankBooster records in policy_evaluator where bm25_score_poev >= threshold."""
        return [r for r in self._src_poev_rank_b_registry.values() if r.bm25_score_poev >= min_bm25_score]

    def export_rank_booster_snapshot_poev(self) -> str:
        """Serialize RankBooster policy_evaluator registry state as JSON snapshot."""
        src_poev_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_poev_stage,
                "bm25_score": r.bm25_score_poev,
                "score": r.compute_rank_booster_score_poev(),
            }
            for r in self._src_poev_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "policy_evaluator", "entity": "RankBooster", "rows": src_poev_rank_b_rows}, indent=2)

@dataclass
class SearchPolicyEvaluatorQueryAstRecord:
    """Institutional Policy Evaluator record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_poev_stage: str = "INDEXED"
    edit_dist_poev: float = 22.8
    src_poev_query__tags: List[str] = field(default_factory=lambda: ["SRC", "poev", "query_ast"])
    src_poev_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_poev(self, weight: float = 1.5) -> float:
        """Evaluate poev weighted edit_dist score for QueryAst."""
        src_poev_query__raw = (self.edit_dist_poev * weight) + 1.8
        src_poev_query__clamped = max(21.0, min(135.0, src_poev_query__raw))
        return round(src_poev_query__clamped, 4)

    def validate_query_ast_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst policy_evaluator invariants and edit_dist bounds [21.0, 135.0]."""
        src_poev_query__issues: List[str] = []
        if not self.query_ast_id:
            src_poev_query__issues.append("SRC-poev-06: missing query_ast_id")
        if self.edit_dist_poev < 21.0 or self.edit_dist_poev > 135.0:
            src_poev_query__issues.append(f"SRC-poev-06: edit_dist={self.edit_dist_poev} outside [21.0, 135.0]")
        if self.search_poev_stage not in SRC_POLICY_EVALUATOR_STATES:
            src_poev_query__issues.append(f"SRC-poev-06: invalid stage {self.search_poev_stage}")
        return len(src_poev_query__issues) == 0, src_poev_query__issues


class SearchPolicyEvaluatorQueryAstProcessor:
    """Institutional Policy Evaluator processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 135
    SRC_QUERY_AST_FACTOR = 1.5

    def __init__(self):
        self._src_poev_query__registry: Dict[str, SearchPolicyEvaluatorQueryAstRecord] = {}
        self._src_poev_query__audit: List[str] = []

    def upsert_query_ast_poev(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchPolicyEvaluatorQueryAstRecord:
        """Create or update QueryAst record with edit_dist in policy_evaluator."""
        src_poev_query__rec = SearchPolicyEvaluatorQueryAstRecord(
            query_ast_id=rec_id,
            search_poev_stage=stage,
            edit_dist_poev=float(value),
        )
        self._src_poev_query__registry[rec_id] = src_poev_query__rec
        self._src_poev_query__audit.append(f"SRC:poev:QueryAst:{rec_id}={value:.2f}")
        return src_poev_query__rec

    def smooth_query_ast_series(self, src_poev_query__series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over QueryAst edit_dist time series."""
        if not src_poev_query__series:
            return {"entity": "QueryAst", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        src_poev_query__ema = src_poev_query__series[0] * self.SRC_QUERY_AST_FACTOR
        src_poev_query__prev = src_poev_query__ema
        for src_poev_query__pt in src_poev_query__series[1:]:
            src_poev_query__prev = src_poev_query__ema
            src_poev_query__adj = (src_poev_query__pt * self.SRC_QUERY_AST_FACTOR) + 1.8
            src_poev_query__ema = (alpha * src_poev_query__adj) + ((1.0 - alpha) * src_poev_query__ema)
        return {
            "entity": "QueryAst",
            "metric": "edit_dist",
            "ema": round(src_poev_query__ema, 4),
            "slope": round(src_poev_query__ema - src_poev_query__prev, 4),
        }

    def filter_query_ast_above_poev(self, min_edit_dist: float = 38.5) -> List[SearchPolicyEvaluatorQueryAstRecord]:
        """Return QueryAst records in policy_evaluator where edit_dist_poev >= threshold."""
        return [r for r in self._src_poev_query__registry.values() if r.edit_dist_poev >= min_edit_dist]

    def export_query_ast_snapshot_poev(self) -> str:
        """Serialize QueryAst policy_evaluator registry state as JSON snapshot."""
        src_poev_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_poev_stage,
                "edit_dist": r.edit_dist_poev,
                "score": r.compute_query_ast_score_poev(),
            }
            for r in self._src_poev_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "policy_evaluator", "entity": "QueryAst", "rows": src_poev_query__rows}, indent=2)
