"""Enterprise LMS Search: API Integration Contract.

Domain Code: SRC | Module: search.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_INTEGRATION_CONTRACT_VERSION = "2.6.6"
SRC_INTEGRATION_CONTRACT_SEED = 446
SRC_INTEGRATION_CONTRACT_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_INTEGRATION_CONTRACT_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchIntegrationContractDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.71
    edit_dist: float = 2.3
    query_ms: float = 96.0
    recall_pct: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["search", "src", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_integration_contract_446"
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

class SearchIntegrationContractService:
    """Specialized API Integration Contract controller for Search (SRC)."""

    def __init__(self, capacity: int = 146):
        self.capacity = capacity
        self._search_integration_contract_items: Dict[str, SearchIntegrationContractDescriptor] = {}
        self._search_integration_contract_events: List[str] = []

    def register_inverted_posting_src(self, item: SearchIntegrationContractDescriptor) -> SearchIntegrationContractDescriptor:
        """Register InvertedPosting descriptor inside Search integration_contract."""
        uid = item.search_uid
        self._search_integration_contract_items[uid] = item
        self._search_integration_contract_events.append(f"SRC:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_tf_idf_vector_src(self) -> Dict[str, Any]:
        """Summarize bm25_score and edit_dist across registered TfIdfVector records."""
        items = list(self._search_integration_contract_items.values())
        if not items:
            return {"domain": "search", "archetype": "integration_contract", "count": 0, "bm25_score_avg": 0.0}
        avg_m0 = sum(getattr(it, "bm25_score", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "edit_dist", 0.0) for it in items) / len(items)
        return {
            "domain": "search",
            "archetype": "integration_contract",
            "count": len(items),
            "bm25_score_avg": round(avg_m0, 4),
            "edit_dist_avg": round(avg_m1, 4),
        }

@dataclass
class SearchIntegrationContractInvertedPostingRecord:
    """API Integration Contract record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_inco_stage: str = "TOKENIZED"
    bm25_score_inco: float = 24.2
    src_inco_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "inco", "inverted_posting"])
    src_inco_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_inco(self, weight: float = 1.21) -> float:
        """Evaluate inco weighted bm25_score score for InvertedPosting."""
        src_inco_invert_raw = (self.bm25_score_inco * weight) + 2.2
        src_inco_invert_clamped = max(22.0, min(196.0, src_inco_invert_raw))
        return round(src_inco_invert_clamped, 4)

    def validate_inverted_posting_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting integration_contract invariants and bm25_score bounds [22.0, 196.0]."""
        src_inco_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_inco_invert_issues.append("SRC-inco-01: missing inverted_posting_id")
        if self.bm25_score_inco < 22.0 or self.bm25_score_inco > 196.0:
            src_inco_invert_issues.append(f"SRC-inco-01: bm25_score={self.bm25_score_inco} outside [22.0, 196.0]")
        if self.search_inco_stage not in SRC_INTEGRATION_CONTRACT_STATES:
            src_inco_invert_issues.append(f"SRC-inco-01: invalid stage {self.search_inco_stage}")
        return len(src_inco_invert_issues) == 0, src_inco_invert_issues


class SearchIntegrationContractInvertedPostingProcessor:
    """API Integration Contract processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 196
    SRC_INVERTED_POSTING_FACTOR = 1.21

    def __init__(self):
        self._src_inco_invert_registry: Dict[str, SearchIntegrationContractInvertedPostingRecord] = {}
        self._src_inco_invert_audit: List[str] = []

    def upsert_inverted_posting_inco(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchIntegrationContractInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in integration_contract."""
        src_inco_invert_rec = SearchIntegrationContractInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_inco_stage=stage,
            bm25_score_inco=float(value),
        )
        self._src_inco_invert_registry[rec_id] = src_inco_invert_rec
        self._src_inco_invert_audit.append(f"SRC:inco:InvertedPosting:{rec_id}={value:.2f}")
        return src_inco_invert_rec

    def entropy_inverted_posting_buckets(self, src_inco_invert_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for InvertedPosting."""
        if not src_inco_invert_points:
            return {"entity": "InvertedPosting", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        src_inco_invert_lo, src_inco_invert_hi = min(src_inco_invert_points), max(src_inco_invert_points)
        src_inco_invert_span = (src_inco_invert_hi - src_inco_invert_lo) or 1.0
        src_inco_invert_hist = [0] * bins
        for src_inco_invert_p in src_inco_invert_points:
            src_inco_invert_bi = min(bins - 1, int(((src_inco_invert_p - src_inco_invert_lo) / src_inco_invert_span) * bins))
            src_inco_invert_hist[src_inco_invert_bi] += 1
        src_inco_invert_tot = float(len(src_inco_invert_points))
        src_inco_invert_ent = -sum((c / src_inco_invert_tot) * math.log2(c / src_inco_invert_tot) for c in src_inco_invert_hist if c > 0)
        return {
            "entity": "InvertedPosting",
            "bins": src_inco_invert_hist,
            "entropy": round(src_inco_invert_ent, 4),
        }

    def filter_inverted_posting_above_inco(self, min_bm25_score: float = 22.0) -> List[SearchIntegrationContractInvertedPostingRecord]:
        """Return InvertedPosting records in integration_contract where bm25_score_inco >= threshold."""
        return [r for r in self._src_inco_invert_registry.values() if r.bm25_score_inco >= min_bm25_score]

    def export_inverted_posting_snapshot_inco(self) -> str:
        """Serialize InvertedPosting integration_contract registry state as JSON snapshot."""
        src_inco_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_inco_stage,
                "bm25_score": r.bm25_score_inco,
                "score": r.compute_inverted_posting_score_inco(),
            }
            for r in self._src_inco_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "integration_contract", "entity": "InvertedPosting", "rows": src_inco_invert_rows}, indent=2)

@dataclass
class SearchIntegrationContractTfIdfVectorRecord:
    """API Integration Contract record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_inco_stage: str = "INDEXED"
    edit_dist_inco: float = 12.5
    src_inco_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "inco", "tf_idf_vector"])
    src_inco_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_inco(self, weight: float = 1.38) -> float:
        """Evaluate inco weighted edit_dist score for TfIdfVector."""
        src_inco_tf_idf_raw = (self.edit_dist_inco * weight) + 4.5
        src_inco_tf_idf_clamped = max(8.0, min(75.0, src_inco_tf_idf_raw))
        return round(src_inco_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector integration_contract invariants and edit_dist bounds [8.0, 75.0]."""
        src_inco_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_inco_tf_idf_issues.append("SRC-inco-02: missing tf_idf_vector_id")
        if self.edit_dist_inco < 8.0 or self.edit_dist_inco > 75.0:
            src_inco_tf_idf_issues.append(f"SRC-inco-02: edit_dist={self.edit_dist_inco} outside [8.0, 75.0]")
        if self.search_inco_stage not in SRC_INTEGRATION_CONTRACT_STATES:
            src_inco_tf_idf_issues.append(f"SRC-inco-02: invalid stage {self.search_inco_stage}")
        return len(src_inco_tf_idf_issues) == 0, src_inco_tf_idf_issues


class SearchIntegrationContractTfIdfVectorProcessor:
    """API Integration Contract processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 75
    SRC_TF_IDF_VECTOR_FACTOR = 1.38

    def __init__(self):
        self._src_inco_tf_idf_registry: Dict[str, SearchIntegrationContractTfIdfVectorRecord] = {}
        self._src_inco_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_inco(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchIntegrationContractTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in integration_contract."""
        src_inco_tf_idf_rec = SearchIntegrationContractTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_inco_stage=stage,
            edit_dist_inco=float(value),
        )
        self._src_inco_tf_idf_registry[rec_id] = src_inco_tf_idf_rec
        self._src_inco_tf_idf_audit.append(f"SRC:inco:TfIdfVector:{rec_id}={value:.2f}")
        return src_inco_tf_idf_rec

    def evaluate_tf_idf_vector_cohort(self, src_inco_tf_idf_samples: List[float]) -> Dict[str, Any]:
        """Compute TfIdfVector cohort dispersion and z-score outlier count."""
        if not src_inco_tf_idf_samples:
            return {"entity": "TfIdfVector", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        src_inco_tf_idf_scaled = [round((v * self.SRC_TF_IDF_VECTOR_FACTOR) + 4.5, 4) for v in src_inco_tf_idf_samples]
        src_inco_tf_idf_n = len(src_inco_tf_idf_scaled)
        src_inco_tf_idf_mean = sum(src_inco_tf_idf_scaled) / float(src_inco_tf_idf_n)
        src_inco_tf_idf_var = sum((x - src_inco_tf_idf_mean) ** 2 for x in src_inco_tf_idf_scaled) / float(src_inco_tf_idf_n)
        src_inco_tf_idf_std = math.sqrt(src_inco_tf_idf_var) or 1e-6
        src_inco_tf_idf_outliers = sum(1 for x in src_inco_tf_idf_scaled if abs(x - src_inco_tf_idf_mean) > 2.0 * src_inco_tf_idf_std)
        return {
            "entity": "TfIdfVector",
            "metric": "edit_dist",
            "count": src_inco_tf_idf_n,
            "mean": round(src_inco_tf_idf_mean, 4),
            "std_dev": round(src_inco_tf_idf_std, 4),
            "outliers": src_inco_tf_idf_outliers,
        }

    def filter_tf_idf_vector_above_inco(self, min_edit_dist: float = 11.5) -> List[SearchIntegrationContractTfIdfVectorRecord]:
        """Return TfIdfVector records in integration_contract where edit_dist_inco >= threshold."""
        return [r for r in self._src_inco_tf_idf_registry.values() if r.edit_dist_inco >= min_edit_dist]

    def export_tf_idf_vector_snapshot_inco(self) -> str:
        """Serialize TfIdfVector integration_contract registry state as JSON snapshot."""
        src_inco_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_inco_stage,
                "edit_dist": r.edit_dist_inco,
                "score": r.compute_tf_idf_vector_score_inco(),
            }
            for r in self._src_inco_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "integration_contract", "entity": "TfIdfVector", "rows": src_inco_tf_idf_rows}, indent=2)

@dataclass
class SearchIntegrationContractFuzzyTriGramRecord:
    """API Integration Contract record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_inco_stage: str = "RANKED"
    query_ms_inco: float = 21.1
    src_inco_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "inco", "fuzzy_tri_gram"])
    src_inco_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_inco(self, weight: float = 1.55) -> float:
        """Evaluate inco weighted query_ms score for FuzzyTriGram."""
        src_inco_fuzzy__raw = (self.query_ms_inco * weight) + 2.1
        src_inco_fuzzy__clamped = max(19.0, min(104.0, src_inco_fuzzy__raw))
        return round(src_inco_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram integration_contract invariants and query_ms bounds [19.0, 104.0]."""
        src_inco_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_inco_fuzzy__issues.append("SRC-inco-03: missing fuzzy_tri_gram_id")
        if self.query_ms_inco < 19.0 or self.query_ms_inco > 104.0:
            src_inco_fuzzy__issues.append(f"SRC-inco-03: query_ms={self.query_ms_inco} outside [19.0, 104.0]")
        if self.search_inco_stage not in SRC_INTEGRATION_CONTRACT_STATES:
            src_inco_fuzzy__issues.append(f"SRC-inco-03: invalid stage {self.search_inco_stage}")
        return len(src_inco_fuzzy__issues) == 0, src_inco_fuzzy__issues


class SearchIntegrationContractFuzzyTriGramProcessor:
    """API Integration Contract processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 104
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.55

    def __init__(self):
        self._src_inco_fuzzy__registry: Dict[str, SearchIntegrationContractFuzzyTriGramRecord] = {}
        self._src_inco_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_inco(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchIntegrationContractFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in integration_contract."""
        src_inco_fuzzy__rec = SearchIntegrationContractFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_inco_stage=stage,
            query_ms_inco=float(value),
        )
        self._src_inco_fuzzy__registry[rec_id] = src_inco_fuzzy__rec
        self._src_inco_fuzzy__audit.append(f"SRC:inco:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_inco_fuzzy__rec

    def smooth_fuzzy_tri_gram_series(self, src_inco_fuzzy__series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over FuzzyTriGram query_ms time series."""
        if not src_inco_fuzzy__series:
            return {"entity": "FuzzyTriGram", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        src_inco_fuzzy__ema = src_inco_fuzzy__series[0] * self.SRC_FUZZY_TRI_GRAM_FACTOR
        src_inco_fuzzy__prev = src_inco_fuzzy__ema
        for src_inco_fuzzy__pt in src_inco_fuzzy__series[1:]:
            src_inco_fuzzy__prev = src_inco_fuzzy__ema
            src_inco_fuzzy__adj = (src_inco_fuzzy__pt * self.SRC_FUZZY_TRI_GRAM_FACTOR) + 2.1
            src_inco_fuzzy__ema = (alpha * src_inco_fuzzy__adj) + ((1.0 - alpha) * src_inco_fuzzy__ema)
        return {
            "entity": "FuzzyTriGram",
            "metric": "query_ms",
            "ema": round(src_inco_fuzzy__ema, 4),
            "slope": round(src_inco_fuzzy__ema - src_inco_fuzzy__prev, 4),
        }

    def filter_fuzzy_tri_gram_above_inco(self, min_query_ms: float = 26.0) -> List[SearchIntegrationContractFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in integration_contract where query_ms_inco >= threshold."""
        return [r for r in self._src_inco_fuzzy__registry.values() if r.query_ms_inco >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_inco(self) -> str:
        """Serialize FuzzyTriGram integration_contract registry state as JSON snapshot."""
        src_inco_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_inco_stage,
                "query_ms": r.query_ms_inco,
                "score": r.compute_fuzzy_tri_gram_score_inco(),
            }
            for r in self._src_inco_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "integration_contract", "entity": "FuzzyTriGram", "rows": src_inco_fuzzy__rows}, indent=2)

@dataclass
class SearchIntegrationContractFacetBucketRecord:
    """API Integration Contract record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_inco_stage: str = "CACHED"
    recall_pct_inco: float = 9.4
    src_inco_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "inco", "facet_bucket"])
    src_inco_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_inco(self, weight: float = 1.72) -> float:
        """Evaluate inco weighted recall_pct score for FacetBucket."""
        src_inco_facet__raw = (self.recall_pct_inco * weight) + 4.4
        src_inco_facet__clamped = max(5.0, min(133.0, src_inco_facet__raw))
        return round(src_inco_facet__clamped, 4)

    def validate_facet_bucket_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket integration_contract invariants and recall_pct bounds [5.0, 133.0]."""
        src_inco_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_inco_facet__issues.append("SRC-inco-04: missing facet_bucket_id")
        if self.recall_pct_inco < 5.0 or self.recall_pct_inco > 133.0:
            src_inco_facet__issues.append(f"SRC-inco-04: recall_pct={self.recall_pct_inco} outside [5.0, 133.0]")
        if self.search_inco_stage not in SRC_INTEGRATION_CONTRACT_STATES:
            src_inco_facet__issues.append(f"SRC-inco-04: invalid stage {self.search_inco_stage}")
        return len(src_inco_facet__issues) == 0, src_inco_facet__issues


class SearchIntegrationContractFacetBucketProcessor:
    """API Integration Contract processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 133
    SRC_FACET_BUCKET_FACTOR = 1.72

    def __init__(self):
        self._src_inco_facet__registry: Dict[str, SearchIntegrationContractFacetBucketRecord] = {}
        self._src_inco_facet__audit: List[str] = []

    def upsert_facet_bucket_inco(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchIntegrationContractFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in integration_contract."""
        src_inco_facet__rec = SearchIntegrationContractFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_inco_stage=stage,
            recall_pct_inco=float(value),
        )
        self._src_inco_facet__registry[rec_id] = src_inco_facet__rec
        self._src_inco_facet__audit.append(f"SRC:inco:FacetBucket:{rec_id}={value:.2f}")
        return src_inco_facet__rec

    def quantiles_facet_bucket_band(self, src_inco_facet__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FacetBucket recall_pct."""
        if not src_inco_facet__values:
            return {"entity": "FacetBucket", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_inco_facet__sorted = sorted(round(v * self.SRC_FACET_BUCKET_FACTOR + 4.4, 4) for v in src_inco_facet__values)
        src_inco_facet__k = len(src_inco_facet__sorted) - 1
        src_inco_facet__p25 = src_inco_facet__sorted[int(0.25 * src_inco_facet__k)]
        src_inco_facet__p50 = src_inco_facet__sorted[int(0.50 * src_inco_facet__k)]
        src_inco_facet__p90 = src_inco_facet__sorted[int(0.90 * src_inco_facet__k)]
        return {
            "entity": "FacetBucket",
            "metric": "recall_pct",
            "p25": src_inco_facet__p25,
            "p50": src_inco_facet__p50,
            "p90": src_inco_facet__p90,
        }

    def filter_facet_bucket_above_inco(self, min_recall_pct: float = 15.5) -> List[SearchIntegrationContractFacetBucketRecord]:
        """Return FacetBucket records in integration_contract where recall_pct_inco >= threshold."""
        return [r for r in self._src_inco_facet__registry.values() if r.recall_pct_inco >= min_recall_pct]

    def export_facet_bucket_snapshot_inco(self) -> str:
        """Serialize FacetBucket integration_contract registry state as JSON snapshot."""
        src_inco_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_inco_stage,
                "recall_pct": r.recall_pct_inco,
                "score": r.compute_facet_bucket_score_inco(),
            }
            for r in self._src_inco_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "integration_contract", "entity": "FacetBucket", "rows": src_inco_facet__rows}, indent=2)

@dataclass
class SearchIntegrationContractRankBoosterRecord:
    """API Integration Contract record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_inco_stage: str = "TOKENIZED"
    bm25_score_inco: float = 18.0
    src_inco_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "inco", "rank_booster"])
    src_inco_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_inco(self, weight: float = 1.04) -> float:
        """Evaluate inco weighted bm25_score score for RankBooster."""
        src_inco_rank_b_raw = (self.bm25_score_inco * weight) + 2.0
        src_inco_rank_b_clamped = max(16.0, min(162.0, src_inco_rank_b_raw))
        return round(src_inco_rank_b_clamped, 4)

    def validate_rank_booster_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster integration_contract invariants and bm25_score bounds [16.0, 162.0]."""
        src_inco_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_inco_rank_b_issues.append("SRC-inco-05: missing rank_booster_id")
        if self.bm25_score_inco < 16.0 or self.bm25_score_inco > 162.0:
            src_inco_rank_b_issues.append(f"SRC-inco-05: bm25_score={self.bm25_score_inco} outside [16.0, 162.0]")
        if self.search_inco_stage not in SRC_INTEGRATION_CONTRACT_STATES:
            src_inco_rank_b_issues.append(f"SRC-inco-05: invalid stage {self.search_inco_stage}")
        return len(src_inco_rank_b_issues) == 0, src_inco_rank_b_issues


class SearchIntegrationContractRankBoosterProcessor:
    """API Integration Contract processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 162
    SRC_RANK_BOOSTER_FACTOR = 1.04

    def __init__(self):
        self._src_inco_rank_b_registry: Dict[str, SearchIntegrationContractRankBoosterRecord] = {}
        self._src_inco_rank_b_audit: List[str] = []

    def upsert_rank_booster_inco(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchIntegrationContractRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in integration_contract."""
        src_inco_rank_b_rec = SearchIntegrationContractRankBoosterRecord(
            rank_booster_id=rec_id,
            search_inco_stage=stage,
            bm25_score_inco=float(value),
        )
        self._src_inco_rank_b_registry[rec_id] = src_inco_rank_b_rec
        self._src_inco_rank_b_audit.append(f"SRC:inco:RankBooster:{rec_id}={value:.2f}")
        return src_inco_rank_b_rec

    def audit_rank_booster_drift(self, src_inco_rank_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RankBooster threshold drift and integrity digest."""
        src_inco_rank_b_breaches = [x for x in src_inco_rank_b_obs if x < 16.0 or x > 162.0]
        src_inco_rank_b_digest_src = f"SRC:inco:RankBooster:{len(src_inco_rank_b_obs)}:{len(src_inco_rank_b_breaches)}"
        src_inco_rank_b_digest = hashlib.sha256(src_inco_rank_b_digest_src.encode("utf-8")).hexdigest()[:16]
        src_inco_rank_b_ratio = round(len(src_inco_rank_b_breaches) / float(len(src_inco_rank_b_obs)), 4) if src_inco_rank_b_obs else 0.0
        return {
            "entity": "RankBooster",
            "total": len(src_inco_rank_b_obs),
            "breaches": len(src_inco_rank_b_breaches),
            "breach_ratio": src_inco_rank_b_ratio,
            "digest": src_inco_rank_b_digest,
        }

    def filter_rank_booster_above_inco(self, min_bm25_score: float = 30.0) -> List[SearchIntegrationContractRankBoosterRecord]:
        """Return RankBooster records in integration_contract where bm25_score_inco >= threshold."""
        return [r for r in self._src_inco_rank_b_registry.values() if r.bm25_score_inco >= min_bm25_score]

    def export_rank_booster_snapshot_inco(self) -> str:
        """Serialize RankBooster integration_contract registry state as JSON snapshot."""
        src_inco_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_inco_stage,
                "bm25_score": r.bm25_score_inco,
                "score": r.compute_rank_booster_score_inco(),
            }
            for r in self._src_inco_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "integration_contract", "entity": "RankBooster", "rows": src_inco_rank_b_rows}, indent=2)

@dataclass
class SearchIntegrationContractQueryAstRecord:
    """API Integration Contract record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_inco_stage: str = "INDEXED"
    edit_dist_inco: float = 6.3
    src_inco_query__tags: List[str] = field(default_factory=lambda: ["SRC", "inco", "query_ast"])
    src_inco_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_inco(self, weight: float = 1.21) -> float:
        """Evaluate inco weighted edit_dist score for QueryAst."""
        src_inco_query__raw = (self.edit_dist_inco * weight) + 4.3
        src_inco_query__clamped = max(2.0, min(191.0, src_inco_query__raw))
        return round(src_inco_query__clamped, 4)

    def validate_query_ast_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst integration_contract invariants and edit_dist bounds [2.0, 191.0]."""
        src_inco_query__issues: List[str] = []
        if not self.query_ast_id:
            src_inco_query__issues.append("SRC-inco-06: missing query_ast_id")
        if self.edit_dist_inco < 2.0 or self.edit_dist_inco > 191.0:
            src_inco_query__issues.append(f"SRC-inco-06: edit_dist={self.edit_dist_inco} outside [2.0, 191.0]")
        if self.search_inco_stage not in SRC_INTEGRATION_CONTRACT_STATES:
            src_inco_query__issues.append(f"SRC-inco-06: invalid stage {self.search_inco_stage}")
        return len(src_inco_query__issues) == 0, src_inco_query__issues


class SearchIntegrationContractQueryAstProcessor:
    """API Integration Contract processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 191
    SRC_QUERY_AST_FACTOR = 1.21

    def __init__(self):
        self._src_inco_query__registry: Dict[str, SearchIntegrationContractQueryAstRecord] = {}
        self._src_inco_query__audit: List[str] = []

    def upsert_query_ast_inco(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchIntegrationContractQueryAstRecord:
        """Create or update QueryAst record with edit_dist in integration_contract."""
        src_inco_query__rec = SearchIntegrationContractQueryAstRecord(
            query_ast_id=rec_id,
            search_inco_stage=stage,
            edit_dist_inco=float(value),
        )
        self._src_inco_query__registry[rec_id] = src_inco_query__rec
        self._src_inco_query__audit.append(f"SRC:inco:QueryAst:{rec_id}={value:.2f}")
        return src_inco_query__rec

    def entropy_query_ast_buckets(self, src_inco_query__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for QueryAst."""
        if not src_inco_query__points:
            return {"entity": "QueryAst", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        src_inco_query__lo, src_inco_query__hi = min(src_inco_query__points), max(src_inco_query__points)
        src_inco_query__span = (src_inco_query__hi - src_inco_query__lo) or 1.0
        src_inco_query__hist = [0] * bins
        for src_inco_query__p in src_inco_query__points:
            src_inco_query__bi = min(bins - 1, int(((src_inco_query__p - src_inco_query__lo) / src_inco_query__span) * bins))
            src_inco_query__hist[src_inco_query__bi] += 1
        src_inco_query__tot = float(len(src_inco_query__points))
        src_inco_query__ent = -sum((c / src_inco_query__tot) * math.log2(c / src_inco_query__tot) for c in src_inco_query__hist if c > 0)
        return {
            "entity": "QueryAst",
            "bins": src_inco_query__hist,
            "entropy": round(src_inco_query__ent, 4),
        }

    def filter_query_ast_above_inco(self, min_edit_dist: float = 19.5) -> List[SearchIntegrationContractQueryAstRecord]:
        """Return QueryAst records in integration_contract where edit_dist_inco >= threshold."""
        return [r for r in self._src_inco_query__registry.values() if r.edit_dist_inco >= min_edit_dist]

    def export_query_ast_snapshot_inco(self) -> str:
        """Serialize QueryAst integration_contract registry state as JSON snapshot."""
        src_inco_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_inco_stage,
                "edit_dist": r.edit_dist_inco,
                "score": r.compute_query_ast_score_inco(),
            }
            for r in self._src_inco_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "integration_contract", "entity": "QueryAst", "rows": src_inco_query__rows}, indent=2)
