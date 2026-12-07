"""Enterprise LMS Search: Full-Text Search Indexer.

Domain Code: SRC | Module: search.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_SEARCH_INDEXER_VERSION = "2.6.8"
SRC_SEARCH_INDEXER_SEED = 418
SRC_SEARCH_INDEXER_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_SEARCH_INDEXER_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchSearchIndexerDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.43
    edit_dist: float = 2.4
    query_ms: float = 68.0
    recall_pct: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["search", "src", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_search_indexer_418"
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

class SearchSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Search (SRC)."""

    def __init__(self):
        self._search_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_src(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_inverted_posting(self, doc_id: str, text: str) -> int:
        """Index InvertedPosting document text into inverted postings."""
        tokens = self._tokenize_src(text)
        self._search_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_tf_idf_vector(self, query: str, limit: int = 23) -> List[Tuple[str, float]]:
        """Rank matching TfIdfVector documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_src(query)
        n_docs = len(self._search_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class SearchSearchIndexerInvertedPostingRecord:
    """Full-Text Search Indexer record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_sein_stage: str = "TOKENIZED"
    bm25_score_sein: float = 22.2
    src_sein_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "inverted_posting"])
    src_sein_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_sein(self, weight: float = 1.78) -> float:
        """Evaluate sein weighted bm25_score score for InvertedPosting."""
        src_sein_invert_raw = (self.bm25_score_sein * weight) + 3.2
        src_sein_invert_clamped = max(19.0, min(168.0, src_sein_invert_raw))
        return round(src_sein_invert_clamped, 4)

    def validate_inverted_posting_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting search_indexer invariants and bm25_score bounds [19.0, 168.0]."""
        src_sein_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_sein_invert_issues.append("SRC-sein-01: missing inverted_posting_id")
        if self.bm25_score_sein < 19.0 or self.bm25_score_sein > 168.0:
            src_sein_invert_issues.append(f"SRC-sein-01: bm25_score={self.bm25_score_sein} outside [19.0, 168.0]")
        if self.search_sein_stage not in SRC_SEARCH_INDEXER_STATES:
            src_sein_invert_issues.append(f"SRC-sein-01: invalid stage {self.search_sein_stage}")
        return len(src_sein_invert_issues) == 0, src_sein_invert_issues


class SearchSearchIndexerInvertedPostingProcessor:
    """Full-Text Search Indexer processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 168
    SRC_INVERTED_POSTING_FACTOR = 1.78

    def __init__(self):
        self._src_sein_invert_registry: Dict[str, SearchSearchIndexerInvertedPostingRecord] = {}
        self._src_sein_invert_audit: List[str] = []

    def upsert_inverted_posting_sein(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchSearchIndexerInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in search_indexer."""
        src_sein_invert_rec = SearchSearchIndexerInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_sein_stage=stage,
            bm25_score_sein=float(value),
        )
        self._src_sein_invert_registry[rec_id] = src_sein_invert_rec
        self._src_sein_invert_audit.append(f"SRC:sein:InvertedPosting:{rec_id}={value:.2f}")
        return src_sein_invert_rec

    def evaluate_inverted_posting_cohort(self, src_sein_invert_samples: List[float]) -> Dict[str, Any]:
        """Compute InvertedPosting cohort dispersion and z-score outlier count."""
        if not src_sein_invert_samples:
            return {"entity": "InvertedPosting", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        src_sein_invert_scaled = [round((v * self.SRC_INVERTED_POSTING_FACTOR) + 3.2, 4) for v in src_sein_invert_samples]
        src_sein_invert_n = len(src_sein_invert_scaled)
        src_sein_invert_mean = sum(src_sein_invert_scaled) / float(src_sein_invert_n)
        src_sein_invert_var = sum((x - src_sein_invert_mean) ** 2 for x in src_sein_invert_scaled) / float(src_sein_invert_n)
        src_sein_invert_std = math.sqrt(src_sein_invert_var) or 1e-6
        src_sein_invert_outliers = sum(1 for x in src_sein_invert_scaled if abs(x - src_sein_invert_mean) > 2.0 * src_sein_invert_std)
        return {
            "entity": "InvertedPosting",
            "metric": "bm25_score",
            "count": src_sein_invert_n,
            "mean": round(src_sein_invert_mean, 4),
            "std_dev": round(src_sein_invert_std, 4),
            "outliers": src_sein_invert_outliers,
        }

    def filter_inverted_posting_above_sein(self, min_bm25_score: float = 19.0) -> List[SearchSearchIndexerInvertedPostingRecord]:
        """Return InvertedPosting records in search_indexer where bm25_score_sein >= threshold."""
        return [r for r in self._src_sein_invert_registry.values() if r.bm25_score_sein >= min_bm25_score]

    def export_inverted_posting_snapshot_sein(self) -> str:
        """Serialize InvertedPosting search_indexer registry state as JSON snapshot."""
        src_sein_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_sein_stage,
                "bm25_score": r.bm25_score_sein,
                "score": r.compute_inverted_posting_score_sein(),
            }
            for r in self._src_sein_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "search_indexer", "entity": "InvertedPosting", "rows": src_sein_invert_rows}, indent=2)

@dataclass
class SearchSearchIndexerTfIdfVectorRecord:
    """Full-Text Search Indexer record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_sein_stage: str = "INDEXED"
    edit_dist_sein: float = 7.7
    src_sein_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "tf_idf_vector"])
    src_sein_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_sein(self, weight: float = 1.1) -> float:
        """Evaluate sein weighted edit_dist score for TfIdfVector."""
        src_sein_tf_idf_raw = (self.edit_dist_sein * weight) + 2.7
        src_sein_tf_idf_clamped = max(5.0, min(197.0, src_sein_tf_idf_raw))
        return round(src_sein_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector search_indexer invariants and edit_dist bounds [5.0, 197.0]."""
        src_sein_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_sein_tf_idf_issues.append("SRC-sein-02: missing tf_idf_vector_id")
        if self.edit_dist_sein < 5.0 or self.edit_dist_sein > 197.0:
            src_sein_tf_idf_issues.append(f"SRC-sein-02: edit_dist={self.edit_dist_sein} outside [5.0, 197.0]")
        if self.search_sein_stage not in SRC_SEARCH_INDEXER_STATES:
            src_sein_tf_idf_issues.append(f"SRC-sein-02: invalid stage {self.search_sein_stage}")
        return len(src_sein_tf_idf_issues) == 0, src_sein_tf_idf_issues


class SearchSearchIndexerTfIdfVectorProcessor:
    """Full-Text Search Indexer processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 197
    SRC_TF_IDF_VECTOR_FACTOR = 1.1

    def __init__(self):
        self._src_sein_tf_idf_registry: Dict[str, SearchSearchIndexerTfIdfVectorRecord] = {}
        self._src_sein_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_sein(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchSearchIndexerTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in search_indexer."""
        src_sein_tf_idf_rec = SearchSearchIndexerTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_sein_stage=stage,
            edit_dist_sein=float(value),
        )
        self._src_sein_tf_idf_registry[rec_id] = src_sein_tf_idf_rec
        self._src_sein_tf_idf_audit.append(f"SRC:sein:TfIdfVector:{rec_id}={value:.2f}")
        return src_sein_tf_idf_rec

    def smooth_tf_idf_vector_series(self, src_sein_tf_idf_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over TfIdfVector edit_dist time series."""
        if not src_sein_tf_idf_series:
            return {"entity": "TfIdfVector", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        src_sein_tf_idf_ema = src_sein_tf_idf_series[0] * self.SRC_TF_IDF_VECTOR_FACTOR
        src_sein_tf_idf_prev = src_sein_tf_idf_ema
        for src_sein_tf_idf_pt in src_sein_tf_idf_series[1:]:
            src_sein_tf_idf_prev = src_sein_tf_idf_ema
            src_sein_tf_idf_adj = (src_sein_tf_idf_pt * self.SRC_TF_IDF_VECTOR_FACTOR) + 2.7
            src_sein_tf_idf_ema = (alpha * src_sein_tf_idf_adj) + ((1.0 - alpha) * src_sein_tf_idf_ema)
        return {
            "entity": "TfIdfVector",
            "metric": "edit_dist",
            "ema": round(src_sein_tf_idf_ema, 4),
            "slope": round(src_sein_tf_idf_ema - src_sein_tf_idf_prev, 4),
        }

    def filter_tf_idf_vector_above_sein(self, min_edit_dist: float = 8.5) -> List[SearchSearchIndexerTfIdfVectorRecord]:
        """Return TfIdfVector records in search_indexer where edit_dist_sein >= threshold."""
        return [r for r in self._src_sein_tf_idf_registry.values() if r.edit_dist_sein >= min_edit_dist]

    def export_tf_idf_vector_snapshot_sein(self) -> str:
        """Serialize TfIdfVector search_indexer registry state as JSON snapshot."""
        src_sein_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_sein_stage,
                "edit_dist": r.edit_dist_sein,
                "score": r.compute_tf_idf_vector_score_sein(),
            }
            for r in self._src_sein_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "search_indexer", "entity": "TfIdfVector", "rows": src_sein_tf_idf_rows}, indent=2)

@dataclass
class SearchSearchIndexerFuzzyTriGramRecord:
    """Full-Text Search Indexer record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_sein_stage: str = "RANKED"
    query_ms_sein: float = 18.2
    src_sein_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "fuzzy_tri_gram"])
    src_sein_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_sein(self, weight: float = 1.27) -> float:
        """Evaluate sein weighted query_ms score for FuzzyTriGram."""
        src_sein_fuzzy__raw = (self.query_ms_sein * weight) + 2.2
        src_sein_fuzzy__clamped = max(16.0, min(76.0, src_sein_fuzzy__raw))
        return round(src_sein_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram search_indexer invariants and query_ms bounds [16.0, 76.0]."""
        src_sein_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_sein_fuzzy__issues.append("SRC-sein-03: missing fuzzy_tri_gram_id")
        if self.query_ms_sein < 16.0 or self.query_ms_sein > 76.0:
            src_sein_fuzzy__issues.append(f"SRC-sein-03: query_ms={self.query_ms_sein} outside [16.0, 76.0]")
        if self.search_sein_stage not in SRC_SEARCH_INDEXER_STATES:
            src_sein_fuzzy__issues.append(f"SRC-sein-03: invalid stage {self.search_sein_stage}")
        return len(src_sein_fuzzy__issues) == 0, src_sein_fuzzy__issues


class SearchSearchIndexerFuzzyTriGramProcessor:
    """Full-Text Search Indexer processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 76
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.27

    def __init__(self):
        self._src_sein_fuzzy__registry: Dict[str, SearchSearchIndexerFuzzyTriGramRecord] = {}
        self._src_sein_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_sein(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchSearchIndexerFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in search_indexer."""
        src_sein_fuzzy__rec = SearchSearchIndexerFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_sein_stage=stage,
            query_ms_sein=float(value),
        )
        self._src_sein_fuzzy__registry[rec_id] = src_sein_fuzzy__rec
        self._src_sein_fuzzy__audit.append(f"SRC:sein:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_sein_fuzzy__rec

    def quantiles_fuzzy_tri_gram_band(self, src_sein_fuzzy__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FuzzyTriGram query_ms."""
        if not src_sein_fuzzy__values:
            return {"entity": "FuzzyTriGram", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_sein_fuzzy__sorted = sorted(round(v * self.SRC_FUZZY_TRI_GRAM_FACTOR + 2.2, 4) for v in src_sein_fuzzy__values)
        src_sein_fuzzy__k = len(src_sein_fuzzy__sorted) - 1
        src_sein_fuzzy__p25 = src_sein_fuzzy__sorted[int(0.25 * src_sein_fuzzy__k)]
        src_sein_fuzzy__p50 = src_sein_fuzzy__sorted[int(0.50 * src_sein_fuzzy__k)]
        src_sein_fuzzy__p90 = src_sein_fuzzy__sorted[int(0.90 * src_sein_fuzzy__k)]
        return {
            "entity": "FuzzyTriGram",
            "metric": "query_ms",
            "p25": src_sein_fuzzy__p25,
            "p50": src_sein_fuzzy__p50,
            "p90": src_sein_fuzzy__p90,
        }

    def filter_fuzzy_tri_gram_above_sein(self, min_query_ms: float = 23.0) -> List[SearchSearchIndexerFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in search_indexer where query_ms_sein >= threshold."""
        return [r for r in self._src_sein_fuzzy__registry.values() if r.query_ms_sein >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_sein(self) -> str:
        """Serialize FuzzyTriGram search_indexer registry state as JSON snapshot."""
        src_sein_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_sein_stage,
                "query_ms": r.query_ms_sein,
                "score": r.compute_fuzzy_tri_gram_score_sein(),
            }
            for r in self._src_sein_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "search_indexer", "entity": "FuzzyTriGram", "rows": src_sein_fuzzy__rows}, indent=2)

@dataclass
class SearchSearchIndexerFacetBucketRecord:
    """Full-Text Search Indexer record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_sein_stage: str = "CACHED"
    recall_pct_sein: float = 3.7
    src_sein_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "facet_bucket"])
    src_sein_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_sein(self, weight: float = 1.44) -> float:
        """Evaluate sein weighted recall_pct score for FacetBucket."""
        src_sein_facet__raw = (self.recall_pct_sein * weight) + 1.7
        src_sein_facet__clamped = max(2.0, min(105.0, src_sein_facet__raw))
        return round(src_sein_facet__clamped, 4)

    def validate_facet_bucket_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket search_indexer invariants and recall_pct bounds [2.0, 105.0]."""
        src_sein_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_sein_facet__issues.append("SRC-sein-04: missing facet_bucket_id")
        if self.recall_pct_sein < 2.0 or self.recall_pct_sein > 105.0:
            src_sein_facet__issues.append(f"SRC-sein-04: recall_pct={self.recall_pct_sein} outside [2.0, 105.0]")
        if self.search_sein_stage not in SRC_SEARCH_INDEXER_STATES:
            src_sein_facet__issues.append(f"SRC-sein-04: invalid stage {self.search_sein_stage}")
        return len(src_sein_facet__issues) == 0, src_sein_facet__issues


class SearchSearchIndexerFacetBucketProcessor:
    """Full-Text Search Indexer processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 105
    SRC_FACET_BUCKET_FACTOR = 1.44

    def __init__(self):
        self._src_sein_facet__registry: Dict[str, SearchSearchIndexerFacetBucketRecord] = {}
        self._src_sein_facet__audit: List[str] = []

    def upsert_facet_bucket_sein(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchSearchIndexerFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in search_indexer."""
        src_sein_facet__rec = SearchSearchIndexerFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_sein_stage=stage,
            recall_pct_sein=float(value),
        )
        self._src_sein_facet__registry[rec_id] = src_sein_facet__rec
        self._src_sein_facet__audit.append(f"SRC:sein:FacetBucket:{rec_id}={value:.2f}")
        return src_sein_facet__rec

    def audit_facet_bucket_drift(self, src_sein_facet__obs: List[float]) -> Dict[str, Any]:
        """Evaluate FacetBucket threshold drift and integrity digest."""
        src_sein_facet__breaches = [x for x in src_sein_facet__obs if x < 2.0 or x > 105.0]
        src_sein_facet__digest_src = f"SRC:sein:FacetBucket:{len(src_sein_facet__obs)}:{len(src_sein_facet__breaches)}"
        src_sein_facet__digest = hashlib.sha256(src_sein_facet__digest_src.encode("utf-8")).hexdigest()[:16]
        src_sein_facet__ratio = round(len(src_sein_facet__breaches) / float(len(src_sein_facet__obs)), 4) if src_sein_facet__obs else 0.0
        return {
            "entity": "FacetBucket",
            "total": len(src_sein_facet__obs),
            "breaches": len(src_sein_facet__breaches),
            "breach_ratio": src_sein_facet__ratio,
            "digest": src_sein_facet__digest,
        }

    def filter_facet_bucket_above_sein(self, min_recall_pct: float = 12.5) -> List[SearchSearchIndexerFacetBucketRecord]:
        """Return FacetBucket records in search_indexer where recall_pct_sein >= threshold."""
        return [r for r in self._src_sein_facet__registry.values() if r.recall_pct_sein >= min_recall_pct]

    def export_facet_bucket_snapshot_sein(self) -> str:
        """Serialize FacetBucket search_indexer registry state as JSON snapshot."""
        src_sein_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_sein_stage,
                "recall_pct": r.recall_pct_sein,
                "score": r.compute_facet_bucket_score_sein(),
            }
            for r in self._src_sein_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "search_indexer", "entity": "FacetBucket", "rows": src_sein_facet__rows}, indent=2)

@dataclass
class SearchSearchIndexerRankBoosterRecord:
    """Full-Text Search Indexer record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_sein_stage: str = "TOKENIZED"
    bm25_score_sein: float = 14.2
    src_sein_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "rank_booster"])
    src_sein_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_sein(self, weight: float = 1.61) -> float:
        """Evaluate sein weighted bm25_score score for RankBooster."""
        src_sein_rank_b_raw = (self.bm25_score_sein * weight) + 1.2
        src_sein_rank_b_clamped = max(13.0, min(134.0, src_sein_rank_b_raw))
        return round(src_sein_rank_b_clamped, 4)

    def validate_rank_booster_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster search_indexer invariants and bm25_score bounds [13.0, 134.0]."""
        src_sein_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_sein_rank_b_issues.append("SRC-sein-05: missing rank_booster_id")
        if self.bm25_score_sein < 13.0 or self.bm25_score_sein > 134.0:
            src_sein_rank_b_issues.append(f"SRC-sein-05: bm25_score={self.bm25_score_sein} outside [13.0, 134.0]")
        if self.search_sein_stage not in SRC_SEARCH_INDEXER_STATES:
            src_sein_rank_b_issues.append(f"SRC-sein-05: invalid stage {self.search_sein_stage}")
        return len(src_sein_rank_b_issues) == 0, src_sein_rank_b_issues


class SearchSearchIndexerRankBoosterProcessor:
    """Full-Text Search Indexer processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 134
    SRC_RANK_BOOSTER_FACTOR = 1.61

    def __init__(self):
        self._src_sein_rank_b_registry: Dict[str, SearchSearchIndexerRankBoosterRecord] = {}
        self._src_sein_rank_b_audit: List[str] = []

    def upsert_rank_booster_sein(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchSearchIndexerRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in search_indexer."""
        src_sein_rank_b_rec = SearchSearchIndexerRankBoosterRecord(
            rank_booster_id=rec_id,
            search_sein_stage=stage,
            bm25_score_sein=float(value),
        )
        self._src_sein_rank_b_registry[rec_id] = src_sein_rank_b_rec
        self._src_sein_rank_b_audit.append(f"SRC:sein:RankBooster:{rec_id}={value:.2f}")
        return src_sein_rank_b_rec

    def entropy_rank_booster_buckets(self, src_sein_rank_b_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for RankBooster."""
        if not src_sein_rank_b_points:
            return {"entity": "RankBooster", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        src_sein_rank_b_lo, src_sein_rank_b_hi = min(src_sein_rank_b_points), max(src_sein_rank_b_points)
        src_sein_rank_b_span = (src_sein_rank_b_hi - src_sein_rank_b_lo) or 1.0
        src_sein_rank_b_hist = [0] * bins
        for src_sein_rank_b_p in src_sein_rank_b_points:
            src_sein_rank_b_bi = min(bins - 1, int(((src_sein_rank_b_p - src_sein_rank_b_lo) / src_sein_rank_b_span) * bins))
            src_sein_rank_b_hist[src_sein_rank_b_bi] += 1
        src_sein_rank_b_tot = float(len(src_sein_rank_b_points))
        src_sein_rank_b_ent = -sum((c / src_sein_rank_b_tot) * math.log2(c / src_sein_rank_b_tot) for c in src_sein_rank_b_hist if c > 0)
        return {
            "entity": "RankBooster",
            "bins": src_sein_rank_b_hist,
            "entropy": round(src_sein_rank_b_ent, 4),
        }

    def filter_rank_booster_above_sein(self, min_bm25_score: float = 27.0) -> List[SearchSearchIndexerRankBoosterRecord]:
        """Return RankBooster records in search_indexer where bm25_score_sein >= threshold."""
        return [r for r in self._src_sein_rank_b_registry.values() if r.bm25_score_sein >= min_bm25_score]

    def export_rank_booster_snapshot_sein(self) -> str:
        """Serialize RankBooster search_indexer registry state as JSON snapshot."""
        src_sein_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_sein_stage,
                "bm25_score": r.bm25_score_sein,
                "score": r.compute_rank_booster_score_sein(),
            }
            for r in self._src_sein_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "search_indexer", "entity": "RankBooster", "rows": src_sein_rank_b_rows}, indent=2)

@dataclass
class SearchSearchIndexerQueryAstRecord:
    """Full-Text Search Indexer record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_sein_stage: str = "INDEXED"
    edit_dist_sein: float = 24.7
    src_sein_query__tags: List[str] = field(default_factory=lambda: ["SRC", "sein", "query_ast"])
    src_sein_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_sein(self, weight: float = 1.78) -> float:
        """Evaluate sein weighted edit_dist score for QueryAst."""
        src_sein_query__raw = (self.edit_dist_sein * weight) + 0.7
        src_sein_query__clamped = max(24.0, min(163.0, src_sein_query__raw))
        return round(src_sein_query__clamped, 4)

    def validate_query_ast_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst search_indexer invariants and edit_dist bounds [24.0, 163.0]."""
        src_sein_query__issues: List[str] = []
        if not self.query_ast_id:
            src_sein_query__issues.append("SRC-sein-06: missing query_ast_id")
        if self.edit_dist_sein < 24.0 or self.edit_dist_sein > 163.0:
            src_sein_query__issues.append(f"SRC-sein-06: edit_dist={self.edit_dist_sein} outside [24.0, 163.0]")
        if self.search_sein_stage not in SRC_SEARCH_INDEXER_STATES:
            src_sein_query__issues.append(f"SRC-sein-06: invalid stage {self.search_sein_stage}")
        return len(src_sein_query__issues) == 0, src_sein_query__issues


class SearchSearchIndexerQueryAstProcessor:
    """Full-Text Search Indexer processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 163
    SRC_QUERY_AST_FACTOR = 1.78

    def __init__(self):
        self._src_sein_query__registry: Dict[str, SearchSearchIndexerQueryAstRecord] = {}
        self._src_sein_query__audit: List[str] = []

    def upsert_query_ast_sein(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchSearchIndexerQueryAstRecord:
        """Create or update QueryAst record with edit_dist in search_indexer."""
        src_sein_query__rec = SearchSearchIndexerQueryAstRecord(
            query_ast_id=rec_id,
            search_sein_stage=stage,
            edit_dist_sein=float(value),
        )
        self._src_sein_query__registry[rec_id] = src_sein_query__rec
        self._src_sein_query__audit.append(f"SRC:sein:QueryAst:{rec_id}={value:.2f}")
        return src_sein_query__rec

    def evaluate_query_ast_cohort(self, src_sein_query__samples: List[float]) -> Dict[str, Any]:
        """Compute QueryAst cohort dispersion and z-score outlier count."""
        if not src_sein_query__samples:
            return {"entity": "QueryAst", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        src_sein_query__scaled = [round((v * self.SRC_QUERY_AST_FACTOR) + 0.7, 4) for v in src_sein_query__samples]
        src_sein_query__n = len(src_sein_query__scaled)
        src_sein_query__mean = sum(src_sein_query__scaled) / float(src_sein_query__n)
        src_sein_query__var = sum((x - src_sein_query__mean) ** 2 for x in src_sein_query__scaled) / float(src_sein_query__n)
        src_sein_query__std = math.sqrt(src_sein_query__var) or 1e-6
        src_sein_query__outliers = sum(1 for x in src_sein_query__scaled if abs(x - src_sein_query__mean) > 2.0 * src_sein_query__std)
        return {
            "entity": "QueryAst",
            "metric": "edit_dist",
            "count": src_sein_query__n,
            "mean": round(src_sein_query__mean, 4),
            "std_dev": round(src_sein_query__std, 4),
            "outliers": src_sein_query__outliers,
        }

    def filter_query_ast_above_sein(self, min_edit_dist: float = 41.5) -> List[SearchSearchIndexerQueryAstRecord]:
        """Return QueryAst records in search_indexer where edit_dist_sein >= threshold."""
        return [r for r in self._src_sein_query__registry.values() if r.edit_dist_sein >= min_edit_dist]

    def export_query_ast_snapshot_sein(self) -> str:
        """Serialize QueryAst search_indexer registry state as JSON snapshot."""
        src_sein_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_sein_stage,
                "edit_dist": r.edit_dist_sein,
                "score": r.compute_query_ast_score_sein(),
            }
            for r in self._src_sein_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "search_indexer", "entity": "QueryAst", "rows": src_sein_query__rows}, indent=2)
