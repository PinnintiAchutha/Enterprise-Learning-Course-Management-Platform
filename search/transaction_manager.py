"""Enterprise LMS Search: Transaction & Rollback Manager.

Domain Code: SRC | Module: search.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_TRANSACTION_MANAGER_VERSION = "2.6.7"
SRC_TRANSACTION_MANAGER_SEED = 327
SRC_TRANSACTION_MANAGER_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_TRANSACTION_MANAGER_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchTransactionManagerDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.52
    edit_dist: float = 2.35
    query_ms: float = 67.0
    recall_pct: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["search", "src", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_transaction_manager_327"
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

class SearchTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Search (SRC)."""

    def __init__(self):
        self._search_locks: Dict[str, str] = {}
        self._search_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_inverted_posting_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on InvertedPosting resource_key for tx_id."""
        holder = self._search_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._search_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._search_journal)
        return True

    def record_tf_idf_vector_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._search_journal.append((tx_id, key, dict(previous_state)))

    def rollback_tf_idf_vector(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo TfIdfVector mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._search_journal) > mark:
            j_tx, j_key, prev = self._search_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._search_locks.items() if v == tx_id]:
            del self._search_locks[rk]
        return reverted

@dataclass
class SearchTransactionManagerInvertedPostingRecord:
    """Transaction & Rollback Manager record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_trma_stage: str = "TOKENIZED"
    bm25_score_trma: float = 7.1
    src_trma_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "trma", "inverted_posting"])
    src_trma_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_trma(self, weight: float = 1.72) -> float:
        """Evaluate trma weighted bm25_score score for InvertedPosting."""
        src_trma_invert_raw = (self.bm25_score_trma * weight) + 4.1
        src_trma_invert_clamped = max(3.0, min(77.0, src_trma_invert_raw))
        return round(src_trma_invert_clamped, 4)

    def validate_inverted_posting_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting transaction_manager invariants and bm25_score bounds [3.0, 77.0]."""
        src_trma_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_trma_invert_issues.append("SRC-trma-01: missing inverted_posting_id")
        if self.bm25_score_trma < 3.0 or self.bm25_score_trma > 77.0:
            src_trma_invert_issues.append(f"SRC-trma-01: bm25_score={self.bm25_score_trma} outside [3.0, 77.0]")
        if self.search_trma_stage not in SRC_TRANSACTION_MANAGER_STATES:
            src_trma_invert_issues.append(f"SRC-trma-01: invalid stage {self.search_trma_stage}")
        return len(src_trma_invert_issues) == 0, src_trma_invert_issues


class SearchTransactionManagerInvertedPostingProcessor:
    """Transaction & Rollback Manager processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 77
    SRC_INVERTED_POSTING_FACTOR = 1.72

    def __init__(self):
        self._src_trma_invert_registry: Dict[str, SearchTransactionManagerInvertedPostingRecord] = {}
        self._src_trma_invert_audit: List[str] = []

    def upsert_inverted_posting_trma(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchTransactionManagerInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in transaction_manager."""
        src_trma_invert_rec = SearchTransactionManagerInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_trma_stage=stage,
            bm25_score_trma=float(value),
        )
        self._src_trma_invert_registry[rec_id] = src_trma_invert_rec
        self._src_trma_invert_audit.append(f"SRC:trma:InvertedPosting:{rec_id}={value:.2f}")
        return src_trma_invert_rec

    def quantiles_inverted_posting_band(self, src_trma_invert_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for InvertedPosting bm25_score."""
        if not src_trma_invert_values:
            return {"entity": "InvertedPosting", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_trma_invert_sorted = sorted(round(v * self.SRC_INVERTED_POSTING_FACTOR + 4.1, 4) for v in src_trma_invert_values)
        src_trma_invert_k = len(src_trma_invert_sorted) - 1
        src_trma_invert_p25 = src_trma_invert_sorted[int(0.25 * src_trma_invert_k)]
        src_trma_invert_p50 = src_trma_invert_sorted[int(0.50 * src_trma_invert_k)]
        src_trma_invert_p90 = src_trma_invert_sorted[int(0.90 * src_trma_invert_k)]
        return {
            "entity": "InvertedPosting",
            "metric": "bm25_score",
            "p25": src_trma_invert_p25,
            "p50": src_trma_invert_p50,
            "p90": src_trma_invert_p90,
        }

    def filter_inverted_posting_above_trma(self, min_bm25_score: float = 3.0) -> List[SearchTransactionManagerInvertedPostingRecord]:
        """Return InvertedPosting records in transaction_manager where bm25_score_trma >= threshold."""
        return [r for r in self._src_trma_invert_registry.values() if r.bm25_score_trma >= min_bm25_score]

    def export_inverted_posting_snapshot_trma(self) -> str:
        """Serialize InvertedPosting transaction_manager registry state as JSON snapshot."""
        src_trma_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_trma_stage,
                "bm25_score": r.bm25_score_trma,
                "score": r.compute_inverted_posting_score_trma(),
            }
            for r in self._src_trma_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "transaction_manager", "entity": "InvertedPosting", "rows": src_trma_invert_rows}, indent=2)

@dataclass
class SearchTransactionManagerTfIdfVectorRecord:
    """Transaction & Rollback Manager record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_trma_stage: str = "INDEXED"
    edit_dist_trma: float = 17.9
    src_trma_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "trma", "tf_idf_vector"])
    src_trma_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_trma(self, weight: float = 1.04) -> float:
        """Evaluate trma weighted edit_dist score for TfIdfVector."""
        src_trma_tf_idf_raw = (self.edit_dist_trma * weight) + 3.9
        src_trma_tf_idf_clamped = max(14.0, min(106.0, src_trma_tf_idf_raw))
        return round(src_trma_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector transaction_manager invariants and edit_dist bounds [14.0, 106.0]."""
        src_trma_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_trma_tf_idf_issues.append("SRC-trma-02: missing tf_idf_vector_id")
        if self.edit_dist_trma < 14.0 or self.edit_dist_trma > 106.0:
            src_trma_tf_idf_issues.append(f"SRC-trma-02: edit_dist={self.edit_dist_trma} outside [14.0, 106.0]")
        if self.search_trma_stage not in SRC_TRANSACTION_MANAGER_STATES:
            src_trma_tf_idf_issues.append(f"SRC-trma-02: invalid stage {self.search_trma_stage}")
        return len(src_trma_tf_idf_issues) == 0, src_trma_tf_idf_issues


class SearchTransactionManagerTfIdfVectorProcessor:
    """Transaction & Rollback Manager processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 106
    SRC_TF_IDF_VECTOR_FACTOR = 1.04

    def __init__(self):
        self._src_trma_tf_idf_registry: Dict[str, SearchTransactionManagerTfIdfVectorRecord] = {}
        self._src_trma_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_trma(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchTransactionManagerTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in transaction_manager."""
        src_trma_tf_idf_rec = SearchTransactionManagerTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_trma_stage=stage,
            edit_dist_trma=float(value),
        )
        self._src_trma_tf_idf_registry[rec_id] = src_trma_tf_idf_rec
        self._src_trma_tf_idf_audit.append(f"SRC:trma:TfIdfVector:{rec_id}={value:.2f}")
        return src_trma_tf_idf_rec

    def audit_tf_idf_vector_drift(self, src_trma_tf_idf_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TfIdfVector threshold drift and integrity digest."""
        src_trma_tf_idf_breaches = [x for x in src_trma_tf_idf_obs if x < 14.0 or x > 106.0]
        src_trma_tf_idf_digest_src = f"SRC:trma:TfIdfVector:{len(src_trma_tf_idf_obs)}:{len(src_trma_tf_idf_breaches)}"
        src_trma_tf_idf_digest = hashlib.sha256(src_trma_tf_idf_digest_src.encode("utf-8")).hexdigest()[:16]
        src_trma_tf_idf_ratio = round(len(src_trma_tf_idf_breaches) / float(len(src_trma_tf_idf_obs)), 4) if src_trma_tf_idf_obs else 0.0
        return {
            "entity": "TfIdfVector",
            "total": len(src_trma_tf_idf_obs),
            "breaches": len(src_trma_tf_idf_breaches),
            "breach_ratio": src_trma_tf_idf_ratio,
            "digest": src_trma_tf_idf_digest,
        }

    def filter_tf_idf_vector_above_trma(self, min_edit_dist: float = 17.5) -> List[SearchTransactionManagerTfIdfVectorRecord]:
        """Return TfIdfVector records in transaction_manager where edit_dist_trma >= threshold."""
        return [r for r in self._src_trma_tf_idf_registry.values() if r.edit_dist_trma >= min_edit_dist]

    def export_tf_idf_vector_snapshot_trma(self) -> str:
        """Serialize TfIdfVector transaction_manager registry state as JSON snapshot."""
        src_trma_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_trma_stage,
                "edit_dist": r.edit_dist_trma,
                "score": r.compute_tf_idf_vector_score_trma(),
            }
            for r in self._src_trma_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "transaction_manager", "entity": "TfIdfVector", "rows": src_trma_tf_idf_rows}, indent=2)

@dataclass
class SearchTransactionManagerFuzzyTriGramRecord:
    """Transaction & Rollback Manager record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_trma_stage: str = "RANKED"
    query_ms_trma: float = 28.7
    src_trma_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "trma", "fuzzy_tri_gram"])
    src_trma_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_trma(self, weight: float = 1.21) -> float:
        """Evaluate trma weighted query_ms score for FuzzyTriGram."""
        src_trma_fuzzy__raw = (self.query_ms_trma * weight) + 3.7
        src_trma_fuzzy__clamped = max(25.0, min(135.0, src_trma_fuzzy__raw))
        return round(src_trma_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram transaction_manager invariants and query_ms bounds [25.0, 135.0]."""
        src_trma_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_trma_fuzzy__issues.append("SRC-trma-03: missing fuzzy_tri_gram_id")
        if self.query_ms_trma < 25.0 or self.query_ms_trma > 135.0:
            src_trma_fuzzy__issues.append(f"SRC-trma-03: query_ms={self.query_ms_trma} outside [25.0, 135.0]")
        if self.search_trma_stage not in SRC_TRANSACTION_MANAGER_STATES:
            src_trma_fuzzy__issues.append(f"SRC-trma-03: invalid stage {self.search_trma_stage}")
        return len(src_trma_fuzzy__issues) == 0, src_trma_fuzzy__issues


class SearchTransactionManagerFuzzyTriGramProcessor:
    """Transaction & Rollback Manager processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 135
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.21

    def __init__(self):
        self._src_trma_fuzzy__registry: Dict[str, SearchTransactionManagerFuzzyTriGramRecord] = {}
        self._src_trma_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_trma(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchTransactionManagerFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in transaction_manager."""
        src_trma_fuzzy__rec = SearchTransactionManagerFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_trma_stage=stage,
            query_ms_trma=float(value),
        )
        self._src_trma_fuzzy__registry[rec_id] = src_trma_fuzzy__rec
        self._src_trma_fuzzy__audit.append(f"SRC:trma:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_trma_fuzzy__rec

    def entropy_fuzzy_tri_gram_buckets(self, src_trma_fuzzy__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for FuzzyTriGram."""
        if not src_trma_fuzzy__points:
            return {"entity": "FuzzyTriGram", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        src_trma_fuzzy__lo, src_trma_fuzzy__hi = min(src_trma_fuzzy__points), max(src_trma_fuzzy__points)
        src_trma_fuzzy__span = (src_trma_fuzzy__hi - src_trma_fuzzy__lo) or 1.0
        src_trma_fuzzy__hist = [0] * bins
        for src_trma_fuzzy__p in src_trma_fuzzy__points:
            src_trma_fuzzy__bi = min(bins - 1, int(((src_trma_fuzzy__p - src_trma_fuzzy__lo) / src_trma_fuzzy__span) * bins))
            src_trma_fuzzy__hist[src_trma_fuzzy__bi] += 1
        src_trma_fuzzy__tot = float(len(src_trma_fuzzy__points))
        src_trma_fuzzy__ent = -sum((c / src_trma_fuzzy__tot) * math.log2(c / src_trma_fuzzy__tot) for c in src_trma_fuzzy__hist if c > 0)
        return {
            "entity": "FuzzyTriGram",
            "bins": src_trma_fuzzy__hist,
            "entropy": round(src_trma_fuzzy__ent, 4),
        }

    def filter_fuzzy_tri_gram_above_trma(self, min_query_ms: float = 32.0) -> List[SearchTransactionManagerFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in transaction_manager where query_ms_trma >= threshold."""
        return [r for r in self._src_trma_fuzzy__registry.values() if r.query_ms_trma >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_trma(self) -> str:
        """Serialize FuzzyTriGram transaction_manager registry state as JSON snapshot."""
        src_trma_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_trma_stage,
                "query_ms": r.query_ms_trma,
                "score": r.compute_fuzzy_tri_gram_score_trma(),
            }
            for r in self._src_trma_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "transaction_manager", "entity": "FuzzyTriGram", "rows": src_trma_fuzzy__rows}, indent=2)

@dataclass
class SearchTransactionManagerFacetBucketRecord:
    """Transaction & Rollback Manager record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_trma_stage: str = "CACHED"
    recall_pct_trma: float = 14.5
    src_trma_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "trma", "facet_bucket"])
    src_trma_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_trma(self, weight: float = 1.38) -> float:
        """Evaluate trma weighted recall_pct score for FacetBucket."""
        src_trma_facet__raw = (self.recall_pct_trma * weight) + 3.5
        src_trma_facet__clamped = max(11.0, min(164.0, src_trma_facet__raw))
        return round(src_trma_facet__clamped, 4)

    def validate_facet_bucket_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket transaction_manager invariants and recall_pct bounds [11.0, 164.0]."""
        src_trma_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_trma_facet__issues.append("SRC-trma-04: missing facet_bucket_id")
        if self.recall_pct_trma < 11.0 or self.recall_pct_trma > 164.0:
            src_trma_facet__issues.append(f"SRC-trma-04: recall_pct={self.recall_pct_trma} outside [11.0, 164.0]")
        if self.search_trma_stage not in SRC_TRANSACTION_MANAGER_STATES:
            src_trma_facet__issues.append(f"SRC-trma-04: invalid stage {self.search_trma_stage}")
        return len(src_trma_facet__issues) == 0, src_trma_facet__issues


class SearchTransactionManagerFacetBucketProcessor:
    """Transaction & Rollback Manager processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 164
    SRC_FACET_BUCKET_FACTOR = 1.38

    def __init__(self):
        self._src_trma_facet__registry: Dict[str, SearchTransactionManagerFacetBucketRecord] = {}
        self._src_trma_facet__audit: List[str] = []

    def upsert_facet_bucket_trma(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchTransactionManagerFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in transaction_manager."""
        src_trma_facet__rec = SearchTransactionManagerFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_trma_stage=stage,
            recall_pct_trma=float(value),
        )
        self._src_trma_facet__registry[rec_id] = src_trma_facet__rec
        self._src_trma_facet__audit.append(f"SRC:trma:FacetBucket:{rec_id}={value:.2f}")
        return src_trma_facet__rec

    def evaluate_facet_bucket_cohort(self, src_trma_facet__samples: List[float]) -> Dict[str, Any]:
        """Compute FacetBucket cohort dispersion and z-score outlier count."""
        if not src_trma_facet__samples:
            return {"entity": "FacetBucket", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        src_trma_facet__scaled = [round((v * self.SRC_FACET_BUCKET_FACTOR) + 3.5, 4) for v in src_trma_facet__samples]
        src_trma_facet__n = len(src_trma_facet__scaled)
        src_trma_facet__mean = sum(src_trma_facet__scaled) / float(src_trma_facet__n)
        src_trma_facet__var = sum((x - src_trma_facet__mean) ** 2 for x in src_trma_facet__scaled) / float(src_trma_facet__n)
        src_trma_facet__std = math.sqrt(src_trma_facet__var) or 1e-6
        src_trma_facet__outliers = sum(1 for x in src_trma_facet__scaled if abs(x - src_trma_facet__mean) > 2.0 * src_trma_facet__std)
        return {
            "entity": "FacetBucket",
            "metric": "recall_pct",
            "count": src_trma_facet__n,
            "mean": round(src_trma_facet__mean, 4),
            "std_dev": round(src_trma_facet__std, 4),
            "outliers": src_trma_facet__outliers,
        }

    def filter_facet_bucket_above_trma(self, min_recall_pct: float = 21.5) -> List[SearchTransactionManagerFacetBucketRecord]:
        """Return FacetBucket records in transaction_manager where recall_pct_trma >= threshold."""
        return [r for r in self._src_trma_facet__registry.values() if r.recall_pct_trma >= min_recall_pct]

    def export_facet_bucket_snapshot_trma(self) -> str:
        """Serialize FacetBucket transaction_manager registry state as JSON snapshot."""
        src_trma_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_trma_stage,
                "recall_pct": r.recall_pct_trma,
                "score": r.compute_facet_bucket_score_trma(),
            }
            for r in self._src_trma_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "transaction_manager", "entity": "FacetBucket", "rows": src_trma_facet__rows}, indent=2)

@dataclass
class SearchTransactionManagerRankBoosterRecord:
    """Transaction & Rollback Manager record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_trma_stage: str = "TOKENIZED"
    bm25_score_trma: float = 25.3
    src_trma_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "trma", "rank_booster"])
    src_trma_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_trma(self, weight: float = 1.55) -> float:
        """Evaluate trma weighted bm25_score score for RankBooster."""
        src_trma_rank_b_raw = (self.bm25_score_trma * weight) + 3.3
        src_trma_rank_b_clamped = max(22.0, min(193.0, src_trma_rank_b_raw))
        return round(src_trma_rank_b_clamped, 4)

    def validate_rank_booster_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster transaction_manager invariants and bm25_score bounds [22.0, 193.0]."""
        src_trma_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_trma_rank_b_issues.append("SRC-trma-05: missing rank_booster_id")
        if self.bm25_score_trma < 22.0 or self.bm25_score_trma > 193.0:
            src_trma_rank_b_issues.append(f"SRC-trma-05: bm25_score={self.bm25_score_trma} outside [22.0, 193.0]")
        if self.search_trma_stage not in SRC_TRANSACTION_MANAGER_STATES:
            src_trma_rank_b_issues.append(f"SRC-trma-05: invalid stage {self.search_trma_stage}")
        return len(src_trma_rank_b_issues) == 0, src_trma_rank_b_issues


class SearchTransactionManagerRankBoosterProcessor:
    """Transaction & Rollback Manager processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 193
    SRC_RANK_BOOSTER_FACTOR = 1.55

    def __init__(self):
        self._src_trma_rank_b_registry: Dict[str, SearchTransactionManagerRankBoosterRecord] = {}
        self._src_trma_rank_b_audit: List[str] = []

    def upsert_rank_booster_trma(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchTransactionManagerRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in transaction_manager."""
        src_trma_rank_b_rec = SearchTransactionManagerRankBoosterRecord(
            rank_booster_id=rec_id,
            search_trma_stage=stage,
            bm25_score_trma=float(value),
        )
        self._src_trma_rank_b_registry[rec_id] = src_trma_rank_b_rec
        self._src_trma_rank_b_audit.append(f"SRC:trma:RankBooster:{rec_id}={value:.2f}")
        return src_trma_rank_b_rec

    def smooth_rank_booster_series(self, src_trma_rank_b_series: List[float], alpha: float = 0.46) -> Dict[str, Any]:
        """Apply exponential smoothing over RankBooster bm25_score time series."""
        if not src_trma_rank_b_series:
            return {"entity": "RankBooster", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        src_trma_rank_b_ema = src_trma_rank_b_series[0] * self.SRC_RANK_BOOSTER_FACTOR
        src_trma_rank_b_prev = src_trma_rank_b_ema
        for src_trma_rank_b_pt in src_trma_rank_b_series[1:]:
            src_trma_rank_b_prev = src_trma_rank_b_ema
            src_trma_rank_b_adj = (src_trma_rank_b_pt * self.SRC_RANK_BOOSTER_FACTOR) + 3.3
            src_trma_rank_b_ema = (alpha * src_trma_rank_b_adj) + ((1.0 - alpha) * src_trma_rank_b_ema)
        return {
            "entity": "RankBooster",
            "metric": "bm25_score",
            "ema": round(src_trma_rank_b_ema, 4),
            "slope": round(src_trma_rank_b_ema - src_trma_rank_b_prev, 4),
        }

    def filter_rank_booster_above_trma(self, min_bm25_score: float = 36.0) -> List[SearchTransactionManagerRankBoosterRecord]:
        """Return RankBooster records in transaction_manager where bm25_score_trma >= threshold."""
        return [r for r in self._src_trma_rank_b_registry.values() if r.bm25_score_trma >= min_bm25_score]

    def export_rank_booster_snapshot_trma(self) -> str:
        """Serialize RankBooster transaction_manager registry state as JSON snapshot."""
        src_trma_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_trma_stage,
                "bm25_score": r.bm25_score_trma,
                "score": r.compute_rank_booster_score_trma(),
            }
            for r in self._src_trma_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "transaction_manager", "entity": "RankBooster", "rows": src_trma_rank_b_rows}, indent=2)

@dataclass
class SearchTransactionManagerQueryAstRecord:
    """Transaction & Rollback Manager record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_trma_stage: str = "INDEXED"
    edit_dist_trma: float = 11.1
    src_trma_query__tags: List[str] = field(default_factory=lambda: ["SRC", "trma", "query_ast"])
    src_trma_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_trma(self, weight: float = 1.72) -> float:
        """Evaluate trma weighted edit_dist score for QueryAst."""
        src_trma_query__raw = (self.edit_dist_trma * weight) + 3.1
        src_trma_query__clamped = max(8.0, min(72.0, src_trma_query__raw))
        return round(src_trma_query__clamped, 4)

    def validate_query_ast_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst transaction_manager invariants and edit_dist bounds [8.0, 72.0]."""
        src_trma_query__issues: List[str] = []
        if not self.query_ast_id:
            src_trma_query__issues.append("SRC-trma-06: missing query_ast_id")
        if self.edit_dist_trma < 8.0 or self.edit_dist_trma > 72.0:
            src_trma_query__issues.append(f"SRC-trma-06: edit_dist={self.edit_dist_trma} outside [8.0, 72.0]")
        if self.search_trma_stage not in SRC_TRANSACTION_MANAGER_STATES:
            src_trma_query__issues.append(f"SRC-trma-06: invalid stage {self.search_trma_stage}")
        return len(src_trma_query__issues) == 0, src_trma_query__issues


class SearchTransactionManagerQueryAstProcessor:
    """Transaction & Rollback Manager processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 72
    SRC_QUERY_AST_FACTOR = 1.72

    def __init__(self):
        self._src_trma_query__registry: Dict[str, SearchTransactionManagerQueryAstRecord] = {}
        self._src_trma_query__audit: List[str] = []

    def upsert_query_ast_trma(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchTransactionManagerQueryAstRecord:
        """Create or update QueryAst record with edit_dist in transaction_manager."""
        src_trma_query__rec = SearchTransactionManagerQueryAstRecord(
            query_ast_id=rec_id,
            search_trma_stage=stage,
            edit_dist_trma=float(value),
        )
        self._src_trma_query__registry[rec_id] = src_trma_query__rec
        self._src_trma_query__audit.append(f"SRC:trma:QueryAst:{rec_id}={value:.2f}")
        return src_trma_query__rec

    def quantiles_query_ast_band(self, src_trma_query__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for QueryAst edit_dist."""
        if not src_trma_query__values:
            return {"entity": "QueryAst", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_trma_query__sorted = sorted(round(v * self.SRC_QUERY_AST_FACTOR + 3.1, 4) for v in src_trma_query__values)
        src_trma_query__k = len(src_trma_query__sorted) - 1
        src_trma_query__p25 = src_trma_query__sorted[int(0.25 * src_trma_query__k)]
        src_trma_query__p50 = src_trma_query__sorted[int(0.50 * src_trma_query__k)]
        src_trma_query__p90 = src_trma_query__sorted[int(0.90 * src_trma_query__k)]
        return {
            "entity": "QueryAst",
            "metric": "edit_dist",
            "p25": src_trma_query__p25,
            "p50": src_trma_query__p50,
            "p90": src_trma_query__p90,
        }

    def filter_query_ast_above_trma(self, min_edit_dist: float = 25.5) -> List[SearchTransactionManagerQueryAstRecord]:
        """Return QueryAst records in transaction_manager where edit_dist_trma >= threshold."""
        return [r for r in self._src_trma_query__registry.values() if r.edit_dist_trma >= min_edit_dist]

    def export_query_ast_snapshot_trma(self) -> str:
        """Serialize QueryAst transaction_manager registry state as JSON snapshot."""
        src_trma_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_trma_stage,
                "edit_dist": r.edit_dist_trma,
                "score": r.compute_query_ast_score_trma(),
            }
            for r in self._src_trma_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "transaction_manager", "entity": "QueryAst", "rows": src_trma_query__rows}, indent=2)
