"""Enterprise LMS Search: Cryptographic Audit Recorder.

Domain Code: SRC | Module: search.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_AUDIT_RECORDER_VERSION = "2.6.9"
SRC_AUDIT_RECORDER_SEED = 369
SRC_AUDIT_RECORDER_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_AUDIT_RECORDER_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchAuditRecorderDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.44
    edit_dist: float = 1.45
    query_ms: float = 19.0
    recall_pct: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["search", "src", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_audit_recorder_369"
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

class SearchAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Search (SRC)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"src_audit_recorder_369_genesis").hexdigest()
        self._search_blocks: List[Dict[str, Any]] = []

    def append_inverted_posting_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable InvertedPosting audit block linked to previous SHA-256 digest."""
        prev = self._search_blocks[-1]["block_hash"] if self._search_blocks else self._genesis
        seq = len(self._search_blocks) + 1
        body = {
            "seq": seq,
            "domain": "search",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._search_blocks.append(body)
        return body

    def verify_tf_idf_vector_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full TfIdfVector ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._search_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class SearchAuditRecorderInvertedPostingRecord:
    """Cryptographic Audit Recorder record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_aure_stage: str = "TOKENIZED"
    bm25_score_aure: float = 22.6
    src_aure_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "aure", "inverted_posting"])
    src_aure_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_aure(self, weight: float = 1.29) -> float:
        """Evaluate aure weighted bm25_score score for InvertedPosting."""
        src_aure_invert_raw = (self.bm25_score_aure * weight) + 2.6
        src_aure_invert_clamped = max(20.0, min(119.0, src_aure_invert_raw))
        return round(src_aure_invert_clamped, 4)

    def validate_inverted_posting_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting audit_recorder invariants and bm25_score bounds [20.0, 119.0]."""
        src_aure_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_aure_invert_issues.append("SRC-aure-01: missing inverted_posting_id")
        if self.bm25_score_aure < 20.0 or self.bm25_score_aure > 119.0:
            src_aure_invert_issues.append(f"SRC-aure-01: bm25_score={self.bm25_score_aure} outside [20.0, 119.0]")
        if self.search_aure_stage not in SRC_AUDIT_RECORDER_STATES:
            src_aure_invert_issues.append(f"SRC-aure-01: invalid stage {self.search_aure_stage}")
        return len(src_aure_invert_issues) == 0, src_aure_invert_issues


class SearchAuditRecorderInvertedPostingProcessor:
    """Cryptographic Audit Recorder processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 119
    SRC_INVERTED_POSTING_FACTOR = 1.29

    def __init__(self):
        self._src_aure_invert_registry: Dict[str, SearchAuditRecorderInvertedPostingRecord] = {}
        self._src_aure_invert_audit: List[str] = []

    def upsert_inverted_posting_aure(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchAuditRecorderInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in audit_recorder."""
        src_aure_invert_rec = SearchAuditRecorderInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_aure_stage=stage,
            bm25_score_aure=float(value),
        )
        self._src_aure_invert_registry[rec_id] = src_aure_invert_rec
        self._src_aure_invert_audit.append(f"SRC:aure:InvertedPosting:{rec_id}={value:.2f}")
        return src_aure_invert_rec

    def audit_inverted_posting_drift(self, src_aure_invert_obs: List[float]) -> Dict[str, Any]:
        """Evaluate InvertedPosting threshold drift and integrity digest."""
        src_aure_invert_breaches = [x for x in src_aure_invert_obs if x < 20.0 or x > 119.0]
        src_aure_invert_digest_src = f"SRC:aure:InvertedPosting:{len(src_aure_invert_obs)}:{len(src_aure_invert_breaches)}"
        src_aure_invert_digest = hashlib.sha256(src_aure_invert_digest_src.encode("utf-8")).hexdigest()[:16]
        src_aure_invert_ratio = round(len(src_aure_invert_breaches) / float(len(src_aure_invert_obs)), 4) if src_aure_invert_obs else 0.0
        return {
            "entity": "InvertedPosting",
            "total": len(src_aure_invert_obs),
            "breaches": len(src_aure_invert_breaches),
            "breach_ratio": src_aure_invert_ratio,
            "digest": src_aure_invert_digest,
        }

    def filter_inverted_posting_above_aure(self, min_bm25_score: float = 20.0) -> List[SearchAuditRecorderInvertedPostingRecord]:
        """Return InvertedPosting records in audit_recorder where bm25_score_aure >= threshold."""
        return [r for r in self._src_aure_invert_registry.values() if r.bm25_score_aure >= min_bm25_score]

    def export_inverted_posting_snapshot_aure(self) -> str:
        """Serialize InvertedPosting audit_recorder registry state as JSON snapshot."""
        src_aure_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_aure_stage,
                "bm25_score": r.bm25_score_aure,
                "score": r.compute_inverted_posting_score_aure(),
            }
            for r in self._src_aure_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "audit_recorder", "entity": "InvertedPosting", "rows": src_aure_invert_rows}, indent=2)

@dataclass
class SearchAuditRecorderTfIdfVectorRecord:
    """Cryptographic Audit Recorder record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_aure_stage: str = "INDEXED"
    edit_dist_aure: float = 7.9
    src_aure_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "aure", "tf_idf_vector"])
    src_aure_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_aure(self, weight: float = 1.46) -> float:
        """Evaluate aure weighted edit_dist score for TfIdfVector."""
        src_aure_tf_idf_raw = (self.edit_dist_aure * weight) + 1.9
        src_aure_tf_idf_clamped = max(6.0, min(148.0, src_aure_tf_idf_raw))
        return round(src_aure_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector audit_recorder invariants and edit_dist bounds [6.0, 148.0]."""
        src_aure_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_aure_tf_idf_issues.append("SRC-aure-02: missing tf_idf_vector_id")
        if self.edit_dist_aure < 6.0 or self.edit_dist_aure > 148.0:
            src_aure_tf_idf_issues.append(f"SRC-aure-02: edit_dist={self.edit_dist_aure} outside [6.0, 148.0]")
        if self.search_aure_stage not in SRC_AUDIT_RECORDER_STATES:
            src_aure_tf_idf_issues.append(f"SRC-aure-02: invalid stage {self.search_aure_stage}")
        return len(src_aure_tf_idf_issues) == 0, src_aure_tf_idf_issues


class SearchAuditRecorderTfIdfVectorProcessor:
    """Cryptographic Audit Recorder processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 148
    SRC_TF_IDF_VECTOR_FACTOR = 1.46

    def __init__(self):
        self._src_aure_tf_idf_registry: Dict[str, SearchAuditRecorderTfIdfVectorRecord] = {}
        self._src_aure_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_aure(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchAuditRecorderTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in audit_recorder."""
        src_aure_tf_idf_rec = SearchAuditRecorderTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_aure_stage=stage,
            edit_dist_aure=float(value),
        )
        self._src_aure_tf_idf_registry[rec_id] = src_aure_tf_idf_rec
        self._src_aure_tf_idf_audit.append(f"SRC:aure:TfIdfVector:{rec_id}={value:.2f}")
        return src_aure_tf_idf_rec

    def entropy_tf_idf_vector_buckets(self, src_aure_tf_idf_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TfIdfVector."""
        if not src_aure_tf_idf_points:
            return {"entity": "TfIdfVector", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        src_aure_tf_idf_lo, src_aure_tf_idf_hi = min(src_aure_tf_idf_points), max(src_aure_tf_idf_points)
        src_aure_tf_idf_span = (src_aure_tf_idf_hi - src_aure_tf_idf_lo) or 1.0
        src_aure_tf_idf_hist = [0] * bins
        for src_aure_tf_idf_p in src_aure_tf_idf_points:
            src_aure_tf_idf_bi = min(bins - 1, int(((src_aure_tf_idf_p - src_aure_tf_idf_lo) / src_aure_tf_idf_span) * bins))
            src_aure_tf_idf_hist[src_aure_tf_idf_bi] += 1
        src_aure_tf_idf_tot = float(len(src_aure_tf_idf_points))
        src_aure_tf_idf_ent = -sum((c / src_aure_tf_idf_tot) * math.log2(c / src_aure_tf_idf_tot) for c in src_aure_tf_idf_hist if c > 0)
        return {
            "entity": "TfIdfVector",
            "bins": src_aure_tf_idf_hist,
            "entropy": round(src_aure_tf_idf_ent, 4),
        }

    def filter_tf_idf_vector_above_aure(self, min_edit_dist: float = 9.5) -> List[SearchAuditRecorderTfIdfVectorRecord]:
        """Return TfIdfVector records in audit_recorder where edit_dist_aure >= threshold."""
        return [r for r in self._src_aure_tf_idf_registry.values() if r.edit_dist_aure >= min_edit_dist]

    def export_tf_idf_vector_snapshot_aure(self) -> str:
        """Serialize TfIdfVector audit_recorder registry state as JSON snapshot."""
        src_aure_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_aure_stage,
                "edit_dist": r.edit_dist_aure,
                "score": r.compute_tf_idf_vector_score_aure(),
            }
            for r in self._src_aure_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "audit_recorder", "entity": "TfIdfVector", "rows": src_aure_tf_idf_rows}, indent=2)

@dataclass
class SearchAuditRecorderFuzzyTriGramRecord:
    """Cryptographic Audit Recorder record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_aure_stage: str = "RANKED"
    query_ms_aure: float = 18.2
    src_aure_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "aure", "fuzzy_tri_gram"])
    src_aure_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_aure(self, weight: float = 1.63) -> float:
        """Evaluate aure weighted query_ms score for FuzzyTriGram."""
        src_aure_fuzzy__raw = (self.query_ms_aure * weight) + 1.2
        src_aure_fuzzy__clamped = max(17.0, min(177.0, src_aure_fuzzy__raw))
        return round(src_aure_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram audit_recorder invariants and query_ms bounds [17.0, 177.0]."""
        src_aure_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_aure_fuzzy__issues.append("SRC-aure-03: missing fuzzy_tri_gram_id")
        if self.query_ms_aure < 17.0 or self.query_ms_aure > 177.0:
            src_aure_fuzzy__issues.append(f"SRC-aure-03: query_ms={self.query_ms_aure} outside [17.0, 177.0]")
        if self.search_aure_stage not in SRC_AUDIT_RECORDER_STATES:
            src_aure_fuzzy__issues.append(f"SRC-aure-03: invalid stage {self.search_aure_stage}")
        return len(src_aure_fuzzy__issues) == 0, src_aure_fuzzy__issues


class SearchAuditRecorderFuzzyTriGramProcessor:
    """Cryptographic Audit Recorder processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 177
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.63

    def __init__(self):
        self._src_aure_fuzzy__registry: Dict[str, SearchAuditRecorderFuzzyTriGramRecord] = {}
        self._src_aure_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_aure(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchAuditRecorderFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in audit_recorder."""
        src_aure_fuzzy__rec = SearchAuditRecorderFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_aure_stage=stage,
            query_ms_aure=float(value),
        )
        self._src_aure_fuzzy__registry[rec_id] = src_aure_fuzzy__rec
        self._src_aure_fuzzy__audit.append(f"SRC:aure:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_aure_fuzzy__rec

    def evaluate_fuzzy_tri_gram_cohort(self, src_aure_fuzzy__samples: List[float]) -> Dict[str, Any]:
        """Compute FuzzyTriGram cohort dispersion and z-score outlier count."""
        if not src_aure_fuzzy__samples:
            return {"entity": "FuzzyTriGram", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        src_aure_fuzzy__scaled = [round((v * self.SRC_FUZZY_TRI_GRAM_FACTOR) + 1.2, 4) for v in src_aure_fuzzy__samples]
        src_aure_fuzzy__n = len(src_aure_fuzzy__scaled)
        src_aure_fuzzy__mean = sum(src_aure_fuzzy__scaled) / float(src_aure_fuzzy__n)
        src_aure_fuzzy__var = sum((x - src_aure_fuzzy__mean) ** 2 for x in src_aure_fuzzy__scaled) / float(src_aure_fuzzy__n)
        src_aure_fuzzy__std = math.sqrt(src_aure_fuzzy__var) or 1e-6
        src_aure_fuzzy__outliers = sum(1 for x in src_aure_fuzzy__scaled if abs(x - src_aure_fuzzy__mean) > 2.0 * src_aure_fuzzy__std)
        return {
            "entity": "FuzzyTriGram",
            "metric": "query_ms",
            "count": src_aure_fuzzy__n,
            "mean": round(src_aure_fuzzy__mean, 4),
            "std_dev": round(src_aure_fuzzy__std, 4),
            "outliers": src_aure_fuzzy__outliers,
        }

    def filter_fuzzy_tri_gram_above_aure(self, min_query_ms: float = 24.0) -> List[SearchAuditRecorderFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in audit_recorder where query_ms_aure >= threshold."""
        return [r for r in self._src_aure_fuzzy__registry.values() if r.query_ms_aure >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_aure(self) -> str:
        """Serialize FuzzyTriGram audit_recorder registry state as JSON snapshot."""
        src_aure_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_aure_stage,
                "query_ms": r.query_ms_aure,
                "score": r.compute_fuzzy_tri_gram_score_aure(),
            }
            for r in self._src_aure_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "audit_recorder", "entity": "FuzzyTriGram", "rows": src_aure_fuzzy__rows}, indent=2)

@dataclass
class SearchAuditRecorderFacetBucketRecord:
    """Cryptographic Audit Recorder record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_aure_stage: str = "CACHED"
    recall_pct_aure: float = 3.5
    src_aure_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "aure", "facet_bucket"])
    src_aure_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_aure(self, weight: float = 1.8) -> float:
        """Evaluate aure weighted recall_pct score for FacetBucket."""
        src_aure_facet__raw = (self.recall_pct_aure * weight) + 0.5
        src_aure_facet__clamped = max(3.0, min(56.0, src_aure_facet__raw))
        return round(src_aure_facet__clamped, 4)

    def validate_facet_bucket_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket audit_recorder invariants and recall_pct bounds [3.0, 56.0]."""
        src_aure_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_aure_facet__issues.append("SRC-aure-04: missing facet_bucket_id")
        if self.recall_pct_aure < 3.0 or self.recall_pct_aure > 56.0:
            src_aure_facet__issues.append(f"SRC-aure-04: recall_pct={self.recall_pct_aure} outside [3.0, 56.0]")
        if self.search_aure_stage not in SRC_AUDIT_RECORDER_STATES:
            src_aure_facet__issues.append(f"SRC-aure-04: invalid stage {self.search_aure_stage}")
        return len(src_aure_facet__issues) == 0, src_aure_facet__issues


class SearchAuditRecorderFacetBucketProcessor:
    """Cryptographic Audit Recorder processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 56
    SRC_FACET_BUCKET_FACTOR = 1.8

    def __init__(self):
        self._src_aure_facet__registry: Dict[str, SearchAuditRecorderFacetBucketRecord] = {}
        self._src_aure_facet__audit: List[str] = []

    def upsert_facet_bucket_aure(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchAuditRecorderFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in audit_recorder."""
        src_aure_facet__rec = SearchAuditRecorderFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_aure_stage=stage,
            recall_pct_aure=float(value),
        )
        self._src_aure_facet__registry[rec_id] = src_aure_facet__rec
        self._src_aure_facet__audit.append(f"SRC:aure:FacetBucket:{rec_id}={value:.2f}")
        return src_aure_facet__rec

    def smooth_facet_bucket_series(self, src_aure_facet__series: List[float], alpha: float = 0.27) -> Dict[str, Any]:
        """Apply exponential smoothing over FacetBucket recall_pct time series."""
        if not src_aure_facet__series:
            return {"entity": "FacetBucket", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        src_aure_facet__ema = src_aure_facet__series[0] * self.SRC_FACET_BUCKET_FACTOR
        src_aure_facet__prev = src_aure_facet__ema
        for src_aure_facet__pt in src_aure_facet__series[1:]:
            src_aure_facet__prev = src_aure_facet__ema
            src_aure_facet__adj = (src_aure_facet__pt * self.SRC_FACET_BUCKET_FACTOR) + 0.5
            src_aure_facet__ema = (alpha * src_aure_facet__adj) + ((1.0 - alpha) * src_aure_facet__ema)
        return {
            "entity": "FacetBucket",
            "metric": "recall_pct",
            "ema": round(src_aure_facet__ema, 4),
            "slope": round(src_aure_facet__ema - src_aure_facet__prev, 4),
        }

    def filter_facet_bucket_above_aure(self, min_recall_pct: float = 13.5) -> List[SearchAuditRecorderFacetBucketRecord]:
        """Return FacetBucket records in audit_recorder where recall_pct_aure >= threshold."""
        return [r for r in self._src_aure_facet__registry.values() if r.recall_pct_aure >= min_recall_pct]

    def export_facet_bucket_snapshot_aure(self) -> str:
        """Serialize FacetBucket audit_recorder registry state as JSON snapshot."""
        src_aure_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_aure_stage,
                "recall_pct": r.recall_pct_aure,
                "score": r.compute_facet_bucket_score_aure(),
            }
            for r in self._src_aure_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "audit_recorder", "entity": "FacetBucket", "rows": src_aure_facet__rows}, indent=2)

@dataclass
class SearchAuditRecorderRankBoosterRecord:
    """Cryptographic Audit Recorder record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_aure_stage: str = "TOKENIZED"
    bm25_score_aure: float = 18.5
    src_aure_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "aure", "rank_booster"])
    src_aure_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_aure(self, weight: float = 1.12) -> float:
        """Evaluate aure weighted bm25_score score for RankBooster."""
        src_aure_rank_b_raw = (self.bm25_score_aure * weight) + 4.5
        src_aure_rank_b_clamped = max(14.0, min(85.0, src_aure_rank_b_raw))
        return round(src_aure_rank_b_clamped, 4)

    def validate_rank_booster_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster audit_recorder invariants and bm25_score bounds [14.0, 85.0]."""
        src_aure_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_aure_rank_b_issues.append("SRC-aure-05: missing rank_booster_id")
        if self.bm25_score_aure < 14.0 or self.bm25_score_aure > 85.0:
            src_aure_rank_b_issues.append(f"SRC-aure-05: bm25_score={self.bm25_score_aure} outside [14.0, 85.0]")
        if self.search_aure_stage not in SRC_AUDIT_RECORDER_STATES:
            src_aure_rank_b_issues.append(f"SRC-aure-05: invalid stage {self.search_aure_stage}")
        return len(src_aure_rank_b_issues) == 0, src_aure_rank_b_issues


class SearchAuditRecorderRankBoosterProcessor:
    """Cryptographic Audit Recorder processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 85
    SRC_RANK_BOOSTER_FACTOR = 1.12

    def __init__(self):
        self._src_aure_rank_b_registry: Dict[str, SearchAuditRecorderRankBoosterRecord] = {}
        self._src_aure_rank_b_audit: List[str] = []

    def upsert_rank_booster_aure(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchAuditRecorderRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in audit_recorder."""
        src_aure_rank_b_rec = SearchAuditRecorderRankBoosterRecord(
            rank_booster_id=rec_id,
            search_aure_stage=stage,
            bm25_score_aure=float(value),
        )
        self._src_aure_rank_b_registry[rec_id] = src_aure_rank_b_rec
        self._src_aure_rank_b_audit.append(f"SRC:aure:RankBooster:{rec_id}={value:.2f}")
        return src_aure_rank_b_rec

    def quantiles_rank_booster_band(self, src_aure_rank_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RankBooster bm25_score."""
        if not src_aure_rank_b_values:
            return {"entity": "RankBooster", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_aure_rank_b_sorted = sorted(round(v * self.SRC_RANK_BOOSTER_FACTOR + 4.5, 4) for v in src_aure_rank_b_values)
        src_aure_rank_b_k = len(src_aure_rank_b_sorted) - 1
        src_aure_rank_b_p25 = src_aure_rank_b_sorted[int(0.25 * src_aure_rank_b_k)]
        src_aure_rank_b_p50 = src_aure_rank_b_sorted[int(0.50 * src_aure_rank_b_k)]
        src_aure_rank_b_p90 = src_aure_rank_b_sorted[int(0.90 * src_aure_rank_b_k)]
        return {
            "entity": "RankBooster",
            "metric": "bm25_score",
            "p25": src_aure_rank_b_p25,
            "p50": src_aure_rank_b_p50,
            "p90": src_aure_rank_b_p90,
        }

    def filter_rank_booster_above_aure(self, min_bm25_score: float = 28.0) -> List[SearchAuditRecorderRankBoosterRecord]:
        """Return RankBooster records in audit_recorder where bm25_score_aure >= threshold."""
        return [r for r in self._src_aure_rank_b_registry.values() if r.bm25_score_aure >= min_bm25_score]

    def export_rank_booster_snapshot_aure(self) -> str:
        """Serialize RankBooster audit_recorder registry state as JSON snapshot."""
        src_aure_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_aure_stage,
                "bm25_score": r.bm25_score_aure,
                "score": r.compute_rank_booster_score_aure(),
            }
            for r in self._src_aure_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "audit_recorder", "entity": "RankBooster", "rows": src_aure_rank_b_rows}, indent=2)

@dataclass
class SearchAuditRecorderQueryAstRecord:
    """Cryptographic Audit Recorder record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_aure_stage: str = "INDEXED"
    edit_dist_aure: float = 28.8
    src_aure_query__tags: List[str] = field(default_factory=lambda: ["SRC", "aure", "query_ast"])
    src_aure_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_aure(self, weight: float = 1.29) -> float:
        """Evaluate aure weighted edit_dist score for QueryAst."""
        src_aure_query__raw = (self.edit_dist_aure * weight) + 3.8
        src_aure_query__clamped = max(25.0, min(114.0, src_aure_query__raw))
        return round(src_aure_query__clamped, 4)

    def validate_query_ast_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst audit_recorder invariants and edit_dist bounds [25.0, 114.0]."""
        src_aure_query__issues: List[str] = []
        if not self.query_ast_id:
            src_aure_query__issues.append("SRC-aure-06: missing query_ast_id")
        if self.edit_dist_aure < 25.0 or self.edit_dist_aure > 114.0:
            src_aure_query__issues.append(f"SRC-aure-06: edit_dist={self.edit_dist_aure} outside [25.0, 114.0]")
        if self.search_aure_stage not in SRC_AUDIT_RECORDER_STATES:
            src_aure_query__issues.append(f"SRC-aure-06: invalid stage {self.search_aure_stage}")
        return len(src_aure_query__issues) == 0, src_aure_query__issues


class SearchAuditRecorderQueryAstProcessor:
    """Cryptographic Audit Recorder processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 114
    SRC_QUERY_AST_FACTOR = 1.29

    def __init__(self):
        self._src_aure_query__registry: Dict[str, SearchAuditRecorderQueryAstRecord] = {}
        self._src_aure_query__audit: List[str] = []

    def upsert_query_ast_aure(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchAuditRecorderQueryAstRecord:
        """Create or update QueryAst record with edit_dist in audit_recorder."""
        src_aure_query__rec = SearchAuditRecorderQueryAstRecord(
            query_ast_id=rec_id,
            search_aure_stage=stage,
            edit_dist_aure=float(value),
        )
        self._src_aure_query__registry[rec_id] = src_aure_query__rec
        self._src_aure_query__audit.append(f"SRC:aure:QueryAst:{rec_id}={value:.2f}")
        return src_aure_query__rec

    def audit_query_ast_drift(self, src_aure_query__obs: List[float]) -> Dict[str, Any]:
        """Evaluate QueryAst threshold drift and integrity digest."""
        src_aure_query__breaches = [x for x in src_aure_query__obs if x < 25.0 or x > 114.0]
        src_aure_query__digest_src = f"SRC:aure:QueryAst:{len(src_aure_query__obs)}:{len(src_aure_query__breaches)}"
        src_aure_query__digest = hashlib.sha256(src_aure_query__digest_src.encode("utf-8")).hexdigest()[:16]
        src_aure_query__ratio = round(len(src_aure_query__breaches) / float(len(src_aure_query__obs)), 4) if src_aure_query__obs else 0.0
        return {
            "entity": "QueryAst",
            "total": len(src_aure_query__obs),
            "breaches": len(src_aure_query__breaches),
            "breach_ratio": src_aure_query__ratio,
            "digest": src_aure_query__digest,
        }

    def filter_query_ast_above_aure(self, min_edit_dist: float = 42.5) -> List[SearchAuditRecorderQueryAstRecord]:
        """Return QueryAst records in audit_recorder where edit_dist_aure >= threshold."""
        return [r for r in self._src_aure_query__registry.values() if r.edit_dist_aure >= min_edit_dist]

    def export_query_ast_snapshot_aure(self) -> str:
        """Serialize QueryAst audit_recorder registry state as JSON snapshot."""
        src_aure_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_aure_stage,
                "edit_dist": r.edit_dist_aure,
                "score": r.compute_query_ast_score_aure(),
            }
            for r in self._src_aure_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "audit_recorder", "entity": "QueryAst", "rows": src_aure_query__rows}, indent=2)
