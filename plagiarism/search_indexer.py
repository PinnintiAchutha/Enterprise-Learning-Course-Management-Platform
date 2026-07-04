"""Enterprise LMS Plagiarism: Full-Text Search Indexer.

Domain Code: PLG | Module: plagiarism.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_SEARCH_INDEXER_VERSION = "2.6.2"
PLG_SEARCH_INDEXER_SEED = 362
PLG_SEARCH_INDEXER_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_SEARCH_INDEXER_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismSearchIndexerDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.37
    kgram_overlap: float = 1.1
    ast_distance: float = 12.0
    match_tokens: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_search_indexer_362"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_plg_map(self) -> Dict[str, Any]:
        """Convert WinnowHash descriptor to canonical dictionary."""
        return {
            "plagiarism_uid": self.plagiarism_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "jaccard_sim": self.jaccard_sim,
            "kgram_overlap": self.kgram_overlap,
            "ast_distance": self.ast_distance,
            "match_tokens": self.match_tokens,
            "signature": self.signature_plg(),
        }

class PlagiarismSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Plagiarism (PLG)."""

    def __init__(self):
        self._plagiarism_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_plg(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_winnow_hash(self, doc_id: str, text: str) -> int:
        """Index WinnowHash document text into inverted postings."""
        tokens = self._tokenize_plg(text)
        self._plagiarism_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_ast_fingerprint(self, query: str, limit: int = 12) -> List[Tuple[str, float]]:
        """Rank matching AstFingerprint documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_plg(query)
        n_docs = len(self._plagiarism_docs)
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
class PlagiarismSearchIndexerWinnowHashRecord:
    """Full-Text Search Indexer record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_sein_stage: str = "SCANNED"
    jaccard_sim_sein: float = 13.5
    plg_sein_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "winnow_hash"])
    plg_sein_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_sein(self, weight: float = 1.22) -> float:
        """Evaluate sein weighted jaccard_sim score for WinnowHash."""
        plg_sein_winnow_raw = (self.jaccard_sim_sein * weight) + 0.5
        plg_sein_winnow_clamped = max(13.0, min(112.0, plg_sein_winnow_raw))
        return round(plg_sein_winnow_clamped, 4)

    def validate_winnow_hash_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash search_indexer invariants and jaccard_sim bounds [13.0, 112.0]."""
        plg_sein_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_sein_winnow_issues.append("PLG-sein-01: missing winnow_hash_id")
        if self.jaccard_sim_sein < 13.0 or self.jaccard_sim_sein > 112.0:
            plg_sein_winnow_issues.append(f"PLG-sein-01: jaccard_sim={self.jaccard_sim_sein} outside [13.0, 112.0]")
        if self.plagiarism_sein_stage not in PLG_SEARCH_INDEXER_STATES:
            plg_sein_winnow_issues.append(f"PLG-sein-01: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_winnow_issues) == 0, plg_sein_winnow_issues


class PlagiarismSearchIndexerWinnowHashProcessor:
    """Full-Text Search Indexer processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 112
    PLG_WINNOW_HASH_FACTOR = 1.22

    def __init__(self):
        self._plg_sein_winnow_registry: Dict[str, PlagiarismSearchIndexerWinnowHashRecord] = {}
        self._plg_sein_winnow_audit: List[str] = []

    def upsert_winnow_hash_sein(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismSearchIndexerWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in search_indexer."""
        plg_sein_winnow_rec = PlagiarismSearchIndexerWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_sein_stage=stage,
            jaccard_sim_sein=float(value),
        )
        self._plg_sein_winnow_registry[rec_id] = plg_sein_winnow_rec
        self._plg_sein_winnow_audit.append(f"PLG:sein:WinnowHash:{rec_id}={value:.2f}")
        return plg_sein_winnow_rec

    def evaluate_winnow_hash_cohort(self, plg_sein_winnow_samples: List[float]) -> Dict[str, Any]:
        """Compute WinnowHash cohort dispersion and z-score outlier count."""
        if not plg_sein_winnow_samples:
            return {"entity": "WinnowHash", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        plg_sein_winnow_scaled = [round((v * self.PLG_WINNOW_HASH_FACTOR) + 0.5, 4) for v in plg_sein_winnow_samples]
        plg_sein_winnow_n = len(plg_sein_winnow_scaled)
        plg_sein_winnow_mean = sum(plg_sein_winnow_scaled) / float(plg_sein_winnow_n)
        plg_sein_winnow_var = sum((x - plg_sein_winnow_mean) ** 2 for x in plg_sein_winnow_scaled) / float(plg_sein_winnow_n)
        plg_sein_winnow_std = math.sqrt(plg_sein_winnow_var) or 1e-6
        plg_sein_winnow_outliers = sum(1 for x in plg_sein_winnow_scaled if abs(x - plg_sein_winnow_mean) > 2.0 * plg_sein_winnow_std)
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "count": plg_sein_winnow_n,
            "mean": round(plg_sein_winnow_mean, 4),
            "std_dev": round(plg_sein_winnow_std, 4),
            "outliers": plg_sein_winnow_outliers,
        }

    def filter_winnow_hash_above_sein(self, min_jaccard_sim: float = 13.0) -> List[PlagiarismSearchIndexerWinnowHashRecord]:
        """Return WinnowHash records in search_indexer where jaccard_sim_sein >= threshold."""
        return [r for r in self._plg_sein_winnow_registry.values() if r.jaccard_sim_sein >= min_jaccard_sim]

    def export_winnow_hash_snapshot_sein(self) -> str:
        """Serialize WinnowHash search_indexer registry state as JSON snapshot."""
        plg_sein_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_sein_stage,
                "jaccard_sim": r.jaccard_sim_sein,
                "score": r.compute_winnow_hash_score_sein(),
            }
            for r in self._plg_sein_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "search_indexer", "entity": "WinnowHash", "rows": plg_sein_winnow_rows}, indent=2)

@dataclass
class PlagiarismSearchIndexerAstFingerprintRecord:
    """Full-Text Search Indexer record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_sein_stage: str = "COMPARED"
    kgram_overlap_sein: float = 27.8
    plg_sein_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "ast_fingerprint"])
    plg_sein_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_sein(self, weight: float = 1.39) -> float:
        """Evaluate sein weighted kgram_overlap score for AstFingerprint."""
        plg_sein_ast_fi_raw = (self.kgram_overlap_sein * weight) + 3.8
        plg_sein_ast_fi_clamped = max(24.0, min(141.0, plg_sein_ast_fi_raw))
        return round(plg_sein_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint search_indexer invariants and kgram_overlap bounds [24.0, 141.0]."""
        plg_sein_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_sein_ast_fi_issues.append("PLG-sein-02: missing ast_fingerprint_id")
        if self.kgram_overlap_sein < 24.0 or self.kgram_overlap_sein > 141.0:
            plg_sein_ast_fi_issues.append(f"PLG-sein-02: kgram_overlap={self.kgram_overlap_sein} outside [24.0, 141.0]")
        if self.plagiarism_sein_stage not in PLG_SEARCH_INDEXER_STATES:
            plg_sein_ast_fi_issues.append(f"PLG-sein-02: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_ast_fi_issues) == 0, plg_sein_ast_fi_issues


class PlagiarismSearchIndexerAstFingerprintProcessor:
    """Full-Text Search Indexer processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 141
    PLG_AST_FINGERPRINT_FACTOR = 1.39

    def __init__(self):
        self._plg_sein_ast_fi_registry: Dict[str, PlagiarismSearchIndexerAstFingerprintRecord] = {}
        self._plg_sein_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_sein(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismSearchIndexerAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in search_indexer."""
        plg_sein_ast_fi_rec = PlagiarismSearchIndexerAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_sein_stage=stage,
            kgram_overlap_sein=float(value),
        )
        self._plg_sein_ast_fi_registry[rec_id] = plg_sein_ast_fi_rec
        self._plg_sein_ast_fi_audit.append(f"PLG:sein:AstFingerprint:{rec_id}={value:.2f}")
        return plg_sein_ast_fi_rec

    def smooth_ast_fingerprint_series(self, plg_sein_ast_fi_series: List[float], alpha: float = 0.18) -> Dict[str, Any]:
        """Apply exponential smoothing over AstFingerprint kgram_overlap time series."""
        if not plg_sein_ast_fi_series:
            return {"entity": "AstFingerprint", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        plg_sein_ast_fi_ema = plg_sein_ast_fi_series[0] * self.PLG_AST_FINGERPRINT_FACTOR
        plg_sein_ast_fi_prev = plg_sein_ast_fi_ema
        for plg_sein_ast_fi_pt in plg_sein_ast_fi_series[1:]:
            plg_sein_ast_fi_prev = plg_sein_ast_fi_ema
            plg_sein_ast_fi_adj = (plg_sein_ast_fi_pt * self.PLG_AST_FINGERPRINT_FACTOR) + 3.8
            plg_sein_ast_fi_ema = (alpha * plg_sein_ast_fi_adj) + ((1.0 - alpha) * plg_sein_ast_fi_ema)
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "ema": round(plg_sein_ast_fi_ema, 4),
            "slope": round(plg_sein_ast_fi_ema - plg_sein_ast_fi_prev, 4),
        }

    def filter_ast_fingerprint_above_sein(self, min_kgram_overlap: float = 27.5) -> List[PlagiarismSearchIndexerAstFingerprintRecord]:
        """Return AstFingerprint records in search_indexer where kgram_overlap_sein >= threshold."""
        return [r for r in self._plg_sein_ast_fi_registry.values() if r.kgram_overlap_sein >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_sein(self) -> str:
        """Serialize AstFingerprint search_indexer registry state as JSON snapshot."""
        plg_sein_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_sein_stage,
                "kgram_overlap": r.kgram_overlap_sein,
                "score": r.compute_ast_fingerprint_score_sein(),
            }
            for r in self._plg_sein_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "search_indexer", "entity": "AstFingerprint", "rows": plg_sein_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismSearchIndexerNgramWindowRecord:
    """Full-Text Search Indexer record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_sein_stage: str = "FLAGGED"
    ast_distance_sein: float = 12.4
    plg_sein_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "ngram_window"])
    plg_sein_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_sein(self, weight: float = 1.56) -> float:
        """Evaluate sein weighted ast_distance score for NgramWindow."""
        plg_sein_ngram__raw = (self.ast_distance_sein * weight) + 2.4
        plg_sein_ngram__clamped = max(10.0, min(170.0, plg_sein_ngram__raw))
        return round(plg_sein_ngram__clamped, 4)

    def validate_ngram_window_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow search_indexer invariants and ast_distance bounds [10.0, 170.0]."""
        plg_sein_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_sein_ngram__issues.append("PLG-sein-03: missing ngram_window_id")
        if self.ast_distance_sein < 10.0 or self.ast_distance_sein > 170.0:
            plg_sein_ngram__issues.append(f"PLG-sein-03: ast_distance={self.ast_distance_sein} outside [10.0, 170.0]")
        if self.plagiarism_sein_stage not in PLG_SEARCH_INDEXER_STATES:
            plg_sein_ngram__issues.append(f"PLG-sein-03: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_ngram__issues) == 0, plg_sein_ngram__issues


class PlagiarismSearchIndexerNgramWindowProcessor:
    """Full-Text Search Indexer processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 170
    PLG_NGRAM_WINDOW_FACTOR = 1.56

    def __init__(self):
        self._plg_sein_ngram__registry: Dict[str, PlagiarismSearchIndexerNgramWindowRecord] = {}
        self._plg_sein_ngram__audit: List[str] = []

    def upsert_ngram_window_sein(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismSearchIndexerNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in search_indexer."""
        plg_sein_ngram__rec = PlagiarismSearchIndexerNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_sein_stage=stage,
            ast_distance_sein=float(value),
        )
        self._plg_sein_ngram__registry[rec_id] = plg_sein_ngram__rec
        self._plg_sein_ngram__audit.append(f"PLG:sein:NgramWindow:{rec_id}={value:.2f}")
        return plg_sein_ngram__rec

    def quantiles_ngram_window_band(self, plg_sein_ngram__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for NgramWindow ast_distance."""
        if not plg_sein_ngram__values:
            return {"entity": "NgramWindow", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_sein_ngram__sorted = sorted(round(v * self.PLG_NGRAM_WINDOW_FACTOR + 2.4, 4) for v in plg_sein_ngram__values)
        plg_sein_ngram__k = len(plg_sein_ngram__sorted) - 1
        plg_sein_ngram__p25 = plg_sein_ngram__sorted[int(0.25 * plg_sein_ngram__k)]
        plg_sein_ngram__p50 = plg_sein_ngram__sorted[int(0.50 * plg_sein_ngram__k)]
        plg_sein_ngram__p90 = plg_sein_ngram__sorted[int(0.90 * plg_sein_ngram__k)]
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "p25": plg_sein_ngram__p25,
            "p50": plg_sein_ngram__p50,
            "p90": plg_sein_ngram__p90,
        }

    def filter_ngram_window_above_sein(self, min_ast_distance: float = 17.0) -> List[PlagiarismSearchIndexerNgramWindowRecord]:
        """Return NgramWindow records in search_indexer where ast_distance_sein >= threshold."""
        return [r for r in self._plg_sein_ngram__registry.values() if r.ast_distance_sein >= min_ast_distance]

    def export_ngram_window_snapshot_sein(self) -> str:
        """Serialize NgramWindow search_indexer registry state as JSON snapshot."""
        plg_sein_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_sein_stage,
                "ast_distance": r.ast_distance_sein,
                "score": r.compute_ngram_window_score_sein(),
            }
            for r in self._plg_sein_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "search_indexer", "entity": "NgramWindow", "rows": plg_sein_ngram__rows}, indent=2)

@dataclass
class PlagiarismSearchIndexerSimilarityPairRecord:
    """Full-Text Search Indexer record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_sein_stage: str = "CLEARED"
    match_tokens_sein: float = 22.0
    plg_sein_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "similarity_pair"])
    plg_sein_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_sein(self, weight: float = 1.73) -> float:
        """Evaluate sein weighted match_tokens score for SimilarityPair."""
        plg_sein_simila_raw = (self.match_tokens_sein * weight) + 1.0
        plg_sein_simila_clamped = max(21.0, min(199.0, plg_sein_simila_raw))
        return round(plg_sein_simila_clamped, 4)

    def validate_similarity_pair_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair search_indexer invariants and match_tokens bounds [21.0, 199.0]."""
        plg_sein_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_sein_simila_issues.append("PLG-sein-04: missing similarity_pair_id")
        if self.match_tokens_sein < 21.0 or self.match_tokens_sein > 199.0:
            plg_sein_simila_issues.append(f"PLG-sein-04: match_tokens={self.match_tokens_sein} outside [21.0, 199.0]")
        if self.plagiarism_sein_stage not in PLG_SEARCH_INDEXER_STATES:
            plg_sein_simila_issues.append(f"PLG-sein-04: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_simila_issues) == 0, plg_sein_simila_issues


class PlagiarismSearchIndexerSimilarityPairProcessor:
    """Full-Text Search Indexer processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 199
    PLG_SIMILARITY_PAIR_FACTOR = 1.73

    def __init__(self):
        self._plg_sein_simila_registry: Dict[str, PlagiarismSearchIndexerSimilarityPairRecord] = {}
        self._plg_sein_simila_audit: List[str] = []

    def upsert_similarity_pair_sein(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismSearchIndexerSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in search_indexer."""
        plg_sein_simila_rec = PlagiarismSearchIndexerSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_sein_stage=stage,
            match_tokens_sein=float(value),
        )
        self._plg_sein_simila_registry[rec_id] = plg_sein_simila_rec
        self._plg_sein_simila_audit.append(f"PLG:sein:SimilarityPair:{rec_id}={value:.2f}")
        return plg_sein_simila_rec

    def audit_similarity_pair_drift(self, plg_sein_simila_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SimilarityPair threshold drift and integrity digest."""
        plg_sein_simila_breaches = [x for x in plg_sein_simila_obs if x < 21.0 or x > 199.0]
        plg_sein_simila_digest_src = f"PLG:sein:SimilarityPair:{len(plg_sein_simila_obs)}:{len(plg_sein_simila_breaches)}"
        plg_sein_simila_digest = hashlib.sha256(plg_sein_simila_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_sein_simila_ratio = round(len(plg_sein_simila_breaches) / float(len(plg_sein_simila_obs)), 4) if plg_sein_simila_obs else 0.0
        return {
            "entity": "SimilarityPair",
            "total": len(plg_sein_simila_obs),
            "breaches": len(plg_sein_simila_breaches),
            "breach_ratio": plg_sein_simila_ratio,
            "digest": plg_sein_simila_digest,
        }

    def filter_similarity_pair_above_sein(self, min_match_tokens: float = 31.5) -> List[PlagiarismSearchIndexerSimilarityPairRecord]:
        """Return SimilarityPair records in search_indexer where match_tokens_sein >= threshold."""
        return [r for r in self._plg_sein_simila_registry.values() if r.match_tokens_sein >= min_match_tokens]

    def export_similarity_pair_snapshot_sein(self) -> str:
        """Serialize SimilarityPair search_indexer registry state as JSON snapshot."""
        plg_sein_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_sein_stage,
                "match_tokens": r.match_tokens_sein,
                "score": r.compute_similarity_pair_score_sein(),
            }
            for r in self._plg_sein_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "search_indexer", "entity": "SimilarityPair", "rows": plg_sein_simila_rows}, indent=2)

@dataclass
class PlagiarismSearchIndexerExclusionMaskRecord:
    """Full-Text Search Indexer record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_sein_stage: str = "SCANNED"
    jaccard_sim_sein: float = 11.3
    plg_sein_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "exclusion_mask"])
    plg_sein_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_sein(self, weight: float = 1.05) -> float:
        """Evaluate sein weighted jaccard_sim score for ExclusionMask."""
        plg_sein_exclus_raw = (self.jaccard_sim_sein * weight) + 4.3
        plg_sein_exclus_clamped = max(7.0, min(78.0, plg_sein_exclus_raw))
        return round(plg_sein_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask search_indexer invariants and jaccard_sim bounds [7.0, 78.0]."""
        plg_sein_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_sein_exclus_issues.append("PLG-sein-05: missing exclusion_mask_id")
        if self.jaccard_sim_sein < 7.0 or self.jaccard_sim_sein > 78.0:
            plg_sein_exclus_issues.append(f"PLG-sein-05: jaccard_sim={self.jaccard_sim_sein} outside [7.0, 78.0]")
        if self.plagiarism_sein_stage not in PLG_SEARCH_INDEXER_STATES:
            plg_sein_exclus_issues.append(f"PLG-sein-05: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_exclus_issues) == 0, plg_sein_exclus_issues


class PlagiarismSearchIndexerExclusionMaskProcessor:
    """Full-Text Search Indexer processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 78
    PLG_EXCLUSION_MASK_FACTOR = 1.05

    def __init__(self):
        self._plg_sein_exclus_registry: Dict[str, PlagiarismSearchIndexerExclusionMaskRecord] = {}
        self._plg_sein_exclus_audit: List[str] = []

    def upsert_exclusion_mask_sein(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismSearchIndexerExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in search_indexer."""
        plg_sein_exclus_rec = PlagiarismSearchIndexerExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_sein_stage=stage,
            jaccard_sim_sein=float(value),
        )
        self._plg_sein_exclus_registry[rec_id] = plg_sein_exclus_rec
        self._plg_sein_exclus_audit.append(f"PLG:sein:ExclusionMask:{rec_id}={value:.2f}")
        return plg_sein_exclus_rec

    def entropy_exclusion_mask_buckets(self, plg_sein_exclus_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ExclusionMask."""
        if not plg_sein_exclus_points:
            return {"entity": "ExclusionMask", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        plg_sein_exclus_lo, plg_sein_exclus_hi = min(plg_sein_exclus_points), max(plg_sein_exclus_points)
        plg_sein_exclus_span = (plg_sein_exclus_hi - plg_sein_exclus_lo) or 1.0
        plg_sein_exclus_hist = [0] * bins
        for plg_sein_exclus_p in plg_sein_exclus_points:
            plg_sein_exclus_bi = min(bins - 1, int(((plg_sein_exclus_p - plg_sein_exclus_lo) / plg_sein_exclus_span) * bins))
            plg_sein_exclus_hist[plg_sein_exclus_bi] += 1
        plg_sein_exclus_tot = float(len(plg_sein_exclus_points))
        plg_sein_exclus_ent = -sum((c / plg_sein_exclus_tot) * math.log2(c / plg_sein_exclus_tot) for c in plg_sein_exclus_hist if c > 0)
        return {
            "entity": "ExclusionMask",
            "bins": plg_sein_exclus_hist,
            "entropy": round(plg_sein_exclus_ent, 4),
        }

    def filter_exclusion_mask_above_sein(self, min_jaccard_sim: float = 21.0) -> List[PlagiarismSearchIndexerExclusionMaskRecord]:
        """Return ExclusionMask records in search_indexer where jaccard_sim_sein >= threshold."""
        return [r for r in self._plg_sein_exclus_registry.values() if r.jaccard_sim_sein >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_sein(self) -> str:
        """Serialize ExclusionMask search_indexer registry state as JSON snapshot."""
        plg_sein_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_sein_stage,
                "jaccard_sim": r.jaccard_sim_sein,
                "score": r.compute_exclusion_mask_score_sein(),
            }
            for r in self._plg_sein_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "search_indexer", "entity": "ExclusionMask", "rows": plg_sein_exclus_rows}, indent=2)

@dataclass
class PlagiarismSearchIndexerCaseReportRecord:
    """Full-Text Search Indexer record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_sein_stage: str = "COMPARED"
    kgram_overlap_sein: float = 20.9
    plg_sein_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "sein", "case_report"])
    plg_sein_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_sein(self, weight: float = 1.22) -> float:
        """Evaluate sein weighted kgram_overlap score for CaseReport."""
        plg_sein_case_r_raw = (self.kgram_overlap_sein * weight) + 2.9
        plg_sein_case_r_clamped = max(18.0, min(107.0, plg_sein_case_r_raw))
        return round(plg_sein_case_r_clamped, 4)

    def validate_case_report_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport search_indexer invariants and kgram_overlap bounds [18.0, 107.0]."""
        plg_sein_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_sein_case_r_issues.append("PLG-sein-06: missing case_report_id")
        if self.kgram_overlap_sein < 18.0 or self.kgram_overlap_sein > 107.0:
            plg_sein_case_r_issues.append(f"PLG-sein-06: kgram_overlap={self.kgram_overlap_sein} outside [18.0, 107.0]")
        if self.plagiarism_sein_stage not in PLG_SEARCH_INDEXER_STATES:
            plg_sein_case_r_issues.append(f"PLG-sein-06: invalid stage {self.plagiarism_sein_stage}")
        return len(plg_sein_case_r_issues) == 0, plg_sein_case_r_issues


class PlagiarismSearchIndexerCaseReportProcessor:
    """Full-Text Search Indexer processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 107
    PLG_CASE_REPORT_FACTOR = 1.22

    def __init__(self):
        self._plg_sein_case_r_registry: Dict[str, PlagiarismSearchIndexerCaseReportRecord] = {}
        self._plg_sein_case_r_audit: List[str] = []

    def upsert_case_report_sein(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismSearchIndexerCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in search_indexer."""
        plg_sein_case_r_rec = PlagiarismSearchIndexerCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_sein_stage=stage,
            kgram_overlap_sein=float(value),
        )
        self._plg_sein_case_r_registry[rec_id] = plg_sein_case_r_rec
        self._plg_sein_case_r_audit.append(f"PLG:sein:CaseReport:{rec_id}={value:.2f}")
        return plg_sein_case_r_rec

    def evaluate_case_report_cohort(self, plg_sein_case_r_samples: List[float]) -> Dict[str, Any]:
        """Compute CaseReport cohort dispersion and z-score outlier count."""
        if not plg_sein_case_r_samples:
            return {"entity": "CaseReport", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        plg_sein_case_r_scaled = [round((v * self.PLG_CASE_REPORT_FACTOR) + 2.9, 4) for v in plg_sein_case_r_samples]
        plg_sein_case_r_n = len(plg_sein_case_r_scaled)
        plg_sein_case_r_mean = sum(plg_sein_case_r_scaled) / float(plg_sein_case_r_n)
        plg_sein_case_r_var = sum((x - plg_sein_case_r_mean) ** 2 for x in plg_sein_case_r_scaled) / float(plg_sein_case_r_n)
        plg_sein_case_r_std = math.sqrt(plg_sein_case_r_var) or 1e-6
        plg_sein_case_r_outliers = sum(1 for x in plg_sein_case_r_scaled if abs(x - plg_sein_case_r_mean) > 2.0 * plg_sein_case_r_std)
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "count": plg_sein_case_r_n,
            "mean": round(plg_sein_case_r_mean, 4),
            "std_dev": round(plg_sein_case_r_std, 4),
            "outliers": plg_sein_case_r_outliers,
        }

    def filter_case_report_above_sein(self, min_kgram_overlap: float = 35.5) -> List[PlagiarismSearchIndexerCaseReportRecord]:
        """Return CaseReport records in search_indexer where kgram_overlap_sein >= threshold."""
        return [r for r in self._plg_sein_case_r_registry.values() if r.kgram_overlap_sein >= min_kgram_overlap]

    def export_case_report_snapshot_sein(self) -> str:
        """Serialize CaseReport search_indexer registry state as JSON snapshot."""
        plg_sein_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_sein_stage,
                "kgram_overlap": r.kgram_overlap_sein,
                "score": r.compute_case_report_score_sein(),
            }
            for r in self._plg_sein_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "search_indexer", "entity": "CaseReport", "rows": plg_sein_case_r_rows}, indent=2)
