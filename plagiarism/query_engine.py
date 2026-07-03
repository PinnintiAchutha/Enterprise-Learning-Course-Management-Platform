"""Enterprise LMS Plagiarism: Advanced Query Engine.

Domain Code: PLG | Module: plagiarism.query_engine
Implements predicate evaluation, composite sorting, and cursor pagination for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_QUERY_ENGINE_VERSION = "2.6.4"
PLG_QUERY_ENGINE_SEED = 264
PLG_QUERY_ENGINE_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_QUERY_ENGINE_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismQueryEngineDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.39
    kgram_overlap: float = 2.2
    ast_distance: float = 94.0
    match_tokens: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "query_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_query_engine_264"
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

class PlagiarismQueryEnginePlanner:
    """Predicate filter, multi-key sorter, and cursor paginator for Plagiarism (PLG)."""

    def __init__(self, rows: Optional[List[Dict[str, Any]]] = None):
        self._plagiarism_rows: List[Dict[str, Any]] = list(rows or [])

    def filter_winnow_hash_where(self, predicates: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Evaluate exact/callable predicates over WinnowHash records."""
        matched = []
        for row in self._plagiarism_rows:
            ok = True
            for k, expected in predicates.items():
                val = row.get(k)
                if callable(expected):
                    if not expected(val):
                        ok = False
                        break
                elif val != expected:
                    ok = False
                    break
            if ok:
                matched.append(row)
        return matched

    def paginate_ast_fingerprint(self, rows: List[Dict[str, Any]], sort_key: str, offset: int = 0, limit: int = 19) -> Dict[str, Any]:
        ordered = sorted(rows, key=lambda r: (r.get(sort_key) is None, r.get(sort_key, "")))
        page = ordered[offset:offset + limit]
        return {"total": len(ordered), "offset": offset, "limit": limit, "items": page}

@dataclass
class PlagiarismQueryEngineWinnowHashRecord:
    """Advanced Query Engine record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_quen_stage: str = "SCANNED"
    jaccard_sim_quen: float = 19.0
    plg_quen_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "quen", "winnow_hash"])
    plg_quen_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_quen(self, weight: float = 1.09) -> float:
        """Evaluate quen weighted jaccard_sim score for WinnowHash."""
        plg_quen_winnow_raw = (self.jaccard_sim_quen * weight) + 4.0
        plg_quen_winnow_clamped = max(15.0, min(164.0, plg_quen_winnow_raw))
        return round(plg_quen_winnow_clamped, 4)

    def validate_winnow_hash_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash query_engine invariants and jaccard_sim bounds [15.0, 164.0]."""
        plg_quen_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_quen_winnow_issues.append("PLG-quen-01: missing winnow_hash_id")
        if self.jaccard_sim_quen < 15.0 or self.jaccard_sim_quen > 164.0:
            plg_quen_winnow_issues.append(f"PLG-quen-01: jaccard_sim={self.jaccard_sim_quen} outside [15.0, 164.0]")
        if self.plagiarism_quen_stage not in PLG_QUERY_ENGINE_STATES:
            plg_quen_winnow_issues.append(f"PLG-quen-01: invalid stage {self.plagiarism_quen_stage}")
        return len(plg_quen_winnow_issues) == 0, plg_quen_winnow_issues


class PlagiarismQueryEngineWinnowHashProcessor:
    """Advanced Query Engine processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 164
    PLG_WINNOW_HASH_FACTOR = 1.09

    def __init__(self):
        self._plg_quen_winnow_registry: Dict[str, PlagiarismQueryEngineWinnowHashRecord] = {}
        self._plg_quen_winnow_audit: List[str] = []

    def upsert_winnow_hash_quen(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismQueryEngineWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in query_engine."""
        plg_quen_winnow_rec = PlagiarismQueryEngineWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_quen_stage=stage,
            jaccard_sim_quen=float(value),
        )
        self._plg_quen_winnow_registry[rec_id] = plg_quen_winnow_rec
        self._plg_quen_winnow_audit.append(f"PLG:quen:WinnowHash:{rec_id}={value:.2f}")
        return plg_quen_winnow_rec

    def smooth_winnow_hash_series(self, plg_quen_winnow_series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over WinnowHash jaccard_sim time series."""
        if not plg_quen_winnow_series:
            return {"entity": "WinnowHash", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        plg_quen_winnow_ema = plg_quen_winnow_series[0] * self.PLG_WINNOW_HASH_FACTOR
        plg_quen_winnow_prev = plg_quen_winnow_ema
        for plg_quen_winnow_pt in plg_quen_winnow_series[1:]:
            plg_quen_winnow_prev = plg_quen_winnow_ema
            plg_quen_winnow_adj = (plg_quen_winnow_pt * self.PLG_WINNOW_HASH_FACTOR) + 4.0
            plg_quen_winnow_ema = (alpha * plg_quen_winnow_adj) + ((1.0 - alpha) * plg_quen_winnow_ema)
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "ema": round(plg_quen_winnow_ema, 4),
            "slope": round(plg_quen_winnow_ema - plg_quen_winnow_prev, 4),
        }

    def filter_winnow_hash_above_quen(self, min_jaccard_sim: float = 15.0) -> List[PlagiarismQueryEngineWinnowHashRecord]:
        """Return WinnowHash records in query_engine where jaccard_sim_quen >= threshold."""
        return [r for r in self._plg_quen_winnow_registry.values() if r.jaccard_sim_quen >= min_jaccard_sim]

    def export_winnow_hash_snapshot_quen(self) -> str:
        """Serialize WinnowHash query_engine registry state as JSON snapshot."""
        plg_quen_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_quen_stage,
                "jaccard_sim": r.jaccard_sim_quen,
                "score": r.compute_winnow_hash_score_quen(),
            }
            for r in self._plg_quen_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "query_engine", "entity": "WinnowHash", "rows": plg_quen_winnow_rows}, indent=2)

@dataclass
class PlagiarismQueryEngineAstFingerprintRecord:
    """Advanced Query Engine record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_quen_stage: str = "COMPARED"
    kgram_overlap_quen: float = 3.2
    plg_quen_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "quen", "ast_fingerprint"])
    plg_quen_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_quen(self, weight: float = 1.26) -> float:
        """Evaluate quen weighted kgram_overlap score for AstFingerprint."""
        plg_quen_ast_fi_raw = (self.kgram_overlap_quen * weight) + 2.2
        plg_quen_ast_fi_clamped = max(1.0, min(193.0, plg_quen_ast_fi_raw))
        return round(plg_quen_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint query_engine invariants and kgram_overlap bounds [1.0, 193.0]."""
        plg_quen_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_quen_ast_fi_issues.append("PLG-quen-02: missing ast_fingerprint_id")
        if self.kgram_overlap_quen < 1.0 or self.kgram_overlap_quen > 193.0:
            plg_quen_ast_fi_issues.append(f"PLG-quen-02: kgram_overlap={self.kgram_overlap_quen} outside [1.0, 193.0]")
        if self.plagiarism_quen_stage not in PLG_QUERY_ENGINE_STATES:
            plg_quen_ast_fi_issues.append(f"PLG-quen-02: invalid stage {self.plagiarism_quen_stage}")
        return len(plg_quen_ast_fi_issues) == 0, plg_quen_ast_fi_issues


class PlagiarismQueryEngineAstFingerprintProcessor:
    """Advanced Query Engine processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 193
    PLG_AST_FINGERPRINT_FACTOR = 1.26

    def __init__(self):
        self._plg_quen_ast_fi_registry: Dict[str, PlagiarismQueryEngineAstFingerprintRecord] = {}
        self._plg_quen_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_quen(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismQueryEngineAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in query_engine."""
        plg_quen_ast_fi_rec = PlagiarismQueryEngineAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_quen_stage=stage,
            kgram_overlap_quen=float(value),
        )
        self._plg_quen_ast_fi_registry[rec_id] = plg_quen_ast_fi_rec
        self._plg_quen_ast_fi_audit.append(f"PLG:quen:AstFingerprint:{rec_id}={value:.2f}")
        return plg_quen_ast_fi_rec

    def quantiles_ast_fingerprint_band(self, plg_quen_ast_fi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AstFingerprint kgram_overlap."""
        if not plg_quen_ast_fi_values:
            return {"entity": "AstFingerprint", "mode": "quantile_quen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_quen_ast_fi_sorted = sorted(round(v * self.PLG_AST_FINGERPRINT_FACTOR + 2.2, 4) for v in plg_quen_ast_fi_values)
        plg_quen_ast_fi_k = len(plg_quen_ast_fi_sorted) - 1
        plg_quen_ast_fi_p25 = plg_quen_ast_fi_sorted[int(0.25 * plg_quen_ast_fi_k)]
        plg_quen_ast_fi_p50 = plg_quen_ast_fi_sorted[int(0.50 * plg_quen_ast_fi_k)]
        plg_quen_ast_fi_p90 = plg_quen_ast_fi_sorted[int(0.90 * plg_quen_ast_fi_k)]
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "p25": plg_quen_ast_fi_p25,
            "p50": plg_quen_ast_fi_p50,
            "p90": plg_quen_ast_fi_p90,
        }

    def filter_ast_fingerprint_above_quen(self, min_kgram_overlap: float = 4.5) -> List[PlagiarismQueryEngineAstFingerprintRecord]:
        """Return AstFingerprint records in query_engine where kgram_overlap_quen >= threshold."""
        return [r for r in self._plg_quen_ast_fi_registry.values() if r.kgram_overlap_quen >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_quen(self) -> str:
        """Serialize AstFingerprint query_engine registry state as JSON snapshot."""
        plg_quen_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_quen_stage,
                "kgram_overlap": r.kgram_overlap_quen,
                "score": r.compute_ast_fingerprint_score_quen(),
            }
            for r in self._plg_quen_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "query_engine", "entity": "AstFingerprint", "rows": plg_quen_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismQueryEngineNgramWindowRecord:
    """Advanced Query Engine record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_quen_stage: str = "FLAGGED"
    ast_distance_quen: float = 12.4
    plg_quen_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "quen", "ngram_window"])
    plg_quen_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_quen(self, weight: float = 1.43) -> float:
        """Evaluate quen weighted ast_distance score for NgramWindow."""
        plg_quen_ngram__raw = (self.ast_distance_quen * weight) + 0.4
        plg_quen_ngram__clamped = max(12.0, min(72.0, plg_quen_ngram__raw))
        return round(plg_quen_ngram__clamped, 4)

    def validate_ngram_window_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow query_engine invariants and ast_distance bounds [12.0, 72.0]."""
        plg_quen_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_quen_ngram__issues.append("PLG-quen-03: missing ngram_window_id")
        if self.ast_distance_quen < 12.0 or self.ast_distance_quen > 72.0:
            plg_quen_ngram__issues.append(f"PLG-quen-03: ast_distance={self.ast_distance_quen} outside [12.0, 72.0]")
        if self.plagiarism_quen_stage not in PLG_QUERY_ENGINE_STATES:
            plg_quen_ngram__issues.append(f"PLG-quen-03: invalid stage {self.plagiarism_quen_stage}")
        return len(plg_quen_ngram__issues) == 0, plg_quen_ngram__issues


class PlagiarismQueryEngineNgramWindowProcessor:
    """Advanced Query Engine processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 72
    PLG_NGRAM_WINDOW_FACTOR = 1.43

    def __init__(self):
        self._plg_quen_ngram__registry: Dict[str, PlagiarismQueryEngineNgramWindowRecord] = {}
        self._plg_quen_ngram__audit: List[str] = []

    def upsert_ngram_window_quen(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismQueryEngineNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in query_engine."""
        plg_quen_ngram__rec = PlagiarismQueryEngineNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_quen_stage=stage,
            ast_distance_quen=float(value),
        )
        self._plg_quen_ngram__registry[rec_id] = plg_quen_ngram__rec
        self._plg_quen_ngram__audit.append(f"PLG:quen:NgramWindow:{rec_id}={value:.2f}")
        return plg_quen_ngram__rec

    def audit_ngram_window_drift(self, plg_quen_ngram__obs: List[float]) -> Dict[str, Any]:
        """Evaluate NgramWindow threshold drift and integrity digest."""
        plg_quen_ngram__breaches = [x for x in plg_quen_ngram__obs if x < 12.0 or x > 72.0]
        plg_quen_ngram__digest_src = f"PLG:quen:NgramWindow:{len(plg_quen_ngram__obs)}:{len(plg_quen_ngram__breaches)}"
        plg_quen_ngram__digest = hashlib.sha256(plg_quen_ngram__digest_src.encode("utf-8")).hexdigest()[:16]
        plg_quen_ngram__ratio = round(len(plg_quen_ngram__breaches) / float(len(plg_quen_ngram__obs)), 4) if plg_quen_ngram__obs else 0.0
        return {
            "entity": "NgramWindow",
            "total": len(plg_quen_ngram__obs),
            "breaches": len(plg_quen_ngram__breaches),
            "breach_ratio": plg_quen_ngram__ratio,
            "digest": plg_quen_ngram__digest,
        }

    def filter_ngram_window_above_quen(self, min_ast_distance: float = 19.0) -> List[PlagiarismQueryEngineNgramWindowRecord]:
        """Return NgramWindow records in query_engine where ast_distance_quen >= threshold."""
        return [r for r in self._plg_quen_ngram__registry.values() if r.ast_distance_quen >= min_ast_distance]

    def export_ngram_window_snapshot_quen(self) -> str:
        """Serialize NgramWindow query_engine registry state as JSON snapshot."""
        plg_quen_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_quen_stage,
                "ast_distance": r.ast_distance_quen,
                "score": r.compute_ngram_window_score_quen(),
            }
            for r in self._plg_quen_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "query_engine", "entity": "NgramWindow", "rows": plg_quen_ngram__rows}, indent=2)

@dataclass
class PlagiarismQueryEngineSimilarityPairRecord:
    """Advanced Query Engine record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_quen_stage: str = "CLEARED"
    match_tokens_quen: float = 26.3
    plg_quen_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "quen", "similarity_pair"])
    plg_quen_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_quen(self, weight: float = 1.6) -> float:
        """Evaluate quen weighted match_tokens score for SimilarityPair."""
        plg_quen_simila_raw = (self.match_tokens_quen * weight) + 3.3
        plg_quen_simila_clamped = max(23.0, min(101.0, plg_quen_simila_raw))
        return round(plg_quen_simila_clamped, 4)

    def validate_similarity_pair_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair query_engine invariants and match_tokens bounds [23.0, 101.0]."""
        plg_quen_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_quen_simila_issues.append("PLG-quen-04: missing similarity_pair_id")
        if self.match_tokens_quen < 23.0 or self.match_tokens_quen > 101.0:
            plg_quen_simila_issues.append(f"PLG-quen-04: match_tokens={self.match_tokens_quen} outside [23.0, 101.0]")
        if self.plagiarism_quen_stage not in PLG_QUERY_ENGINE_STATES:
            plg_quen_simila_issues.append(f"PLG-quen-04: invalid stage {self.plagiarism_quen_stage}")
        return len(plg_quen_simila_issues) == 0, plg_quen_simila_issues


class PlagiarismQueryEngineSimilarityPairProcessor:
    """Advanced Query Engine processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 101
    PLG_SIMILARITY_PAIR_FACTOR = 1.6

    def __init__(self):
        self._plg_quen_simila_registry: Dict[str, PlagiarismQueryEngineSimilarityPairRecord] = {}
        self._plg_quen_simila_audit: List[str] = []

    def upsert_similarity_pair_quen(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismQueryEngineSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in query_engine."""
        plg_quen_simila_rec = PlagiarismQueryEngineSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_quen_stage=stage,
            match_tokens_quen=float(value),
        )
        self._plg_quen_simila_registry[rec_id] = plg_quen_simila_rec
        self._plg_quen_simila_audit.append(f"PLG:quen:SimilarityPair:{rec_id}={value:.2f}")
        return plg_quen_simila_rec

    def entropy_similarity_pair_buckets(self, plg_quen_simila_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SimilarityPair."""
        if not plg_quen_simila_points:
            return {"entity": "SimilarityPair", "mode": "entropy_quen", "entropy": 0.0, "bins": bins}
        plg_quen_simila_lo, plg_quen_simila_hi = min(plg_quen_simila_points), max(plg_quen_simila_points)
        plg_quen_simila_span = (plg_quen_simila_hi - plg_quen_simila_lo) or 1.0
        plg_quen_simila_hist = [0] * bins
        for plg_quen_simila_p in plg_quen_simila_points:
            plg_quen_simila_bi = min(bins - 1, int(((plg_quen_simila_p - plg_quen_simila_lo) / plg_quen_simila_span) * bins))
            plg_quen_simila_hist[plg_quen_simila_bi] += 1
        plg_quen_simila_tot = float(len(plg_quen_simila_points))
        plg_quen_simila_ent = -sum((c / plg_quen_simila_tot) * math.log2(c / plg_quen_simila_tot) for c in plg_quen_simila_hist if c > 0)
        return {
            "entity": "SimilarityPair",
            "bins": plg_quen_simila_hist,
            "entropy": round(plg_quen_simila_ent, 4),
        }

    def filter_similarity_pair_above_quen(self, min_match_tokens: float = 33.5) -> List[PlagiarismQueryEngineSimilarityPairRecord]:
        """Return SimilarityPair records in query_engine where match_tokens_quen >= threshold."""
        return [r for r in self._plg_quen_simila_registry.values() if r.match_tokens_quen >= min_match_tokens]

    def export_similarity_pair_snapshot_quen(self) -> str:
        """Serialize SimilarityPair query_engine registry state as JSON snapshot."""
        plg_quen_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_quen_stage,
                "match_tokens": r.match_tokens_quen,
                "score": r.compute_similarity_pair_score_quen(),
            }
            for r in self._plg_quen_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "query_engine", "entity": "SimilarityPair", "rows": plg_quen_simila_rows}, indent=2)

@dataclass
class PlagiarismQueryEngineExclusionMaskRecord:
    """Advanced Query Engine record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_quen_stage: str = "SCANNED"
    jaccard_sim_quen: float = 10.5
    plg_quen_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "quen", "exclusion_mask"])
    plg_quen_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_quen(self, weight: float = 1.77) -> float:
        """Evaluate quen weighted jaccard_sim score for ExclusionMask."""
        plg_quen_exclus_raw = (self.jaccard_sim_quen * weight) + 1.5
        plg_quen_exclus_clamped = max(9.0, min(130.0, plg_quen_exclus_raw))
        return round(plg_quen_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask query_engine invariants and jaccard_sim bounds [9.0, 130.0]."""
        plg_quen_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_quen_exclus_issues.append("PLG-quen-05: missing exclusion_mask_id")
        if self.jaccard_sim_quen < 9.0 or self.jaccard_sim_quen > 130.0:
            plg_quen_exclus_issues.append(f"PLG-quen-05: jaccard_sim={self.jaccard_sim_quen} outside [9.0, 130.0]")
        if self.plagiarism_quen_stage not in PLG_QUERY_ENGINE_STATES:
            plg_quen_exclus_issues.append(f"PLG-quen-05: invalid stage {self.plagiarism_quen_stage}")
        return len(plg_quen_exclus_issues) == 0, plg_quen_exclus_issues


class PlagiarismQueryEngineExclusionMaskProcessor:
    """Advanced Query Engine processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 130
    PLG_EXCLUSION_MASK_FACTOR = 1.77

    def __init__(self):
        self._plg_quen_exclus_registry: Dict[str, PlagiarismQueryEngineExclusionMaskRecord] = {}
        self._plg_quen_exclus_audit: List[str] = []

    def upsert_exclusion_mask_quen(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismQueryEngineExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in query_engine."""
        plg_quen_exclus_rec = PlagiarismQueryEngineExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_quen_stage=stage,
            jaccard_sim_quen=float(value),
        )
        self._plg_quen_exclus_registry[rec_id] = plg_quen_exclus_rec
        self._plg_quen_exclus_audit.append(f"PLG:quen:ExclusionMask:{rec_id}={value:.2f}")
        return plg_quen_exclus_rec

    def evaluate_exclusion_mask_cohort(self, plg_quen_exclus_samples: List[float]) -> Dict[str, Any]:
        """Compute ExclusionMask cohort dispersion and z-score outlier count."""
        if not plg_quen_exclus_samples:
            return {"entity": "ExclusionMask", "mode": "zscore_quen", "count": 0, "mean": 0.0, "outliers": 0}
        plg_quen_exclus_scaled = [round((v * self.PLG_EXCLUSION_MASK_FACTOR) + 1.5, 4) for v in plg_quen_exclus_samples]
        plg_quen_exclus_n = len(plg_quen_exclus_scaled)
        plg_quen_exclus_mean = sum(plg_quen_exclus_scaled) / float(plg_quen_exclus_n)
        plg_quen_exclus_var = sum((x - plg_quen_exclus_mean) ** 2 for x in plg_quen_exclus_scaled) / float(plg_quen_exclus_n)
        plg_quen_exclus_std = math.sqrt(plg_quen_exclus_var) or 1e-6
        plg_quen_exclus_outliers = sum(1 for x in plg_quen_exclus_scaled if abs(x - plg_quen_exclus_mean) > 2.0 * plg_quen_exclus_std)
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "count": plg_quen_exclus_n,
            "mean": round(plg_quen_exclus_mean, 4),
            "std_dev": round(plg_quen_exclus_std, 4),
            "outliers": plg_quen_exclus_outliers,
        }

    def filter_exclusion_mask_above_quen(self, min_jaccard_sim: float = 23.0) -> List[PlagiarismQueryEngineExclusionMaskRecord]:
        """Return ExclusionMask records in query_engine where jaccard_sim_quen >= threshold."""
        return [r for r in self._plg_quen_exclus_registry.values() if r.jaccard_sim_quen >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_quen(self) -> str:
        """Serialize ExclusionMask query_engine registry state as JSON snapshot."""
        plg_quen_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_quen_stage,
                "jaccard_sim": r.jaccard_sim_quen,
                "score": r.compute_exclusion_mask_score_quen(),
            }
            for r in self._plg_quen_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "query_engine", "entity": "ExclusionMask", "rows": plg_quen_exclus_rows}, indent=2)

@dataclass
class PlagiarismQueryEngineCaseReportRecord:
    """Advanced Query Engine record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_quen_stage: str = "COMPARED"
    kgram_overlap_quen: float = 24.4
    plg_quen_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "quen", "case_report"])
    plg_quen_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_quen(self, weight: float = 1.09) -> float:
        """Evaluate quen weighted kgram_overlap score for CaseReport."""
        plg_quen_case_r_raw = (self.kgram_overlap_quen * weight) + 4.4
        plg_quen_case_r_clamped = max(20.0, min(159.0, plg_quen_case_r_raw))
        return round(plg_quen_case_r_clamped, 4)

    def validate_case_report_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport query_engine invariants and kgram_overlap bounds [20.0, 159.0]."""
        plg_quen_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_quen_case_r_issues.append("PLG-quen-06: missing case_report_id")
        if self.kgram_overlap_quen < 20.0 or self.kgram_overlap_quen > 159.0:
            plg_quen_case_r_issues.append(f"PLG-quen-06: kgram_overlap={self.kgram_overlap_quen} outside [20.0, 159.0]")
        if self.plagiarism_quen_stage not in PLG_QUERY_ENGINE_STATES:
            plg_quen_case_r_issues.append(f"PLG-quen-06: invalid stage {self.plagiarism_quen_stage}")
        return len(plg_quen_case_r_issues) == 0, plg_quen_case_r_issues


class PlagiarismQueryEngineCaseReportProcessor:
    """Advanced Query Engine processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 159
    PLG_CASE_REPORT_FACTOR = 1.09

    def __init__(self):
        self._plg_quen_case_r_registry: Dict[str, PlagiarismQueryEngineCaseReportRecord] = {}
        self._plg_quen_case_r_audit: List[str] = []

    def upsert_case_report_quen(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismQueryEngineCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in query_engine."""
        plg_quen_case_r_rec = PlagiarismQueryEngineCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_quen_stage=stage,
            kgram_overlap_quen=float(value),
        )
        self._plg_quen_case_r_registry[rec_id] = plg_quen_case_r_rec
        self._plg_quen_case_r_audit.append(f"PLG:quen:CaseReport:{rec_id}={value:.2f}")
        return plg_quen_case_r_rec

    def smooth_case_report_series(self, plg_quen_case_r_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over CaseReport kgram_overlap time series."""
        if not plg_quen_case_r_series:
            return {"entity": "CaseReport", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        plg_quen_case_r_ema = plg_quen_case_r_series[0] * self.PLG_CASE_REPORT_FACTOR
        plg_quen_case_r_prev = plg_quen_case_r_ema
        for plg_quen_case_r_pt in plg_quen_case_r_series[1:]:
            plg_quen_case_r_prev = plg_quen_case_r_ema
            plg_quen_case_r_adj = (plg_quen_case_r_pt * self.PLG_CASE_REPORT_FACTOR) + 4.4
            plg_quen_case_r_ema = (alpha * plg_quen_case_r_adj) + ((1.0 - alpha) * plg_quen_case_r_ema)
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "ema": round(plg_quen_case_r_ema, 4),
            "slope": round(plg_quen_case_r_ema - plg_quen_case_r_prev, 4),
        }

    def filter_case_report_above_quen(self, min_kgram_overlap: float = 37.5) -> List[PlagiarismQueryEngineCaseReportRecord]:
        """Return CaseReport records in query_engine where kgram_overlap_quen >= threshold."""
        return [r for r in self._plg_quen_case_r_registry.values() if r.kgram_overlap_quen >= min_kgram_overlap]

    def export_case_report_snapshot_quen(self) -> str:
        """Serialize CaseReport query_engine registry state as JSON snapshot."""
        plg_quen_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_quen_stage,
                "kgram_overlap": r.kgram_overlap_quen,
                "score": r.compute_case_report_score_quen(),
            }
            for r in self._plg_quen_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "query_engine", "entity": "CaseReport", "rows": plg_quen_case_r_rows}, indent=2)
