"""Enterprise LMS Plagiarism: REST API Endpoint Controller.

Domain Code: PLG | Module: plagiarism.rest_controller
Implements request validation, route dispatch, and structured response envelopes for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_REST_CONTROLLER_VERSION = "2.6.0"
PLG_REST_CONTROLLER_SEED = 320
PLG_REST_CONTROLLER_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_REST_CONTROLLER_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismRestControllerDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.45
    kgram_overlap: float = 2.0
    ast_distance: float = 60.0
    match_tokens: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_rest_controller_320"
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

class PlagiarismRestControllerService:
    """Specialized REST API Endpoint Controller controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 420):
        self.capacity = capacity
        self._plagiarism_rest_controller_items: Dict[str, PlagiarismRestControllerDescriptor] = {}
        self._plagiarism_rest_controller_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismRestControllerDescriptor) -> PlagiarismRestControllerDescriptor:
        """Register WinnowHash descriptor inside Plagiarism rest_controller."""
        uid = item.plagiarism_uid
        self._plagiarism_rest_controller_items[uid] = item
        self._plagiarism_rest_controller_events.append(f"PLG:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_rest_controller_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "rest_controller", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "rest_controller",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismRestControllerWinnowHashRecord:
    """REST API Endpoint Controller record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_reco_stage: str = "SCANNED"
    jaccard_sim_reco: float = 23.0
    plg_reco_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "reco", "winnow_hash"])
    plg_reco_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_reco(self, weight: float = 1.65) -> float:
        """Evaluate reco weighted jaccard_sim score for WinnowHash."""
        plg_reco_winnow_raw = (self.jaccard_sim_reco * weight) + 2.0
        plg_reco_winnow_clamped = max(21.0, min(70.0, plg_reco_winnow_raw))
        return round(plg_reco_winnow_clamped, 4)

    def validate_winnow_hash_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash rest_controller invariants and jaccard_sim bounds [21.0, 70.0]."""
        plg_reco_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_reco_winnow_issues.append("PLG-reco-01: missing winnow_hash_id")
        if self.jaccard_sim_reco < 21.0 or self.jaccard_sim_reco > 70.0:
            plg_reco_winnow_issues.append(f"PLG-reco-01: jaccard_sim={self.jaccard_sim_reco} outside [21.0, 70.0]")
        if self.plagiarism_reco_stage not in PLG_REST_CONTROLLER_STATES:
            plg_reco_winnow_issues.append(f"PLG-reco-01: invalid stage {self.plagiarism_reco_stage}")
        return len(plg_reco_winnow_issues) == 0, plg_reco_winnow_issues


class PlagiarismRestControllerWinnowHashProcessor:
    """REST API Endpoint Controller processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 70
    PLG_WINNOW_HASH_FACTOR = 1.65

    def __init__(self):
        self._plg_reco_winnow_registry: Dict[str, PlagiarismRestControllerWinnowHashRecord] = {}
        self._plg_reco_winnow_audit: List[str] = []

    def upsert_winnow_hash_reco(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismRestControllerWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in rest_controller."""
        plg_reco_winnow_rec = PlagiarismRestControllerWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_reco_stage=stage,
            jaccard_sim_reco=float(value),
        )
        self._plg_reco_winnow_registry[rec_id] = plg_reco_winnow_rec
        self._plg_reco_winnow_audit.append(f"PLG:reco:WinnowHash:{rec_id}={value:.2f}")
        return plg_reco_winnow_rec

    def entropy_winnow_hash_buckets(self, plg_reco_winnow_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for WinnowHash."""
        if not plg_reco_winnow_points:
            return {"entity": "WinnowHash", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        plg_reco_winnow_lo, plg_reco_winnow_hi = min(plg_reco_winnow_points), max(plg_reco_winnow_points)
        plg_reco_winnow_span = (plg_reco_winnow_hi - plg_reco_winnow_lo) or 1.0
        plg_reco_winnow_hist = [0] * bins
        for plg_reco_winnow_p in plg_reco_winnow_points:
            plg_reco_winnow_bi = min(bins - 1, int(((plg_reco_winnow_p - plg_reco_winnow_lo) / plg_reco_winnow_span) * bins))
            plg_reco_winnow_hist[plg_reco_winnow_bi] += 1
        plg_reco_winnow_tot = float(len(plg_reco_winnow_points))
        plg_reco_winnow_ent = -sum((c / plg_reco_winnow_tot) * math.log2(c / plg_reco_winnow_tot) for c in plg_reco_winnow_hist if c > 0)
        return {
            "entity": "WinnowHash",
            "bins": plg_reco_winnow_hist,
            "entropy": round(plg_reco_winnow_ent, 4),
        }

    def filter_winnow_hash_above_reco(self, min_jaccard_sim: float = 21.0) -> List[PlagiarismRestControllerWinnowHashRecord]:
        """Return WinnowHash records in rest_controller where jaccard_sim_reco >= threshold."""
        return [r for r in self._plg_reco_winnow_registry.values() if r.jaccard_sim_reco >= min_jaccard_sim]

    def export_winnow_hash_snapshot_reco(self) -> str:
        """Serialize WinnowHash rest_controller registry state as JSON snapshot."""
        plg_reco_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_reco_stage,
                "jaccard_sim": r.jaccard_sim_reco,
                "score": r.compute_winnow_hash_score_reco(),
            }
            for r in self._plg_reco_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "rest_controller", "entity": "WinnowHash", "rows": plg_reco_winnow_rows}, indent=2)

@dataclass
class PlagiarismRestControllerAstFingerprintRecord:
    """REST API Endpoint Controller record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_reco_stage: str = "COMPARED"
    kgram_overlap_reco: float = 8.1
    plg_reco_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "reco", "ast_fingerprint"])
    plg_reco_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_reco(self, weight: float = 1.82) -> float:
        """Evaluate reco weighted kgram_overlap score for AstFingerprint."""
        plg_reco_ast_fi_raw = (self.kgram_overlap_reco * weight) + 1.1
        plg_reco_ast_fi_clamped = max(7.0, min(99.0, plg_reco_ast_fi_raw))
        return round(plg_reco_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint rest_controller invariants and kgram_overlap bounds [7.0, 99.0]."""
        plg_reco_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_reco_ast_fi_issues.append("PLG-reco-02: missing ast_fingerprint_id")
        if self.kgram_overlap_reco < 7.0 or self.kgram_overlap_reco > 99.0:
            plg_reco_ast_fi_issues.append(f"PLG-reco-02: kgram_overlap={self.kgram_overlap_reco} outside [7.0, 99.0]")
        if self.plagiarism_reco_stage not in PLG_REST_CONTROLLER_STATES:
            plg_reco_ast_fi_issues.append(f"PLG-reco-02: invalid stage {self.plagiarism_reco_stage}")
        return len(plg_reco_ast_fi_issues) == 0, plg_reco_ast_fi_issues


class PlagiarismRestControllerAstFingerprintProcessor:
    """REST API Endpoint Controller processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 99
    PLG_AST_FINGERPRINT_FACTOR = 1.82

    def __init__(self):
        self._plg_reco_ast_fi_registry: Dict[str, PlagiarismRestControllerAstFingerprintRecord] = {}
        self._plg_reco_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_reco(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismRestControllerAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in rest_controller."""
        plg_reco_ast_fi_rec = PlagiarismRestControllerAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_reco_stage=stage,
            kgram_overlap_reco=float(value),
        )
        self._plg_reco_ast_fi_registry[rec_id] = plg_reco_ast_fi_rec
        self._plg_reco_ast_fi_audit.append(f"PLG:reco:AstFingerprint:{rec_id}={value:.2f}")
        return plg_reco_ast_fi_rec

    def evaluate_ast_fingerprint_cohort(self, plg_reco_ast_fi_samples: List[float]) -> Dict[str, Any]:
        """Compute AstFingerprint cohort dispersion and z-score outlier count."""
        if not plg_reco_ast_fi_samples:
            return {"entity": "AstFingerprint", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        plg_reco_ast_fi_scaled = [round((v * self.PLG_AST_FINGERPRINT_FACTOR) + 1.1, 4) for v in plg_reco_ast_fi_samples]
        plg_reco_ast_fi_n = len(plg_reco_ast_fi_scaled)
        plg_reco_ast_fi_mean = sum(plg_reco_ast_fi_scaled) / float(plg_reco_ast_fi_n)
        plg_reco_ast_fi_var = sum((x - plg_reco_ast_fi_mean) ** 2 for x in plg_reco_ast_fi_scaled) / float(plg_reco_ast_fi_n)
        plg_reco_ast_fi_std = math.sqrt(plg_reco_ast_fi_var) or 1e-6
        plg_reco_ast_fi_outliers = sum(1 for x in plg_reco_ast_fi_scaled if abs(x - plg_reco_ast_fi_mean) > 2.0 * plg_reco_ast_fi_std)
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "count": plg_reco_ast_fi_n,
            "mean": round(plg_reco_ast_fi_mean, 4),
            "std_dev": round(plg_reco_ast_fi_std, 4),
            "outliers": plg_reco_ast_fi_outliers,
        }

    def filter_ast_fingerprint_above_reco(self, min_kgram_overlap: float = 10.5) -> List[PlagiarismRestControllerAstFingerprintRecord]:
        """Return AstFingerprint records in rest_controller where kgram_overlap_reco >= threshold."""
        return [r for r in self._plg_reco_ast_fi_registry.values() if r.kgram_overlap_reco >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_reco(self) -> str:
        """Serialize AstFingerprint rest_controller registry state as JSON snapshot."""
        plg_reco_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_reco_stage,
                "kgram_overlap": r.kgram_overlap_reco,
                "score": r.compute_ast_fingerprint_score_reco(),
            }
            for r in self._plg_reco_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "rest_controller", "entity": "AstFingerprint", "rows": plg_reco_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismRestControllerNgramWindowRecord:
    """REST API Endpoint Controller record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_reco_stage: str = "FLAGGED"
    ast_distance_reco: float = 18.2
    plg_reco_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "reco", "ngram_window"])
    plg_reco_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_reco(self, weight: float = 1.14) -> float:
        """Evaluate reco weighted ast_distance score for NgramWindow."""
        plg_reco_ngram__raw = (self.ast_distance_reco * weight) + 0.2
        plg_reco_ngram__clamped = max(18.0, min(128.0, plg_reco_ngram__raw))
        return round(plg_reco_ngram__clamped, 4)

    def validate_ngram_window_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow rest_controller invariants and ast_distance bounds [18.0, 128.0]."""
        plg_reco_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_reco_ngram__issues.append("PLG-reco-03: missing ngram_window_id")
        if self.ast_distance_reco < 18.0 or self.ast_distance_reco > 128.0:
            plg_reco_ngram__issues.append(f"PLG-reco-03: ast_distance={self.ast_distance_reco} outside [18.0, 128.0]")
        if self.plagiarism_reco_stage not in PLG_REST_CONTROLLER_STATES:
            plg_reco_ngram__issues.append(f"PLG-reco-03: invalid stage {self.plagiarism_reco_stage}")
        return len(plg_reco_ngram__issues) == 0, plg_reco_ngram__issues


class PlagiarismRestControllerNgramWindowProcessor:
    """REST API Endpoint Controller processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 128
    PLG_NGRAM_WINDOW_FACTOR = 1.14

    def __init__(self):
        self._plg_reco_ngram__registry: Dict[str, PlagiarismRestControllerNgramWindowRecord] = {}
        self._plg_reco_ngram__audit: List[str] = []

    def upsert_ngram_window_reco(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismRestControllerNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in rest_controller."""
        plg_reco_ngram__rec = PlagiarismRestControllerNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_reco_stage=stage,
            ast_distance_reco=float(value),
        )
        self._plg_reco_ngram__registry[rec_id] = plg_reco_ngram__rec
        self._plg_reco_ngram__audit.append(f"PLG:reco:NgramWindow:{rec_id}={value:.2f}")
        return plg_reco_ngram__rec

    def smooth_ngram_window_series(self, plg_reco_ngram__series: List[float], alpha: float = 0.37) -> Dict[str, Any]:
        """Apply exponential smoothing over NgramWindow ast_distance time series."""
        if not plg_reco_ngram__series:
            return {"entity": "NgramWindow", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        plg_reco_ngram__ema = plg_reco_ngram__series[0] * self.PLG_NGRAM_WINDOW_FACTOR
        plg_reco_ngram__prev = plg_reco_ngram__ema
        for plg_reco_ngram__pt in plg_reco_ngram__series[1:]:
            plg_reco_ngram__prev = plg_reco_ngram__ema
            plg_reco_ngram__adj = (plg_reco_ngram__pt * self.PLG_NGRAM_WINDOW_FACTOR) + 0.2
            plg_reco_ngram__ema = (alpha * plg_reco_ngram__adj) + ((1.0 - alpha) * plg_reco_ngram__ema)
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "ema": round(plg_reco_ngram__ema, 4),
            "slope": round(plg_reco_ngram__ema - plg_reco_ngram__prev, 4),
        }

    def filter_ngram_window_above_reco(self, min_ast_distance: float = 25.0) -> List[PlagiarismRestControllerNgramWindowRecord]:
        """Return NgramWindow records in rest_controller where ast_distance_reco >= threshold."""
        return [r for r in self._plg_reco_ngram__registry.values() if r.ast_distance_reco >= min_ast_distance]

    def export_ngram_window_snapshot_reco(self) -> str:
        """Serialize NgramWindow rest_controller registry state as JSON snapshot."""
        plg_reco_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_reco_stage,
                "ast_distance": r.ast_distance_reco,
                "score": r.compute_ngram_window_score_reco(),
            }
            for r in self._plg_reco_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "rest_controller", "entity": "NgramWindow", "rows": plg_reco_ngram__rows}, indent=2)

@dataclass
class PlagiarismRestControllerSimilarityPairRecord:
    """REST API Endpoint Controller record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_reco_stage: str = "CLEARED"
    match_tokens_reco: float = 8.0
    plg_reco_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "reco", "similarity_pair"])
    plg_reco_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_reco(self, weight: float = 1.31) -> float:
        """Evaluate reco weighted match_tokens score for SimilarityPair."""
        plg_reco_simila_raw = (self.match_tokens_reco * weight) + 4.0
        plg_reco_simila_clamped = max(4.0, min(157.0, plg_reco_simila_raw))
        return round(plg_reco_simila_clamped, 4)

    def validate_similarity_pair_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair rest_controller invariants and match_tokens bounds [4.0, 157.0]."""
        plg_reco_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_reco_simila_issues.append("PLG-reco-04: missing similarity_pair_id")
        if self.match_tokens_reco < 4.0 or self.match_tokens_reco > 157.0:
            plg_reco_simila_issues.append(f"PLG-reco-04: match_tokens={self.match_tokens_reco} outside [4.0, 157.0]")
        if self.plagiarism_reco_stage not in PLG_REST_CONTROLLER_STATES:
            plg_reco_simila_issues.append(f"PLG-reco-04: invalid stage {self.plagiarism_reco_stage}")
        return len(plg_reco_simila_issues) == 0, plg_reco_simila_issues


class PlagiarismRestControllerSimilarityPairProcessor:
    """REST API Endpoint Controller processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 157
    PLG_SIMILARITY_PAIR_FACTOR = 1.31

    def __init__(self):
        self._plg_reco_simila_registry: Dict[str, PlagiarismRestControllerSimilarityPairRecord] = {}
        self._plg_reco_simila_audit: List[str] = []

    def upsert_similarity_pair_reco(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismRestControllerSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in rest_controller."""
        plg_reco_simila_rec = PlagiarismRestControllerSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_reco_stage=stage,
            match_tokens_reco=float(value),
        )
        self._plg_reco_simila_registry[rec_id] = plg_reco_simila_rec
        self._plg_reco_simila_audit.append(f"PLG:reco:SimilarityPair:{rec_id}={value:.2f}")
        return plg_reco_simila_rec

    def quantiles_similarity_pair_band(self, plg_reco_simila_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SimilarityPair match_tokens."""
        if not plg_reco_simila_values:
            return {"entity": "SimilarityPair", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_reco_simila_sorted = sorted(round(v * self.PLG_SIMILARITY_PAIR_FACTOR + 4.0, 4) for v in plg_reco_simila_values)
        plg_reco_simila_k = len(plg_reco_simila_sorted) - 1
        plg_reco_simila_p25 = plg_reco_simila_sorted[int(0.25 * plg_reco_simila_k)]
        plg_reco_simila_p50 = plg_reco_simila_sorted[int(0.50 * plg_reco_simila_k)]
        plg_reco_simila_p90 = plg_reco_simila_sorted[int(0.90 * plg_reco_simila_k)]
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "p25": plg_reco_simila_p25,
            "p50": plg_reco_simila_p50,
            "p90": plg_reco_simila_p90,
        }

    def filter_similarity_pair_above_reco(self, min_match_tokens: float = 14.5) -> List[PlagiarismRestControllerSimilarityPairRecord]:
        """Return SimilarityPair records in rest_controller where match_tokens_reco >= threshold."""
        return [r for r in self._plg_reco_simila_registry.values() if r.match_tokens_reco >= min_match_tokens]

    def export_similarity_pair_snapshot_reco(self) -> str:
        """Serialize SimilarityPair rest_controller registry state as JSON snapshot."""
        plg_reco_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_reco_stage,
                "match_tokens": r.match_tokens_reco,
                "score": r.compute_similarity_pair_score_reco(),
            }
            for r in self._plg_reco_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "rest_controller", "entity": "SimilarityPair", "rows": plg_reco_simila_rows}, indent=2)

@dataclass
class PlagiarismRestControllerExclusionMaskRecord:
    """REST API Endpoint Controller record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_reco_stage: str = "SCANNED"
    jaccard_sim_reco: float = 18.1
    plg_reco_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "reco", "exclusion_mask"])
    plg_reco_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_reco(self, weight: float = 1.48) -> float:
        """Evaluate reco weighted jaccard_sim score for ExclusionMask."""
        plg_reco_exclus_raw = (self.jaccard_sim_reco * weight) + 3.1
        plg_reco_exclus_clamped = max(15.0, min(186.0, plg_reco_exclus_raw))
        return round(plg_reco_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask rest_controller invariants and jaccard_sim bounds [15.0, 186.0]."""
        plg_reco_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_reco_exclus_issues.append("PLG-reco-05: missing exclusion_mask_id")
        if self.jaccard_sim_reco < 15.0 or self.jaccard_sim_reco > 186.0:
            plg_reco_exclus_issues.append(f"PLG-reco-05: jaccard_sim={self.jaccard_sim_reco} outside [15.0, 186.0]")
        if self.plagiarism_reco_stage not in PLG_REST_CONTROLLER_STATES:
            plg_reco_exclus_issues.append(f"PLG-reco-05: invalid stage {self.plagiarism_reco_stage}")
        return len(plg_reco_exclus_issues) == 0, plg_reco_exclus_issues


class PlagiarismRestControllerExclusionMaskProcessor:
    """REST API Endpoint Controller processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 186
    PLG_EXCLUSION_MASK_FACTOR = 1.48

    def __init__(self):
        self._plg_reco_exclus_registry: Dict[str, PlagiarismRestControllerExclusionMaskRecord] = {}
        self._plg_reco_exclus_audit: List[str] = []

    def upsert_exclusion_mask_reco(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismRestControllerExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in rest_controller."""
        plg_reco_exclus_rec = PlagiarismRestControllerExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_reco_stage=stage,
            jaccard_sim_reco=float(value),
        )
        self._plg_reco_exclus_registry[rec_id] = plg_reco_exclus_rec
        self._plg_reco_exclus_audit.append(f"PLG:reco:ExclusionMask:{rec_id}={value:.2f}")
        return plg_reco_exclus_rec

    def audit_exclusion_mask_drift(self, plg_reco_exclus_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExclusionMask threshold drift and integrity digest."""
        plg_reco_exclus_breaches = [x for x in plg_reco_exclus_obs if x < 15.0 or x > 186.0]
        plg_reco_exclus_digest_src = f"PLG:reco:ExclusionMask:{len(plg_reco_exclus_obs)}:{len(plg_reco_exclus_breaches)}"
        plg_reco_exclus_digest = hashlib.sha256(plg_reco_exclus_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_reco_exclus_ratio = round(len(plg_reco_exclus_breaches) / float(len(plg_reco_exclus_obs)), 4) if plg_reco_exclus_obs else 0.0
        return {
            "entity": "ExclusionMask",
            "total": len(plg_reco_exclus_obs),
            "breaches": len(plg_reco_exclus_breaches),
            "breach_ratio": plg_reco_exclus_ratio,
            "digest": plg_reco_exclus_digest,
        }

    def filter_exclusion_mask_above_reco(self, min_jaccard_sim: float = 29.0) -> List[PlagiarismRestControllerExclusionMaskRecord]:
        """Return ExclusionMask records in rest_controller where jaccard_sim_reco >= threshold."""
        return [r for r in self._plg_reco_exclus_registry.values() if r.jaccard_sim_reco >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_reco(self) -> str:
        """Serialize ExclusionMask rest_controller registry state as JSON snapshot."""
        plg_reco_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_reco_stage,
                "jaccard_sim": r.jaccard_sim_reco,
                "score": r.compute_exclusion_mask_score_reco(),
            }
            for r in self._plg_reco_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "rest_controller", "entity": "ExclusionMask", "rows": plg_reco_exclus_rows}, indent=2)

@dataclass
class PlagiarismRestControllerCaseReportRecord:
    """REST API Endpoint Controller record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_reco_stage: str = "COMPARED"
    kgram_overlap_reco: float = 3.2
    plg_reco_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "reco", "case_report"])
    plg_reco_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_reco(self, weight: float = 1.65) -> float:
        """Evaluate reco weighted kgram_overlap score for CaseReport."""
        plg_reco_case_r_raw = (self.kgram_overlap_reco * weight) + 2.2
        plg_reco_case_r_clamped = max(1.0, min(65.0, plg_reco_case_r_raw))
        return round(plg_reco_case_r_clamped, 4)

    def validate_case_report_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport rest_controller invariants and kgram_overlap bounds [1.0, 65.0]."""
        plg_reco_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_reco_case_r_issues.append("PLG-reco-06: missing case_report_id")
        if self.kgram_overlap_reco < 1.0 or self.kgram_overlap_reco > 65.0:
            plg_reco_case_r_issues.append(f"PLG-reco-06: kgram_overlap={self.kgram_overlap_reco} outside [1.0, 65.0]")
        if self.plagiarism_reco_stage not in PLG_REST_CONTROLLER_STATES:
            plg_reco_case_r_issues.append(f"PLG-reco-06: invalid stage {self.plagiarism_reco_stage}")
        return len(plg_reco_case_r_issues) == 0, plg_reco_case_r_issues


class PlagiarismRestControllerCaseReportProcessor:
    """REST API Endpoint Controller processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 65
    PLG_CASE_REPORT_FACTOR = 1.65

    def __init__(self):
        self._plg_reco_case_r_registry: Dict[str, PlagiarismRestControllerCaseReportRecord] = {}
        self._plg_reco_case_r_audit: List[str] = []

    def upsert_case_report_reco(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismRestControllerCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in rest_controller."""
        plg_reco_case_r_rec = PlagiarismRestControllerCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_reco_stage=stage,
            kgram_overlap_reco=float(value),
        )
        self._plg_reco_case_r_registry[rec_id] = plg_reco_case_r_rec
        self._plg_reco_case_r_audit.append(f"PLG:reco:CaseReport:{rec_id}={value:.2f}")
        return plg_reco_case_r_rec

    def entropy_case_report_buckets(self, plg_reco_case_r_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CaseReport."""
        if not plg_reco_case_r_points:
            return {"entity": "CaseReport", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        plg_reco_case_r_lo, plg_reco_case_r_hi = min(plg_reco_case_r_points), max(plg_reco_case_r_points)
        plg_reco_case_r_span = (plg_reco_case_r_hi - plg_reco_case_r_lo) or 1.0
        plg_reco_case_r_hist = [0] * bins
        for plg_reco_case_r_p in plg_reco_case_r_points:
            plg_reco_case_r_bi = min(bins - 1, int(((plg_reco_case_r_p - plg_reco_case_r_lo) / plg_reco_case_r_span) * bins))
            plg_reco_case_r_hist[plg_reco_case_r_bi] += 1
        plg_reco_case_r_tot = float(len(plg_reco_case_r_points))
        plg_reco_case_r_ent = -sum((c / plg_reco_case_r_tot) * math.log2(c / plg_reco_case_r_tot) for c in plg_reco_case_r_hist if c > 0)
        return {
            "entity": "CaseReport",
            "bins": plg_reco_case_r_hist,
            "entropy": round(plg_reco_case_r_ent, 4),
        }

    def filter_case_report_above_reco(self, min_kgram_overlap: float = 18.5) -> List[PlagiarismRestControllerCaseReportRecord]:
        """Return CaseReport records in rest_controller where kgram_overlap_reco >= threshold."""
        return [r for r in self._plg_reco_case_r_registry.values() if r.kgram_overlap_reco >= min_kgram_overlap]

    def export_case_report_snapshot_reco(self) -> str:
        """Serialize CaseReport rest_controller registry state as JSON snapshot."""
        plg_reco_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_reco_stage,
                "kgram_overlap": r.kgram_overlap_reco,
                "score": r.compute_case_report_score_reco(),
            }
            for r in self._plg_reco_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "rest_controller", "entity": "CaseReport", "rows": plg_reco_case_r_rows}, indent=2)
