"""Enterprise LMS Plagiarism: Business Invariant Validator.

Domain Code: PLG | Module: plagiarism.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_VALIDATION_PIPELINE_VERSION = "2.6.5"
PLG_VALIDATION_PIPELINE_SEED = 285
PLG_VALIDATION_PIPELINE_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_VALIDATION_PIPELINE_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismValidationPipelineDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.6
    kgram_overlap: float = 1.75
    ast_distance: float = 25.0
    match_tokens: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_validation_pipeline_285"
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

class PlagiarismValidationPipelineService:
    """Specialized Business Invariant Validator controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 385):
        self.capacity = capacity
        self._plagiarism_validation_pipeline_items: Dict[str, PlagiarismValidationPipelineDescriptor] = {}
        self._plagiarism_validation_pipeline_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismValidationPipelineDescriptor) -> PlagiarismValidationPipelineDescriptor:
        """Register WinnowHash descriptor inside Plagiarism validation_pipeline."""
        uid = item.plagiarism_uid
        self._plagiarism_validation_pipeline_items[uid] = item
        self._plagiarism_validation_pipeline_events.append(f"PLG:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_validation_pipeline_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "validation_pipeline", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "validation_pipeline",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismValidationPipelineWinnowHashRecord:
    """Business Invariant Validator record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_vapi_stage: str = "SCANNED"
    jaccard_sim_vapi: float = 11.9
    plg_vapi_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "vapi", "winnow_hash"])
    plg_vapi_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_vapi(self, weight: float = 1.3) -> float:
        """Evaluate vapi weighted jaccard_sim score for WinnowHash."""
        plg_vapi_winnow_raw = (self.jaccard_sim_vapi * weight) + 0.9
        plg_vapi_winnow_clamped = max(11.0, min(185.0, plg_vapi_winnow_raw))
        return round(plg_vapi_winnow_clamped, 4)

    def validate_winnow_hash_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash validation_pipeline invariants and jaccard_sim bounds [11.0, 185.0]."""
        plg_vapi_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_vapi_winnow_issues.append("PLG-vapi-01: missing winnow_hash_id")
        if self.jaccard_sim_vapi < 11.0 or self.jaccard_sim_vapi > 185.0:
            plg_vapi_winnow_issues.append(f"PLG-vapi-01: jaccard_sim={self.jaccard_sim_vapi} outside [11.0, 185.0]")
        if self.plagiarism_vapi_stage not in PLG_VALIDATION_PIPELINE_STATES:
            plg_vapi_winnow_issues.append(f"PLG-vapi-01: invalid stage {self.plagiarism_vapi_stage}")
        return len(plg_vapi_winnow_issues) == 0, plg_vapi_winnow_issues


class PlagiarismValidationPipelineWinnowHashProcessor:
    """Business Invariant Validator processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 185
    PLG_WINNOW_HASH_FACTOR = 1.3

    def __init__(self):
        self._plg_vapi_winnow_registry: Dict[str, PlagiarismValidationPipelineWinnowHashRecord] = {}
        self._plg_vapi_winnow_audit: List[str] = []

    def upsert_winnow_hash_vapi(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismValidationPipelineWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in validation_pipeline."""
        plg_vapi_winnow_rec = PlagiarismValidationPipelineWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_vapi_stage=stage,
            jaccard_sim_vapi=float(value),
        )
        self._plg_vapi_winnow_registry[rec_id] = plg_vapi_winnow_rec
        self._plg_vapi_winnow_audit.append(f"PLG:vapi:WinnowHash:{rec_id}={value:.2f}")
        return plg_vapi_winnow_rec

    def entropy_winnow_hash_buckets(self, plg_vapi_winnow_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for WinnowHash."""
        if not plg_vapi_winnow_points:
            return {"entity": "WinnowHash", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        plg_vapi_winnow_lo, plg_vapi_winnow_hi = min(plg_vapi_winnow_points), max(plg_vapi_winnow_points)
        plg_vapi_winnow_span = (plg_vapi_winnow_hi - plg_vapi_winnow_lo) or 1.0
        plg_vapi_winnow_hist = [0] * bins
        for plg_vapi_winnow_p in plg_vapi_winnow_points:
            plg_vapi_winnow_bi = min(bins - 1, int(((plg_vapi_winnow_p - plg_vapi_winnow_lo) / plg_vapi_winnow_span) * bins))
            plg_vapi_winnow_hist[plg_vapi_winnow_bi] += 1
        plg_vapi_winnow_tot = float(len(plg_vapi_winnow_points))
        plg_vapi_winnow_ent = -sum((c / plg_vapi_winnow_tot) * math.log2(c / plg_vapi_winnow_tot) for c in plg_vapi_winnow_hist if c > 0)
        return {
            "entity": "WinnowHash",
            "bins": plg_vapi_winnow_hist,
            "entropy": round(plg_vapi_winnow_ent, 4),
        }

    def filter_winnow_hash_above_vapi(self, min_jaccard_sim: float = 11.0) -> List[PlagiarismValidationPipelineWinnowHashRecord]:
        """Return WinnowHash records in validation_pipeline where jaccard_sim_vapi >= threshold."""
        return [r for r in self._plg_vapi_winnow_registry.values() if r.jaccard_sim_vapi >= min_jaccard_sim]

    def export_winnow_hash_snapshot_vapi(self) -> str:
        """Serialize WinnowHash validation_pipeline registry state as JSON snapshot."""
        plg_vapi_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_vapi_stage,
                "jaccard_sim": r.jaccard_sim_vapi,
                "score": r.compute_winnow_hash_score_vapi(),
            }
            for r in self._plg_vapi_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "validation_pipeline", "entity": "WinnowHash", "rows": plg_vapi_winnow_rows}, indent=2)

@dataclass
class PlagiarismValidationPipelineAstFingerprintRecord:
    """Business Invariant Validator record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_vapi_stage: str = "COMPARED"
    kgram_overlap_vapi: float = 23.2
    plg_vapi_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "vapi", "ast_fingerprint"])
    plg_vapi_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_vapi(self, weight: float = 1.47) -> float:
        """Evaluate vapi weighted kgram_overlap score for AstFingerprint."""
        plg_vapi_ast_fi_raw = (self.kgram_overlap_vapi * weight) + 1.2
        plg_vapi_ast_fi_clamped = max(22.0, min(64.0, plg_vapi_ast_fi_raw))
        return round(plg_vapi_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint validation_pipeline invariants and kgram_overlap bounds [22.0, 64.0]."""
        plg_vapi_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_vapi_ast_fi_issues.append("PLG-vapi-02: missing ast_fingerprint_id")
        if self.kgram_overlap_vapi < 22.0 or self.kgram_overlap_vapi > 64.0:
            plg_vapi_ast_fi_issues.append(f"PLG-vapi-02: kgram_overlap={self.kgram_overlap_vapi} outside [22.0, 64.0]")
        if self.plagiarism_vapi_stage not in PLG_VALIDATION_PIPELINE_STATES:
            plg_vapi_ast_fi_issues.append(f"PLG-vapi-02: invalid stage {self.plagiarism_vapi_stage}")
        return len(plg_vapi_ast_fi_issues) == 0, plg_vapi_ast_fi_issues


class PlagiarismValidationPipelineAstFingerprintProcessor:
    """Business Invariant Validator processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 64
    PLG_AST_FINGERPRINT_FACTOR = 1.47

    def __init__(self):
        self._plg_vapi_ast_fi_registry: Dict[str, PlagiarismValidationPipelineAstFingerprintRecord] = {}
        self._plg_vapi_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_vapi(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismValidationPipelineAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in validation_pipeline."""
        plg_vapi_ast_fi_rec = PlagiarismValidationPipelineAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_vapi_stage=stage,
            kgram_overlap_vapi=float(value),
        )
        self._plg_vapi_ast_fi_registry[rec_id] = plg_vapi_ast_fi_rec
        self._plg_vapi_ast_fi_audit.append(f"PLG:vapi:AstFingerprint:{rec_id}={value:.2f}")
        return plg_vapi_ast_fi_rec

    def evaluate_ast_fingerprint_cohort(self, plg_vapi_ast_fi_samples: List[float]) -> Dict[str, Any]:
        """Compute AstFingerprint cohort dispersion and z-score outlier count."""
        if not plg_vapi_ast_fi_samples:
            return {"entity": "AstFingerprint", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        plg_vapi_ast_fi_scaled = [round((v * self.PLG_AST_FINGERPRINT_FACTOR) + 1.2, 4) for v in plg_vapi_ast_fi_samples]
        plg_vapi_ast_fi_n = len(plg_vapi_ast_fi_scaled)
        plg_vapi_ast_fi_mean = sum(plg_vapi_ast_fi_scaled) / float(plg_vapi_ast_fi_n)
        plg_vapi_ast_fi_var = sum((x - plg_vapi_ast_fi_mean) ** 2 for x in plg_vapi_ast_fi_scaled) / float(plg_vapi_ast_fi_n)
        plg_vapi_ast_fi_std = math.sqrt(plg_vapi_ast_fi_var) or 1e-6
        plg_vapi_ast_fi_outliers = sum(1 for x in plg_vapi_ast_fi_scaled if abs(x - plg_vapi_ast_fi_mean) > 2.0 * plg_vapi_ast_fi_std)
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "count": plg_vapi_ast_fi_n,
            "mean": round(plg_vapi_ast_fi_mean, 4),
            "std_dev": round(plg_vapi_ast_fi_std, 4),
            "outliers": plg_vapi_ast_fi_outliers,
        }

    def filter_ast_fingerprint_above_vapi(self, min_kgram_overlap: float = 25.5) -> List[PlagiarismValidationPipelineAstFingerprintRecord]:
        """Return AstFingerprint records in validation_pipeline where kgram_overlap_vapi >= threshold."""
        return [r for r in self._plg_vapi_ast_fi_registry.values() if r.kgram_overlap_vapi >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_vapi(self) -> str:
        """Serialize AstFingerprint validation_pipeline registry state as JSON snapshot."""
        plg_vapi_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_vapi_stage,
                "kgram_overlap": r.kgram_overlap_vapi,
                "score": r.compute_ast_fingerprint_score_vapi(),
            }
            for r in self._plg_vapi_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "validation_pipeline", "entity": "AstFingerprint", "rows": plg_vapi_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismValidationPipelineNgramWindowRecord:
    """Business Invariant Validator record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_vapi_stage: str = "FLAGGED"
    ast_distance_vapi: float = 9.5
    plg_vapi_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "vapi", "ngram_window"])
    plg_vapi_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_vapi(self, weight: float = 1.64) -> float:
        """Evaluate vapi weighted ast_distance score for NgramWindow."""
        plg_vapi_ngram__raw = (self.ast_distance_vapi * weight) + 1.5
        plg_vapi_ngram__clamped = max(8.0, min(93.0, plg_vapi_ngram__raw))
        return round(plg_vapi_ngram__clamped, 4)

    def validate_ngram_window_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow validation_pipeline invariants and ast_distance bounds [8.0, 93.0]."""
        plg_vapi_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_vapi_ngram__issues.append("PLG-vapi-03: missing ngram_window_id")
        if self.ast_distance_vapi < 8.0 or self.ast_distance_vapi > 93.0:
            plg_vapi_ngram__issues.append(f"PLG-vapi-03: ast_distance={self.ast_distance_vapi} outside [8.0, 93.0]")
        if self.plagiarism_vapi_stage not in PLG_VALIDATION_PIPELINE_STATES:
            plg_vapi_ngram__issues.append(f"PLG-vapi-03: invalid stage {self.plagiarism_vapi_stage}")
        return len(plg_vapi_ngram__issues) == 0, plg_vapi_ngram__issues


class PlagiarismValidationPipelineNgramWindowProcessor:
    """Business Invariant Validator processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 93
    PLG_NGRAM_WINDOW_FACTOR = 1.64

    def __init__(self):
        self._plg_vapi_ngram__registry: Dict[str, PlagiarismValidationPipelineNgramWindowRecord] = {}
        self._plg_vapi_ngram__audit: List[str] = []

    def upsert_ngram_window_vapi(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismValidationPipelineNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in validation_pipeline."""
        plg_vapi_ngram__rec = PlagiarismValidationPipelineNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_vapi_stage=stage,
            ast_distance_vapi=float(value),
        )
        self._plg_vapi_ngram__registry[rec_id] = plg_vapi_ngram__rec
        self._plg_vapi_ngram__audit.append(f"PLG:vapi:NgramWindow:{rec_id}={value:.2f}")
        return plg_vapi_ngram__rec

    def smooth_ngram_window_series(self, plg_vapi_ngram__series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over NgramWindow ast_distance time series."""
        if not plg_vapi_ngram__series:
            return {"entity": "NgramWindow", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        plg_vapi_ngram__ema = plg_vapi_ngram__series[0] * self.PLG_NGRAM_WINDOW_FACTOR
        plg_vapi_ngram__prev = plg_vapi_ngram__ema
        for plg_vapi_ngram__pt in plg_vapi_ngram__series[1:]:
            plg_vapi_ngram__prev = plg_vapi_ngram__ema
            plg_vapi_ngram__adj = (plg_vapi_ngram__pt * self.PLG_NGRAM_WINDOW_FACTOR) + 1.5
            plg_vapi_ngram__ema = (alpha * plg_vapi_ngram__adj) + ((1.0 - alpha) * plg_vapi_ngram__ema)
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "ema": round(plg_vapi_ngram__ema, 4),
            "slope": round(plg_vapi_ngram__ema - plg_vapi_ngram__prev, 4),
        }

    def filter_ngram_window_above_vapi(self, min_ast_distance: float = 15.0) -> List[PlagiarismValidationPipelineNgramWindowRecord]:
        """Return NgramWindow records in validation_pipeline where ast_distance_vapi >= threshold."""
        return [r for r in self._plg_vapi_ngram__registry.values() if r.ast_distance_vapi >= min_ast_distance]

    def export_ngram_window_snapshot_vapi(self) -> str:
        """Serialize NgramWindow validation_pipeline registry state as JSON snapshot."""
        plg_vapi_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_vapi_stage,
                "ast_distance": r.ast_distance_vapi,
                "score": r.compute_ngram_window_score_vapi(),
            }
            for r in self._plg_vapi_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "validation_pipeline", "entity": "NgramWindow", "rows": plg_vapi_ngram__rows}, indent=2)

@dataclass
class PlagiarismValidationPipelineSimilarityPairRecord:
    """Business Invariant Validator record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_vapi_stage: str = "CLEARED"
    match_tokens_vapi: float = 20.8
    plg_vapi_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "vapi", "similarity_pair"])
    plg_vapi_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_vapi(self, weight: float = 1.81) -> float:
        """Evaluate vapi weighted match_tokens score for SimilarityPair."""
        plg_vapi_simila_raw = (self.match_tokens_vapi * weight) + 1.8
        plg_vapi_simila_clamped = max(19.0, min(122.0, plg_vapi_simila_raw))
        return round(plg_vapi_simila_clamped, 4)

    def validate_similarity_pair_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair validation_pipeline invariants and match_tokens bounds [19.0, 122.0]."""
        plg_vapi_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_vapi_simila_issues.append("PLG-vapi-04: missing similarity_pair_id")
        if self.match_tokens_vapi < 19.0 or self.match_tokens_vapi > 122.0:
            plg_vapi_simila_issues.append(f"PLG-vapi-04: match_tokens={self.match_tokens_vapi} outside [19.0, 122.0]")
        if self.plagiarism_vapi_stage not in PLG_VALIDATION_PIPELINE_STATES:
            plg_vapi_simila_issues.append(f"PLG-vapi-04: invalid stage {self.plagiarism_vapi_stage}")
        return len(plg_vapi_simila_issues) == 0, plg_vapi_simila_issues


class PlagiarismValidationPipelineSimilarityPairProcessor:
    """Business Invariant Validator processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 122
    PLG_SIMILARITY_PAIR_FACTOR = 1.81

    def __init__(self):
        self._plg_vapi_simila_registry: Dict[str, PlagiarismValidationPipelineSimilarityPairRecord] = {}
        self._plg_vapi_simila_audit: List[str] = []

    def upsert_similarity_pair_vapi(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismValidationPipelineSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in validation_pipeline."""
        plg_vapi_simila_rec = PlagiarismValidationPipelineSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_vapi_stage=stage,
            match_tokens_vapi=float(value),
        )
        self._plg_vapi_simila_registry[rec_id] = plg_vapi_simila_rec
        self._plg_vapi_simila_audit.append(f"PLG:vapi:SimilarityPair:{rec_id}={value:.2f}")
        return plg_vapi_simila_rec

    def quantiles_similarity_pair_band(self, plg_vapi_simila_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SimilarityPair match_tokens."""
        if not plg_vapi_simila_values:
            return {"entity": "SimilarityPair", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_vapi_simila_sorted = sorted(round(v * self.PLG_SIMILARITY_PAIR_FACTOR + 1.8, 4) for v in plg_vapi_simila_values)
        plg_vapi_simila_k = len(plg_vapi_simila_sorted) - 1
        plg_vapi_simila_p25 = plg_vapi_simila_sorted[int(0.25 * plg_vapi_simila_k)]
        plg_vapi_simila_p50 = plg_vapi_simila_sorted[int(0.50 * plg_vapi_simila_k)]
        plg_vapi_simila_p90 = plg_vapi_simila_sorted[int(0.90 * plg_vapi_simila_k)]
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "p25": plg_vapi_simila_p25,
            "p50": plg_vapi_simila_p50,
            "p90": plg_vapi_simila_p90,
        }

    def filter_similarity_pair_above_vapi(self, min_match_tokens: float = 29.5) -> List[PlagiarismValidationPipelineSimilarityPairRecord]:
        """Return SimilarityPair records in validation_pipeline where match_tokens_vapi >= threshold."""
        return [r for r in self._plg_vapi_simila_registry.values() if r.match_tokens_vapi >= min_match_tokens]

    def export_similarity_pair_snapshot_vapi(self) -> str:
        """Serialize SimilarityPair validation_pipeline registry state as JSON snapshot."""
        plg_vapi_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_vapi_stage,
                "match_tokens": r.match_tokens_vapi,
                "score": r.compute_similarity_pair_score_vapi(),
            }
            for r in self._plg_vapi_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "validation_pipeline", "entity": "SimilarityPair", "rows": plg_vapi_simila_rows}, indent=2)

@dataclass
class PlagiarismValidationPipelineExclusionMaskRecord:
    """Business Invariant Validator record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_vapi_stage: str = "SCANNED"
    jaccard_sim_vapi: float = 7.1
    plg_vapi_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "vapi", "exclusion_mask"])
    plg_vapi_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_vapi(self, weight: float = 1.13) -> float:
        """Evaluate vapi weighted jaccard_sim score for ExclusionMask."""
        plg_vapi_exclus_raw = (self.jaccard_sim_vapi * weight) + 2.1
        plg_vapi_exclus_clamped = max(5.0, min(151.0, plg_vapi_exclus_raw))
        return round(plg_vapi_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask validation_pipeline invariants and jaccard_sim bounds [5.0, 151.0]."""
        plg_vapi_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_vapi_exclus_issues.append("PLG-vapi-05: missing exclusion_mask_id")
        if self.jaccard_sim_vapi < 5.0 or self.jaccard_sim_vapi > 151.0:
            plg_vapi_exclus_issues.append(f"PLG-vapi-05: jaccard_sim={self.jaccard_sim_vapi} outside [5.0, 151.0]")
        if self.plagiarism_vapi_stage not in PLG_VALIDATION_PIPELINE_STATES:
            plg_vapi_exclus_issues.append(f"PLG-vapi-05: invalid stage {self.plagiarism_vapi_stage}")
        return len(plg_vapi_exclus_issues) == 0, plg_vapi_exclus_issues


class PlagiarismValidationPipelineExclusionMaskProcessor:
    """Business Invariant Validator processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 151
    PLG_EXCLUSION_MASK_FACTOR = 1.13

    def __init__(self):
        self._plg_vapi_exclus_registry: Dict[str, PlagiarismValidationPipelineExclusionMaskRecord] = {}
        self._plg_vapi_exclus_audit: List[str] = []

    def upsert_exclusion_mask_vapi(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismValidationPipelineExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in validation_pipeline."""
        plg_vapi_exclus_rec = PlagiarismValidationPipelineExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_vapi_stage=stage,
            jaccard_sim_vapi=float(value),
        )
        self._plg_vapi_exclus_registry[rec_id] = plg_vapi_exclus_rec
        self._plg_vapi_exclus_audit.append(f"PLG:vapi:ExclusionMask:{rec_id}={value:.2f}")
        return plg_vapi_exclus_rec

    def audit_exclusion_mask_drift(self, plg_vapi_exclus_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExclusionMask threshold drift and integrity digest."""
        plg_vapi_exclus_breaches = [x for x in plg_vapi_exclus_obs if x < 5.0 or x > 151.0]
        plg_vapi_exclus_digest_src = f"PLG:vapi:ExclusionMask:{len(plg_vapi_exclus_obs)}:{len(plg_vapi_exclus_breaches)}"
        plg_vapi_exclus_digest = hashlib.sha256(plg_vapi_exclus_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_vapi_exclus_ratio = round(len(plg_vapi_exclus_breaches) / float(len(plg_vapi_exclus_obs)), 4) if plg_vapi_exclus_obs else 0.0
        return {
            "entity": "ExclusionMask",
            "total": len(plg_vapi_exclus_obs),
            "breaches": len(plg_vapi_exclus_breaches),
            "breach_ratio": plg_vapi_exclus_ratio,
            "digest": plg_vapi_exclus_digest,
        }

    def filter_exclusion_mask_above_vapi(self, min_jaccard_sim: float = 19.0) -> List[PlagiarismValidationPipelineExclusionMaskRecord]:
        """Return ExclusionMask records in validation_pipeline where jaccard_sim_vapi >= threshold."""
        return [r for r in self._plg_vapi_exclus_registry.values() if r.jaccard_sim_vapi >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_vapi(self) -> str:
        """Serialize ExclusionMask validation_pipeline registry state as JSON snapshot."""
        plg_vapi_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_vapi_stage,
                "jaccard_sim": r.jaccard_sim_vapi,
                "score": r.compute_exclusion_mask_score_vapi(),
            }
            for r in self._plg_vapi_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "validation_pipeline", "entity": "ExclusionMask", "rows": plg_vapi_exclus_rows}, indent=2)

@dataclass
class PlagiarismValidationPipelineCaseReportRecord:
    """Business Invariant Validator record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_vapi_stage: str = "COMPARED"
    kgram_overlap_vapi: float = 18.4
    plg_vapi_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "vapi", "case_report"])
    plg_vapi_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_vapi(self, weight: float = 1.3) -> float:
        """Evaluate vapi weighted kgram_overlap score for CaseReport."""
        plg_vapi_case_r_raw = (self.kgram_overlap_vapi * weight) + 2.4
        plg_vapi_case_r_clamped = max(16.0, min(180.0, plg_vapi_case_r_raw))
        return round(plg_vapi_case_r_clamped, 4)

    def validate_case_report_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport validation_pipeline invariants and kgram_overlap bounds [16.0, 180.0]."""
        plg_vapi_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_vapi_case_r_issues.append("PLG-vapi-06: missing case_report_id")
        if self.kgram_overlap_vapi < 16.0 or self.kgram_overlap_vapi > 180.0:
            plg_vapi_case_r_issues.append(f"PLG-vapi-06: kgram_overlap={self.kgram_overlap_vapi} outside [16.0, 180.0]")
        if self.plagiarism_vapi_stage not in PLG_VALIDATION_PIPELINE_STATES:
            plg_vapi_case_r_issues.append(f"PLG-vapi-06: invalid stage {self.plagiarism_vapi_stage}")
        return len(plg_vapi_case_r_issues) == 0, plg_vapi_case_r_issues


class PlagiarismValidationPipelineCaseReportProcessor:
    """Business Invariant Validator processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 180
    PLG_CASE_REPORT_FACTOR = 1.3

    def __init__(self):
        self._plg_vapi_case_r_registry: Dict[str, PlagiarismValidationPipelineCaseReportRecord] = {}
        self._plg_vapi_case_r_audit: List[str] = []

    def upsert_case_report_vapi(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismValidationPipelineCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in validation_pipeline."""
        plg_vapi_case_r_rec = PlagiarismValidationPipelineCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_vapi_stage=stage,
            kgram_overlap_vapi=float(value),
        )
        self._plg_vapi_case_r_registry[rec_id] = plg_vapi_case_r_rec
        self._plg_vapi_case_r_audit.append(f"PLG:vapi:CaseReport:{rec_id}={value:.2f}")
        return plg_vapi_case_r_rec

    def entropy_case_report_buckets(self, plg_vapi_case_r_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CaseReport."""
        if not plg_vapi_case_r_points:
            return {"entity": "CaseReport", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        plg_vapi_case_r_lo, plg_vapi_case_r_hi = min(plg_vapi_case_r_points), max(plg_vapi_case_r_points)
        plg_vapi_case_r_span = (plg_vapi_case_r_hi - plg_vapi_case_r_lo) or 1.0
        plg_vapi_case_r_hist = [0] * bins
        for plg_vapi_case_r_p in plg_vapi_case_r_points:
            plg_vapi_case_r_bi = min(bins - 1, int(((plg_vapi_case_r_p - plg_vapi_case_r_lo) / plg_vapi_case_r_span) * bins))
            plg_vapi_case_r_hist[plg_vapi_case_r_bi] += 1
        plg_vapi_case_r_tot = float(len(plg_vapi_case_r_points))
        plg_vapi_case_r_ent = -sum((c / plg_vapi_case_r_tot) * math.log2(c / plg_vapi_case_r_tot) for c in plg_vapi_case_r_hist if c > 0)
        return {
            "entity": "CaseReport",
            "bins": plg_vapi_case_r_hist,
            "entropy": round(plg_vapi_case_r_ent, 4),
        }

    def filter_case_report_above_vapi(self, min_kgram_overlap: float = 33.5) -> List[PlagiarismValidationPipelineCaseReportRecord]:
        """Return CaseReport records in validation_pipeline where kgram_overlap_vapi >= threshold."""
        return [r for r in self._plg_vapi_case_r_registry.values() if r.kgram_overlap_vapi >= min_kgram_overlap]

    def export_case_report_snapshot_vapi(self) -> str:
        """Serialize CaseReport validation_pipeline registry state as JSON snapshot."""
        plg_vapi_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_vapi_stage,
                "kgram_overlap": r.kgram_overlap_vapi,
                "score": r.compute_case_report_score_vapi(),
            }
            for r in self._plg_vapi_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "validation_pipeline", "entity": "CaseReport", "rows": plg_vapi_case_r_rows}, indent=2)
