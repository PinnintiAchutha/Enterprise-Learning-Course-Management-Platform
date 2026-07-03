"""Enterprise LMS Plagiarism: ETL Data Transformer.

Domain Code: PLG | Module: plagiarism.data_transformer
Implements field normalization, enrichment mapping, and schema projection for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_DATA_TRANSFORMER_VERSION = "2.6.2"
PLG_DATA_TRANSFORMER_SEED = 292
PLG_DATA_TRANSFORMER_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_DATA_TRANSFORMER_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismDataTransformerDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.67
    kgram_overlap: float = 2.1
    ast_distance: float = 32.0
    match_tokens: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_data_transformer_292"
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

class PlagiarismDataTransformerService:
    """Specialized ETL Data Transformer controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 392):
        self.capacity = capacity
        self._plagiarism_data_transformer_items: Dict[str, PlagiarismDataTransformerDescriptor] = {}
        self._plagiarism_data_transformer_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismDataTransformerDescriptor) -> PlagiarismDataTransformerDescriptor:
        """Register WinnowHash descriptor inside Plagiarism data_transformer."""
        uid = item.plagiarism_uid
        self._plagiarism_data_transformer_items[uid] = item
        self._plagiarism_data_transformer_events.append(f"PLG:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_data_transformer_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "data_transformer", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "data_transformer",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismDataTransformerWinnowHashRecord:
    """ETL Data Transformer record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_datr_stage: str = "SCANNED"
    jaccard_sim_datr: float = 21.0
    plg_datr_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "datr", "winnow_hash"])
    plg_datr_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_datr(self, weight: float = 1.37) -> float:
        """Evaluate datr weighted jaccard_sim score for WinnowHash."""
        plg_datr_winnow_raw = (self.jaccard_sim_datr * weight) + 3.0
        plg_datr_winnow_clamped = max(18.0, min(192.0, plg_datr_winnow_raw))
        return round(plg_datr_winnow_clamped, 4)

    def validate_winnow_hash_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash data_transformer invariants and jaccard_sim bounds [18.0, 192.0]."""
        plg_datr_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_datr_winnow_issues.append("PLG-datr-01: missing winnow_hash_id")
        if self.jaccard_sim_datr < 18.0 or self.jaccard_sim_datr > 192.0:
            plg_datr_winnow_issues.append(f"PLG-datr-01: jaccard_sim={self.jaccard_sim_datr} outside [18.0, 192.0]")
        if self.plagiarism_datr_stage not in PLG_DATA_TRANSFORMER_STATES:
            plg_datr_winnow_issues.append(f"PLG-datr-01: invalid stage {self.plagiarism_datr_stage}")
        return len(plg_datr_winnow_issues) == 0, plg_datr_winnow_issues


class PlagiarismDataTransformerWinnowHashProcessor:
    """ETL Data Transformer processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 192
    PLG_WINNOW_HASH_FACTOR = 1.37

    def __init__(self):
        self._plg_datr_winnow_registry: Dict[str, PlagiarismDataTransformerWinnowHashRecord] = {}
        self._plg_datr_winnow_audit: List[str] = []

    def upsert_winnow_hash_datr(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismDataTransformerWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in data_transformer."""
        plg_datr_winnow_rec = PlagiarismDataTransformerWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_datr_stage=stage,
            jaccard_sim_datr=float(value),
        )
        self._plg_datr_winnow_registry[rec_id] = plg_datr_winnow_rec
        self._plg_datr_winnow_audit.append(f"PLG:datr:WinnowHash:{rec_id}={value:.2f}")
        return plg_datr_winnow_rec

    def evaluate_winnow_hash_cohort(self, plg_datr_winnow_samples: List[float]) -> Dict[str, Any]:
        """Compute WinnowHash cohort dispersion and z-score outlier count."""
        if not plg_datr_winnow_samples:
            return {"entity": "WinnowHash", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        plg_datr_winnow_scaled = [round((v * self.PLG_WINNOW_HASH_FACTOR) + 3.0, 4) for v in plg_datr_winnow_samples]
        plg_datr_winnow_n = len(plg_datr_winnow_scaled)
        plg_datr_winnow_mean = sum(plg_datr_winnow_scaled) / float(plg_datr_winnow_n)
        plg_datr_winnow_var = sum((x - plg_datr_winnow_mean) ** 2 for x in plg_datr_winnow_scaled) / float(plg_datr_winnow_n)
        plg_datr_winnow_std = math.sqrt(plg_datr_winnow_var) or 1e-6
        plg_datr_winnow_outliers = sum(1 for x in plg_datr_winnow_scaled if abs(x - plg_datr_winnow_mean) > 2.0 * plg_datr_winnow_std)
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "count": plg_datr_winnow_n,
            "mean": round(plg_datr_winnow_mean, 4),
            "std_dev": round(plg_datr_winnow_std, 4),
            "outliers": plg_datr_winnow_outliers,
        }

    def filter_winnow_hash_above_datr(self, min_jaccard_sim: float = 18.0) -> List[PlagiarismDataTransformerWinnowHashRecord]:
        """Return WinnowHash records in data_transformer where jaccard_sim_datr >= threshold."""
        return [r for r in self._plg_datr_winnow_registry.values() if r.jaccard_sim_datr >= min_jaccard_sim]

    def export_winnow_hash_snapshot_datr(self) -> str:
        """Serialize WinnowHash data_transformer registry state as JSON snapshot."""
        plg_datr_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_datr_stage,
                "jaccard_sim": r.jaccard_sim_datr,
                "score": r.compute_winnow_hash_score_datr(),
            }
            for r in self._plg_datr_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "data_transformer", "entity": "WinnowHash", "rows": plg_datr_winnow_rows}, indent=2)

@dataclass
class PlagiarismDataTransformerAstFingerprintRecord:
    """ETL Data Transformer record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_datr_stage: str = "COMPARED"
    kgram_overlap_datr: float = 8.0
    plg_datr_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "datr", "ast_fingerprint"])
    plg_datr_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_datr(self, weight: float = 1.54) -> float:
        """Evaluate datr weighted kgram_overlap score for AstFingerprint."""
        plg_datr_ast_fi_raw = (self.kgram_overlap_datr * weight) + 4.0
        plg_datr_ast_fi_clamped = max(4.0, min(71.0, plg_datr_ast_fi_raw))
        return round(plg_datr_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint data_transformer invariants and kgram_overlap bounds [4.0, 71.0]."""
        plg_datr_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_datr_ast_fi_issues.append("PLG-datr-02: missing ast_fingerprint_id")
        if self.kgram_overlap_datr < 4.0 or self.kgram_overlap_datr > 71.0:
            plg_datr_ast_fi_issues.append(f"PLG-datr-02: kgram_overlap={self.kgram_overlap_datr} outside [4.0, 71.0]")
        if self.plagiarism_datr_stage not in PLG_DATA_TRANSFORMER_STATES:
            plg_datr_ast_fi_issues.append(f"PLG-datr-02: invalid stage {self.plagiarism_datr_stage}")
        return len(plg_datr_ast_fi_issues) == 0, plg_datr_ast_fi_issues


class PlagiarismDataTransformerAstFingerprintProcessor:
    """ETL Data Transformer processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 71
    PLG_AST_FINGERPRINT_FACTOR = 1.54

    def __init__(self):
        self._plg_datr_ast_fi_registry: Dict[str, PlagiarismDataTransformerAstFingerprintRecord] = {}
        self._plg_datr_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_datr(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismDataTransformerAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in data_transformer."""
        plg_datr_ast_fi_rec = PlagiarismDataTransformerAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_datr_stage=stage,
            kgram_overlap_datr=float(value),
        )
        self._plg_datr_ast_fi_registry[rec_id] = plg_datr_ast_fi_rec
        self._plg_datr_ast_fi_audit.append(f"PLG:datr:AstFingerprint:{rec_id}={value:.2f}")
        return plg_datr_ast_fi_rec

    def smooth_ast_fingerprint_series(self, plg_datr_ast_fi_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over AstFingerprint kgram_overlap time series."""
        if not plg_datr_ast_fi_series:
            return {"entity": "AstFingerprint", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        plg_datr_ast_fi_ema = plg_datr_ast_fi_series[0] * self.PLG_AST_FINGERPRINT_FACTOR
        plg_datr_ast_fi_prev = plg_datr_ast_fi_ema
        for plg_datr_ast_fi_pt in plg_datr_ast_fi_series[1:]:
            plg_datr_ast_fi_prev = plg_datr_ast_fi_ema
            plg_datr_ast_fi_adj = (plg_datr_ast_fi_pt * self.PLG_AST_FINGERPRINT_FACTOR) + 4.0
            plg_datr_ast_fi_ema = (alpha * plg_datr_ast_fi_adj) + ((1.0 - alpha) * plg_datr_ast_fi_ema)
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "ema": round(plg_datr_ast_fi_ema, 4),
            "slope": round(plg_datr_ast_fi_ema - plg_datr_ast_fi_prev, 4),
        }

    def filter_ast_fingerprint_above_datr(self, min_kgram_overlap: float = 7.5) -> List[PlagiarismDataTransformerAstFingerprintRecord]:
        """Return AstFingerprint records in data_transformer where kgram_overlap_datr >= threshold."""
        return [r for r in self._plg_datr_ast_fi_registry.values() if r.kgram_overlap_datr >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_datr(self) -> str:
        """Serialize AstFingerprint data_transformer registry state as JSON snapshot."""
        plg_datr_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_datr_stage,
                "kgram_overlap": r.kgram_overlap_datr,
                "score": r.compute_ast_fingerprint_score_datr(),
            }
            for r in self._plg_datr_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "data_transformer", "entity": "AstFingerprint", "rows": plg_datr_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismDataTransformerNgramWindowRecord:
    """ETL Data Transformer record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_datr_stage: str = "FLAGGED"
    ast_distance_datr: float = 15.3
    plg_datr_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "datr", "ngram_window"])
    plg_datr_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_datr(self, weight: float = 1.71) -> float:
        """Evaluate datr weighted ast_distance score for NgramWindow."""
        plg_datr_ngram__raw = (self.ast_distance_datr * weight) + 0.3
        plg_datr_ngram__clamped = max(15.0, min(100.0, plg_datr_ngram__raw))
        return round(plg_datr_ngram__clamped, 4)

    def validate_ngram_window_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow data_transformer invariants and ast_distance bounds [15.0, 100.0]."""
        plg_datr_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_datr_ngram__issues.append("PLG-datr-03: missing ngram_window_id")
        if self.ast_distance_datr < 15.0 or self.ast_distance_datr > 100.0:
            plg_datr_ngram__issues.append(f"PLG-datr-03: ast_distance={self.ast_distance_datr} outside [15.0, 100.0]")
        if self.plagiarism_datr_stage not in PLG_DATA_TRANSFORMER_STATES:
            plg_datr_ngram__issues.append(f"PLG-datr-03: invalid stage {self.plagiarism_datr_stage}")
        return len(plg_datr_ngram__issues) == 0, plg_datr_ngram__issues


class PlagiarismDataTransformerNgramWindowProcessor:
    """ETL Data Transformer processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 100
    PLG_NGRAM_WINDOW_FACTOR = 1.71

    def __init__(self):
        self._plg_datr_ngram__registry: Dict[str, PlagiarismDataTransformerNgramWindowRecord] = {}
        self._plg_datr_ngram__audit: List[str] = []

    def upsert_ngram_window_datr(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismDataTransformerNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in data_transformer."""
        plg_datr_ngram__rec = PlagiarismDataTransformerNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_datr_stage=stage,
            ast_distance_datr=float(value),
        )
        self._plg_datr_ngram__registry[rec_id] = plg_datr_ngram__rec
        self._plg_datr_ngram__audit.append(f"PLG:datr:NgramWindow:{rec_id}={value:.2f}")
        return plg_datr_ngram__rec

    def quantiles_ngram_window_band(self, plg_datr_ngram__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for NgramWindow ast_distance."""
        if not plg_datr_ngram__values:
            return {"entity": "NgramWindow", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_datr_ngram__sorted = sorted(round(v * self.PLG_NGRAM_WINDOW_FACTOR + 0.3, 4) for v in plg_datr_ngram__values)
        plg_datr_ngram__k = len(plg_datr_ngram__sorted) - 1
        plg_datr_ngram__p25 = plg_datr_ngram__sorted[int(0.25 * plg_datr_ngram__k)]
        plg_datr_ngram__p50 = plg_datr_ngram__sorted[int(0.50 * plg_datr_ngram__k)]
        plg_datr_ngram__p90 = plg_datr_ngram__sorted[int(0.90 * plg_datr_ngram__k)]
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "p25": plg_datr_ngram__p25,
            "p50": plg_datr_ngram__p50,
            "p90": plg_datr_ngram__p90,
        }

    def filter_ngram_window_above_datr(self, min_ast_distance: float = 22.0) -> List[PlagiarismDataTransformerNgramWindowRecord]:
        """Return NgramWindow records in data_transformer where ast_distance_datr >= threshold."""
        return [r for r in self._plg_datr_ngram__registry.values() if r.ast_distance_datr >= min_ast_distance]

    def export_ngram_window_snapshot_datr(self) -> str:
        """Serialize NgramWindow data_transformer registry state as JSON snapshot."""
        plg_datr_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_datr_stage,
                "ast_distance": r.ast_distance_datr,
                "score": r.compute_ngram_window_score_datr(),
            }
            for r in self._plg_datr_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "data_transformer", "entity": "NgramWindow", "rows": plg_datr_ngram__rows}, indent=2)

@dataclass
class PlagiarismDataTransformerSimilarityPairRecord:
    """ETL Data Transformer record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_datr_stage: str = "CLEARED"
    match_tokens_datr: float = 2.3
    plg_datr_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "datr", "similarity_pair"])
    plg_datr_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_datr(self, weight: float = 1.03) -> float:
        """Evaluate datr weighted match_tokens score for SimilarityPair."""
        plg_datr_simila_raw = (self.match_tokens_datr * weight) + 1.3
        plg_datr_simila_clamped = max(1.0, min(129.0, plg_datr_simila_raw))
        return round(plg_datr_simila_clamped, 4)

    def validate_similarity_pair_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair data_transformer invariants and match_tokens bounds [1.0, 129.0]."""
        plg_datr_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_datr_simila_issues.append("PLG-datr-04: missing similarity_pair_id")
        if self.match_tokens_datr < 1.0 or self.match_tokens_datr > 129.0:
            plg_datr_simila_issues.append(f"PLG-datr-04: match_tokens={self.match_tokens_datr} outside [1.0, 129.0]")
        if self.plagiarism_datr_stage not in PLG_DATA_TRANSFORMER_STATES:
            plg_datr_simila_issues.append(f"PLG-datr-04: invalid stage {self.plagiarism_datr_stage}")
        return len(plg_datr_simila_issues) == 0, plg_datr_simila_issues


class PlagiarismDataTransformerSimilarityPairProcessor:
    """ETL Data Transformer processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 129
    PLG_SIMILARITY_PAIR_FACTOR = 1.03

    def __init__(self):
        self._plg_datr_simila_registry: Dict[str, PlagiarismDataTransformerSimilarityPairRecord] = {}
        self._plg_datr_simila_audit: List[str] = []

    def upsert_similarity_pair_datr(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismDataTransformerSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in data_transformer."""
        plg_datr_simila_rec = PlagiarismDataTransformerSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_datr_stage=stage,
            match_tokens_datr=float(value),
        )
        self._plg_datr_simila_registry[rec_id] = plg_datr_simila_rec
        self._plg_datr_simila_audit.append(f"PLG:datr:SimilarityPair:{rec_id}={value:.2f}")
        return plg_datr_simila_rec

    def audit_similarity_pair_drift(self, plg_datr_simila_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SimilarityPair threshold drift and integrity digest."""
        plg_datr_simila_breaches = [x for x in plg_datr_simila_obs if x < 1.0 or x > 129.0]
        plg_datr_simila_digest_src = f"PLG:datr:SimilarityPair:{len(plg_datr_simila_obs)}:{len(plg_datr_simila_breaches)}"
        plg_datr_simila_digest = hashlib.sha256(plg_datr_simila_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_datr_simila_ratio = round(len(plg_datr_simila_breaches) / float(len(plg_datr_simila_obs)), 4) if plg_datr_simila_obs else 0.0
        return {
            "entity": "SimilarityPair",
            "total": len(plg_datr_simila_obs),
            "breaches": len(plg_datr_simila_breaches),
            "breach_ratio": plg_datr_simila_ratio,
            "digest": plg_datr_simila_digest,
        }

    def filter_similarity_pair_above_datr(self, min_match_tokens: float = 11.5) -> List[PlagiarismDataTransformerSimilarityPairRecord]:
        """Return SimilarityPair records in data_transformer where match_tokens_datr >= threshold."""
        return [r for r in self._plg_datr_simila_registry.values() if r.match_tokens_datr >= min_match_tokens]

    def export_similarity_pair_snapshot_datr(self) -> str:
        """Serialize SimilarityPair data_transformer registry state as JSON snapshot."""
        plg_datr_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_datr_stage,
                "match_tokens": r.match_tokens_datr,
                "score": r.compute_similarity_pair_score_datr(),
            }
            for r in self._plg_datr_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "data_transformer", "entity": "SimilarityPair", "rows": plg_datr_simila_rows}, indent=2)

@dataclass
class PlagiarismDataTransformerExclusionMaskRecord:
    """ETL Data Transformer record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_datr_stage: str = "SCANNED"
    jaccard_sim_datr: float = 14.3
    plg_datr_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "datr", "exclusion_mask"])
    plg_datr_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_datr(self, weight: float = 1.2) -> float:
        """Evaluate datr weighted jaccard_sim score for ExclusionMask."""
        plg_datr_exclus_raw = (self.jaccard_sim_datr * weight) + 2.3
        plg_datr_exclus_clamped = max(12.0, min(158.0, plg_datr_exclus_raw))
        return round(plg_datr_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask data_transformer invariants and jaccard_sim bounds [12.0, 158.0]."""
        plg_datr_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_datr_exclus_issues.append("PLG-datr-05: missing exclusion_mask_id")
        if self.jaccard_sim_datr < 12.0 or self.jaccard_sim_datr > 158.0:
            plg_datr_exclus_issues.append(f"PLG-datr-05: jaccard_sim={self.jaccard_sim_datr} outside [12.0, 158.0]")
        if self.plagiarism_datr_stage not in PLG_DATA_TRANSFORMER_STATES:
            plg_datr_exclus_issues.append(f"PLG-datr-05: invalid stage {self.plagiarism_datr_stage}")
        return len(plg_datr_exclus_issues) == 0, plg_datr_exclus_issues


class PlagiarismDataTransformerExclusionMaskProcessor:
    """ETL Data Transformer processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 158
    PLG_EXCLUSION_MASK_FACTOR = 1.2

    def __init__(self):
        self._plg_datr_exclus_registry: Dict[str, PlagiarismDataTransformerExclusionMaskRecord] = {}
        self._plg_datr_exclus_audit: List[str] = []

    def upsert_exclusion_mask_datr(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismDataTransformerExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in data_transformer."""
        plg_datr_exclus_rec = PlagiarismDataTransformerExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_datr_stage=stage,
            jaccard_sim_datr=float(value),
        )
        self._plg_datr_exclus_registry[rec_id] = plg_datr_exclus_rec
        self._plg_datr_exclus_audit.append(f"PLG:datr:ExclusionMask:{rec_id}={value:.2f}")
        return plg_datr_exclus_rec

    def entropy_exclusion_mask_buckets(self, plg_datr_exclus_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ExclusionMask."""
        if not plg_datr_exclus_points:
            return {"entity": "ExclusionMask", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        plg_datr_exclus_lo, plg_datr_exclus_hi = min(plg_datr_exclus_points), max(plg_datr_exclus_points)
        plg_datr_exclus_span = (plg_datr_exclus_hi - plg_datr_exclus_lo) or 1.0
        plg_datr_exclus_hist = [0] * bins
        for plg_datr_exclus_p in plg_datr_exclus_points:
            plg_datr_exclus_bi = min(bins - 1, int(((plg_datr_exclus_p - plg_datr_exclus_lo) / plg_datr_exclus_span) * bins))
            plg_datr_exclus_hist[plg_datr_exclus_bi] += 1
        plg_datr_exclus_tot = float(len(plg_datr_exclus_points))
        plg_datr_exclus_ent = -sum((c / plg_datr_exclus_tot) * math.log2(c / plg_datr_exclus_tot) for c in plg_datr_exclus_hist if c > 0)
        return {
            "entity": "ExclusionMask",
            "bins": plg_datr_exclus_hist,
            "entropy": round(plg_datr_exclus_ent, 4),
        }

    def filter_exclusion_mask_above_datr(self, min_jaccard_sim: float = 26.0) -> List[PlagiarismDataTransformerExclusionMaskRecord]:
        """Return ExclusionMask records in data_transformer where jaccard_sim_datr >= threshold."""
        return [r for r in self._plg_datr_exclus_registry.values() if r.jaccard_sim_datr >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_datr(self) -> str:
        """Serialize ExclusionMask data_transformer registry state as JSON snapshot."""
        plg_datr_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_datr_stage,
                "jaccard_sim": r.jaccard_sim_datr,
                "score": r.compute_exclusion_mask_score_datr(),
            }
            for r in self._plg_datr_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "data_transformer", "entity": "ExclusionMask", "rows": plg_datr_exclus_rows}, indent=2)

@dataclass
class PlagiarismDataTransformerCaseReportRecord:
    """ETL Data Transformer record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_datr_stage: str = "COMPARED"
    kgram_overlap_datr: float = 26.3
    plg_datr_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "datr", "case_report"])
    plg_datr_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_datr(self, weight: float = 1.37) -> float:
        """Evaluate datr weighted kgram_overlap score for CaseReport."""
        plg_datr_case_r_raw = (self.kgram_overlap_datr * weight) + 3.3
        plg_datr_case_r_clamped = max(23.0, min(187.0, plg_datr_case_r_raw))
        return round(plg_datr_case_r_clamped, 4)

    def validate_case_report_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport data_transformer invariants and kgram_overlap bounds [23.0, 187.0]."""
        plg_datr_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_datr_case_r_issues.append("PLG-datr-06: missing case_report_id")
        if self.kgram_overlap_datr < 23.0 or self.kgram_overlap_datr > 187.0:
            plg_datr_case_r_issues.append(f"PLG-datr-06: kgram_overlap={self.kgram_overlap_datr} outside [23.0, 187.0]")
        if self.plagiarism_datr_stage not in PLG_DATA_TRANSFORMER_STATES:
            plg_datr_case_r_issues.append(f"PLG-datr-06: invalid stage {self.plagiarism_datr_stage}")
        return len(plg_datr_case_r_issues) == 0, plg_datr_case_r_issues


class PlagiarismDataTransformerCaseReportProcessor:
    """ETL Data Transformer processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 187
    PLG_CASE_REPORT_FACTOR = 1.37

    def __init__(self):
        self._plg_datr_case_r_registry: Dict[str, PlagiarismDataTransformerCaseReportRecord] = {}
        self._plg_datr_case_r_audit: List[str] = []

    def upsert_case_report_datr(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismDataTransformerCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in data_transformer."""
        plg_datr_case_r_rec = PlagiarismDataTransformerCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_datr_stage=stage,
            kgram_overlap_datr=float(value),
        )
        self._plg_datr_case_r_registry[rec_id] = plg_datr_case_r_rec
        self._plg_datr_case_r_audit.append(f"PLG:datr:CaseReport:{rec_id}={value:.2f}")
        return plg_datr_case_r_rec

    def evaluate_case_report_cohort(self, plg_datr_case_r_samples: List[float]) -> Dict[str, Any]:
        """Compute CaseReport cohort dispersion and z-score outlier count."""
        if not plg_datr_case_r_samples:
            return {"entity": "CaseReport", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        plg_datr_case_r_scaled = [round((v * self.PLG_CASE_REPORT_FACTOR) + 3.3, 4) for v in plg_datr_case_r_samples]
        plg_datr_case_r_n = len(plg_datr_case_r_scaled)
        plg_datr_case_r_mean = sum(plg_datr_case_r_scaled) / float(plg_datr_case_r_n)
        plg_datr_case_r_var = sum((x - plg_datr_case_r_mean) ** 2 for x in plg_datr_case_r_scaled) / float(plg_datr_case_r_n)
        plg_datr_case_r_std = math.sqrt(plg_datr_case_r_var) or 1e-6
        plg_datr_case_r_outliers = sum(1 for x in plg_datr_case_r_scaled if abs(x - plg_datr_case_r_mean) > 2.0 * plg_datr_case_r_std)
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "count": plg_datr_case_r_n,
            "mean": round(plg_datr_case_r_mean, 4),
            "std_dev": round(plg_datr_case_r_std, 4),
            "outliers": plg_datr_case_r_outliers,
        }

    def filter_case_report_above_datr(self, min_kgram_overlap: float = 40.5) -> List[PlagiarismDataTransformerCaseReportRecord]:
        """Return CaseReport records in data_transformer where kgram_overlap_datr >= threshold."""
        return [r for r in self._plg_datr_case_r_registry.values() if r.kgram_overlap_datr >= min_kgram_overlap]

    def export_case_report_snapshot_datr(self) -> str:
        """Serialize CaseReport data_transformer registry state as JSON snapshot."""
        plg_datr_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_datr_stage,
                "kgram_overlap": r.kgram_overlap_datr,
                "score": r.compute_case_report_score_datr(),
            }
            for r in self._plg_datr_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "data_transformer", "entity": "CaseReport", "rows": plg_datr_case_r_rows}, indent=2)
