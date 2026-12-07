"""Enterprise LMS Plagiarism: Entity Schema & Type Annotations.

Domain Code: PLG | Module: plagiarism.schema_definitions
Implements dataclass schemas, field constraints, and typed JSON serialization for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_SCHEMA_DEFINITIONS_VERSION = "2.6.7"
PLG_SCHEMA_DEFINITIONS_SEED = 257
PLG_SCHEMA_DEFINITIONS_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_SCHEMA_DEFINITIONS_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismSchemaDefinitionsDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.32
    kgram_overlap: float = 1.85
    ast_distance: float = 87.0
    match_tokens: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "schema_definitions"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_schema_definitions_257"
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

class PlagiarismSchemaDefinitionsService:
    """Specialized Entity Schema & Type Annotations controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 357):
        self.capacity = capacity
        self._plagiarism_schema_definitions_items: Dict[str, PlagiarismSchemaDefinitionsDescriptor] = {}
        self._plagiarism_schema_definitions_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismSchemaDefinitionsDescriptor) -> PlagiarismSchemaDefinitionsDescriptor:
        """Register WinnowHash descriptor inside Plagiarism schema_definitions."""
        uid = item.plagiarism_uid
        self._plagiarism_schema_definitions_items[uid] = item
        self._plagiarism_schema_definitions_events.append(f"PLG:SCHEMA_DEFINITIONS:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_schema_definitions_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "schema_definitions", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "schema_definitions",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismSchemaDefinitionsWinnowHashRecord:
    """Entity Schema & Type Annotations record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_scde_stage: str = "SCANNED"
    jaccard_sim_scde: float = 9.9
    plg_scde_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "scde", "winnow_hash"])
    plg_scde_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_scde(self, weight: float = 1.02) -> float:
        """Evaluate scde weighted jaccard_sim score for WinnowHash."""
        plg_scde_winnow_raw = (self.jaccard_sim_scde * weight) + 1.9
        plg_scde_winnow_clamped = max(8.0, min(157.0, plg_scde_winnow_raw))
        return round(plg_scde_winnow_clamped, 4)

    def validate_winnow_hash_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash schema_definitions invariants and jaccard_sim bounds [8.0, 157.0]."""
        plg_scde_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_scde_winnow_issues.append("PLG-scde-01: missing winnow_hash_id")
        if self.jaccard_sim_scde < 8.0 or self.jaccard_sim_scde > 157.0:
            plg_scde_winnow_issues.append(f"PLG-scde-01: jaccard_sim={self.jaccard_sim_scde} outside [8.0, 157.0]")
        if self.plagiarism_scde_stage not in PLG_SCHEMA_DEFINITIONS_STATES:
            plg_scde_winnow_issues.append(f"PLG-scde-01: invalid stage {self.plagiarism_scde_stage}")
        return len(plg_scde_winnow_issues) == 0, plg_scde_winnow_issues


class PlagiarismSchemaDefinitionsWinnowHashProcessor:
    """Entity Schema & Type Annotations processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 157
    PLG_WINNOW_HASH_FACTOR = 1.02

    def __init__(self):
        self._plg_scde_winnow_registry: Dict[str, PlagiarismSchemaDefinitionsWinnowHashRecord] = {}
        self._plg_scde_winnow_audit: List[str] = []

    def upsert_winnow_hash_scde(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismSchemaDefinitionsWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in schema_definitions."""
        plg_scde_winnow_rec = PlagiarismSchemaDefinitionsWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_scde_stage=stage,
            jaccard_sim_scde=float(value),
        )
        self._plg_scde_winnow_registry[rec_id] = plg_scde_winnow_rec
        self._plg_scde_winnow_audit.append(f"PLG:scde:WinnowHash:{rec_id}={value:.2f}")
        return plg_scde_winnow_rec

    def evaluate_winnow_hash_cohort(self, plg_scde_winnow_samples: List[float]) -> Dict[str, Any]:
        """Compute WinnowHash cohort dispersion and z-score outlier count."""
        if not plg_scde_winnow_samples:
            return {"entity": "WinnowHash", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        plg_scde_winnow_scaled = [round((v * self.PLG_WINNOW_HASH_FACTOR) + 1.9, 4) for v in plg_scde_winnow_samples]
        plg_scde_winnow_n = len(plg_scde_winnow_scaled)
        plg_scde_winnow_mean = sum(plg_scde_winnow_scaled) / float(plg_scde_winnow_n)
        plg_scde_winnow_var = sum((x - plg_scde_winnow_mean) ** 2 for x in plg_scde_winnow_scaled) / float(plg_scde_winnow_n)
        plg_scde_winnow_std = math.sqrt(plg_scde_winnow_var) or 1e-6
        plg_scde_winnow_outliers = sum(1 for x in plg_scde_winnow_scaled if abs(x - plg_scde_winnow_mean) > 2.0 * plg_scde_winnow_std)
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "count": plg_scde_winnow_n,
            "mean": round(plg_scde_winnow_mean, 4),
            "std_dev": round(plg_scde_winnow_std, 4),
            "outliers": plg_scde_winnow_outliers,
        }

    def filter_winnow_hash_above_scde(self, min_jaccard_sim: float = 8.0) -> List[PlagiarismSchemaDefinitionsWinnowHashRecord]:
        """Return WinnowHash records in schema_definitions where jaccard_sim_scde >= threshold."""
        return [r for r in self._plg_scde_winnow_registry.values() if r.jaccard_sim_scde >= min_jaccard_sim]

    def export_winnow_hash_snapshot_scde(self) -> str:
        """Serialize WinnowHash schema_definitions registry state as JSON snapshot."""
        plg_scde_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_scde_stage,
                "jaccard_sim": r.jaccard_sim_scde,
                "score": r.compute_winnow_hash_score_scde(),
            }
            for r in self._plg_scde_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "schema_definitions", "entity": "WinnowHash", "rows": plg_scde_winnow_rows}, indent=2)

@dataclass
class PlagiarismSchemaDefinitionsAstFingerprintRecord:
    """Entity Schema & Type Annotations record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_scde_stage: str = "COMPARED"
    kgram_overlap_scde: float = 23.1
    plg_scde_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "scde", "ast_fingerprint"])
    plg_scde_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_scde(self, weight: float = 1.19) -> float:
        """Evaluate scde weighted kgram_overlap score for AstFingerprint."""
        plg_scde_ast_fi_raw = (self.kgram_overlap_scde * weight) + 4.1
        plg_scde_ast_fi_clamped = max(19.0, min(186.0, plg_scde_ast_fi_raw))
        return round(plg_scde_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint schema_definitions invariants and kgram_overlap bounds [19.0, 186.0]."""
        plg_scde_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_scde_ast_fi_issues.append("PLG-scde-02: missing ast_fingerprint_id")
        if self.kgram_overlap_scde < 19.0 or self.kgram_overlap_scde > 186.0:
            plg_scde_ast_fi_issues.append(f"PLG-scde-02: kgram_overlap={self.kgram_overlap_scde} outside [19.0, 186.0]")
        if self.plagiarism_scde_stage not in PLG_SCHEMA_DEFINITIONS_STATES:
            plg_scde_ast_fi_issues.append(f"PLG-scde-02: invalid stage {self.plagiarism_scde_stage}")
        return len(plg_scde_ast_fi_issues) == 0, plg_scde_ast_fi_issues


class PlagiarismSchemaDefinitionsAstFingerprintProcessor:
    """Entity Schema & Type Annotations processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 186
    PLG_AST_FINGERPRINT_FACTOR = 1.19

    def __init__(self):
        self._plg_scde_ast_fi_registry: Dict[str, PlagiarismSchemaDefinitionsAstFingerprintRecord] = {}
        self._plg_scde_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_scde(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismSchemaDefinitionsAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in schema_definitions."""
        plg_scde_ast_fi_rec = PlagiarismSchemaDefinitionsAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_scde_stage=stage,
            kgram_overlap_scde=float(value),
        )
        self._plg_scde_ast_fi_registry[rec_id] = plg_scde_ast_fi_rec
        self._plg_scde_ast_fi_audit.append(f"PLG:scde:AstFingerprint:{rec_id}={value:.2f}")
        return plg_scde_ast_fi_rec

    def smooth_ast_fingerprint_series(self, plg_scde_ast_fi_series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over AstFingerprint kgram_overlap time series."""
        if not plg_scde_ast_fi_series:
            return {"entity": "AstFingerprint", "mode": "ema_scde", "ema": 0.0, "slope": 0.0}
        plg_scde_ast_fi_ema = plg_scde_ast_fi_series[0] * self.PLG_AST_FINGERPRINT_FACTOR
        plg_scde_ast_fi_prev = plg_scde_ast_fi_ema
        for plg_scde_ast_fi_pt in plg_scde_ast_fi_series[1:]:
            plg_scde_ast_fi_prev = plg_scde_ast_fi_ema
            plg_scde_ast_fi_adj = (plg_scde_ast_fi_pt * self.PLG_AST_FINGERPRINT_FACTOR) + 4.1
            plg_scde_ast_fi_ema = (alpha * plg_scde_ast_fi_adj) + ((1.0 - alpha) * plg_scde_ast_fi_ema)
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "ema": round(plg_scde_ast_fi_ema, 4),
            "slope": round(plg_scde_ast_fi_ema - plg_scde_ast_fi_prev, 4),
        }

    def filter_ast_fingerprint_above_scde(self, min_kgram_overlap: float = 22.5) -> List[PlagiarismSchemaDefinitionsAstFingerprintRecord]:
        """Return AstFingerprint records in schema_definitions where kgram_overlap_scde >= threshold."""
        return [r for r in self._plg_scde_ast_fi_registry.values() if r.kgram_overlap_scde >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_scde(self) -> str:
        """Serialize AstFingerprint schema_definitions registry state as JSON snapshot."""
        plg_scde_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_scde_stage,
                "kgram_overlap": r.kgram_overlap_scde,
                "score": r.compute_ast_fingerprint_score_scde(),
            }
            for r in self._plg_scde_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "schema_definitions", "entity": "AstFingerprint", "rows": plg_scde_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismSchemaDefinitionsNgramWindowRecord:
    """Entity Schema & Type Annotations record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_scde_stage: str = "FLAGGED"
    ast_distance_scde: float = 6.6
    plg_scde_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "scde", "ngram_window"])
    plg_scde_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_scde(self, weight: float = 1.36) -> float:
        """Evaluate scde weighted ast_distance score for NgramWindow."""
        plg_scde_ngram__raw = (self.ast_distance_scde * weight) + 1.6
        plg_scde_ngram__clamped = max(5.0, min(65.0, plg_scde_ngram__raw))
        return round(plg_scde_ngram__clamped, 4)

    def validate_ngram_window_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow schema_definitions invariants and ast_distance bounds [5.0, 65.0]."""
        plg_scde_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_scde_ngram__issues.append("PLG-scde-03: missing ngram_window_id")
        if self.ast_distance_scde < 5.0 or self.ast_distance_scde > 65.0:
            plg_scde_ngram__issues.append(f"PLG-scde-03: ast_distance={self.ast_distance_scde} outside [5.0, 65.0]")
        if self.plagiarism_scde_stage not in PLG_SCHEMA_DEFINITIONS_STATES:
            plg_scde_ngram__issues.append(f"PLG-scde-03: invalid stage {self.plagiarism_scde_stage}")
        return len(plg_scde_ngram__issues) == 0, plg_scde_ngram__issues


class PlagiarismSchemaDefinitionsNgramWindowProcessor:
    """Entity Schema & Type Annotations processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 65
    PLG_NGRAM_WINDOW_FACTOR = 1.36

    def __init__(self):
        self._plg_scde_ngram__registry: Dict[str, PlagiarismSchemaDefinitionsNgramWindowRecord] = {}
        self._plg_scde_ngram__audit: List[str] = []

    def upsert_ngram_window_scde(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismSchemaDefinitionsNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in schema_definitions."""
        plg_scde_ngram__rec = PlagiarismSchemaDefinitionsNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_scde_stage=stage,
            ast_distance_scde=float(value),
        )
        self._plg_scde_ngram__registry[rec_id] = plg_scde_ngram__rec
        self._plg_scde_ngram__audit.append(f"PLG:scde:NgramWindow:{rec_id}={value:.2f}")
        return plg_scde_ngram__rec

    def quantiles_ngram_window_band(self, plg_scde_ngram__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for NgramWindow ast_distance."""
        if not plg_scde_ngram__values:
            return {"entity": "NgramWindow", "mode": "quantile_scde", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_scde_ngram__sorted = sorted(round(v * self.PLG_NGRAM_WINDOW_FACTOR + 1.6, 4) for v in plg_scde_ngram__values)
        plg_scde_ngram__k = len(plg_scde_ngram__sorted) - 1
        plg_scde_ngram__p25 = plg_scde_ngram__sorted[int(0.25 * plg_scde_ngram__k)]
        plg_scde_ngram__p50 = plg_scde_ngram__sorted[int(0.50 * plg_scde_ngram__k)]
        plg_scde_ngram__p90 = plg_scde_ngram__sorted[int(0.90 * plg_scde_ngram__k)]
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "p25": plg_scde_ngram__p25,
            "p50": plg_scde_ngram__p50,
            "p90": plg_scde_ngram__p90,
        }

    def filter_ngram_window_above_scde(self, min_ast_distance: float = 12.0) -> List[PlagiarismSchemaDefinitionsNgramWindowRecord]:
        """Return NgramWindow records in schema_definitions where ast_distance_scde >= threshold."""
        return [r for r in self._plg_scde_ngram__registry.values() if r.ast_distance_scde >= min_ast_distance]

    def export_ngram_window_snapshot_scde(self) -> str:
        """Serialize NgramWindow schema_definitions registry state as JSON snapshot."""
        plg_scde_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_scde_stage,
                "ast_distance": r.ast_distance_scde,
                "score": r.compute_ngram_window_score_scde(),
            }
            for r in self._plg_scde_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "schema_definitions", "entity": "NgramWindow", "rows": plg_scde_ngram__rows}, indent=2)

@dataclass
class PlagiarismSchemaDefinitionsSimilarityPairRecord:
    """Entity Schema & Type Annotations record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_scde_stage: str = "CLEARED"
    match_tokens_scde: float = 19.8
    plg_scde_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "scde", "similarity_pair"])
    plg_scde_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_scde(self, weight: float = 1.53) -> float:
        """Evaluate scde weighted match_tokens score for SimilarityPair."""
        plg_scde_simila_raw = (self.match_tokens_scde * weight) + 3.8
        plg_scde_simila_clamped = max(16.0, min(94.0, plg_scde_simila_raw))
        return round(plg_scde_simila_clamped, 4)

    def validate_similarity_pair_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair schema_definitions invariants and match_tokens bounds [16.0, 94.0]."""
        plg_scde_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_scde_simila_issues.append("PLG-scde-04: missing similarity_pair_id")
        if self.match_tokens_scde < 16.0 or self.match_tokens_scde > 94.0:
            plg_scde_simila_issues.append(f"PLG-scde-04: match_tokens={self.match_tokens_scde} outside [16.0, 94.0]")
        if self.plagiarism_scde_stage not in PLG_SCHEMA_DEFINITIONS_STATES:
            plg_scde_simila_issues.append(f"PLG-scde-04: invalid stage {self.plagiarism_scde_stage}")
        return len(plg_scde_simila_issues) == 0, plg_scde_simila_issues


class PlagiarismSchemaDefinitionsSimilarityPairProcessor:
    """Entity Schema & Type Annotations processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 94
    PLG_SIMILARITY_PAIR_FACTOR = 1.53

    def __init__(self):
        self._plg_scde_simila_registry: Dict[str, PlagiarismSchemaDefinitionsSimilarityPairRecord] = {}
        self._plg_scde_simila_audit: List[str] = []

    def upsert_similarity_pair_scde(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismSchemaDefinitionsSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in schema_definitions."""
        plg_scde_simila_rec = PlagiarismSchemaDefinitionsSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_scde_stage=stage,
            match_tokens_scde=float(value),
        )
        self._plg_scde_simila_registry[rec_id] = plg_scde_simila_rec
        self._plg_scde_simila_audit.append(f"PLG:scde:SimilarityPair:{rec_id}={value:.2f}")
        return plg_scde_simila_rec

    def audit_similarity_pair_drift(self, plg_scde_simila_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SimilarityPair threshold drift and integrity digest."""
        plg_scde_simila_breaches = [x for x in plg_scde_simila_obs if x < 16.0 or x > 94.0]
        plg_scde_simila_digest_src = f"PLG:scde:SimilarityPair:{len(plg_scde_simila_obs)}:{len(plg_scde_simila_breaches)}"
        plg_scde_simila_digest = hashlib.sha256(plg_scde_simila_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_scde_simila_ratio = round(len(plg_scde_simila_breaches) / float(len(plg_scde_simila_obs)), 4) if plg_scde_simila_obs else 0.0
        return {
            "entity": "SimilarityPair",
            "total": len(plg_scde_simila_obs),
            "breaches": len(plg_scde_simila_breaches),
            "breach_ratio": plg_scde_simila_ratio,
            "digest": plg_scde_simila_digest,
        }

    def filter_similarity_pair_above_scde(self, min_match_tokens: float = 26.5) -> List[PlagiarismSchemaDefinitionsSimilarityPairRecord]:
        """Return SimilarityPair records in schema_definitions where match_tokens_scde >= threshold."""
        return [r for r in self._plg_scde_simila_registry.values() if r.match_tokens_scde >= min_match_tokens]

    def export_similarity_pair_snapshot_scde(self) -> str:
        """Serialize SimilarityPair schema_definitions registry state as JSON snapshot."""
        plg_scde_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_scde_stage,
                "match_tokens": r.match_tokens_scde,
                "score": r.compute_similarity_pair_score_scde(),
            }
            for r in self._plg_scde_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "schema_definitions", "entity": "SimilarityPair", "rows": plg_scde_simila_rows}, indent=2)

@dataclass
class PlagiarismSchemaDefinitionsExclusionMaskRecord:
    """Entity Schema & Type Annotations record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_scde_stage: str = "SCANNED"
    jaccard_sim_scde: float = 3.3
    plg_scde_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "scde", "exclusion_mask"])
    plg_scde_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_scde(self, weight: float = 1.7) -> float:
        """Evaluate scde weighted jaccard_sim score for ExclusionMask."""
        plg_scde_exclus_raw = (self.jaccard_sim_scde * weight) + 1.3
        plg_scde_exclus_clamped = max(2.0, min(123.0, plg_scde_exclus_raw))
        return round(plg_scde_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask schema_definitions invariants and jaccard_sim bounds [2.0, 123.0]."""
        plg_scde_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_scde_exclus_issues.append("PLG-scde-05: missing exclusion_mask_id")
        if self.jaccard_sim_scde < 2.0 or self.jaccard_sim_scde > 123.0:
            plg_scde_exclus_issues.append(f"PLG-scde-05: jaccard_sim={self.jaccard_sim_scde} outside [2.0, 123.0]")
        if self.plagiarism_scde_stage not in PLG_SCHEMA_DEFINITIONS_STATES:
            plg_scde_exclus_issues.append(f"PLG-scde-05: invalid stage {self.plagiarism_scde_stage}")
        return len(plg_scde_exclus_issues) == 0, plg_scde_exclus_issues


class PlagiarismSchemaDefinitionsExclusionMaskProcessor:
    """Entity Schema & Type Annotations processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 123
    PLG_EXCLUSION_MASK_FACTOR = 1.7

    def __init__(self):
        self._plg_scde_exclus_registry: Dict[str, PlagiarismSchemaDefinitionsExclusionMaskRecord] = {}
        self._plg_scde_exclus_audit: List[str] = []

    def upsert_exclusion_mask_scde(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismSchemaDefinitionsExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in schema_definitions."""
        plg_scde_exclus_rec = PlagiarismSchemaDefinitionsExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_scde_stage=stage,
            jaccard_sim_scde=float(value),
        )
        self._plg_scde_exclus_registry[rec_id] = plg_scde_exclus_rec
        self._plg_scde_exclus_audit.append(f"PLG:scde:ExclusionMask:{rec_id}={value:.2f}")
        return plg_scde_exclus_rec

    def entropy_exclusion_mask_buckets(self, plg_scde_exclus_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ExclusionMask."""
        if not plg_scde_exclus_points:
            return {"entity": "ExclusionMask", "mode": "entropy_scde", "entropy": 0.0, "bins": bins}
        plg_scde_exclus_lo, plg_scde_exclus_hi = min(plg_scde_exclus_points), max(plg_scde_exclus_points)
        plg_scde_exclus_span = (plg_scde_exclus_hi - plg_scde_exclus_lo) or 1.0
        plg_scde_exclus_hist = [0] * bins
        for plg_scde_exclus_p in plg_scde_exclus_points:
            plg_scde_exclus_bi = min(bins - 1, int(((plg_scde_exclus_p - plg_scde_exclus_lo) / plg_scde_exclus_span) * bins))
            plg_scde_exclus_hist[plg_scde_exclus_bi] += 1
        plg_scde_exclus_tot = float(len(plg_scde_exclus_points))
        plg_scde_exclus_ent = -sum((c / plg_scde_exclus_tot) * math.log2(c / plg_scde_exclus_tot) for c in plg_scde_exclus_hist if c > 0)
        return {
            "entity": "ExclusionMask",
            "bins": plg_scde_exclus_hist,
            "entropy": round(plg_scde_exclus_ent, 4),
        }

    def filter_exclusion_mask_above_scde(self, min_jaccard_sim: float = 16.0) -> List[PlagiarismSchemaDefinitionsExclusionMaskRecord]:
        """Return ExclusionMask records in schema_definitions where jaccard_sim_scde >= threshold."""
        return [r for r in self._plg_scde_exclus_registry.values() if r.jaccard_sim_scde >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_scde(self) -> str:
        """Serialize ExclusionMask schema_definitions registry state as JSON snapshot."""
        plg_scde_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_scde_stage,
                "jaccard_sim": r.jaccard_sim_scde,
                "score": r.compute_exclusion_mask_score_scde(),
            }
            for r in self._plg_scde_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "schema_definitions", "entity": "ExclusionMask", "rows": plg_scde_exclus_rows}, indent=2)

@dataclass
class PlagiarismSchemaDefinitionsCaseReportRecord:
    """Entity Schema & Type Annotations record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_scde_stage: str = "COMPARED"
    kgram_overlap_scde: float = 16.5
    plg_scde_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "scde", "case_report"])
    plg_scde_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_scde(self, weight: float = 1.02) -> float:
        """Evaluate scde weighted kgram_overlap score for CaseReport."""
        plg_scde_case_r_raw = (self.kgram_overlap_scde * weight) + 3.5
        plg_scde_case_r_clamped = max(13.0, min(152.0, plg_scde_case_r_raw))
        return round(plg_scde_case_r_clamped, 4)

    def validate_case_report_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport schema_definitions invariants and kgram_overlap bounds [13.0, 152.0]."""
        plg_scde_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_scde_case_r_issues.append("PLG-scde-06: missing case_report_id")
        if self.kgram_overlap_scde < 13.0 or self.kgram_overlap_scde > 152.0:
            plg_scde_case_r_issues.append(f"PLG-scde-06: kgram_overlap={self.kgram_overlap_scde} outside [13.0, 152.0]")
        if self.plagiarism_scde_stage not in PLG_SCHEMA_DEFINITIONS_STATES:
            plg_scde_case_r_issues.append(f"PLG-scde-06: invalid stage {self.plagiarism_scde_stage}")
        return len(plg_scde_case_r_issues) == 0, plg_scde_case_r_issues


class PlagiarismSchemaDefinitionsCaseReportProcessor:
    """Entity Schema & Type Annotations processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 152
    PLG_CASE_REPORT_FACTOR = 1.02

    def __init__(self):
        self._plg_scde_case_r_registry: Dict[str, PlagiarismSchemaDefinitionsCaseReportRecord] = {}
        self._plg_scde_case_r_audit: List[str] = []

    def upsert_case_report_scde(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismSchemaDefinitionsCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in schema_definitions."""
        plg_scde_case_r_rec = PlagiarismSchemaDefinitionsCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_scde_stage=stage,
            kgram_overlap_scde=float(value),
        )
        self._plg_scde_case_r_registry[rec_id] = plg_scde_case_r_rec
        self._plg_scde_case_r_audit.append(f"PLG:scde:CaseReport:{rec_id}={value:.2f}")
        return plg_scde_case_r_rec

    def evaluate_case_report_cohort(self, plg_scde_case_r_samples: List[float]) -> Dict[str, Any]:
        """Compute CaseReport cohort dispersion and z-score outlier count."""
        if not plg_scde_case_r_samples:
            return {"entity": "CaseReport", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        plg_scde_case_r_scaled = [round((v * self.PLG_CASE_REPORT_FACTOR) + 3.5, 4) for v in plg_scde_case_r_samples]
        plg_scde_case_r_n = len(plg_scde_case_r_scaled)
        plg_scde_case_r_mean = sum(plg_scde_case_r_scaled) / float(plg_scde_case_r_n)
        plg_scde_case_r_var = sum((x - plg_scde_case_r_mean) ** 2 for x in plg_scde_case_r_scaled) / float(plg_scde_case_r_n)
        plg_scde_case_r_std = math.sqrt(plg_scde_case_r_var) or 1e-6
        plg_scde_case_r_outliers = sum(1 for x in plg_scde_case_r_scaled if abs(x - plg_scde_case_r_mean) > 2.0 * plg_scde_case_r_std)
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "count": plg_scde_case_r_n,
            "mean": round(plg_scde_case_r_mean, 4),
            "std_dev": round(plg_scde_case_r_std, 4),
            "outliers": plg_scde_case_r_outliers,
        }

    def filter_case_report_above_scde(self, min_kgram_overlap: float = 30.5) -> List[PlagiarismSchemaDefinitionsCaseReportRecord]:
        """Return CaseReport records in schema_definitions where kgram_overlap_scde >= threshold."""
        return [r for r in self._plg_scde_case_r_registry.values() if r.kgram_overlap_scde >= min_kgram_overlap]

    def export_case_report_snapshot_scde(self) -> str:
        """Serialize CaseReport schema_definitions registry state as JSON snapshot."""
        plg_scde_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_scde_stage,
                "kgram_overlap": r.kgram_overlap_scde,
                "score": r.compute_case_report_score_scde(),
            }
            for r in self._plg_scde_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "schema_definitions", "entity": "CaseReport", "rows": plg_scde_case_r_rows}, indent=2)
