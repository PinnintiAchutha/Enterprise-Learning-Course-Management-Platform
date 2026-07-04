"""Enterprise LMS Plagiarism: Multi-Format Export Engine.

Domain Code: PLG | Module: plagiarism.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_EXPORT_ENGINE_VERSION = "2.6.8"
PLG_EXPORT_ENGINE_SEED = 348
PLG_EXPORT_ENGINE_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_EXPORT_ENGINE_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismExportEngineDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.73
    kgram_overlap: float = 1.9
    ast_distance: float = 88.0
    match_tokens: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_export_engine_348"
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

class PlagiarismExportEngineService:
    """Specialized Multi-Format Export Engine controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 448):
        self.capacity = capacity
        self._plagiarism_export_engine_items: Dict[str, PlagiarismExportEngineDescriptor] = {}
        self._plagiarism_export_engine_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismExportEngineDescriptor) -> PlagiarismExportEngineDescriptor:
        """Register WinnowHash descriptor inside Plagiarism export_engine."""
        uid = item.plagiarism_uid
        self._plagiarism_export_engine_items[uid] = item
        self._plagiarism_export_engine_events.append(f"PLG:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_export_engine_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "export_engine", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "export_engine",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismExportEngineWinnowHashRecord:
    """Multi-Format Export Engine record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_exen_stage: str = "SCANNED"
    jaccard_sim_exen: float = 25.0
    plg_exen_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "exen", "winnow_hash"])
    plg_exen_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_exen(self, weight: float = 1.08) -> float:
        """Evaluate exen weighted jaccard_sim score for WinnowHash."""
        plg_exen_winnow_raw = (self.jaccard_sim_exen * weight) + 1.0
        plg_exen_winnow_clamped = max(24.0, min(98.0, plg_exen_winnow_raw))
        return round(plg_exen_winnow_clamped, 4)

    def validate_winnow_hash_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash export_engine invariants and jaccard_sim bounds [24.0, 98.0]."""
        plg_exen_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_exen_winnow_issues.append("PLG-exen-01: missing winnow_hash_id")
        if self.jaccard_sim_exen < 24.0 or self.jaccard_sim_exen > 98.0:
            plg_exen_winnow_issues.append(f"PLG-exen-01: jaccard_sim={self.jaccard_sim_exen} outside [24.0, 98.0]")
        if self.plagiarism_exen_stage not in PLG_EXPORT_ENGINE_STATES:
            plg_exen_winnow_issues.append(f"PLG-exen-01: invalid stage {self.plagiarism_exen_stage}")
        return len(plg_exen_winnow_issues) == 0, plg_exen_winnow_issues


class PlagiarismExportEngineWinnowHashProcessor:
    """Multi-Format Export Engine processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 98
    PLG_WINNOW_HASH_FACTOR = 1.08

    def __init__(self):
        self._plg_exen_winnow_registry: Dict[str, PlagiarismExportEngineWinnowHashRecord] = {}
        self._plg_exen_winnow_audit: List[str] = []

    def upsert_winnow_hash_exen(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismExportEngineWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in export_engine."""
        plg_exen_winnow_rec = PlagiarismExportEngineWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_exen_stage=stage,
            jaccard_sim_exen=float(value),
        )
        self._plg_exen_winnow_registry[rec_id] = plg_exen_winnow_rec
        self._plg_exen_winnow_audit.append(f"PLG:exen:WinnowHash:{rec_id}={value:.2f}")
        return plg_exen_winnow_rec

    def audit_winnow_hash_drift(self, plg_exen_winnow_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WinnowHash threshold drift and integrity digest."""
        plg_exen_winnow_breaches = [x for x in plg_exen_winnow_obs if x < 24.0 or x > 98.0]
        plg_exen_winnow_digest_src = f"PLG:exen:WinnowHash:{len(plg_exen_winnow_obs)}:{len(plg_exen_winnow_breaches)}"
        plg_exen_winnow_digest = hashlib.sha256(plg_exen_winnow_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_exen_winnow_ratio = round(len(plg_exen_winnow_breaches) / float(len(plg_exen_winnow_obs)), 4) if plg_exen_winnow_obs else 0.0
        return {
            "entity": "WinnowHash",
            "total": len(plg_exen_winnow_obs),
            "breaches": len(plg_exen_winnow_breaches),
            "breach_ratio": plg_exen_winnow_ratio,
            "digest": plg_exen_winnow_digest,
        }

    def filter_winnow_hash_above_exen(self, min_jaccard_sim: float = 24.0) -> List[PlagiarismExportEngineWinnowHashRecord]:
        """Return WinnowHash records in export_engine where jaccard_sim_exen >= threshold."""
        return [r for r in self._plg_exen_winnow_registry.values() if r.jaccard_sim_exen >= min_jaccard_sim]

    def export_winnow_hash_snapshot_exen(self) -> str:
        """Serialize WinnowHash export_engine registry state as JSON snapshot."""
        plg_exen_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_exen_stage,
                "jaccard_sim": r.jaccard_sim_exen,
                "score": r.compute_winnow_hash_score_exen(),
            }
            for r in self._plg_exen_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "export_engine", "entity": "WinnowHash", "rows": plg_exen_winnow_rows}, indent=2)

@dataclass
class PlagiarismExportEngineAstFingerprintRecord:
    """Multi-Format Export Engine record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_exen_stage: str = "COMPARED"
    kgram_overlap_exen: float = 12.9
    plg_exen_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "exen", "ast_fingerprint"])
    plg_exen_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_exen(self, weight: float = 1.25) -> float:
        """Evaluate exen weighted kgram_overlap score for AstFingerprint."""
        plg_exen_ast_fi_raw = (self.kgram_overlap_exen * weight) + 2.9
        plg_exen_ast_fi_clamped = max(10.0, min(127.0, plg_exen_ast_fi_raw))
        return round(plg_exen_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint export_engine invariants and kgram_overlap bounds [10.0, 127.0]."""
        plg_exen_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_exen_ast_fi_issues.append("PLG-exen-02: missing ast_fingerprint_id")
        if self.kgram_overlap_exen < 10.0 or self.kgram_overlap_exen > 127.0:
            plg_exen_ast_fi_issues.append(f"PLG-exen-02: kgram_overlap={self.kgram_overlap_exen} outside [10.0, 127.0]")
        if self.plagiarism_exen_stage not in PLG_EXPORT_ENGINE_STATES:
            plg_exen_ast_fi_issues.append(f"PLG-exen-02: invalid stage {self.plagiarism_exen_stage}")
        return len(plg_exen_ast_fi_issues) == 0, plg_exen_ast_fi_issues


class PlagiarismExportEngineAstFingerprintProcessor:
    """Multi-Format Export Engine processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 127
    PLG_AST_FINGERPRINT_FACTOR = 1.25

    def __init__(self):
        self._plg_exen_ast_fi_registry: Dict[str, PlagiarismExportEngineAstFingerprintRecord] = {}
        self._plg_exen_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_exen(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismExportEngineAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in export_engine."""
        plg_exen_ast_fi_rec = PlagiarismExportEngineAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_exen_stage=stage,
            kgram_overlap_exen=float(value),
        )
        self._plg_exen_ast_fi_registry[rec_id] = plg_exen_ast_fi_rec
        self._plg_exen_ast_fi_audit.append(f"PLG:exen:AstFingerprint:{rec_id}={value:.2f}")
        return plg_exen_ast_fi_rec

    def entropy_ast_fingerprint_buckets(self, plg_exen_ast_fi_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AstFingerprint."""
        if not plg_exen_ast_fi_points:
            return {"entity": "AstFingerprint", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        plg_exen_ast_fi_lo, plg_exen_ast_fi_hi = min(plg_exen_ast_fi_points), max(plg_exen_ast_fi_points)
        plg_exen_ast_fi_span = (plg_exen_ast_fi_hi - plg_exen_ast_fi_lo) or 1.0
        plg_exen_ast_fi_hist = [0] * bins
        for plg_exen_ast_fi_p in plg_exen_ast_fi_points:
            plg_exen_ast_fi_bi = min(bins - 1, int(((plg_exen_ast_fi_p - plg_exen_ast_fi_lo) / plg_exen_ast_fi_span) * bins))
            plg_exen_ast_fi_hist[plg_exen_ast_fi_bi] += 1
        plg_exen_ast_fi_tot = float(len(plg_exen_ast_fi_points))
        plg_exen_ast_fi_ent = -sum((c / plg_exen_ast_fi_tot) * math.log2(c / plg_exen_ast_fi_tot) for c in plg_exen_ast_fi_hist if c > 0)
        return {
            "entity": "AstFingerprint",
            "bins": plg_exen_ast_fi_hist,
            "entropy": round(plg_exen_ast_fi_ent, 4),
        }

    def filter_ast_fingerprint_above_exen(self, min_kgram_overlap: float = 13.5) -> List[PlagiarismExportEngineAstFingerprintRecord]:
        """Return AstFingerprint records in export_engine where kgram_overlap_exen >= threshold."""
        return [r for r in self._plg_exen_ast_fi_registry.values() if r.kgram_overlap_exen >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_exen(self) -> str:
        """Serialize AstFingerprint export_engine registry state as JSON snapshot."""
        plg_exen_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_exen_stage,
                "kgram_overlap": r.kgram_overlap_exen,
                "score": r.compute_ast_fingerprint_score_exen(),
            }
            for r in self._plg_exen_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "export_engine", "entity": "AstFingerprint", "rows": plg_exen_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismExportEngineNgramWindowRecord:
    """Multi-Format Export Engine record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_exen_stage: str = "FLAGGED"
    ast_distance_exen: float = 21.1
    plg_exen_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "exen", "ngram_window"])
    plg_exen_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_exen(self, weight: float = 1.42) -> float:
        """Evaluate exen weighted ast_distance score for NgramWindow."""
        plg_exen_ngram__raw = (self.ast_distance_exen * weight) + 0.1
        plg_exen_ngram__clamped = max(21.0, min(156.0, plg_exen_ngram__raw))
        return round(plg_exen_ngram__clamped, 4)

    def validate_ngram_window_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow export_engine invariants and ast_distance bounds [21.0, 156.0]."""
        plg_exen_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_exen_ngram__issues.append("PLG-exen-03: missing ngram_window_id")
        if self.ast_distance_exen < 21.0 or self.ast_distance_exen > 156.0:
            plg_exen_ngram__issues.append(f"PLG-exen-03: ast_distance={self.ast_distance_exen} outside [21.0, 156.0]")
        if self.plagiarism_exen_stage not in PLG_EXPORT_ENGINE_STATES:
            plg_exen_ngram__issues.append(f"PLG-exen-03: invalid stage {self.plagiarism_exen_stage}")
        return len(plg_exen_ngram__issues) == 0, plg_exen_ngram__issues


class PlagiarismExportEngineNgramWindowProcessor:
    """Multi-Format Export Engine processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 156
    PLG_NGRAM_WINDOW_FACTOR = 1.42

    def __init__(self):
        self._plg_exen_ngram__registry: Dict[str, PlagiarismExportEngineNgramWindowRecord] = {}
        self._plg_exen_ngram__audit: List[str] = []

    def upsert_ngram_window_exen(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismExportEngineNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in export_engine."""
        plg_exen_ngram__rec = PlagiarismExportEngineNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_exen_stage=stage,
            ast_distance_exen=float(value),
        )
        self._plg_exen_ngram__registry[rec_id] = plg_exen_ngram__rec
        self._plg_exen_ngram__audit.append(f"PLG:exen:NgramWindow:{rec_id}={value:.2f}")
        return plg_exen_ngram__rec

    def evaluate_ngram_window_cohort(self, plg_exen_ngram__samples: List[float]) -> Dict[str, Any]:
        """Compute NgramWindow cohort dispersion and z-score outlier count."""
        if not plg_exen_ngram__samples:
            return {"entity": "NgramWindow", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        plg_exen_ngram__scaled = [round((v * self.PLG_NGRAM_WINDOW_FACTOR) + 0.1, 4) for v in plg_exen_ngram__samples]
        plg_exen_ngram__n = len(plg_exen_ngram__scaled)
        plg_exen_ngram__mean = sum(plg_exen_ngram__scaled) / float(plg_exen_ngram__n)
        plg_exen_ngram__var = sum((x - plg_exen_ngram__mean) ** 2 for x in plg_exen_ngram__scaled) / float(plg_exen_ngram__n)
        plg_exen_ngram__std = math.sqrt(plg_exen_ngram__var) or 1e-6
        plg_exen_ngram__outliers = sum(1 for x in plg_exen_ngram__scaled if abs(x - plg_exen_ngram__mean) > 2.0 * plg_exen_ngram__std)
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "count": plg_exen_ngram__n,
            "mean": round(plg_exen_ngram__mean, 4),
            "std_dev": round(plg_exen_ngram__std, 4),
            "outliers": plg_exen_ngram__outliers,
        }

    def filter_ngram_window_above_exen(self, min_ast_distance: float = 28.0) -> List[PlagiarismExportEngineNgramWindowRecord]:
        """Return NgramWindow records in export_engine where ast_distance_exen >= threshold."""
        return [r for r in self._plg_exen_ngram__registry.values() if r.ast_distance_exen >= min_ast_distance]

    def export_ngram_window_snapshot_exen(self) -> str:
        """Serialize NgramWindow export_engine registry state as JSON snapshot."""
        plg_exen_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_exen_stage,
                "ast_distance": r.ast_distance_exen,
                "score": r.compute_ngram_window_score_exen(),
            }
            for r in self._plg_exen_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "export_engine", "entity": "NgramWindow", "rows": plg_exen_ngram__rows}, indent=2)

@dataclass
class PlagiarismExportEngineSimilarityPairRecord:
    """Multi-Format Export Engine record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_exen_stage: str = "CLEARED"
    match_tokens_exen: float = 9.0
    plg_exen_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "exen", "similarity_pair"])
    plg_exen_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_exen(self, weight: float = 1.59) -> float:
        """Evaluate exen weighted match_tokens score for SimilarityPair."""
        plg_exen_simila_raw = (self.match_tokens_exen * weight) + 2.0
        plg_exen_simila_clamped = max(7.0, min(185.0, plg_exen_simila_raw))
        return round(plg_exen_simila_clamped, 4)

    def validate_similarity_pair_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair export_engine invariants and match_tokens bounds [7.0, 185.0]."""
        plg_exen_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_exen_simila_issues.append("PLG-exen-04: missing similarity_pair_id")
        if self.match_tokens_exen < 7.0 or self.match_tokens_exen > 185.0:
            plg_exen_simila_issues.append(f"PLG-exen-04: match_tokens={self.match_tokens_exen} outside [7.0, 185.0]")
        if self.plagiarism_exen_stage not in PLG_EXPORT_ENGINE_STATES:
            plg_exen_simila_issues.append(f"PLG-exen-04: invalid stage {self.plagiarism_exen_stage}")
        return len(plg_exen_simila_issues) == 0, plg_exen_simila_issues


class PlagiarismExportEngineSimilarityPairProcessor:
    """Multi-Format Export Engine processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 185
    PLG_SIMILARITY_PAIR_FACTOR = 1.59

    def __init__(self):
        self._plg_exen_simila_registry: Dict[str, PlagiarismExportEngineSimilarityPairRecord] = {}
        self._plg_exen_simila_audit: List[str] = []

    def upsert_similarity_pair_exen(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismExportEngineSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in export_engine."""
        plg_exen_simila_rec = PlagiarismExportEngineSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_exen_stage=stage,
            match_tokens_exen=float(value),
        )
        self._plg_exen_simila_registry[rec_id] = plg_exen_simila_rec
        self._plg_exen_simila_audit.append(f"PLG:exen:SimilarityPair:{rec_id}={value:.2f}")
        return plg_exen_simila_rec

    def smooth_similarity_pair_series(self, plg_exen_simila_series: List[float], alpha: float = 0.66) -> Dict[str, Any]:
        """Apply exponential smoothing over SimilarityPair match_tokens time series."""
        if not plg_exen_simila_series:
            return {"entity": "SimilarityPair", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        plg_exen_simila_ema = plg_exen_simila_series[0] * self.PLG_SIMILARITY_PAIR_FACTOR
        plg_exen_simila_prev = plg_exen_simila_ema
        for plg_exen_simila_pt in plg_exen_simila_series[1:]:
            plg_exen_simila_prev = plg_exen_simila_ema
            plg_exen_simila_adj = (plg_exen_simila_pt * self.PLG_SIMILARITY_PAIR_FACTOR) + 2.0
            plg_exen_simila_ema = (alpha * plg_exen_simila_adj) + ((1.0 - alpha) * plg_exen_simila_ema)
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "ema": round(plg_exen_simila_ema, 4),
            "slope": round(plg_exen_simila_ema - plg_exen_simila_prev, 4),
        }

    def filter_similarity_pair_above_exen(self, min_match_tokens: float = 17.5) -> List[PlagiarismExportEngineSimilarityPairRecord]:
        """Return SimilarityPair records in export_engine where match_tokens_exen >= threshold."""
        return [r for r in self._plg_exen_simila_registry.values() if r.match_tokens_exen >= min_match_tokens]

    def export_similarity_pair_snapshot_exen(self) -> str:
        """Serialize SimilarityPair export_engine registry state as JSON snapshot."""
        plg_exen_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_exen_stage,
                "match_tokens": r.match_tokens_exen,
                "score": r.compute_similarity_pair_score_exen(),
            }
            for r in self._plg_exen_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "export_engine", "entity": "SimilarityPair", "rows": plg_exen_simila_rows}, indent=2)

@dataclass
class PlagiarismExportEngineExclusionMaskRecord:
    """Multi-Format Export Engine record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_exen_stage: str = "SCANNED"
    jaccard_sim_exen: float = 21.9
    plg_exen_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "exen", "exclusion_mask"])
    plg_exen_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_exen(self, weight: float = 1.76) -> float:
        """Evaluate exen weighted jaccard_sim score for ExclusionMask."""
        plg_exen_exclus_raw = (self.jaccard_sim_exen * weight) + 3.9
        plg_exen_exclus_clamped = max(18.0, min(64.0, plg_exen_exclus_raw))
        return round(plg_exen_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask export_engine invariants and jaccard_sim bounds [18.0, 64.0]."""
        plg_exen_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_exen_exclus_issues.append("PLG-exen-05: missing exclusion_mask_id")
        if self.jaccard_sim_exen < 18.0 or self.jaccard_sim_exen > 64.0:
            plg_exen_exclus_issues.append(f"PLG-exen-05: jaccard_sim={self.jaccard_sim_exen} outside [18.0, 64.0]")
        if self.plagiarism_exen_stage not in PLG_EXPORT_ENGINE_STATES:
            plg_exen_exclus_issues.append(f"PLG-exen-05: invalid stage {self.plagiarism_exen_stage}")
        return len(plg_exen_exclus_issues) == 0, plg_exen_exclus_issues


class PlagiarismExportEngineExclusionMaskProcessor:
    """Multi-Format Export Engine processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 64
    PLG_EXCLUSION_MASK_FACTOR = 1.76

    def __init__(self):
        self._plg_exen_exclus_registry: Dict[str, PlagiarismExportEngineExclusionMaskRecord] = {}
        self._plg_exen_exclus_audit: List[str] = []

    def upsert_exclusion_mask_exen(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismExportEngineExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in export_engine."""
        plg_exen_exclus_rec = PlagiarismExportEngineExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_exen_stage=stage,
            jaccard_sim_exen=float(value),
        )
        self._plg_exen_exclus_registry[rec_id] = plg_exen_exclus_rec
        self._plg_exen_exclus_audit.append(f"PLG:exen:ExclusionMask:{rec_id}={value:.2f}")
        return plg_exen_exclus_rec

    def quantiles_exclusion_mask_band(self, plg_exen_exclus_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExclusionMask jaccard_sim."""
        if not plg_exen_exclus_values:
            return {"entity": "ExclusionMask", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_exen_exclus_sorted = sorted(round(v * self.PLG_EXCLUSION_MASK_FACTOR + 3.9, 4) for v in plg_exen_exclus_values)
        plg_exen_exclus_k = len(plg_exen_exclus_sorted) - 1
        plg_exen_exclus_p25 = plg_exen_exclus_sorted[int(0.25 * plg_exen_exclus_k)]
        plg_exen_exclus_p50 = plg_exen_exclus_sorted[int(0.50 * plg_exen_exclus_k)]
        plg_exen_exclus_p90 = plg_exen_exclus_sorted[int(0.90 * plg_exen_exclus_k)]
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "p25": plg_exen_exclus_p25,
            "p50": plg_exen_exclus_p50,
            "p90": plg_exen_exclus_p90,
        }

    def filter_exclusion_mask_above_exen(self, min_jaccard_sim: float = 32.0) -> List[PlagiarismExportEngineExclusionMaskRecord]:
        """Return ExclusionMask records in export_engine where jaccard_sim_exen >= threshold."""
        return [r for r in self._plg_exen_exclus_registry.values() if r.jaccard_sim_exen >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_exen(self) -> str:
        """Serialize ExclusionMask export_engine registry state as JSON snapshot."""
        plg_exen_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_exen_stage,
                "jaccard_sim": r.jaccard_sim_exen,
                "score": r.compute_exclusion_mask_score_exen(),
            }
            for r in self._plg_exen_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "export_engine", "entity": "ExclusionMask", "rows": plg_exen_exclus_rows}, indent=2)

@dataclass
class PlagiarismExportEngineCaseReportRecord:
    """Multi-Format Export Engine record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_exen_stage: str = "COMPARED"
    kgram_overlap_exen: float = 5.1
    plg_exen_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "exen", "case_report"])
    plg_exen_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_exen(self, weight: float = 1.08) -> float:
        """Evaluate exen weighted kgram_overlap score for CaseReport."""
        plg_exen_case_r_raw = (self.kgram_overlap_exen * weight) + 1.1
        plg_exen_case_r_clamped = max(4.0, min(93.0, plg_exen_case_r_raw))
        return round(plg_exen_case_r_clamped, 4)

    def validate_case_report_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport export_engine invariants and kgram_overlap bounds [4.0, 93.0]."""
        plg_exen_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_exen_case_r_issues.append("PLG-exen-06: missing case_report_id")
        if self.kgram_overlap_exen < 4.0 or self.kgram_overlap_exen > 93.0:
            plg_exen_case_r_issues.append(f"PLG-exen-06: kgram_overlap={self.kgram_overlap_exen} outside [4.0, 93.0]")
        if self.plagiarism_exen_stage not in PLG_EXPORT_ENGINE_STATES:
            plg_exen_case_r_issues.append(f"PLG-exen-06: invalid stage {self.plagiarism_exen_stage}")
        return len(plg_exen_case_r_issues) == 0, plg_exen_case_r_issues


class PlagiarismExportEngineCaseReportProcessor:
    """Multi-Format Export Engine processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 93
    PLG_CASE_REPORT_FACTOR = 1.08

    def __init__(self):
        self._plg_exen_case_r_registry: Dict[str, PlagiarismExportEngineCaseReportRecord] = {}
        self._plg_exen_case_r_audit: List[str] = []

    def upsert_case_report_exen(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismExportEngineCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in export_engine."""
        plg_exen_case_r_rec = PlagiarismExportEngineCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_exen_stage=stage,
            kgram_overlap_exen=float(value),
        )
        self._plg_exen_case_r_registry[rec_id] = plg_exen_case_r_rec
        self._plg_exen_case_r_audit.append(f"PLG:exen:CaseReport:{rec_id}={value:.2f}")
        return plg_exen_case_r_rec

    def audit_case_report_drift(self, plg_exen_case_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CaseReport threshold drift and integrity digest."""
        plg_exen_case_r_breaches = [x for x in plg_exen_case_r_obs if x < 4.0 or x > 93.0]
        plg_exen_case_r_digest_src = f"PLG:exen:CaseReport:{len(plg_exen_case_r_obs)}:{len(plg_exen_case_r_breaches)}"
        plg_exen_case_r_digest = hashlib.sha256(plg_exen_case_r_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_exen_case_r_ratio = round(len(plg_exen_case_r_breaches) / float(len(plg_exen_case_r_obs)), 4) if plg_exen_case_r_obs else 0.0
        return {
            "entity": "CaseReport",
            "total": len(plg_exen_case_r_obs),
            "breaches": len(plg_exen_case_r_breaches),
            "breach_ratio": plg_exen_case_r_ratio,
            "digest": plg_exen_case_r_digest,
        }

    def filter_case_report_above_exen(self, min_kgram_overlap: float = 21.5) -> List[PlagiarismExportEngineCaseReportRecord]:
        """Return CaseReport records in export_engine where kgram_overlap_exen >= threshold."""
        return [r for r in self._plg_exen_case_r_registry.values() if r.kgram_overlap_exen >= min_kgram_overlap]

    def export_case_report_snapshot_exen(self) -> str:
        """Serialize CaseReport export_engine registry state as JSON snapshot."""
        plg_exen_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_exen_stage,
                "kgram_overlap": r.kgram_overlap_exen,
                "score": r.compute_case_report_score_exen(),
            }
            for r in self._plg_exen_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "export_engine", "entity": "CaseReport", "rows": plg_exen_case_r_rows}, indent=2)
