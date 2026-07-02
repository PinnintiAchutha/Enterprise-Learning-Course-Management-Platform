"""Enterprise LMS Plagiarism: Business Intelligence Data Connector.

Domain Code: PLG | Module: plagiarism.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_BI_CONNECTOR_VERSION = "2.6.3"
PLG_BI_CONNECTOR_SEED = 383
PLG_BI_CONNECTOR_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_BI_CONNECTOR_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismBiConnectorDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.58
    kgram_overlap: float = 2.15
    ast_distance: float = 33.0
    match_tokens: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_bi_connector_383"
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

class PlagiarismBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 483):
        self.capacity = capacity
        self._plagiarism_bi_connector_items: Dict[str, PlagiarismBiConnectorDescriptor] = {}
        self._plagiarism_bi_connector_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismBiConnectorDescriptor) -> PlagiarismBiConnectorDescriptor:
        """Register WinnowHash descriptor inside Plagiarism bi_connector."""
        uid = item.plagiarism_uid
        self._plagiarism_bi_connector_items[uid] = item
        self._plagiarism_bi_connector_events.append(f"PLG:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_bi_connector_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "bi_connector", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "bi_connector",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismBiConnectorWinnowHashRecord:
    """Business Intelligence Data Connector record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_bico_stage: str = "SCANNED"
    jaccard_sim_bico: float = 11.1
    plg_bico_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "bico", "winnow_hash"])
    plg_bico_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_bico(self, weight: float = 1.43) -> float:
        """Evaluate bico weighted jaccard_sim score for WinnowHash."""
        plg_bico_winnow_raw = (self.jaccard_sim_bico * weight) + 2.1
        plg_bico_winnow_clamped = max(9.0, min(133.0, plg_bico_winnow_raw))
        return round(plg_bico_winnow_clamped, 4)

    def validate_winnow_hash_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash bi_connector invariants and jaccard_sim bounds [9.0, 133.0]."""
        plg_bico_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_bico_winnow_issues.append("PLG-bico-01: missing winnow_hash_id")
        if self.jaccard_sim_bico < 9.0 or self.jaccard_sim_bico > 133.0:
            plg_bico_winnow_issues.append(f"PLG-bico-01: jaccard_sim={self.jaccard_sim_bico} outside [9.0, 133.0]")
        if self.plagiarism_bico_stage not in PLG_BI_CONNECTOR_STATES:
            plg_bico_winnow_issues.append(f"PLG-bico-01: invalid stage {self.plagiarism_bico_stage}")
        return len(plg_bico_winnow_issues) == 0, plg_bico_winnow_issues


class PlagiarismBiConnectorWinnowHashProcessor:
    """Business Intelligence Data Connector processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 133
    PLG_WINNOW_HASH_FACTOR = 1.43

    def __init__(self):
        self._plg_bico_winnow_registry: Dict[str, PlagiarismBiConnectorWinnowHashRecord] = {}
        self._plg_bico_winnow_audit: List[str] = []

    def upsert_winnow_hash_bico(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismBiConnectorWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in bi_connector."""
        plg_bico_winnow_rec = PlagiarismBiConnectorWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_bico_stage=stage,
            jaccard_sim_bico=float(value),
        )
        self._plg_bico_winnow_registry[rec_id] = plg_bico_winnow_rec
        self._plg_bico_winnow_audit.append(f"PLG:bico:WinnowHash:{rec_id}={value:.2f}")
        return plg_bico_winnow_rec

    def audit_winnow_hash_drift(self, plg_bico_winnow_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WinnowHash threshold drift and integrity digest."""
        plg_bico_winnow_breaches = [x for x in plg_bico_winnow_obs if x < 9.0 or x > 133.0]
        plg_bico_winnow_digest_src = f"PLG:bico:WinnowHash:{len(plg_bico_winnow_obs)}:{len(plg_bico_winnow_breaches)}"
        plg_bico_winnow_digest = hashlib.sha256(plg_bico_winnow_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_bico_winnow_ratio = round(len(plg_bico_winnow_breaches) / float(len(plg_bico_winnow_obs)), 4) if plg_bico_winnow_obs else 0.0
        return {
            "entity": "WinnowHash",
            "total": len(plg_bico_winnow_obs),
            "breaches": len(plg_bico_winnow_breaches),
            "breach_ratio": plg_bico_winnow_ratio,
            "digest": plg_bico_winnow_digest,
        }

    def filter_winnow_hash_above_bico(self, min_jaccard_sim: float = 9.0) -> List[PlagiarismBiConnectorWinnowHashRecord]:
        """Return WinnowHash records in bi_connector where jaccard_sim_bico >= threshold."""
        return [r for r in self._plg_bico_winnow_registry.values() if r.jaccard_sim_bico >= min_jaccard_sim]

    def export_winnow_hash_snapshot_bico(self) -> str:
        """Serialize WinnowHash bi_connector registry state as JSON snapshot."""
        plg_bico_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_bico_stage,
                "jaccard_sim": r.jaccard_sim_bico,
                "score": r.compute_winnow_hash_score_bico(),
            }
            for r in self._plg_bico_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "bi_connector", "entity": "WinnowHash", "rows": plg_bico_winnow_rows}, indent=2)

@dataclass
class PlagiarismBiConnectorAstFingerprintRecord:
    """Business Intelligence Data Connector record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_bico_stage: str = "COMPARED"
    kgram_overlap_bico: float = 22.8
    plg_bico_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "bico", "ast_fingerprint"])
    plg_bico_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_bico(self, weight: float = 1.6) -> float:
        """Evaluate bico weighted kgram_overlap score for AstFingerprint."""
        plg_bico_ast_fi_raw = (self.kgram_overlap_bico * weight) + 2.8
        plg_bico_ast_fi_clamped = max(20.0, min(162.0, plg_bico_ast_fi_raw))
        return round(plg_bico_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint bi_connector invariants and kgram_overlap bounds [20.0, 162.0]."""
        plg_bico_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_bico_ast_fi_issues.append("PLG-bico-02: missing ast_fingerprint_id")
        if self.kgram_overlap_bico < 20.0 or self.kgram_overlap_bico > 162.0:
            plg_bico_ast_fi_issues.append(f"PLG-bico-02: kgram_overlap={self.kgram_overlap_bico} outside [20.0, 162.0]")
        if self.plagiarism_bico_stage not in PLG_BI_CONNECTOR_STATES:
            plg_bico_ast_fi_issues.append(f"PLG-bico-02: invalid stage {self.plagiarism_bico_stage}")
        return len(plg_bico_ast_fi_issues) == 0, plg_bico_ast_fi_issues


class PlagiarismBiConnectorAstFingerprintProcessor:
    """Business Intelligence Data Connector processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 162
    PLG_AST_FINGERPRINT_FACTOR = 1.6

    def __init__(self):
        self._plg_bico_ast_fi_registry: Dict[str, PlagiarismBiConnectorAstFingerprintRecord] = {}
        self._plg_bico_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_bico(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismBiConnectorAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in bi_connector."""
        plg_bico_ast_fi_rec = PlagiarismBiConnectorAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_bico_stage=stage,
            kgram_overlap_bico=float(value),
        )
        self._plg_bico_ast_fi_registry[rec_id] = plg_bico_ast_fi_rec
        self._plg_bico_ast_fi_audit.append(f"PLG:bico:AstFingerprint:{rec_id}={value:.2f}")
        return plg_bico_ast_fi_rec

    def entropy_ast_fingerprint_buckets(self, plg_bico_ast_fi_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AstFingerprint."""
        if not plg_bico_ast_fi_points:
            return {"entity": "AstFingerprint", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        plg_bico_ast_fi_lo, plg_bico_ast_fi_hi = min(plg_bico_ast_fi_points), max(plg_bico_ast_fi_points)
        plg_bico_ast_fi_span = (plg_bico_ast_fi_hi - plg_bico_ast_fi_lo) or 1.0
        plg_bico_ast_fi_hist = [0] * bins
        for plg_bico_ast_fi_p in plg_bico_ast_fi_points:
            plg_bico_ast_fi_bi = min(bins - 1, int(((plg_bico_ast_fi_p - plg_bico_ast_fi_lo) / plg_bico_ast_fi_span) * bins))
            plg_bico_ast_fi_hist[plg_bico_ast_fi_bi] += 1
        plg_bico_ast_fi_tot = float(len(plg_bico_ast_fi_points))
        plg_bico_ast_fi_ent = -sum((c / plg_bico_ast_fi_tot) * math.log2(c / plg_bico_ast_fi_tot) for c in plg_bico_ast_fi_hist if c > 0)
        return {
            "entity": "AstFingerprint",
            "bins": plg_bico_ast_fi_hist,
            "entropy": round(plg_bico_ast_fi_ent, 4),
        }

    def filter_ast_fingerprint_above_bico(self, min_kgram_overlap: float = 23.5) -> List[PlagiarismBiConnectorAstFingerprintRecord]:
        """Return AstFingerprint records in bi_connector where kgram_overlap_bico >= threshold."""
        return [r for r in self._plg_bico_ast_fi_registry.values() if r.kgram_overlap_bico >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_bico(self) -> str:
        """Serialize AstFingerprint bi_connector registry state as JSON snapshot."""
        plg_bico_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_bico_stage,
                "kgram_overlap": r.kgram_overlap_bico,
                "score": r.compute_ast_fingerprint_score_bico(),
            }
            for r in self._plg_bico_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "bi_connector", "entity": "AstFingerprint", "rows": plg_bico_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismBiConnectorNgramWindowRecord:
    """Business Intelligence Data Connector record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_bico_stage: str = "FLAGGED"
    ast_distance_bico: float = 9.5
    plg_bico_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "bico", "ngram_window"])
    plg_bico_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_bico(self, weight: float = 1.77) -> float:
        """Evaluate bico weighted ast_distance score for NgramWindow."""
        plg_bico_ngram__raw = (self.ast_distance_bico * weight) + 3.5
        plg_bico_ngram__clamped = max(6.0, min(191.0, plg_bico_ngram__raw))
        return round(plg_bico_ngram__clamped, 4)

    def validate_ngram_window_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow bi_connector invariants and ast_distance bounds [6.0, 191.0]."""
        plg_bico_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_bico_ngram__issues.append("PLG-bico-03: missing ngram_window_id")
        if self.ast_distance_bico < 6.0 or self.ast_distance_bico > 191.0:
            plg_bico_ngram__issues.append(f"PLG-bico-03: ast_distance={self.ast_distance_bico} outside [6.0, 191.0]")
        if self.plagiarism_bico_stage not in PLG_BI_CONNECTOR_STATES:
            plg_bico_ngram__issues.append(f"PLG-bico-03: invalid stage {self.plagiarism_bico_stage}")
        return len(plg_bico_ngram__issues) == 0, plg_bico_ngram__issues


class PlagiarismBiConnectorNgramWindowProcessor:
    """Business Intelligence Data Connector processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 191
    PLG_NGRAM_WINDOW_FACTOR = 1.77

    def __init__(self):
        self._plg_bico_ngram__registry: Dict[str, PlagiarismBiConnectorNgramWindowRecord] = {}
        self._plg_bico_ngram__audit: List[str] = []

    def upsert_ngram_window_bico(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismBiConnectorNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in bi_connector."""
        plg_bico_ngram__rec = PlagiarismBiConnectorNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_bico_stage=stage,
            ast_distance_bico=float(value),
        )
        self._plg_bico_ngram__registry[rec_id] = plg_bico_ngram__rec
        self._plg_bico_ngram__audit.append(f"PLG:bico:NgramWindow:{rec_id}={value:.2f}")
        return plg_bico_ngram__rec

    def evaluate_ngram_window_cohort(self, plg_bico_ngram__samples: List[float]) -> Dict[str, Any]:
        """Compute NgramWindow cohort dispersion and z-score outlier count."""
        if not plg_bico_ngram__samples:
            return {"entity": "NgramWindow", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        plg_bico_ngram__scaled = [round((v * self.PLG_NGRAM_WINDOW_FACTOR) + 3.5, 4) for v in plg_bico_ngram__samples]
        plg_bico_ngram__n = len(plg_bico_ngram__scaled)
        plg_bico_ngram__mean = sum(plg_bico_ngram__scaled) / float(plg_bico_ngram__n)
        plg_bico_ngram__var = sum((x - plg_bico_ngram__mean) ** 2 for x in plg_bico_ngram__scaled) / float(plg_bico_ngram__n)
        plg_bico_ngram__std = math.sqrt(plg_bico_ngram__var) or 1e-6
        plg_bico_ngram__outliers = sum(1 for x in plg_bico_ngram__scaled if abs(x - plg_bico_ngram__mean) > 2.0 * plg_bico_ngram__std)
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "count": plg_bico_ngram__n,
            "mean": round(plg_bico_ngram__mean, 4),
            "std_dev": round(plg_bico_ngram__std, 4),
            "outliers": plg_bico_ngram__outliers,
        }

    def filter_ngram_window_above_bico(self, min_ast_distance: float = 13.0) -> List[PlagiarismBiConnectorNgramWindowRecord]:
        """Return NgramWindow records in bi_connector where ast_distance_bico >= threshold."""
        return [r for r in self._plg_bico_ngram__registry.values() if r.ast_distance_bico >= min_ast_distance]

    def export_ngram_window_snapshot_bico(self) -> str:
        """Serialize NgramWindow bi_connector registry state as JSON snapshot."""
        plg_bico_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_bico_stage,
                "ast_distance": r.ast_distance_bico,
                "score": r.compute_ngram_window_score_bico(),
            }
            for r in self._plg_bico_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "bi_connector", "entity": "NgramWindow", "rows": plg_bico_ngram__rows}, indent=2)

@dataclass
class PlagiarismBiConnectorSimilarityPairRecord:
    """Business Intelligence Data Connector record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_bico_stage: str = "CLEARED"
    match_tokens_bico: float = 21.2
    plg_bico_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "bico", "similarity_pair"])
    plg_bico_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_bico(self, weight: float = 1.09) -> float:
        """Evaluate bico weighted match_tokens score for SimilarityPair."""
        plg_bico_simila_raw = (self.match_tokens_bico * weight) + 4.2
        plg_bico_simila_clamped = max(17.0, min(70.0, plg_bico_simila_raw))
        return round(plg_bico_simila_clamped, 4)

    def validate_similarity_pair_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair bi_connector invariants and match_tokens bounds [17.0, 70.0]."""
        plg_bico_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_bico_simila_issues.append("PLG-bico-04: missing similarity_pair_id")
        if self.match_tokens_bico < 17.0 or self.match_tokens_bico > 70.0:
            plg_bico_simila_issues.append(f"PLG-bico-04: match_tokens={self.match_tokens_bico} outside [17.0, 70.0]")
        if self.plagiarism_bico_stage not in PLG_BI_CONNECTOR_STATES:
            plg_bico_simila_issues.append(f"PLG-bico-04: invalid stage {self.plagiarism_bico_stage}")
        return len(plg_bico_simila_issues) == 0, plg_bico_simila_issues


class PlagiarismBiConnectorSimilarityPairProcessor:
    """Business Intelligence Data Connector processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 70
    PLG_SIMILARITY_PAIR_FACTOR = 1.09

    def __init__(self):
        self._plg_bico_simila_registry: Dict[str, PlagiarismBiConnectorSimilarityPairRecord] = {}
        self._plg_bico_simila_audit: List[str] = []

    def upsert_similarity_pair_bico(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismBiConnectorSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in bi_connector."""
        plg_bico_simila_rec = PlagiarismBiConnectorSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_bico_stage=stage,
            match_tokens_bico=float(value),
        )
        self._plg_bico_simila_registry[rec_id] = plg_bico_simila_rec
        self._plg_bico_simila_audit.append(f"PLG:bico:SimilarityPair:{rec_id}={value:.2f}")
        return plg_bico_simila_rec

    def smooth_similarity_pair_series(self, plg_bico_simila_series: List[float], alpha: float = 0.41) -> Dict[str, Any]:
        """Apply exponential smoothing over SimilarityPair match_tokens time series."""
        if not plg_bico_simila_series:
            return {"entity": "SimilarityPair", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        plg_bico_simila_ema = plg_bico_simila_series[0] * self.PLG_SIMILARITY_PAIR_FACTOR
        plg_bico_simila_prev = plg_bico_simila_ema
        for plg_bico_simila_pt in plg_bico_simila_series[1:]:
            plg_bico_simila_prev = plg_bico_simila_ema
            plg_bico_simila_adj = (plg_bico_simila_pt * self.PLG_SIMILARITY_PAIR_FACTOR) + 4.2
            plg_bico_simila_ema = (alpha * plg_bico_simila_adj) + ((1.0 - alpha) * plg_bico_simila_ema)
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "ema": round(plg_bico_simila_ema, 4),
            "slope": round(plg_bico_simila_ema - plg_bico_simila_prev, 4),
        }

    def filter_similarity_pair_above_bico(self, min_match_tokens: float = 27.5) -> List[PlagiarismBiConnectorSimilarityPairRecord]:
        """Return SimilarityPair records in bi_connector where match_tokens_bico >= threshold."""
        return [r for r in self._plg_bico_simila_registry.values() if r.match_tokens_bico >= min_match_tokens]

    def export_similarity_pair_snapshot_bico(self) -> str:
        """Serialize SimilarityPair bi_connector registry state as JSON snapshot."""
        plg_bico_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_bico_stage,
                "match_tokens": r.match_tokens_bico,
                "score": r.compute_similarity_pair_score_bico(),
            }
            for r in self._plg_bico_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "bi_connector", "entity": "SimilarityPair", "rows": plg_bico_simila_rows}, indent=2)

@dataclass
class PlagiarismBiConnectorExclusionMaskRecord:
    """Business Intelligence Data Connector record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_bico_stage: str = "SCANNED"
    jaccard_sim_bico: float = 3.2
    plg_bico_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "bico", "exclusion_mask"])
    plg_bico_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_bico(self, weight: float = 1.26) -> float:
        """Evaluate bico weighted jaccard_sim score for ExclusionMask."""
        plg_bico_exclus_raw = (self.jaccard_sim_bico * weight) + 0.2
        plg_bico_exclus_clamped = max(3.0, min(99.0, plg_bico_exclus_raw))
        return round(plg_bico_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask bi_connector invariants and jaccard_sim bounds [3.0, 99.0]."""
        plg_bico_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_bico_exclus_issues.append("PLG-bico-05: missing exclusion_mask_id")
        if self.jaccard_sim_bico < 3.0 or self.jaccard_sim_bico > 99.0:
            plg_bico_exclus_issues.append(f"PLG-bico-05: jaccard_sim={self.jaccard_sim_bico} outside [3.0, 99.0]")
        if self.plagiarism_bico_stage not in PLG_BI_CONNECTOR_STATES:
            plg_bico_exclus_issues.append(f"PLG-bico-05: invalid stage {self.plagiarism_bico_stage}")
        return len(plg_bico_exclus_issues) == 0, plg_bico_exclus_issues


class PlagiarismBiConnectorExclusionMaskProcessor:
    """Business Intelligence Data Connector processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 99
    PLG_EXCLUSION_MASK_FACTOR = 1.26

    def __init__(self):
        self._plg_bico_exclus_registry: Dict[str, PlagiarismBiConnectorExclusionMaskRecord] = {}
        self._plg_bico_exclus_audit: List[str] = []

    def upsert_exclusion_mask_bico(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismBiConnectorExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in bi_connector."""
        plg_bico_exclus_rec = PlagiarismBiConnectorExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_bico_stage=stage,
            jaccard_sim_bico=float(value),
        )
        self._plg_bico_exclus_registry[rec_id] = plg_bico_exclus_rec
        self._plg_bico_exclus_audit.append(f"PLG:bico:ExclusionMask:{rec_id}={value:.2f}")
        return plg_bico_exclus_rec

    def quantiles_exclusion_mask_band(self, plg_bico_exclus_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExclusionMask jaccard_sim."""
        if not plg_bico_exclus_values:
            return {"entity": "ExclusionMask", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_bico_exclus_sorted = sorted(round(v * self.PLG_EXCLUSION_MASK_FACTOR + 0.2, 4) for v in plg_bico_exclus_values)
        plg_bico_exclus_k = len(plg_bico_exclus_sorted) - 1
        plg_bico_exclus_p25 = plg_bico_exclus_sorted[int(0.25 * plg_bico_exclus_k)]
        plg_bico_exclus_p50 = plg_bico_exclus_sorted[int(0.50 * plg_bico_exclus_k)]
        plg_bico_exclus_p90 = plg_bico_exclus_sorted[int(0.90 * plg_bico_exclus_k)]
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "p25": plg_bico_exclus_p25,
            "p50": plg_bico_exclus_p50,
            "p90": plg_bico_exclus_p90,
        }

    def filter_exclusion_mask_above_bico(self, min_jaccard_sim: float = 17.0) -> List[PlagiarismBiConnectorExclusionMaskRecord]:
        """Return ExclusionMask records in bi_connector where jaccard_sim_bico >= threshold."""
        return [r for r in self._plg_bico_exclus_registry.values() if r.jaccard_sim_bico >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_bico(self) -> str:
        """Serialize ExclusionMask bi_connector registry state as JSON snapshot."""
        plg_bico_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_bico_stage,
                "jaccard_sim": r.jaccard_sim_bico,
                "score": r.compute_exclusion_mask_score_bico(),
            }
            for r in self._plg_bico_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "bi_connector", "entity": "ExclusionMask", "rows": plg_bico_exclus_rows}, indent=2)

@dataclass
class PlagiarismBiConnectorCaseReportRecord:
    """Business Intelligence Data Connector record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_bico_stage: str = "COMPARED"
    kgram_overlap_bico: float = 14.9
    plg_bico_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "bico", "case_report"])
    plg_bico_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_bico(self, weight: float = 1.43) -> float:
        """Evaluate bico weighted kgram_overlap score for CaseReport."""
        plg_bico_case_r_raw = (self.kgram_overlap_bico * weight) + 0.9
        plg_bico_case_r_clamped = max(14.0, min(128.0, plg_bico_case_r_raw))
        return round(plg_bico_case_r_clamped, 4)

    def validate_case_report_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport bi_connector invariants and kgram_overlap bounds [14.0, 128.0]."""
        plg_bico_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_bico_case_r_issues.append("PLG-bico-06: missing case_report_id")
        if self.kgram_overlap_bico < 14.0 or self.kgram_overlap_bico > 128.0:
            plg_bico_case_r_issues.append(f"PLG-bico-06: kgram_overlap={self.kgram_overlap_bico} outside [14.0, 128.0]")
        if self.plagiarism_bico_stage not in PLG_BI_CONNECTOR_STATES:
            plg_bico_case_r_issues.append(f"PLG-bico-06: invalid stage {self.plagiarism_bico_stage}")
        return len(plg_bico_case_r_issues) == 0, plg_bico_case_r_issues


class PlagiarismBiConnectorCaseReportProcessor:
    """Business Intelligence Data Connector processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 128
    PLG_CASE_REPORT_FACTOR = 1.43

    def __init__(self):
        self._plg_bico_case_r_registry: Dict[str, PlagiarismBiConnectorCaseReportRecord] = {}
        self._plg_bico_case_r_audit: List[str] = []

    def upsert_case_report_bico(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismBiConnectorCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in bi_connector."""
        plg_bico_case_r_rec = PlagiarismBiConnectorCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_bico_stage=stage,
            kgram_overlap_bico=float(value),
        )
        self._plg_bico_case_r_registry[rec_id] = plg_bico_case_r_rec
        self._plg_bico_case_r_audit.append(f"PLG:bico:CaseReport:{rec_id}={value:.2f}")
        return plg_bico_case_r_rec

    def audit_case_report_drift(self, plg_bico_case_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CaseReport threshold drift and integrity digest."""
        plg_bico_case_r_breaches = [x for x in plg_bico_case_r_obs if x < 14.0 or x > 128.0]
        plg_bico_case_r_digest_src = f"PLG:bico:CaseReport:{len(plg_bico_case_r_obs)}:{len(plg_bico_case_r_breaches)}"
        plg_bico_case_r_digest = hashlib.sha256(plg_bico_case_r_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_bico_case_r_ratio = round(len(plg_bico_case_r_breaches) / float(len(plg_bico_case_r_obs)), 4) if plg_bico_case_r_obs else 0.0
        return {
            "entity": "CaseReport",
            "total": len(plg_bico_case_r_obs),
            "breaches": len(plg_bico_case_r_breaches),
            "breach_ratio": plg_bico_case_r_ratio,
            "digest": plg_bico_case_r_digest,
        }

    def filter_case_report_above_bico(self, min_kgram_overlap: float = 31.5) -> List[PlagiarismBiConnectorCaseReportRecord]:
        """Return CaseReport records in bi_connector where kgram_overlap_bico >= threshold."""
        return [r for r in self._plg_bico_case_r_registry.values() if r.kgram_overlap_bico >= min_kgram_overlap]

    def export_case_report_snapshot_bico(self) -> str:
        """Serialize CaseReport bi_connector registry state as JSON snapshot."""
        plg_bico_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_bico_stage,
                "kgram_overlap": r.kgram_overlap_bico,
                "score": r.compute_case_report_score_bico(),
            }
            for r in self._plg_bico_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "bi_connector", "entity": "CaseReport", "rows": plg_bico_case_r_rows}, indent=2)
