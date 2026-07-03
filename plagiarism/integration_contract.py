"""Enterprise LMS Plagiarism: API Integration Contract.

Domain Code: PLG | Module: plagiarism.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_INTEGRATION_CONTRACT_VERSION = "2.6.0"
PLG_INTEGRATION_CONTRACT_SEED = 390
PLG_INTEGRATION_CONTRACT_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_INTEGRATION_CONTRACT_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismIntegrationContractDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.65
    kgram_overlap: float = 1.0
    ast_distance: float = 40.0
    match_tokens: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_integration_contract_390"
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

class PlagiarismIntegrationContractService:
    """Specialized API Integration Contract controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 490):
        self.capacity = capacity
        self._plagiarism_integration_contract_items: Dict[str, PlagiarismIntegrationContractDescriptor] = {}
        self._plagiarism_integration_contract_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismIntegrationContractDescriptor) -> PlagiarismIntegrationContractDescriptor:
        """Register WinnowHash descriptor inside Plagiarism integration_contract."""
        uid = item.plagiarism_uid
        self._plagiarism_integration_contract_items[uid] = item
        self._plagiarism_integration_contract_events.append(f"PLG:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_integration_contract_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "integration_contract", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "integration_contract",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismIntegrationContractWinnowHashRecord:
    """API Integration Contract record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_inco_stage: str = "SCANNED"
    jaccard_sim_inco: float = 20.2
    plg_inco_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "inco", "winnow_hash"])
    plg_inco_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_inco(self, weight: float = 1.5) -> float:
        """Evaluate inco weighted jaccard_sim score for WinnowHash."""
        plg_inco_winnow_raw = (self.jaccard_sim_inco * weight) + 4.2
        plg_inco_winnow_clamped = max(16.0, min(140.0, plg_inco_winnow_raw))
        return round(plg_inco_winnow_clamped, 4)

    def validate_winnow_hash_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash integration_contract invariants and jaccard_sim bounds [16.0, 140.0]."""
        plg_inco_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_inco_winnow_issues.append("PLG-inco-01: missing winnow_hash_id")
        if self.jaccard_sim_inco < 16.0 or self.jaccard_sim_inco > 140.0:
            plg_inco_winnow_issues.append(f"PLG-inco-01: jaccard_sim={self.jaccard_sim_inco} outside [16.0, 140.0]")
        if self.plagiarism_inco_stage not in PLG_INTEGRATION_CONTRACT_STATES:
            plg_inco_winnow_issues.append(f"PLG-inco-01: invalid stage {self.plagiarism_inco_stage}")
        return len(plg_inco_winnow_issues) == 0, plg_inco_winnow_issues


class PlagiarismIntegrationContractWinnowHashProcessor:
    """API Integration Contract processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 140
    PLG_WINNOW_HASH_FACTOR = 1.5

    def __init__(self):
        self._plg_inco_winnow_registry: Dict[str, PlagiarismIntegrationContractWinnowHashRecord] = {}
        self._plg_inco_winnow_audit: List[str] = []

    def upsert_winnow_hash_inco(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismIntegrationContractWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in integration_contract."""
        plg_inco_winnow_rec = PlagiarismIntegrationContractWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_inco_stage=stage,
            jaccard_sim_inco=float(value),
        )
        self._plg_inco_winnow_registry[rec_id] = plg_inco_winnow_rec
        self._plg_inco_winnow_audit.append(f"PLG:inco:WinnowHash:{rec_id}={value:.2f}")
        return plg_inco_winnow_rec

    def entropy_winnow_hash_buckets(self, plg_inco_winnow_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for WinnowHash."""
        if not plg_inco_winnow_points:
            return {"entity": "WinnowHash", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        plg_inco_winnow_lo, plg_inco_winnow_hi = min(plg_inco_winnow_points), max(plg_inco_winnow_points)
        plg_inco_winnow_span = (plg_inco_winnow_hi - plg_inco_winnow_lo) or 1.0
        plg_inco_winnow_hist = [0] * bins
        for plg_inco_winnow_p in plg_inco_winnow_points:
            plg_inco_winnow_bi = min(bins - 1, int(((plg_inco_winnow_p - plg_inco_winnow_lo) / plg_inco_winnow_span) * bins))
            plg_inco_winnow_hist[plg_inco_winnow_bi] += 1
        plg_inco_winnow_tot = float(len(plg_inco_winnow_points))
        plg_inco_winnow_ent = -sum((c / plg_inco_winnow_tot) * math.log2(c / plg_inco_winnow_tot) for c in plg_inco_winnow_hist if c > 0)
        return {
            "entity": "WinnowHash",
            "bins": plg_inco_winnow_hist,
            "entropy": round(plg_inco_winnow_ent, 4),
        }

    def filter_winnow_hash_above_inco(self, min_jaccard_sim: float = 16.0) -> List[PlagiarismIntegrationContractWinnowHashRecord]:
        """Return WinnowHash records in integration_contract where jaccard_sim_inco >= threshold."""
        return [r for r in self._plg_inco_winnow_registry.values() if r.jaccard_sim_inco >= min_jaccard_sim]

    def export_winnow_hash_snapshot_inco(self) -> str:
        """Serialize WinnowHash integration_contract registry state as JSON snapshot."""
        plg_inco_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_inco_stage,
                "jaccard_sim": r.jaccard_sim_inco,
                "score": r.compute_winnow_hash_score_inco(),
            }
            for r in self._plg_inco_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "integration_contract", "entity": "WinnowHash", "rows": plg_inco_winnow_rows}, indent=2)

@dataclass
class PlagiarismIntegrationContractAstFingerprintRecord:
    """API Integration Contract record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_inco_stage: str = "COMPARED"
    kgram_overlap_inco: float = 2.9
    plg_inco_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "inco", "ast_fingerprint"])
    plg_inco_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_inco(self, weight: float = 1.67) -> float:
        """Evaluate inco weighted kgram_overlap score for AstFingerprint."""
        plg_inco_ast_fi_raw = (self.kgram_overlap_inco * weight) + 0.9
        plg_inco_ast_fi_clamped = max(2.0, min(169.0, plg_inco_ast_fi_raw))
        return round(plg_inco_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint integration_contract invariants and kgram_overlap bounds [2.0, 169.0]."""
        plg_inco_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_inco_ast_fi_issues.append("PLG-inco-02: missing ast_fingerprint_id")
        if self.kgram_overlap_inco < 2.0 or self.kgram_overlap_inco > 169.0:
            plg_inco_ast_fi_issues.append(f"PLG-inco-02: kgram_overlap={self.kgram_overlap_inco} outside [2.0, 169.0]")
        if self.plagiarism_inco_stage not in PLG_INTEGRATION_CONTRACT_STATES:
            plg_inco_ast_fi_issues.append(f"PLG-inco-02: invalid stage {self.plagiarism_inco_stage}")
        return len(plg_inco_ast_fi_issues) == 0, plg_inco_ast_fi_issues


class PlagiarismIntegrationContractAstFingerprintProcessor:
    """API Integration Contract processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 169
    PLG_AST_FINGERPRINT_FACTOR = 1.67

    def __init__(self):
        self._plg_inco_ast_fi_registry: Dict[str, PlagiarismIntegrationContractAstFingerprintRecord] = {}
        self._plg_inco_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_inco(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismIntegrationContractAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in integration_contract."""
        plg_inco_ast_fi_rec = PlagiarismIntegrationContractAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_inco_stage=stage,
            kgram_overlap_inco=float(value),
        )
        self._plg_inco_ast_fi_registry[rec_id] = plg_inco_ast_fi_rec
        self._plg_inco_ast_fi_audit.append(f"PLG:inco:AstFingerprint:{rec_id}={value:.2f}")
        return plg_inco_ast_fi_rec

    def evaluate_ast_fingerprint_cohort(self, plg_inco_ast_fi_samples: List[float]) -> Dict[str, Any]:
        """Compute AstFingerprint cohort dispersion and z-score outlier count."""
        if not plg_inco_ast_fi_samples:
            return {"entity": "AstFingerprint", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        plg_inco_ast_fi_scaled = [round((v * self.PLG_AST_FINGERPRINT_FACTOR) + 0.9, 4) for v in plg_inco_ast_fi_samples]
        plg_inco_ast_fi_n = len(plg_inco_ast_fi_scaled)
        plg_inco_ast_fi_mean = sum(plg_inco_ast_fi_scaled) / float(plg_inco_ast_fi_n)
        plg_inco_ast_fi_var = sum((x - plg_inco_ast_fi_mean) ** 2 for x in plg_inco_ast_fi_scaled) / float(plg_inco_ast_fi_n)
        plg_inco_ast_fi_std = math.sqrt(plg_inco_ast_fi_var) or 1e-6
        plg_inco_ast_fi_outliers = sum(1 for x in plg_inco_ast_fi_scaled if abs(x - plg_inco_ast_fi_mean) > 2.0 * plg_inco_ast_fi_std)
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "count": plg_inco_ast_fi_n,
            "mean": round(plg_inco_ast_fi_mean, 4),
            "std_dev": round(plg_inco_ast_fi_std, 4),
            "outliers": plg_inco_ast_fi_outliers,
        }

    def filter_ast_fingerprint_above_inco(self, min_kgram_overlap: float = 5.5) -> List[PlagiarismIntegrationContractAstFingerprintRecord]:
        """Return AstFingerprint records in integration_contract where kgram_overlap_inco >= threshold."""
        return [r for r in self._plg_inco_ast_fi_registry.values() if r.kgram_overlap_inco >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_inco(self) -> str:
        """Serialize AstFingerprint integration_contract registry state as JSON snapshot."""
        plg_inco_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_inco_stage,
                "kgram_overlap": r.kgram_overlap_inco,
                "score": r.compute_ast_fingerprint_score_inco(),
            }
            for r in self._plg_inco_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "integration_contract", "entity": "AstFingerprint", "rows": plg_inco_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismIntegrationContractNgramWindowRecord:
    """API Integration Contract record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_inco_stage: str = "FLAGGED"
    ast_distance_inco: float = 15.3
    plg_inco_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "inco", "ngram_window"])
    plg_inco_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_inco(self, weight: float = 1.84) -> float:
        """Evaluate inco weighted ast_distance score for NgramWindow."""
        plg_inco_ngram__raw = (self.ast_distance_inco * weight) + 2.3
        plg_inco_ngram__clamped = max(13.0, min(198.0, plg_inco_ngram__raw))
        return round(plg_inco_ngram__clamped, 4)

    def validate_ngram_window_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow integration_contract invariants and ast_distance bounds [13.0, 198.0]."""
        plg_inco_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_inco_ngram__issues.append("PLG-inco-03: missing ngram_window_id")
        if self.ast_distance_inco < 13.0 or self.ast_distance_inco > 198.0:
            plg_inco_ngram__issues.append(f"PLG-inco-03: ast_distance={self.ast_distance_inco} outside [13.0, 198.0]")
        if self.plagiarism_inco_stage not in PLG_INTEGRATION_CONTRACT_STATES:
            plg_inco_ngram__issues.append(f"PLG-inco-03: invalid stage {self.plagiarism_inco_stage}")
        return len(plg_inco_ngram__issues) == 0, plg_inco_ngram__issues


class PlagiarismIntegrationContractNgramWindowProcessor:
    """API Integration Contract processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 198
    PLG_NGRAM_WINDOW_FACTOR = 1.84

    def __init__(self):
        self._plg_inco_ngram__registry: Dict[str, PlagiarismIntegrationContractNgramWindowRecord] = {}
        self._plg_inco_ngram__audit: List[str] = []

    def upsert_ngram_window_inco(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismIntegrationContractNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in integration_contract."""
        plg_inco_ngram__rec = PlagiarismIntegrationContractNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_inco_stage=stage,
            ast_distance_inco=float(value),
        )
        self._plg_inco_ngram__registry[rec_id] = plg_inco_ngram__rec
        self._plg_inco_ngram__audit.append(f"PLG:inco:NgramWindow:{rec_id}={value:.2f}")
        return plg_inco_ngram__rec

    def smooth_ngram_window_series(self, plg_inco_ngram__series: List[float], alpha: float = 0.47) -> Dict[str, Any]:
        """Apply exponential smoothing over NgramWindow ast_distance time series."""
        if not plg_inco_ngram__series:
            return {"entity": "NgramWindow", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        plg_inco_ngram__ema = plg_inco_ngram__series[0] * self.PLG_NGRAM_WINDOW_FACTOR
        plg_inco_ngram__prev = plg_inco_ngram__ema
        for plg_inco_ngram__pt in plg_inco_ngram__series[1:]:
            plg_inco_ngram__prev = plg_inco_ngram__ema
            plg_inco_ngram__adj = (plg_inco_ngram__pt * self.PLG_NGRAM_WINDOW_FACTOR) + 2.3
            plg_inco_ngram__ema = (alpha * plg_inco_ngram__adj) + ((1.0 - alpha) * plg_inco_ngram__ema)
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "ema": round(plg_inco_ngram__ema, 4),
            "slope": round(plg_inco_ngram__ema - plg_inco_ngram__prev, 4),
        }

    def filter_ngram_window_above_inco(self, min_ast_distance: float = 20.0) -> List[PlagiarismIntegrationContractNgramWindowRecord]:
        """Return NgramWindow records in integration_contract where ast_distance_inco >= threshold."""
        return [r for r in self._plg_inco_ngram__registry.values() if r.ast_distance_inco >= min_ast_distance]

    def export_ngram_window_snapshot_inco(self) -> str:
        """Serialize NgramWindow integration_contract registry state as JSON snapshot."""
        plg_inco_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_inco_stage,
                "ast_distance": r.ast_distance_inco,
                "score": r.compute_ngram_window_score_inco(),
            }
            for r in self._plg_inco_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "integration_contract", "entity": "NgramWindow", "rows": plg_inco_ngram__rows}, indent=2)

@dataclass
class PlagiarismIntegrationContractSimilarityPairRecord:
    """API Integration Contract record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_inco_stage: str = "CLEARED"
    match_tokens_inco: float = 27.7
    plg_inco_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "inco", "similarity_pair"])
    plg_inco_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_inco(self, weight: float = 1.16) -> float:
        """Evaluate inco weighted match_tokens score for SimilarityPair."""
        plg_inco_simila_raw = (self.match_tokens_inco * weight) + 3.7
        plg_inco_simila_clamped = max(24.0, min(77.0, plg_inco_simila_raw))
        return round(plg_inco_simila_clamped, 4)

    def validate_similarity_pair_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair integration_contract invariants and match_tokens bounds [24.0, 77.0]."""
        plg_inco_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_inco_simila_issues.append("PLG-inco-04: missing similarity_pair_id")
        if self.match_tokens_inco < 24.0 or self.match_tokens_inco > 77.0:
            plg_inco_simila_issues.append(f"PLG-inco-04: match_tokens={self.match_tokens_inco} outside [24.0, 77.0]")
        if self.plagiarism_inco_stage not in PLG_INTEGRATION_CONTRACT_STATES:
            plg_inco_simila_issues.append(f"PLG-inco-04: invalid stage {self.plagiarism_inco_stage}")
        return len(plg_inco_simila_issues) == 0, plg_inco_simila_issues


class PlagiarismIntegrationContractSimilarityPairProcessor:
    """API Integration Contract processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 77
    PLG_SIMILARITY_PAIR_FACTOR = 1.16

    def __init__(self):
        self._plg_inco_simila_registry: Dict[str, PlagiarismIntegrationContractSimilarityPairRecord] = {}
        self._plg_inco_simila_audit: List[str] = []

    def upsert_similarity_pair_inco(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismIntegrationContractSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in integration_contract."""
        plg_inco_simila_rec = PlagiarismIntegrationContractSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_inco_stage=stage,
            match_tokens_inco=float(value),
        )
        self._plg_inco_simila_registry[rec_id] = plg_inco_simila_rec
        self._plg_inco_simila_audit.append(f"PLG:inco:SimilarityPair:{rec_id}={value:.2f}")
        return plg_inco_simila_rec

    def quantiles_similarity_pair_band(self, plg_inco_simila_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SimilarityPair match_tokens."""
        if not plg_inco_simila_values:
            return {"entity": "SimilarityPair", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_inco_simila_sorted = sorted(round(v * self.PLG_SIMILARITY_PAIR_FACTOR + 3.7, 4) for v in plg_inco_simila_values)
        plg_inco_simila_k = len(plg_inco_simila_sorted) - 1
        plg_inco_simila_p25 = plg_inco_simila_sorted[int(0.25 * plg_inco_simila_k)]
        plg_inco_simila_p50 = plg_inco_simila_sorted[int(0.50 * plg_inco_simila_k)]
        plg_inco_simila_p90 = plg_inco_simila_sorted[int(0.90 * plg_inco_simila_k)]
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "p25": plg_inco_simila_p25,
            "p50": plg_inco_simila_p50,
            "p90": plg_inco_simila_p90,
        }

    def filter_similarity_pair_above_inco(self, min_match_tokens: float = 34.5) -> List[PlagiarismIntegrationContractSimilarityPairRecord]:
        """Return SimilarityPair records in integration_contract where match_tokens_inco >= threshold."""
        return [r for r in self._plg_inco_simila_registry.values() if r.match_tokens_inco >= min_match_tokens]

    def export_similarity_pair_snapshot_inco(self) -> str:
        """Serialize SimilarityPair integration_contract registry state as JSON snapshot."""
        plg_inco_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_inco_stage,
                "match_tokens": r.match_tokens_inco,
                "score": r.compute_similarity_pair_score_inco(),
            }
            for r in self._plg_inco_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "integration_contract", "entity": "SimilarityPair", "rows": plg_inco_simila_rows}, indent=2)

@dataclass
class PlagiarismIntegrationContractExclusionMaskRecord:
    """API Integration Contract record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_inco_stage: str = "SCANNED"
    jaccard_sim_inco: float = 10.4
    plg_inco_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "inco", "exclusion_mask"])
    plg_inco_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_inco(self, weight: float = 1.33) -> float:
        """Evaluate inco weighted jaccard_sim score for ExclusionMask."""
        plg_inco_exclus_raw = (self.jaccard_sim_inco * weight) + 0.4
        plg_inco_exclus_clamped = max(10.0, min(106.0, plg_inco_exclus_raw))
        return round(plg_inco_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask integration_contract invariants and jaccard_sim bounds [10.0, 106.0]."""
        plg_inco_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_inco_exclus_issues.append("PLG-inco-05: missing exclusion_mask_id")
        if self.jaccard_sim_inco < 10.0 or self.jaccard_sim_inco > 106.0:
            plg_inco_exclus_issues.append(f"PLG-inco-05: jaccard_sim={self.jaccard_sim_inco} outside [10.0, 106.0]")
        if self.plagiarism_inco_stage not in PLG_INTEGRATION_CONTRACT_STATES:
            plg_inco_exclus_issues.append(f"PLG-inco-05: invalid stage {self.plagiarism_inco_stage}")
        return len(plg_inco_exclus_issues) == 0, plg_inco_exclus_issues


class PlagiarismIntegrationContractExclusionMaskProcessor:
    """API Integration Contract processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 106
    PLG_EXCLUSION_MASK_FACTOR = 1.33

    def __init__(self):
        self._plg_inco_exclus_registry: Dict[str, PlagiarismIntegrationContractExclusionMaskRecord] = {}
        self._plg_inco_exclus_audit: List[str] = []

    def upsert_exclusion_mask_inco(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismIntegrationContractExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in integration_contract."""
        plg_inco_exclus_rec = PlagiarismIntegrationContractExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_inco_stage=stage,
            jaccard_sim_inco=float(value),
        )
        self._plg_inco_exclus_registry[rec_id] = plg_inco_exclus_rec
        self._plg_inco_exclus_audit.append(f"PLG:inco:ExclusionMask:{rec_id}={value:.2f}")
        return plg_inco_exclus_rec

    def audit_exclusion_mask_drift(self, plg_inco_exclus_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExclusionMask threshold drift and integrity digest."""
        plg_inco_exclus_breaches = [x for x in plg_inco_exclus_obs if x < 10.0 or x > 106.0]
        plg_inco_exclus_digest_src = f"PLG:inco:ExclusionMask:{len(plg_inco_exclus_obs)}:{len(plg_inco_exclus_breaches)}"
        plg_inco_exclus_digest = hashlib.sha256(plg_inco_exclus_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_inco_exclus_ratio = round(len(plg_inco_exclus_breaches) / float(len(plg_inco_exclus_obs)), 4) if plg_inco_exclus_obs else 0.0
        return {
            "entity": "ExclusionMask",
            "total": len(plg_inco_exclus_obs),
            "breaches": len(plg_inco_exclus_breaches),
            "breach_ratio": plg_inco_exclus_ratio,
            "digest": plg_inco_exclus_digest,
        }

    def filter_exclusion_mask_above_inco(self, min_jaccard_sim: float = 24.0) -> List[PlagiarismIntegrationContractExclusionMaskRecord]:
        """Return ExclusionMask records in integration_contract where jaccard_sim_inco >= threshold."""
        return [r for r in self._plg_inco_exclus_registry.values() if r.jaccard_sim_inco >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_inco(self) -> str:
        """Serialize ExclusionMask integration_contract registry state as JSON snapshot."""
        plg_inco_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_inco_stage,
                "jaccard_sim": r.jaccard_sim_inco,
                "score": r.compute_exclusion_mask_score_inco(),
            }
            for r in self._plg_inco_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "integration_contract", "entity": "ExclusionMask", "rows": plg_inco_exclus_rows}, indent=2)

@dataclass
class PlagiarismIntegrationContractCaseReportRecord:
    """API Integration Contract record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_inco_stage: str = "COMPARED"
    kgram_overlap_inco: float = 22.8
    plg_inco_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "inco", "case_report"])
    plg_inco_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_inco(self, weight: float = 1.5) -> float:
        """Evaluate inco weighted kgram_overlap score for CaseReport."""
        plg_inco_case_r_raw = (self.kgram_overlap_inco * weight) + 1.8
        plg_inco_case_r_clamped = max(21.0, min(135.0, plg_inco_case_r_raw))
        return round(plg_inco_case_r_clamped, 4)

    def validate_case_report_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport integration_contract invariants and kgram_overlap bounds [21.0, 135.0]."""
        plg_inco_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_inco_case_r_issues.append("PLG-inco-06: missing case_report_id")
        if self.kgram_overlap_inco < 21.0 or self.kgram_overlap_inco > 135.0:
            plg_inco_case_r_issues.append(f"PLG-inco-06: kgram_overlap={self.kgram_overlap_inco} outside [21.0, 135.0]")
        if self.plagiarism_inco_stage not in PLG_INTEGRATION_CONTRACT_STATES:
            plg_inco_case_r_issues.append(f"PLG-inco-06: invalid stage {self.plagiarism_inco_stage}")
        return len(plg_inco_case_r_issues) == 0, plg_inco_case_r_issues


class PlagiarismIntegrationContractCaseReportProcessor:
    """API Integration Contract processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 135
    PLG_CASE_REPORT_FACTOR = 1.5

    def __init__(self):
        self._plg_inco_case_r_registry: Dict[str, PlagiarismIntegrationContractCaseReportRecord] = {}
        self._plg_inco_case_r_audit: List[str] = []

    def upsert_case_report_inco(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismIntegrationContractCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in integration_contract."""
        plg_inco_case_r_rec = PlagiarismIntegrationContractCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_inco_stage=stage,
            kgram_overlap_inco=float(value),
        )
        self._plg_inco_case_r_registry[rec_id] = plg_inco_case_r_rec
        self._plg_inco_case_r_audit.append(f"PLG:inco:CaseReport:{rec_id}={value:.2f}")
        return plg_inco_case_r_rec

    def entropy_case_report_buckets(self, plg_inco_case_r_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CaseReport."""
        if not plg_inco_case_r_points:
            return {"entity": "CaseReport", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        plg_inco_case_r_lo, plg_inco_case_r_hi = min(plg_inco_case_r_points), max(plg_inco_case_r_points)
        plg_inco_case_r_span = (plg_inco_case_r_hi - plg_inco_case_r_lo) or 1.0
        plg_inco_case_r_hist = [0] * bins
        for plg_inco_case_r_p in plg_inco_case_r_points:
            plg_inco_case_r_bi = min(bins - 1, int(((plg_inco_case_r_p - plg_inco_case_r_lo) / plg_inco_case_r_span) * bins))
            plg_inco_case_r_hist[plg_inco_case_r_bi] += 1
        plg_inco_case_r_tot = float(len(plg_inco_case_r_points))
        plg_inco_case_r_ent = -sum((c / plg_inco_case_r_tot) * math.log2(c / plg_inco_case_r_tot) for c in plg_inco_case_r_hist if c > 0)
        return {
            "entity": "CaseReport",
            "bins": plg_inco_case_r_hist,
            "entropy": round(plg_inco_case_r_ent, 4),
        }

    def filter_case_report_above_inco(self, min_kgram_overlap: float = 38.5) -> List[PlagiarismIntegrationContractCaseReportRecord]:
        """Return CaseReport records in integration_contract where kgram_overlap_inco >= threshold."""
        return [r for r in self._plg_inco_case_r_registry.values() if r.kgram_overlap_inco >= min_kgram_overlap]

    def export_case_report_snapshot_inco(self) -> str:
        """Serialize CaseReport integration_contract registry state as JSON snapshot."""
        plg_inco_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_inco_stage,
                "kgram_overlap": r.kgram_overlap_inco,
                "score": r.compute_case_report_score_inco(),
            }
            for r in self._plg_inco_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "integration_contract", "entity": "CaseReport", "rows": plg_inco_case_r_rows}, indent=2)
