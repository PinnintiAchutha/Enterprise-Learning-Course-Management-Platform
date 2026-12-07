"""Enterprise LMS Plagiarism: Transaction & Rollback Manager.

Domain Code: PLG | Module: plagiarism.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_TRANSACTION_MANAGER_VERSION = "2.6.1"
PLG_TRANSACTION_MANAGER_SEED = 271
PLG_TRANSACTION_MANAGER_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_TRANSACTION_MANAGER_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismTransactionManagerDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.46
    kgram_overlap: float = 1.05
    ast_distance: float = 11.0
    match_tokens: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_transaction_manager_271"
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

class PlagiarismTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Plagiarism (PLG)."""

    def __init__(self):
        self._plagiarism_locks: Dict[str, str] = {}
        self._plagiarism_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_winnow_hash_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on WinnowHash resource_key for tx_id."""
        holder = self._plagiarism_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._plagiarism_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._plagiarism_journal)
        return True

    def record_ast_fingerprint_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._plagiarism_journal.append((tx_id, key, dict(previous_state)))

    def rollback_ast_fingerprint(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo AstFingerprint mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._plagiarism_journal) > mark:
            j_tx, j_key, prev = self._plagiarism_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._plagiarism_locks.items() if v == tx_id]:
            del self._plagiarism_locks[rk]
        return reverted

@dataclass
class PlagiarismTransactionManagerWinnowHashRecord:
    """Transaction & Rollback Manager record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_trma_stage: str = "SCANNED"
    jaccard_sim_trma: float = 23.4
    plg_trma_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "trma", "winnow_hash"])
    plg_trma_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_trma(self, weight: float = 1.16) -> float:
        """Evaluate trma weighted jaccard_sim score for WinnowHash."""
        plg_trma_winnow_raw = (self.jaccard_sim_trma * weight) + 1.4
        plg_trma_winnow_clamped = max(22.0, min(171.0, plg_trma_winnow_raw))
        return round(plg_trma_winnow_clamped, 4)

    def validate_winnow_hash_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash transaction_manager invariants and jaccard_sim bounds [22.0, 171.0]."""
        plg_trma_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_trma_winnow_issues.append("PLG-trma-01: missing winnow_hash_id")
        if self.jaccard_sim_trma < 22.0 or self.jaccard_sim_trma > 171.0:
            plg_trma_winnow_issues.append(f"PLG-trma-01: jaccard_sim={self.jaccard_sim_trma} outside [22.0, 171.0]")
        if self.plagiarism_trma_stage not in PLG_TRANSACTION_MANAGER_STATES:
            plg_trma_winnow_issues.append(f"PLG-trma-01: invalid stage {self.plagiarism_trma_stage}")
        return len(plg_trma_winnow_issues) == 0, plg_trma_winnow_issues


class PlagiarismTransactionManagerWinnowHashProcessor:
    """Transaction & Rollback Manager processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 171
    PLG_WINNOW_HASH_FACTOR = 1.16

    def __init__(self):
        self._plg_trma_winnow_registry: Dict[str, PlagiarismTransactionManagerWinnowHashRecord] = {}
        self._plg_trma_winnow_audit: List[str] = []

    def upsert_winnow_hash_trma(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismTransactionManagerWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in transaction_manager."""
        plg_trma_winnow_rec = PlagiarismTransactionManagerWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_trma_stage=stage,
            jaccard_sim_trma=float(value),
        )
        self._plg_trma_winnow_registry[rec_id] = plg_trma_winnow_rec
        self._plg_trma_winnow_audit.append(f"PLG:trma:WinnowHash:{rec_id}={value:.2f}")
        return plg_trma_winnow_rec

    def quantiles_winnow_hash_band(self, plg_trma_winnow_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WinnowHash jaccard_sim."""
        if not plg_trma_winnow_values:
            return {"entity": "WinnowHash", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_trma_winnow_sorted = sorted(round(v * self.PLG_WINNOW_HASH_FACTOR + 1.4, 4) for v in plg_trma_winnow_values)
        plg_trma_winnow_k = len(plg_trma_winnow_sorted) - 1
        plg_trma_winnow_p25 = plg_trma_winnow_sorted[int(0.25 * plg_trma_winnow_k)]
        plg_trma_winnow_p50 = plg_trma_winnow_sorted[int(0.50 * plg_trma_winnow_k)]
        plg_trma_winnow_p90 = plg_trma_winnow_sorted[int(0.90 * plg_trma_winnow_k)]
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "p25": plg_trma_winnow_p25,
            "p50": plg_trma_winnow_p50,
            "p90": plg_trma_winnow_p90,
        }

    def filter_winnow_hash_above_trma(self, min_jaccard_sim: float = 22.0) -> List[PlagiarismTransactionManagerWinnowHashRecord]:
        """Return WinnowHash records in transaction_manager where jaccard_sim_trma >= threshold."""
        return [r for r in self._plg_trma_winnow_registry.values() if r.jaccard_sim_trma >= min_jaccard_sim]

    def export_winnow_hash_snapshot_trma(self) -> str:
        """Serialize WinnowHash transaction_manager registry state as JSON snapshot."""
        plg_trma_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_trma_stage,
                "jaccard_sim": r.jaccard_sim_trma,
                "score": r.compute_winnow_hash_score_trma(),
            }
            for r in self._plg_trma_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "transaction_manager", "entity": "WinnowHash", "rows": plg_trma_winnow_rows}, indent=2)

@dataclass
class PlagiarismTransactionManagerAstFingerprintRecord:
    """Transaction & Rollback Manager record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_trma_stage: str = "COMPARED"
    kgram_overlap_trma: float = 8.3
    plg_trma_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "trma", "ast_fingerprint"])
    plg_trma_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_trma(self, weight: float = 1.33) -> float:
        """Evaluate trma weighted kgram_overlap score for AstFingerprint."""
        plg_trma_ast_fi_raw = (self.kgram_overlap_trma * weight) + 0.3
        plg_trma_ast_fi_clamped = max(8.0, min(50.0, plg_trma_ast_fi_raw))
        return round(plg_trma_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint transaction_manager invariants and kgram_overlap bounds [8.0, 50.0]."""
        plg_trma_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_trma_ast_fi_issues.append("PLG-trma-02: missing ast_fingerprint_id")
        if self.kgram_overlap_trma < 8.0 or self.kgram_overlap_trma > 50.0:
            plg_trma_ast_fi_issues.append(f"PLG-trma-02: kgram_overlap={self.kgram_overlap_trma} outside [8.0, 50.0]")
        if self.plagiarism_trma_stage not in PLG_TRANSACTION_MANAGER_STATES:
            plg_trma_ast_fi_issues.append(f"PLG-trma-02: invalid stage {self.plagiarism_trma_stage}")
        return len(plg_trma_ast_fi_issues) == 0, plg_trma_ast_fi_issues


class PlagiarismTransactionManagerAstFingerprintProcessor:
    """Transaction & Rollback Manager processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 50
    PLG_AST_FINGERPRINT_FACTOR = 1.33

    def __init__(self):
        self._plg_trma_ast_fi_registry: Dict[str, PlagiarismTransactionManagerAstFingerprintRecord] = {}
        self._plg_trma_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_trma(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismTransactionManagerAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in transaction_manager."""
        plg_trma_ast_fi_rec = PlagiarismTransactionManagerAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_trma_stage=stage,
            kgram_overlap_trma=float(value),
        )
        self._plg_trma_ast_fi_registry[rec_id] = plg_trma_ast_fi_rec
        self._plg_trma_ast_fi_audit.append(f"PLG:trma:AstFingerprint:{rec_id}={value:.2f}")
        return plg_trma_ast_fi_rec

    def audit_ast_fingerprint_drift(self, plg_trma_ast_fi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AstFingerprint threshold drift and integrity digest."""
        plg_trma_ast_fi_breaches = [x for x in plg_trma_ast_fi_obs if x < 8.0 or x > 50.0]
        plg_trma_ast_fi_digest_src = f"PLG:trma:AstFingerprint:{len(plg_trma_ast_fi_obs)}:{len(plg_trma_ast_fi_breaches)}"
        plg_trma_ast_fi_digest = hashlib.sha256(plg_trma_ast_fi_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_trma_ast_fi_ratio = round(len(plg_trma_ast_fi_breaches) / float(len(plg_trma_ast_fi_obs)), 4) if plg_trma_ast_fi_obs else 0.0
        return {
            "entity": "AstFingerprint",
            "total": len(plg_trma_ast_fi_obs),
            "breaches": len(plg_trma_ast_fi_breaches),
            "breach_ratio": plg_trma_ast_fi_ratio,
            "digest": plg_trma_ast_fi_digest,
        }

    def filter_ast_fingerprint_above_trma(self, min_kgram_overlap: float = 11.5) -> List[PlagiarismTransactionManagerAstFingerprintRecord]:
        """Return AstFingerprint records in transaction_manager where kgram_overlap_trma >= threshold."""
        return [r for r in self._plg_trma_ast_fi_registry.values() if r.kgram_overlap_trma >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_trma(self) -> str:
        """Serialize AstFingerprint transaction_manager registry state as JSON snapshot."""
        plg_trma_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_trma_stage,
                "kgram_overlap": r.kgram_overlap_trma,
                "score": r.compute_ast_fingerprint_score_trma(),
            }
            for r in self._plg_trma_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "transaction_manager", "entity": "AstFingerprint", "rows": plg_trma_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismTransactionManagerNgramWindowRecord:
    """Transaction & Rollback Manager record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_trma_stage: str = "FLAGGED"
    ast_distance_trma: float = 22.9
    plg_trma_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "trma", "ngram_window"])
    plg_trma_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_trma(self, weight: float = 1.5) -> float:
        """Evaluate trma weighted ast_distance score for NgramWindow."""
        plg_trma_ngram__raw = (self.ast_distance_trma * weight) + 3.9
        plg_trma_ngram__clamped = max(19.0, min(79.0, plg_trma_ngram__raw))
        return round(plg_trma_ngram__clamped, 4)

    def validate_ngram_window_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow transaction_manager invariants and ast_distance bounds [19.0, 79.0]."""
        plg_trma_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_trma_ngram__issues.append("PLG-trma-03: missing ngram_window_id")
        if self.ast_distance_trma < 19.0 or self.ast_distance_trma > 79.0:
            plg_trma_ngram__issues.append(f"PLG-trma-03: ast_distance={self.ast_distance_trma} outside [19.0, 79.0]")
        if self.plagiarism_trma_stage not in PLG_TRANSACTION_MANAGER_STATES:
            plg_trma_ngram__issues.append(f"PLG-trma-03: invalid stage {self.plagiarism_trma_stage}")
        return len(plg_trma_ngram__issues) == 0, plg_trma_ngram__issues


class PlagiarismTransactionManagerNgramWindowProcessor:
    """Transaction & Rollback Manager processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 79
    PLG_NGRAM_WINDOW_FACTOR = 1.5

    def __init__(self):
        self._plg_trma_ngram__registry: Dict[str, PlagiarismTransactionManagerNgramWindowRecord] = {}
        self._plg_trma_ngram__audit: List[str] = []

    def upsert_ngram_window_trma(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismTransactionManagerNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in transaction_manager."""
        plg_trma_ngram__rec = PlagiarismTransactionManagerNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_trma_stage=stage,
            ast_distance_trma=float(value),
        )
        self._plg_trma_ngram__registry[rec_id] = plg_trma_ngram__rec
        self._plg_trma_ngram__audit.append(f"PLG:trma:NgramWindow:{rec_id}={value:.2f}")
        return plg_trma_ngram__rec

    def entropy_ngram_window_buckets(self, plg_trma_ngram__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for NgramWindow."""
        if not plg_trma_ngram__points:
            return {"entity": "NgramWindow", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        plg_trma_ngram__lo, plg_trma_ngram__hi = min(plg_trma_ngram__points), max(plg_trma_ngram__points)
        plg_trma_ngram__span = (plg_trma_ngram__hi - plg_trma_ngram__lo) or 1.0
        plg_trma_ngram__hist = [0] * bins
        for plg_trma_ngram__p in plg_trma_ngram__points:
            plg_trma_ngram__bi = min(bins - 1, int(((plg_trma_ngram__p - plg_trma_ngram__lo) / plg_trma_ngram__span) * bins))
            plg_trma_ngram__hist[plg_trma_ngram__bi] += 1
        plg_trma_ngram__tot = float(len(plg_trma_ngram__points))
        plg_trma_ngram__ent = -sum((c / plg_trma_ngram__tot) * math.log2(c / plg_trma_ngram__tot) for c in plg_trma_ngram__hist if c > 0)
        return {
            "entity": "NgramWindow",
            "bins": plg_trma_ngram__hist,
            "entropy": round(plg_trma_ngram__ent, 4),
        }

    def filter_ngram_window_above_trma(self, min_ast_distance: float = 26.0) -> List[PlagiarismTransactionManagerNgramWindowRecord]:
        """Return NgramWindow records in transaction_manager where ast_distance_trma >= threshold."""
        return [r for r in self._plg_trma_ngram__registry.values() if r.ast_distance_trma >= min_ast_distance]

    def export_ngram_window_snapshot_trma(self) -> str:
        """Serialize NgramWindow transaction_manager registry state as JSON snapshot."""
        plg_trma_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_trma_stage,
                "ast_distance": r.ast_distance_trma,
                "score": r.compute_ngram_window_score_trma(),
            }
            for r in self._plg_trma_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "transaction_manager", "entity": "NgramWindow", "rows": plg_trma_ngram__rows}, indent=2)

@dataclass
class PlagiarismTransactionManagerSimilarityPairRecord:
    """Transaction & Rollback Manager record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_trma_stage: str = "CLEARED"
    match_tokens_trma: float = 7.8
    plg_trma_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "trma", "similarity_pair"])
    plg_trma_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_trma(self, weight: float = 1.67) -> float:
        """Evaluate trma weighted match_tokens score for SimilarityPair."""
        plg_trma_simila_raw = (self.match_tokens_trma * weight) + 2.8
        plg_trma_simila_clamped = max(5.0, min(108.0, plg_trma_simila_raw))
        return round(plg_trma_simila_clamped, 4)

    def validate_similarity_pair_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair transaction_manager invariants and match_tokens bounds [5.0, 108.0]."""
        plg_trma_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_trma_simila_issues.append("PLG-trma-04: missing similarity_pair_id")
        if self.match_tokens_trma < 5.0 or self.match_tokens_trma > 108.0:
            plg_trma_simila_issues.append(f"PLG-trma-04: match_tokens={self.match_tokens_trma} outside [5.0, 108.0]")
        if self.plagiarism_trma_stage not in PLG_TRANSACTION_MANAGER_STATES:
            plg_trma_simila_issues.append(f"PLG-trma-04: invalid stage {self.plagiarism_trma_stage}")
        return len(plg_trma_simila_issues) == 0, plg_trma_simila_issues


class PlagiarismTransactionManagerSimilarityPairProcessor:
    """Transaction & Rollback Manager processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 108
    PLG_SIMILARITY_PAIR_FACTOR = 1.67

    def __init__(self):
        self._plg_trma_simila_registry: Dict[str, PlagiarismTransactionManagerSimilarityPairRecord] = {}
        self._plg_trma_simila_audit: List[str] = []

    def upsert_similarity_pair_trma(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismTransactionManagerSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in transaction_manager."""
        plg_trma_simila_rec = PlagiarismTransactionManagerSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_trma_stage=stage,
            match_tokens_trma=float(value),
        )
        self._plg_trma_simila_registry[rec_id] = plg_trma_simila_rec
        self._plg_trma_simila_audit.append(f"PLG:trma:SimilarityPair:{rec_id}={value:.2f}")
        return plg_trma_simila_rec

    def evaluate_similarity_pair_cohort(self, plg_trma_simila_samples: List[float]) -> Dict[str, Any]:
        """Compute SimilarityPair cohort dispersion and z-score outlier count."""
        if not plg_trma_simila_samples:
            return {"entity": "SimilarityPair", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        plg_trma_simila_scaled = [round((v * self.PLG_SIMILARITY_PAIR_FACTOR) + 2.8, 4) for v in plg_trma_simila_samples]
        plg_trma_simila_n = len(plg_trma_simila_scaled)
        plg_trma_simila_mean = sum(plg_trma_simila_scaled) / float(plg_trma_simila_n)
        plg_trma_simila_var = sum((x - plg_trma_simila_mean) ** 2 for x in plg_trma_simila_scaled) / float(plg_trma_simila_n)
        plg_trma_simila_std = math.sqrt(plg_trma_simila_var) or 1e-6
        plg_trma_simila_outliers = sum(1 for x in plg_trma_simila_scaled if abs(x - plg_trma_simila_mean) > 2.0 * plg_trma_simila_std)
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "count": plg_trma_simila_n,
            "mean": round(plg_trma_simila_mean, 4),
            "std_dev": round(plg_trma_simila_std, 4),
            "outliers": plg_trma_simila_outliers,
        }

    def filter_similarity_pair_above_trma(self, min_match_tokens: float = 15.5) -> List[PlagiarismTransactionManagerSimilarityPairRecord]:
        """Return SimilarityPair records in transaction_manager where match_tokens_trma >= threshold."""
        return [r for r in self._plg_trma_simila_registry.values() if r.match_tokens_trma >= min_match_tokens]

    def export_similarity_pair_snapshot_trma(self) -> str:
        """Serialize SimilarityPair transaction_manager registry state as JSON snapshot."""
        plg_trma_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_trma_stage,
                "match_tokens": r.match_tokens_trma,
                "score": r.compute_similarity_pair_score_trma(),
            }
            for r in self._plg_trma_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "transaction_manager", "entity": "SimilarityPair", "rows": plg_trma_simila_rows}, indent=2)

@dataclass
class PlagiarismTransactionManagerExclusionMaskRecord:
    """Transaction & Rollback Manager record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_trma_stage: str = "SCANNED"
    jaccard_sim_trma: float = 17.7
    plg_trma_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "trma", "exclusion_mask"])
    plg_trma_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_trma(self, weight: float = 1.84) -> float:
        """Evaluate trma weighted jaccard_sim score for ExclusionMask."""
        plg_trma_exclus_raw = (self.jaccard_sim_trma * weight) + 1.7
        plg_trma_exclus_clamped = max(16.0, min(137.0, plg_trma_exclus_raw))
        return round(plg_trma_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask transaction_manager invariants and jaccard_sim bounds [16.0, 137.0]."""
        plg_trma_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_trma_exclus_issues.append("PLG-trma-05: missing exclusion_mask_id")
        if self.jaccard_sim_trma < 16.0 or self.jaccard_sim_trma > 137.0:
            plg_trma_exclus_issues.append(f"PLG-trma-05: jaccard_sim={self.jaccard_sim_trma} outside [16.0, 137.0]")
        if self.plagiarism_trma_stage not in PLG_TRANSACTION_MANAGER_STATES:
            plg_trma_exclus_issues.append(f"PLG-trma-05: invalid stage {self.plagiarism_trma_stage}")
        return len(plg_trma_exclus_issues) == 0, plg_trma_exclus_issues


class PlagiarismTransactionManagerExclusionMaskProcessor:
    """Transaction & Rollback Manager processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 137
    PLG_EXCLUSION_MASK_FACTOR = 1.84

    def __init__(self):
        self._plg_trma_exclus_registry: Dict[str, PlagiarismTransactionManagerExclusionMaskRecord] = {}
        self._plg_trma_exclus_audit: List[str] = []

    def upsert_exclusion_mask_trma(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismTransactionManagerExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in transaction_manager."""
        plg_trma_exclus_rec = PlagiarismTransactionManagerExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_trma_stage=stage,
            jaccard_sim_trma=float(value),
        )
        self._plg_trma_exclus_registry[rec_id] = plg_trma_exclus_rec
        self._plg_trma_exclus_audit.append(f"PLG:trma:ExclusionMask:{rec_id}={value:.2f}")
        return plg_trma_exclus_rec

    def smooth_exclusion_mask_series(self, plg_trma_exclus_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over ExclusionMask jaccard_sim time series."""
        if not plg_trma_exclus_series:
            return {"entity": "ExclusionMask", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        plg_trma_exclus_ema = plg_trma_exclus_series[0] * self.PLG_EXCLUSION_MASK_FACTOR
        plg_trma_exclus_prev = plg_trma_exclus_ema
        for plg_trma_exclus_pt in plg_trma_exclus_series[1:]:
            plg_trma_exclus_prev = plg_trma_exclus_ema
            plg_trma_exclus_adj = (plg_trma_exclus_pt * self.PLG_EXCLUSION_MASK_FACTOR) + 1.7
            plg_trma_exclus_ema = (alpha * plg_trma_exclus_adj) + ((1.0 - alpha) * plg_trma_exclus_ema)
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "ema": round(plg_trma_exclus_ema, 4),
            "slope": round(plg_trma_exclus_ema - plg_trma_exclus_prev, 4),
        }

    def filter_exclusion_mask_above_trma(self, min_jaccard_sim: float = 30.0) -> List[PlagiarismTransactionManagerExclusionMaskRecord]:
        """Return ExclusionMask records in transaction_manager where jaccard_sim_trma >= threshold."""
        return [r for r in self._plg_trma_exclus_registry.values() if r.jaccard_sim_trma >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_trma(self) -> str:
        """Serialize ExclusionMask transaction_manager registry state as JSON snapshot."""
        plg_trma_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_trma_stage,
                "jaccard_sim": r.jaccard_sim_trma,
                "score": r.compute_exclusion_mask_score_trma(),
            }
            for r in self._plg_trma_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "transaction_manager", "entity": "ExclusionMask", "rows": plg_trma_exclus_rows}, indent=2)

@dataclass
class PlagiarismTransactionManagerCaseReportRecord:
    """Transaction & Rollback Manager record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_trma_stage: str = "COMPARED"
    kgram_overlap_trma: float = 2.6
    plg_trma_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "trma", "case_report"])
    plg_trma_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_trma(self, weight: float = 1.16) -> float:
        """Evaluate trma weighted kgram_overlap score for CaseReport."""
        plg_trma_case_r_raw = (self.kgram_overlap_trma * weight) + 0.6
        plg_trma_case_r_clamped = max(2.0, min(166.0, plg_trma_case_r_raw))
        return round(plg_trma_case_r_clamped, 4)

    def validate_case_report_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport transaction_manager invariants and kgram_overlap bounds [2.0, 166.0]."""
        plg_trma_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_trma_case_r_issues.append("PLG-trma-06: missing case_report_id")
        if self.kgram_overlap_trma < 2.0 or self.kgram_overlap_trma > 166.0:
            plg_trma_case_r_issues.append(f"PLG-trma-06: kgram_overlap={self.kgram_overlap_trma} outside [2.0, 166.0]")
        if self.plagiarism_trma_stage not in PLG_TRANSACTION_MANAGER_STATES:
            plg_trma_case_r_issues.append(f"PLG-trma-06: invalid stage {self.plagiarism_trma_stage}")
        return len(plg_trma_case_r_issues) == 0, plg_trma_case_r_issues


class PlagiarismTransactionManagerCaseReportProcessor:
    """Transaction & Rollback Manager processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 166
    PLG_CASE_REPORT_FACTOR = 1.16

    def __init__(self):
        self._plg_trma_case_r_registry: Dict[str, PlagiarismTransactionManagerCaseReportRecord] = {}
        self._plg_trma_case_r_audit: List[str] = []

    def upsert_case_report_trma(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismTransactionManagerCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in transaction_manager."""
        plg_trma_case_r_rec = PlagiarismTransactionManagerCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_trma_stage=stage,
            kgram_overlap_trma=float(value),
        )
        self._plg_trma_case_r_registry[rec_id] = plg_trma_case_r_rec
        self._plg_trma_case_r_audit.append(f"PLG:trma:CaseReport:{rec_id}={value:.2f}")
        return plg_trma_case_r_rec

    def quantiles_case_report_band(self, plg_trma_case_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CaseReport kgram_overlap."""
        if not plg_trma_case_r_values:
            return {"entity": "CaseReport", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_trma_case_r_sorted = sorted(round(v * self.PLG_CASE_REPORT_FACTOR + 0.6, 4) for v in plg_trma_case_r_values)
        plg_trma_case_r_k = len(plg_trma_case_r_sorted) - 1
        plg_trma_case_r_p25 = plg_trma_case_r_sorted[int(0.25 * plg_trma_case_r_k)]
        plg_trma_case_r_p50 = plg_trma_case_r_sorted[int(0.50 * plg_trma_case_r_k)]
        plg_trma_case_r_p90 = plg_trma_case_r_sorted[int(0.90 * plg_trma_case_r_k)]
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "p25": plg_trma_case_r_p25,
            "p50": plg_trma_case_r_p50,
            "p90": plg_trma_case_r_p90,
        }

    def filter_case_report_above_trma(self, min_kgram_overlap: float = 19.5) -> List[PlagiarismTransactionManagerCaseReportRecord]:
        """Return CaseReport records in transaction_manager where kgram_overlap_trma >= threshold."""
        return [r for r in self._plg_trma_case_r_registry.values() if r.kgram_overlap_trma >= min_kgram_overlap]

    def export_case_report_snapshot_trma(self) -> str:
        """Serialize CaseReport transaction_manager registry state as JSON snapshot."""
        plg_trma_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_trma_stage,
                "kgram_overlap": r.kgram_overlap_trma,
                "score": r.compute_case_report_score_trma(),
            }
            for r in self._plg_trma_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "transaction_manager", "entity": "CaseReport", "rows": plg_trma_case_r_rows}, indent=2)
