"""Enterprise LMS Plagiarism: Alert & Notification Dispatcher.

Domain Code: PLG | Module: plagiarism.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
PLG_NOTIFICATION_DISPATCHER_SEED = 376
PLG_NOTIFICATION_DISPATCHER_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_NOTIFICATION_DISPATCHER_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismNotificationDispatcherDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.51
    kgram_overlap: float = 1.8
    ast_distance: float = 26.0
    match_tokens: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_notification_dispatcher_376"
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

class PlagiarismNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 476):
        self.capacity = capacity
        self._plagiarism_notification_dispatcher_items: Dict[str, PlagiarismNotificationDispatcherDescriptor] = {}
        self._plagiarism_notification_dispatcher_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismNotificationDispatcherDescriptor) -> PlagiarismNotificationDispatcherDescriptor:
        """Register WinnowHash descriptor inside Plagiarism notification_dispatcher."""
        uid = item.plagiarism_uid
        self._plagiarism_notification_dispatcher_items[uid] = item
        self._plagiarism_notification_dispatcher_events.append(f"PLG:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_notification_dispatcher_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "notification_dispatcher", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismNotificationDispatcherWinnowHashRecord:
    """Alert & Notification Dispatcher record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_nodi_stage: str = "SCANNED"
    jaccard_sim_nodi: float = 2.0
    plg_nodi_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "nodi", "winnow_hash"])
    plg_nodi_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_nodi(self, weight: float = 1.36) -> float:
        """Evaluate nodi weighted jaccard_sim score for WinnowHash."""
        plg_nodi_winnow_raw = (self.jaccard_sim_nodi * weight) + 0.0
        plg_nodi_winnow_clamped = max(2.0, min(126.0, plg_nodi_winnow_raw))
        return round(plg_nodi_winnow_clamped, 4)

    def validate_winnow_hash_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash notification_dispatcher invariants and jaccard_sim bounds [2.0, 126.0]."""
        plg_nodi_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_nodi_winnow_issues.append("PLG-nodi-01: missing winnow_hash_id")
        if self.jaccard_sim_nodi < 2.0 or self.jaccard_sim_nodi > 126.0:
            plg_nodi_winnow_issues.append(f"PLG-nodi-01: jaccard_sim={self.jaccard_sim_nodi} outside [2.0, 126.0]")
        if self.plagiarism_nodi_stage not in PLG_NOTIFICATION_DISPATCHER_STATES:
            plg_nodi_winnow_issues.append(f"PLG-nodi-01: invalid stage {self.plagiarism_nodi_stage}")
        return len(plg_nodi_winnow_issues) == 0, plg_nodi_winnow_issues


class PlagiarismNotificationDispatcherWinnowHashProcessor:
    """Alert & Notification Dispatcher processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 126
    PLG_WINNOW_HASH_FACTOR = 1.36

    def __init__(self):
        self._plg_nodi_winnow_registry: Dict[str, PlagiarismNotificationDispatcherWinnowHashRecord] = {}
        self._plg_nodi_winnow_audit: List[str] = []

    def upsert_winnow_hash_nodi(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismNotificationDispatcherWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in notification_dispatcher."""
        plg_nodi_winnow_rec = PlagiarismNotificationDispatcherWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_nodi_stage=stage,
            jaccard_sim_nodi=float(value),
        )
        self._plg_nodi_winnow_registry[rec_id] = plg_nodi_winnow_rec
        self._plg_nodi_winnow_audit.append(f"PLG:nodi:WinnowHash:{rec_id}={value:.2f}")
        return plg_nodi_winnow_rec

    def quantiles_winnow_hash_band(self, plg_nodi_winnow_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WinnowHash jaccard_sim."""
        if not plg_nodi_winnow_values:
            return {"entity": "WinnowHash", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_nodi_winnow_sorted = sorted(round(v * self.PLG_WINNOW_HASH_FACTOR + 0.0, 4) for v in plg_nodi_winnow_values)
        plg_nodi_winnow_k = len(plg_nodi_winnow_sorted) - 1
        plg_nodi_winnow_p25 = plg_nodi_winnow_sorted[int(0.25 * plg_nodi_winnow_k)]
        plg_nodi_winnow_p50 = plg_nodi_winnow_sorted[int(0.50 * plg_nodi_winnow_k)]
        plg_nodi_winnow_p90 = plg_nodi_winnow_sorted[int(0.90 * plg_nodi_winnow_k)]
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "p25": plg_nodi_winnow_p25,
            "p50": plg_nodi_winnow_p50,
            "p90": plg_nodi_winnow_p90,
        }

    def filter_winnow_hash_above_nodi(self, min_jaccard_sim: float = 2.0) -> List[PlagiarismNotificationDispatcherWinnowHashRecord]:
        """Return WinnowHash records in notification_dispatcher where jaccard_sim_nodi >= threshold."""
        return [r for r in self._plg_nodi_winnow_registry.values() if r.jaccard_sim_nodi >= min_jaccard_sim]

    def export_winnow_hash_snapshot_nodi(self) -> str:
        """Serialize WinnowHash notification_dispatcher registry state as JSON snapshot."""
        plg_nodi_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_nodi_stage,
                "jaccard_sim": r.jaccard_sim_nodi,
                "score": r.compute_winnow_hash_score_nodi(),
            }
            for r in self._plg_nodi_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "notification_dispatcher", "entity": "WinnowHash", "rows": plg_nodi_winnow_rows}, indent=2)

@dataclass
class PlagiarismNotificationDispatcherAstFingerprintRecord:
    """Alert & Notification Dispatcher record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_nodi_stage: str = "COMPARED"
    kgram_overlap_nodi: float = 13.0
    plg_nodi_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "nodi", "ast_fingerprint"])
    plg_nodi_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_nodi(self, weight: float = 1.53) -> float:
        """Evaluate nodi weighted kgram_overlap score for AstFingerprint."""
        plg_nodi_ast_fi_raw = (self.kgram_overlap_nodi * weight) + 0.0
        plg_nodi_ast_fi_clamped = max(13.0, min(155.0, plg_nodi_ast_fi_raw))
        return round(plg_nodi_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint notification_dispatcher invariants and kgram_overlap bounds [13.0, 155.0]."""
        plg_nodi_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_nodi_ast_fi_issues.append("PLG-nodi-02: missing ast_fingerprint_id")
        if self.kgram_overlap_nodi < 13.0 or self.kgram_overlap_nodi > 155.0:
            plg_nodi_ast_fi_issues.append(f"PLG-nodi-02: kgram_overlap={self.kgram_overlap_nodi} outside [13.0, 155.0]")
        if self.plagiarism_nodi_stage not in PLG_NOTIFICATION_DISPATCHER_STATES:
            plg_nodi_ast_fi_issues.append(f"PLG-nodi-02: invalid stage {self.plagiarism_nodi_stage}")
        return len(plg_nodi_ast_fi_issues) == 0, plg_nodi_ast_fi_issues


class PlagiarismNotificationDispatcherAstFingerprintProcessor:
    """Alert & Notification Dispatcher processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 155
    PLG_AST_FINGERPRINT_FACTOR = 1.53

    def __init__(self):
        self._plg_nodi_ast_fi_registry: Dict[str, PlagiarismNotificationDispatcherAstFingerprintRecord] = {}
        self._plg_nodi_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_nodi(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismNotificationDispatcherAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in notification_dispatcher."""
        plg_nodi_ast_fi_rec = PlagiarismNotificationDispatcherAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_nodi_stage=stage,
            kgram_overlap_nodi=float(value),
        )
        self._plg_nodi_ast_fi_registry[rec_id] = plg_nodi_ast_fi_rec
        self._plg_nodi_ast_fi_audit.append(f"PLG:nodi:AstFingerprint:{rec_id}={value:.2f}")
        return plg_nodi_ast_fi_rec

    def audit_ast_fingerprint_drift(self, plg_nodi_ast_fi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AstFingerprint threshold drift and integrity digest."""
        plg_nodi_ast_fi_breaches = [x for x in plg_nodi_ast_fi_obs if x < 13.0 or x > 155.0]
        plg_nodi_ast_fi_digest_src = f"PLG:nodi:AstFingerprint:{len(plg_nodi_ast_fi_obs)}:{len(plg_nodi_ast_fi_breaches)}"
        plg_nodi_ast_fi_digest = hashlib.sha256(plg_nodi_ast_fi_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_nodi_ast_fi_ratio = round(len(plg_nodi_ast_fi_breaches) / float(len(plg_nodi_ast_fi_obs)), 4) if plg_nodi_ast_fi_obs else 0.0
        return {
            "entity": "AstFingerprint",
            "total": len(plg_nodi_ast_fi_obs),
            "breaches": len(plg_nodi_ast_fi_breaches),
            "breach_ratio": plg_nodi_ast_fi_ratio,
            "digest": plg_nodi_ast_fi_digest,
        }

    def filter_ast_fingerprint_above_nodi(self, min_kgram_overlap: float = 16.5) -> List[PlagiarismNotificationDispatcherAstFingerprintRecord]:
        """Return AstFingerprint records in notification_dispatcher where kgram_overlap_nodi >= threshold."""
        return [r for r in self._plg_nodi_ast_fi_registry.values() if r.kgram_overlap_nodi >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_nodi(self) -> str:
        """Serialize AstFingerprint notification_dispatcher registry state as JSON snapshot."""
        plg_nodi_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_nodi_stage,
                "kgram_overlap": r.kgram_overlap_nodi,
                "score": r.compute_ast_fingerprint_score_nodi(),
            }
            for r in self._plg_nodi_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "notification_dispatcher", "entity": "AstFingerprint", "rows": plg_nodi_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismNotificationDispatcherNgramWindowRecord:
    """Alert & Notification Dispatcher record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_nodi_stage: str = "FLAGGED"
    ast_distance_nodi: float = 24.0
    plg_nodi_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "nodi", "ngram_window"])
    plg_nodi_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_nodi(self, weight: float = 1.7) -> float:
        """Evaluate nodi weighted ast_distance score for NgramWindow."""
        plg_nodi_ngram__raw = (self.ast_distance_nodi * weight) + 0.0
        plg_nodi_ngram__clamped = max(24.0, min(184.0, plg_nodi_ngram__raw))
        return round(plg_nodi_ngram__clamped, 4)

    def validate_ngram_window_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow notification_dispatcher invariants and ast_distance bounds [24.0, 184.0]."""
        plg_nodi_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_nodi_ngram__issues.append("PLG-nodi-03: missing ngram_window_id")
        if self.ast_distance_nodi < 24.0 or self.ast_distance_nodi > 184.0:
            plg_nodi_ngram__issues.append(f"PLG-nodi-03: ast_distance={self.ast_distance_nodi} outside [24.0, 184.0]")
        if self.plagiarism_nodi_stage not in PLG_NOTIFICATION_DISPATCHER_STATES:
            plg_nodi_ngram__issues.append(f"PLG-nodi-03: invalid stage {self.plagiarism_nodi_stage}")
        return len(plg_nodi_ngram__issues) == 0, plg_nodi_ngram__issues


class PlagiarismNotificationDispatcherNgramWindowProcessor:
    """Alert & Notification Dispatcher processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 184
    PLG_NGRAM_WINDOW_FACTOR = 1.7

    def __init__(self):
        self._plg_nodi_ngram__registry: Dict[str, PlagiarismNotificationDispatcherNgramWindowRecord] = {}
        self._plg_nodi_ngram__audit: List[str] = []

    def upsert_ngram_window_nodi(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismNotificationDispatcherNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in notification_dispatcher."""
        plg_nodi_ngram__rec = PlagiarismNotificationDispatcherNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_nodi_stage=stage,
            ast_distance_nodi=float(value),
        )
        self._plg_nodi_ngram__registry[rec_id] = plg_nodi_ngram__rec
        self._plg_nodi_ngram__audit.append(f"PLG:nodi:NgramWindow:{rec_id}={value:.2f}")
        return plg_nodi_ngram__rec

    def entropy_ngram_window_buckets(self, plg_nodi_ngram__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for NgramWindow."""
        if not plg_nodi_ngram__points:
            return {"entity": "NgramWindow", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        plg_nodi_ngram__lo, plg_nodi_ngram__hi = min(plg_nodi_ngram__points), max(plg_nodi_ngram__points)
        plg_nodi_ngram__span = (plg_nodi_ngram__hi - plg_nodi_ngram__lo) or 1.0
        plg_nodi_ngram__hist = [0] * bins
        for plg_nodi_ngram__p in plg_nodi_ngram__points:
            plg_nodi_ngram__bi = min(bins - 1, int(((plg_nodi_ngram__p - plg_nodi_ngram__lo) / plg_nodi_ngram__span) * bins))
            plg_nodi_ngram__hist[plg_nodi_ngram__bi] += 1
        plg_nodi_ngram__tot = float(len(plg_nodi_ngram__points))
        plg_nodi_ngram__ent = -sum((c / plg_nodi_ngram__tot) * math.log2(c / plg_nodi_ngram__tot) for c in plg_nodi_ngram__hist if c > 0)
        return {
            "entity": "NgramWindow",
            "bins": plg_nodi_ngram__hist,
            "entropy": round(plg_nodi_ngram__ent, 4),
        }

    def filter_ngram_window_above_nodi(self, min_ast_distance: float = 31.0) -> List[PlagiarismNotificationDispatcherNgramWindowRecord]:
        """Return NgramWindow records in notification_dispatcher where ast_distance_nodi >= threshold."""
        return [r for r in self._plg_nodi_ngram__registry.values() if r.ast_distance_nodi >= min_ast_distance]

    def export_ngram_window_snapshot_nodi(self) -> str:
        """Serialize NgramWindow notification_dispatcher registry state as JSON snapshot."""
        plg_nodi_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_nodi_stage,
                "ast_distance": r.ast_distance_nodi,
                "score": r.compute_ngram_window_score_nodi(),
            }
            for r in self._plg_nodi_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "notification_dispatcher", "entity": "NgramWindow", "rows": plg_nodi_ngram__rows}, indent=2)

@dataclass
class PlagiarismNotificationDispatcherSimilarityPairRecord:
    """Alert & Notification Dispatcher record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_nodi_stage: str = "CLEARED"
    match_tokens_nodi: float = 10.0
    plg_nodi_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "nodi", "similarity_pair"])
    plg_nodi_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_nodi(self, weight: float = 1.02) -> float:
        """Evaluate nodi weighted match_tokens score for SimilarityPair."""
        plg_nodi_simila_raw = (self.match_tokens_nodi * weight) + 0.0
        plg_nodi_simila_clamped = max(10.0, min(63.0, plg_nodi_simila_raw))
        return round(plg_nodi_simila_clamped, 4)

    def validate_similarity_pair_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair notification_dispatcher invariants and match_tokens bounds [10.0, 63.0]."""
        plg_nodi_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_nodi_simila_issues.append("PLG-nodi-04: missing similarity_pair_id")
        if self.match_tokens_nodi < 10.0 or self.match_tokens_nodi > 63.0:
            plg_nodi_simila_issues.append(f"PLG-nodi-04: match_tokens={self.match_tokens_nodi} outside [10.0, 63.0]")
        if self.plagiarism_nodi_stage not in PLG_NOTIFICATION_DISPATCHER_STATES:
            plg_nodi_simila_issues.append(f"PLG-nodi-04: invalid stage {self.plagiarism_nodi_stage}")
        return len(plg_nodi_simila_issues) == 0, plg_nodi_simila_issues


class PlagiarismNotificationDispatcherSimilarityPairProcessor:
    """Alert & Notification Dispatcher processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 63
    PLG_SIMILARITY_PAIR_FACTOR = 1.02

    def __init__(self):
        self._plg_nodi_simila_registry: Dict[str, PlagiarismNotificationDispatcherSimilarityPairRecord] = {}
        self._plg_nodi_simila_audit: List[str] = []

    def upsert_similarity_pair_nodi(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismNotificationDispatcherSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in notification_dispatcher."""
        plg_nodi_simila_rec = PlagiarismNotificationDispatcherSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_nodi_stage=stage,
            match_tokens_nodi=float(value),
        )
        self._plg_nodi_simila_registry[rec_id] = plg_nodi_simila_rec
        self._plg_nodi_simila_audit.append(f"PLG:nodi:SimilarityPair:{rec_id}={value:.2f}")
        return plg_nodi_simila_rec

    def evaluate_similarity_pair_cohort(self, plg_nodi_simila_samples: List[float]) -> Dict[str, Any]:
        """Compute SimilarityPair cohort dispersion and z-score outlier count."""
        if not plg_nodi_simila_samples:
            return {"entity": "SimilarityPair", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        plg_nodi_simila_scaled = [round((v * self.PLG_SIMILARITY_PAIR_FACTOR) + 0.0, 4) for v in plg_nodi_simila_samples]
        plg_nodi_simila_n = len(plg_nodi_simila_scaled)
        plg_nodi_simila_mean = sum(plg_nodi_simila_scaled) / float(plg_nodi_simila_n)
        plg_nodi_simila_var = sum((x - plg_nodi_simila_mean) ** 2 for x in plg_nodi_simila_scaled) / float(plg_nodi_simila_n)
        plg_nodi_simila_std = math.sqrt(plg_nodi_simila_var) or 1e-6
        plg_nodi_simila_outliers = sum(1 for x in plg_nodi_simila_scaled if abs(x - plg_nodi_simila_mean) > 2.0 * plg_nodi_simila_std)
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "count": plg_nodi_simila_n,
            "mean": round(plg_nodi_simila_mean, 4),
            "std_dev": round(plg_nodi_simila_std, 4),
            "outliers": plg_nodi_simila_outliers,
        }

    def filter_similarity_pair_above_nodi(self, min_match_tokens: float = 20.5) -> List[PlagiarismNotificationDispatcherSimilarityPairRecord]:
        """Return SimilarityPair records in notification_dispatcher where match_tokens_nodi >= threshold."""
        return [r for r in self._plg_nodi_simila_registry.values() if r.match_tokens_nodi >= min_match_tokens]

    def export_similarity_pair_snapshot_nodi(self) -> str:
        """Serialize SimilarityPair notification_dispatcher registry state as JSON snapshot."""
        plg_nodi_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_nodi_stage,
                "match_tokens": r.match_tokens_nodi,
                "score": r.compute_similarity_pair_score_nodi(),
            }
            for r in self._plg_nodi_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "notification_dispatcher", "entity": "SimilarityPair", "rows": plg_nodi_simila_rows}, indent=2)

@dataclass
class PlagiarismNotificationDispatcherExclusionMaskRecord:
    """Alert & Notification Dispatcher record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_nodi_stage: str = "SCANNED"
    jaccard_sim_nodi: float = 21.0
    plg_nodi_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "nodi", "exclusion_mask"])
    plg_nodi_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_nodi(self, weight: float = 1.19) -> float:
        """Evaluate nodi weighted jaccard_sim score for ExclusionMask."""
        plg_nodi_exclus_raw = (self.jaccard_sim_nodi * weight) + 0.0
        plg_nodi_exclus_clamped = max(21.0, min(92.0, plg_nodi_exclus_raw))
        return round(plg_nodi_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask notification_dispatcher invariants and jaccard_sim bounds [21.0, 92.0]."""
        plg_nodi_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_nodi_exclus_issues.append("PLG-nodi-05: missing exclusion_mask_id")
        if self.jaccard_sim_nodi < 21.0 or self.jaccard_sim_nodi > 92.0:
            plg_nodi_exclus_issues.append(f"PLG-nodi-05: jaccard_sim={self.jaccard_sim_nodi} outside [21.0, 92.0]")
        if self.plagiarism_nodi_stage not in PLG_NOTIFICATION_DISPATCHER_STATES:
            plg_nodi_exclus_issues.append(f"PLG-nodi-05: invalid stage {self.plagiarism_nodi_stage}")
        return len(plg_nodi_exclus_issues) == 0, plg_nodi_exclus_issues


class PlagiarismNotificationDispatcherExclusionMaskProcessor:
    """Alert & Notification Dispatcher processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 92
    PLG_EXCLUSION_MASK_FACTOR = 1.19

    def __init__(self):
        self._plg_nodi_exclus_registry: Dict[str, PlagiarismNotificationDispatcherExclusionMaskRecord] = {}
        self._plg_nodi_exclus_audit: List[str] = []

    def upsert_exclusion_mask_nodi(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismNotificationDispatcherExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in notification_dispatcher."""
        plg_nodi_exclus_rec = PlagiarismNotificationDispatcherExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_nodi_stage=stage,
            jaccard_sim_nodi=float(value),
        )
        self._plg_nodi_exclus_registry[rec_id] = plg_nodi_exclus_rec
        self._plg_nodi_exclus_audit.append(f"PLG:nodi:ExclusionMask:{rec_id}={value:.2f}")
        return plg_nodi_exclus_rec

    def smooth_exclusion_mask_series(self, plg_nodi_exclus_series: List[float], alpha: float = 0.35) -> Dict[str, Any]:
        """Apply exponential smoothing over ExclusionMask jaccard_sim time series."""
        if not plg_nodi_exclus_series:
            return {"entity": "ExclusionMask", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        plg_nodi_exclus_ema = plg_nodi_exclus_series[0] * self.PLG_EXCLUSION_MASK_FACTOR
        plg_nodi_exclus_prev = plg_nodi_exclus_ema
        for plg_nodi_exclus_pt in plg_nodi_exclus_series[1:]:
            plg_nodi_exclus_prev = plg_nodi_exclus_ema
            plg_nodi_exclus_adj = (plg_nodi_exclus_pt * self.PLG_EXCLUSION_MASK_FACTOR) + 0.0
            plg_nodi_exclus_ema = (alpha * plg_nodi_exclus_adj) + ((1.0 - alpha) * plg_nodi_exclus_ema)
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "ema": round(plg_nodi_exclus_ema, 4),
            "slope": round(plg_nodi_exclus_ema - plg_nodi_exclus_prev, 4),
        }

    def filter_exclusion_mask_above_nodi(self, min_jaccard_sim: float = 35.0) -> List[PlagiarismNotificationDispatcherExclusionMaskRecord]:
        """Return ExclusionMask records in notification_dispatcher where jaccard_sim_nodi >= threshold."""
        return [r for r in self._plg_nodi_exclus_registry.values() if r.jaccard_sim_nodi >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_nodi(self) -> str:
        """Serialize ExclusionMask notification_dispatcher registry state as JSON snapshot."""
        plg_nodi_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_nodi_stage,
                "jaccard_sim": r.jaccard_sim_nodi,
                "score": r.compute_exclusion_mask_score_nodi(),
            }
            for r in self._plg_nodi_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "notification_dispatcher", "entity": "ExclusionMask", "rows": plg_nodi_exclus_rows}, indent=2)

@dataclass
class PlagiarismNotificationDispatcherCaseReportRecord:
    """Alert & Notification Dispatcher record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_nodi_stage: str = "COMPARED"
    kgram_overlap_nodi: float = 7.0
    plg_nodi_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "nodi", "case_report"])
    plg_nodi_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_nodi(self, weight: float = 1.36) -> float:
        """Evaluate nodi weighted kgram_overlap score for CaseReport."""
        plg_nodi_case_r_raw = (self.kgram_overlap_nodi * weight) + 0.0
        plg_nodi_case_r_clamped = max(7.0, min(121.0, plg_nodi_case_r_raw))
        return round(plg_nodi_case_r_clamped, 4)

    def validate_case_report_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport notification_dispatcher invariants and kgram_overlap bounds [7.0, 121.0]."""
        plg_nodi_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_nodi_case_r_issues.append("PLG-nodi-06: missing case_report_id")
        if self.kgram_overlap_nodi < 7.0 or self.kgram_overlap_nodi > 121.0:
            plg_nodi_case_r_issues.append(f"PLG-nodi-06: kgram_overlap={self.kgram_overlap_nodi} outside [7.0, 121.0]")
        if self.plagiarism_nodi_stage not in PLG_NOTIFICATION_DISPATCHER_STATES:
            plg_nodi_case_r_issues.append(f"PLG-nodi-06: invalid stage {self.plagiarism_nodi_stage}")
        return len(plg_nodi_case_r_issues) == 0, plg_nodi_case_r_issues


class PlagiarismNotificationDispatcherCaseReportProcessor:
    """Alert & Notification Dispatcher processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 121
    PLG_CASE_REPORT_FACTOR = 1.36

    def __init__(self):
        self._plg_nodi_case_r_registry: Dict[str, PlagiarismNotificationDispatcherCaseReportRecord] = {}
        self._plg_nodi_case_r_audit: List[str] = []

    def upsert_case_report_nodi(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismNotificationDispatcherCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in notification_dispatcher."""
        plg_nodi_case_r_rec = PlagiarismNotificationDispatcherCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_nodi_stage=stage,
            kgram_overlap_nodi=float(value),
        )
        self._plg_nodi_case_r_registry[rec_id] = plg_nodi_case_r_rec
        self._plg_nodi_case_r_audit.append(f"PLG:nodi:CaseReport:{rec_id}={value:.2f}")
        return plg_nodi_case_r_rec

    def quantiles_case_report_band(self, plg_nodi_case_r_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CaseReport kgram_overlap."""
        if not plg_nodi_case_r_values:
            return {"entity": "CaseReport", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_nodi_case_r_sorted = sorted(round(v * self.PLG_CASE_REPORT_FACTOR + 0.0, 4) for v in plg_nodi_case_r_values)
        plg_nodi_case_r_k = len(plg_nodi_case_r_sorted) - 1
        plg_nodi_case_r_p25 = plg_nodi_case_r_sorted[int(0.25 * plg_nodi_case_r_k)]
        plg_nodi_case_r_p50 = plg_nodi_case_r_sorted[int(0.50 * plg_nodi_case_r_k)]
        plg_nodi_case_r_p90 = plg_nodi_case_r_sorted[int(0.90 * plg_nodi_case_r_k)]
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "p25": plg_nodi_case_r_p25,
            "p50": plg_nodi_case_r_p50,
            "p90": plg_nodi_case_r_p90,
        }

    def filter_case_report_above_nodi(self, min_kgram_overlap: float = 24.5) -> List[PlagiarismNotificationDispatcherCaseReportRecord]:
        """Return CaseReport records in notification_dispatcher where kgram_overlap_nodi >= threshold."""
        return [r for r in self._plg_nodi_case_r_registry.values() if r.kgram_overlap_nodi >= min_kgram_overlap]

    def export_case_report_snapshot_nodi(self) -> str:
        """Serialize CaseReport notification_dispatcher registry state as JSON snapshot."""
        plg_nodi_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_nodi_stage,
                "kgram_overlap": r.kgram_overlap_nodi,
                "score": r.compute_case_report_score_nodi(),
            }
            for r in self._plg_nodi_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "notification_dispatcher", "entity": "CaseReport", "rows": plg_nodi_case_r_rows}, indent=2)
