"""Enterprise LMS Plagiarism: Domain Event Bus Subscriber.

Domain Code: PLG | Module: plagiarism.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.8"
PLG_EVENT_BUS_SUBSCRIBER_SEED = 278
PLG_EVENT_BUS_SUBSCRIBER_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_EVENT_BUS_SUBSCRIBER_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismEventBusSubscriberDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.53
    kgram_overlap: float = 1.4
    ast_distance: float = 18.0
    match_tokens: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_event_bus_subscriber_278"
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

class PlagiarismEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 378):
        self.capacity = capacity
        self._plagiarism_event_bus_subscriber_items: Dict[str, PlagiarismEventBusSubscriberDescriptor] = {}
        self._plagiarism_event_bus_subscriber_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismEventBusSubscriberDescriptor) -> PlagiarismEventBusSubscriberDescriptor:
        """Register WinnowHash descriptor inside Plagiarism event_bus_subscriber."""
        uid = item.plagiarism_uid
        self._plagiarism_event_bus_subscriber_items[uid] = item
        self._plagiarism_event_bus_subscriber_events.append(f"PLG:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "event_bus_subscriber", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismEventBusSubscriberWinnowHashRecord:
    """Domain Event Bus Subscriber record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_evbusu_stage: str = "SCANNED"
    jaccard_sim_evbusu: float = 7.5
    plg_evbusu_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "evbusu", "winnow_hash"])
    plg_evbusu_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_evbusu(self, weight: float = 1.23) -> float:
        """Evaluate evbusu weighted jaccard_sim score for WinnowHash."""
        plg_evbusu_winnow_raw = (self.jaccard_sim_evbusu * weight) + 3.5
        plg_evbusu_winnow_clamped = max(4.0, min(178.0, plg_evbusu_winnow_raw))
        return round(plg_evbusu_winnow_clamped, 4)

    def validate_winnow_hash_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash event_bus_subscriber invariants and jaccard_sim bounds [4.0, 178.0]."""
        plg_evbusu_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_evbusu_winnow_issues.append("PLG-evbusu-01: missing winnow_hash_id")
        if self.jaccard_sim_evbusu < 4.0 or self.jaccard_sim_evbusu > 178.0:
            plg_evbusu_winnow_issues.append(f"PLG-evbusu-01: jaccard_sim={self.jaccard_sim_evbusu} outside [4.0, 178.0]")
        if self.plagiarism_evbusu_stage not in PLG_EVENT_BUS_SUBSCRIBER_STATES:
            plg_evbusu_winnow_issues.append(f"PLG-evbusu-01: invalid stage {self.plagiarism_evbusu_stage}")
        return len(plg_evbusu_winnow_issues) == 0, plg_evbusu_winnow_issues


class PlagiarismEventBusSubscriberWinnowHashProcessor:
    """Domain Event Bus Subscriber processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 178
    PLG_WINNOW_HASH_FACTOR = 1.23

    def __init__(self):
        self._plg_evbusu_winnow_registry: Dict[str, PlagiarismEventBusSubscriberWinnowHashRecord] = {}
        self._plg_evbusu_winnow_audit: List[str] = []

    def upsert_winnow_hash_evbusu(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismEventBusSubscriberWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in event_bus_subscriber."""
        plg_evbusu_winnow_rec = PlagiarismEventBusSubscriberWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_evbusu_stage=stage,
            jaccard_sim_evbusu=float(value),
        )
        self._plg_evbusu_winnow_registry[rec_id] = plg_evbusu_winnow_rec
        self._plg_evbusu_winnow_audit.append(f"PLG:evbusu:WinnowHash:{rec_id}={value:.2f}")
        return plg_evbusu_winnow_rec

    def audit_winnow_hash_drift(self, plg_evbusu_winnow_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WinnowHash threshold drift and integrity digest."""
        plg_evbusu_winnow_breaches = [x for x in plg_evbusu_winnow_obs if x < 4.0 or x > 178.0]
        plg_evbusu_winnow_digest_src = f"PLG:evbusu:WinnowHash:{len(plg_evbusu_winnow_obs)}:{len(plg_evbusu_winnow_breaches)}"
        plg_evbusu_winnow_digest = hashlib.sha256(plg_evbusu_winnow_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_evbusu_winnow_ratio = round(len(plg_evbusu_winnow_breaches) / float(len(plg_evbusu_winnow_obs)), 4) if plg_evbusu_winnow_obs else 0.0
        return {
            "entity": "WinnowHash",
            "total": len(plg_evbusu_winnow_obs),
            "breaches": len(plg_evbusu_winnow_breaches),
            "breach_ratio": plg_evbusu_winnow_ratio,
            "digest": plg_evbusu_winnow_digest,
        }

    def filter_winnow_hash_above_evbusu(self, min_jaccard_sim: float = 4.0) -> List[PlagiarismEventBusSubscriberWinnowHashRecord]:
        """Return WinnowHash records in event_bus_subscriber where jaccard_sim_evbusu >= threshold."""
        return [r for r in self._plg_evbusu_winnow_registry.values() if r.jaccard_sim_evbusu >= min_jaccard_sim]

    def export_winnow_hash_snapshot_evbusu(self) -> str:
        """Serialize WinnowHash event_bus_subscriber registry state as JSON snapshot."""
        plg_evbusu_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_evbusu_stage,
                "jaccard_sim": r.jaccard_sim_evbusu,
                "score": r.compute_winnow_hash_score_evbusu(),
            }
            for r in self._plg_evbusu_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "event_bus_subscriber", "entity": "WinnowHash", "rows": plg_evbusu_winnow_rows}, indent=2)

@dataclass
class PlagiarismEventBusSubscriberAstFingerprintRecord:
    """Domain Event Bus Subscriber record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_evbusu_stage: str = "COMPARED"
    kgram_overlap_evbusu: float = 18.1
    plg_evbusu_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "evbusu", "ast_fingerprint"])
    plg_evbusu_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_evbusu(self, weight: float = 1.4) -> float:
        """Evaluate evbusu weighted kgram_overlap score for AstFingerprint."""
        plg_evbusu_ast_fi_raw = (self.kgram_overlap_evbusu * weight) + 3.1
        plg_evbusu_ast_fi_clamped = max(15.0, min(57.0, plg_evbusu_ast_fi_raw))
        return round(plg_evbusu_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint event_bus_subscriber invariants and kgram_overlap bounds [15.0, 57.0]."""
        plg_evbusu_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_evbusu_ast_fi_issues.append("PLG-evbusu-02: missing ast_fingerprint_id")
        if self.kgram_overlap_evbusu < 15.0 or self.kgram_overlap_evbusu > 57.0:
            plg_evbusu_ast_fi_issues.append(f"PLG-evbusu-02: kgram_overlap={self.kgram_overlap_evbusu} outside [15.0, 57.0]")
        if self.plagiarism_evbusu_stage not in PLG_EVENT_BUS_SUBSCRIBER_STATES:
            plg_evbusu_ast_fi_issues.append(f"PLG-evbusu-02: invalid stage {self.plagiarism_evbusu_stage}")
        return len(plg_evbusu_ast_fi_issues) == 0, plg_evbusu_ast_fi_issues


class PlagiarismEventBusSubscriberAstFingerprintProcessor:
    """Domain Event Bus Subscriber processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 57
    PLG_AST_FINGERPRINT_FACTOR = 1.4

    def __init__(self):
        self._plg_evbusu_ast_fi_registry: Dict[str, PlagiarismEventBusSubscriberAstFingerprintRecord] = {}
        self._plg_evbusu_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_evbusu(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismEventBusSubscriberAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in event_bus_subscriber."""
        plg_evbusu_ast_fi_rec = PlagiarismEventBusSubscriberAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_evbusu_stage=stage,
            kgram_overlap_evbusu=float(value),
        )
        self._plg_evbusu_ast_fi_registry[rec_id] = plg_evbusu_ast_fi_rec
        self._plg_evbusu_ast_fi_audit.append(f"PLG:evbusu:AstFingerprint:{rec_id}={value:.2f}")
        return plg_evbusu_ast_fi_rec

    def entropy_ast_fingerprint_buckets(self, plg_evbusu_ast_fi_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for AstFingerprint."""
        if not plg_evbusu_ast_fi_points:
            return {"entity": "AstFingerprint", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        plg_evbusu_ast_fi_lo, plg_evbusu_ast_fi_hi = min(plg_evbusu_ast_fi_points), max(plg_evbusu_ast_fi_points)
        plg_evbusu_ast_fi_span = (plg_evbusu_ast_fi_hi - plg_evbusu_ast_fi_lo) or 1.0
        plg_evbusu_ast_fi_hist = [0] * bins
        for plg_evbusu_ast_fi_p in plg_evbusu_ast_fi_points:
            plg_evbusu_ast_fi_bi = min(bins - 1, int(((plg_evbusu_ast_fi_p - plg_evbusu_ast_fi_lo) / plg_evbusu_ast_fi_span) * bins))
            plg_evbusu_ast_fi_hist[plg_evbusu_ast_fi_bi] += 1
        plg_evbusu_ast_fi_tot = float(len(plg_evbusu_ast_fi_points))
        plg_evbusu_ast_fi_ent = -sum((c / plg_evbusu_ast_fi_tot) * math.log2(c / plg_evbusu_ast_fi_tot) for c in plg_evbusu_ast_fi_hist if c > 0)
        return {
            "entity": "AstFingerprint",
            "bins": plg_evbusu_ast_fi_hist,
            "entropy": round(plg_evbusu_ast_fi_ent, 4),
        }

    def filter_ast_fingerprint_above_evbusu(self, min_kgram_overlap: float = 18.5) -> List[PlagiarismEventBusSubscriberAstFingerprintRecord]:
        """Return AstFingerprint records in event_bus_subscriber where kgram_overlap_evbusu >= threshold."""
        return [r for r in self._plg_evbusu_ast_fi_registry.values() if r.kgram_overlap_evbusu >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_evbusu(self) -> str:
        """Serialize AstFingerprint event_bus_subscriber registry state as JSON snapshot."""
        plg_evbusu_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_evbusu_stage,
                "kgram_overlap": r.kgram_overlap_evbusu,
                "score": r.compute_ast_fingerprint_score_evbusu(),
            }
            for r in self._plg_evbusu_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "event_bus_subscriber", "entity": "AstFingerprint", "rows": plg_evbusu_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismEventBusSubscriberNgramWindowRecord:
    """Domain Event Bus Subscriber record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_evbusu_stage: str = "FLAGGED"
    ast_distance_evbusu: float = 3.7
    plg_evbusu_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "evbusu", "ngram_window"])
    plg_evbusu_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_evbusu(self, weight: float = 1.57) -> float:
        """Evaluate evbusu weighted ast_distance score for NgramWindow."""
        plg_evbusu_ngram__raw = (self.ast_distance_evbusu * weight) + 2.7
        plg_evbusu_ngram__clamped = max(1.0, min(86.0, plg_evbusu_ngram__raw))
        return round(plg_evbusu_ngram__clamped, 4)

    def validate_ngram_window_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow event_bus_subscriber invariants and ast_distance bounds [1.0, 86.0]."""
        plg_evbusu_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_evbusu_ngram__issues.append("PLG-evbusu-03: missing ngram_window_id")
        if self.ast_distance_evbusu < 1.0 or self.ast_distance_evbusu > 86.0:
            plg_evbusu_ngram__issues.append(f"PLG-evbusu-03: ast_distance={self.ast_distance_evbusu} outside [1.0, 86.0]")
        if self.plagiarism_evbusu_stage not in PLG_EVENT_BUS_SUBSCRIBER_STATES:
            plg_evbusu_ngram__issues.append(f"PLG-evbusu-03: invalid stage {self.plagiarism_evbusu_stage}")
        return len(plg_evbusu_ngram__issues) == 0, plg_evbusu_ngram__issues


class PlagiarismEventBusSubscriberNgramWindowProcessor:
    """Domain Event Bus Subscriber processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 86
    PLG_NGRAM_WINDOW_FACTOR = 1.57

    def __init__(self):
        self._plg_evbusu_ngram__registry: Dict[str, PlagiarismEventBusSubscriberNgramWindowRecord] = {}
        self._plg_evbusu_ngram__audit: List[str] = []

    def upsert_ngram_window_evbusu(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismEventBusSubscriberNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in event_bus_subscriber."""
        plg_evbusu_ngram__rec = PlagiarismEventBusSubscriberNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_evbusu_stage=stage,
            ast_distance_evbusu=float(value),
        )
        self._plg_evbusu_ngram__registry[rec_id] = plg_evbusu_ngram__rec
        self._plg_evbusu_ngram__audit.append(f"PLG:evbusu:NgramWindow:{rec_id}={value:.2f}")
        return plg_evbusu_ngram__rec

    def evaluate_ngram_window_cohort(self, plg_evbusu_ngram__samples: List[float]) -> Dict[str, Any]:
        """Compute NgramWindow cohort dispersion and z-score outlier count."""
        if not plg_evbusu_ngram__samples:
            return {"entity": "NgramWindow", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        plg_evbusu_ngram__scaled = [round((v * self.PLG_NGRAM_WINDOW_FACTOR) + 2.7, 4) for v in plg_evbusu_ngram__samples]
        plg_evbusu_ngram__n = len(plg_evbusu_ngram__scaled)
        plg_evbusu_ngram__mean = sum(plg_evbusu_ngram__scaled) / float(plg_evbusu_ngram__n)
        plg_evbusu_ngram__var = sum((x - plg_evbusu_ngram__mean) ** 2 for x in plg_evbusu_ngram__scaled) / float(plg_evbusu_ngram__n)
        plg_evbusu_ngram__std = math.sqrt(plg_evbusu_ngram__var) or 1e-6
        plg_evbusu_ngram__outliers = sum(1 for x in plg_evbusu_ngram__scaled if abs(x - plg_evbusu_ngram__mean) > 2.0 * plg_evbusu_ngram__std)
        return {
            "entity": "NgramWindow",
            "metric": "ast_distance",
            "count": plg_evbusu_ngram__n,
            "mean": round(plg_evbusu_ngram__mean, 4),
            "std_dev": round(plg_evbusu_ngram__std, 4),
            "outliers": plg_evbusu_ngram__outliers,
        }

    def filter_ngram_window_above_evbusu(self, min_ast_distance: float = 8.0) -> List[PlagiarismEventBusSubscriberNgramWindowRecord]:
        """Return NgramWindow records in event_bus_subscriber where ast_distance_evbusu >= threshold."""
        return [r for r in self._plg_evbusu_ngram__registry.values() if r.ast_distance_evbusu >= min_ast_distance]

    def export_ngram_window_snapshot_evbusu(self) -> str:
        """Serialize NgramWindow event_bus_subscriber registry state as JSON snapshot."""
        plg_evbusu_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_evbusu_stage,
                "ast_distance": r.ast_distance_evbusu,
                "score": r.compute_ngram_window_score_evbusu(),
            }
            for r in self._plg_evbusu_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "event_bus_subscriber", "entity": "NgramWindow", "rows": plg_evbusu_ngram__rows}, indent=2)

@dataclass
class PlagiarismEventBusSubscriberSimilarityPairRecord:
    """Domain Event Bus Subscriber record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_evbusu_stage: str = "CLEARED"
    match_tokens_evbusu: float = 14.3
    plg_evbusu_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "evbusu", "similarity_pair"])
    plg_evbusu_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_evbusu(self, weight: float = 1.74) -> float:
        """Evaluate evbusu weighted match_tokens score for SimilarityPair."""
        plg_evbusu_simila_raw = (self.match_tokens_evbusu * weight) + 2.3
        plg_evbusu_simila_clamped = max(12.0, min(115.0, plg_evbusu_simila_raw))
        return round(plg_evbusu_simila_clamped, 4)

    def validate_similarity_pair_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair event_bus_subscriber invariants and match_tokens bounds [12.0, 115.0]."""
        plg_evbusu_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_evbusu_simila_issues.append("PLG-evbusu-04: missing similarity_pair_id")
        if self.match_tokens_evbusu < 12.0 or self.match_tokens_evbusu > 115.0:
            plg_evbusu_simila_issues.append(f"PLG-evbusu-04: match_tokens={self.match_tokens_evbusu} outside [12.0, 115.0]")
        if self.plagiarism_evbusu_stage not in PLG_EVENT_BUS_SUBSCRIBER_STATES:
            plg_evbusu_simila_issues.append(f"PLG-evbusu-04: invalid stage {self.plagiarism_evbusu_stage}")
        return len(plg_evbusu_simila_issues) == 0, plg_evbusu_simila_issues


class PlagiarismEventBusSubscriberSimilarityPairProcessor:
    """Domain Event Bus Subscriber processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 115
    PLG_SIMILARITY_PAIR_FACTOR = 1.74

    def __init__(self):
        self._plg_evbusu_simila_registry: Dict[str, PlagiarismEventBusSubscriberSimilarityPairRecord] = {}
        self._plg_evbusu_simila_audit: List[str] = []

    def upsert_similarity_pair_evbusu(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismEventBusSubscriberSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in event_bus_subscriber."""
        plg_evbusu_simila_rec = PlagiarismEventBusSubscriberSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_evbusu_stage=stage,
            match_tokens_evbusu=float(value),
        )
        self._plg_evbusu_simila_registry[rec_id] = plg_evbusu_simila_rec
        self._plg_evbusu_simila_audit.append(f"PLG:evbusu:SimilarityPair:{rec_id}={value:.2f}")
        return plg_evbusu_simila_rec

    def smooth_similarity_pair_series(self, plg_evbusu_simila_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over SimilarityPair match_tokens time series."""
        if not plg_evbusu_simila_series:
            return {"entity": "SimilarityPair", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        plg_evbusu_simila_ema = plg_evbusu_simila_series[0] * self.PLG_SIMILARITY_PAIR_FACTOR
        plg_evbusu_simila_prev = plg_evbusu_simila_ema
        for plg_evbusu_simila_pt in plg_evbusu_simila_series[1:]:
            plg_evbusu_simila_prev = plg_evbusu_simila_ema
            plg_evbusu_simila_adj = (plg_evbusu_simila_pt * self.PLG_SIMILARITY_PAIR_FACTOR) + 2.3
            plg_evbusu_simila_ema = (alpha * plg_evbusu_simila_adj) + ((1.0 - alpha) * plg_evbusu_simila_ema)
        return {
            "entity": "SimilarityPair",
            "metric": "match_tokens",
            "ema": round(plg_evbusu_simila_ema, 4),
            "slope": round(plg_evbusu_simila_ema - plg_evbusu_simila_prev, 4),
        }

    def filter_similarity_pair_above_evbusu(self, min_match_tokens: float = 22.5) -> List[PlagiarismEventBusSubscriberSimilarityPairRecord]:
        """Return SimilarityPair records in event_bus_subscriber where match_tokens_evbusu >= threshold."""
        return [r for r in self._plg_evbusu_simila_registry.values() if r.match_tokens_evbusu >= min_match_tokens]

    def export_similarity_pair_snapshot_evbusu(self) -> str:
        """Serialize SimilarityPair event_bus_subscriber registry state as JSON snapshot."""
        plg_evbusu_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_evbusu_stage,
                "match_tokens": r.match_tokens_evbusu,
                "score": r.compute_similarity_pair_score_evbusu(),
            }
            for r in self._plg_evbusu_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "event_bus_subscriber", "entity": "SimilarityPair", "rows": plg_evbusu_simila_rows}, indent=2)

@dataclass
class PlagiarismEventBusSubscriberExclusionMaskRecord:
    """Domain Event Bus Subscriber record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_evbusu_stage: str = "SCANNED"
    jaccard_sim_evbusu: float = 24.9
    plg_evbusu_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "evbusu", "exclusion_mask"])
    plg_evbusu_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_evbusu(self, weight: float = 1.06) -> float:
        """Evaluate evbusu weighted jaccard_sim score for ExclusionMask."""
        plg_evbusu_exclus_raw = (self.jaccard_sim_evbusu * weight) + 1.9
        plg_evbusu_exclus_clamped = max(23.0, min(144.0, plg_evbusu_exclus_raw))
        return round(plg_evbusu_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask event_bus_subscriber invariants and jaccard_sim bounds [23.0, 144.0]."""
        plg_evbusu_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_evbusu_exclus_issues.append("PLG-evbusu-05: missing exclusion_mask_id")
        if self.jaccard_sim_evbusu < 23.0 or self.jaccard_sim_evbusu > 144.0:
            plg_evbusu_exclus_issues.append(f"PLG-evbusu-05: jaccard_sim={self.jaccard_sim_evbusu} outside [23.0, 144.0]")
        if self.plagiarism_evbusu_stage not in PLG_EVENT_BUS_SUBSCRIBER_STATES:
            plg_evbusu_exclus_issues.append(f"PLG-evbusu-05: invalid stage {self.plagiarism_evbusu_stage}")
        return len(plg_evbusu_exclus_issues) == 0, plg_evbusu_exclus_issues


class PlagiarismEventBusSubscriberExclusionMaskProcessor:
    """Domain Event Bus Subscriber processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 144
    PLG_EXCLUSION_MASK_FACTOR = 1.06

    def __init__(self):
        self._plg_evbusu_exclus_registry: Dict[str, PlagiarismEventBusSubscriberExclusionMaskRecord] = {}
        self._plg_evbusu_exclus_audit: List[str] = []

    def upsert_exclusion_mask_evbusu(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismEventBusSubscriberExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in event_bus_subscriber."""
        plg_evbusu_exclus_rec = PlagiarismEventBusSubscriberExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_evbusu_stage=stage,
            jaccard_sim_evbusu=float(value),
        )
        self._plg_evbusu_exclus_registry[rec_id] = plg_evbusu_exclus_rec
        self._plg_evbusu_exclus_audit.append(f"PLG:evbusu:ExclusionMask:{rec_id}={value:.2f}")
        return plg_evbusu_exclus_rec

    def quantiles_exclusion_mask_band(self, plg_evbusu_exclus_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExclusionMask jaccard_sim."""
        if not plg_evbusu_exclus_values:
            return {"entity": "ExclusionMask", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_evbusu_exclus_sorted = sorted(round(v * self.PLG_EXCLUSION_MASK_FACTOR + 1.9, 4) for v in plg_evbusu_exclus_values)
        plg_evbusu_exclus_k = len(plg_evbusu_exclus_sorted) - 1
        plg_evbusu_exclus_p25 = plg_evbusu_exclus_sorted[int(0.25 * plg_evbusu_exclus_k)]
        plg_evbusu_exclus_p50 = plg_evbusu_exclus_sorted[int(0.50 * plg_evbusu_exclus_k)]
        plg_evbusu_exclus_p90 = plg_evbusu_exclus_sorted[int(0.90 * plg_evbusu_exclus_k)]
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "p25": plg_evbusu_exclus_p25,
            "p50": plg_evbusu_exclus_p50,
            "p90": plg_evbusu_exclus_p90,
        }

    def filter_exclusion_mask_above_evbusu(self, min_jaccard_sim: float = 37.0) -> List[PlagiarismEventBusSubscriberExclusionMaskRecord]:
        """Return ExclusionMask records in event_bus_subscriber where jaccard_sim_evbusu >= threshold."""
        return [r for r in self._plg_evbusu_exclus_registry.values() if r.jaccard_sim_evbusu >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_evbusu(self) -> str:
        """Serialize ExclusionMask event_bus_subscriber registry state as JSON snapshot."""
        plg_evbusu_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_evbusu_stage,
                "jaccard_sim": r.jaccard_sim_evbusu,
                "score": r.compute_exclusion_mask_score_evbusu(),
            }
            for r in self._plg_evbusu_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "event_bus_subscriber", "entity": "ExclusionMask", "rows": plg_evbusu_exclus_rows}, indent=2)

@dataclass
class PlagiarismEventBusSubscriberCaseReportRecord:
    """Domain Event Bus Subscriber record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_evbusu_stage: str = "COMPARED"
    kgram_overlap_evbusu: float = 10.5
    plg_evbusu_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "evbusu", "case_report"])
    plg_evbusu_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_evbusu(self, weight: float = 1.23) -> float:
        """Evaluate evbusu weighted kgram_overlap score for CaseReport."""
        plg_evbusu_case_r_raw = (self.kgram_overlap_evbusu * weight) + 1.5
        plg_evbusu_case_r_clamped = max(9.0, min(173.0, plg_evbusu_case_r_raw))
        return round(plg_evbusu_case_r_clamped, 4)

    def validate_case_report_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport event_bus_subscriber invariants and kgram_overlap bounds [9.0, 173.0]."""
        plg_evbusu_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_evbusu_case_r_issues.append("PLG-evbusu-06: missing case_report_id")
        if self.kgram_overlap_evbusu < 9.0 or self.kgram_overlap_evbusu > 173.0:
            plg_evbusu_case_r_issues.append(f"PLG-evbusu-06: kgram_overlap={self.kgram_overlap_evbusu} outside [9.0, 173.0]")
        if self.plagiarism_evbusu_stage not in PLG_EVENT_BUS_SUBSCRIBER_STATES:
            plg_evbusu_case_r_issues.append(f"PLG-evbusu-06: invalid stage {self.plagiarism_evbusu_stage}")
        return len(plg_evbusu_case_r_issues) == 0, plg_evbusu_case_r_issues


class PlagiarismEventBusSubscriberCaseReportProcessor:
    """Domain Event Bus Subscriber processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 173
    PLG_CASE_REPORT_FACTOR = 1.23

    def __init__(self):
        self._plg_evbusu_case_r_registry: Dict[str, PlagiarismEventBusSubscriberCaseReportRecord] = {}
        self._plg_evbusu_case_r_audit: List[str] = []

    def upsert_case_report_evbusu(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismEventBusSubscriberCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in event_bus_subscriber."""
        plg_evbusu_case_r_rec = PlagiarismEventBusSubscriberCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_evbusu_stage=stage,
            kgram_overlap_evbusu=float(value),
        )
        self._plg_evbusu_case_r_registry[rec_id] = plg_evbusu_case_r_rec
        self._plg_evbusu_case_r_audit.append(f"PLG:evbusu:CaseReport:{rec_id}={value:.2f}")
        return plg_evbusu_case_r_rec

    def audit_case_report_drift(self, plg_evbusu_case_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CaseReport threshold drift and integrity digest."""
        plg_evbusu_case_r_breaches = [x for x in plg_evbusu_case_r_obs if x < 9.0 or x > 173.0]
        plg_evbusu_case_r_digest_src = f"PLG:evbusu:CaseReport:{len(plg_evbusu_case_r_obs)}:{len(plg_evbusu_case_r_breaches)}"
        plg_evbusu_case_r_digest = hashlib.sha256(plg_evbusu_case_r_digest_src.encode("utf-8")).hexdigest()[:16]
        plg_evbusu_case_r_ratio = round(len(plg_evbusu_case_r_breaches) / float(len(plg_evbusu_case_r_obs)), 4) if plg_evbusu_case_r_obs else 0.0
        return {
            "entity": "CaseReport",
            "total": len(plg_evbusu_case_r_obs),
            "breaches": len(plg_evbusu_case_r_breaches),
            "breach_ratio": plg_evbusu_case_r_ratio,
            "digest": plg_evbusu_case_r_digest,
        }

    def filter_case_report_above_evbusu(self, min_kgram_overlap: float = 26.5) -> List[PlagiarismEventBusSubscriberCaseReportRecord]:
        """Return CaseReport records in event_bus_subscriber where kgram_overlap_evbusu >= threshold."""
        return [r for r in self._plg_evbusu_case_r_registry.values() if r.kgram_overlap_evbusu >= min_kgram_overlap]

    def export_case_report_snapshot_evbusu(self) -> str:
        """Serialize CaseReport event_bus_subscriber registry state as JSON snapshot."""
        plg_evbusu_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_evbusu_stage,
                "kgram_overlap": r.kgram_overlap_evbusu,
                "score": r.compute_case_report_score_evbusu(),
            }
            for r in self._plg_evbusu_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "event_bus_subscriber", "entity": "CaseReport", "rows": plg_evbusu_case_r_rows}, indent=2)
