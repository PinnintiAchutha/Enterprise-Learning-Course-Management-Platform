"""Enterprise LMS Plagiarism: Institutional Policy Evaluator.

Domain Code: PLG | Module: plagiarism.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_POLICY_EVALUATOR_VERSION = "2.6.4"
PLG_POLICY_EVALUATOR_SEED = 334
PLG_POLICY_EVALUATOR_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_POLICY_EVALUATOR_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismPolicyEvaluatorDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.59
    kgram_overlap: float = 1.2
    ast_distance: float = 74.0
    match_tokens: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_policy_evaluator_334"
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

class PlagiarismPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Plagiarism (PLG)."""

    def __init__(self, capacity: int = 434):
        self.capacity = capacity
        self._plagiarism_policy_evaluator_items: Dict[str, PlagiarismPolicyEvaluatorDescriptor] = {}
        self._plagiarism_policy_evaluator_events: List[str] = []

    def register_winnow_hash_plg(self, item: PlagiarismPolicyEvaluatorDescriptor) -> PlagiarismPolicyEvaluatorDescriptor:
        """Register WinnowHash descriptor inside Plagiarism policy_evaluator."""
        uid = item.plagiarism_uid
        self._plagiarism_policy_evaluator_items[uid] = item
        self._plagiarism_policy_evaluator_events.append(f"PLG:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_ast_fingerprint_plg(self) -> Dict[str, Any]:
        """Summarize jaccard_sim and kgram_overlap across registered AstFingerprint records."""
        items = list(self._plagiarism_policy_evaluator_items.values())
        if not items:
            return {"domain": "plagiarism", "archetype": "policy_evaluator", "count": 0, "jaccard_sim_avg": 0.0}
        avg_m0 = sum(getattr(it, "jaccard_sim", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "kgram_overlap", 0.0) for it in items) / len(items)
        return {
            "domain": "plagiarism",
            "archetype": "policy_evaluator",
            "count": len(items),
            "jaccard_sim_avg": round(avg_m0, 4),
            "kgram_overlap_avg": round(avg_m1, 4),
        }

@dataclass
class PlagiarismPolicyEvaluatorWinnowHashRecord:
    """Institutional Policy Evaluator record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_poev_stage: str = "SCANNED"
    jaccard_sim_poev: float = 11.5
    plg_poev_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "poev", "winnow_hash"])
    plg_poev_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_poev(self, weight: float = 1.79) -> float:
        """Evaluate poev weighted jaccard_sim score for WinnowHash."""
        plg_poev_winnow_raw = (self.jaccard_sim_poev * weight) + 1.5
        plg_poev_winnow_clamped = max(10.0, min(84.0, plg_poev_winnow_raw))
        return round(plg_poev_winnow_clamped, 4)

    def validate_winnow_hash_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash policy_evaluator invariants and jaccard_sim bounds [10.0, 84.0]."""
        plg_poev_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_poev_winnow_issues.append("PLG-poev-01: missing winnow_hash_id")
        if self.jaccard_sim_poev < 10.0 or self.jaccard_sim_poev > 84.0:
            plg_poev_winnow_issues.append(f"PLG-poev-01: jaccard_sim={self.jaccard_sim_poev} outside [10.0, 84.0]")
        if self.plagiarism_poev_stage not in PLG_POLICY_EVALUATOR_STATES:
            plg_poev_winnow_issues.append(f"PLG-poev-01: invalid stage {self.plagiarism_poev_stage}")
        return len(plg_poev_winnow_issues) == 0, plg_poev_winnow_issues


class PlagiarismPolicyEvaluatorWinnowHashProcessor:
    """Institutional Policy Evaluator processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 84
    PLG_WINNOW_HASH_FACTOR = 1.79

    def __init__(self):
        self._plg_poev_winnow_registry: Dict[str, PlagiarismPolicyEvaluatorWinnowHashRecord] = {}
        self._plg_poev_winnow_audit: List[str] = []

    def upsert_winnow_hash_poev(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismPolicyEvaluatorWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in policy_evaluator."""
        plg_poev_winnow_rec = PlagiarismPolicyEvaluatorWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_poev_stage=stage,
            jaccard_sim_poev=float(value),
        )
        self._plg_poev_winnow_registry[rec_id] = plg_poev_winnow_rec
        self._plg_poev_winnow_audit.append(f"PLG:poev:WinnowHash:{rec_id}={value:.2f}")
        return plg_poev_winnow_rec

    def smooth_winnow_hash_series(self, plg_poev_winnow_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over WinnowHash jaccard_sim time series."""
        if not plg_poev_winnow_series:
            return {"entity": "WinnowHash", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        plg_poev_winnow_ema = plg_poev_winnow_series[0] * self.PLG_WINNOW_HASH_FACTOR
        plg_poev_winnow_prev = plg_poev_winnow_ema
        for plg_poev_winnow_pt in plg_poev_winnow_series[1:]:
            plg_poev_winnow_prev = plg_poev_winnow_ema
            plg_poev_winnow_adj = (plg_poev_winnow_pt * self.PLG_WINNOW_HASH_FACTOR) + 1.5
            plg_poev_winnow_ema = (alpha * plg_poev_winnow_adj) + ((1.0 - alpha) * plg_poev_winnow_ema)
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "ema": round(plg_poev_winnow_ema, 4),
            "slope": round(plg_poev_winnow_ema - plg_poev_winnow_prev, 4),
        }

    def filter_winnow_hash_above_poev(self, min_jaccard_sim: float = 10.0) -> List[PlagiarismPolicyEvaluatorWinnowHashRecord]:
        """Return WinnowHash records in policy_evaluator where jaccard_sim_poev >= threshold."""
        return [r for r in self._plg_poev_winnow_registry.values() if r.jaccard_sim_poev >= min_jaccard_sim]

    def export_winnow_hash_snapshot_poev(self) -> str:
        """Serialize WinnowHash policy_evaluator registry state as JSON snapshot."""
        plg_poev_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_poev_stage,
                "jaccard_sim": r.jaccard_sim_poev,
                "score": r.compute_winnow_hash_score_poev(),
            }
            for r in self._plg_poev_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "policy_evaluator", "entity": "WinnowHash", "rows": plg_poev_winnow_rows}, indent=2)

@dataclass
class PlagiarismPolicyEvaluatorAstFingerprintRecord:
    """Institutional Policy Evaluator record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_poev_stage: str = "COMPARED"
    kgram_overlap_poev: float = 23.0
    plg_poev_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "poev", "ast_fingerprint"])
    plg_poev_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_poev(self, weight: float = 1.11) -> float:
        """Evaluate poev weighted kgram_overlap score for AstFingerprint."""
        plg_poev_ast_fi_raw = (self.kgram_overlap_poev * weight) + 2.0
        plg_poev_ast_fi_clamped = max(21.0, min(113.0, plg_poev_ast_fi_raw))
        return round(plg_poev_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint policy_evaluator invariants and kgram_overlap bounds [21.0, 113.0]."""
        plg_poev_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_poev_ast_fi_issues.append("PLG-poev-02: missing ast_fingerprint_id")
        if self.kgram_overlap_poev < 21.0 or self.kgram_overlap_poev > 113.0:
            plg_poev_ast_fi_issues.append(f"PLG-poev-02: kgram_overlap={self.kgram_overlap_poev} outside [21.0, 113.0]")
        if self.plagiarism_poev_stage not in PLG_POLICY_EVALUATOR_STATES:
            plg_poev_ast_fi_issues.append(f"PLG-poev-02: invalid stage {self.plagiarism_poev_stage}")
        return len(plg_poev_ast_fi_issues) == 0, plg_poev_ast_fi_issues


class PlagiarismPolicyEvaluatorAstFingerprintProcessor:
    """Institutional Policy Evaluator processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 113
    PLG_AST_FINGERPRINT_FACTOR = 1.11

    def __init__(self):
        self._plg_poev_ast_fi_registry: Dict[str, PlagiarismPolicyEvaluatorAstFingerprintRecord] = {}
        self._plg_poev_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_poev(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismPolicyEvaluatorAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in policy_evaluator."""
        plg_poev_ast_fi_rec = PlagiarismPolicyEvaluatorAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_poev_stage=stage,
            kgram_overlap_poev=float(value),
        )
        self._plg_poev_ast_fi_registry[rec_id] = plg_poev_ast_fi_rec
        self._plg_poev_ast_fi_audit.append(f"PLG:poev:AstFingerprint:{rec_id}={value:.2f}")
        return plg_poev_ast_fi_rec

    def quantiles_ast_fingerprint_band(self, plg_poev_ast_fi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AstFingerprint kgram_overlap."""
        if not plg_poev_ast_fi_values:
            return {"entity": "AstFingerprint", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_poev_ast_fi_sorted = sorted(round(v * self.PLG_AST_FINGERPRINT_FACTOR + 2.0, 4) for v in plg_poev_ast_fi_values)
        plg_poev_ast_fi_k = len(plg_poev_ast_fi_sorted) - 1
        plg_poev_ast_fi_p25 = plg_poev_ast_fi_sorted[int(0.25 * plg_poev_ast_fi_k)]
        plg_poev_ast_fi_p50 = plg_poev_ast_fi_sorted[int(0.50 * plg_poev_ast_fi_k)]
        plg_poev_ast_fi_p90 = plg_poev_ast_fi_sorted[int(0.90 * plg_poev_ast_fi_k)]
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "p25": plg_poev_ast_fi_p25,
            "p50": plg_poev_ast_fi_p50,
            "p90": plg_poev_ast_fi_p90,
        }

    def filter_ast_fingerprint_above_poev(self, min_kgram_overlap: float = 24.5) -> List[PlagiarismPolicyEvaluatorAstFingerprintRecord]:
        """Return AstFingerprint records in policy_evaluator where kgram_overlap_poev >= threshold."""
        return [r for r in self._plg_poev_ast_fi_registry.values() if r.kgram_overlap_poev >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_poev(self) -> str:
        """Serialize AstFingerprint policy_evaluator registry state as JSON snapshot."""
        plg_poev_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_poev_stage,
                "kgram_overlap": r.kgram_overlap_poev,
                "score": r.compute_ast_fingerprint_score_poev(),
            }
            for r in self._plg_poev_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "policy_evaluator", "entity": "AstFingerprint", "rows": plg_poev_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismPolicyEvaluatorNgramWindowRecord:
    """Institutional Policy Evaluator record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_poev_stage: str = "FLAGGED"
    ast_distance_poev: float = 9.5
    plg_poev_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "poev", "ngram_window"])
    plg_poev_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_poev(self, weight: float = 1.28) -> float:
        """Evaluate poev weighted ast_distance score for NgramWindow."""
        plg_poev_ngram__raw = (self.ast_distance_poev * weight) + 2.5
        plg_poev_ngram__clamped = max(7.0, min(142.0, plg_poev_ngram__raw))
        return round(plg_poev_ngram__clamped, 4)

    def validate_ngram_window_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow policy_evaluator invariants and ast_distance bounds [7.0, 142.0]."""
        plg_poev_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_poev_ngram__issues.append("PLG-poev-03: missing ngram_window_id")
        if self.ast_distance_poev < 7.0 or self.ast_distance_poev > 142.0:
            plg_poev_ngram__issues.append(f"PLG-poev-03: ast_distance={self.ast_distance_poev} outside [7.0, 142.0]")
        if self.plagiarism_poev_stage not in PLG_POLICY_EVALUATOR_STATES:
            plg_poev_ngram__issues.append(f"PLG-poev-03: invalid stage {self.plagiarism_poev_stage}")
        return len(plg_poev_ngram__issues) == 0, plg_poev_ngram__issues


class PlagiarismPolicyEvaluatorNgramWindowProcessor:
    """Institutional Policy Evaluator processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 142
    PLG_NGRAM_WINDOW_FACTOR = 1.28

    def __init__(self):
        self._plg_poev_ngram__registry: Dict[str, PlagiarismPolicyEvaluatorNgramWindowRecord] = {}
        self._plg_poev_ngram__audit: List[str] = []

    def upsert_ngram_window_poev(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismPolicyEvaluatorNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in policy_evaluator."""
        plg_poev_ngram__rec = PlagiarismPolicyEvaluatorNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_poev_stage=stage,
            ast_distance_poev=float(value),
        )
        self._plg_poev_ngram__registry[rec_id] = plg_poev_ngram__rec
        self._plg_poev_ngram__audit.append(f"PLG:poev:NgramWindow:{rec_id}={value:.2f}")
        return plg_poev_ngram__rec

    def audit_ngram_window_drift(self, plg_poev_ngram__obs: List[float]) -> Dict[str, Any]:
        """Evaluate NgramWindow threshold drift and integrity digest."""
        plg_poev_ngram__breaches = [x for x in plg_poev_ngram__obs if x < 7.0 or x > 142.0]
        plg_poev_ngram__digest_src = f"PLG:poev:NgramWindow:{len(plg_poev_ngram__obs)}:{len(plg_poev_ngram__breaches)}"
        plg_poev_ngram__digest = hashlib.sha256(plg_poev_ngram__digest_src.encode("utf-8")).hexdigest()[:16]
        plg_poev_ngram__ratio = round(len(plg_poev_ngram__breaches) / float(len(plg_poev_ngram__obs)), 4) if plg_poev_ngram__obs else 0.0
        return {
            "entity": "NgramWindow",
            "total": len(plg_poev_ngram__obs),
            "breaches": len(plg_poev_ngram__breaches),
            "breach_ratio": plg_poev_ngram__ratio,
            "digest": plg_poev_ngram__digest,
        }

    def filter_ngram_window_above_poev(self, min_ast_distance: float = 14.0) -> List[PlagiarismPolicyEvaluatorNgramWindowRecord]:
        """Return NgramWindow records in policy_evaluator where ast_distance_poev >= threshold."""
        return [r for r in self._plg_poev_ngram__registry.values() if r.ast_distance_poev >= min_ast_distance]

    def export_ngram_window_snapshot_poev(self) -> str:
        """Serialize NgramWindow policy_evaluator registry state as JSON snapshot."""
        plg_poev_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_poev_stage,
                "ast_distance": r.ast_distance_poev,
                "score": r.compute_ngram_window_score_poev(),
            }
            for r in self._plg_poev_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "policy_evaluator", "entity": "NgramWindow", "rows": plg_poev_ngram__rows}, indent=2)

@dataclass
class PlagiarismPolicyEvaluatorSimilarityPairRecord:
    """Institutional Policy Evaluator record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_poev_stage: str = "CLEARED"
    match_tokens_poev: float = 21.0
    plg_poev_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "poev", "similarity_pair"])
    plg_poev_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_poev(self, weight: float = 1.45) -> float:
        """Evaluate poev weighted match_tokens score for SimilarityPair."""
        plg_poev_simila_raw = (self.match_tokens_poev * weight) + 3.0
        plg_poev_simila_clamped = max(18.0, min(171.0, plg_poev_simila_raw))
        return round(plg_poev_simila_clamped, 4)

    def validate_similarity_pair_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair policy_evaluator invariants and match_tokens bounds [18.0, 171.0]."""
        plg_poev_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_poev_simila_issues.append("PLG-poev-04: missing similarity_pair_id")
        if self.match_tokens_poev < 18.0 or self.match_tokens_poev > 171.0:
            plg_poev_simila_issues.append(f"PLG-poev-04: match_tokens={self.match_tokens_poev} outside [18.0, 171.0]")
        if self.plagiarism_poev_stage not in PLG_POLICY_EVALUATOR_STATES:
            plg_poev_simila_issues.append(f"PLG-poev-04: invalid stage {self.plagiarism_poev_stage}")
        return len(plg_poev_simila_issues) == 0, plg_poev_simila_issues


class PlagiarismPolicyEvaluatorSimilarityPairProcessor:
    """Institutional Policy Evaluator processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 171
    PLG_SIMILARITY_PAIR_FACTOR = 1.45

    def __init__(self):
        self._plg_poev_simila_registry: Dict[str, PlagiarismPolicyEvaluatorSimilarityPairRecord] = {}
        self._plg_poev_simila_audit: List[str] = []

    def upsert_similarity_pair_poev(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismPolicyEvaluatorSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in policy_evaluator."""
        plg_poev_simila_rec = PlagiarismPolicyEvaluatorSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_poev_stage=stage,
            match_tokens_poev=float(value),
        )
        self._plg_poev_simila_registry[rec_id] = plg_poev_simila_rec
        self._plg_poev_simila_audit.append(f"PLG:poev:SimilarityPair:{rec_id}={value:.2f}")
        return plg_poev_simila_rec

    def entropy_similarity_pair_buckets(self, plg_poev_simila_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SimilarityPair."""
        if not plg_poev_simila_points:
            return {"entity": "SimilarityPair", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        plg_poev_simila_lo, plg_poev_simila_hi = min(plg_poev_simila_points), max(plg_poev_simila_points)
        plg_poev_simila_span = (plg_poev_simila_hi - plg_poev_simila_lo) or 1.0
        plg_poev_simila_hist = [0] * bins
        for plg_poev_simila_p in plg_poev_simila_points:
            plg_poev_simila_bi = min(bins - 1, int(((plg_poev_simila_p - plg_poev_simila_lo) / plg_poev_simila_span) * bins))
            plg_poev_simila_hist[plg_poev_simila_bi] += 1
        plg_poev_simila_tot = float(len(plg_poev_simila_points))
        plg_poev_simila_ent = -sum((c / plg_poev_simila_tot) * math.log2(c / plg_poev_simila_tot) for c in plg_poev_simila_hist if c > 0)
        return {
            "entity": "SimilarityPair",
            "bins": plg_poev_simila_hist,
            "entropy": round(plg_poev_simila_ent, 4),
        }

    def filter_similarity_pair_above_poev(self, min_match_tokens: float = 28.5) -> List[PlagiarismPolicyEvaluatorSimilarityPairRecord]:
        """Return SimilarityPair records in policy_evaluator where match_tokens_poev >= threshold."""
        return [r for r in self._plg_poev_simila_registry.values() if r.match_tokens_poev >= min_match_tokens]

    def export_similarity_pair_snapshot_poev(self) -> str:
        """Serialize SimilarityPair policy_evaluator registry state as JSON snapshot."""
        plg_poev_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_poev_stage,
                "match_tokens": r.match_tokens_poev,
                "score": r.compute_similarity_pair_score_poev(),
            }
            for r in self._plg_poev_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "policy_evaluator", "entity": "SimilarityPair", "rows": plg_poev_simila_rows}, indent=2)

@dataclass
class PlagiarismPolicyEvaluatorExclusionMaskRecord:
    """Institutional Policy Evaluator record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_poev_stage: str = "SCANNED"
    jaccard_sim_poev: float = 7.5
    plg_poev_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "poev", "exclusion_mask"])
    plg_poev_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_poev(self, weight: float = 1.62) -> float:
        """Evaluate poev weighted jaccard_sim score for ExclusionMask."""
        plg_poev_exclus_raw = (self.jaccard_sim_poev * weight) + 3.5
        plg_poev_exclus_clamped = max(4.0, min(50.0, plg_poev_exclus_raw))
        return round(plg_poev_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask policy_evaluator invariants and jaccard_sim bounds [4.0, 50.0]."""
        plg_poev_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_poev_exclus_issues.append("PLG-poev-05: missing exclusion_mask_id")
        if self.jaccard_sim_poev < 4.0 or self.jaccard_sim_poev > 50.0:
            plg_poev_exclus_issues.append(f"PLG-poev-05: jaccard_sim={self.jaccard_sim_poev} outside [4.0, 50.0]")
        if self.plagiarism_poev_stage not in PLG_POLICY_EVALUATOR_STATES:
            plg_poev_exclus_issues.append(f"PLG-poev-05: invalid stage {self.plagiarism_poev_stage}")
        return len(plg_poev_exclus_issues) == 0, plg_poev_exclus_issues


class PlagiarismPolicyEvaluatorExclusionMaskProcessor:
    """Institutional Policy Evaluator processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 50
    PLG_EXCLUSION_MASK_FACTOR = 1.62

    def __init__(self):
        self._plg_poev_exclus_registry: Dict[str, PlagiarismPolicyEvaluatorExclusionMaskRecord] = {}
        self._plg_poev_exclus_audit: List[str] = []

    def upsert_exclusion_mask_poev(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismPolicyEvaluatorExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in policy_evaluator."""
        plg_poev_exclus_rec = PlagiarismPolicyEvaluatorExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_poev_stage=stage,
            jaccard_sim_poev=float(value),
        )
        self._plg_poev_exclus_registry[rec_id] = plg_poev_exclus_rec
        self._plg_poev_exclus_audit.append(f"PLG:poev:ExclusionMask:{rec_id}={value:.2f}")
        return plg_poev_exclus_rec

    def evaluate_exclusion_mask_cohort(self, plg_poev_exclus_samples: List[float]) -> Dict[str, Any]:
        """Compute ExclusionMask cohort dispersion and z-score outlier count."""
        if not plg_poev_exclus_samples:
            return {"entity": "ExclusionMask", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        plg_poev_exclus_scaled = [round((v * self.PLG_EXCLUSION_MASK_FACTOR) + 3.5, 4) for v in plg_poev_exclus_samples]
        plg_poev_exclus_n = len(plg_poev_exclus_scaled)
        plg_poev_exclus_mean = sum(plg_poev_exclus_scaled) / float(plg_poev_exclus_n)
        plg_poev_exclus_var = sum((x - plg_poev_exclus_mean) ** 2 for x in plg_poev_exclus_scaled) / float(plg_poev_exclus_n)
        plg_poev_exclus_std = math.sqrt(plg_poev_exclus_var) or 1e-6
        plg_poev_exclus_outliers = sum(1 for x in plg_poev_exclus_scaled if abs(x - plg_poev_exclus_mean) > 2.0 * plg_poev_exclus_std)
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "count": plg_poev_exclus_n,
            "mean": round(plg_poev_exclus_mean, 4),
            "std_dev": round(plg_poev_exclus_std, 4),
            "outliers": plg_poev_exclus_outliers,
        }

    def filter_exclusion_mask_above_poev(self, min_jaccard_sim: float = 18.0) -> List[PlagiarismPolicyEvaluatorExclusionMaskRecord]:
        """Return ExclusionMask records in policy_evaluator where jaccard_sim_poev >= threshold."""
        return [r for r in self._plg_poev_exclus_registry.values() if r.jaccard_sim_poev >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_poev(self) -> str:
        """Serialize ExclusionMask policy_evaluator registry state as JSON snapshot."""
        plg_poev_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_poev_stage,
                "jaccard_sim": r.jaccard_sim_poev,
                "score": r.compute_exclusion_mask_score_poev(),
            }
            for r in self._plg_poev_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "policy_evaluator", "entity": "ExclusionMask", "rows": plg_poev_exclus_rows}, indent=2)

@dataclass
class PlagiarismPolicyEvaluatorCaseReportRecord:
    """Institutional Policy Evaluator record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_poev_stage: str = "COMPARED"
    kgram_overlap_poev: float = 19.0
    plg_poev_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "poev", "case_report"])
    plg_poev_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_poev(self, weight: float = 1.79) -> float:
        """Evaluate poev weighted kgram_overlap score for CaseReport."""
        plg_poev_case_r_raw = (self.kgram_overlap_poev * weight) + 4.0
        plg_poev_case_r_clamped = max(15.0, min(79.0, plg_poev_case_r_raw))
        return round(plg_poev_case_r_clamped, 4)

    def validate_case_report_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport policy_evaluator invariants and kgram_overlap bounds [15.0, 79.0]."""
        plg_poev_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_poev_case_r_issues.append("PLG-poev-06: missing case_report_id")
        if self.kgram_overlap_poev < 15.0 or self.kgram_overlap_poev > 79.0:
            plg_poev_case_r_issues.append(f"PLG-poev-06: kgram_overlap={self.kgram_overlap_poev} outside [15.0, 79.0]")
        if self.plagiarism_poev_stage not in PLG_POLICY_EVALUATOR_STATES:
            plg_poev_case_r_issues.append(f"PLG-poev-06: invalid stage {self.plagiarism_poev_stage}")
        return len(plg_poev_case_r_issues) == 0, plg_poev_case_r_issues


class PlagiarismPolicyEvaluatorCaseReportProcessor:
    """Institutional Policy Evaluator processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 79
    PLG_CASE_REPORT_FACTOR = 1.79

    def __init__(self):
        self._plg_poev_case_r_registry: Dict[str, PlagiarismPolicyEvaluatorCaseReportRecord] = {}
        self._plg_poev_case_r_audit: List[str] = []

    def upsert_case_report_poev(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismPolicyEvaluatorCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in policy_evaluator."""
        plg_poev_case_r_rec = PlagiarismPolicyEvaluatorCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_poev_stage=stage,
            kgram_overlap_poev=float(value),
        )
        self._plg_poev_case_r_registry[rec_id] = plg_poev_case_r_rec
        self._plg_poev_case_r_audit.append(f"PLG:poev:CaseReport:{rec_id}={value:.2f}")
        return plg_poev_case_r_rec

    def smooth_case_report_series(self, plg_poev_case_r_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over CaseReport kgram_overlap time series."""
        if not plg_poev_case_r_series:
            return {"entity": "CaseReport", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        plg_poev_case_r_ema = plg_poev_case_r_series[0] * self.PLG_CASE_REPORT_FACTOR
        plg_poev_case_r_prev = plg_poev_case_r_ema
        for plg_poev_case_r_pt in plg_poev_case_r_series[1:]:
            plg_poev_case_r_prev = plg_poev_case_r_ema
            plg_poev_case_r_adj = (plg_poev_case_r_pt * self.PLG_CASE_REPORT_FACTOR) + 4.0
            plg_poev_case_r_ema = (alpha * plg_poev_case_r_adj) + ((1.0 - alpha) * plg_poev_case_r_ema)
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "ema": round(plg_poev_case_r_ema, 4),
            "slope": round(plg_poev_case_r_ema - plg_poev_case_r_prev, 4),
        }

    def filter_case_report_above_poev(self, min_kgram_overlap: float = 32.5) -> List[PlagiarismPolicyEvaluatorCaseReportRecord]:
        """Return CaseReport records in policy_evaluator where kgram_overlap_poev >= threshold."""
        return [r for r in self._plg_poev_case_r_registry.values() if r.kgram_overlap_poev >= min_kgram_overlap]

    def export_case_report_snapshot_poev(self) -> str:
        """Serialize CaseReport policy_evaluator registry state as JSON snapshot."""
        plg_poev_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_poev_stage,
                "kgram_overlap": r.kgram_overlap_poev,
                "score": r.compute_case_report_score_poev(),
            }
            for r in self._plg_poev_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "policy_evaluator", "entity": "CaseReport", "rows": plg_poev_case_r_rows}, indent=2)
