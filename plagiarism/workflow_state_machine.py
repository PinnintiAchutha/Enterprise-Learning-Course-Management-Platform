"""Enterprise LMS Plagiarism: Finite State Machine Engine.

Domain Code: PLG | Module: plagiarism.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for WinnowHash, AstFingerprint, and NgramWindow.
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

PLG_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
PLG_WORKFLOW_STATE_MACHINE_SEED = 369
PLG_WORKFLOW_STATE_MACHINE_STATES = ('SCANNED', 'COMPARED', 'FLAGGED', 'CLEARED')
PLG_WORKFLOW_STATE_MACHINE_METRICS = ('jaccard_sim', 'kgram_overlap', 'ast_distance', 'match_tokens')


@dataclass
class PlagiarismWorkflowStateMachineDescriptor:
    """Typed descriptor for Plagiarism WinnowHash (PLG)."""
    plagiarism_uid: str = field(default_factory=lambda: f"PLG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "WinnowHash"
    lifecycle_state: str = "SCANNED"
    jaccard_sim: float = 0.44
    kgram_overlap: float = 1.45
    ast_distance: float = 19.0
    match_tokens: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["plagiarism", "plg", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_plg(self) -> str:
        """Generate deterministic SHA-256 signature for WinnowHash."""
        raw_str = f"{self.plagiarism_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.jaccard_sim:.4f}|plg_workflow_state_machine_369"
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

class PlagiarismWorkflowStateMachineMachine:
    """Deterministic finite state machine for Plagiarism (PLG)."""

    TRANSITIONS_PLG: Dict[str, Set[str]] = {
        "SCANNED": {"COMPARED", "CLEARED"},
        "COMPARED": {"FLAGGED", "CLEARED"},
        "FLAGGED": {"CLEARED", "COMPARED"},
        "CLEARED": set(),
    }

    def __init__(self):
        self._plagiarism_states: Dict[str, str] = {}
        self._plagiarism_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_winnow_hash_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_ast_fingerprint(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for AstFingerprint to target_state."""
        current = self._plagiarism_states.get(entity_id, "SCANNED")
        allowed = self.TRANSITIONS_PLG.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed plagiarism transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked plagiarism transition {current} -> {target_state}"
        self._plagiarism_states[entity_id] = target_state
        self._plagiarism_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class PlagiarismWorkflowStateMachineWinnowHashRecord:
    """Finite State Machine Engine record for WinnowHash in Plagiarism (PLG)."""
    winnow_hash_id: str
    plagiarism_wostma_stage: str = "SCANNED"
    jaccard_sim_wostma: float = 22.6
    plg_wostma_winnow_tags: List[str] = field(default_factory=lambda: ["PLG", "wostma", "winnow_hash"])
    plg_wostma_winnow_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_winnow_hash_score_wostma(self, weight: float = 1.29) -> float:
        """Evaluate wostma weighted jaccard_sim score for WinnowHash."""
        plg_wostma_winnow_raw = (self.jaccard_sim_wostma * weight) + 2.6
        plg_wostma_winnow_clamped = max(20.0, min(119.0, plg_wostma_winnow_raw))
        return round(plg_wostma_winnow_clamped, 4)

    def validate_winnow_hash_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify WinnowHash workflow_state_machine invariants and jaccard_sim bounds [20.0, 119.0]."""
        plg_wostma_winnow_issues: List[str] = []
        if not self.winnow_hash_id:
            plg_wostma_winnow_issues.append("PLG-wostma-01: missing winnow_hash_id")
        if self.jaccard_sim_wostma < 20.0 or self.jaccard_sim_wostma > 119.0:
            plg_wostma_winnow_issues.append(f"PLG-wostma-01: jaccard_sim={self.jaccard_sim_wostma} outside [20.0, 119.0]")
        if self.plagiarism_wostma_stage not in PLG_WORKFLOW_STATE_MACHINE_STATES:
            plg_wostma_winnow_issues.append(f"PLG-wostma-01: invalid stage {self.plagiarism_wostma_stage}")
        return len(plg_wostma_winnow_issues) == 0, plg_wostma_winnow_issues


class PlagiarismWorkflowStateMachineWinnowHashProcessor:
    """Finite State Machine Engine processor for WinnowHash within Plagiarism (PLG)."""

    PLG_WINNOW_HASH_LIMIT = 119
    PLG_WINNOW_HASH_FACTOR = 1.29

    def __init__(self):
        self._plg_wostma_winnow_registry: Dict[str, PlagiarismWorkflowStateMachineWinnowHashRecord] = {}
        self._plg_wostma_winnow_audit: List[str] = []

    def upsert_winnow_hash_wostma(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismWorkflowStateMachineWinnowHashRecord:
        """Create or update WinnowHash record with jaccard_sim in workflow_state_machine."""
        plg_wostma_winnow_rec = PlagiarismWorkflowStateMachineWinnowHashRecord(
            winnow_hash_id=rec_id,
            plagiarism_wostma_stage=stage,
            jaccard_sim_wostma=float(value),
        )
        self._plg_wostma_winnow_registry[rec_id] = plg_wostma_winnow_rec
        self._plg_wostma_winnow_audit.append(f"PLG:wostma:WinnowHash:{rec_id}={value:.2f}")
        return plg_wostma_winnow_rec

    def smooth_winnow_hash_series(self, plg_wostma_winnow_series: List[float], alpha: float = 0.24) -> Dict[str, Any]:
        """Apply exponential smoothing over WinnowHash jaccard_sim time series."""
        if not plg_wostma_winnow_series:
            return {"entity": "WinnowHash", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        plg_wostma_winnow_ema = plg_wostma_winnow_series[0] * self.PLG_WINNOW_HASH_FACTOR
        plg_wostma_winnow_prev = plg_wostma_winnow_ema
        for plg_wostma_winnow_pt in plg_wostma_winnow_series[1:]:
            plg_wostma_winnow_prev = plg_wostma_winnow_ema
            plg_wostma_winnow_adj = (plg_wostma_winnow_pt * self.PLG_WINNOW_HASH_FACTOR) + 2.6
            plg_wostma_winnow_ema = (alpha * plg_wostma_winnow_adj) + ((1.0 - alpha) * plg_wostma_winnow_ema)
        return {
            "entity": "WinnowHash",
            "metric": "jaccard_sim",
            "ema": round(plg_wostma_winnow_ema, 4),
            "slope": round(plg_wostma_winnow_ema - plg_wostma_winnow_prev, 4),
        }

    def filter_winnow_hash_above_wostma(self, min_jaccard_sim: float = 20.0) -> List[PlagiarismWorkflowStateMachineWinnowHashRecord]:
        """Return WinnowHash records in workflow_state_machine where jaccard_sim_wostma >= threshold."""
        return [r for r in self._plg_wostma_winnow_registry.values() if r.jaccard_sim_wostma >= min_jaccard_sim]

    def export_winnow_hash_snapshot_wostma(self) -> str:
        """Serialize WinnowHash workflow_state_machine registry state as JSON snapshot."""
        plg_wostma_winnow_rows = [
            {
                "id": r.winnow_hash_id,
                "stage": r.plagiarism_wostma_stage,
                "jaccard_sim": r.jaccard_sim_wostma,
                "score": r.compute_winnow_hash_score_wostma(),
            }
            for r in self._plg_wostma_winnow_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "workflow_state_machine", "entity": "WinnowHash", "rows": plg_wostma_winnow_rows}, indent=2)

@dataclass
class PlagiarismWorkflowStateMachineAstFingerprintRecord:
    """Finite State Machine Engine record for AstFingerprint in Plagiarism (PLG)."""
    ast_fingerprint_id: str
    plagiarism_wostma_stage: str = "COMPARED"
    kgram_overlap_wostma: float = 7.9
    plg_wostma_ast_fi_tags: List[str] = field(default_factory=lambda: ["PLG", "wostma", "ast_fingerprint"])
    plg_wostma_ast_fi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ast_fingerprint_score_wostma(self, weight: float = 1.46) -> float:
        """Evaluate wostma weighted kgram_overlap score for AstFingerprint."""
        plg_wostma_ast_fi_raw = (self.kgram_overlap_wostma * weight) + 1.9
        plg_wostma_ast_fi_clamped = max(6.0, min(148.0, plg_wostma_ast_fi_raw))
        return round(plg_wostma_ast_fi_clamped, 4)

    def validate_ast_fingerprint_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AstFingerprint workflow_state_machine invariants and kgram_overlap bounds [6.0, 148.0]."""
        plg_wostma_ast_fi_issues: List[str] = []
        if not self.ast_fingerprint_id:
            plg_wostma_ast_fi_issues.append("PLG-wostma-02: missing ast_fingerprint_id")
        if self.kgram_overlap_wostma < 6.0 or self.kgram_overlap_wostma > 148.0:
            plg_wostma_ast_fi_issues.append(f"PLG-wostma-02: kgram_overlap={self.kgram_overlap_wostma} outside [6.0, 148.0]")
        if self.plagiarism_wostma_stage not in PLG_WORKFLOW_STATE_MACHINE_STATES:
            plg_wostma_ast_fi_issues.append(f"PLG-wostma-02: invalid stage {self.plagiarism_wostma_stage}")
        return len(plg_wostma_ast_fi_issues) == 0, plg_wostma_ast_fi_issues


class PlagiarismWorkflowStateMachineAstFingerprintProcessor:
    """Finite State Machine Engine processor for AstFingerprint within Plagiarism (PLG)."""

    PLG_AST_FINGERPRINT_LIMIT = 148
    PLG_AST_FINGERPRINT_FACTOR = 1.46

    def __init__(self):
        self._plg_wostma_ast_fi_registry: Dict[str, PlagiarismWorkflowStateMachineAstFingerprintRecord] = {}
        self._plg_wostma_ast_fi_audit: List[str] = []

    def upsert_ast_fingerprint_wostma(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismWorkflowStateMachineAstFingerprintRecord:
        """Create or update AstFingerprint record with kgram_overlap in workflow_state_machine."""
        plg_wostma_ast_fi_rec = PlagiarismWorkflowStateMachineAstFingerprintRecord(
            ast_fingerprint_id=rec_id,
            plagiarism_wostma_stage=stage,
            kgram_overlap_wostma=float(value),
        )
        self._plg_wostma_ast_fi_registry[rec_id] = plg_wostma_ast_fi_rec
        self._plg_wostma_ast_fi_audit.append(f"PLG:wostma:AstFingerprint:{rec_id}={value:.2f}")
        return plg_wostma_ast_fi_rec

    def quantiles_ast_fingerprint_band(self, plg_wostma_ast_fi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AstFingerprint kgram_overlap."""
        if not plg_wostma_ast_fi_values:
            return {"entity": "AstFingerprint", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        plg_wostma_ast_fi_sorted = sorted(round(v * self.PLG_AST_FINGERPRINT_FACTOR + 1.9, 4) for v in plg_wostma_ast_fi_values)
        plg_wostma_ast_fi_k = len(plg_wostma_ast_fi_sorted) - 1
        plg_wostma_ast_fi_p25 = plg_wostma_ast_fi_sorted[int(0.25 * plg_wostma_ast_fi_k)]
        plg_wostma_ast_fi_p50 = plg_wostma_ast_fi_sorted[int(0.50 * plg_wostma_ast_fi_k)]
        plg_wostma_ast_fi_p90 = plg_wostma_ast_fi_sorted[int(0.90 * plg_wostma_ast_fi_k)]
        return {
            "entity": "AstFingerprint",
            "metric": "kgram_overlap",
            "p25": plg_wostma_ast_fi_p25,
            "p50": plg_wostma_ast_fi_p50,
            "p90": plg_wostma_ast_fi_p90,
        }

    def filter_ast_fingerprint_above_wostma(self, min_kgram_overlap: float = 9.5) -> List[PlagiarismWorkflowStateMachineAstFingerprintRecord]:
        """Return AstFingerprint records in workflow_state_machine where kgram_overlap_wostma >= threshold."""
        return [r for r in self._plg_wostma_ast_fi_registry.values() if r.kgram_overlap_wostma >= min_kgram_overlap]

    def export_ast_fingerprint_snapshot_wostma(self) -> str:
        """Serialize AstFingerprint workflow_state_machine registry state as JSON snapshot."""
        plg_wostma_ast_fi_rows = [
            {
                "id": r.ast_fingerprint_id,
                "stage": r.plagiarism_wostma_stage,
                "kgram_overlap": r.kgram_overlap_wostma,
                "score": r.compute_ast_fingerprint_score_wostma(),
            }
            for r in self._plg_wostma_ast_fi_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "workflow_state_machine", "entity": "AstFingerprint", "rows": plg_wostma_ast_fi_rows}, indent=2)

@dataclass
class PlagiarismWorkflowStateMachineNgramWindowRecord:
    """Finite State Machine Engine record for NgramWindow in Plagiarism (PLG)."""
    ngram_window_id: str
    plagiarism_wostma_stage: str = "FLAGGED"
    ast_distance_wostma: float = 18.2
    plg_wostma_ngram__tags: List[str] = field(default_factory=lambda: ["PLG", "wostma", "ngram_window"])
    plg_wostma_ngram__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ngram_window_score_wostma(self, weight: float = 1.63) -> float:
        """Evaluate wostma weighted ast_distance score for NgramWindow."""
        plg_wostma_ngram__raw = (self.ast_distance_wostma * weight) + 1.2
        plg_wostma_ngram__clamped = max(17.0, min(177.0, plg_wostma_ngram__raw))
        return round(plg_wostma_ngram__clamped, 4)

    def validate_ngram_window_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify NgramWindow workflow_state_machine invariants and ast_distance bounds [17.0, 177.0]."""
        plg_wostma_ngram__issues: List[str] = []
        if not self.ngram_window_id:
            plg_wostma_ngram__issues.append("PLG-wostma-03: missing ngram_window_id")
        if self.ast_distance_wostma < 17.0 or self.ast_distance_wostma > 177.0:
            plg_wostma_ngram__issues.append(f"PLG-wostma-03: ast_distance={self.ast_distance_wostma} outside [17.0, 177.0]")
        if self.plagiarism_wostma_stage not in PLG_WORKFLOW_STATE_MACHINE_STATES:
            plg_wostma_ngram__issues.append(f"PLG-wostma-03: invalid stage {self.plagiarism_wostma_stage}")
        return len(plg_wostma_ngram__issues) == 0, plg_wostma_ngram__issues


class PlagiarismWorkflowStateMachineNgramWindowProcessor:
    """Finite State Machine Engine processor for NgramWindow within Plagiarism (PLG)."""

    PLG_NGRAM_WINDOW_LIMIT = 177
    PLG_NGRAM_WINDOW_FACTOR = 1.63

    def __init__(self):
        self._plg_wostma_ngram__registry: Dict[str, PlagiarismWorkflowStateMachineNgramWindowRecord] = {}
        self._plg_wostma_ngram__audit: List[str] = []

    def upsert_ngram_window_wostma(self, rec_id: str, value: float, stage: str = "FLAGGED") -> PlagiarismWorkflowStateMachineNgramWindowRecord:
        """Create or update NgramWindow record with ast_distance in workflow_state_machine."""
        plg_wostma_ngram__rec = PlagiarismWorkflowStateMachineNgramWindowRecord(
            ngram_window_id=rec_id,
            plagiarism_wostma_stage=stage,
            ast_distance_wostma=float(value),
        )
        self._plg_wostma_ngram__registry[rec_id] = plg_wostma_ngram__rec
        self._plg_wostma_ngram__audit.append(f"PLG:wostma:NgramWindow:{rec_id}={value:.2f}")
        return plg_wostma_ngram__rec

    def audit_ngram_window_drift(self, plg_wostma_ngram__obs: List[float]) -> Dict[str, Any]:
        """Evaluate NgramWindow threshold drift and integrity digest."""
        plg_wostma_ngram__breaches = [x for x in plg_wostma_ngram__obs if x < 17.0 or x > 177.0]
        plg_wostma_ngram__digest_src = f"PLG:wostma:NgramWindow:{len(plg_wostma_ngram__obs)}:{len(plg_wostma_ngram__breaches)}"
        plg_wostma_ngram__digest = hashlib.sha256(plg_wostma_ngram__digest_src.encode("utf-8")).hexdigest()[:16]
        plg_wostma_ngram__ratio = round(len(plg_wostma_ngram__breaches) / float(len(plg_wostma_ngram__obs)), 4) if plg_wostma_ngram__obs else 0.0
        return {
            "entity": "NgramWindow",
            "total": len(plg_wostma_ngram__obs),
            "breaches": len(plg_wostma_ngram__breaches),
            "breach_ratio": plg_wostma_ngram__ratio,
            "digest": plg_wostma_ngram__digest,
        }

    def filter_ngram_window_above_wostma(self, min_ast_distance: float = 24.0) -> List[PlagiarismWorkflowStateMachineNgramWindowRecord]:
        """Return NgramWindow records in workflow_state_machine where ast_distance_wostma >= threshold."""
        return [r for r in self._plg_wostma_ngram__registry.values() if r.ast_distance_wostma >= min_ast_distance]

    def export_ngram_window_snapshot_wostma(self) -> str:
        """Serialize NgramWindow workflow_state_machine registry state as JSON snapshot."""
        plg_wostma_ngram__rows = [
            {
                "id": r.ngram_window_id,
                "stage": r.plagiarism_wostma_stage,
                "ast_distance": r.ast_distance_wostma,
                "score": r.compute_ngram_window_score_wostma(),
            }
            for r in self._plg_wostma_ngram__registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "workflow_state_machine", "entity": "NgramWindow", "rows": plg_wostma_ngram__rows}, indent=2)

@dataclass
class PlagiarismWorkflowStateMachineSimilarityPairRecord:
    """Finite State Machine Engine record for SimilarityPair in Plagiarism (PLG)."""
    similarity_pair_id: str
    plagiarism_wostma_stage: str = "CLEARED"
    match_tokens_wostma: float = 3.5
    plg_wostma_simila_tags: List[str] = field(default_factory=lambda: ["PLG", "wostma", "similarity_pair"])
    plg_wostma_simila_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_similarity_pair_score_wostma(self, weight: float = 1.8) -> float:
        """Evaluate wostma weighted match_tokens score for SimilarityPair."""
        plg_wostma_simila_raw = (self.match_tokens_wostma * weight) + 0.5
        plg_wostma_simila_clamped = max(3.0, min(56.0, plg_wostma_simila_raw))
        return round(plg_wostma_simila_clamped, 4)

    def validate_similarity_pair_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SimilarityPair workflow_state_machine invariants and match_tokens bounds [3.0, 56.0]."""
        plg_wostma_simila_issues: List[str] = []
        if not self.similarity_pair_id:
            plg_wostma_simila_issues.append("PLG-wostma-04: missing similarity_pair_id")
        if self.match_tokens_wostma < 3.0 or self.match_tokens_wostma > 56.0:
            plg_wostma_simila_issues.append(f"PLG-wostma-04: match_tokens={self.match_tokens_wostma} outside [3.0, 56.0]")
        if self.plagiarism_wostma_stage not in PLG_WORKFLOW_STATE_MACHINE_STATES:
            plg_wostma_simila_issues.append(f"PLG-wostma-04: invalid stage {self.plagiarism_wostma_stage}")
        return len(plg_wostma_simila_issues) == 0, plg_wostma_simila_issues


class PlagiarismWorkflowStateMachineSimilarityPairProcessor:
    """Finite State Machine Engine processor for SimilarityPair within Plagiarism (PLG)."""

    PLG_SIMILARITY_PAIR_LIMIT = 56
    PLG_SIMILARITY_PAIR_FACTOR = 1.8

    def __init__(self):
        self._plg_wostma_simila_registry: Dict[str, PlagiarismWorkflowStateMachineSimilarityPairRecord] = {}
        self._plg_wostma_simila_audit: List[str] = []

    def upsert_similarity_pair_wostma(self, rec_id: str, value: float, stage: str = "CLEARED") -> PlagiarismWorkflowStateMachineSimilarityPairRecord:
        """Create or update SimilarityPair record with match_tokens in workflow_state_machine."""
        plg_wostma_simila_rec = PlagiarismWorkflowStateMachineSimilarityPairRecord(
            similarity_pair_id=rec_id,
            plagiarism_wostma_stage=stage,
            match_tokens_wostma=float(value),
        )
        self._plg_wostma_simila_registry[rec_id] = plg_wostma_simila_rec
        self._plg_wostma_simila_audit.append(f"PLG:wostma:SimilarityPair:{rec_id}={value:.2f}")
        return plg_wostma_simila_rec

    def entropy_similarity_pair_buckets(self, plg_wostma_simila_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SimilarityPair."""
        if not plg_wostma_simila_points:
            return {"entity": "SimilarityPair", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        plg_wostma_simila_lo, plg_wostma_simila_hi = min(plg_wostma_simila_points), max(plg_wostma_simila_points)
        plg_wostma_simila_span = (plg_wostma_simila_hi - plg_wostma_simila_lo) or 1.0
        plg_wostma_simila_hist = [0] * bins
        for plg_wostma_simila_p in plg_wostma_simila_points:
            plg_wostma_simila_bi = min(bins - 1, int(((plg_wostma_simila_p - plg_wostma_simila_lo) / plg_wostma_simila_span) * bins))
            plg_wostma_simila_hist[plg_wostma_simila_bi] += 1
        plg_wostma_simila_tot = float(len(plg_wostma_simila_points))
        plg_wostma_simila_ent = -sum((c / plg_wostma_simila_tot) * math.log2(c / plg_wostma_simila_tot) for c in plg_wostma_simila_hist if c > 0)
        return {
            "entity": "SimilarityPair",
            "bins": plg_wostma_simila_hist,
            "entropy": round(plg_wostma_simila_ent, 4),
        }

    def filter_similarity_pair_above_wostma(self, min_match_tokens: float = 13.5) -> List[PlagiarismWorkflowStateMachineSimilarityPairRecord]:
        """Return SimilarityPair records in workflow_state_machine where match_tokens_wostma >= threshold."""
        return [r for r in self._plg_wostma_simila_registry.values() if r.match_tokens_wostma >= min_match_tokens]

    def export_similarity_pair_snapshot_wostma(self) -> str:
        """Serialize SimilarityPair workflow_state_machine registry state as JSON snapshot."""
        plg_wostma_simila_rows = [
            {
                "id": r.similarity_pair_id,
                "stage": r.plagiarism_wostma_stage,
                "match_tokens": r.match_tokens_wostma,
                "score": r.compute_similarity_pair_score_wostma(),
            }
            for r in self._plg_wostma_simila_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "workflow_state_machine", "entity": "SimilarityPair", "rows": plg_wostma_simila_rows}, indent=2)

@dataclass
class PlagiarismWorkflowStateMachineExclusionMaskRecord:
    """Finite State Machine Engine record for ExclusionMask in Plagiarism (PLG)."""
    exclusion_mask_id: str
    plagiarism_wostma_stage: str = "SCANNED"
    jaccard_sim_wostma: float = 18.5
    plg_wostma_exclus_tags: List[str] = field(default_factory=lambda: ["PLG", "wostma", "exclusion_mask"])
    plg_wostma_exclus_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exclusion_mask_score_wostma(self, weight: float = 1.12) -> float:
        """Evaluate wostma weighted jaccard_sim score for ExclusionMask."""
        plg_wostma_exclus_raw = (self.jaccard_sim_wostma * weight) + 4.5
        plg_wostma_exclus_clamped = max(14.0, min(85.0, plg_wostma_exclus_raw))
        return round(plg_wostma_exclus_clamped, 4)

    def validate_exclusion_mask_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ExclusionMask workflow_state_machine invariants and jaccard_sim bounds [14.0, 85.0]."""
        plg_wostma_exclus_issues: List[str] = []
        if not self.exclusion_mask_id:
            plg_wostma_exclus_issues.append("PLG-wostma-05: missing exclusion_mask_id")
        if self.jaccard_sim_wostma < 14.0 or self.jaccard_sim_wostma > 85.0:
            plg_wostma_exclus_issues.append(f"PLG-wostma-05: jaccard_sim={self.jaccard_sim_wostma} outside [14.0, 85.0]")
        if self.plagiarism_wostma_stage not in PLG_WORKFLOW_STATE_MACHINE_STATES:
            plg_wostma_exclus_issues.append(f"PLG-wostma-05: invalid stage {self.plagiarism_wostma_stage}")
        return len(plg_wostma_exclus_issues) == 0, plg_wostma_exclus_issues


class PlagiarismWorkflowStateMachineExclusionMaskProcessor:
    """Finite State Machine Engine processor for ExclusionMask within Plagiarism (PLG)."""

    PLG_EXCLUSION_MASK_LIMIT = 85
    PLG_EXCLUSION_MASK_FACTOR = 1.12

    def __init__(self):
        self._plg_wostma_exclus_registry: Dict[str, PlagiarismWorkflowStateMachineExclusionMaskRecord] = {}
        self._plg_wostma_exclus_audit: List[str] = []

    def upsert_exclusion_mask_wostma(self, rec_id: str, value: float, stage: str = "SCANNED") -> PlagiarismWorkflowStateMachineExclusionMaskRecord:
        """Create or update ExclusionMask record with jaccard_sim in workflow_state_machine."""
        plg_wostma_exclus_rec = PlagiarismWorkflowStateMachineExclusionMaskRecord(
            exclusion_mask_id=rec_id,
            plagiarism_wostma_stage=stage,
            jaccard_sim_wostma=float(value),
        )
        self._plg_wostma_exclus_registry[rec_id] = plg_wostma_exclus_rec
        self._plg_wostma_exclus_audit.append(f"PLG:wostma:ExclusionMask:{rec_id}={value:.2f}")
        return plg_wostma_exclus_rec

    def evaluate_exclusion_mask_cohort(self, plg_wostma_exclus_samples: List[float]) -> Dict[str, Any]:
        """Compute ExclusionMask cohort dispersion and z-score outlier count."""
        if not plg_wostma_exclus_samples:
            return {"entity": "ExclusionMask", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        plg_wostma_exclus_scaled = [round((v * self.PLG_EXCLUSION_MASK_FACTOR) + 4.5, 4) for v in plg_wostma_exclus_samples]
        plg_wostma_exclus_n = len(plg_wostma_exclus_scaled)
        plg_wostma_exclus_mean = sum(plg_wostma_exclus_scaled) / float(plg_wostma_exclus_n)
        plg_wostma_exclus_var = sum((x - plg_wostma_exclus_mean) ** 2 for x in plg_wostma_exclus_scaled) / float(plg_wostma_exclus_n)
        plg_wostma_exclus_std = math.sqrt(plg_wostma_exclus_var) or 1e-6
        plg_wostma_exclus_outliers = sum(1 for x in plg_wostma_exclus_scaled if abs(x - plg_wostma_exclus_mean) > 2.0 * plg_wostma_exclus_std)
        return {
            "entity": "ExclusionMask",
            "metric": "jaccard_sim",
            "count": plg_wostma_exclus_n,
            "mean": round(plg_wostma_exclus_mean, 4),
            "std_dev": round(plg_wostma_exclus_std, 4),
            "outliers": plg_wostma_exclus_outliers,
        }

    def filter_exclusion_mask_above_wostma(self, min_jaccard_sim: float = 28.0) -> List[PlagiarismWorkflowStateMachineExclusionMaskRecord]:
        """Return ExclusionMask records in workflow_state_machine where jaccard_sim_wostma >= threshold."""
        return [r for r in self._plg_wostma_exclus_registry.values() if r.jaccard_sim_wostma >= min_jaccard_sim]

    def export_exclusion_mask_snapshot_wostma(self) -> str:
        """Serialize ExclusionMask workflow_state_machine registry state as JSON snapshot."""
        plg_wostma_exclus_rows = [
            {
                "id": r.exclusion_mask_id,
                "stage": r.plagiarism_wostma_stage,
                "jaccard_sim": r.jaccard_sim_wostma,
                "score": r.compute_exclusion_mask_score_wostma(),
            }
            for r in self._plg_wostma_exclus_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "workflow_state_machine", "entity": "ExclusionMask", "rows": plg_wostma_exclus_rows}, indent=2)

@dataclass
class PlagiarismWorkflowStateMachineCaseReportRecord:
    """Finite State Machine Engine record for CaseReport in Plagiarism (PLG)."""
    case_report_id: str
    plagiarism_wostma_stage: str = "COMPARED"
    kgram_overlap_wostma: float = 28.8
    plg_wostma_case_r_tags: List[str] = field(default_factory=lambda: ["PLG", "wostma", "case_report"])
    plg_wostma_case_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_case_report_score_wostma(self, weight: float = 1.29) -> float:
        """Evaluate wostma weighted kgram_overlap score for CaseReport."""
        plg_wostma_case_r_raw = (self.kgram_overlap_wostma * weight) + 3.8
        plg_wostma_case_r_clamped = max(25.0, min(114.0, plg_wostma_case_r_raw))
        return round(plg_wostma_case_r_clamped, 4)

    def validate_case_report_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CaseReport workflow_state_machine invariants and kgram_overlap bounds [25.0, 114.0]."""
        plg_wostma_case_r_issues: List[str] = []
        if not self.case_report_id:
            plg_wostma_case_r_issues.append("PLG-wostma-06: missing case_report_id")
        if self.kgram_overlap_wostma < 25.0 or self.kgram_overlap_wostma > 114.0:
            plg_wostma_case_r_issues.append(f"PLG-wostma-06: kgram_overlap={self.kgram_overlap_wostma} outside [25.0, 114.0]")
        if self.plagiarism_wostma_stage not in PLG_WORKFLOW_STATE_MACHINE_STATES:
            plg_wostma_case_r_issues.append(f"PLG-wostma-06: invalid stage {self.plagiarism_wostma_stage}")
        return len(plg_wostma_case_r_issues) == 0, plg_wostma_case_r_issues


class PlagiarismWorkflowStateMachineCaseReportProcessor:
    """Finite State Machine Engine processor for CaseReport within Plagiarism (PLG)."""

    PLG_CASE_REPORT_LIMIT = 114
    PLG_CASE_REPORT_FACTOR = 1.29

    def __init__(self):
        self._plg_wostma_case_r_registry: Dict[str, PlagiarismWorkflowStateMachineCaseReportRecord] = {}
        self._plg_wostma_case_r_audit: List[str] = []

    def upsert_case_report_wostma(self, rec_id: str, value: float, stage: str = "COMPARED") -> PlagiarismWorkflowStateMachineCaseReportRecord:
        """Create or update CaseReport record with kgram_overlap in workflow_state_machine."""
        plg_wostma_case_r_rec = PlagiarismWorkflowStateMachineCaseReportRecord(
            case_report_id=rec_id,
            plagiarism_wostma_stage=stage,
            kgram_overlap_wostma=float(value),
        )
        self._plg_wostma_case_r_registry[rec_id] = plg_wostma_case_r_rec
        self._plg_wostma_case_r_audit.append(f"PLG:wostma:CaseReport:{rec_id}={value:.2f}")
        return plg_wostma_case_r_rec

    def smooth_case_report_series(self, plg_wostma_case_r_series: List[float], alpha: float = 0.29) -> Dict[str, Any]:
        """Apply exponential smoothing over CaseReport kgram_overlap time series."""
        if not plg_wostma_case_r_series:
            return {"entity": "CaseReport", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        plg_wostma_case_r_ema = plg_wostma_case_r_series[0] * self.PLG_CASE_REPORT_FACTOR
        plg_wostma_case_r_prev = plg_wostma_case_r_ema
        for plg_wostma_case_r_pt in plg_wostma_case_r_series[1:]:
            plg_wostma_case_r_prev = plg_wostma_case_r_ema
            plg_wostma_case_r_adj = (plg_wostma_case_r_pt * self.PLG_CASE_REPORT_FACTOR) + 3.8
            plg_wostma_case_r_ema = (alpha * plg_wostma_case_r_adj) + ((1.0 - alpha) * plg_wostma_case_r_ema)
        return {
            "entity": "CaseReport",
            "metric": "kgram_overlap",
            "ema": round(plg_wostma_case_r_ema, 4),
            "slope": round(plg_wostma_case_r_ema - plg_wostma_case_r_prev, 4),
        }

    def filter_case_report_above_wostma(self, min_kgram_overlap: float = 42.5) -> List[PlagiarismWorkflowStateMachineCaseReportRecord]:
        """Return CaseReport records in workflow_state_machine where kgram_overlap_wostma >= threshold."""
        return [r for r in self._plg_wostma_case_r_registry.values() if r.kgram_overlap_wostma >= min_kgram_overlap]

    def export_case_report_snapshot_wostma(self) -> str:
        """Serialize CaseReport workflow_state_machine registry state as JSON snapshot."""
        plg_wostma_case_r_rows = [
            {
                "id": r.case_report_id,
                "stage": r.plagiarism_wostma_stage,
                "kgram_overlap": r.kgram_overlap_wostma,
                "score": r.compute_case_report_score_wostma(),
            }
            for r in self._plg_wostma_case_r_registry.values()
        ]
        return json.dumps({"domain": "plagiarism", "module": "workflow_state_machine", "entity": "CaseReport", "rows": plg_wostma_case_r_rows}, indent=2)
