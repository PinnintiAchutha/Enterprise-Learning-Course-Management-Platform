"""Enterprise LMS Search: Finite State Machine Engine.

Domain Code: SRC | Module: search.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for InvertedPosting, TfIdfVector, and FuzzyTriGram.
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

SRC_WORKFLOW_STATE_MACHINE_VERSION = "2.6.5"
SRC_WORKFLOW_STATE_MACHINE_SEED = 425
SRC_WORKFLOW_STATE_MACHINE_STATES = ('TOKENIZED', 'INDEXED', 'RANKED', 'CACHED')
SRC_WORKFLOW_STATE_MACHINE_METRICS = ('bm25_score', 'edit_dist', 'query_ms', 'recall_pct')


@dataclass
class SearchWorkflowStateMachineDescriptor:
    """Typed descriptor for Search InvertedPosting (SRC)."""
    search_uid: str = field(default_factory=lambda: f"SRC-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "InvertedPosting"
    lifecycle_state: str = "TOKENIZED"
    bm25_score: float = 0.5
    edit_dist: float = 1.25
    query_ms: float = 75.0
    recall_pct: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["search", "src", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_src(self) -> str:
        """Generate deterministic SHA-256 signature for InvertedPosting."""
        raw_str = f"{self.search_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.bm25_score:.4f}|src_workflow_state_machine_425"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_src_map(self) -> Dict[str, Any]:
        """Convert InvertedPosting descriptor to canonical dictionary."""
        return {
            "search_uid": self.search_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "bm25_score": self.bm25_score,
            "edit_dist": self.edit_dist,
            "query_ms": self.query_ms,
            "recall_pct": self.recall_pct,
            "signature": self.signature_src(),
        }

class SearchWorkflowStateMachineMachine:
    """Deterministic finite state machine for Search (SRC)."""

    TRANSITIONS_SRC: Dict[str, Set[str]] = {
        "TOKENIZED": {"INDEXED", "CACHED"},
        "INDEXED": {"RANKED", "CACHED"},
        "RANKED": {"CACHED", "INDEXED"},
        "CACHED": set(),
    }

    def __init__(self):
        self._search_states: Dict[str, str] = {}
        self._search_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_inverted_posting_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_tf_idf_vector(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for TfIdfVector to target_state."""
        current = self._search_states.get(entity_id, "TOKENIZED")
        allowed = self.TRANSITIONS_SRC.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed search transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked search transition {current} -> {target_state}"
        self._search_states[entity_id] = target_state
        self._search_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class SearchWorkflowStateMachineInvertedPostingRecord:
    """Finite State Machine Engine record for InvertedPosting in Search (SRC)."""
    inverted_posting_id: str
    search_wostma_stage: str = "TOKENIZED"
    bm25_score_wostma: float = 1.6
    src_wostma_invert_tags: List[str] = field(default_factory=lambda: ["SRC", "wostma", "inverted_posting"])
    src_wostma_invert_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inverted_posting_score_wostma(self, weight: float = 1.0) -> float:
        """Evaluate wostma weighted bm25_score score for InvertedPosting."""
        src_wostma_invert_raw = (self.bm25_score_wostma * weight) + 0.6
        src_wostma_invert_clamped = max(1.0, min(175.0, src_wostma_invert_raw))
        return round(src_wostma_invert_clamped, 4)

    def validate_inverted_posting_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify InvertedPosting workflow_state_machine invariants and bm25_score bounds [1.0, 175.0]."""
        src_wostma_invert_issues: List[str] = []
        if not self.inverted_posting_id:
            src_wostma_invert_issues.append("SRC-wostma-01: missing inverted_posting_id")
        if self.bm25_score_wostma < 1.0 or self.bm25_score_wostma > 175.0:
            src_wostma_invert_issues.append(f"SRC-wostma-01: bm25_score={self.bm25_score_wostma} outside [1.0, 175.0]")
        if self.search_wostma_stage not in SRC_WORKFLOW_STATE_MACHINE_STATES:
            src_wostma_invert_issues.append(f"SRC-wostma-01: invalid stage {self.search_wostma_stage}")
        return len(src_wostma_invert_issues) == 0, src_wostma_invert_issues


class SearchWorkflowStateMachineInvertedPostingProcessor:
    """Finite State Machine Engine processor for InvertedPosting within Search (SRC)."""

    SRC_INVERTED_POSTING_LIMIT = 175
    SRC_INVERTED_POSTING_FACTOR = 1.0

    def __init__(self):
        self._src_wostma_invert_registry: Dict[str, SearchWorkflowStateMachineInvertedPostingRecord] = {}
        self._src_wostma_invert_audit: List[str] = []

    def upsert_inverted_posting_wostma(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchWorkflowStateMachineInvertedPostingRecord:
        """Create or update InvertedPosting record with bm25_score in workflow_state_machine."""
        src_wostma_invert_rec = SearchWorkflowStateMachineInvertedPostingRecord(
            inverted_posting_id=rec_id,
            search_wostma_stage=stage,
            bm25_score_wostma=float(value),
        )
        self._src_wostma_invert_registry[rec_id] = src_wostma_invert_rec
        self._src_wostma_invert_audit.append(f"SRC:wostma:InvertedPosting:{rec_id}={value:.2f}")
        return src_wostma_invert_rec

    def smooth_inverted_posting_series(self, src_wostma_invert_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over InvertedPosting bm25_score time series."""
        if not src_wostma_invert_series:
            return {"entity": "InvertedPosting", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        src_wostma_invert_ema = src_wostma_invert_series[0] * self.SRC_INVERTED_POSTING_FACTOR
        src_wostma_invert_prev = src_wostma_invert_ema
        for src_wostma_invert_pt in src_wostma_invert_series[1:]:
            src_wostma_invert_prev = src_wostma_invert_ema
            src_wostma_invert_adj = (src_wostma_invert_pt * self.SRC_INVERTED_POSTING_FACTOR) + 0.6
            src_wostma_invert_ema = (alpha * src_wostma_invert_adj) + ((1.0 - alpha) * src_wostma_invert_ema)
        return {
            "entity": "InvertedPosting",
            "metric": "bm25_score",
            "ema": round(src_wostma_invert_ema, 4),
            "slope": round(src_wostma_invert_ema - src_wostma_invert_prev, 4),
        }

    def filter_inverted_posting_above_wostma(self, min_bm25_score: float = 1.0) -> List[SearchWorkflowStateMachineInvertedPostingRecord]:
        """Return InvertedPosting records in workflow_state_machine where bm25_score_wostma >= threshold."""
        return [r for r in self._src_wostma_invert_registry.values() if r.bm25_score_wostma >= min_bm25_score]

    def export_inverted_posting_snapshot_wostma(self) -> str:
        """Serialize InvertedPosting workflow_state_machine registry state as JSON snapshot."""
        src_wostma_invert_rows = [
            {
                "id": r.inverted_posting_id,
                "stage": r.search_wostma_stage,
                "bm25_score": r.bm25_score_wostma,
                "score": r.compute_inverted_posting_score_wostma(),
            }
            for r in self._src_wostma_invert_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "workflow_state_machine", "entity": "InvertedPosting", "rows": src_wostma_invert_rows}, indent=2)

@dataclass
class SearchWorkflowStateMachineTfIdfVectorRecord:
    """Finite State Machine Engine record for TfIdfVector in Search (SRC)."""
    tf_idf_vector_id: str
    search_wostma_stage: str = "INDEXED"
    edit_dist_wostma: float = 12.8
    src_wostma_tf_idf_tags: List[str] = field(default_factory=lambda: ["SRC", "wostma", "tf_idf_vector"])
    src_wostma_tf_idf_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tf_idf_vector_score_wostma(self, weight: float = 1.17) -> float:
        """Evaluate wostma weighted edit_dist score for TfIdfVector."""
        src_wostma_tf_idf_raw = (self.edit_dist_wostma * weight) + 0.8
        src_wostma_tf_idf_clamped = max(12.0, min(54.0, src_wostma_tf_idf_raw))
        return round(src_wostma_tf_idf_clamped, 4)

    def validate_tf_idf_vector_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TfIdfVector workflow_state_machine invariants and edit_dist bounds [12.0, 54.0]."""
        src_wostma_tf_idf_issues: List[str] = []
        if not self.tf_idf_vector_id:
            src_wostma_tf_idf_issues.append("SRC-wostma-02: missing tf_idf_vector_id")
        if self.edit_dist_wostma < 12.0 or self.edit_dist_wostma > 54.0:
            src_wostma_tf_idf_issues.append(f"SRC-wostma-02: edit_dist={self.edit_dist_wostma} outside [12.0, 54.0]")
        if self.search_wostma_stage not in SRC_WORKFLOW_STATE_MACHINE_STATES:
            src_wostma_tf_idf_issues.append(f"SRC-wostma-02: invalid stage {self.search_wostma_stage}")
        return len(src_wostma_tf_idf_issues) == 0, src_wostma_tf_idf_issues


class SearchWorkflowStateMachineTfIdfVectorProcessor:
    """Finite State Machine Engine processor for TfIdfVector within Search (SRC)."""

    SRC_TF_IDF_VECTOR_LIMIT = 54
    SRC_TF_IDF_VECTOR_FACTOR = 1.17

    def __init__(self):
        self._src_wostma_tf_idf_registry: Dict[str, SearchWorkflowStateMachineTfIdfVectorRecord] = {}
        self._src_wostma_tf_idf_audit: List[str] = []

    def upsert_tf_idf_vector_wostma(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchWorkflowStateMachineTfIdfVectorRecord:
        """Create or update TfIdfVector record with edit_dist in workflow_state_machine."""
        src_wostma_tf_idf_rec = SearchWorkflowStateMachineTfIdfVectorRecord(
            tf_idf_vector_id=rec_id,
            search_wostma_stage=stage,
            edit_dist_wostma=float(value),
        )
        self._src_wostma_tf_idf_registry[rec_id] = src_wostma_tf_idf_rec
        self._src_wostma_tf_idf_audit.append(f"SRC:wostma:TfIdfVector:{rec_id}={value:.2f}")
        return src_wostma_tf_idf_rec

    def quantiles_tf_idf_vector_band(self, src_wostma_tf_idf_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TfIdfVector edit_dist."""
        if not src_wostma_tf_idf_values:
            return {"entity": "TfIdfVector", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        src_wostma_tf_idf_sorted = sorted(round(v * self.SRC_TF_IDF_VECTOR_FACTOR + 0.8, 4) for v in src_wostma_tf_idf_values)
        src_wostma_tf_idf_k = len(src_wostma_tf_idf_sorted) - 1
        src_wostma_tf_idf_p25 = src_wostma_tf_idf_sorted[int(0.25 * src_wostma_tf_idf_k)]
        src_wostma_tf_idf_p50 = src_wostma_tf_idf_sorted[int(0.50 * src_wostma_tf_idf_k)]
        src_wostma_tf_idf_p90 = src_wostma_tf_idf_sorted[int(0.90 * src_wostma_tf_idf_k)]
        return {
            "entity": "TfIdfVector",
            "metric": "edit_dist",
            "p25": src_wostma_tf_idf_p25,
            "p50": src_wostma_tf_idf_p50,
            "p90": src_wostma_tf_idf_p90,
        }

    def filter_tf_idf_vector_above_wostma(self, min_edit_dist: float = 15.5) -> List[SearchWorkflowStateMachineTfIdfVectorRecord]:
        """Return TfIdfVector records in workflow_state_machine where edit_dist_wostma >= threshold."""
        return [r for r in self._src_wostma_tf_idf_registry.values() if r.edit_dist_wostma >= min_edit_dist]

    def export_tf_idf_vector_snapshot_wostma(self) -> str:
        """Serialize TfIdfVector workflow_state_machine registry state as JSON snapshot."""
        src_wostma_tf_idf_rows = [
            {
                "id": r.tf_idf_vector_id,
                "stage": r.search_wostma_stage,
                "edit_dist": r.edit_dist_wostma,
                "score": r.compute_tf_idf_vector_score_wostma(),
            }
            for r in self._src_wostma_tf_idf_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "workflow_state_machine", "entity": "TfIdfVector", "rows": src_wostma_tf_idf_rows}, indent=2)

@dataclass
class SearchWorkflowStateMachineFuzzyTriGramRecord:
    """Finite State Machine Engine record for FuzzyTriGram in Search (SRC)."""
    fuzzy_tri_gram_id: str
    search_wostma_stage: str = "RANKED"
    query_ms_wostma: float = 24.0
    src_wostma_fuzzy__tags: List[str] = field(default_factory=lambda: ["SRC", "wostma", "fuzzy_tri_gram"])
    src_wostma_fuzzy__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_fuzzy_tri_gram_score_wostma(self, weight: float = 1.34) -> float:
        """Evaluate wostma weighted query_ms score for FuzzyTriGram."""
        src_wostma_fuzzy__raw = (self.query_ms_wostma * weight) + 1.0
        src_wostma_fuzzy__clamped = max(23.0, min(83.0, src_wostma_fuzzy__raw))
        return round(src_wostma_fuzzy__clamped, 4)

    def validate_fuzzy_tri_gram_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify FuzzyTriGram workflow_state_machine invariants and query_ms bounds [23.0, 83.0]."""
        src_wostma_fuzzy__issues: List[str] = []
        if not self.fuzzy_tri_gram_id:
            src_wostma_fuzzy__issues.append("SRC-wostma-03: missing fuzzy_tri_gram_id")
        if self.query_ms_wostma < 23.0 or self.query_ms_wostma > 83.0:
            src_wostma_fuzzy__issues.append(f"SRC-wostma-03: query_ms={self.query_ms_wostma} outside [23.0, 83.0]")
        if self.search_wostma_stage not in SRC_WORKFLOW_STATE_MACHINE_STATES:
            src_wostma_fuzzy__issues.append(f"SRC-wostma-03: invalid stage {self.search_wostma_stage}")
        return len(src_wostma_fuzzy__issues) == 0, src_wostma_fuzzy__issues


class SearchWorkflowStateMachineFuzzyTriGramProcessor:
    """Finite State Machine Engine processor for FuzzyTriGram within Search (SRC)."""

    SRC_FUZZY_TRI_GRAM_LIMIT = 83
    SRC_FUZZY_TRI_GRAM_FACTOR = 1.34

    def __init__(self):
        self._src_wostma_fuzzy__registry: Dict[str, SearchWorkflowStateMachineFuzzyTriGramRecord] = {}
        self._src_wostma_fuzzy__audit: List[str] = []

    def upsert_fuzzy_tri_gram_wostma(self, rec_id: str, value: float, stage: str = "RANKED") -> SearchWorkflowStateMachineFuzzyTriGramRecord:
        """Create or update FuzzyTriGram record with query_ms in workflow_state_machine."""
        src_wostma_fuzzy__rec = SearchWorkflowStateMachineFuzzyTriGramRecord(
            fuzzy_tri_gram_id=rec_id,
            search_wostma_stage=stage,
            query_ms_wostma=float(value),
        )
        self._src_wostma_fuzzy__registry[rec_id] = src_wostma_fuzzy__rec
        self._src_wostma_fuzzy__audit.append(f"SRC:wostma:FuzzyTriGram:{rec_id}={value:.2f}")
        return src_wostma_fuzzy__rec

    def audit_fuzzy_tri_gram_drift(self, src_wostma_fuzzy__obs: List[float]) -> Dict[str, Any]:
        """Evaluate FuzzyTriGram threshold drift and integrity digest."""
        src_wostma_fuzzy__breaches = [x for x in src_wostma_fuzzy__obs if x < 23.0 or x > 83.0]
        src_wostma_fuzzy__digest_src = f"SRC:wostma:FuzzyTriGram:{len(src_wostma_fuzzy__obs)}:{len(src_wostma_fuzzy__breaches)}"
        src_wostma_fuzzy__digest = hashlib.sha256(src_wostma_fuzzy__digest_src.encode("utf-8")).hexdigest()[:16]
        src_wostma_fuzzy__ratio = round(len(src_wostma_fuzzy__breaches) / float(len(src_wostma_fuzzy__obs)), 4) if src_wostma_fuzzy__obs else 0.0
        return {
            "entity": "FuzzyTriGram",
            "total": len(src_wostma_fuzzy__obs),
            "breaches": len(src_wostma_fuzzy__breaches),
            "breach_ratio": src_wostma_fuzzy__ratio,
            "digest": src_wostma_fuzzy__digest,
        }

    def filter_fuzzy_tri_gram_above_wostma(self, min_query_ms: float = 30.0) -> List[SearchWorkflowStateMachineFuzzyTriGramRecord]:
        """Return FuzzyTriGram records in workflow_state_machine where query_ms_wostma >= threshold."""
        return [r for r in self._src_wostma_fuzzy__registry.values() if r.query_ms_wostma >= min_query_ms]

    def export_fuzzy_tri_gram_snapshot_wostma(self) -> str:
        """Serialize FuzzyTriGram workflow_state_machine registry state as JSON snapshot."""
        src_wostma_fuzzy__rows = [
            {
                "id": r.fuzzy_tri_gram_id,
                "stage": r.search_wostma_stage,
                "query_ms": r.query_ms_wostma,
                "score": r.compute_fuzzy_tri_gram_score_wostma(),
            }
            for r in self._src_wostma_fuzzy__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "workflow_state_machine", "entity": "FuzzyTriGram", "rows": src_wostma_fuzzy__rows}, indent=2)

@dataclass
class SearchWorkflowStateMachineFacetBucketRecord:
    """Finite State Machine Engine record for FacetBucket in Search (SRC)."""
    facet_bucket_id: str
    search_wostma_stage: str = "CACHED"
    recall_pct_wostma: float = 10.2
    src_wostma_facet__tags: List[str] = field(default_factory=lambda: ["SRC", "wostma", "facet_bucket"])
    src_wostma_facet__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_facet_bucket_score_wostma(self, weight: float = 1.51) -> float:
        """Evaluate wostma weighted recall_pct score for FacetBucket."""
        src_wostma_facet__raw = (self.recall_pct_wostma * weight) + 1.2
        src_wostma_facet__clamped = max(9.0, min(112.0, src_wostma_facet__raw))
        return round(src_wostma_facet__clamped, 4)

    def validate_facet_bucket_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify FacetBucket workflow_state_machine invariants and recall_pct bounds [9.0, 112.0]."""
        src_wostma_facet__issues: List[str] = []
        if not self.facet_bucket_id:
            src_wostma_facet__issues.append("SRC-wostma-04: missing facet_bucket_id")
        if self.recall_pct_wostma < 9.0 or self.recall_pct_wostma > 112.0:
            src_wostma_facet__issues.append(f"SRC-wostma-04: recall_pct={self.recall_pct_wostma} outside [9.0, 112.0]")
        if self.search_wostma_stage not in SRC_WORKFLOW_STATE_MACHINE_STATES:
            src_wostma_facet__issues.append(f"SRC-wostma-04: invalid stage {self.search_wostma_stage}")
        return len(src_wostma_facet__issues) == 0, src_wostma_facet__issues


class SearchWorkflowStateMachineFacetBucketProcessor:
    """Finite State Machine Engine processor for FacetBucket within Search (SRC)."""

    SRC_FACET_BUCKET_LIMIT = 112
    SRC_FACET_BUCKET_FACTOR = 1.51

    def __init__(self):
        self._src_wostma_facet__registry: Dict[str, SearchWorkflowStateMachineFacetBucketRecord] = {}
        self._src_wostma_facet__audit: List[str] = []

    def upsert_facet_bucket_wostma(self, rec_id: str, value: float, stage: str = "CACHED") -> SearchWorkflowStateMachineFacetBucketRecord:
        """Create or update FacetBucket record with recall_pct in workflow_state_machine."""
        src_wostma_facet__rec = SearchWorkflowStateMachineFacetBucketRecord(
            facet_bucket_id=rec_id,
            search_wostma_stage=stage,
            recall_pct_wostma=float(value),
        )
        self._src_wostma_facet__registry[rec_id] = src_wostma_facet__rec
        self._src_wostma_facet__audit.append(f"SRC:wostma:FacetBucket:{rec_id}={value:.2f}")
        return src_wostma_facet__rec

    def entropy_facet_bucket_buckets(self, src_wostma_facet__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for FacetBucket."""
        if not src_wostma_facet__points:
            return {"entity": "FacetBucket", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        src_wostma_facet__lo, src_wostma_facet__hi = min(src_wostma_facet__points), max(src_wostma_facet__points)
        src_wostma_facet__span = (src_wostma_facet__hi - src_wostma_facet__lo) or 1.0
        src_wostma_facet__hist = [0] * bins
        for src_wostma_facet__p in src_wostma_facet__points:
            src_wostma_facet__bi = min(bins - 1, int(((src_wostma_facet__p - src_wostma_facet__lo) / src_wostma_facet__span) * bins))
            src_wostma_facet__hist[src_wostma_facet__bi] += 1
        src_wostma_facet__tot = float(len(src_wostma_facet__points))
        src_wostma_facet__ent = -sum((c / src_wostma_facet__tot) * math.log2(c / src_wostma_facet__tot) for c in src_wostma_facet__hist if c > 0)
        return {
            "entity": "FacetBucket",
            "bins": src_wostma_facet__hist,
            "entropy": round(src_wostma_facet__ent, 4),
        }

    def filter_facet_bucket_above_wostma(self, min_recall_pct: float = 19.5) -> List[SearchWorkflowStateMachineFacetBucketRecord]:
        """Return FacetBucket records in workflow_state_machine where recall_pct_wostma >= threshold."""
        return [r for r in self._src_wostma_facet__registry.values() if r.recall_pct_wostma >= min_recall_pct]

    def export_facet_bucket_snapshot_wostma(self) -> str:
        """Serialize FacetBucket workflow_state_machine registry state as JSON snapshot."""
        src_wostma_facet__rows = [
            {
                "id": r.facet_bucket_id,
                "stage": r.search_wostma_stage,
                "recall_pct": r.recall_pct_wostma,
                "score": r.compute_facet_bucket_score_wostma(),
            }
            for r in self._src_wostma_facet__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "workflow_state_machine", "entity": "FacetBucket", "rows": src_wostma_facet__rows}, indent=2)

@dataclass
class SearchWorkflowStateMachineRankBoosterRecord:
    """Finite State Machine Engine record for RankBooster in Search (SRC)."""
    rank_booster_id: str
    search_wostma_stage: str = "TOKENIZED"
    bm25_score_wostma: float = 21.4
    src_wostma_rank_b_tags: List[str] = field(default_factory=lambda: ["SRC", "wostma", "rank_booster"])
    src_wostma_rank_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rank_booster_score_wostma(self, weight: float = 1.68) -> float:
        """Evaluate wostma weighted bm25_score score for RankBooster."""
        src_wostma_rank_b_raw = (self.bm25_score_wostma * weight) + 1.4
        src_wostma_rank_b_clamped = max(20.0, min(141.0, src_wostma_rank_b_raw))
        return round(src_wostma_rank_b_clamped, 4)

    def validate_rank_booster_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RankBooster workflow_state_machine invariants and bm25_score bounds [20.0, 141.0]."""
        src_wostma_rank_b_issues: List[str] = []
        if not self.rank_booster_id:
            src_wostma_rank_b_issues.append("SRC-wostma-05: missing rank_booster_id")
        if self.bm25_score_wostma < 20.0 or self.bm25_score_wostma > 141.0:
            src_wostma_rank_b_issues.append(f"SRC-wostma-05: bm25_score={self.bm25_score_wostma} outside [20.0, 141.0]")
        if self.search_wostma_stage not in SRC_WORKFLOW_STATE_MACHINE_STATES:
            src_wostma_rank_b_issues.append(f"SRC-wostma-05: invalid stage {self.search_wostma_stage}")
        return len(src_wostma_rank_b_issues) == 0, src_wostma_rank_b_issues


class SearchWorkflowStateMachineRankBoosterProcessor:
    """Finite State Machine Engine processor for RankBooster within Search (SRC)."""

    SRC_RANK_BOOSTER_LIMIT = 141
    SRC_RANK_BOOSTER_FACTOR = 1.68

    def __init__(self):
        self._src_wostma_rank_b_registry: Dict[str, SearchWorkflowStateMachineRankBoosterRecord] = {}
        self._src_wostma_rank_b_audit: List[str] = []

    def upsert_rank_booster_wostma(self, rec_id: str, value: float, stage: str = "TOKENIZED") -> SearchWorkflowStateMachineRankBoosterRecord:
        """Create or update RankBooster record with bm25_score in workflow_state_machine."""
        src_wostma_rank_b_rec = SearchWorkflowStateMachineRankBoosterRecord(
            rank_booster_id=rec_id,
            search_wostma_stage=stage,
            bm25_score_wostma=float(value),
        )
        self._src_wostma_rank_b_registry[rec_id] = src_wostma_rank_b_rec
        self._src_wostma_rank_b_audit.append(f"SRC:wostma:RankBooster:{rec_id}={value:.2f}")
        return src_wostma_rank_b_rec

    def evaluate_rank_booster_cohort(self, src_wostma_rank_b_samples: List[float]) -> Dict[str, Any]:
        """Compute RankBooster cohort dispersion and z-score outlier count."""
        if not src_wostma_rank_b_samples:
            return {"entity": "RankBooster", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        src_wostma_rank_b_scaled = [round((v * self.SRC_RANK_BOOSTER_FACTOR) + 1.4, 4) for v in src_wostma_rank_b_samples]
        src_wostma_rank_b_n = len(src_wostma_rank_b_scaled)
        src_wostma_rank_b_mean = sum(src_wostma_rank_b_scaled) / float(src_wostma_rank_b_n)
        src_wostma_rank_b_var = sum((x - src_wostma_rank_b_mean) ** 2 for x in src_wostma_rank_b_scaled) / float(src_wostma_rank_b_n)
        src_wostma_rank_b_std = math.sqrt(src_wostma_rank_b_var) or 1e-6
        src_wostma_rank_b_outliers = sum(1 for x in src_wostma_rank_b_scaled if abs(x - src_wostma_rank_b_mean) > 2.0 * src_wostma_rank_b_std)
        return {
            "entity": "RankBooster",
            "metric": "bm25_score",
            "count": src_wostma_rank_b_n,
            "mean": round(src_wostma_rank_b_mean, 4),
            "std_dev": round(src_wostma_rank_b_std, 4),
            "outliers": src_wostma_rank_b_outliers,
        }

    def filter_rank_booster_above_wostma(self, min_bm25_score: float = 34.0) -> List[SearchWorkflowStateMachineRankBoosterRecord]:
        """Return RankBooster records in workflow_state_machine where bm25_score_wostma >= threshold."""
        return [r for r in self._src_wostma_rank_b_registry.values() if r.bm25_score_wostma >= min_bm25_score]

    def export_rank_booster_snapshot_wostma(self) -> str:
        """Serialize RankBooster workflow_state_machine registry state as JSON snapshot."""
        src_wostma_rank_b_rows = [
            {
                "id": r.rank_booster_id,
                "stage": r.search_wostma_stage,
                "bm25_score": r.bm25_score_wostma,
                "score": r.compute_rank_booster_score_wostma(),
            }
            for r in self._src_wostma_rank_b_registry.values()
        ]
        return json.dumps({"domain": "search", "module": "workflow_state_machine", "entity": "RankBooster", "rows": src_wostma_rank_b_rows}, indent=2)

@dataclass
class SearchWorkflowStateMachineQueryAstRecord:
    """Finite State Machine Engine record for QueryAst in Search (SRC)."""
    query_ast_id: str
    search_wostma_stage: str = "INDEXED"
    edit_dist_wostma: float = 7.6
    src_wostma_query__tags: List[str] = field(default_factory=lambda: ["SRC", "wostma", "query_ast"])
    src_wostma_query__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_query_ast_score_wostma(self, weight: float = 1.0) -> float:
        """Evaluate wostma weighted edit_dist score for QueryAst."""
        src_wostma_query__raw = (self.edit_dist_wostma * weight) + 1.6
        src_wostma_query__clamped = max(6.0, min(170.0, src_wostma_query__raw))
        return round(src_wostma_query__clamped, 4)

    def validate_query_ast_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify QueryAst workflow_state_machine invariants and edit_dist bounds [6.0, 170.0]."""
        src_wostma_query__issues: List[str] = []
        if not self.query_ast_id:
            src_wostma_query__issues.append("SRC-wostma-06: missing query_ast_id")
        if self.edit_dist_wostma < 6.0 or self.edit_dist_wostma > 170.0:
            src_wostma_query__issues.append(f"SRC-wostma-06: edit_dist={self.edit_dist_wostma} outside [6.0, 170.0]")
        if self.search_wostma_stage not in SRC_WORKFLOW_STATE_MACHINE_STATES:
            src_wostma_query__issues.append(f"SRC-wostma-06: invalid stage {self.search_wostma_stage}")
        return len(src_wostma_query__issues) == 0, src_wostma_query__issues


class SearchWorkflowStateMachineQueryAstProcessor:
    """Finite State Machine Engine processor for QueryAst within Search (SRC)."""

    SRC_QUERY_AST_LIMIT = 170
    SRC_QUERY_AST_FACTOR = 1.0

    def __init__(self):
        self._src_wostma_query__registry: Dict[str, SearchWorkflowStateMachineQueryAstRecord] = {}
        self._src_wostma_query__audit: List[str] = []

    def upsert_query_ast_wostma(self, rec_id: str, value: float, stage: str = "INDEXED") -> SearchWorkflowStateMachineQueryAstRecord:
        """Create or update QueryAst record with edit_dist in workflow_state_machine."""
        src_wostma_query__rec = SearchWorkflowStateMachineQueryAstRecord(
            query_ast_id=rec_id,
            search_wostma_stage=stage,
            edit_dist_wostma=float(value),
        )
        self._src_wostma_query__registry[rec_id] = src_wostma_query__rec
        self._src_wostma_query__audit.append(f"SRC:wostma:QueryAst:{rec_id}={value:.2f}")
        return src_wostma_query__rec

    def smooth_query_ast_series(self, src_wostma_query__series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over QueryAst edit_dist time series."""
        if not src_wostma_query__series:
            return {"entity": "QueryAst", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        src_wostma_query__ema = src_wostma_query__series[0] * self.SRC_QUERY_AST_FACTOR
        src_wostma_query__prev = src_wostma_query__ema
        for src_wostma_query__pt in src_wostma_query__series[1:]:
            src_wostma_query__prev = src_wostma_query__ema
            src_wostma_query__adj = (src_wostma_query__pt * self.SRC_QUERY_AST_FACTOR) + 1.6
            src_wostma_query__ema = (alpha * src_wostma_query__adj) + ((1.0 - alpha) * src_wostma_query__ema)
        return {
            "entity": "QueryAst",
            "metric": "edit_dist",
            "ema": round(src_wostma_query__ema, 4),
            "slope": round(src_wostma_query__ema - src_wostma_query__prev, 4),
        }

    def filter_query_ast_above_wostma(self, min_edit_dist: float = 23.5) -> List[SearchWorkflowStateMachineQueryAstRecord]:
        """Return QueryAst records in workflow_state_machine where edit_dist_wostma >= threshold."""
        return [r for r in self._src_wostma_query__registry.values() if r.edit_dist_wostma >= min_edit_dist]

    def export_query_ast_snapshot_wostma(self) -> str:
        """Serialize QueryAst workflow_state_machine registry state as JSON snapshot."""
        src_wostma_query__rows = [
            {
                "id": r.query_ast_id,
                "stage": r.search_wostma_stage,
                "edit_dist": r.edit_dist_wostma,
                "score": r.compute_query_ast_score_wostma(),
            }
            for r in self._src_wostma_query__registry.values()
        ]
        return json.dumps({"domain": "search", "module": "workflow_state_machine", "entity": "QueryAst", "rows": src_wostma_query__rows}, indent=2)
