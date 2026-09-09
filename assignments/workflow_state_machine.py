"""Enterprise LMS Assignments: Finite State Machine Engine.

Domain Code: ASG | Module: assignments.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
ASG_WORKFLOW_STATE_MACHINE_SEED = 219
ASG_WORKFLOW_STATE_MACHINE_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_WORKFLOW_STATE_MACHINE_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsWorkflowStateMachineDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.44
    peer_variance: float = 1.45
    completion_ratio: float = 49.0
    rubric_score: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_workflow_state_machine_219"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_asg_map(self) -> Dict[str, Any]:
        """Convert HomeworkTask descriptor to canonical dictionary."""
        return {
            "assignments_uid": self.assignments_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "late_penalty": self.late_penalty,
            "peer_variance": self.peer_variance,
            "completion_ratio": self.completion_ratio,
            "rubric_score": self.rubric_score,
            "signature": self.signature_asg(),
        }

class AssignmentsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Assignments (ASG)."""

    TRANSITIONS_ASG: Dict[str, Set[str]] = {
        "DRAFTED": {"PUBLISHED", "LOCKED"},
        "PUBLISHED": {"REVIEWED", "LOCKED"},
        "REVIEWED": {"LOCKED", "PUBLISHED"},
        "LOCKED": set(),
    }

    def __init__(self):
        self._assignments_states: Dict[str, str] = {}
        self._assignments_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_homework_task_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_rubric_mapping(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for RubricMapping to target_state."""
        current = self._assignments_states.get(entity_id, "DRAFTED")
        allowed = self.TRANSITIONS_ASG.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed assignments transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked assignments transition {current} -> {target_state}"
        self._assignments_states[entity_id] = target_state
        self._assignments_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class AssignmentsWorkflowStateMachineHomeworkTaskRecord:
    """Finite State Machine Engine record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_wostma_stage: str = "DRAFTED"
    late_penalty_wostma: float = 24.6
    asg_wostma_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "wostma", "homework_task"])
    asg_wostma_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_wostma(self, weight: float = 1.49) -> float:
        """Evaluate wostma weighted late_penalty score for HomeworkTask."""
        asg_wostma_homewo_raw = (self.late_penalty_wostma * weight) + 4.6
        asg_wostma_homewo_clamped = max(20.0, min(119.0, asg_wostma_homewo_raw))
        return round(asg_wostma_homewo_clamped, 4)

    def validate_homework_task_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask workflow_state_machine invariants and late_penalty bounds [20.0, 119.0]."""
        asg_wostma_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_wostma_homewo_issues.append("ASG-wostma-01: missing homework_task_id")
        if self.late_penalty_wostma < 20.0 or self.late_penalty_wostma > 119.0:
            asg_wostma_homewo_issues.append(f"ASG-wostma-01: late_penalty={self.late_penalty_wostma} outside [20.0, 119.0]")
        if self.assignments_wostma_stage not in ASG_WORKFLOW_STATE_MACHINE_STATES:
            asg_wostma_homewo_issues.append(f"ASG-wostma-01: invalid stage {self.assignments_wostma_stage}")
        return len(asg_wostma_homewo_issues) == 0, asg_wostma_homewo_issues


class AssignmentsWorkflowStateMachineHomeworkTaskProcessor:
    """Finite State Machine Engine processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 119
    ASG_HOMEWORK_TASK_FACTOR = 1.49

    def __init__(self):
        self._asg_wostma_homewo_registry: Dict[str, AssignmentsWorkflowStateMachineHomeworkTaskRecord] = {}
        self._asg_wostma_homewo_audit: List[str] = []

    def upsert_homework_task_wostma(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsWorkflowStateMachineHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in workflow_state_machine."""
        asg_wostma_homewo_rec = AssignmentsWorkflowStateMachineHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_wostma_stage=stage,
            late_penalty_wostma=float(value),
        )
        self._asg_wostma_homewo_registry[rec_id] = asg_wostma_homewo_rec
        self._asg_wostma_homewo_audit.append(f"ASG:wostma:HomeworkTask:{rec_id}={value:.2f}")
        return asg_wostma_homewo_rec

    def smooth_homework_task_series(self, asg_wostma_homewo_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over HomeworkTask late_penalty time series."""
        if not asg_wostma_homewo_series:
            return {"entity": "HomeworkTask", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        asg_wostma_homewo_ema = asg_wostma_homewo_series[0] * self.ASG_HOMEWORK_TASK_FACTOR
        asg_wostma_homewo_prev = asg_wostma_homewo_ema
        for asg_wostma_homewo_pt in asg_wostma_homewo_series[1:]:
            asg_wostma_homewo_prev = asg_wostma_homewo_ema
            asg_wostma_homewo_adj = (asg_wostma_homewo_pt * self.ASG_HOMEWORK_TASK_FACTOR) + 4.6
            asg_wostma_homewo_ema = (alpha * asg_wostma_homewo_adj) + ((1.0 - alpha) * asg_wostma_homewo_ema)
        return {
            "entity": "HomeworkTask",
            "metric": "late_penalty",
            "ema": round(asg_wostma_homewo_ema, 4),
            "slope": round(asg_wostma_homewo_ema - asg_wostma_homewo_prev, 4),
        }

    def filter_homework_task_above_wostma(self, min_late_penalty: float = 20.0) -> List[AssignmentsWorkflowStateMachineHomeworkTaskRecord]:
        """Return HomeworkTask records in workflow_state_machine where late_penalty_wostma >= threshold."""
        return [r for r in self._asg_wostma_homewo_registry.values() if r.late_penalty_wostma >= min_late_penalty]

    def export_homework_task_snapshot_wostma(self) -> str:
        """Serialize HomeworkTask workflow_state_machine registry state as JSON snapshot."""
        asg_wostma_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_wostma_stage,
                "late_penalty": r.late_penalty_wostma,
                "score": r.compute_homework_task_score_wostma(),
            }
            for r in self._asg_wostma_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "workflow_state_machine", "entity": "HomeworkTask", "rows": asg_wostma_homewo_rows}, indent=2)

@dataclass
class AssignmentsWorkflowStateMachineRubricMappingRecord:
    """Finite State Machine Engine record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_wostma_stage: str = "PUBLISHED"
    peer_variance_wostma: float = 9.0
    asg_wostma_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "wostma", "rubric_mapping"])
    asg_wostma_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_wostma(self, weight: float = 1.66) -> float:
        """Evaluate wostma weighted peer_variance score for RubricMapping."""
        asg_wostma_rubric_raw = (self.peer_variance_wostma * weight) + 3.0
        asg_wostma_rubric_clamped = max(6.0, min(148.0, asg_wostma_rubric_raw))
        return round(asg_wostma_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping workflow_state_machine invariants and peer_variance bounds [6.0, 148.0]."""
        asg_wostma_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_wostma_rubric_issues.append("ASG-wostma-02: missing rubric_mapping_id")
        if self.peer_variance_wostma < 6.0 or self.peer_variance_wostma > 148.0:
            asg_wostma_rubric_issues.append(f"ASG-wostma-02: peer_variance={self.peer_variance_wostma} outside [6.0, 148.0]")
        if self.assignments_wostma_stage not in ASG_WORKFLOW_STATE_MACHINE_STATES:
            asg_wostma_rubric_issues.append(f"ASG-wostma-02: invalid stage {self.assignments_wostma_stage}")
        return len(asg_wostma_rubric_issues) == 0, asg_wostma_rubric_issues


class AssignmentsWorkflowStateMachineRubricMappingProcessor:
    """Finite State Machine Engine processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 148
    ASG_RUBRIC_MAPPING_FACTOR = 1.66

    def __init__(self):
        self._asg_wostma_rubric_registry: Dict[str, AssignmentsWorkflowStateMachineRubricMappingRecord] = {}
        self._asg_wostma_rubric_audit: List[str] = []

    def upsert_rubric_mapping_wostma(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsWorkflowStateMachineRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in workflow_state_machine."""
        asg_wostma_rubric_rec = AssignmentsWorkflowStateMachineRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_wostma_stage=stage,
            peer_variance_wostma=float(value),
        )
        self._asg_wostma_rubric_registry[rec_id] = asg_wostma_rubric_rec
        self._asg_wostma_rubric_audit.append(f"ASG:wostma:RubricMapping:{rec_id}={value:.2f}")
        return asg_wostma_rubric_rec

    def quantiles_rubric_mapping_band(self, asg_wostma_rubric_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RubricMapping peer_variance."""
        if not asg_wostma_rubric_values:
            return {"entity": "RubricMapping", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_wostma_rubric_sorted = sorted(round(v * self.ASG_RUBRIC_MAPPING_FACTOR + 3.0, 4) for v in asg_wostma_rubric_values)
        asg_wostma_rubric_k = len(asg_wostma_rubric_sorted) - 1
        asg_wostma_rubric_p25 = asg_wostma_rubric_sorted[int(0.25 * asg_wostma_rubric_k)]
        asg_wostma_rubric_p50 = asg_wostma_rubric_sorted[int(0.50 * asg_wostma_rubric_k)]
        asg_wostma_rubric_p90 = asg_wostma_rubric_sorted[int(0.90 * asg_wostma_rubric_k)]
        return {
            "entity": "RubricMapping",
            "metric": "peer_variance",
            "p25": asg_wostma_rubric_p25,
            "p50": asg_wostma_rubric_p50,
            "p90": asg_wostma_rubric_p90,
        }

    def filter_rubric_mapping_above_wostma(self, min_peer_variance: float = 9.5) -> List[AssignmentsWorkflowStateMachineRubricMappingRecord]:
        """Return RubricMapping records in workflow_state_machine where peer_variance_wostma >= threshold."""
        return [r for r in self._asg_wostma_rubric_registry.values() if r.peer_variance_wostma >= min_peer_variance]

    def export_rubric_mapping_snapshot_wostma(self) -> str:
        """Serialize RubricMapping workflow_state_machine registry state as JSON snapshot."""
        asg_wostma_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_wostma_stage,
                "peer_variance": r.peer_variance_wostma,
                "score": r.compute_rubric_mapping_score_wostma(),
            }
            for r in self._asg_wostma_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "workflow_state_machine", "entity": "RubricMapping", "rows": asg_wostma_rubric_rows}, indent=2)

@dataclass
class AssignmentsWorkflowStateMachinePeerReviewSlotRecord:
    """Finite State Machine Engine record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_wostma_stage: str = "REVIEWED"
    completion_ratio_wostma: float = 18.4
    asg_wostma_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "wostma", "peer_review_slot"])
    asg_wostma_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_wostma(self, weight: float = 1.83) -> float:
        """Evaluate wostma weighted completion_ratio score for PeerReviewSlot."""
        asg_wostma_peer_r_raw = (self.completion_ratio_wostma * weight) + 1.4
        asg_wostma_peer_r_clamped = max(17.0, min(177.0, asg_wostma_peer_r_raw))
        return round(asg_wostma_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot workflow_state_machine invariants and completion_ratio bounds [17.0, 177.0]."""
        asg_wostma_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_wostma_peer_r_issues.append("ASG-wostma-03: missing peer_review_slot_id")
        if self.completion_ratio_wostma < 17.0 or self.completion_ratio_wostma > 177.0:
            asg_wostma_peer_r_issues.append(f"ASG-wostma-03: completion_ratio={self.completion_ratio_wostma} outside [17.0, 177.0]")
        if self.assignments_wostma_stage not in ASG_WORKFLOW_STATE_MACHINE_STATES:
            asg_wostma_peer_r_issues.append(f"ASG-wostma-03: invalid stage {self.assignments_wostma_stage}")
        return len(asg_wostma_peer_r_issues) == 0, asg_wostma_peer_r_issues


class AssignmentsWorkflowStateMachinePeerReviewSlotProcessor:
    """Finite State Machine Engine processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 177
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.83

    def __init__(self):
        self._asg_wostma_peer_r_registry: Dict[str, AssignmentsWorkflowStateMachinePeerReviewSlotRecord] = {}
        self._asg_wostma_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_wostma(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsWorkflowStateMachinePeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in workflow_state_machine."""
        asg_wostma_peer_r_rec = AssignmentsWorkflowStateMachinePeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_wostma_stage=stage,
            completion_ratio_wostma=float(value),
        )
        self._asg_wostma_peer_r_registry[rec_id] = asg_wostma_peer_r_rec
        self._asg_wostma_peer_r_audit.append(f"ASG:wostma:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_wostma_peer_r_rec

    def audit_peer_review_slot_drift(self, asg_wostma_peer_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PeerReviewSlot threshold drift and integrity digest."""
        asg_wostma_peer_r_breaches = [x for x in asg_wostma_peer_r_obs if x < 17.0 or x > 177.0]
        asg_wostma_peer_r_digest_src = f"ASG:wostma:PeerReviewSlot:{len(asg_wostma_peer_r_obs)}:{len(asg_wostma_peer_r_breaches)}"
        asg_wostma_peer_r_digest = hashlib.sha256(asg_wostma_peer_r_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_wostma_peer_r_ratio = round(len(asg_wostma_peer_r_breaches) / float(len(asg_wostma_peer_r_obs)), 4) if asg_wostma_peer_r_obs else 0.0
        return {
            "entity": "PeerReviewSlot",
            "total": len(asg_wostma_peer_r_obs),
            "breaches": len(asg_wostma_peer_r_breaches),
            "breach_ratio": asg_wostma_peer_r_ratio,
            "digest": asg_wostma_peer_r_digest,
        }

    def filter_peer_review_slot_above_wostma(self, min_completion_ratio: float = 24.0) -> List[AssignmentsWorkflowStateMachinePeerReviewSlotRecord]:
        """Return PeerReviewSlot records in workflow_state_machine where completion_ratio_wostma >= threshold."""
        return [r for r in self._asg_wostma_peer_r_registry.values() if r.completion_ratio_wostma >= min_completion_ratio]

    def export_peer_review_slot_snapshot_wostma(self) -> str:
        """Serialize PeerReviewSlot workflow_state_machine registry state as JSON snapshot."""
        asg_wostma_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_wostma_stage,
                "completion_ratio": r.completion_ratio_wostma,
                "score": r.compute_peer_review_slot_score_wostma(),
            }
            for r in self._asg_wostma_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "workflow_state_machine", "entity": "PeerReviewSlot", "rows": asg_wostma_peer_r_rows}, indent=2)

@dataclass
class AssignmentsWorkflowStateMachinePenaltyWindowRecord:
    """Finite State Machine Engine record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_wostma_stage: str = "LOCKED"
    rubric_score_wostma: float = 7.5
    asg_wostma_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "wostma", "penalty_window"])
    asg_wostma_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_wostma(self, weight: float = 1.15) -> float:
        """Evaluate wostma weighted rubric_score score for PenaltyWindow."""
        asg_wostma_penalt_raw = (self.rubric_score_wostma * weight) + 4.5
        asg_wostma_penalt_clamped = max(3.0, min(56.0, asg_wostma_penalt_raw))
        return round(asg_wostma_penalt_clamped, 4)

    def validate_penalty_window_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow workflow_state_machine invariants and rubric_score bounds [3.0, 56.0]."""
        asg_wostma_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_wostma_penalt_issues.append("ASG-wostma-04: missing penalty_window_id")
        if self.rubric_score_wostma < 3.0 or self.rubric_score_wostma > 56.0:
            asg_wostma_penalt_issues.append(f"ASG-wostma-04: rubric_score={self.rubric_score_wostma} outside [3.0, 56.0]")
        if self.assignments_wostma_stage not in ASG_WORKFLOW_STATE_MACHINE_STATES:
            asg_wostma_penalt_issues.append(f"ASG-wostma-04: invalid stage {self.assignments_wostma_stage}")
        return len(asg_wostma_penalt_issues) == 0, asg_wostma_penalt_issues


class AssignmentsWorkflowStateMachinePenaltyWindowProcessor:
    """Finite State Machine Engine processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 56
    ASG_PENALTY_WINDOW_FACTOR = 1.15

    def __init__(self):
        self._asg_wostma_penalt_registry: Dict[str, AssignmentsWorkflowStateMachinePenaltyWindowRecord] = {}
        self._asg_wostma_penalt_audit: List[str] = []

    def upsert_penalty_window_wostma(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsWorkflowStateMachinePenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in workflow_state_machine."""
        asg_wostma_penalt_rec = AssignmentsWorkflowStateMachinePenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_wostma_stage=stage,
            rubric_score_wostma=float(value),
        )
        self._asg_wostma_penalt_registry[rec_id] = asg_wostma_penalt_rec
        self._asg_wostma_penalt_audit.append(f"ASG:wostma:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_wostma_penalt_rec

    def entropy_penalty_window_buckets(self, asg_wostma_penalt_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PenaltyWindow."""
        if not asg_wostma_penalt_points:
            return {"entity": "PenaltyWindow", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        asg_wostma_penalt_lo, asg_wostma_penalt_hi = min(asg_wostma_penalt_points), max(asg_wostma_penalt_points)
        asg_wostma_penalt_span = (asg_wostma_penalt_hi - asg_wostma_penalt_lo) or 1.0
        asg_wostma_penalt_hist = [0] * bins
        for asg_wostma_penalt_p in asg_wostma_penalt_points:
            asg_wostma_penalt_bi = min(bins - 1, int(((asg_wostma_penalt_p - asg_wostma_penalt_lo) / asg_wostma_penalt_span) * bins))
            asg_wostma_penalt_hist[asg_wostma_penalt_bi] += 1
        asg_wostma_penalt_tot = float(len(asg_wostma_penalt_points))
        asg_wostma_penalt_ent = -sum((c / asg_wostma_penalt_tot) * math.log2(c / asg_wostma_penalt_tot) for c in asg_wostma_penalt_hist if c > 0)
        return {
            "entity": "PenaltyWindow",
            "bins": asg_wostma_penalt_hist,
            "entropy": round(asg_wostma_penalt_ent, 4),
        }

    def filter_penalty_window_above_wostma(self, min_rubric_score: float = 13.5) -> List[AssignmentsWorkflowStateMachinePenaltyWindowRecord]:
        """Return PenaltyWindow records in workflow_state_machine where rubric_score_wostma >= threshold."""
        return [r for r in self._asg_wostma_penalt_registry.values() if r.rubric_score_wostma >= min_rubric_score]

    def export_penalty_window_snapshot_wostma(self) -> str:
        """Serialize PenaltyWindow workflow_state_machine registry state as JSON snapshot."""
        asg_wostma_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_wostma_stage,
                "rubric_score": r.rubric_score_wostma,
                "score": r.compute_penalty_window_score_wostma(),
            }
            for r in self._asg_wostma_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "workflow_state_machine", "entity": "PenaltyWindow", "rows": asg_wostma_penalt_rows}, indent=2)

@dataclass
class AssignmentsWorkflowStateMachineSubmissionQuotaRecord:
    """Finite State Machine Engine record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_wostma_stage: str = "DRAFTED"
    late_penalty_wostma: float = 16.9
    asg_wostma_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "wostma", "submission_quota"])
    asg_wostma_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_wostma(self, weight: float = 1.32) -> float:
        """Evaluate wostma weighted late_penalty score for SubmissionQuota."""
        asg_wostma_submis_raw = (self.late_penalty_wostma * weight) + 2.9
        asg_wostma_submis_clamped = max(14.0, min(85.0, asg_wostma_submis_raw))
        return round(asg_wostma_submis_clamped, 4)

    def validate_submission_quota_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota workflow_state_machine invariants and late_penalty bounds [14.0, 85.0]."""
        asg_wostma_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_wostma_submis_issues.append("ASG-wostma-05: missing submission_quota_id")
        if self.late_penalty_wostma < 14.0 or self.late_penalty_wostma > 85.0:
            asg_wostma_submis_issues.append(f"ASG-wostma-05: late_penalty={self.late_penalty_wostma} outside [14.0, 85.0]")
        if self.assignments_wostma_stage not in ASG_WORKFLOW_STATE_MACHINE_STATES:
            asg_wostma_submis_issues.append(f"ASG-wostma-05: invalid stage {self.assignments_wostma_stage}")
        return len(asg_wostma_submis_issues) == 0, asg_wostma_submis_issues


class AssignmentsWorkflowStateMachineSubmissionQuotaProcessor:
    """Finite State Machine Engine processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 85
    ASG_SUBMISSION_QUOTA_FACTOR = 1.32

    def __init__(self):
        self._asg_wostma_submis_registry: Dict[str, AssignmentsWorkflowStateMachineSubmissionQuotaRecord] = {}
        self._asg_wostma_submis_audit: List[str] = []

    def upsert_submission_quota_wostma(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsWorkflowStateMachineSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in workflow_state_machine."""
        asg_wostma_submis_rec = AssignmentsWorkflowStateMachineSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_wostma_stage=stage,
            late_penalty_wostma=float(value),
        )
        self._asg_wostma_submis_registry[rec_id] = asg_wostma_submis_rec
        self._asg_wostma_submis_audit.append(f"ASG:wostma:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_wostma_submis_rec

    def evaluate_submission_quota_cohort(self, asg_wostma_submis_samples: List[float]) -> Dict[str, Any]:
        """Compute SubmissionQuota cohort dispersion and z-score outlier count."""
        if not asg_wostma_submis_samples:
            return {"entity": "SubmissionQuota", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        asg_wostma_submis_scaled = [round((v * self.ASG_SUBMISSION_QUOTA_FACTOR) + 2.9, 4) for v in asg_wostma_submis_samples]
        asg_wostma_submis_n = len(asg_wostma_submis_scaled)
        asg_wostma_submis_mean = sum(asg_wostma_submis_scaled) / float(asg_wostma_submis_n)
        asg_wostma_submis_var = sum((x - asg_wostma_submis_mean) ** 2 for x in asg_wostma_submis_scaled) / float(asg_wostma_submis_n)
        asg_wostma_submis_std = math.sqrt(asg_wostma_submis_var) or 1e-6
        asg_wostma_submis_outliers = sum(1 for x in asg_wostma_submis_scaled if abs(x - asg_wostma_submis_mean) > 2.0 * asg_wostma_submis_std)
        return {
            "entity": "SubmissionQuota",
            "metric": "late_penalty",
            "count": asg_wostma_submis_n,
            "mean": round(asg_wostma_submis_mean, 4),
            "std_dev": round(asg_wostma_submis_std, 4),
            "outliers": asg_wostma_submis_outliers,
        }

    def filter_submission_quota_above_wostma(self, min_late_penalty: float = 28.0) -> List[AssignmentsWorkflowStateMachineSubmissionQuotaRecord]:
        """Return SubmissionQuota records in workflow_state_machine where late_penalty_wostma >= threshold."""
        return [r for r in self._asg_wostma_submis_registry.values() if r.late_penalty_wostma >= min_late_penalty]

    def export_submission_quota_snapshot_wostma(self) -> str:
        """Serialize SubmissionQuota workflow_state_machine registry state as JSON snapshot."""
        asg_wostma_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_wostma_stage,
                "late_penalty": r.late_penalty_wostma,
                "score": r.compute_submission_quota_score_wostma(),
            }
            for r in self._asg_wostma_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "workflow_state_machine", "entity": "SubmissionQuota", "rows": asg_wostma_submis_rows}, indent=2)

@dataclass
class AssignmentsWorkflowStateMachineFeedbackNoteRecord:
    """Finite State Machine Engine record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_wostma_stage: str = "PUBLISHED"
    peer_variance_wostma: float = 26.3
    asg_wostma_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "wostma", "feedback_note"])
    asg_wostma_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_wostma(self, weight: float = 1.49) -> float:
        """Evaluate wostma weighted peer_variance score for FeedbackNote."""
        asg_wostma_feedba_raw = (self.peer_variance_wostma * weight) + 1.3
        asg_wostma_feedba_clamped = max(25.0, min(114.0, asg_wostma_feedba_raw))
        return round(asg_wostma_feedba_clamped, 4)

    def validate_feedback_note_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote workflow_state_machine invariants and peer_variance bounds [25.0, 114.0]."""
        asg_wostma_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_wostma_feedba_issues.append("ASG-wostma-06: missing feedback_note_id")
        if self.peer_variance_wostma < 25.0 or self.peer_variance_wostma > 114.0:
            asg_wostma_feedba_issues.append(f"ASG-wostma-06: peer_variance={self.peer_variance_wostma} outside [25.0, 114.0]")
        if self.assignments_wostma_stage not in ASG_WORKFLOW_STATE_MACHINE_STATES:
            asg_wostma_feedba_issues.append(f"ASG-wostma-06: invalid stage {self.assignments_wostma_stage}")
        return len(asg_wostma_feedba_issues) == 0, asg_wostma_feedba_issues


class AssignmentsWorkflowStateMachineFeedbackNoteProcessor:
    """Finite State Machine Engine processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 114
    ASG_FEEDBACK_NOTE_FACTOR = 1.49

    def __init__(self):
        self._asg_wostma_feedba_registry: Dict[str, AssignmentsWorkflowStateMachineFeedbackNoteRecord] = {}
        self._asg_wostma_feedba_audit: List[str] = []

    def upsert_feedback_note_wostma(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsWorkflowStateMachineFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in workflow_state_machine."""
        asg_wostma_feedba_rec = AssignmentsWorkflowStateMachineFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_wostma_stage=stage,
            peer_variance_wostma=float(value),
        )
        self._asg_wostma_feedba_registry[rec_id] = asg_wostma_feedba_rec
        self._asg_wostma_feedba_audit.append(f"ASG:wostma:FeedbackNote:{rec_id}={value:.2f}")
        return asg_wostma_feedba_rec

    def smooth_feedback_note_series(self, asg_wostma_feedba_series: List[float], alpha: float = 0.59) -> Dict[str, Any]:
        """Apply exponential smoothing over FeedbackNote peer_variance time series."""
        if not asg_wostma_feedba_series:
            return {"entity": "FeedbackNote", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        asg_wostma_feedba_ema = asg_wostma_feedba_series[0] * self.ASG_FEEDBACK_NOTE_FACTOR
        asg_wostma_feedba_prev = asg_wostma_feedba_ema
        for asg_wostma_feedba_pt in asg_wostma_feedba_series[1:]:
            asg_wostma_feedba_prev = asg_wostma_feedba_ema
            asg_wostma_feedba_adj = (asg_wostma_feedba_pt * self.ASG_FEEDBACK_NOTE_FACTOR) + 1.3
            asg_wostma_feedba_ema = (alpha * asg_wostma_feedba_adj) + ((1.0 - alpha) * asg_wostma_feedba_ema)
        return {
            "entity": "FeedbackNote",
            "metric": "peer_variance",
            "ema": round(asg_wostma_feedba_ema, 4),
            "slope": round(asg_wostma_feedba_ema - asg_wostma_feedba_prev, 4),
        }

    def filter_feedback_note_above_wostma(self, min_peer_variance: float = 42.5) -> List[AssignmentsWorkflowStateMachineFeedbackNoteRecord]:
        """Return FeedbackNote records in workflow_state_machine where peer_variance_wostma >= threshold."""
        return [r for r in self._asg_wostma_feedba_registry.values() if r.peer_variance_wostma >= min_peer_variance]

    def export_feedback_note_snapshot_wostma(self) -> str:
        """Serialize FeedbackNote workflow_state_machine registry state as JSON snapshot."""
        asg_wostma_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_wostma_stage,
                "peer_variance": r.peer_variance_wostma,
                "score": r.compute_feedback_note_score_wostma(),
            }
            for r in self._asg_wostma_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "workflow_state_machine", "entity": "FeedbackNote", "rows": asg_wostma_feedba_rows}, indent=2)
