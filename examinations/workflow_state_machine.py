"""Enterprise LMS Examinations: Finite State Machine Engine.

Domain Code: EXM | Module: examinations.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_WORKFLOW_STATE_MACHINE_VERSION = "2.6.5"
EXM_WORKFLOW_STATE_MACHINE_SEED = 305
EXM_WORKFLOW_STATE_MACHINE_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_WORKFLOW_STATE_MACHINE_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsWorkflowStateMachineDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.3
    duration_min: float = 1.25
    variant_skew: float = 45.0
    violation_idx: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_workflow_state_machine_305"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_exm_map(self) -> Dict[str, Any]:
        """Convert ExamBlueprint descriptor to canonical dictionary."""
        return {
            "examinations_uid": self.examinations_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "seat_distance": self.seat_distance,
            "duration_min": self.duration_min,
            "variant_skew": self.variant_skew,
            "violation_idx": self.violation_idx,
            "signature": self.signature_exm(),
        }

class ExaminationsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Examinations (EXM)."""

    TRANSITIONS_EXM: Dict[str, Set[str]] = {
        "SCHEDULED": {"SEATED", "SUBMITTED"},
        "SEATED": {"IN_PROGRESS", "SUBMITTED"},
        "IN_PROGRESS": {"SUBMITTED", "SEATED"},
        "SUBMITTED": set(),
    }

    def __init__(self):
        self._examinations_states: Dict[str, str] = {}
        self._examinations_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_exam_blueprint_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_seating_grid(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for SeatingGrid to target_state."""
        current = self._examinations_states.get(entity_id, "SCHEDULED")
        allowed = self.TRANSITIONS_EXM.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed examinations transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked examinations transition {current} -> {target_state}"
        self._examinations_states[entity_id] = target_state
        self._examinations_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class ExaminationsWorkflowStateMachineExamBlueprintRecord:
    """Finite State Machine Engine record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_wostma_stage: str = "SCHEDULED"
    seat_distance_wostma: float = 8.2
    exm_wostma_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "wostma", "exam_blueprint"])
    exm_wostma_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_wostma(self, weight: float = 1.5) -> float:
        """Evaluate wostma weighted seat_distance score for ExamBlueprint."""
        exm_wostma_exam_b_raw = (self.seat_distance_wostma * weight) + 2.2
        exm_wostma_exam_b_clamped = max(6.0, min(55.0, exm_wostma_exam_b_raw))
        return round(exm_wostma_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint workflow_state_machine invariants and seat_distance bounds [6.0, 55.0]."""
        exm_wostma_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_wostma_exam_b_issues.append("EXM-wostma-01: missing exam_blueprint_id")
        if self.seat_distance_wostma < 6.0 or self.seat_distance_wostma > 55.0:
            exm_wostma_exam_b_issues.append(f"EXM-wostma-01: seat_distance={self.seat_distance_wostma} outside [6.0, 55.0]")
        if self.examinations_wostma_stage not in EXM_WORKFLOW_STATE_MACHINE_STATES:
            exm_wostma_exam_b_issues.append(f"EXM-wostma-01: invalid stage {self.examinations_wostma_stage}")
        return len(exm_wostma_exam_b_issues) == 0, exm_wostma_exam_b_issues


class ExaminationsWorkflowStateMachineExamBlueprintProcessor:
    """Finite State Machine Engine processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 55
    EXM_EXAM_BLUEPRINT_FACTOR = 1.5

    def __init__(self):
        self._exm_wostma_exam_b_registry: Dict[str, ExaminationsWorkflowStateMachineExamBlueprintRecord] = {}
        self._exm_wostma_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_wostma(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsWorkflowStateMachineExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in workflow_state_machine."""
        exm_wostma_exam_b_rec = ExaminationsWorkflowStateMachineExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_wostma_stage=stage,
            seat_distance_wostma=float(value),
        )
        self._exm_wostma_exam_b_registry[rec_id] = exm_wostma_exam_b_rec
        self._exm_wostma_exam_b_audit.append(f"EXM:wostma:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_wostma_exam_b_rec

    def smooth_exam_blueprint_series(self, exm_wostma_exam_b_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over ExamBlueprint seat_distance time series."""
        if not exm_wostma_exam_b_series:
            return {"entity": "ExamBlueprint", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        exm_wostma_exam_b_ema = exm_wostma_exam_b_series[0] * self.EXM_EXAM_BLUEPRINT_FACTOR
        exm_wostma_exam_b_prev = exm_wostma_exam_b_ema
        for exm_wostma_exam_b_pt in exm_wostma_exam_b_series[1:]:
            exm_wostma_exam_b_prev = exm_wostma_exam_b_ema
            exm_wostma_exam_b_adj = (exm_wostma_exam_b_pt * self.EXM_EXAM_BLUEPRINT_FACTOR) + 2.2
            exm_wostma_exam_b_ema = (alpha * exm_wostma_exam_b_adj) + ((1.0 - alpha) * exm_wostma_exam_b_ema)
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "ema": round(exm_wostma_exam_b_ema, 4),
            "slope": round(exm_wostma_exam_b_ema - exm_wostma_exam_b_prev, 4),
        }

    def filter_exam_blueprint_above_wostma(self, min_seat_distance: float = 6.0) -> List[ExaminationsWorkflowStateMachineExamBlueprintRecord]:
        """Return ExamBlueprint records in workflow_state_machine where seat_distance_wostma >= threshold."""
        return [r for r in self._exm_wostma_exam_b_registry.values() if r.seat_distance_wostma >= min_seat_distance]

    def export_exam_blueprint_snapshot_wostma(self) -> str:
        """Serialize ExamBlueprint workflow_state_machine registry state as JSON snapshot."""
        exm_wostma_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_wostma_stage,
                "seat_distance": r.seat_distance_wostma,
                "score": r.compute_exam_blueprint_score_wostma(),
            }
            for r in self._exm_wostma_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "workflow_state_machine", "entity": "ExamBlueprint", "rows": exm_wostma_exam_b_rows}, indent=2)

@dataclass
class ExaminationsWorkflowStateMachineSeatingGridRecord:
    """Finite State Machine Engine record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_wostma_stage: str = "SEATED"
    duration_min_wostma: float = 21.5
    exm_wostma_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "wostma", "seating_grid"])
    exm_wostma_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_wostma(self, weight: float = 1.67) -> float:
        """Evaluate wostma weighted duration_min score for SeatingGrid."""
        exm_wostma_seatin_raw = (self.duration_min_wostma * weight) + 4.5
        exm_wostma_seatin_clamped = max(17.0, min(84.0, exm_wostma_seatin_raw))
        return round(exm_wostma_seatin_clamped, 4)

    def validate_seating_grid_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid workflow_state_machine invariants and duration_min bounds [17.0, 84.0]."""
        exm_wostma_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_wostma_seatin_issues.append("EXM-wostma-02: missing seating_grid_id")
        if self.duration_min_wostma < 17.0 or self.duration_min_wostma > 84.0:
            exm_wostma_seatin_issues.append(f"EXM-wostma-02: duration_min={self.duration_min_wostma} outside [17.0, 84.0]")
        if self.examinations_wostma_stage not in EXM_WORKFLOW_STATE_MACHINE_STATES:
            exm_wostma_seatin_issues.append(f"EXM-wostma-02: invalid stage {self.examinations_wostma_stage}")
        return len(exm_wostma_seatin_issues) == 0, exm_wostma_seatin_issues


class ExaminationsWorkflowStateMachineSeatingGridProcessor:
    """Finite State Machine Engine processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 84
    EXM_SEATING_GRID_FACTOR = 1.67

    def __init__(self):
        self._exm_wostma_seatin_registry: Dict[str, ExaminationsWorkflowStateMachineSeatingGridRecord] = {}
        self._exm_wostma_seatin_audit: List[str] = []

    def upsert_seating_grid_wostma(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsWorkflowStateMachineSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in workflow_state_machine."""
        exm_wostma_seatin_rec = ExaminationsWorkflowStateMachineSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_wostma_stage=stage,
            duration_min_wostma=float(value),
        )
        self._exm_wostma_seatin_registry[rec_id] = exm_wostma_seatin_rec
        self._exm_wostma_seatin_audit.append(f"EXM:wostma:SeatingGrid:{rec_id}={value:.2f}")
        return exm_wostma_seatin_rec

    def quantiles_seating_grid_band(self, exm_wostma_seatin_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SeatingGrid duration_min."""
        if not exm_wostma_seatin_values:
            return {"entity": "SeatingGrid", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_wostma_seatin_sorted = sorted(round(v * self.EXM_SEATING_GRID_FACTOR + 4.5, 4) for v in exm_wostma_seatin_values)
        exm_wostma_seatin_k = len(exm_wostma_seatin_sorted) - 1
        exm_wostma_seatin_p25 = exm_wostma_seatin_sorted[int(0.25 * exm_wostma_seatin_k)]
        exm_wostma_seatin_p50 = exm_wostma_seatin_sorted[int(0.50 * exm_wostma_seatin_k)]
        exm_wostma_seatin_p90 = exm_wostma_seatin_sorted[int(0.90 * exm_wostma_seatin_k)]
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "p25": exm_wostma_seatin_p25,
            "p50": exm_wostma_seatin_p50,
            "p90": exm_wostma_seatin_p90,
        }

    def filter_seating_grid_above_wostma(self, min_duration_min: float = 20.5) -> List[ExaminationsWorkflowStateMachineSeatingGridRecord]:
        """Return SeatingGrid records in workflow_state_machine where duration_min_wostma >= threshold."""
        return [r for r in self._exm_wostma_seatin_registry.values() if r.duration_min_wostma >= min_duration_min]

    def export_seating_grid_snapshot_wostma(self) -> str:
        """Serialize SeatingGrid workflow_state_machine registry state as JSON snapshot."""
        exm_wostma_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_wostma_stage,
                "duration_min": r.duration_min_wostma,
                "score": r.compute_seating_grid_score_wostma(),
            }
            for r in self._exm_wostma_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "workflow_state_machine", "entity": "SeatingGrid", "rows": exm_wostma_seatin_rows}, indent=2)

@dataclass
class ExaminationsWorkflowStateMachineProctorRosterRecord:
    """Finite State Machine Engine record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_wostma_stage: str = "IN_PROGRESS"
    variant_skew_wostma: float = 5.1
    exm_wostma_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "wostma", "proctor_roster"])
    exm_wostma_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_wostma(self, weight: float = 1.84) -> float:
        """Evaluate wostma weighted variant_skew score for ProctorRoster."""
        exm_wostma_procto_raw = (self.variant_skew_wostma * weight) + 2.1
        exm_wostma_procto_clamped = max(3.0, min(113.0, exm_wostma_procto_raw))
        return round(exm_wostma_procto_clamped, 4)

    def validate_proctor_roster_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster workflow_state_machine invariants and variant_skew bounds [3.0, 113.0]."""
        exm_wostma_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_wostma_procto_issues.append("EXM-wostma-03: missing proctor_roster_id")
        if self.variant_skew_wostma < 3.0 or self.variant_skew_wostma > 113.0:
            exm_wostma_procto_issues.append(f"EXM-wostma-03: variant_skew={self.variant_skew_wostma} outside [3.0, 113.0]")
        if self.examinations_wostma_stage not in EXM_WORKFLOW_STATE_MACHINE_STATES:
            exm_wostma_procto_issues.append(f"EXM-wostma-03: invalid stage {self.examinations_wostma_stage}")
        return len(exm_wostma_procto_issues) == 0, exm_wostma_procto_issues


class ExaminationsWorkflowStateMachineProctorRosterProcessor:
    """Finite State Machine Engine processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 113
    EXM_PROCTOR_ROSTER_FACTOR = 1.84

    def __init__(self):
        self._exm_wostma_procto_registry: Dict[str, ExaminationsWorkflowStateMachineProctorRosterRecord] = {}
        self._exm_wostma_procto_audit: List[str] = []

    def upsert_proctor_roster_wostma(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsWorkflowStateMachineProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in workflow_state_machine."""
        exm_wostma_procto_rec = ExaminationsWorkflowStateMachineProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_wostma_stage=stage,
            variant_skew_wostma=float(value),
        )
        self._exm_wostma_procto_registry[rec_id] = exm_wostma_procto_rec
        self._exm_wostma_procto_audit.append(f"EXM:wostma:ProctorRoster:{rec_id}={value:.2f}")
        return exm_wostma_procto_rec

    def audit_proctor_roster_drift(self, exm_wostma_procto_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ProctorRoster threshold drift and integrity digest."""
        exm_wostma_procto_breaches = [x for x in exm_wostma_procto_obs if x < 3.0 or x > 113.0]
        exm_wostma_procto_digest_src = f"EXM:wostma:ProctorRoster:{len(exm_wostma_procto_obs)}:{len(exm_wostma_procto_breaches)}"
        exm_wostma_procto_digest = hashlib.sha256(exm_wostma_procto_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_wostma_procto_ratio = round(len(exm_wostma_procto_breaches) / float(len(exm_wostma_procto_obs)), 4) if exm_wostma_procto_obs else 0.0
        return {
            "entity": "ProctorRoster",
            "total": len(exm_wostma_procto_obs),
            "breaches": len(exm_wostma_procto_breaches),
            "breach_ratio": exm_wostma_procto_ratio,
            "digest": exm_wostma_procto_digest,
        }

    def filter_proctor_roster_above_wostma(self, min_variant_skew: float = 10.0) -> List[ExaminationsWorkflowStateMachineProctorRosterRecord]:
        """Return ProctorRoster records in workflow_state_machine where variant_skew_wostma >= threshold."""
        return [r for r in self._exm_wostma_procto_registry.values() if r.variant_skew_wostma >= min_variant_skew]

    def export_proctor_roster_snapshot_wostma(self) -> str:
        """Serialize ProctorRoster workflow_state_machine registry state as JSON snapshot."""
        exm_wostma_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_wostma_stage,
                "variant_skew": r.variant_skew_wostma,
                "score": r.compute_proctor_roster_score_wostma(),
            }
            for r in self._exm_wostma_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "workflow_state_machine", "entity": "ProctorRoster", "rows": exm_wostma_procto_rows}, indent=2)

@dataclass
class ExaminationsWorkflowStateMachineTimerLockRecord:
    """Finite State Machine Engine record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_wostma_stage: str = "SUBMITTED"
    violation_idx_wostma: float = 18.4
    exm_wostma_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "wostma", "timer_lock"])
    exm_wostma_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_wostma(self, weight: float = 1.16) -> float:
        """Evaluate wostma weighted violation_idx score for TimerLock."""
        exm_wostma_timer__raw = (self.violation_idx_wostma * weight) + 4.4
        exm_wostma_timer__clamped = max(14.0, min(142.0, exm_wostma_timer__raw))
        return round(exm_wostma_timer__clamped, 4)

    def validate_timer_lock_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock workflow_state_machine invariants and violation_idx bounds [14.0, 142.0]."""
        exm_wostma_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_wostma_timer__issues.append("EXM-wostma-04: missing timer_lock_id")
        if self.violation_idx_wostma < 14.0 or self.violation_idx_wostma > 142.0:
            exm_wostma_timer__issues.append(f"EXM-wostma-04: violation_idx={self.violation_idx_wostma} outside [14.0, 142.0]")
        if self.examinations_wostma_stage not in EXM_WORKFLOW_STATE_MACHINE_STATES:
            exm_wostma_timer__issues.append(f"EXM-wostma-04: invalid stage {self.examinations_wostma_stage}")
        return len(exm_wostma_timer__issues) == 0, exm_wostma_timer__issues


class ExaminationsWorkflowStateMachineTimerLockProcessor:
    """Finite State Machine Engine processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 142
    EXM_TIMER_LOCK_FACTOR = 1.16

    def __init__(self):
        self._exm_wostma_timer__registry: Dict[str, ExaminationsWorkflowStateMachineTimerLockRecord] = {}
        self._exm_wostma_timer__audit: List[str] = []

    def upsert_timer_lock_wostma(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsWorkflowStateMachineTimerLockRecord:
        """Create or update TimerLock record with violation_idx in workflow_state_machine."""
        exm_wostma_timer__rec = ExaminationsWorkflowStateMachineTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_wostma_stage=stage,
            violation_idx_wostma=float(value),
        )
        self._exm_wostma_timer__registry[rec_id] = exm_wostma_timer__rec
        self._exm_wostma_timer__audit.append(f"EXM:wostma:TimerLock:{rec_id}={value:.2f}")
        return exm_wostma_timer__rec

    def entropy_timer_lock_buckets(self, exm_wostma_timer__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TimerLock."""
        if not exm_wostma_timer__points:
            return {"entity": "TimerLock", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        exm_wostma_timer__lo, exm_wostma_timer__hi = min(exm_wostma_timer__points), max(exm_wostma_timer__points)
        exm_wostma_timer__span = (exm_wostma_timer__hi - exm_wostma_timer__lo) or 1.0
        exm_wostma_timer__hist = [0] * bins
        for exm_wostma_timer__p in exm_wostma_timer__points:
            exm_wostma_timer__bi = min(bins - 1, int(((exm_wostma_timer__p - exm_wostma_timer__lo) / exm_wostma_timer__span) * bins))
            exm_wostma_timer__hist[exm_wostma_timer__bi] += 1
        exm_wostma_timer__tot = float(len(exm_wostma_timer__points))
        exm_wostma_timer__ent = -sum((c / exm_wostma_timer__tot) * math.log2(c / exm_wostma_timer__tot) for c in exm_wostma_timer__hist if c > 0)
        return {
            "entity": "TimerLock",
            "bins": exm_wostma_timer__hist,
            "entropy": round(exm_wostma_timer__ent, 4),
        }

    def filter_timer_lock_above_wostma(self, min_violation_idx: float = 24.5) -> List[ExaminationsWorkflowStateMachineTimerLockRecord]:
        """Return TimerLock records in workflow_state_machine where violation_idx_wostma >= threshold."""
        return [r for r in self._exm_wostma_timer__registry.values() if r.violation_idx_wostma >= min_violation_idx]

    def export_timer_lock_snapshot_wostma(self) -> str:
        """Serialize TimerLock workflow_state_machine registry state as JSON snapshot."""
        exm_wostma_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_wostma_stage,
                "violation_idx": r.violation_idx_wostma,
                "score": r.compute_timer_lock_score_wostma(),
            }
            for r in self._exm_wostma_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "workflow_state_machine", "entity": "TimerLock", "rows": exm_wostma_timer__rows}, indent=2)

@dataclass
class ExaminationsWorkflowStateMachineIncidentSlipRecord:
    """Finite State Machine Engine record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_wostma_stage: str = "SCHEDULED"
    seat_distance_wostma: float = 27.0
    exm_wostma_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "wostma", "incident_slip"])
    exm_wostma_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_wostma(self, weight: float = 1.33) -> float:
        """Evaluate wostma weighted seat_distance score for IncidentSlip."""
        exm_wostma_incide_raw = (self.seat_distance_wostma * weight) + 2.0
        exm_wostma_incide_clamped = max(25.0, min(171.0, exm_wostma_incide_raw))
        return round(exm_wostma_incide_clamped, 4)

    def validate_incident_slip_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip workflow_state_machine invariants and seat_distance bounds [25.0, 171.0]."""
        exm_wostma_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_wostma_incide_issues.append("EXM-wostma-05: missing incident_slip_id")
        if self.seat_distance_wostma < 25.0 or self.seat_distance_wostma > 171.0:
            exm_wostma_incide_issues.append(f"EXM-wostma-05: seat_distance={self.seat_distance_wostma} outside [25.0, 171.0]")
        if self.examinations_wostma_stage not in EXM_WORKFLOW_STATE_MACHINE_STATES:
            exm_wostma_incide_issues.append(f"EXM-wostma-05: invalid stage {self.examinations_wostma_stage}")
        return len(exm_wostma_incide_issues) == 0, exm_wostma_incide_issues


class ExaminationsWorkflowStateMachineIncidentSlipProcessor:
    """Finite State Machine Engine processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 171
    EXM_INCIDENT_SLIP_FACTOR = 1.33

    def __init__(self):
        self._exm_wostma_incide_registry: Dict[str, ExaminationsWorkflowStateMachineIncidentSlipRecord] = {}
        self._exm_wostma_incide_audit: List[str] = []

    def upsert_incident_slip_wostma(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsWorkflowStateMachineIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in workflow_state_machine."""
        exm_wostma_incide_rec = ExaminationsWorkflowStateMachineIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_wostma_stage=stage,
            seat_distance_wostma=float(value),
        )
        self._exm_wostma_incide_registry[rec_id] = exm_wostma_incide_rec
        self._exm_wostma_incide_audit.append(f"EXM:wostma:IncidentSlip:{rec_id}={value:.2f}")
        return exm_wostma_incide_rec

    def evaluate_incident_slip_cohort(self, exm_wostma_incide_samples: List[float]) -> Dict[str, Any]:
        """Compute IncidentSlip cohort dispersion and z-score outlier count."""
        if not exm_wostma_incide_samples:
            return {"entity": "IncidentSlip", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        exm_wostma_incide_scaled = [round((v * self.EXM_INCIDENT_SLIP_FACTOR) + 2.0, 4) for v in exm_wostma_incide_samples]
        exm_wostma_incide_n = len(exm_wostma_incide_scaled)
        exm_wostma_incide_mean = sum(exm_wostma_incide_scaled) / float(exm_wostma_incide_n)
        exm_wostma_incide_var = sum((x - exm_wostma_incide_mean) ** 2 for x in exm_wostma_incide_scaled) / float(exm_wostma_incide_n)
        exm_wostma_incide_std = math.sqrt(exm_wostma_incide_var) or 1e-6
        exm_wostma_incide_outliers = sum(1 for x in exm_wostma_incide_scaled if abs(x - exm_wostma_incide_mean) > 2.0 * exm_wostma_incide_std)
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "count": exm_wostma_incide_n,
            "mean": round(exm_wostma_incide_mean, 4),
            "std_dev": round(exm_wostma_incide_std, 4),
            "outliers": exm_wostma_incide_outliers,
        }

    def filter_incident_slip_above_wostma(self, min_seat_distance: float = 39.0) -> List[ExaminationsWorkflowStateMachineIncidentSlipRecord]:
        """Return IncidentSlip records in workflow_state_machine where seat_distance_wostma >= threshold."""
        return [r for r in self._exm_wostma_incide_registry.values() if r.seat_distance_wostma >= min_seat_distance]

    def export_incident_slip_snapshot_wostma(self) -> str:
        """Serialize IncidentSlip workflow_state_machine registry state as JSON snapshot."""
        exm_wostma_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_wostma_stage,
                "seat_distance": r.seat_distance_wostma,
                "score": r.compute_incident_slip_score_wostma(),
            }
            for r in self._exm_wostma_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "workflow_state_machine", "entity": "IncidentSlip", "rows": exm_wostma_incide_rows}, indent=2)

@dataclass
class ExaminationsWorkflowStateMachinePaperVariantRecord:
    """Finite State Machine Engine record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_wostma_stage: str = "SEATED"
    duration_min_wostma: float = 15.3
    exm_wostma_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "wostma", "paper_variant"])
    exm_wostma_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_wostma(self, weight: float = 1.5) -> float:
        """Evaluate wostma weighted duration_min score for PaperVariant."""
        exm_wostma_paper__raw = (self.duration_min_wostma * weight) + 4.3
        exm_wostma_paper__clamped = max(11.0, min(50.0, exm_wostma_paper__raw))
        return round(exm_wostma_paper__clamped, 4)

    def validate_paper_variant_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant workflow_state_machine invariants and duration_min bounds [11.0, 50.0]."""
        exm_wostma_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_wostma_paper__issues.append("EXM-wostma-06: missing paper_variant_id")
        if self.duration_min_wostma < 11.0 or self.duration_min_wostma > 50.0:
            exm_wostma_paper__issues.append(f"EXM-wostma-06: duration_min={self.duration_min_wostma} outside [11.0, 50.0]")
        if self.examinations_wostma_stage not in EXM_WORKFLOW_STATE_MACHINE_STATES:
            exm_wostma_paper__issues.append(f"EXM-wostma-06: invalid stage {self.examinations_wostma_stage}")
        return len(exm_wostma_paper__issues) == 0, exm_wostma_paper__issues


class ExaminationsWorkflowStateMachinePaperVariantProcessor:
    """Finite State Machine Engine processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 50
    EXM_PAPER_VARIANT_FACTOR = 1.5

    def __init__(self):
        self._exm_wostma_paper__registry: Dict[str, ExaminationsWorkflowStateMachinePaperVariantRecord] = {}
        self._exm_wostma_paper__audit: List[str] = []

    def upsert_paper_variant_wostma(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsWorkflowStateMachinePaperVariantRecord:
        """Create or update PaperVariant record with duration_min in workflow_state_machine."""
        exm_wostma_paper__rec = ExaminationsWorkflowStateMachinePaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_wostma_stage=stage,
            duration_min_wostma=float(value),
        )
        self._exm_wostma_paper__registry[rec_id] = exm_wostma_paper__rec
        self._exm_wostma_paper__audit.append(f"EXM:wostma:PaperVariant:{rec_id}={value:.2f}")
        return exm_wostma_paper__rec

    def smooth_paper_variant_series(self, exm_wostma_paper__series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over PaperVariant duration_min time series."""
        if not exm_wostma_paper__series:
            return {"entity": "PaperVariant", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        exm_wostma_paper__ema = exm_wostma_paper__series[0] * self.EXM_PAPER_VARIANT_FACTOR
        exm_wostma_paper__prev = exm_wostma_paper__ema
        for exm_wostma_paper__pt in exm_wostma_paper__series[1:]:
            exm_wostma_paper__prev = exm_wostma_paper__ema
            exm_wostma_paper__adj = (exm_wostma_paper__pt * self.EXM_PAPER_VARIANT_FACTOR) + 4.3
            exm_wostma_paper__ema = (alpha * exm_wostma_paper__adj) + ((1.0 - alpha) * exm_wostma_paper__ema)
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "ema": round(exm_wostma_paper__ema, 4),
            "slope": round(exm_wostma_paper__ema - exm_wostma_paper__prev, 4),
        }

    def filter_paper_variant_above_wostma(self, min_duration_min: float = 28.5) -> List[ExaminationsWorkflowStateMachinePaperVariantRecord]:
        """Return PaperVariant records in workflow_state_machine where duration_min_wostma >= threshold."""
        return [r for r in self._exm_wostma_paper__registry.values() if r.duration_min_wostma >= min_duration_min]

    def export_paper_variant_snapshot_wostma(self) -> str:
        """Serialize PaperVariant workflow_state_machine registry state as JSON snapshot."""
        exm_wostma_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_wostma_stage,
                "duration_min": r.duration_min_wostma,
                "score": r.compute_paper_variant_score_wostma(),
            }
            for r in self._exm_wostma_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "workflow_state_machine", "entity": "PaperVariant", "rows": exm_wostma_paper__rows}, indent=2)
