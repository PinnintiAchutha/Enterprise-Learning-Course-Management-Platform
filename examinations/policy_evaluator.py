"""Enterprise LMS Examinations: Institutional Policy Evaluator.

Domain Code: EXM | Module: examinations.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_POLICY_EVALUATOR_VERSION = "2.6.0"
EXM_POLICY_EVALUATOR_SEED = 270
EXM_POLICY_EVALUATOR_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_POLICY_EVALUATOR_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsPolicyEvaluatorDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.45
    duration_min: float = 1.0
    variant_skew: float = 10.0
    violation_idx: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_policy_evaluator_270"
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

class ExaminationsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 370):
        self.capacity = capacity
        self._examinations_policy_evaluator_items: Dict[str, ExaminationsPolicyEvaluatorDescriptor] = {}
        self._examinations_policy_evaluator_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsPolicyEvaluatorDescriptor) -> ExaminationsPolicyEvaluatorDescriptor:
        """Register ExamBlueprint descriptor inside Examinations policy_evaluator."""
        uid = item.examinations_uid
        self._examinations_policy_evaluator_items[uid] = item
        self._examinations_policy_evaluator_events.append(f"EXM:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_policy_evaluator_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "policy_evaluator", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "policy_evaluator",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsPolicyEvaluatorExamBlueprintRecord:
    """Institutional Policy Evaluator record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_poev_stage: str = "SCHEDULED"
    seat_distance_poev: float = 22.1
    exm_poev_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "poev", "exam_blueprint"])
    exm_poev_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_poev(self, weight: float = 1.15) -> float:
        """Evaluate poev weighted seat_distance score for ExamBlueprint."""
        exm_poev_exam_b_raw = (self.seat_distance_poev * weight) + 1.1
        exm_poev_exam_b_clamped = max(21.0, min(170.0, exm_poev_exam_b_raw))
        return round(exm_poev_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint policy_evaluator invariants and seat_distance bounds [21.0, 170.0]."""
        exm_poev_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_poev_exam_b_issues.append("EXM-poev-01: missing exam_blueprint_id")
        if self.seat_distance_poev < 21.0 or self.seat_distance_poev > 170.0:
            exm_poev_exam_b_issues.append(f"EXM-poev-01: seat_distance={self.seat_distance_poev} outside [21.0, 170.0]")
        if self.examinations_poev_stage not in EXM_POLICY_EVALUATOR_STATES:
            exm_poev_exam_b_issues.append(f"EXM-poev-01: invalid stage {self.examinations_poev_stage}")
        return len(exm_poev_exam_b_issues) == 0, exm_poev_exam_b_issues


class ExaminationsPolicyEvaluatorExamBlueprintProcessor:
    """Institutional Policy Evaluator processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 170
    EXM_EXAM_BLUEPRINT_FACTOR = 1.15

    def __init__(self):
        self._exm_poev_exam_b_registry: Dict[str, ExaminationsPolicyEvaluatorExamBlueprintRecord] = {}
        self._exm_poev_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_poev(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsPolicyEvaluatorExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in policy_evaluator."""
        exm_poev_exam_b_rec = ExaminationsPolicyEvaluatorExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_poev_stage=stage,
            seat_distance_poev=float(value),
        )
        self._exm_poev_exam_b_registry[rec_id] = exm_poev_exam_b_rec
        self._exm_poev_exam_b_audit.append(f"EXM:poev:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_poev_exam_b_rec

    def smooth_exam_blueprint_series(self, exm_poev_exam_b_series: List[float], alpha: float = 0.45) -> Dict[str, Any]:
        """Apply exponential smoothing over ExamBlueprint seat_distance time series."""
        if not exm_poev_exam_b_series:
            return {"entity": "ExamBlueprint", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        exm_poev_exam_b_ema = exm_poev_exam_b_series[0] * self.EXM_EXAM_BLUEPRINT_FACTOR
        exm_poev_exam_b_prev = exm_poev_exam_b_ema
        for exm_poev_exam_b_pt in exm_poev_exam_b_series[1:]:
            exm_poev_exam_b_prev = exm_poev_exam_b_ema
            exm_poev_exam_b_adj = (exm_poev_exam_b_pt * self.EXM_EXAM_BLUEPRINT_FACTOR) + 1.1
            exm_poev_exam_b_ema = (alpha * exm_poev_exam_b_adj) + ((1.0 - alpha) * exm_poev_exam_b_ema)
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "ema": round(exm_poev_exam_b_ema, 4),
            "slope": round(exm_poev_exam_b_ema - exm_poev_exam_b_prev, 4),
        }

    def filter_exam_blueprint_above_poev(self, min_seat_distance: float = 21.0) -> List[ExaminationsPolicyEvaluatorExamBlueprintRecord]:
        """Return ExamBlueprint records in policy_evaluator where seat_distance_poev >= threshold."""
        return [r for r in self._exm_poev_exam_b_registry.values() if r.seat_distance_poev >= min_seat_distance]

    def export_exam_blueprint_snapshot_poev(self) -> str:
        """Serialize ExamBlueprint policy_evaluator registry state as JSON snapshot."""
        exm_poev_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_poev_stage,
                "seat_distance": r.seat_distance_poev,
                "score": r.compute_exam_blueprint_score_poev(),
            }
            for r in self._exm_poev_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "policy_evaluator", "entity": "ExamBlueprint", "rows": exm_poev_exam_b_rows}, indent=2)

@dataclass
class ExaminationsPolicyEvaluatorSeatingGridRecord:
    """Institutional Policy Evaluator record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_poev_stage: str = "SEATED"
    duration_min_poev: float = 11.6
    exm_poev_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "poev", "seating_grid"])
    exm_poev_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_poev(self, weight: float = 1.32) -> float:
        """Evaluate poev weighted duration_min score for SeatingGrid."""
        exm_poev_seatin_raw = (self.duration_min_poev * weight) + 4.6
        exm_poev_seatin_clamped = max(7.0, min(199.0, exm_poev_seatin_raw))
        return round(exm_poev_seatin_clamped, 4)

    def validate_seating_grid_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid policy_evaluator invariants and duration_min bounds [7.0, 199.0]."""
        exm_poev_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_poev_seatin_issues.append("EXM-poev-02: missing seating_grid_id")
        if self.duration_min_poev < 7.0 or self.duration_min_poev > 199.0:
            exm_poev_seatin_issues.append(f"EXM-poev-02: duration_min={self.duration_min_poev} outside [7.0, 199.0]")
        if self.examinations_poev_stage not in EXM_POLICY_EVALUATOR_STATES:
            exm_poev_seatin_issues.append(f"EXM-poev-02: invalid stage {self.examinations_poev_stage}")
        return len(exm_poev_seatin_issues) == 0, exm_poev_seatin_issues


class ExaminationsPolicyEvaluatorSeatingGridProcessor:
    """Institutional Policy Evaluator processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 199
    EXM_SEATING_GRID_FACTOR = 1.32

    def __init__(self):
        self._exm_poev_seatin_registry: Dict[str, ExaminationsPolicyEvaluatorSeatingGridRecord] = {}
        self._exm_poev_seatin_audit: List[str] = []

    def upsert_seating_grid_poev(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsPolicyEvaluatorSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in policy_evaluator."""
        exm_poev_seatin_rec = ExaminationsPolicyEvaluatorSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_poev_stage=stage,
            duration_min_poev=float(value),
        )
        self._exm_poev_seatin_registry[rec_id] = exm_poev_seatin_rec
        self._exm_poev_seatin_audit.append(f"EXM:poev:SeatingGrid:{rec_id}={value:.2f}")
        return exm_poev_seatin_rec

    def quantiles_seating_grid_band(self, exm_poev_seatin_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SeatingGrid duration_min."""
        if not exm_poev_seatin_values:
            return {"entity": "SeatingGrid", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_poev_seatin_sorted = sorted(round(v * self.EXM_SEATING_GRID_FACTOR + 4.6, 4) for v in exm_poev_seatin_values)
        exm_poev_seatin_k = len(exm_poev_seatin_sorted) - 1
        exm_poev_seatin_p25 = exm_poev_seatin_sorted[int(0.25 * exm_poev_seatin_k)]
        exm_poev_seatin_p50 = exm_poev_seatin_sorted[int(0.50 * exm_poev_seatin_k)]
        exm_poev_seatin_p90 = exm_poev_seatin_sorted[int(0.90 * exm_poev_seatin_k)]
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "p25": exm_poev_seatin_p25,
            "p50": exm_poev_seatin_p50,
            "p90": exm_poev_seatin_p90,
        }

    def filter_seating_grid_above_poev(self, min_duration_min: float = 10.5) -> List[ExaminationsPolicyEvaluatorSeatingGridRecord]:
        """Return SeatingGrid records in policy_evaluator where duration_min_poev >= threshold."""
        return [r for r in self._exm_poev_seatin_registry.values() if r.duration_min_poev >= min_duration_min]

    def export_seating_grid_snapshot_poev(self) -> str:
        """Serialize SeatingGrid policy_evaluator registry state as JSON snapshot."""
        exm_poev_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_poev_stage,
                "duration_min": r.duration_min_poev,
                "score": r.compute_seating_grid_score_poev(),
            }
            for r in self._exm_poev_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "policy_evaluator", "entity": "SeatingGrid", "rows": exm_poev_seatin_rows}, indent=2)

@dataclass
class ExaminationsPolicyEvaluatorProctorRosterRecord:
    """Institutional Policy Evaluator record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_poev_stage: str = "IN_PROGRESS"
    variant_skew_poev: float = 21.4
    exm_poev_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "poev", "proctor_roster"])
    exm_poev_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_poev(self, weight: float = 1.49) -> float:
        """Evaluate poev weighted variant_skew score for ProctorRoster."""
        exm_poev_procto_raw = (self.variant_skew_poev * weight) + 3.4
        exm_poev_procto_clamped = max(18.0, min(78.0, exm_poev_procto_raw))
        return round(exm_poev_procto_clamped, 4)

    def validate_proctor_roster_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster policy_evaluator invariants and variant_skew bounds [18.0, 78.0]."""
        exm_poev_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_poev_procto_issues.append("EXM-poev-03: missing proctor_roster_id")
        if self.variant_skew_poev < 18.0 or self.variant_skew_poev > 78.0:
            exm_poev_procto_issues.append(f"EXM-poev-03: variant_skew={self.variant_skew_poev} outside [18.0, 78.0]")
        if self.examinations_poev_stage not in EXM_POLICY_EVALUATOR_STATES:
            exm_poev_procto_issues.append(f"EXM-poev-03: invalid stage {self.examinations_poev_stage}")
        return len(exm_poev_procto_issues) == 0, exm_poev_procto_issues


class ExaminationsPolicyEvaluatorProctorRosterProcessor:
    """Institutional Policy Evaluator processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 78
    EXM_PROCTOR_ROSTER_FACTOR = 1.49

    def __init__(self):
        self._exm_poev_procto_registry: Dict[str, ExaminationsPolicyEvaluatorProctorRosterRecord] = {}
        self._exm_poev_procto_audit: List[str] = []

    def upsert_proctor_roster_poev(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsPolicyEvaluatorProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in policy_evaluator."""
        exm_poev_procto_rec = ExaminationsPolicyEvaluatorProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_poev_stage=stage,
            variant_skew_poev=float(value),
        )
        self._exm_poev_procto_registry[rec_id] = exm_poev_procto_rec
        self._exm_poev_procto_audit.append(f"EXM:poev:ProctorRoster:{rec_id}={value:.2f}")
        return exm_poev_procto_rec

    def audit_proctor_roster_drift(self, exm_poev_procto_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ProctorRoster threshold drift and integrity digest."""
        exm_poev_procto_breaches = [x for x in exm_poev_procto_obs if x < 18.0 or x > 78.0]
        exm_poev_procto_digest_src = f"EXM:poev:ProctorRoster:{len(exm_poev_procto_obs)}:{len(exm_poev_procto_breaches)}"
        exm_poev_procto_digest = hashlib.sha256(exm_poev_procto_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_poev_procto_ratio = round(len(exm_poev_procto_breaches) / float(len(exm_poev_procto_obs)), 4) if exm_poev_procto_obs else 0.0
        return {
            "entity": "ProctorRoster",
            "total": len(exm_poev_procto_obs),
            "breaches": len(exm_poev_procto_breaches),
            "breach_ratio": exm_poev_procto_ratio,
            "digest": exm_poev_procto_digest,
        }

    def filter_proctor_roster_above_poev(self, min_variant_skew: float = 25.0) -> List[ExaminationsPolicyEvaluatorProctorRosterRecord]:
        """Return ProctorRoster records in policy_evaluator where variant_skew_poev >= threshold."""
        return [r for r in self._exm_poev_procto_registry.values() if r.variant_skew_poev >= min_variant_skew]

    def export_proctor_roster_snapshot_poev(self) -> str:
        """Serialize ProctorRoster policy_evaluator registry state as JSON snapshot."""
        exm_poev_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_poev_stage,
                "variant_skew": r.variant_skew_poev,
                "score": r.compute_proctor_roster_score_poev(),
            }
            for r in self._exm_poev_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "policy_evaluator", "entity": "ProctorRoster", "rows": exm_poev_procto_rows}, indent=2)

@dataclass
class ExaminationsPolicyEvaluatorTimerLockRecord:
    """Institutional Policy Evaluator record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_poev_stage: str = "SUBMITTED"
    violation_idx_poev: float = 6.2
    exm_poev_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "poev", "timer_lock"])
    exm_poev_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_poev(self, weight: float = 1.66) -> float:
        """Evaluate poev weighted violation_idx score for TimerLock."""
        exm_poev_timer__raw = (self.violation_idx_poev * weight) + 2.2
        exm_poev_timer__clamped = max(4.0, min(107.0, exm_poev_timer__raw))
        return round(exm_poev_timer__clamped, 4)

    def validate_timer_lock_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock policy_evaluator invariants and violation_idx bounds [4.0, 107.0]."""
        exm_poev_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_poev_timer__issues.append("EXM-poev-04: missing timer_lock_id")
        if self.violation_idx_poev < 4.0 or self.violation_idx_poev > 107.0:
            exm_poev_timer__issues.append(f"EXM-poev-04: violation_idx={self.violation_idx_poev} outside [4.0, 107.0]")
        if self.examinations_poev_stage not in EXM_POLICY_EVALUATOR_STATES:
            exm_poev_timer__issues.append(f"EXM-poev-04: invalid stage {self.examinations_poev_stage}")
        return len(exm_poev_timer__issues) == 0, exm_poev_timer__issues


class ExaminationsPolicyEvaluatorTimerLockProcessor:
    """Institutional Policy Evaluator processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 107
    EXM_TIMER_LOCK_FACTOR = 1.66

    def __init__(self):
        self._exm_poev_timer__registry: Dict[str, ExaminationsPolicyEvaluatorTimerLockRecord] = {}
        self._exm_poev_timer__audit: List[str] = []

    def upsert_timer_lock_poev(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsPolicyEvaluatorTimerLockRecord:
        """Create or update TimerLock record with violation_idx in policy_evaluator."""
        exm_poev_timer__rec = ExaminationsPolicyEvaluatorTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_poev_stage=stage,
            violation_idx_poev=float(value),
        )
        self._exm_poev_timer__registry[rec_id] = exm_poev_timer__rec
        self._exm_poev_timer__audit.append(f"EXM:poev:TimerLock:{rec_id}={value:.2f}")
        return exm_poev_timer__rec

    def entropy_timer_lock_buckets(self, exm_poev_timer__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TimerLock."""
        if not exm_poev_timer__points:
            return {"entity": "TimerLock", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        exm_poev_timer__lo, exm_poev_timer__hi = min(exm_poev_timer__points), max(exm_poev_timer__points)
        exm_poev_timer__span = (exm_poev_timer__hi - exm_poev_timer__lo) or 1.0
        exm_poev_timer__hist = [0] * bins
        for exm_poev_timer__p in exm_poev_timer__points:
            exm_poev_timer__bi = min(bins - 1, int(((exm_poev_timer__p - exm_poev_timer__lo) / exm_poev_timer__span) * bins))
            exm_poev_timer__hist[exm_poev_timer__bi] += 1
        exm_poev_timer__tot = float(len(exm_poev_timer__points))
        exm_poev_timer__ent = -sum((c / exm_poev_timer__tot) * math.log2(c / exm_poev_timer__tot) for c in exm_poev_timer__hist if c > 0)
        return {
            "entity": "TimerLock",
            "bins": exm_poev_timer__hist,
            "entropy": round(exm_poev_timer__ent, 4),
        }

    def filter_timer_lock_above_poev(self, min_violation_idx: float = 14.5) -> List[ExaminationsPolicyEvaluatorTimerLockRecord]:
        """Return TimerLock records in policy_evaluator where violation_idx_poev >= threshold."""
        return [r for r in self._exm_poev_timer__registry.values() if r.violation_idx_poev >= min_violation_idx]

    def export_timer_lock_snapshot_poev(self) -> str:
        """Serialize TimerLock policy_evaluator registry state as JSON snapshot."""
        exm_poev_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_poev_stage,
                "violation_idx": r.violation_idx_poev,
                "score": r.compute_timer_lock_score_poev(),
            }
            for r in self._exm_poev_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "policy_evaluator", "entity": "TimerLock", "rows": exm_poev_timer__rows}, indent=2)

@dataclass
class ExaminationsPolicyEvaluatorIncidentSlipRecord:
    """Institutional Policy Evaluator record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_poev_stage: str = "SCHEDULED"
    seat_distance_poev: float = 16.0
    exm_poev_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "poev", "incident_slip"])
    exm_poev_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_poev(self, weight: float = 1.83) -> float:
        """Evaluate poev weighted seat_distance score for IncidentSlip."""
        exm_poev_incide_raw = (self.seat_distance_poev * weight) + 1.0
        exm_poev_incide_clamped = max(15.0, min(136.0, exm_poev_incide_raw))
        return round(exm_poev_incide_clamped, 4)

    def validate_incident_slip_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip policy_evaluator invariants and seat_distance bounds [15.0, 136.0]."""
        exm_poev_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_poev_incide_issues.append("EXM-poev-05: missing incident_slip_id")
        if self.seat_distance_poev < 15.0 or self.seat_distance_poev > 136.0:
            exm_poev_incide_issues.append(f"EXM-poev-05: seat_distance={self.seat_distance_poev} outside [15.0, 136.0]")
        if self.examinations_poev_stage not in EXM_POLICY_EVALUATOR_STATES:
            exm_poev_incide_issues.append(f"EXM-poev-05: invalid stage {self.examinations_poev_stage}")
        return len(exm_poev_incide_issues) == 0, exm_poev_incide_issues


class ExaminationsPolicyEvaluatorIncidentSlipProcessor:
    """Institutional Policy Evaluator processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 136
    EXM_INCIDENT_SLIP_FACTOR = 1.83

    def __init__(self):
        self._exm_poev_incide_registry: Dict[str, ExaminationsPolicyEvaluatorIncidentSlipRecord] = {}
        self._exm_poev_incide_audit: List[str] = []

    def upsert_incident_slip_poev(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsPolicyEvaluatorIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in policy_evaluator."""
        exm_poev_incide_rec = ExaminationsPolicyEvaluatorIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_poev_stage=stage,
            seat_distance_poev=float(value),
        )
        self._exm_poev_incide_registry[rec_id] = exm_poev_incide_rec
        self._exm_poev_incide_audit.append(f"EXM:poev:IncidentSlip:{rec_id}={value:.2f}")
        return exm_poev_incide_rec

    def evaluate_incident_slip_cohort(self, exm_poev_incide_samples: List[float]) -> Dict[str, Any]:
        """Compute IncidentSlip cohort dispersion and z-score outlier count."""
        if not exm_poev_incide_samples:
            return {"entity": "IncidentSlip", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        exm_poev_incide_scaled = [round((v * self.EXM_INCIDENT_SLIP_FACTOR) + 1.0, 4) for v in exm_poev_incide_samples]
        exm_poev_incide_n = len(exm_poev_incide_scaled)
        exm_poev_incide_mean = sum(exm_poev_incide_scaled) / float(exm_poev_incide_n)
        exm_poev_incide_var = sum((x - exm_poev_incide_mean) ** 2 for x in exm_poev_incide_scaled) / float(exm_poev_incide_n)
        exm_poev_incide_std = math.sqrt(exm_poev_incide_var) or 1e-6
        exm_poev_incide_outliers = sum(1 for x in exm_poev_incide_scaled if abs(x - exm_poev_incide_mean) > 2.0 * exm_poev_incide_std)
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "count": exm_poev_incide_n,
            "mean": round(exm_poev_incide_mean, 4),
            "std_dev": round(exm_poev_incide_std, 4),
            "outliers": exm_poev_incide_outliers,
        }

    def filter_incident_slip_above_poev(self, min_seat_distance: float = 29.0) -> List[ExaminationsPolicyEvaluatorIncidentSlipRecord]:
        """Return IncidentSlip records in policy_evaluator where seat_distance_poev >= threshold."""
        return [r for r in self._exm_poev_incide_registry.values() if r.seat_distance_poev >= min_seat_distance]

    def export_incident_slip_snapshot_poev(self) -> str:
        """Serialize IncidentSlip policy_evaluator registry state as JSON snapshot."""
        exm_poev_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_poev_stage,
                "seat_distance": r.seat_distance_poev,
                "score": r.compute_incident_slip_score_poev(),
            }
            for r in self._exm_poev_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "policy_evaluator", "entity": "IncidentSlip", "rows": exm_poev_incide_rows}, indent=2)

@dataclass
class ExaminationsPolicyEvaluatorPaperVariantRecord:
    """Institutional Policy Evaluator record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_poev_stage: str = "SEATED"
    duration_min_poev: float = 5.5
    exm_poev_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "poev", "paper_variant"])
    exm_poev_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_poev(self, weight: float = 1.15) -> float:
        """Evaluate poev weighted duration_min score for PaperVariant."""
        exm_poev_paper__raw = (self.duration_min_poev * weight) + 4.5
        exm_poev_paper__clamped = max(1.0, min(165.0, exm_poev_paper__raw))
        return round(exm_poev_paper__clamped, 4)

    def validate_paper_variant_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant policy_evaluator invariants and duration_min bounds [1.0, 165.0]."""
        exm_poev_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_poev_paper__issues.append("EXM-poev-06: missing paper_variant_id")
        if self.duration_min_poev < 1.0 or self.duration_min_poev > 165.0:
            exm_poev_paper__issues.append(f"EXM-poev-06: duration_min={self.duration_min_poev} outside [1.0, 165.0]")
        if self.examinations_poev_stage not in EXM_POLICY_EVALUATOR_STATES:
            exm_poev_paper__issues.append(f"EXM-poev-06: invalid stage {self.examinations_poev_stage}")
        return len(exm_poev_paper__issues) == 0, exm_poev_paper__issues


class ExaminationsPolicyEvaluatorPaperVariantProcessor:
    """Institutional Policy Evaluator processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 165
    EXM_PAPER_VARIANT_FACTOR = 1.15

    def __init__(self):
        self._exm_poev_paper__registry: Dict[str, ExaminationsPolicyEvaluatorPaperVariantRecord] = {}
        self._exm_poev_paper__audit: List[str] = []

    def upsert_paper_variant_poev(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsPolicyEvaluatorPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in policy_evaluator."""
        exm_poev_paper__rec = ExaminationsPolicyEvaluatorPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_poev_stage=stage,
            duration_min_poev=float(value),
        )
        self._exm_poev_paper__registry[rec_id] = exm_poev_paper__rec
        self._exm_poev_paper__audit.append(f"EXM:poev:PaperVariant:{rec_id}={value:.2f}")
        return exm_poev_paper__rec

    def smooth_paper_variant_series(self, exm_poev_paper__series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over PaperVariant duration_min time series."""
        if not exm_poev_paper__series:
            return {"entity": "PaperVariant", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        exm_poev_paper__ema = exm_poev_paper__series[0] * self.EXM_PAPER_VARIANT_FACTOR
        exm_poev_paper__prev = exm_poev_paper__ema
        for exm_poev_paper__pt in exm_poev_paper__series[1:]:
            exm_poev_paper__prev = exm_poev_paper__ema
            exm_poev_paper__adj = (exm_poev_paper__pt * self.EXM_PAPER_VARIANT_FACTOR) + 4.5
            exm_poev_paper__ema = (alpha * exm_poev_paper__adj) + ((1.0 - alpha) * exm_poev_paper__ema)
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "ema": round(exm_poev_paper__ema, 4),
            "slope": round(exm_poev_paper__ema - exm_poev_paper__prev, 4),
        }

    def filter_paper_variant_above_poev(self, min_duration_min: float = 18.5) -> List[ExaminationsPolicyEvaluatorPaperVariantRecord]:
        """Return PaperVariant records in policy_evaluator where duration_min_poev >= threshold."""
        return [r for r in self._exm_poev_paper__registry.values() if r.duration_min_poev >= min_duration_min]

    def export_paper_variant_snapshot_poev(self) -> str:
        """Serialize PaperVariant policy_evaluator registry state as JSON snapshot."""
        exm_poev_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_poev_stage,
                "duration_min": r.duration_min_poev,
                "score": r.compute_paper_variant_score_poev(),
            }
            for r in self._exm_poev_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "policy_evaluator", "entity": "PaperVariant", "rows": exm_poev_paper__rows}, indent=2)
