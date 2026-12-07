"""Enterprise LMS Examinations: REST API Endpoint Controller.

Domain Code: EXM | Module: examinations.rest_controller
Implements request validation, route dispatch, and structured response envelopes for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_REST_CONTROLLER_VERSION = "2.6.6"
EXM_REST_CONTROLLER_SEED = 256
EXM_REST_CONTROLLER_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_REST_CONTROLLER_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsRestControllerDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.31
    duration_min: float = 1.8
    variant_skew: float = 86.0
    violation_idx: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_rest_controller_256"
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

class ExaminationsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 356):
        self.capacity = capacity
        self._examinations_rest_controller_items: Dict[str, ExaminationsRestControllerDescriptor] = {}
        self._examinations_rest_controller_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsRestControllerDescriptor) -> ExaminationsRestControllerDescriptor:
        """Register ExamBlueprint descriptor inside Examinations rest_controller."""
        uid = item.examinations_uid
        self._examinations_rest_controller_items[uid] = item
        self._examinations_rest_controller_events.append(f"EXM:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_rest_controller_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "rest_controller", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "rest_controller",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsRestControllerExamBlueprintRecord:
    """REST API Endpoint Controller record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_reco_stage: str = "SCHEDULED"
    seat_distance_reco: float = 8.6
    exm_reco_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "reco", "exam_blueprint"])
    exm_reco_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_reco(self, weight: float = 1.01) -> float:
        """Evaluate reco weighted seat_distance score for ExamBlueprint."""
        exm_reco_exam_b_raw = (self.seat_distance_reco * weight) + 1.6
        exm_reco_exam_b_clamped = max(7.0, min(156.0, exm_reco_exam_b_raw))
        return round(exm_reco_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint rest_controller invariants and seat_distance bounds [7.0, 156.0]."""
        exm_reco_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_reco_exam_b_issues.append("EXM-reco-01: missing exam_blueprint_id")
        if self.seat_distance_reco < 7.0 or self.seat_distance_reco > 156.0:
            exm_reco_exam_b_issues.append(f"EXM-reco-01: seat_distance={self.seat_distance_reco} outside [7.0, 156.0]")
        if self.examinations_reco_stage not in EXM_REST_CONTROLLER_STATES:
            exm_reco_exam_b_issues.append(f"EXM-reco-01: invalid stage {self.examinations_reco_stage}")
        return len(exm_reco_exam_b_issues) == 0, exm_reco_exam_b_issues


class ExaminationsRestControllerExamBlueprintProcessor:
    """REST API Endpoint Controller processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 156
    EXM_EXAM_BLUEPRINT_FACTOR = 1.01

    def __init__(self):
        self._exm_reco_exam_b_registry: Dict[str, ExaminationsRestControllerExamBlueprintRecord] = {}
        self._exm_reco_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_reco(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsRestControllerExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in rest_controller."""
        exm_reco_exam_b_rec = ExaminationsRestControllerExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_reco_stage=stage,
            seat_distance_reco=float(value),
        )
        self._exm_reco_exam_b_registry[rec_id] = exm_reco_exam_b_rec
        self._exm_reco_exam_b_audit.append(f"EXM:reco:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_reco_exam_b_rec

    def entropy_exam_blueprint_buckets(self, exm_reco_exam_b_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ExamBlueprint."""
        if not exm_reco_exam_b_points:
            return {"entity": "ExamBlueprint", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        exm_reco_exam_b_lo, exm_reco_exam_b_hi = min(exm_reco_exam_b_points), max(exm_reco_exam_b_points)
        exm_reco_exam_b_span = (exm_reco_exam_b_hi - exm_reco_exam_b_lo) or 1.0
        exm_reco_exam_b_hist = [0] * bins
        for exm_reco_exam_b_p in exm_reco_exam_b_points:
            exm_reco_exam_b_bi = min(bins - 1, int(((exm_reco_exam_b_p - exm_reco_exam_b_lo) / exm_reco_exam_b_span) * bins))
            exm_reco_exam_b_hist[exm_reco_exam_b_bi] += 1
        exm_reco_exam_b_tot = float(len(exm_reco_exam_b_points))
        exm_reco_exam_b_ent = -sum((c / exm_reco_exam_b_tot) * math.log2(c / exm_reco_exam_b_tot) for c in exm_reco_exam_b_hist if c > 0)
        return {
            "entity": "ExamBlueprint",
            "bins": exm_reco_exam_b_hist,
            "entropy": round(exm_reco_exam_b_ent, 4),
        }

    def filter_exam_blueprint_above_reco(self, min_seat_distance: float = 7.0) -> List[ExaminationsRestControllerExamBlueprintRecord]:
        """Return ExamBlueprint records in rest_controller where seat_distance_reco >= threshold."""
        return [r for r in self._exm_reco_exam_b_registry.values() if r.seat_distance_reco >= min_seat_distance]

    def export_exam_blueprint_snapshot_reco(self) -> str:
        """Serialize ExamBlueprint rest_controller registry state as JSON snapshot."""
        exm_reco_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_reco_stage,
                "seat_distance": r.seat_distance_reco,
                "score": r.compute_exam_blueprint_score_reco(),
            }
            for r in self._exm_reco_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "rest_controller", "entity": "ExamBlueprint", "rows": exm_reco_exam_b_rows}, indent=2)

@dataclass
class ExaminationsRestControllerSeatingGridRecord:
    """REST API Endpoint Controller record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_reco_stage: str = "SEATED"
    duration_min_reco: float = 21.7
    exm_reco_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "reco", "seating_grid"])
    exm_reco_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_reco(self, weight: float = 1.18) -> float:
        """Evaluate reco weighted duration_min score for SeatingGrid."""
        exm_reco_seatin_raw = (self.duration_min_reco * weight) + 3.7
        exm_reco_seatin_clamped = max(18.0, min(185.0, exm_reco_seatin_raw))
        return round(exm_reco_seatin_clamped, 4)

    def validate_seating_grid_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid rest_controller invariants and duration_min bounds [18.0, 185.0]."""
        exm_reco_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_reco_seatin_issues.append("EXM-reco-02: missing seating_grid_id")
        if self.duration_min_reco < 18.0 or self.duration_min_reco > 185.0:
            exm_reco_seatin_issues.append(f"EXM-reco-02: duration_min={self.duration_min_reco} outside [18.0, 185.0]")
        if self.examinations_reco_stage not in EXM_REST_CONTROLLER_STATES:
            exm_reco_seatin_issues.append(f"EXM-reco-02: invalid stage {self.examinations_reco_stage}")
        return len(exm_reco_seatin_issues) == 0, exm_reco_seatin_issues


class ExaminationsRestControllerSeatingGridProcessor:
    """REST API Endpoint Controller processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 185
    EXM_SEATING_GRID_FACTOR = 1.18

    def __init__(self):
        self._exm_reco_seatin_registry: Dict[str, ExaminationsRestControllerSeatingGridRecord] = {}
        self._exm_reco_seatin_audit: List[str] = []

    def upsert_seating_grid_reco(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsRestControllerSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in rest_controller."""
        exm_reco_seatin_rec = ExaminationsRestControllerSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_reco_stage=stage,
            duration_min_reco=float(value),
        )
        self._exm_reco_seatin_registry[rec_id] = exm_reco_seatin_rec
        self._exm_reco_seatin_audit.append(f"EXM:reco:SeatingGrid:{rec_id}={value:.2f}")
        return exm_reco_seatin_rec

    def evaluate_seating_grid_cohort(self, exm_reco_seatin_samples: List[float]) -> Dict[str, Any]:
        """Compute SeatingGrid cohort dispersion and z-score outlier count."""
        if not exm_reco_seatin_samples:
            return {"entity": "SeatingGrid", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        exm_reco_seatin_scaled = [round((v * self.EXM_SEATING_GRID_FACTOR) + 3.7, 4) for v in exm_reco_seatin_samples]
        exm_reco_seatin_n = len(exm_reco_seatin_scaled)
        exm_reco_seatin_mean = sum(exm_reco_seatin_scaled) / float(exm_reco_seatin_n)
        exm_reco_seatin_var = sum((x - exm_reco_seatin_mean) ** 2 for x in exm_reco_seatin_scaled) / float(exm_reco_seatin_n)
        exm_reco_seatin_std = math.sqrt(exm_reco_seatin_var) or 1e-6
        exm_reco_seatin_outliers = sum(1 for x in exm_reco_seatin_scaled if abs(x - exm_reco_seatin_mean) > 2.0 * exm_reco_seatin_std)
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "count": exm_reco_seatin_n,
            "mean": round(exm_reco_seatin_mean, 4),
            "std_dev": round(exm_reco_seatin_std, 4),
            "outliers": exm_reco_seatin_outliers,
        }

    def filter_seating_grid_above_reco(self, min_duration_min: float = 21.5) -> List[ExaminationsRestControllerSeatingGridRecord]:
        """Return SeatingGrid records in rest_controller where duration_min_reco >= threshold."""
        return [r for r in self._exm_reco_seatin_registry.values() if r.duration_min_reco >= min_duration_min]

    def export_seating_grid_snapshot_reco(self) -> str:
        """Serialize SeatingGrid rest_controller registry state as JSON snapshot."""
        exm_reco_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_reco_stage,
                "duration_min": r.duration_min_reco,
                "score": r.compute_seating_grid_score_reco(),
            }
            for r in self._exm_reco_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "rest_controller", "entity": "SeatingGrid", "rows": exm_reco_seatin_rows}, indent=2)

@dataclass
class ExaminationsRestControllerProctorRosterRecord:
    """REST API Endpoint Controller record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_reco_stage: str = "IN_PROGRESS"
    variant_skew_reco: float = 5.1
    exm_reco_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "reco", "proctor_roster"])
    exm_reco_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_reco(self, weight: float = 1.35) -> float:
        """Evaluate reco weighted variant_skew score for ProctorRoster."""
        exm_reco_procto_raw = (self.variant_skew_reco * weight) + 1.1
        exm_reco_procto_clamped = max(4.0, min(64.0, exm_reco_procto_raw))
        return round(exm_reco_procto_clamped, 4)

    def validate_proctor_roster_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster rest_controller invariants and variant_skew bounds [4.0, 64.0]."""
        exm_reco_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_reco_procto_issues.append("EXM-reco-03: missing proctor_roster_id")
        if self.variant_skew_reco < 4.0 or self.variant_skew_reco > 64.0:
            exm_reco_procto_issues.append(f"EXM-reco-03: variant_skew={self.variant_skew_reco} outside [4.0, 64.0]")
        if self.examinations_reco_stage not in EXM_REST_CONTROLLER_STATES:
            exm_reco_procto_issues.append(f"EXM-reco-03: invalid stage {self.examinations_reco_stage}")
        return len(exm_reco_procto_issues) == 0, exm_reco_procto_issues


class ExaminationsRestControllerProctorRosterProcessor:
    """REST API Endpoint Controller processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 64
    EXM_PROCTOR_ROSTER_FACTOR = 1.35

    def __init__(self):
        self._exm_reco_procto_registry: Dict[str, ExaminationsRestControllerProctorRosterRecord] = {}
        self._exm_reco_procto_audit: List[str] = []

    def upsert_proctor_roster_reco(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsRestControllerProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in rest_controller."""
        exm_reco_procto_rec = ExaminationsRestControllerProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_reco_stage=stage,
            variant_skew_reco=float(value),
        )
        self._exm_reco_procto_registry[rec_id] = exm_reco_procto_rec
        self._exm_reco_procto_audit.append(f"EXM:reco:ProctorRoster:{rec_id}={value:.2f}")
        return exm_reco_procto_rec

    def smooth_proctor_roster_series(self, exm_reco_procto_series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over ProctorRoster variant_skew time series."""
        if not exm_reco_procto_series:
            return {"entity": "ProctorRoster", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        exm_reco_procto_ema = exm_reco_procto_series[0] * self.EXM_PROCTOR_ROSTER_FACTOR
        exm_reco_procto_prev = exm_reco_procto_ema
        for exm_reco_procto_pt in exm_reco_procto_series[1:]:
            exm_reco_procto_prev = exm_reco_procto_ema
            exm_reco_procto_adj = (exm_reco_procto_pt * self.EXM_PROCTOR_ROSTER_FACTOR) + 1.1
            exm_reco_procto_ema = (alpha * exm_reco_procto_adj) + ((1.0 - alpha) * exm_reco_procto_ema)
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "ema": round(exm_reco_procto_ema, 4),
            "slope": round(exm_reco_procto_ema - exm_reco_procto_prev, 4),
        }

    def filter_proctor_roster_above_reco(self, min_variant_skew: float = 11.0) -> List[ExaminationsRestControllerProctorRosterRecord]:
        """Return ProctorRoster records in rest_controller where variant_skew_reco >= threshold."""
        return [r for r in self._exm_reco_procto_registry.values() if r.variant_skew_reco >= min_variant_skew]

    def export_proctor_roster_snapshot_reco(self) -> str:
        """Serialize ProctorRoster rest_controller registry state as JSON snapshot."""
        exm_reco_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_reco_stage,
                "variant_skew": r.variant_skew_reco,
                "score": r.compute_proctor_roster_score_reco(),
            }
            for r in self._exm_reco_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "rest_controller", "entity": "ProctorRoster", "rows": exm_reco_procto_rows}, indent=2)

@dataclass
class ExaminationsRestControllerTimerLockRecord:
    """REST API Endpoint Controller record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_reco_stage: str = "SUBMITTED"
    violation_idx_reco: float = 18.2
    exm_reco_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "reco", "timer_lock"])
    exm_reco_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_reco(self, weight: float = 1.52) -> float:
        """Evaluate reco weighted violation_idx score for TimerLock."""
        exm_reco_timer__raw = (self.violation_idx_reco * weight) + 3.2
        exm_reco_timer__clamped = max(15.0, min(93.0, exm_reco_timer__raw))
        return round(exm_reco_timer__clamped, 4)

    def validate_timer_lock_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock rest_controller invariants and violation_idx bounds [15.0, 93.0]."""
        exm_reco_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_reco_timer__issues.append("EXM-reco-04: missing timer_lock_id")
        if self.violation_idx_reco < 15.0 or self.violation_idx_reco > 93.0:
            exm_reco_timer__issues.append(f"EXM-reco-04: violation_idx={self.violation_idx_reco} outside [15.0, 93.0]")
        if self.examinations_reco_stage not in EXM_REST_CONTROLLER_STATES:
            exm_reco_timer__issues.append(f"EXM-reco-04: invalid stage {self.examinations_reco_stage}")
        return len(exm_reco_timer__issues) == 0, exm_reco_timer__issues


class ExaminationsRestControllerTimerLockProcessor:
    """REST API Endpoint Controller processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 93
    EXM_TIMER_LOCK_FACTOR = 1.52

    def __init__(self):
        self._exm_reco_timer__registry: Dict[str, ExaminationsRestControllerTimerLockRecord] = {}
        self._exm_reco_timer__audit: List[str] = []

    def upsert_timer_lock_reco(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsRestControllerTimerLockRecord:
        """Create or update TimerLock record with violation_idx in rest_controller."""
        exm_reco_timer__rec = ExaminationsRestControllerTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_reco_stage=stage,
            violation_idx_reco=float(value),
        )
        self._exm_reco_timer__registry[rec_id] = exm_reco_timer__rec
        self._exm_reco_timer__audit.append(f"EXM:reco:TimerLock:{rec_id}={value:.2f}")
        return exm_reco_timer__rec

    def quantiles_timer_lock_band(self, exm_reco_timer__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TimerLock violation_idx."""
        if not exm_reco_timer__values:
            return {"entity": "TimerLock", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_reco_timer__sorted = sorted(round(v * self.EXM_TIMER_LOCK_FACTOR + 3.2, 4) for v in exm_reco_timer__values)
        exm_reco_timer__k = len(exm_reco_timer__sorted) - 1
        exm_reco_timer__p25 = exm_reco_timer__sorted[int(0.25 * exm_reco_timer__k)]
        exm_reco_timer__p50 = exm_reco_timer__sorted[int(0.50 * exm_reco_timer__k)]
        exm_reco_timer__p90 = exm_reco_timer__sorted[int(0.90 * exm_reco_timer__k)]
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "p25": exm_reco_timer__p25,
            "p50": exm_reco_timer__p50,
            "p90": exm_reco_timer__p90,
        }

    def filter_timer_lock_above_reco(self, min_violation_idx: float = 25.5) -> List[ExaminationsRestControllerTimerLockRecord]:
        """Return TimerLock records in rest_controller where violation_idx_reco >= threshold."""
        return [r for r in self._exm_reco_timer__registry.values() if r.violation_idx_reco >= min_violation_idx]

    def export_timer_lock_snapshot_reco(self) -> str:
        """Serialize TimerLock rest_controller registry state as JSON snapshot."""
        exm_reco_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_reco_stage,
                "violation_idx": r.violation_idx_reco,
                "score": r.compute_timer_lock_score_reco(),
            }
            for r in self._exm_reco_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "rest_controller", "entity": "TimerLock", "rows": exm_reco_timer__rows}, indent=2)

@dataclass
class ExaminationsRestControllerIncidentSlipRecord:
    """REST API Endpoint Controller record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_reco_stage: str = "SCHEDULED"
    seat_distance_reco: float = 1.6
    exm_reco_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "reco", "incident_slip"])
    exm_reco_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_reco(self, weight: float = 1.69) -> float:
        """Evaluate reco weighted seat_distance score for IncidentSlip."""
        exm_reco_incide_raw = (self.seat_distance_reco * weight) + 0.6
        exm_reco_incide_clamped = max(1.0, min(122.0, exm_reco_incide_raw))
        return round(exm_reco_incide_clamped, 4)

    def validate_incident_slip_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip rest_controller invariants and seat_distance bounds [1.0, 122.0]."""
        exm_reco_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_reco_incide_issues.append("EXM-reco-05: missing incident_slip_id")
        if self.seat_distance_reco < 1.0 or self.seat_distance_reco > 122.0:
            exm_reco_incide_issues.append(f"EXM-reco-05: seat_distance={self.seat_distance_reco} outside [1.0, 122.0]")
        if self.examinations_reco_stage not in EXM_REST_CONTROLLER_STATES:
            exm_reco_incide_issues.append(f"EXM-reco-05: invalid stage {self.examinations_reco_stage}")
        return len(exm_reco_incide_issues) == 0, exm_reco_incide_issues


class ExaminationsRestControllerIncidentSlipProcessor:
    """REST API Endpoint Controller processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 122
    EXM_INCIDENT_SLIP_FACTOR = 1.69

    def __init__(self):
        self._exm_reco_incide_registry: Dict[str, ExaminationsRestControllerIncidentSlipRecord] = {}
        self._exm_reco_incide_audit: List[str] = []

    def upsert_incident_slip_reco(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsRestControllerIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in rest_controller."""
        exm_reco_incide_rec = ExaminationsRestControllerIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_reco_stage=stage,
            seat_distance_reco=float(value),
        )
        self._exm_reco_incide_registry[rec_id] = exm_reco_incide_rec
        self._exm_reco_incide_audit.append(f"EXM:reco:IncidentSlip:{rec_id}={value:.2f}")
        return exm_reco_incide_rec

    def audit_incident_slip_drift(self, exm_reco_incide_obs: List[float]) -> Dict[str, Any]:
        """Evaluate IncidentSlip threshold drift and integrity digest."""
        exm_reco_incide_breaches = [x for x in exm_reco_incide_obs if x < 1.0 or x > 122.0]
        exm_reco_incide_digest_src = f"EXM:reco:IncidentSlip:{len(exm_reco_incide_obs)}:{len(exm_reco_incide_breaches)}"
        exm_reco_incide_digest = hashlib.sha256(exm_reco_incide_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_reco_incide_ratio = round(len(exm_reco_incide_breaches) / float(len(exm_reco_incide_obs)), 4) if exm_reco_incide_obs else 0.0
        return {
            "entity": "IncidentSlip",
            "total": len(exm_reco_incide_obs),
            "breaches": len(exm_reco_incide_breaches),
            "breach_ratio": exm_reco_incide_ratio,
            "digest": exm_reco_incide_digest,
        }

    def filter_incident_slip_above_reco(self, min_seat_distance: float = 15.0) -> List[ExaminationsRestControllerIncidentSlipRecord]:
        """Return IncidentSlip records in rest_controller where seat_distance_reco >= threshold."""
        return [r for r in self._exm_reco_incide_registry.values() if r.seat_distance_reco >= min_seat_distance]

    def export_incident_slip_snapshot_reco(self) -> str:
        """Serialize IncidentSlip rest_controller registry state as JSON snapshot."""
        exm_reco_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_reco_stage,
                "seat_distance": r.seat_distance_reco,
                "score": r.compute_incident_slip_score_reco(),
            }
            for r in self._exm_reco_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "rest_controller", "entity": "IncidentSlip", "rows": exm_reco_incide_rows}, indent=2)

@dataclass
class ExaminationsRestControllerPaperVariantRecord:
    """REST API Endpoint Controller record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_reco_stage: str = "SEATED"
    duration_min_reco: float = 14.7
    exm_reco_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "reco", "paper_variant"])
    exm_reco_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_reco(self, weight: float = 1.01) -> float:
        """Evaluate reco weighted duration_min score for PaperVariant."""
        exm_reco_paper__raw = (self.duration_min_reco * weight) + 2.7
        exm_reco_paper__clamped = max(12.0, min(151.0, exm_reco_paper__raw))
        return round(exm_reco_paper__clamped, 4)

    def validate_paper_variant_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant rest_controller invariants and duration_min bounds [12.0, 151.0]."""
        exm_reco_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_reco_paper__issues.append("EXM-reco-06: missing paper_variant_id")
        if self.duration_min_reco < 12.0 or self.duration_min_reco > 151.0:
            exm_reco_paper__issues.append(f"EXM-reco-06: duration_min={self.duration_min_reco} outside [12.0, 151.0]")
        if self.examinations_reco_stage not in EXM_REST_CONTROLLER_STATES:
            exm_reco_paper__issues.append(f"EXM-reco-06: invalid stage {self.examinations_reco_stage}")
        return len(exm_reco_paper__issues) == 0, exm_reco_paper__issues


class ExaminationsRestControllerPaperVariantProcessor:
    """REST API Endpoint Controller processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 151
    EXM_PAPER_VARIANT_FACTOR = 1.01

    def __init__(self):
        self._exm_reco_paper__registry: Dict[str, ExaminationsRestControllerPaperVariantRecord] = {}
        self._exm_reco_paper__audit: List[str] = []

    def upsert_paper_variant_reco(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsRestControllerPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in rest_controller."""
        exm_reco_paper__rec = ExaminationsRestControllerPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_reco_stage=stage,
            duration_min_reco=float(value),
        )
        self._exm_reco_paper__registry[rec_id] = exm_reco_paper__rec
        self._exm_reco_paper__audit.append(f"EXM:reco:PaperVariant:{rec_id}={value:.2f}")
        return exm_reco_paper__rec

    def entropy_paper_variant_buckets(self, exm_reco_paper__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PaperVariant."""
        if not exm_reco_paper__points:
            return {"entity": "PaperVariant", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        exm_reco_paper__lo, exm_reco_paper__hi = min(exm_reco_paper__points), max(exm_reco_paper__points)
        exm_reco_paper__span = (exm_reco_paper__hi - exm_reco_paper__lo) or 1.0
        exm_reco_paper__hist = [0] * bins
        for exm_reco_paper__p in exm_reco_paper__points:
            exm_reco_paper__bi = min(bins - 1, int(((exm_reco_paper__p - exm_reco_paper__lo) / exm_reco_paper__span) * bins))
            exm_reco_paper__hist[exm_reco_paper__bi] += 1
        exm_reco_paper__tot = float(len(exm_reco_paper__points))
        exm_reco_paper__ent = -sum((c / exm_reco_paper__tot) * math.log2(c / exm_reco_paper__tot) for c in exm_reco_paper__hist if c > 0)
        return {
            "entity": "PaperVariant",
            "bins": exm_reco_paper__hist,
            "entropy": round(exm_reco_paper__ent, 4),
        }

    def filter_paper_variant_above_reco(self, min_duration_min: float = 29.5) -> List[ExaminationsRestControllerPaperVariantRecord]:
        """Return PaperVariant records in rest_controller where duration_min_reco >= threshold."""
        return [r for r in self._exm_reco_paper__registry.values() if r.duration_min_reco >= min_duration_min]

    def export_paper_variant_snapshot_reco(self) -> str:
        """Serialize PaperVariant rest_controller registry state as JSON snapshot."""
        exm_reco_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_reco_stage,
                "duration_min": r.duration_min_reco,
                "score": r.compute_paper_variant_score_reco(),
            }
            for r in self._exm_reco_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "rest_controller", "entity": "PaperVariant", "rows": exm_reco_paper__rows}, indent=2)
