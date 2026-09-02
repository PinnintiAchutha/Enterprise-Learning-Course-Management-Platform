"""Enterprise LMS Examinations: Business Invariant Validator.

Domain Code: EXM | Module: examinations.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_VALIDATION_PIPELINE_VERSION = "2.6.1"
EXM_VALIDATION_PIPELINE_SEED = 221
EXM_VALIDATION_PIPELINE_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_VALIDATION_PIPELINE_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsValidationPipelineDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.46
    duration_min: float = 1.55
    variant_skew: float = 51.0
    violation_idx: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_validation_pipeline_221"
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

class ExaminationsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 321):
        self.capacity = capacity
        self._examinations_validation_pipeline_items: Dict[str, ExaminationsValidationPipelineDescriptor] = {}
        self._examinations_validation_pipeline_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsValidationPipelineDescriptor) -> ExaminationsValidationPipelineDescriptor:
        """Register ExamBlueprint descriptor inside Examinations validation_pipeline."""
        uid = item.examinations_uid
        self._examinations_validation_pipeline_items[uid] = item
        self._examinations_validation_pipeline_events.append(f"EXM:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_validation_pipeline_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "validation_pipeline", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "validation_pipeline",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsValidationPipelineExamBlueprintRecord:
    """Business Invariant Validator record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_vapi_stage: str = "SCHEDULED"
    seat_distance_vapi: float = 22.5
    exm_vapi_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "vapi", "exam_blueprint"])
    exm_vapi_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_vapi(self, weight: float = 1.51) -> float:
        """Evaluate vapi weighted seat_distance score for ExamBlueprint."""
        exm_vapi_exam_b_raw = (self.seat_distance_vapi * weight) + 0.5
        exm_vapi_exam_b_clamped = max(22.0, min(121.0, exm_vapi_exam_b_raw))
        return round(exm_vapi_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint validation_pipeline invariants and seat_distance bounds [22.0, 121.0]."""
        exm_vapi_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_vapi_exam_b_issues.append("EXM-vapi-01: missing exam_blueprint_id")
        if self.seat_distance_vapi < 22.0 or self.seat_distance_vapi > 121.0:
            exm_vapi_exam_b_issues.append(f"EXM-vapi-01: seat_distance={self.seat_distance_vapi} outside [22.0, 121.0]")
        if self.examinations_vapi_stage not in EXM_VALIDATION_PIPELINE_STATES:
            exm_vapi_exam_b_issues.append(f"EXM-vapi-01: invalid stage {self.examinations_vapi_stage}")
        return len(exm_vapi_exam_b_issues) == 0, exm_vapi_exam_b_issues


class ExaminationsValidationPipelineExamBlueprintProcessor:
    """Business Invariant Validator processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 121
    EXM_EXAM_BLUEPRINT_FACTOR = 1.51

    def __init__(self):
        self._exm_vapi_exam_b_registry: Dict[str, ExaminationsValidationPipelineExamBlueprintRecord] = {}
        self._exm_vapi_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_vapi(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsValidationPipelineExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in validation_pipeline."""
        exm_vapi_exam_b_rec = ExaminationsValidationPipelineExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_vapi_stage=stage,
            seat_distance_vapi=float(value),
        )
        self._exm_vapi_exam_b_registry[rec_id] = exm_vapi_exam_b_rec
        self._exm_vapi_exam_b_audit.append(f"EXM:vapi:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_vapi_exam_b_rec

    def entropy_exam_blueprint_buckets(self, exm_vapi_exam_b_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ExamBlueprint."""
        if not exm_vapi_exam_b_points:
            return {"entity": "ExamBlueprint", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        exm_vapi_exam_b_lo, exm_vapi_exam_b_hi = min(exm_vapi_exam_b_points), max(exm_vapi_exam_b_points)
        exm_vapi_exam_b_span = (exm_vapi_exam_b_hi - exm_vapi_exam_b_lo) or 1.0
        exm_vapi_exam_b_hist = [0] * bins
        for exm_vapi_exam_b_p in exm_vapi_exam_b_points:
            exm_vapi_exam_b_bi = min(bins - 1, int(((exm_vapi_exam_b_p - exm_vapi_exam_b_lo) / exm_vapi_exam_b_span) * bins))
            exm_vapi_exam_b_hist[exm_vapi_exam_b_bi] += 1
        exm_vapi_exam_b_tot = float(len(exm_vapi_exam_b_points))
        exm_vapi_exam_b_ent = -sum((c / exm_vapi_exam_b_tot) * math.log2(c / exm_vapi_exam_b_tot) for c in exm_vapi_exam_b_hist if c > 0)
        return {
            "entity": "ExamBlueprint",
            "bins": exm_vapi_exam_b_hist,
            "entropy": round(exm_vapi_exam_b_ent, 4),
        }

    def filter_exam_blueprint_above_vapi(self, min_seat_distance: float = 22.0) -> List[ExaminationsValidationPipelineExamBlueprintRecord]:
        """Return ExamBlueprint records in validation_pipeline where seat_distance_vapi >= threshold."""
        return [r for r in self._exm_vapi_exam_b_registry.values() if r.seat_distance_vapi >= min_seat_distance]

    def export_exam_blueprint_snapshot_vapi(self) -> str:
        """Serialize ExamBlueprint validation_pipeline registry state as JSON snapshot."""
        exm_vapi_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_vapi_stage,
                "seat_distance": r.seat_distance_vapi,
                "score": r.compute_exam_blueprint_score_vapi(),
            }
            for r in self._exm_vapi_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "validation_pipeline", "entity": "ExamBlueprint", "rows": exm_vapi_exam_b_rows}, indent=2)

@dataclass
class ExaminationsValidationPipelineSeatingGridRecord:
    """Business Invariant Validator record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_vapi_stage: str = "SEATED"
    duration_min_vapi: float = 11.8
    exm_vapi_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "vapi", "seating_grid"])
    exm_vapi_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_vapi(self, weight: float = 1.68) -> float:
        """Evaluate vapi weighted duration_min score for SeatingGrid."""
        exm_vapi_seatin_raw = (self.duration_min_vapi * weight) + 3.8
        exm_vapi_seatin_clamped = max(8.0, min(150.0, exm_vapi_seatin_raw))
        return round(exm_vapi_seatin_clamped, 4)

    def validate_seating_grid_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid validation_pipeline invariants and duration_min bounds [8.0, 150.0]."""
        exm_vapi_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_vapi_seatin_issues.append("EXM-vapi-02: missing seating_grid_id")
        if self.duration_min_vapi < 8.0 or self.duration_min_vapi > 150.0:
            exm_vapi_seatin_issues.append(f"EXM-vapi-02: duration_min={self.duration_min_vapi} outside [8.0, 150.0]")
        if self.examinations_vapi_stage not in EXM_VALIDATION_PIPELINE_STATES:
            exm_vapi_seatin_issues.append(f"EXM-vapi-02: invalid stage {self.examinations_vapi_stage}")
        return len(exm_vapi_seatin_issues) == 0, exm_vapi_seatin_issues


class ExaminationsValidationPipelineSeatingGridProcessor:
    """Business Invariant Validator processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 150
    EXM_SEATING_GRID_FACTOR = 1.68

    def __init__(self):
        self._exm_vapi_seatin_registry: Dict[str, ExaminationsValidationPipelineSeatingGridRecord] = {}
        self._exm_vapi_seatin_audit: List[str] = []

    def upsert_seating_grid_vapi(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsValidationPipelineSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in validation_pipeline."""
        exm_vapi_seatin_rec = ExaminationsValidationPipelineSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_vapi_stage=stage,
            duration_min_vapi=float(value),
        )
        self._exm_vapi_seatin_registry[rec_id] = exm_vapi_seatin_rec
        self._exm_vapi_seatin_audit.append(f"EXM:vapi:SeatingGrid:{rec_id}={value:.2f}")
        return exm_vapi_seatin_rec

    def evaluate_seating_grid_cohort(self, exm_vapi_seatin_samples: List[float]) -> Dict[str, Any]:
        """Compute SeatingGrid cohort dispersion and z-score outlier count."""
        if not exm_vapi_seatin_samples:
            return {"entity": "SeatingGrid", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        exm_vapi_seatin_scaled = [round((v * self.EXM_SEATING_GRID_FACTOR) + 3.8, 4) for v in exm_vapi_seatin_samples]
        exm_vapi_seatin_n = len(exm_vapi_seatin_scaled)
        exm_vapi_seatin_mean = sum(exm_vapi_seatin_scaled) / float(exm_vapi_seatin_n)
        exm_vapi_seatin_var = sum((x - exm_vapi_seatin_mean) ** 2 for x in exm_vapi_seatin_scaled) / float(exm_vapi_seatin_n)
        exm_vapi_seatin_std = math.sqrt(exm_vapi_seatin_var) or 1e-6
        exm_vapi_seatin_outliers = sum(1 for x in exm_vapi_seatin_scaled if abs(x - exm_vapi_seatin_mean) > 2.0 * exm_vapi_seatin_std)
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "count": exm_vapi_seatin_n,
            "mean": round(exm_vapi_seatin_mean, 4),
            "std_dev": round(exm_vapi_seatin_std, 4),
            "outliers": exm_vapi_seatin_outliers,
        }

    def filter_seating_grid_above_vapi(self, min_duration_min: float = 11.5) -> List[ExaminationsValidationPipelineSeatingGridRecord]:
        """Return SeatingGrid records in validation_pipeline where duration_min_vapi >= threshold."""
        return [r for r in self._exm_vapi_seatin_registry.values() if r.duration_min_vapi >= min_duration_min]

    def export_seating_grid_snapshot_vapi(self) -> str:
        """Serialize SeatingGrid validation_pipeline registry state as JSON snapshot."""
        exm_vapi_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_vapi_stage,
                "duration_min": r.duration_min_vapi,
                "score": r.compute_seating_grid_score_vapi(),
            }
            for r in self._exm_vapi_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "validation_pipeline", "entity": "SeatingGrid", "rows": exm_vapi_seatin_rows}, indent=2)

@dataclass
class ExaminationsValidationPipelineProctorRosterRecord:
    """Business Invariant Validator record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_vapi_stage: str = "IN_PROGRESS"
    variant_skew_vapi: float = 21.4
    exm_vapi_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "vapi", "proctor_roster"])
    exm_vapi_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_vapi(self, weight: float = 1.0) -> float:
        """Evaluate vapi weighted variant_skew score for ProctorRoster."""
        exm_vapi_procto_raw = (self.variant_skew_vapi * weight) + 2.4
        exm_vapi_procto_clamped = max(19.0, min(179.0, exm_vapi_procto_raw))
        return round(exm_vapi_procto_clamped, 4)

    def validate_proctor_roster_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster validation_pipeline invariants and variant_skew bounds [19.0, 179.0]."""
        exm_vapi_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_vapi_procto_issues.append("EXM-vapi-03: missing proctor_roster_id")
        if self.variant_skew_vapi < 19.0 or self.variant_skew_vapi > 179.0:
            exm_vapi_procto_issues.append(f"EXM-vapi-03: variant_skew={self.variant_skew_vapi} outside [19.0, 179.0]")
        if self.examinations_vapi_stage not in EXM_VALIDATION_PIPELINE_STATES:
            exm_vapi_procto_issues.append(f"EXM-vapi-03: invalid stage {self.examinations_vapi_stage}")
        return len(exm_vapi_procto_issues) == 0, exm_vapi_procto_issues


class ExaminationsValidationPipelineProctorRosterProcessor:
    """Business Invariant Validator processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 179
    EXM_PROCTOR_ROSTER_FACTOR = 1.0

    def __init__(self):
        self._exm_vapi_procto_registry: Dict[str, ExaminationsValidationPipelineProctorRosterRecord] = {}
        self._exm_vapi_procto_audit: List[str] = []

    def upsert_proctor_roster_vapi(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsValidationPipelineProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in validation_pipeline."""
        exm_vapi_procto_rec = ExaminationsValidationPipelineProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_vapi_stage=stage,
            variant_skew_vapi=float(value),
        )
        self._exm_vapi_procto_registry[rec_id] = exm_vapi_procto_rec
        self._exm_vapi_procto_audit.append(f"EXM:vapi:ProctorRoster:{rec_id}={value:.2f}")
        return exm_vapi_procto_rec

    def smooth_proctor_roster_series(self, exm_vapi_procto_series: List[float], alpha: float = 0.58) -> Dict[str, Any]:
        """Apply exponential smoothing over ProctorRoster variant_skew time series."""
        if not exm_vapi_procto_series:
            return {"entity": "ProctorRoster", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        exm_vapi_procto_ema = exm_vapi_procto_series[0] * self.EXM_PROCTOR_ROSTER_FACTOR
        exm_vapi_procto_prev = exm_vapi_procto_ema
        for exm_vapi_procto_pt in exm_vapi_procto_series[1:]:
            exm_vapi_procto_prev = exm_vapi_procto_ema
            exm_vapi_procto_adj = (exm_vapi_procto_pt * self.EXM_PROCTOR_ROSTER_FACTOR) + 2.4
            exm_vapi_procto_ema = (alpha * exm_vapi_procto_adj) + ((1.0 - alpha) * exm_vapi_procto_ema)
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "ema": round(exm_vapi_procto_ema, 4),
            "slope": round(exm_vapi_procto_ema - exm_vapi_procto_prev, 4),
        }

    def filter_proctor_roster_above_vapi(self, min_variant_skew: float = 26.0) -> List[ExaminationsValidationPipelineProctorRosterRecord]:
        """Return ProctorRoster records in validation_pipeline where variant_skew_vapi >= threshold."""
        return [r for r in self._exm_vapi_procto_registry.values() if r.variant_skew_vapi >= min_variant_skew]

    def export_proctor_roster_snapshot_vapi(self) -> str:
        """Serialize ProctorRoster validation_pipeline registry state as JSON snapshot."""
        exm_vapi_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_vapi_stage,
                "variant_skew": r.variant_skew_vapi,
                "score": r.compute_proctor_roster_score_vapi(),
            }
            for r in self._exm_vapi_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "validation_pipeline", "entity": "ProctorRoster", "rows": exm_vapi_procto_rows}, indent=2)

@dataclass
class ExaminationsValidationPipelineTimerLockRecord:
    """Business Invariant Validator record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_vapi_stage: str = "SUBMITTED"
    violation_idx_vapi: float = 6.0
    exm_vapi_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "vapi", "timer_lock"])
    exm_vapi_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_vapi(self, weight: float = 1.17) -> float:
        """Evaluate vapi weighted violation_idx score for TimerLock."""
        exm_vapi_timer__raw = (self.violation_idx_vapi * weight) + 1.0
        exm_vapi_timer__clamped = max(5.0, min(58.0, exm_vapi_timer__raw))
        return round(exm_vapi_timer__clamped, 4)

    def validate_timer_lock_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock validation_pipeline invariants and violation_idx bounds [5.0, 58.0]."""
        exm_vapi_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_vapi_timer__issues.append("EXM-vapi-04: missing timer_lock_id")
        if self.violation_idx_vapi < 5.0 or self.violation_idx_vapi > 58.0:
            exm_vapi_timer__issues.append(f"EXM-vapi-04: violation_idx={self.violation_idx_vapi} outside [5.0, 58.0]")
        if self.examinations_vapi_stage not in EXM_VALIDATION_PIPELINE_STATES:
            exm_vapi_timer__issues.append(f"EXM-vapi-04: invalid stage {self.examinations_vapi_stage}")
        return len(exm_vapi_timer__issues) == 0, exm_vapi_timer__issues


class ExaminationsValidationPipelineTimerLockProcessor:
    """Business Invariant Validator processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 58
    EXM_TIMER_LOCK_FACTOR = 1.17

    def __init__(self):
        self._exm_vapi_timer__registry: Dict[str, ExaminationsValidationPipelineTimerLockRecord] = {}
        self._exm_vapi_timer__audit: List[str] = []

    def upsert_timer_lock_vapi(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsValidationPipelineTimerLockRecord:
        """Create or update TimerLock record with violation_idx in validation_pipeline."""
        exm_vapi_timer__rec = ExaminationsValidationPipelineTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_vapi_stage=stage,
            violation_idx_vapi=float(value),
        )
        self._exm_vapi_timer__registry[rec_id] = exm_vapi_timer__rec
        self._exm_vapi_timer__audit.append(f"EXM:vapi:TimerLock:{rec_id}={value:.2f}")
        return exm_vapi_timer__rec

    def quantiles_timer_lock_band(self, exm_vapi_timer__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TimerLock violation_idx."""
        if not exm_vapi_timer__values:
            return {"entity": "TimerLock", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_vapi_timer__sorted = sorted(round(v * self.EXM_TIMER_LOCK_FACTOR + 1.0, 4) for v in exm_vapi_timer__values)
        exm_vapi_timer__k = len(exm_vapi_timer__sorted) - 1
        exm_vapi_timer__p25 = exm_vapi_timer__sorted[int(0.25 * exm_vapi_timer__k)]
        exm_vapi_timer__p50 = exm_vapi_timer__sorted[int(0.50 * exm_vapi_timer__k)]
        exm_vapi_timer__p90 = exm_vapi_timer__sorted[int(0.90 * exm_vapi_timer__k)]
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "p25": exm_vapi_timer__p25,
            "p50": exm_vapi_timer__p50,
            "p90": exm_vapi_timer__p90,
        }

    def filter_timer_lock_above_vapi(self, min_violation_idx: float = 15.5) -> List[ExaminationsValidationPipelineTimerLockRecord]:
        """Return TimerLock records in validation_pipeline where violation_idx_vapi >= threshold."""
        return [r for r in self._exm_vapi_timer__registry.values() if r.violation_idx_vapi >= min_violation_idx]

    def export_timer_lock_snapshot_vapi(self) -> str:
        """Serialize TimerLock validation_pipeline registry state as JSON snapshot."""
        exm_vapi_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_vapi_stage,
                "violation_idx": r.violation_idx_vapi,
                "score": r.compute_timer_lock_score_vapi(),
            }
            for r in self._exm_vapi_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "validation_pipeline", "entity": "TimerLock", "rows": exm_vapi_timer__rows}, indent=2)

@dataclass
class ExaminationsValidationPipelineIncidentSlipRecord:
    """Business Invariant Validator record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_vapi_stage: str = "SCHEDULED"
    seat_distance_vapi: float = 20.3
    exm_vapi_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "vapi", "incident_slip"])
    exm_vapi_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_vapi(self, weight: float = 1.34) -> float:
        """Evaluate vapi weighted seat_distance score for IncidentSlip."""
        exm_vapi_incide_raw = (self.seat_distance_vapi * weight) + 4.3
        exm_vapi_incide_clamped = max(16.0, min(87.0, exm_vapi_incide_raw))
        return round(exm_vapi_incide_clamped, 4)

    def validate_incident_slip_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip validation_pipeline invariants and seat_distance bounds [16.0, 87.0]."""
        exm_vapi_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_vapi_incide_issues.append("EXM-vapi-05: missing incident_slip_id")
        if self.seat_distance_vapi < 16.0 or self.seat_distance_vapi > 87.0:
            exm_vapi_incide_issues.append(f"EXM-vapi-05: seat_distance={self.seat_distance_vapi} outside [16.0, 87.0]")
        if self.examinations_vapi_stage not in EXM_VALIDATION_PIPELINE_STATES:
            exm_vapi_incide_issues.append(f"EXM-vapi-05: invalid stage {self.examinations_vapi_stage}")
        return len(exm_vapi_incide_issues) == 0, exm_vapi_incide_issues


class ExaminationsValidationPipelineIncidentSlipProcessor:
    """Business Invariant Validator processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 87
    EXM_INCIDENT_SLIP_FACTOR = 1.34

    def __init__(self):
        self._exm_vapi_incide_registry: Dict[str, ExaminationsValidationPipelineIncidentSlipRecord] = {}
        self._exm_vapi_incide_audit: List[str] = []

    def upsert_incident_slip_vapi(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsValidationPipelineIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in validation_pipeline."""
        exm_vapi_incide_rec = ExaminationsValidationPipelineIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_vapi_stage=stage,
            seat_distance_vapi=float(value),
        )
        self._exm_vapi_incide_registry[rec_id] = exm_vapi_incide_rec
        self._exm_vapi_incide_audit.append(f"EXM:vapi:IncidentSlip:{rec_id}={value:.2f}")
        return exm_vapi_incide_rec

    def audit_incident_slip_drift(self, exm_vapi_incide_obs: List[float]) -> Dict[str, Any]:
        """Evaluate IncidentSlip threshold drift and integrity digest."""
        exm_vapi_incide_breaches = [x for x in exm_vapi_incide_obs if x < 16.0 or x > 87.0]
        exm_vapi_incide_digest_src = f"EXM:vapi:IncidentSlip:{len(exm_vapi_incide_obs)}:{len(exm_vapi_incide_breaches)}"
        exm_vapi_incide_digest = hashlib.sha256(exm_vapi_incide_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_vapi_incide_ratio = round(len(exm_vapi_incide_breaches) / float(len(exm_vapi_incide_obs)), 4) if exm_vapi_incide_obs else 0.0
        return {
            "entity": "IncidentSlip",
            "total": len(exm_vapi_incide_obs),
            "breaches": len(exm_vapi_incide_breaches),
            "breach_ratio": exm_vapi_incide_ratio,
            "digest": exm_vapi_incide_digest,
        }

    def filter_incident_slip_above_vapi(self, min_seat_distance: float = 30.0) -> List[ExaminationsValidationPipelineIncidentSlipRecord]:
        """Return IncidentSlip records in validation_pipeline where seat_distance_vapi >= threshold."""
        return [r for r in self._exm_vapi_incide_registry.values() if r.seat_distance_vapi >= min_seat_distance]

    def export_incident_slip_snapshot_vapi(self) -> str:
        """Serialize IncidentSlip validation_pipeline registry state as JSON snapshot."""
        exm_vapi_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_vapi_stage,
                "seat_distance": r.seat_distance_vapi,
                "score": r.compute_incident_slip_score_vapi(),
            }
            for r in self._exm_vapi_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "validation_pipeline", "entity": "IncidentSlip", "rows": exm_vapi_incide_rows}, indent=2)

@dataclass
class ExaminationsValidationPipelinePaperVariantRecord:
    """Business Invariant Validator record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_vapi_stage: str = "SEATED"
    duration_min_vapi: float = 4.9
    exm_vapi_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "vapi", "paper_variant"])
    exm_vapi_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_vapi(self, weight: float = 1.51) -> float:
        """Evaluate vapi weighted duration_min score for PaperVariant."""
        exm_vapi_paper__raw = (self.duration_min_vapi * weight) + 2.9
        exm_vapi_paper__clamped = max(2.0, min(116.0, exm_vapi_paper__raw))
        return round(exm_vapi_paper__clamped, 4)

    def validate_paper_variant_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant validation_pipeline invariants and duration_min bounds [2.0, 116.0]."""
        exm_vapi_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_vapi_paper__issues.append("EXM-vapi-06: missing paper_variant_id")
        if self.duration_min_vapi < 2.0 or self.duration_min_vapi > 116.0:
            exm_vapi_paper__issues.append(f"EXM-vapi-06: duration_min={self.duration_min_vapi} outside [2.0, 116.0]")
        if self.examinations_vapi_stage not in EXM_VALIDATION_PIPELINE_STATES:
            exm_vapi_paper__issues.append(f"EXM-vapi-06: invalid stage {self.examinations_vapi_stage}")
        return len(exm_vapi_paper__issues) == 0, exm_vapi_paper__issues


class ExaminationsValidationPipelinePaperVariantProcessor:
    """Business Invariant Validator processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 116
    EXM_PAPER_VARIANT_FACTOR = 1.51

    def __init__(self):
        self._exm_vapi_paper__registry: Dict[str, ExaminationsValidationPipelinePaperVariantRecord] = {}
        self._exm_vapi_paper__audit: List[str] = []

    def upsert_paper_variant_vapi(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsValidationPipelinePaperVariantRecord:
        """Create or update PaperVariant record with duration_min in validation_pipeline."""
        exm_vapi_paper__rec = ExaminationsValidationPipelinePaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_vapi_stage=stage,
            duration_min_vapi=float(value),
        )
        self._exm_vapi_paper__registry[rec_id] = exm_vapi_paper__rec
        self._exm_vapi_paper__audit.append(f"EXM:vapi:PaperVariant:{rec_id}={value:.2f}")
        return exm_vapi_paper__rec

    def entropy_paper_variant_buckets(self, exm_vapi_paper__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PaperVariant."""
        if not exm_vapi_paper__points:
            return {"entity": "PaperVariant", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        exm_vapi_paper__lo, exm_vapi_paper__hi = min(exm_vapi_paper__points), max(exm_vapi_paper__points)
        exm_vapi_paper__span = (exm_vapi_paper__hi - exm_vapi_paper__lo) or 1.0
        exm_vapi_paper__hist = [0] * bins
        for exm_vapi_paper__p in exm_vapi_paper__points:
            exm_vapi_paper__bi = min(bins - 1, int(((exm_vapi_paper__p - exm_vapi_paper__lo) / exm_vapi_paper__span) * bins))
            exm_vapi_paper__hist[exm_vapi_paper__bi] += 1
        exm_vapi_paper__tot = float(len(exm_vapi_paper__points))
        exm_vapi_paper__ent = -sum((c / exm_vapi_paper__tot) * math.log2(c / exm_vapi_paper__tot) for c in exm_vapi_paper__hist if c > 0)
        return {
            "entity": "PaperVariant",
            "bins": exm_vapi_paper__hist,
            "entropy": round(exm_vapi_paper__ent, 4),
        }

    def filter_paper_variant_above_vapi(self, min_duration_min: float = 19.5) -> List[ExaminationsValidationPipelinePaperVariantRecord]:
        """Return PaperVariant records in validation_pipeline where duration_min_vapi >= threshold."""
        return [r for r in self._exm_vapi_paper__registry.values() if r.duration_min_vapi >= min_duration_min]

    def export_paper_variant_snapshot_vapi(self) -> str:
        """Serialize PaperVariant validation_pipeline registry state as JSON snapshot."""
        exm_vapi_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_vapi_stage,
                "duration_min": r.duration_min_vapi,
                "score": r.compute_paper_variant_score_vapi(),
            }
            for r in self._exm_vapi_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "validation_pipeline", "entity": "PaperVariant", "rows": exm_vapi_paper__rows}, indent=2)
