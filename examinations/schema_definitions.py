"""Enterprise LMS Examinations: Entity Schema & Type Annotations.

Domain Code: EXM | Module: examinations.schema_definitions
Implements dataclass schemas, field constraints, and typed JSON serialization for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_SCHEMA_DEFINITIONS_VERSION = "2.6.3"
EXM_SCHEMA_DEFINITIONS_SEED = 193
EXM_SCHEMA_DEFINITIONS_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_SCHEMA_DEFINITIONS_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsSchemaDefinitionsDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.68
    duration_min: float = 1.65
    variant_skew: float = 23.0
    violation_idx: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "schema_definitions"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_schema_definitions_193"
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

class ExaminationsSchemaDefinitionsService:
    """Specialized Entity Schema & Type Annotations controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 293):
        self.capacity = capacity
        self._examinations_schema_definitions_items: Dict[str, ExaminationsSchemaDefinitionsDescriptor] = {}
        self._examinations_schema_definitions_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsSchemaDefinitionsDescriptor) -> ExaminationsSchemaDefinitionsDescriptor:
        """Register ExamBlueprint descriptor inside Examinations schema_definitions."""
        uid = item.examinations_uid
        self._examinations_schema_definitions_items[uid] = item
        self._examinations_schema_definitions_events.append(f"EXM:SCHEMA_DEFINITIONS:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_schema_definitions_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "schema_definitions", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "schema_definitions",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsSchemaDefinitionsExamBlueprintRecord:
    """Entity Schema & Type Annotations record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_scde_stage: str = "SCHEDULED"
    seat_distance_scde: float = 20.5
    exm_scde_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "scde", "exam_blueprint"])
    exm_scde_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_scde(self, weight: float = 1.23) -> float:
        """Evaluate scde weighted seat_distance score for ExamBlueprint."""
        exm_scde_exam_b_raw = (self.seat_distance_scde * weight) + 1.5
        exm_scde_exam_b_clamped = max(19.0, min(93.0, exm_scde_exam_b_raw))
        return round(exm_scde_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint schema_definitions invariants and seat_distance bounds [19.0, 93.0]."""
        exm_scde_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_scde_exam_b_issues.append("EXM-scde-01: missing exam_blueprint_id")
        if self.seat_distance_scde < 19.0 or self.seat_distance_scde > 93.0:
            exm_scde_exam_b_issues.append(f"EXM-scde-01: seat_distance={self.seat_distance_scde} outside [19.0, 93.0]")
        if self.examinations_scde_stage not in EXM_SCHEMA_DEFINITIONS_STATES:
            exm_scde_exam_b_issues.append(f"EXM-scde-01: invalid stage {self.examinations_scde_stage}")
        return len(exm_scde_exam_b_issues) == 0, exm_scde_exam_b_issues


class ExaminationsSchemaDefinitionsExamBlueprintProcessor:
    """Entity Schema & Type Annotations processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 93
    EXM_EXAM_BLUEPRINT_FACTOR = 1.23

    def __init__(self):
        self._exm_scde_exam_b_registry: Dict[str, ExaminationsSchemaDefinitionsExamBlueprintRecord] = {}
        self._exm_scde_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_scde(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsSchemaDefinitionsExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in schema_definitions."""
        exm_scde_exam_b_rec = ExaminationsSchemaDefinitionsExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_scde_stage=stage,
            seat_distance_scde=float(value),
        )
        self._exm_scde_exam_b_registry[rec_id] = exm_scde_exam_b_rec
        self._exm_scde_exam_b_audit.append(f"EXM:scde:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_scde_exam_b_rec

    def evaluate_exam_blueprint_cohort(self, exm_scde_exam_b_samples: List[float]) -> Dict[str, Any]:
        """Compute ExamBlueprint cohort dispersion and z-score outlier count."""
        if not exm_scde_exam_b_samples:
            return {"entity": "ExamBlueprint", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        exm_scde_exam_b_scaled = [round((v * self.EXM_EXAM_BLUEPRINT_FACTOR) + 1.5, 4) for v in exm_scde_exam_b_samples]
        exm_scde_exam_b_n = len(exm_scde_exam_b_scaled)
        exm_scde_exam_b_mean = sum(exm_scde_exam_b_scaled) / float(exm_scde_exam_b_n)
        exm_scde_exam_b_var = sum((x - exm_scde_exam_b_mean) ** 2 for x in exm_scde_exam_b_scaled) / float(exm_scde_exam_b_n)
        exm_scde_exam_b_std = math.sqrt(exm_scde_exam_b_var) or 1e-6
        exm_scde_exam_b_outliers = sum(1 for x in exm_scde_exam_b_scaled if abs(x - exm_scde_exam_b_mean) > 2.0 * exm_scde_exam_b_std)
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "count": exm_scde_exam_b_n,
            "mean": round(exm_scde_exam_b_mean, 4),
            "std_dev": round(exm_scde_exam_b_std, 4),
            "outliers": exm_scde_exam_b_outliers,
        }

    def filter_exam_blueprint_above_scde(self, min_seat_distance: float = 19.0) -> List[ExaminationsSchemaDefinitionsExamBlueprintRecord]:
        """Return ExamBlueprint records in schema_definitions where seat_distance_scde >= threshold."""
        return [r for r in self._exm_scde_exam_b_registry.values() if r.seat_distance_scde >= min_seat_distance]

    def export_exam_blueprint_snapshot_scde(self) -> str:
        """Serialize ExamBlueprint schema_definitions registry state as JSON snapshot."""
        exm_scde_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_scde_stage,
                "seat_distance": r.seat_distance_scde,
                "score": r.compute_exam_blueprint_score_scde(),
            }
            for r in self._exm_scde_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "schema_definitions", "entity": "ExamBlueprint", "rows": exm_scde_exam_b_rows}, indent=2)

@dataclass
class ExaminationsSchemaDefinitionsSeatingGridRecord:
    """Entity Schema & Type Annotations record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_scde_stage: str = "SEATED"
    duration_min_scde: float = 7.0
    exm_scde_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "scde", "seating_grid"])
    exm_scde_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_scde(self, weight: float = 1.4) -> float:
        """Evaluate scde weighted duration_min score for SeatingGrid."""
        exm_scde_seatin_raw = (self.duration_min_scde * weight) + 2.0
        exm_scde_seatin_clamped = max(5.0, min(122.0, exm_scde_seatin_raw))
        return round(exm_scde_seatin_clamped, 4)

    def validate_seating_grid_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid schema_definitions invariants and duration_min bounds [5.0, 122.0]."""
        exm_scde_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_scde_seatin_issues.append("EXM-scde-02: missing seating_grid_id")
        if self.duration_min_scde < 5.0 or self.duration_min_scde > 122.0:
            exm_scde_seatin_issues.append(f"EXM-scde-02: duration_min={self.duration_min_scde} outside [5.0, 122.0]")
        if self.examinations_scde_stage not in EXM_SCHEMA_DEFINITIONS_STATES:
            exm_scde_seatin_issues.append(f"EXM-scde-02: invalid stage {self.examinations_scde_stage}")
        return len(exm_scde_seatin_issues) == 0, exm_scde_seatin_issues


class ExaminationsSchemaDefinitionsSeatingGridProcessor:
    """Entity Schema & Type Annotations processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 122
    EXM_SEATING_GRID_FACTOR = 1.4

    def __init__(self):
        self._exm_scde_seatin_registry: Dict[str, ExaminationsSchemaDefinitionsSeatingGridRecord] = {}
        self._exm_scde_seatin_audit: List[str] = []

    def upsert_seating_grid_scde(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsSchemaDefinitionsSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in schema_definitions."""
        exm_scde_seatin_rec = ExaminationsSchemaDefinitionsSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_scde_stage=stage,
            duration_min_scde=float(value),
        )
        self._exm_scde_seatin_registry[rec_id] = exm_scde_seatin_rec
        self._exm_scde_seatin_audit.append(f"EXM:scde:SeatingGrid:{rec_id}={value:.2f}")
        return exm_scde_seatin_rec

    def smooth_seating_grid_series(self, exm_scde_seatin_series: List[float], alpha: float = 0.29) -> Dict[str, Any]:
        """Apply exponential smoothing over SeatingGrid duration_min time series."""
        if not exm_scde_seatin_series:
            return {"entity": "SeatingGrid", "mode": "ema_scde", "ema": 0.0, "slope": 0.0}
        exm_scde_seatin_ema = exm_scde_seatin_series[0] * self.EXM_SEATING_GRID_FACTOR
        exm_scde_seatin_prev = exm_scde_seatin_ema
        for exm_scde_seatin_pt in exm_scde_seatin_series[1:]:
            exm_scde_seatin_prev = exm_scde_seatin_ema
            exm_scde_seatin_adj = (exm_scde_seatin_pt * self.EXM_SEATING_GRID_FACTOR) + 2.0
            exm_scde_seatin_ema = (alpha * exm_scde_seatin_adj) + ((1.0 - alpha) * exm_scde_seatin_ema)
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "ema": round(exm_scde_seatin_ema, 4),
            "slope": round(exm_scde_seatin_ema - exm_scde_seatin_prev, 4),
        }

    def filter_seating_grid_above_scde(self, min_duration_min: float = 8.5) -> List[ExaminationsSchemaDefinitionsSeatingGridRecord]:
        """Return SeatingGrid records in schema_definitions where duration_min_scde >= threshold."""
        return [r for r in self._exm_scde_seatin_registry.values() if r.duration_min_scde >= min_duration_min]

    def export_seating_grid_snapshot_scde(self) -> str:
        """Serialize SeatingGrid schema_definitions registry state as JSON snapshot."""
        exm_scde_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_scde_stage,
                "duration_min": r.duration_min_scde,
                "score": r.compute_seating_grid_score_scde(),
            }
            for r in self._exm_scde_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "schema_definitions", "entity": "SeatingGrid", "rows": exm_scde_seatin_rows}, indent=2)

@dataclass
class ExaminationsSchemaDefinitionsProctorRosterRecord:
    """Entity Schema & Type Annotations record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_scde_stage: str = "IN_PROGRESS"
    variant_skew_scde: float = 18.5
    exm_scde_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "scde", "proctor_roster"])
    exm_scde_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_scde(self, weight: float = 1.57) -> float:
        """Evaluate scde weighted variant_skew score for ProctorRoster."""
        exm_scde_procto_raw = (self.variant_skew_scde * weight) + 2.5
        exm_scde_procto_clamped = max(16.0, min(151.0, exm_scde_procto_raw))
        return round(exm_scde_procto_clamped, 4)

    def validate_proctor_roster_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster schema_definitions invariants and variant_skew bounds [16.0, 151.0]."""
        exm_scde_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_scde_procto_issues.append("EXM-scde-03: missing proctor_roster_id")
        if self.variant_skew_scde < 16.0 or self.variant_skew_scde > 151.0:
            exm_scde_procto_issues.append(f"EXM-scde-03: variant_skew={self.variant_skew_scde} outside [16.0, 151.0]")
        if self.examinations_scde_stage not in EXM_SCHEMA_DEFINITIONS_STATES:
            exm_scde_procto_issues.append(f"EXM-scde-03: invalid stage {self.examinations_scde_stage}")
        return len(exm_scde_procto_issues) == 0, exm_scde_procto_issues


class ExaminationsSchemaDefinitionsProctorRosterProcessor:
    """Entity Schema & Type Annotations processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 151
    EXM_PROCTOR_ROSTER_FACTOR = 1.57

    def __init__(self):
        self._exm_scde_procto_registry: Dict[str, ExaminationsSchemaDefinitionsProctorRosterRecord] = {}
        self._exm_scde_procto_audit: List[str] = []

    def upsert_proctor_roster_scde(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsSchemaDefinitionsProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in schema_definitions."""
        exm_scde_procto_rec = ExaminationsSchemaDefinitionsProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_scde_stage=stage,
            variant_skew_scde=float(value),
        )
        self._exm_scde_procto_registry[rec_id] = exm_scde_procto_rec
        self._exm_scde_procto_audit.append(f"EXM:scde:ProctorRoster:{rec_id}={value:.2f}")
        return exm_scde_procto_rec

    def quantiles_proctor_roster_band(self, exm_scde_procto_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ProctorRoster variant_skew."""
        if not exm_scde_procto_values:
            return {"entity": "ProctorRoster", "mode": "quantile_scde", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_scde_procto_sorted = sorted(round(v * self.EXM_PROCTOR_ROSTER_FACTOR + 2.5, 4) for v in exm_scde_procto_values)
        exm_scde_procto_k = len(exm_scde_procto_sorted) - 1
        exm_scde_procto_p25 = exm_scde_procto_sorted[int(0.25 * exm_scde_procto_k)]
        exm_scde_procto_p50 = exm_scde_procto_sorted[int(0.50 * exm_scde_procto_k)]
        exm_scde_procto_p90 = exm_scde_procto_sorted[int(0.90 * exm_scde_procto_k)]
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "p25": exm_scde_procto_p25,
            "p50": exm_scde_procto_p50,
            "p90": exm_scde_procto_p90,
        }

    def filter_proctor_roster_above_scde(self, min_variant_skew: float = 23.0) -> List[ExaminationsSchemaDefinitionsProctorRosterRecord]:
        """Return ProctorRoster records in schema_definitions where variant_skew_scde >= threshold."""
        return [r for r in self._exm_scde_procto_registry.values() if r.variant_skew_scde >= min_variant_skew]

    def export_proctor_roster_snapshot_scde(self) -> str:
        """Serialize ProctorRoster schema_definitions registry state as JSON snapshot."""
        exm_scde_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_scde_stage,
                "variant_skew": r.variant_skew_scde,
                "score": r.compute_proctor_roster_score_scde(),
            }
            for r in self._exm_scde_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "schema_definitions", "entity": "ProctorRoster", "rows": exm_scde_procto_rows}, indent=2)

@dataclass
class ExaminationsSchemaDefinitionsTimerLockRecord:
    """Entity Schema & Type Annotations record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_scde_stage: str = "SUBMITTED"
    violation_idx_scde: float = 5.0
    exm_scde_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "scde", "timer_lock"])
    exm_scde_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_scde(self, weight: float = 1.74) -> float:
        """Evaluate scde weighted violation_idx score for TimerLock."""
        exm_scde_timer__raw = (self.violation_idx_scde * weight) + 3.0
        exm_scde_timer__clamped = max(2.0, min(180.0, exm_scde_timer__raw))
        return round(exm_scde_timer__clamped, 4)

    def validate_timer_lock_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock schema_definitions invariants and violation_idx bounds [2.0, 180.0]."""
        exm_scde_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_scde_timer__issues.append("EXM-scde-04: missing timer_lock_id")
        if self.violation_idx_scde < 2.0 or self.violation_idx_scde > 180.0:
            exm_scde_timer__issues.append(f"EXM-scde-04: violation_idx={self.violation_idx_scde} outside [2.0, 180.0]")
        if self.examinations_scde_stage not in EXM_SCHEMA_DEFINITIONS_STATES:
            exm_scde_timer__issues.append(f"EXM-scde-04: invalid stage {self.examinations_scde_stage}")
        return len(exm_scde_timer__issues) == 0, exm_scde_timer__issues


class ExaminationsSchemaDefinitionsTimerLockProcessor:
    """Entity Schema & Type Annotations processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 180
    EXM_TIMER_LOCK_FACTOR = 1.74

    def __init__(self):
        self._exm_scde_timer__registry: Dict[str, ExaminationsSchemaDefinitionsTimerLockRecord] = {}
        self._exm_scde_timer__audit: List[str] = []

    def upsert_timer_lock_scde(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsSchemaDefinitionsTimerLockRecord:
        """Create or update TimerLock record with violation_idx in schema_definitions."""
        exm_scde_timer__rec = ExaminationsSchemaDefinitionsTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_scde_stage=stage,
            violation_idx_scde=float(value),
        )
        self._exm_scde_timer__registry[rec_id] = exm_scde_timer__rec
        self._exm_scde_timer__audit.append(f"EXM:scde:TimerLock:{rec_id}={value:.2f}")
        return exm_scde_timer__rec

    def audit_timer_lock_drift(self, exm_scde_timer__obs: List[float]) -> Dict[str, Any]:
        """Evaluate TimerLock threshold drift and integrity digest."""
        exm_scde_timer__breaches = [x for x in exm_scde_timer__obs if x < 2.0 or x > 180.0]
        exm_scde_timer__digest_src = f"EXM:scde:TimerLock:{len(exm_scde_timer__obs)}:{len(exm_scde_timer__breaches)}"
        exm_scde_timer__digest = hashlib.sha256(exm_scde_timer__digest_src.encode("utf-8")).hexdigest()[:16]
        exm_scde_timer__ratio = round(len(exm_scde_timer__breaches) / float(len(exm_scde_timer__obs)), 4) if exm_scde_timer__obs else 0.0
        return {
            "entity": "TimerLock",
            "total": len(exm_scde_timer__obs),
            "breaches": len(exm_scde_timer__breaches),
            "breach_ratio": exm_scde_timer__ratio,
            "digest": exm_scde_timer__digest,
        }

    def filter_timer_lock_above_scde(self, min_violation_idx: float = 12.5) -> List[ExaminationsSchemaDefinitionsTimerLockRecord]:
        """Return TimerLock records in schema_definitions where violation_idx_scde >= threshold."""
        return [r for r in self._exm_scde_timer__registry.values() if r.violation_idx_scde >= min_violation_idx]

    def export_timer_lock_snapshot_scde(self) -> str:
        """Serialize TimerLock schema_definitions registry state as JSON snapshot."""
        exm_scde_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_scde_stage,
                "violation_idx": r.violation_idx_scde,
                "score": r.compute_timer_lock_score_scde(),
            }
            for r in self._exm_scde_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "schema_definitions", "entity": "TimerLock", "rows": exm_scde_timer__rows}, indent=2)

@dataclass
class ExaminationsSchemaDefinitionsIncidentSlipRecord:
    """Entity Schema & Type Annotations record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_scde_stage: str = "SCHEDULED"
    seat_distance_scde: float = 16.5
    exm_scde_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "scde", "incident_slip"])
    exm_scde_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_scde(self, weight: float = 1.06) -> float:
        """Evaluate scde weighted seat_distance score for IncidentSlip."""
        exm_scde_incide_raw = (self.seat_distance_scde * weight) + 3.5
        exm_scde_incide_clamped = max(13.0, min(59.0, exm_scde_incide_raw))
        return round(exm_scde_incide_clamped, 4)

    def validate_incident_slip_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip schema_definitions invariants and seat_distance bounds [13.0, 59.0]."""
        exm_scde_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_scde_incide_issues.append("EXM-scde-05: missing incident_slip_id")
        if self.seat_distance_scde < 13.0 or self.seat_distance_scde > 59.0:
            exm_scde_incide_issues.append(f"EXM-scde-05: seat_distance={self.seat_distance_scde} outside [13.0, 59.0]")
        if self.examinations_scde_stage not in EXM_SCHEMA_DEFINITIONS_STATES:
            exm_scde_incide_issues.append(f"EXM-scde-05: invalid stage {self.examinations_scde_stage}")
        return len(exm_scde_incide_issues) == 0, exm_scde_incide_issues


class ExaminationsSchemaDefinitionsIncidentSlipProcessor:
    """Entity Schema & Type Annotations processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 59
    EXM_INCIDENT_SLIP_FACTOR = 1.06

    def __init__(self):
        self._exm_scde_incide_registry: Dict[str, ExaminationsSchemaDefinitionsIncidentSlipRecord] = {}
        self._exm_scde_incide_audit: List[str] = []

    def upsert_incident_slip_scde(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsSchemaDefinitionsIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in schema_definitions."""
        exm_scde_incide_rec = ExaminationsSchemaDefinitionsIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_scde_stage=stage,
            seat_distance_scde=float(value),
        )
        self._exm_scde_incide_registry[rec_id] = exm_scde_incide_rec
        self._exm_scde_incide_audit.append(f"EXM:scde:IncidentSlip:{rec_id}={value:.2f}")
        return exm_scde_incide_rec

    def entropy_incident_slip_buckets(self, exm_scde_incide_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for IncidentSlip."""
        if not exm_scde_incide_points:
            return {"entity": "IncidentSlip", "mode": "entropy_scde", "entropy": 0.0, "bins": bins}
        exm_scde_incide_lo, exm_scde_incide_hi = min(exm_scde_incide_points), max(exm_scde_incide_points)
        exm_scde_incide_span = (exm_scde_incide_hi - exm_scde_incide_lo) or 1.0
        exm_scde_incide_hist = [0] * bins
        for exm_scde_incide_p in exm_scde_incide_points:
            exm_scde_incide_bi = min(bins - 1, int(((exm_scde_incide_p - exm_scde_incide_lo) / exm_scde_incide_span) * bins))
            exm_scde_incide_hist[exm_scde_incide_bi] += 1
        exm_scde_incide_tot = float(len(exm_scde_incide_points))
        exm_scde_incide_ent = -sum((c / exm_scde_incide_tot) * math.log2(c / exm_scde_incide_tot) for c in exm_scde_incide_hist if c > 0)
        return {
            "entity": "IncidentSlip",
            "bins": exm_scde_incide_hist,
            "entropy": round(exm_scde_incide_ent, 4),
        }

    def filter_incident_slip_above_scde(self, min_seat_distance: float = 27.0) -> List[ExaminationsSchemaDefinitionsIncidentSlipRecord]:
        """Return IncidentSlip records in schema_definitions where seat_distance_scde >= threshold."""
        return [r for r in self._exm_scde_incide_registry.values() if r.seat_distance_scde >= min_seat_distance]

    def export_incident_slip_snapshot_scde(self) -> str:
        """Serialize IncidentSlip schema_definitions registry state as JSON snapshot."""
        exm_scde_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_scde_stage,
                "seat_distance": r.seat_distance_scde,
                "score": r.compute_incident_slip_score_scde(),
            }
            for r in self._exm_scde_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "schema_definitions", "entity": "IncidentSlip", "rows": exm_scde_incide_rows}, indent=2)

@dataclass
class ExaminationsSchemaDefinitionsPaperVariantRecord:
    """Entity Schema & Type Annotations record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_scde_stage: str = "SEATED"
    duration_min_scde: float = 28.0
    exm_scde_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "scde", "paper_variant"])
    exm_scde_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_scde(self, weight: float = 1.23) -> float:
        """Evaluate scde weighted duration_min score for PaperVariant."""
        exm_scde_paper__raw = (self.duration_min_scde * weight) + 4.0
        exm_scde_paper__clamped = max(24.0, min(88.0, exm_scde_paper__raw))
        return round(exm_scde_paper__clamped, 4)

    def validate_paper_variant_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant schema_definitions invariants and duration_min bounds [24.0, 88.0]."""
        exm_scde_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_scde_paper__issues.append("EXM-scde-06: missing paper_variant_id")
        if self.duration_min_scde < 24.0 or self.duration_min_scde > 88.0:
            exm_scde_paper__issues.append(f"EXM-scde-06: duration_min={self.duration_min_scde} outside [24.0, 88.0]")
        if self.examinations_scde_stage not in EXM_SCHEMA_DEFINITIONS_STATES:
            exm_scde_paper__issues.append(f"EXM-scde-06: invalid stage {self.examinations_scde_stage}")
        return len(exm_scde_paper__issues) == 0, exm_scde_paper__issues


class ExaminationsSchemaDefinitionsPaperVariantProcessor:
    """Entity Schema & Type Annotations processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 88
    EXM_PAPER_VARIANT_FACTOR = 1.23

    def __init__(self):
        self._exm_scde_paper__registry: Dict[str, ExaminationsSchemaDefinitionsPaperVariantRecord] = {}
        self._exm_scde_paper__audit: List[str] = []

    def upsert_paper_variant_scde(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsSchemaDefinitionsPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in schema_definitions."""
        exm_scde_paper__rec = ExaminationsSchemaDefinitionsPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_scde_stage=stage,
            duration_min_scde=float(value),
        )
        self._exm_scde_paper__registry[rec_id] = exm_scde_paper__rec
        self._exm_scde_paper__audit.append(f"EXM:scde:PaperVariant:{rec_id}={value:.2f}")
        return exm_scde_paper__rec

    def evaluate_paper_variant_cohort(self, exm_scde_paper__samples: List[float]) -> Dict[str, Any]:
        """Compute PaperVariant cohort dispersion and z-score outlier count."""
        if not exm_scde_paper__samples:
            return {"entity": "PaperVariant", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        exm_scde_paper__scaled = [round((v * self.EXM_PAPER_VARIANT_FACTOR) + 4.0, 4) for v in exm_scde_paper__samples]
        exm_scde_paper__n = len(exm_scde_paper__scaled)
        exm_scde_paper__mean = sum(exm_scde_paper__scaled) / float(exm_scde_paper__n)
        exm_scde_paper__var = sum((x - exm_scde_paper__mean) ** 2 for x in exm_scde_paper__scaled) / float(exm_scde_paper__n)
        exm_scde_paper__std = math.sqrt(exm_scde_paper__var) or 1e-6
        exm_scde_paper__outliers = sum(1 for x in exm_scde_paper__scaled if abs(x - exm_scde_paper__mean) > 2.0 * exm_scde_paper__std)
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "count": exm_scde_paper__n,
            "mean": round(exm_scde_paper__mean, 4),
            "std_dev": round(exm_scde_paper__std, 4),
            "outliers": exm_scde_paper__outliers,
        }

    def filter_paper_variant_above_scde(self, min_duration_min: float = 41.5) -> List[ExaminationsSchemaDefinitionsPaperVariantRecord]:
        """Return PaperVariant records in schema_definitions where duration_min_scde >= threshold."""
        return [r for r in self._exm_scde_paper__registry.values() if r.duration_min_scde >= min_duration_min]

    def export_paper_variant_snapshot_scde(self) -> str:
        """Serialize PaperVariant schema_definitions registry state as JSON snapshot."""
        exm_scde_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_scde_stage,
                "duration_min": r.duration_min_scde,
                "score": r.compute_paper_variant_score_scde(),
            }
            for r in self._exm_scde_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "schema_definitions", "entity": "PaperVariant", "rows": exm_scde_paper__rows}, indent=2)
