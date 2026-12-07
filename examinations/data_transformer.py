"""Enterprise LMS Examinations: ETL Data Transformer.

Domain Code: EXM | Module: examinations.data_transformer
Implements field normalization, enrichment mapping, and schema projection for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_DATA_TRANSFORMER_VERSION = "2.6.8"
EXM_DATA_TRANSFORMER_SEED = 228
EXM_DATA_TRANSFORMER_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_DATA_TRANSFORMER_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsDataTransformerDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.53
    duration_min: float = 1.9
    variant_skew: float = 58.0
    violation_idx: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_data_transformer_228"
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

class ExaminationsDataTransformerService:
    """Specialized ETL Data Transformer controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 328):
        self.capacity = capacity
        self._examinations_data_transformer_items: Dict[str, ExaminationsDataTransformerDescriptor] = {}
        self._examinations_data_transformer_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsDataTransformerDescriptor) -> ExaminationsDataTransformerDescriptor:
        """Register ExamBlueprint descriptor inside Examinations data_transformer."""
        uid = item.examinations_uid
        self._examinations_data_transformer_items[uid] = item
        self._examinations_data_transformer_events.append(f"EXM:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_data_transformer_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "data_transformer", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "data_transformer",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsDataTransformerExamBlueprintRecord:
    """ETL Data Transformer record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_datr_stage: str = "SCHEDULED"
    seat_distance_datr: float = 6.6
    exm_datr_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "datr", "exam_blueprint"])
    exm_datr_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_datr(self, weight: float = 1.58) -> float:
        """Evaluate datr weighted seat_distance score for ExamBlueprint."""
        exm_datr_exam_b_raw = (self.seat_distance_datr * weight) + 2.6
        exm_datr_exam_b_clamped = max(4.0, min(128.0, exm_datr_exam_b_raw))
        return round(exm_datr_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint data_transformer invariants and seat_distance bounds [4.0, 128.0]."""
        exm_datr_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_datr_exam_b_issues.append("EXM-datr-01: missing exam_blueprint_id")
        if self.seat_distance_datr < 4.0 or self.seat_distance_datr > 128.0:
            exm_datr_exam_b_issues.append(f"EXM-datr-01: seat_distance={self.seat_distance_datr} outside [4.0, 128.0]")
        if self.examinations_datr_stage not in EXM_DATA_TRANSFORMER_STATES:
            exm_datr_exam_b_issues.append(f"EXM-datr-01: invalid stage {self.examinations_datr_stage}")
        return len(exm_datr_exam_b_issues) == 0, exm_datr_exam_b_issues


class ExaminationsDataTransformerExamBlueprintProcessor:
    """ETL Data Transformer processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 128
    EXM_EXAM_BLUEPRINT_FACTOR = 1.58

    def __init__(self):
        self._exm_datr_exam_b_registry: Dict[str, ExaminationsDataTransformerExamBlueprintRecord] = {}
        self._exm_datr_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_datr(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsDataTransformerExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in data_transformer."""
        exm_datr_exam_b_rec = ExaminationsDataTransformerExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_datr_stage=stage,
            seat_distance_datr=float(value),
        )
        self._exm_datr_exam_b_registry[rec_id] = exm_datr_exam_b_rec
        self._exm_datr_exam_b_audit.append(f"EXM:datr:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_datr_exam_b_rec

    def evaluate_exam_blueprint_cohort(self, exm_datr_exam_b_samples: List[float]) -> Dict[str, Any]:
        """Compute ExamBlueprint cohort dispersion and z-score outlier count."""
        if not exm_datr_exam_b_samples:
            return {"entity": "ExamBlueprint", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        exm_datr_exam_b_scaled = [round((v * self.EXM_EXAM_BLUEPRINT_FACTOR) + 2.6, 4) for v in exm_datr_exam_b_samples]
        exm_datr_exam_b_n = len(exm_datr_exam_b_scaled)
        exm_datr_exam_b_mean = sum(exm_datr_exam_b_scaled) / float(exm_datr_exam_b_n)
        exm_datr_exam_b_var = sum((x - exm_datr_exam_b_mean) ** 2 for x in exm_datr_exam_b_scaled) / float(exm_datr_exam_b_n)
        exm_datr_exam_b_std = math.sqrt(exm_datr_exam_b_var) or 1e-6
        exm_datr_exam_b_outliers = sum(1 for x in exm_datr_exam_b_scaled if abs(x - exm_datr_exam_b_mean) > 2.0 * exm_datr_exam_b_std)
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "count": exm_datr_exam_b_n,
            "mean": round(exm_datr_exam_b_mean, 4),
            "std_dev": round(exm_datr_exam_b_std, 4),
            "outliers": exm_datr_exam_b_outliers,
        }

    def filter_exam_blueprint_above_datr(self, min_seat_distance: float = 4.0) -> List[ExaminationsDataTransformerExamBlueprintRecord]:
        """Return ExamBlueprint records in data_transformer where seat_distance_datr >= threshold."""
        return [r for r in self._exm_datr_exam_b_registry.values() if r.seat_distance_datr >= min_seat_distance]

    def export_exam_blueprint_snapshot_datr(self) -> str:
        """Serialize ExamBlueprint data_transformer registry state as JSON snapshot."""
        exm_datr_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_datr_stage,
                "seat_distance": r.seat_distance_datr,
                "score": r.compute_exam_blueprint_score_datr(),
            }
            for r in self._exm_datr_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "data_transformer", "entity": "ExamBlueprint", "rows": exm_datr_exam_b_rows}, indent=2)

@dataclass
class ExaminationsDataTransformerSeatingGridRecord:
    """ETL Data Transformer record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_datr_stage: str = "SEATED"
    duration_min_datr: float = 16.9
    exm_datr_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "datr", "seating_grid"])
    exm_datr_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_datr(self, weight: float = 1.75) -> float:
        """Evaluate datr weighted duration_min score for SeatingGrid."""
        exm_datr_seatin_raw = (self.duration_min_datr * weight) + 1.9
        exm_datr_seatin_clamped = max(15.0, min(157.0, exm_datr_seatin_raw))
        return round(exm_datr_seatin_clamped, 4)

    def validate_seating_grid_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid data_transformer invariants and duration_min bounds [15.0, 157.0]."""
        exm_datr_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_datr_seatin_issues.append("EXM-datr-02: missing seating_grid_id")
        if self.duration_min_datr < 15.0 or self.duration_min_datr > 157.0:
            exm_datr_seatin_issues.append(f"EXM-datr-02: duration_min={self.duration_min_datr} outside [15.0, 157.0]")
        if self.examinations_datr_stage not in EXM_DATA_TRANSFORMER_STATES:
            exm_datr_seatin_issues.append(f"EXM-datr-02: invalid stage {self.examinations_datr_stage}")
        return len(exm_datr_seatin_issues) == 0, exm_datr_seatin_issues


class ExaminationsDataTransformerSeatingGridProcessor:
    """ETL Data Transformer processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 157
    EXM_SEATING_GRID_FACTOR = 1.75

    def __init__(self):
        self._exm_datr_seatin_registry: Dict[str, ExaminationsDataTransformerSeatingGridRecord] = {}
        self._exm_datr_seatin_audit: List[str] = []

    def upsert_seating_grid_datr(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsDataTransformerSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in data_transformer."""
        exm_datr_seatin_rec = ExaminationsDataTransformerSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_datr_stage=stage,
            duration_min_datr=float(value),
        )
        self._exm_datr_seatin_registry[rec_id] = exm_datr_seatin_rec
        self._exm_datr_seatin_audit.append(f"EXM:datr:SeatingGrid:{rec_id}={value:.2f}")
        return exm_datr_seatin_rec

    def smooth_seating_grid_series(self, exm_datr_seatin_series: List[float], alpha: float = 0.64) -> Dict[str, Any]:
        """Apply exponential smoothing over SeatingGrid duration_min time series."""
        if not exm_datr_seatin_series:
            return {"entity": "SeatingGrid", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        exm_datr_seatin_ema = exm_datr_seatin_series[0] * self.EXM_SEATING_GRID_FACTOR
        exm_datr_seatin_prev = exm_datr_seatin_ema
        for exm_datr_seatin_pt in exm_datr_seatin_series[1:]:
            exm_datr_seatin_prev = exm_datr_seatin_ema
            exm_datr_seatin_adj = (exm_datr_seatin_pt * self.EXM_SEATING_GRID_FACTOR) + 1.9
            exm_datr_seatin_ema = (alpha * exm_datr_seatin_adj) + ((1.0 - alpha) * exm_datr_seatin_ema)
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "ema": round(exm_datr_seatin_ema, 4),
            "slope": round(exm_datr_seatin_ema - exm_datr_seatin_prev, 4),
        }

    def filter_seating_grid_above_datr(self, min_duration_min: float = 18.5) -> List[ExaminationsDataTransformerSeatingGridRecord]:
        """Return SeatingGrid records in data_transformer where duration_min_datr >= threshold."""
        return [r for r in self._exm_datr_seatin_registry.values() if r.duration_min_datr >= min_duration_min]

    def export_seating_grid_snapshot_datr(self) -> str:
        """Serialize SeatingGrid data_transformer registry state as JSON snapshot."""
        exm_datr_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_datr_stage,
                "duration_min": r.duration_min_datr,
                "score": r.compute_seating_grid_score_datr(),
            }
            for r in self._exm_datr_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "data_transformer", "entity": "SeatingGrid", "rows": exm_datr_seatin_rows}, indent=2)

@dataclass
class ExaminationsDataTransformerProctorRosterRecord:
    """ETL Data Transformer record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_datr_stage: str = "IN_PROGRESS"
    variant_skew_datr: float = 2.2
    exm_datr_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "datr", "proctor_roster"])
    exm_datr_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_datr(self, weight: float = 1.07) -> float:
        """Evaluate datr weighted variant_skew score for ProctorRoster."""
        exm_datr_procto_raw = (self.variant_skew_datr * weight) + 1.2
        exm_datr_procto_clamped = max(1.0, min(186.0, exm_datr_procto_raw))
        return round(exm_datr_procto_clamped, 4)

    def validate_proctor_roster_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster data_transformer invariants and variant_skew bounds [1.0, 186.0]."""
        exm_datr_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_datr_procto_issues.append("EXM-datr-03: missing proctor_roster_id")
        if self.variant_skew_datr < 1.0 or self.variant_skew_datr > 186.0:
            exm_datr_procto_issues.append(f"EXM-datr-03: variant_skew={self.variant_skew_datr} outside [1.0, 186.0]")
        if self.examinations_datr_stage not in EXM_DATA_TRANSFORMER_STATES:
            exm_datr_procto_issues.append(f"EXM-datr-03: invalid stage {self.examinations_datr_stage}")
        return len(exm_datr_procto_issues) == 0, exm_datr_procto_issues


class ExaminationsDataTransformerProctorRosterProcessor:
    """ETL Data Transformer processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 186
    EXM_PROCTOR_ROSTER_FACTOR = 1.07

    def __init__(self):
        self._exm_datr_procto_registry: Dict[str, ExaminationsDataTransformerProctorRosterRecord] = {}
        self._exm_datr_procto_audit: List[str] = []

    def upsert_proctor_roster_datr(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsDataTransformerProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in data_transformer."""
        exm_datr_procto_rec = ExaminationsDataTransformerProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_datr_stage=stage,
            variant_skew_datr=float(value),
        )
        self._exm_datr_procto_registry[rec_id] = exm_datr_procto_rec
        self._exm_datr_procto_audit.append(f"EXM:datr:ProctorRoster:{rec_id}={value:.2f}")
        return exm_datr_procto_rec

    def quantiles_proctor_roster_band(self, exm_datr_procto_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ProctorRoster variant_skew."""
        if not exm_datr_procto_values:
            return {"entity": "ProctorRoster", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_datr_procto_sorted = sorted(round(v * self.EXM_PROCTOR_ROSTER_FACTOR + 1.2, 4) for v in exm_datr_procto_values)
        exm_datr_procto_k = len(exm_datr_procto_sorted) - 1
        exm_datr_procto_p25 = exm_datr_procto_sorted[int(0.25 * exm_datr_procto_k)]
        exm_datr_procto_p50 = exm_datr_procto_sorted[int(0.50 * exm_datr_procto_k)]
        exm_datr_procto_p90 = exm_datr_procto_sorted[int(0.90 * exm_datr_procto_k)]
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "p25": exm_datr_procto_p25,
            "p50": exm_datr_procto_p50,
            "p90": exm_datr_procto_p90,
        }

    def filter_proctor_roster_above_datr(self, min_variant_skew: float = 8.0) -> List[ExaminationsDataTransformerProctorRosterRecord]:
        """Return ProctorRoster records in data_transformer where variant_skew_datr >= threshold."""
        return [r for r in self._exm_datr_procto_registry.values() if r.variant_skew_datr >= min_variant_skew]

    def export_proctor_roster_snapshot_datr(self) -> str:
        """Serialize ProctorRoster data_transformer registry state as JSON snapshot."""
        exm_datr_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_datr_stage,
                "variant_skew": r.variant_skew_datr,
                "score": r.compute_proctor_roster_score_datr(),
            }
            for r in self._exm_datr_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "data_transformer", "entity": "ProctorRoster", "rows": exm_datr_procto_rows}, indent=2)

@dataclass
class ExaminationsDataTransformerTimerLockRecord:
    """ETL Data Transformer record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_datr_stage: str = "SUBMITTED"
    violation_idx_datr: float = 12.5
    exm_datr_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "datr", "timer_lock"])
    exm_datr_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_datr(self, weight: float = 1.24) -> float:
        """Evaluate datr weighted violation_idx score for TimerLock."""
        exm_datr_timer__raw = (self.violation_idx_datr * weight) + 0.5
        exm_datr_timer__clamped = max(12.0, min(65.0, exm_datr_timer__raw))
        return round(exm_datr_timer__clamped, 4)

    def validate_timer_lock_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock data_transformer invariants and violation_idx bounds [12.0, 65.0]."""
        exm_datr_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_datr_timer__issues.append("EXM-datr-04: missing timer_lock_id")
        if self.violation_idx_datr < 12.0 or self.violation_idx_datr > 65.0:
            exm_datr_timer__issues.append(f"EXM-datr-04: violation_idx={self.violation_idx_datr} outside [12.0, 65.0]")
        if self.examinations_datr_stage not in EXM_DATA_TRANSFORMER_STATES:
            exm_datr_timer__issues.append(f"EXM-datr-04: invalid stage {self.examinations_datr_stage}")
        return len(exm_datr_timer__issues) == 0, exm_datr_timer__issues


class ExaminationsDataTransformerTimerLockProcessor:
    """ETL Data Transformer processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 65
    EXM_TIMER_LOCK_FACTOR = 1.24

    def __init__(self):
        self._exm_datr_timer__registry: Dict[str, ExaminationsDataTransformerTimerLockRecord] = {}
        self._exm_datr_timer__audit: List[str] = []

    def upsert_timer_lock_datr(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsDataTransformerTimerLockRecord:
        """Create or update TimerLock record with violation_idx in data_transformer."""
        exm_datr_timer__rec = ExaminationsDataTransformerTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_datr_stage=stage,
            violation_idx_datr=float(value),
        )
        self._exm_datr_timer__registry[rec_id] = exm_datr_timer__rec
        self._exm_datr_timer__audit.append(f"EXM:datr:TimerLock:{rec_id}={value:.2f}")
        return exm_datr_timer__rec

    def audit_timer_lock_drift(self, exm_datr_timer__obs: List[float]) -> Dict[str, Any]:
        """Evaluate TimerLock threshold drift and integrity digest."""
        exm_datr_timer__breaches = [x for x in exm_datr_timer__obs if x < 12.0 or x > 65.0]
        exm_datr_timer__digest_src = f"EXM:datr:TimerLock:{len(exm_datr_timer__obs)}:{len(exm_datr_timer__breaches)}"
        exm_datr_timer__digest = hashlib.sha256(exm_datr_timer__digest_src.encode("utf-8")).hexdigest()[:16]
        exm_datr_timer__ratio = round(len(exm_datr_timer__breaches) / float(len(exm_datr_timer__obs)), 4) if exm_datr_timer__obs else 0.0
        return {
            "entity": "TimerLock",
            "total": len(exm_datr_timer__obs),
            "breaches": len(exm_datr_timer__breaches),
            "breach_ratio": exm_datr_timer__ratio,
            "digest": exm_datr_timer__digest,
        }

    def filter_timer_lock_above_datr(self, min_violation_idx: float = 22.5) -> List[ExaminationsDataTransformerTimerLockRecord]:
        """Return TimerLock records in data_transformer where violation_idx_datr >= threshold."""
        return [r for r in self._exm_datr_timer__registry.values() if r.violation_idx_datr >= min_violation_idx]

    def export_timer_lock_snapshot_datr(self) -> str:
        """Serialize TimerLock data_transformer registry state as JSON snapshot."""
        exm_datr_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_datr_stage,
                "violation_idx": r.violation_idx_datr,
                "score": r.compute_timer_lock_score_datr(),
            }
            for r in self._exm_datr_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "data_transformer", "entity": "TimerLock", "rows": exm_datr_timer__rows}, indent=2)

@dataclass
class ExaminationsDataTransformerIncidentSlipRecord:
    """ETL Data Transformer record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_datr_stage: str = "SCHEDULED"
    seat_distance_datr: float = 27.5
    exm_datr_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "datr", "incident_slip"])
    exm_datr_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_datr(self, weight: float = 1.41) -> float:
        """Evaluate datr weighted seat_distance score for IncidentSlip."""
        exm_datr_incide_raw = (self.seat_distance_datr * weight) + 4.5
        exm_datr_incide_clamped = max(23.0, min(94.0, exm_datr_incide_raw))
        return round(exm_datr_incide_clamped, 4)

    def validate_incident_slip_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip data_transformer invariants and seat_distance bounds [23.0, 94.0]."""
        exm_datr_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_datr_incide_issues.append("EXM-datr-05: missing incident_slip_id")
        if self.seat_distance_datr < 23.0 or self.seat_distance_datr > 94.0:
            exm_datr_incide_issues.append(f"EXM-datr-05: seat_distance={self.seat_distance_datr} outside [23.0, 94.0]")
        if self.examinations_datr_stage not in EXM_DATA_TRANSFORMER_STATES:
            exm_datr_incide_issues.append(f"EXM-datr-05: invalid stage {self.examinations_datr_stage}")
        return len(exm_datr_incide_issues) == 0, exm_datr_incide_issues


class ExaminationsDataTransformerIncidentSlipProcessor:
    """ETL Data Transformer processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 94
    EXM_INCIDENT_SLIP_FACTOR = 1.41

    def __init__(self):
        self._exm_datr_incide_registry: Dict[str, ExaminationsDataTransformerIncidentSlipRecord] = {}
        self._exm_datr_incide_audit: List[str] = []

    def upsert_incident_slip_datr(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsDataTransformerIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in data_transformer."""
        exm_datr_incide_rec = ExaminationsDataTransformerIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_datr_stage=stage,
            seat_distance_datr=float(value),
        )
        self._exm_datr_incide_registry[rec_id] = exm_datr_incide_rec
        self._exm_datr_incide_audit.append(f"EXM:datr:IncidentSlip:{rec_id}={value:.2f}")
        return exm_datr_incide_rec

    def entropy_incident_slip_buckets(self, exm_datr_incide_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for IncidentSlip."""
        if not exm_datr_incide_points:
            return {"entity": "IncidentSlip", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        exm_datr_incide_lo, exm_datr_incide_hi = min(exm_datr_incide_points), max(exm_datr_incide_points)
        exm_datr_incide_span = (exm_datr_incide_hi - exm_datr_incide_lo) or 1.0
        exm_datr_incide_hist = [0] * bins
        for exm_datr_incide_p in exm_datr_incide_points:
            exm_datr_incide_bi = min(bins - 1, int(((exm_datr_incide_p - exm_datr_incide_lo) / exm_datr_incide_span) * bins))
            exm_datr_incide_hist[exm_datr_incide_bi] += 1
        exm_datr_incide_tot = float(len(exm_datr_incide_points))
        exm_datr_incide_ent = -sum((c / exm_datr_incide_tot) * math.log2(c / exm_datr_incide_tot) for c in exm_datr_incide_hist if c > 0)
        return {
            "entity": "IncidentSlip",
            "bins": exm_datr_incide_hist,
            "entropy": round(exm_datr_incide_ent, 4),
        }

    def filter_incident_slip_above_datr(self, min_seat_distance: float = 37.0) -> List[ExaminationsDataTransformerIncidentSlipRecord]:
        """Return IncidentSlip records in data_transformer where seat_distance_datr >= threshold."""
        return [r for r in self._exm_datr_incide_registry.values() if r.seat_distance_datr >= min_seat_distance]

    def export_incident_slip_snapshot_datr(self) -> str:
        """Serialize IncidentSlip data_transformer registry state as JSON snapshot."""
        exm_datr_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_datr_stage,
                "seat_distance": r.seat_distance_datr,
                "score": r.compute_incident_slip_score_datr(),
            }
            for r in self._exm_datr_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "data_transformer", "entity": "IncidentSlip", "rows": exm_datr_incide_rows}, indent=2)

@dataclass
class ExaminationsDataTransformerPaperVariantRecord:
    """ETL Data Transformer record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_datr_stage: str = "SEATED"
    duration_min_datr: float = 12.8
    exm_datr_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "datr", "paper_variant"])
    exm_datr_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_datr(self, weight: float = 1.58) -> float:
        """Evaluate datr weighted duration_min score for PaperVariant."""
        exm_datr_paper__raw = (self.duration_min_datr * weight) + 3.8
        exm_datr_paper__clamped = max(9.0, min(123.0, exm_datr_paper__raw))
        return round(exm_datr_paper__clamped, 4)

    def validate_paper_variant_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant data_transformer invariants and duration_min bounds [9.0, 123.0]."""
        exm_datr_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_datr_paper__issues.append("EXM-datr-06: missing paper_variant_id")
        if self.duration_min_datr < 9.0 or self.duration_min_datr > 123.0:
            exm_datr_paper__issues.append(f"EXM-datr-06: duration_min={self.duration_min_datr} outside [9.0, 123.0]")
        if self.examinations_datr_stage not in EXM_DATA_TRANSFORMER_STATES:
            exm_datr_paper__issues.append(f"EXM-datr-06: invalid stage {self.examinations_datr_stage}")
        return len(exm_datr_paper__issues) == 0, exm_datr_paper__issues


class ExaminationsDataTransformerPaperVariantProcessor:
    """ETL Data Transformer processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 123
    EXM_PAPER_VARIANT_FACTOR = 1.58

    def __init__(self):
        self._exm_datr_paper__registry: Dict[str, ExaminationsDataTransformerPaperVariantRecord] = {}
        self._exm_datr_paper__audit: List[str] = []

    def upsert_paper_variant_datr(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsDataTransformerPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in data_transformer."""
        exm_datr_paper__rec = ExaminationsDataTransformerPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_datr_stage=stage,
            duration_min_datr=float(value),
        )
        self._exm_datr_paper__registry[rec_id] = exm_datr_paper__rec
        self._exm_datr_paper__audit.append(f"EXM:datr:PaperVariant:{rec_id}={value:.2f}")
        return exm_datr_paper__rec

    def evaluate_paper_variant_cohort(self, exm_datr_paper__samples: List[float]) -> Dict[str, Any]:
        """Compute PaperVariant cohort dispersion and z-score outlier count."""
        if not exm_datr_paper__samples:
            return {"entity": "PaperVariant", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        exm_datr_paper__scaled = [round((v * self.EXM_PAPER_VARIANT_FACTOR) + 3.8, 4) for v in exm_datr_paper__samples]
        exm_datr_paper__n = len(exm_datr_paper__scaled)
        exm_datr_paper__mean = sum(exm_datr_paper__scaled) / float(exm_datr_paper__n)
        exm_datr_paper__var = sum((x - exm_datr_paper__mean) ** 2 for x in exm_datr_paper__scaled) / float(exm_datr_paper__n)
        exm_datr_paper__std = math.sqrt(exm_datr_paper__var) or 1e-6
        exm_datr_paper__outliers = sum(1 for x in exm_datr_paper__scaled if abs(x - exm_datr_paper__mean) > 2.0 * exm_datr_paper__std)
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "count": exm_datr_paper__n,
            "mean": round(exm_datr_paper__mean, 4),
            "std_dev": round(exm_datr_paper__std, 4),
            "outliers": exm_datr_paper__outliers,
        }

    def filter_paper_variant_above_datr(self, min_duration_min: float = 26.5) -> List[ExaminationsDataTransformerPaperVariantRecord]:
        """Return PaperVariant records in data_transformer where duration_min_datr >= threshold."""
        return [r for r in self._exm_datr_paper__registry.values() if r.duration_min_datr >= min_duration_min]

    def export_paper_variant_snapshot_datr(self) -> str:
        """Serialize PaperVariant data_transformer registry state as JSON snapshot."""
        exm_datr_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_datr_stage,
                "duration_min": r.duration_min_datr,
                "score": r.compute_paper_variant_score_datr(),
            }
            for r in self._exm_datr_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "data_transformer", "entity": "PaperVariant", "rows": exm_datr_paper__rows}, indent=2)
