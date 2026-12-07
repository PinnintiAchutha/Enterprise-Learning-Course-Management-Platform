"""Enterprise LMS Examinations: Analytical Report Aggregator.

Domain Code: EXM | Module: examinations.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_REPORT_AGGREGATOR_VERSION = "2.6.5"
EXM_REPORT_AGGREGATOR_SEED = 235
EXM_REPORT_AGGREGATOR_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_REPORT_AGGREGATOR_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsReportAggregatorDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.6
    duration_min: float = 2.25
    variant_skew: float = 65.0
    violation_idx: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_report_aggregator_235"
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

class ExaminationsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 335):
        self.capacity = capacity
        self._examinations_report_aggregator_items: Dict[str, ExaminationsReportAggregatorDescriptor] = {}
        self._examinations_report_aggregator_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsReportAggregatorDescriptor) -> ExaminationsReportAggregatorDescriptor:
        """Register ExamBlueprint descriptor inside Examinations report_aggregator."""
        uid = item.examinations_uid
        self._examinations_report_aggregator_items[uid] = item
        self._examinations_report_aggregator_events.append(f"EXM:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_report_aggregator_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "report_aggregator", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "report_aggregator",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsReportAggregatorExamBlueprintRecord:
    """Analytical Report Aggregator record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_reag_stage: str = "SCHEDULED"
    seat_distance_reag: float = 11.0
    exm_reag_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "reag", "exam_blueprint"])
    exm_reag_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_reag(self, weight: float = 1.65) -> float:
        """Evaluate reag weighted seat_distance score for ExamBlueprint."""
        exm_reag_exam_b_raw = (self.seat_distance_reag * weight) + 0.0
        exm_reag_exam_b_clamped = max(11.0, min(135.0, exm_reag_exam_b_raw))
        return round(exm_reag_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint report_aggregator invariants and seat_distance bounds [11.0, 135.0]."""
        exm_reag_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_reag_exam_b_issues.append("EXM-reag-01: missing exam_blueprint_id")
        if self.seat_distance_reag < 11.0 or self.seat_distance_reag > 135.0:
            exm_reag_exam_b_issues.append(f"EXM-reag-01: seat_distance={self.seat_distance_reag} outside [11.0, 135.0]")
        if self.examinations_reag_stage not in EXM_REPORT_AGGREGATOR_STATES:
            exm_reag_exam_b_issues.append(f"EXM-reag-01: invalid stage {self.examinations_reag_stage}")
        return len(exm_reag_exam_b_issues) == 0, exm_reag_exam_b_issues


class ExaminationsReportAggregatorExamBlueprintProcessor:
    """Analytical Report Aggregator processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 135
    EXM_EXAM_BLUEPRINT_FACTOR = 1.65

    def __init__(self):
        self._exm_reag_exam_b_registry: Dict[str, ExaminationsReportAggregatorExamBlueprintRecord] = {}
        self._exm_reag_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_reag(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsReportAggregatorExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in report_aggregator."""
        exm_reag_exam_b_rec = ExaminationsReportAggregatorExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_reag_stage=stage,
            seat_distance_reag=float(value),
        )
        self._exm_reag_exam_b_registry[rec_id] = exm_reag_exam_b_rec
        self._exm_reag_exam_b_audit.append(f"EXM:reag:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_reag_exam_b_rec

    def smooth_exam_blueprint_series(self, exm_reag_exam_b_series: List[float], alpha: float = 0.7) -> Dict[str, Any]:
        """Apply exponential smoothing over ExamBlueprint seat_distance time series."""
        if not exm_reag_exam_b_series:
            return {"entity": "ExamBlueprint", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        exm_reag_exam_b_ema = exm_reag_exam_b_series[0] * self.EXM_EXAM_BLUEPRINT_FACTOR
        exm_reag_exam_b_prev = exm_reag_exam_b_ema
        for exm_reag_exam_b_pt in exm_reag_exam_b_series[1:]:
            exm_reag_exam_b_prev = exm_reag_exam_b_ema
            exm_reag_exam_b_adj = (exm_reag_exam_b_pt * self.EXM_EXAM_BLUEPRINT_FACTOR) + 0.0
            exm_reag_exam_b_ema = (alpha * exm_reag_exam_b_adj) + ((1.0 - alpha) * exm_reag_exam_b_ema)
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "ema": round(exm_reag_exam_b_ema, 4),
            "slope": round(exm_reag_exam_b_ema - exm_reag_exam_b_prev, 4),
        }

    def filter_exam_blueprint_above_reag(self, min_seat_distance: float = 11.0) -> List[ExaminationsReportAggregatorExamBlueprintRecord]:
        """Return ExamBlueprint records in report_aggregator where seat_distance_reag >= threshold."""
        return [r for r in self._exm_reag_exam_b_registry.values() if r.seat_distance_reag >= min_seat_distance]

    def export_exam_blueprint_snapshot_reag(self) -> str:
        """Serialize ExamBlueprint report_aggregator registry state as JSON snapshot."""
        exm_reag_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_reag_stage,
                "seat_distance": r.seat_distance_reag,
                "score": r.compute_exam_blueprint_score_reag(),
            }
            for r in self._exm_reag_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "report_aggregator", "entity": "ExamBlueprint", "rows": exm_reag_exam_b_rows}, indent=2)

@dataclass
class ExaminationsReportAggregatorSeatingGridRecord:
    """Analytical Report Aggregator record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_reag_stage: str = "SEATED"
    duration_min_reag: float = 22.0
    exm_reag_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "reag", "seating_grid"])
    exm_reag_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_reag(self, weight: float = 1.82) -> float:
        """Evaluate reag weighted duration_min score for SeatingGrid."""
        exm_reag_seatin_raw = (self.duration_min_reag * weight) + 0.0
        exm_reag_seatin_clamped = max(22.0, min(164.0, exm_reag_seatin_raw))
        return round(exm_reag_seatin_clamped, 4)

    def validate_seating_grid_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid report_aggregator invariants and duration_min bounds [22.0, 164.0]."""
        exm_reag_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_reag_seatin_issues.append("EXM-reag-02: missing seating_grid_id")
        if self.duration_min_reag < 22.0 or self.duration_min_reag > 164.0:
            exm_reag_seatin_issues.append(f"EXM-reag-02: duration_min={self.duration_min_reag} outside [22.0, 164.0]")
        if self.examinations_reag_stage not in EXM_REPORT_AGGREGATOR_STATES:
            exm_reag_seatin_issues.append(f"EXM-reag-02: invalid stage {self.examinations_reag_stage}")
        return len(exm_reag_seatin_issues) == 0, exm_reag_seatin_issues


class ExaminationsReportAggregatorSeatingGridProcessor:
    """Analytical Report Aggregator processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 164
    EXM_SEATING_GRID_FACTOR = 1.82

    def __init__(self):
        self._exm_reag_seatin_registry: Dict[str, ExaminationsReportAggregatorSeatingGridRecord] = {}
        self._exm_reag_seatin_audit: List[str] = []

    def upsert_seating_grid_reag(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsReportAggregatorSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in report_aggregator."""
        exm_reag_seatin_rec = ExaminationsReportAggregatorSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_reag_stage=stage,
            duration_min_reag=float(value),
        )
        self._exm_reag_seatin_registry[rec_id] = exm_reag_seatin_rec
        self._exm_reag_seatin_audit.append(f"EXM:reag:SeatingGrid:{rec_id}={value:.2f}")
        return exm_reag_seatin_rec

    def quantiles_seating_grid_band(self, exm_reag_seatin_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SeatingGrid duration_min."""
        if not exm_reag_seatin_values:
            return {"entity": "SeatingGrid", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_reag_seatin_sorted = sorted(round(v * self.EXM_SEATING_GRID_FACTOR + 0.0, 4) for v in exm_reag_seatin_values)
        exm_reag_seatin_k = len(exm_reag_seatin_sorted) - 1
        exm_reag_seatin_p25 = exm_reag_seatin_sorted[int(0.25 * exm_reag_seatin_k)]
        exm_reag_seatin_p50 = exm_reag_seatin_sorted[int(0.50 * exm_reag_seatin_k)]
        exm_reag_seatin_p90 = exm_reag_seatin_sorted[int(0.90 * exm_reag_seatin_k)]
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "p25": exm_reag_seatin_p25,
            "p50": exm_reag_seatin_p50,
            "p90": exm_reag_seatin_p90,
        }

    def filter_seating_grid_above_reag(self, min_duration_min: float = 25.5) -> List[ExaminationsReportAggregatorSeatingGridRecord]:
        """Return SeatingGrid records in report_aggregator where duration_min_reag >= threshold."""
        return [r for r in self._exm_reag_seatin_registry.values() if r.duration_min_reag >= min_duration_min]

    def export_seating_grid_snapshot_reag(self) -> str:
        """Serialize SeatingGrid report_aggregator registry state as JSON snapshot."""
        exm_reag_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_reag_stage,
                "duration_min": r.duration_min_reag,
                "score": r.compute_seating_grid_score_reag(),
            }
            for r in self._exm_reag_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "report_aggregator", "entity": "SeatingGrid", "rows": exm_reag_seatin_rows}, indent=2)

@dataclass
class ExaminationsReportAggregatorProctorRosterRecord:
    """Analytical Report Aggregator record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_reag_stage: str = "IN_PROGRESS"
    variant_skew_reag: float = 8.0
    exm_reag_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "reag", "proctor_roster"])
    exm_reag_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_reag(self, weight: float = 1.14) -> float:
        """Evaluate reag weighted variant_skew score for ProctorRoster."""
        exm_reag_procto_raw = (self.variant_skew_reag * weight) + 0.0
        exm_reag_procto_clamped = max(8.0, min(193.0, exm_reag_procto_raw))
        return round(exm_reag_procto_clamped, 4)

    def validate_proctor_roster_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster report_aggregator invariants and variant_skew bounds [8.0, 193.0]."""
        exm_reag_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_reag_procto_issues.append("EXM-reag-03: missing proctor_roster_id")
        if self.variant_skew_reag < 8.0 or self.variant_skew_reag > 193.0:
            exm_reag_procto_issues.append(f"EXM-reag-03: variant_skew={self.variant_skew_reag} outside [8.0, 193.0]")
        if self.examinations_reag_stage not in EXM_REPORT_AGGREGATOR_STATES:
            exm_reag_procto_issues.append(f"EXM-reag-03: invalid stage {self.examinations_reag_stage}")
        return len(exm_reag_procto_issues) == 0, exm_reag_procto_issues


class ExaminationsReportAggregatorProctorRosterProcessor:
    """Analytical Report Aggregator processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 193
    EXM_PROCTOR_ROSTER_FACTOR = 1.14

    def __init__(self):
        self._exm_reag_procto_registry: Dict[str, ExaminationsReportAggregatorProctorRosterRecord] = {}
        self._exm_reag_procto_audit: List[str] = []

    def upsert_proctor_roster_reag(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsReportAggregatorProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in report_aggregator."""
        exm_reag_procto_rec = ExaminationsReportAggregatorProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_reag_stage=stage,
            variant_skew_reag=float(value),
        )
        self._exm_reag_procto_registry[rec_id] = exm_reag_procto_rec
        self._exm_reag_procto_audit.append(f"EXM:reag:ProctorRoster:{rec_id}={value:.2f}")
        return exm_reag_procto_rec

    def audit_proctor_roster_drift(self, exm_reag_procto_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ProctorRoster threshold drift and integrity digest."""
        exm_reag_procto_breaches = [x for x in exm_reag_procto_obs if x < 8.0 or x > 193.0]
        exm_reag_procto_digest_src = f"EXM:reag:ProctorRoster:{len(exm_reag_procto_obs)}:{len(exm_reag_procto_breaches)}"
        exm_reag_procto_digest = hashlib.sha256(exm_reag_procto_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_reag_procto_ratio = round(len(exm_reag_procto_breaches) / float(len(exm_reag_procto_obs)), 4) if exm_reag_procto_obs else 0.0
        return {
            "entity": "ProctorRoster",
            "total": len(exm_reag_procto_obs),
            "breaches": len(exm_reag_procto_breaches),
            "breach_ratio": exm_reag_procto_ratio,
            "digest": exm_reag_procto_digest,
        }

    def filter_proctor_roster_above_reag(self, min_variant_skew: float = 15.0) -> List[ExaminationsReportAggregatorProctorRosterRecord]:
        """Return ProctorRoster records in report_aggregator where variant_skew_reag >= threshold."""
        return [r for r in self._exm_reag_procto_registry.values() if r.variant_skew_reag >= min_variant_skew]

    def export_proctor_roster_snapshot_reag(self) -> str:
        """Serialize ProctorRoster report_aggregator registry state as JSON snapshot."""
        exm_reag_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_reag_stage,
                "variant_skew": r.variant_skew_reag,
                "score": r.compute_proctor_roster_score_reag(),
            }
            for r in self._exm_reag_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "report_aggregator", "entity": "ProctorRoster", "rows": exm_reag_procto_rows}, indent=2)

@dataclass
class ExaminationsReportAggregatorTimerLockRecord:
    """Analytical Report Aggregator record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_reag_stage: str = "SUBMITTED"
    violation_idx_reag: float = 19.0
    exm_reag_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "reag", "timer_lock"])
    exm_reag_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_reag(self, weight: float = 1.31) -> float:
        """Evaluate reag weighted violation_idx score for TimerLock."""
        exm_reag_timer__raw = (self.violation_idx_reag * weight) + 0.0
        exm_reag_timer__clamped = max(19.0, min(72.0, exm_reag_timer__raw))
        return round(exm_reag_timer__clamped, 4)

    def validate_timer_lock_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock report_aggregator invariants and violation_idx bounds [19.0, 72.0]."""
        exm_reag_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_reag_timer__issues.append("EXM-reag-04: missing timer_lock_id")
        if self.violation_idx_reag < 19.0 or self.violation_idx_reag > 72.0:
            exm_reag_timer__issues.append(f"EXM-reag-04: violation_idx={self.violation_idx_reag} outside [19.0, 72.0]")
        if self.examinations_reag_stage not in EXM_REPORT_AGGREGATOR_STATES:
            exm_reag_timer__issues.append(f"EXM-reag-04: invalid stage {self.examinations_reag_stage}")
        return len(exm_reag_timer__issues) == 0, exm_reag_timer__issues


class ExaminationsReportAggregatorTimerLockProcessor:
    """Analytical Report Aggregator processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 72
    EXM_TIMER_LOCK_FACTOR = 1.31

    def __init__(self):
        self._exm_reag_timer__registry: Dict[str, ExaminationsReportAggregatorTimerLockRecord] = {}
        self._exm_reag_timer__audit: List[str] = []

    def upsert_timer_lock_reag(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsReportAggregatorTimerLockRecord:
        """Create or update TimerLock record with violation_idx in report_aggregator."""
        exm_reag_timer__rec = ExaminationsReportAggregatorTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_reag_stage=stage,
            violation_idx_reag=float(value),
        )
        self._exm_reag_timer__registry[rec_id] = exm_reag_timer__rec
        self._exm_reag_timer__audit.append(f"EXM:reag:TimerLock:{rec_id}={value:.2f}")
        return exm_reag_timer__rec

    def entropy_timer_lock_buckets(self, exm_reag_timer__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TimerLock."""
        if not exm_reag_timer__points:
            return {"entity": "TimerLock", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        exm_reag_timer__lo, exm_reag_timer__hi = min(exm_reag_timer__points), max(exm_reag_timer__points)
        exm_reag_timer__span = (exm_reag_timer__hi - exm_reag_timer__lo) or 1.0
        exm_reag_timer__hist = [0] * bins
        for exm_reag_timer__p in exm_reag_timer__points:
            exm_reag_timer__bi = min(bins - 1, int(((exm_reag_timer__p - exm_reag_timer__lo) / exm_reag_timer__span) * bins))
            exm_reag_timer__hist[exm_reag_timer__bi] += 1
        exm_reag_timer__tot = float(len(exm_reag_timer__points))
        exm_reag_timer__ent = -sum((c / exm_reag_timer__tot) * math.log2(c / exm_reag_timer__tot) for c in exm_reag_timer__hist if c > 0)
        return {
            "entity": "TimerLock",
            "bins": exm_reag_timer__hist,
            "entropy": round(exm_reag_timer__ent, 4),
        }

    def filter_timer_lock_above_reag(self, min_violation_idx: float = 29.5) -> List[ExaminationsReportAggregatorTimerLockRecord]:
        """Return TimerLock records in report_aggregator where violation_idx_reag >= threshold."""
        return [r for r in self._exm_reag_timer__registry.values() if r.violation_idx_reag >= min_violation_idx]

    def export_timer_lock_snapshot_reag(self) -> str:
        """Serialize TimerLock report_aggregator registry state as JSON snapshot."""
        exm_reag_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_reag_stage,
                "violation_idx": r.violation_idx_reag,
                "score": r.compute_timer_lock_score_reag(),
            }
            for r in self._exm_reag_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "report_aggregator", "entity": "TimerLock", "rows": exm_reag_timer__rows}, indent=2)

@dataclass
class ExaminationsReportAggregatorIncidentSlipRecord:
    """Analytical Report Aggregator record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_reag_stage: str = "SCHEDULED"
    seat_distance_reag: float = 5.0
    exm_reag_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "reag", "incident_slip"])
    exm_reag_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_reag(self, weight: float = 1.48) -> float:
        """Evaluate reag weighted seat_distance score for IncidentSlip."""
        exm_reag_incide_raw = (self.seat_distance_reag * weight) + 0.0
        exm_reag_incide_clamped = max(5.0, min(101.0, exm_reag_incide_raw))
        return round(exm_reag_incide_clamped, 4)

    def validate_incident_slip_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip report_aggregator invariants and seat_distance bounds [5.0, 101.0]."""
        exm_reag_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_reag_incide_issues.append("EXM-reag-05: missing incident_slip_id")
        if self.seat_distance_reag < 5.0 or self.seat_distance_reag > 101.0:
            exm_reag_incide_issues.append(f"EXM-reag-05: seat_distance={self.seat_distance_reag} outside [5.0, 101.0]")
        if self.examinations_reag_stage not in EXM_REPORT_AGGREGATOR_STATES:
            exm_reag_incide_issues.append(f"EXM-reag-05: invalid stage {self.examinations_reag_stage}")
        return len(exm_reag_incide_issues) == 0, exm_reag_incide_issues


class ExaminationsReportAggregatorIncidentSlipProcessor:
    """Analytical Report Aggregator processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 101
    EXM_INCIDENT_SLIP_FACTOR = 1.48

    def __init__(self):
        self._exm_reag_incide_registry: Dict[str, ExaminationsReportAggregatorIncidentSlipRecord] = {}
        self._exm_reag_incide_audit: List[str] = []

    def upsert_incident_slip_reag(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsReportAggregatorIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in report_aggregator."""
        exm_reag_incide_rec = ExaminationsReportAggregatorIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_reag_stage=stage,
            seat_distance_reag=float(value),
        )
        self._exm_reag_incide_registry[rec_id] = exm_reag_incide_rec
        self._exm_reag_incide_audit.append(f"EXM:reag:IncidentSlip:{rec_id}={value:.2f}")
        return exm_reag_incide_rec

    def evaluate_incident_slip_cohort(self, exm_reag_incide_samples: List[float]) -> Dict[str, Any]:
        """Compute IncidentSlip cohort dispersion and z-score outlier count."""
        if not exm_reag_incide_samples:
            return {"entity": "IncidentSlip", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        exm_reag_incide_scaled = [round((v * self.EXM_INCIDENT_SLIP_FACTOR) + 0.0, 4) for v in exm_reag_incide_samples]
        exm_reag_incide_n = len(exm_reag_incide_scaled)
        exm_reag_incide_mean = sum(exm_reag_incide_scaled) / float(exm_reag_incide_n)
        exm_reag_incide_var = sum((x - exm_reag_incide_mean) ** 2 for x in exm_reag_incide_scaled) / float(exm_reag_incide_n)
        exm_reag_incide_std = math.sqrt(exm_reag_incide_var) or 1e-6
        exm_reag_incide_outliers = sum(1 for x in exm_reag_incide_scaled if abs(x - exm_reag_incide_mean) > 2.0 * exm_reag_incide_std)
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "count": exm_reag_incide_n,
            "mean": round(exm_reag_incide_mean, 4),
            "std_dev": round(exm_reag_incide_std, 4),
            "outliers": exm_reag_incide_outliers,
        }

    def filter_incident_slip_above_reag(self, min_seat_distance: float = 19.0) -> List[ExaminationsReportAggregatorIncidentSlipRecord]:
        """Return IncidentSlip records in report_aggregator where seat_distance_reag >= threshold."""
        return [r for r in self._exm_reag_incide_registry.values() if r.seat_distance_reag >= min_seat_distance]

    def export_incident_slip_snapshot_reag(self) -> str:
        """Serialize IncidentSlip report_aggregator registry state as JSON snapshot."""
        exm_reag_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_reag_stage,
                "seat_distance": r.seat_distance_reag,
                "score": r.compute_incident_slip_score_reag(),
            }
            for r in self._exm_reag_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "report_aggregator", "entity": "IncidentSlip", "rows": exm_reag_incide_rows}, indent=2)

@dataclass
class ExaminationsReportAggregatorPaperVariantRecord:
    """Analytical Report Aggregator record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_reag_stage: str = "SEATED"
    duration_min_reag: float = 16.0
    exm_reag_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "reag", "paper_variant"])
    exm_reag_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_reag(self, weight: float = 1.65) -> float:
        """Evaluate reag weighted duration_min score for PaperVariant."""
        exm_reag_paper__raw = (self.duration_min_reag * weight) + 0.0
        exm_reag_paper__clamped = max(16.0, min(130.0, exm_reag_paper__raw))
        return round(exm_reag_paper__clamped, 4)

    def validate_paper_variant_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant report_aggregator invariants and duration_min bounds [16.0, 130.0]."""
        exm_reag_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_reag_paper__issues.append("EXM-reag-06: missing paper_variant_id")
        if self.duration_min_reag < 16.0 or self.duration_min_reag > 130.0:
            exm_reag_paper__issues.append(f"EXM-reag-06: duration_min={self.duration_min_reag} outside [16.0, 130.0]")
        if self.examinations_reag_stage not in EXM_REPORT_AGGREGATOR_STATES:
            exm_reag_paper__issues.append(f"EXM-reag-06: invalid stage {self.examinations_reag_stage}")
        return len(exm_reag_paper__issues) == 0, exm_reag_paper__issues


class ExaminationsReportAggregatorPaperVariantProcessor:
    """Analytical Report Aggregator processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 130
    EXM_PAPER_VARIANT_FACTOR = 1.65

    def __init__(self):
        self._exm_reag_paper__registry: Dict[str, ExaminationsReportAggregatorPaperVariantRecord] = {}
        self._exm_reag_paper__audit: List[str] = []

    def upsert_paper_variant_reag(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsReportAggregatorPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in report_aggregator."""
        exm_reag_paper__rec = ExaminationsReportAggregatorPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_reag_stage=stage,
            duration_min_reag=float(value),
        )
        self._exm_reag_paper__registry[rec_id] = exm_reag_paper__rec
        self._exm_reag_paper__audit.append(f"EXM:reag:PaperVariant:{rec_id}={value:.2f}")
        return exm_reag_paper__rec

    def smooth_paper_variant_series(self, exm_reag_paper__series: List[float], alpha: float = 0.15) -> Dict[str, Any]:
        """Apply exponential smoothing over PaperVariant duration_min time series."""
        if not exm_reag_paper__series:
            return {"entity": "PaperVariant", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        exm_reag_paper__ema = exm_reag_paper__series[0] * self.EXM_PAPER_VARIANT_FACTOR
        exm_reag_paper__prev = exm_reag_paper__ema
        for exm_reag_paper__pt in exm_reag_paper__series[1:]:
            exm_reag_paper__prev = exm_reag_paper__ema
            exm_reag_paper__adj = (exm_reag_paper__pt * self.EXM_PAPER_VARIANT_FACTOR) + 0.0
            exm_reag_paper__ema = (alpha * exm_reag_paper__adj) + ((1.0 - alpha) * exm_reag_paper__ema)
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "ema": round(exm_reag_paper__ema, 4),
            "slope": round(exm_reag_paper__ema - exm_reag_paper__prev, 4),
        }

    def filter_paper_variant_above_reag(self, min_duration_min: float = 33.5) -> List[ExaminationsReportAggregatorPaperVariantRecord]:
        """Return PaperVariant records in report_aggregator where duration_min_reag >= threshold."""
        return [r for r in self._exm_reag_paper__registry.values() if r.duration_min_reag >= min_duration_min]

    def export_paper_variant_snapshot_reag(self) -> str:
        """Serialize PaperVariant report_aggregator registry state as JSON snapshot."""
        exm_reag_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_reag_stage,
                "duration_min": r.duration_min_reag,
                "score": r.compute_paper_variant_score_reag(),
            }
            for r in self._exm_reag_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "report_aggregator", "entity": "PaperVariant", "rows": exm_reag_paper__rows}, indent=2)
