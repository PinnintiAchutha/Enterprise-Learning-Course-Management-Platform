"""Enterprise LMS Examinations: Multi-Format Export Engine.

Domain Code: EXM | Module: examinations.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_EXPORT_ENGINE_VERSION = "2.6.4"
EXM_EXPORT_ENGINE_SEED = 284
EXM_EXPORT_ENGINE_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_EXPORT_ENGINE_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsExportEngineDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.59
    duration_min: float = 1.7
    variant_skew: float = 24.0
    violation_idx: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_export_engine_284"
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

class ExaminationsExportEngineService:
    """Specialized Multi-Format Export Engine controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 384):
        self.capacity = capacity
        self._examinations_export_engine_items: Dict[str, ExaminationsExportEngineDescriptor] = {}
        self._examinations_export_engine_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsExportEngineDescriptor) -> ExaminationsExportEngineDescriptor:
        """Register ExamBlueprint descriptor inside Examinations export_engine."""
        uid = item.examinations_uid
        self._examinations_export_engine_items[uid] = item
        self._examinations_export_engine_events.append(f"EXM:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_export_engine_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "export_engine", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "export_engine",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsExportEngineExamBlueprintRecord:
    """Multi-Format Export Engine record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_exen_stage: str = "SCHEDULED"
    seat_distance_exen: float = 10.6
    exm_exen_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "exen", "exam_blueprint"])
    exm_exen_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_exen(self, weight: float = 1.29) -> float:
        """Evaluate exen weighted seat_distance score for ExamBlueprint."""
        exm_exen_exam_b_raw = (self.seat_distance_exen * weight) + 0.6
        exm_exen_exam_b_clamped = max(10.0, min(184.0, exm_exen_exam_b_raw))
        return round(exm_exen_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint export_engine invariants and seat_distance bounds [10.0, 184.0]."""
        exm_exen_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_exen_exam_b_issues.append("EXM-exen-01: missing exam_blueprint_id")
        if self.seat_distance_exen < 10.0 or self.seat_distance_exen > 184.0:
            exm_exen_exam_b_issues.append(f"EXM-exen-01: seat_distance={self.seat_distance_exen} outside [10.0, 184.0]")
        if self.examinations_exen_stage not in EXM_EXPORT_ENGINE_STATES:
            exm_exen_exam_b_issues.append(f"EXM-exen-01: invalid stage {self.examinations_exen_stage}")
        return len(exm_exen_exam_b_issues) == 0, exm_exen_exam_b_issues


class ExaminationsExportEngineExamBlueprintProcessor:
    """Multi-Format Export Engine processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 184
    EXM_EXAM_BLUEPRINT_FACTOR = 1.29

    def __init__(self):
        self._exm_exen_exam_b_registry: Dict[str, ExaminationsExportEngineExamBlueprintRecord] = {}
        self._exm_exen_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_exen(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsExportEngineExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in export_engine."""
        exm_exen_exam_b_rec = ExaminationsExportEngineExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_exen_stage=stage,
            seat_distance_exen=float(value),
        )
        self._exm_exen_exam_b_registry[rec_id] = exm_exen_exam_b_rec
        self._exm_exen_exam_b_audit.append(f"EXM:exen:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_exen_exam_b_rec

    def audit_exam_blueprint_drift(self, exm_exen_exam_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExamBlueprint threshold drift and integrity digest."""
        exm_exen_exam_b_breaches = [x for x in exm_exen_exam_b_obs if x < 10.0 or x > 184.0]
        exm_exen_exam_b_digest_src = f"EXM:exen:ExamBlueprint:{len(exm_exen_exam_b_obs)}:{len(exm_exen_exam_b_breaches)}"
        exm_exen_exam_b_digest = hashlib.sha256(exm_exen_exam_b_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_exen_exam_b_ratio = round(len(exm_exen_exam_b_breaches) / float(len(exm_exen_exam_b_obs)), 4) if exm_exen_exam_b_obs else 0.0
        return {
            "entity": "ExamBlueprint",
            "total": len(exm_exen_exam_b_obs),
            "breaches": len(exm_exen_exam_b_breaches),
            "breach_ratio": exm_exen_exam_b_ratio,
            "digest": exm_exen_exam_b_digest,
        }

    def filter_exam_blueprint_above_exen(self, min_seat_distance: float = 10.0) -> List[ExaminationsExportEngineExamBlueprintRecord]:
        """Return ExamBlueprint records in export_engine where seat_distance_exen >= threshold."""
        return [r for r in self._exm_exen_exam_b_registry.values() if r.seat_distance_exen >= min_seat_distance]

    def export_exam_blueprint_snapshot_exen(self) -> str:
        """Serialize ExamBlueprint export_engine registry state as JSON snapshot."""
        exm_exen_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_exen_stage,
                "seat_distance": r.seat_distance_exen,
                "score": r.compute_exam_blueprint_score_exen(),
            }
            for r in self._exm_exen_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "export_engine", "entity": "ExamBlueprint", "rows": exm_exen_exam_b_rows}, indent=2)

@dataclass
class ExaminationsExportEngineSeatingGridRecord:
    """Multi-Format Export Engine record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_exen_stage: str = "SEATED"
    duration_min_exen: float = 21.8
    exm_exen_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "exen", "seating_grid"])
    exm_exen_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_exen(self, weight: float = 1.46) -> float:
        """Evaluate exen weighted duration_min score for SeatingGrid."""
        exm_exen_seatin_raw = (self.duration_min_exen * weight) + 0.8
        exm_exen_seatin_clamped = max(21.0, min(63.0, exm_exen_seatin_raw))
        return round(exm_exen_seatin_clamped, 4)

    def validate_seating_grid_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid export_engine invariants and duration_min bounds [21.0, 63.0]."""
        exm_exen_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_exen_seatin_issues.append("EXM-exen-02: missing seating_grid_id")
        if self.duration_min_exen < 21.0 or self.duration_min_exen > 63.0:
            exm_exen_seatin_issues.append(f"EXM-exen-02: duration_min={self.duration_min_exen} outside [21.0, 63.0]")
        if self.examinations_exen_stage not in EXM_EXPORT_ENGINE_STATES:
            exm_exen_seatin_issues.append(f"EXM-exen-02: invalid stage {self.examinations_exen_stage}")
        return len(exm_exen_seatin_issues) == 0, exm_exen_seatin_issues


class ExaminationsExportEngineSeatingGridProcessor:
    """Multi-Format Export Engine processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 63
    EXM_SEATING_GRID_FACTOR = 1.46

    def __init__(self):
        self._exm_exen_seatin_registry: Dict[str, ExaminationsExportEngineSeatingGridRecord] = {}
        self._exm_exen_seatin_audit: List[str] = []

    def upsert_seating_grid_exen(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsExportEngineSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in export_engine."""
        exm_exen_seatin_rec = ExaminationsExportEngineSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_exen_stage=stage,
            duration_min_exen=float(value),
        )
        self._exm_exen_seatin_registry[rec_id] = exm_exen_seatin_rec
        self._exm_exen_seatin_audit.append(f"EXM:exen:SeatingGrid:{rec_id}={value:.2f}")
        return exm_exen_seatin_rec

    def entropy_seating_grid_buckets(self, exm_exen_seatin_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SeatingGrid."""
        if not exm_exen_seatin_points:
            return {"entity": "SeatingGrid", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        exm_exen_seatin_lo, exm_exen_seatin_hi = min(exm_exen_seatin_points), max(exm_exen_seatin_points)
        exm_exen_seatin_span = (exm_exen_seatin_hi - exm_exen_seatin_lo) or 1.0
        exm_exen_seatin_hist = [0] * bins
        for exm_exen_seatin_p in exm_exen_seatin_points:
            exm_exen_seatin_bi = min(bins - 1, int(((exm_exen_seatin_p - exm_exen_seatin_lo) / exm_exen_seatin_span) * bins))
            exm_exen_seatin_hist[exm_exen_seatin_bi] += 1
        exm_exen_seatin_tot = float(len(exm_exen_seatin_points))
        exm_exen_seatin_ent = -sum((c / exm_exen_seatin_tot) * math.log2(c / exm_exen_seatin_tot) for c in exm_exen_seatin_hist if c > 0)
        return {
            "entity": "SeatingGrid",
            "bins": exm_exen_seatin_hist,
            "entropy": round(exm_exen_seatin_ent, 4),
        }

    def filter_seating_grid_above_exen(self, min_duration_min: float = 24.5) -> List[ExaminationsExportEngineSeatingGridRecord]:
        """Return SeatingGrid records in export_engine where duration_min_exen >= threshold."""
        return [r for r in self._exm_exen_seatin_registry.values() if r.duration_min_exen >= min_duration_min]

    def export_seating_grid_snapshot_exen(self) -> str:
        """Serialize SeatingGrid export_engine registry state as JSON snapshot."""
        exm_exen_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_exen_stage,
                "duration_min": r.duration_min_exen,
                "score": r.compute_seating_grid_score_exen(),
            }
            for r in self._exm_exen_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "export_engine", "entity": "SeatingGrid", "rows": exm_exen_seatin_rows}, indent=2)

@dataclass
class ExaminationsExportEngineProctorRosterRecord:
    """Multi-Format Export Engine record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_exen_stage: str = "IN_PROGRESS"
    variant_skew_exen: float = 8.0
    exm_exen_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "exen", "proctor_roster"])
    exm_exen_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_exen(self, weight: float = 1.63) -> float:
        """Evaluate exen weighted variant_skew score for ProctorRoster."""
        exm_exen_procto_raw = (self.variant_skew_exen * weight) + 1.0
        exm_exen_procto_clamped = max(7.0, min(92.0, exm_exen_procto_raw))
        return round(exm_exen_procto_clamped, 4)

    def validate_proctor_roster_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster export_engine invariants and variant_skew bounds [7.0, 92.0]."""
        exm_exen_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_exen_procto_issues.append("EXM-exen-03: missing proctor_roster_id")
        if self.variant_skew_exen < 7.0 or self.variant_skew_exen > 92.0:
            exm_exen_procto_issues.append(f"EXM-exen-03: variant_skew={self.variant_skew_exen} outside [7.0, 92.0]")
        if self.examinations_exen_stage not in EXM_EXPORT_ENGINE_STATES:
            exm_exen_procto_issues.append(f"EXM-exen-03: invalid stage {self.examinations_exen_stage}")
        return len(exm_exen_procto_issues) == 0, exm_exen_procto_issues


class ExaminationsExportEngineProctorRosterProcessor:
    """Multi-Format Export Engine processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 92
    EXM_PROCTOR_ROSTER_FACTOR = 1.63

    def __init__(self):
        self._exm_exen_procto_registry: Dict[str, ExaminationsExportEngineProctorRosterRecord] = {}
        self._exm_exen_procto_audit: List[str] = []

    def upsert_proctor_roster_exen(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsExportEngineProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in export_engine."""
        exm_exen_procto_rec = ExaminationsExportEngineProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_exen_stage=stage,
            variant_skew_exen=float(value),
        )
        self._exm_exen_procto_registry[rec_id] = exm_exen_procto_rec
        self._exm_exen_procto_audit.append(f"EXM:exen:ProctorRoster:{rec_id}={value:.2f}")
        return exm_exen_procto_rec

    def evaluate_proctor_roster_cohort(self, exm_exen_procto_samples: List[float]) -> Dict[str, Any]:
        """Compute ProctorRoster cohort dispersion and z-score outlier count."""
        if not exm_exen_procto_samples:
            return {"entity": "ProctorRoster", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        exm_exen_procto_scaled = [round((v * self.EXM_PROCTOR_ROSTER_FACTOR) + 1.0, 4) for v in exm_exen_procto_samples]
        exm_exen_procto_n = len(exm_exen_procto_scaled)
        exm_exen_procto_mean = sum(exm_exen_procto_scaled) / float(exm_exen_procto_n)
        exm_exen_procto_var = sum((x - exm_exen_procto_mean) ** 2 for x in exm_exen_procto_scaled) / float(exm_exen_procto_n)
        exm_exen_procto_std = math.sqrt(exm_exen_procto_var) or 1e-6
        exm_exen_procto_outliers = sum(1 for x in exm_exen_procto_scaled if abs(x - exm_exen_procto_mean) > 2.0 * exm_exen_procto_std)
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "count": exm_exen_procto_n,
            "mean": round(exm_exen_procto_mean, 4),
            "std_dev": round(exm_exen_procto_std, 4),
            "outliers": exm_exen_procto_outliers,
        }

    def filter_proctor_roster_above_exen(self, min_variant_skew: float = 14.0) -> List[ExaminationsExportEngineProctorRosterRecord]:
        """Return ProctorRoster records in export_engine where variant_skew_exen >= threshold."""
        return [r for r in self._exm_exen_procto_registry.values() if r.variant_skew_exen >= min_variant_skew]

    def export_proctor_roster_snapshot_exen(self) -> str:
        """Serialize ProctorRoster export_engine registry state as JSON snapshot."""
        exm_exen_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_exen_stage,
                "variant_skew": r.variant_skew_exen,
                "score": r.compute_proctor_roster_score_exen(),
            }
            for r in self._exm_exen_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "export_engine", "entity": "ProctorRoster", "rows": exm_exen_procto_rows}, indent=2)

@dataclass
class ExaminationsExportEngineTimerLockRecord:
    """Multi-Format Export Engine record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_exen_stage: str = "SUBMITTED"
    violation_idx_exen: float = 19.2
    exm_exen_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "exen", "timer_lock"])
    exm_exen_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_exen(self, weight: float = 1.8) -> float:
        """Evaluate exen weighted violation_idx score for TimerLock."""
        exm_exen_timer__raw = (self.violation_idx_exen * weight) + 1.2
        exm_exen_timer__clamped = max(18.0, min(121.0, exm_exen_timer__raw))
        return round(exm_exen_timer__clamped, 4)

    def validate_timer_lock_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock export_engine invariants and violation_idx bounds [18.0, 121.0]."""
        exm_exen_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_exen_timer__issues.append("EXM-exen-04: missing timer_lock_id")
        if self.violation_idx_exen < 18.0 or self.violation_idx_exen > 121.0:
            exm_exen_timer__issues.append(f"EXM-exen-04: violation_idx={self.violation_idx_exen} outside [18.0, 121.0]")
        if self.examinations_exen_stage not in EXM_EXPORT_ENGINE_STATES:
            exm_exen_timer__issues.append(f"EXM-exen-04: invalid stage {self.examinations_exen_stage}")
        return len(exm_exen_timer__issues) == 0, exm_exen_timer__issues


class ExaminationsExportEngineTimerLockProcessor:
    """Multi-Format Export Engine processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 121
    EXM_TIMER_LOCK_FACTOR = 1.8

    def __init__(self):
        self._exm_exen_timer__registry: Dict[str, ExaminationsExportEngineTimerLockRecord] = {}
        self._exm_exen_timer__audit: List[str] = []

    def upsert_timer_lock_exen(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsExportEngineTimerLockRecord:
        """Create or update TimerLock record with violation_idx in export_engine."""
        exm_exen_timer__rec = ExaminationsExportEngineTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_exen_stage=stage,
            violation_idx_exen=float(value),
        )
        self._exm_exen_timer__registry[rec_id] = exm_exen_timer__rec
        self._exm_exen_timer__audit.append(f"EXM:exen:TimerLock:{rec_id}={value:.2f}")
        return exm_exen_timer__rec

    def smooth_timer_lock_series(self, exm_exen_timer__series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over TimerLock violation_idx time series."""
        if not exm_exen_timer__series:
            return {"entity": "TimerLock", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        exm_exen_timer__ema = exm_exen_timer__series[0] * self.EXM_TIMER_LOCK_FACTOR
        exm_exen_timer__prev = exm_exen_timer__ema
        for exm_exen_timer__pt in exm_exen_timer__series[1:]:
            exm_exen_timer__prev = exm_exen_timer__ema
            exm_exen_timer__adj = (exm_exen_timer__pt * self.EXM_TIMER_LOCK_FACTOR) + 1.2
            exm_exen_timer__ema = (alpha * exm_exen_timer__adj) + ((1.0 - alpha) * exm_exen_timer__ema)
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "ema": round(exm_exen_timer__ema, 4),
            "slope": round(exm_exen_timer__ema - exm_exen_timer__prev, 4),
        }

    def filter_timer_lock_above_exen(self, min_violation_idx: float = 28.5) -> List[ExaminationsExportEngineTimerLockRecord]:
        """Return TimerLock records in export_engine where violation_idx_exen >= threshold."""
        return [r for r in self._exm_exen_timer__registry.values() if r.violation_idx_exen >= min_violation_idx]

    def export_timer_lock_snapshot_exen(self) -> str:
        """Serialize TimerLock export_engine registry state as JSON snapshot."""
        exm_exen_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_exen_stage,
                "violation_idx": r.violation_idx_exen,
                "score": r.compute_timer_lock_score_exen(),
            }
            for r in self._exm_exen_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "export_engine", "entity": "TimerLock", "rows": exm_exen_timer__rows}, indent=2)

@dataclass
class ExaminationsExportEngineIncidentSlipRecord:
    """Multi-Format Export Engine record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_exen_stage: str = "SCHEDULED"
    seat_distance_exen: float = 5.4
    exm_exen_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "exen", "incident_slip"])
    exm_exen_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_exen(self, weight: float = 1.12) -> float:
        """Evaluate exen weighted seat_distance score for IncidentSlip."""
        exm_exen_incide_raw = (self.seat_distance_exen * weight) + 1.4
        exm_exen_incide_clamped = max(4.0, min(150.0, exm_exen_incide_raw))
        return round(exm_exen_incide_clamped, 4)

    def validate_incident_slip_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip export_engine invariants and seat_distance bounds [4.0, 150.0]."""
        exm_exen_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_exen_incide_issues.append("EXM-exen-05: missing incident_slip_id")
        if self.seat_distance_exen < 4.0 or self.seat_distance_exen > 150.0:
            exm_exen_incide_issues.append(f"EXM-exen-05: seat_distance={self.seat_distance_exen} outside [4.0, 150.0]")
        if self.examinations_exen_stage not in EXM_EXPORT_ENGINE_STATES:
            exm_exen_incide_issues.append(f"EXM-exen-05: invalid stage {self.examinations_exen_stage}")
        return len(exm_exen_incide_issues) == 0, exm_exen_incide_issues


class ExaminationsExportEngineIncidentSlipProcessor:
    """Multi-Format Export Engine processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 150
    EXM_INCIDENT_SLIP_FACTOR = 1.12

    def __init__(self):
        self._exm_exen_incide_registry: Dict[str, ExaminationsExportEngineIncidentSlipRecord] = {}
        self._exm_exen_incide_audit: List[str] = []

    def upsert_incident_slip_exen(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsExportEngineIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in export_engine."""
        exm_exen_incide_rec = ExaminationsExportEngineIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_exen_stage=stage,
            seat_distance_exen=float(value),
        )
        self._exm_exen_incide_registry[rec_id] = exm_exen_incide_rec
        self._exm_exen_incide_audit.append(f"EXM:exen:IncidentSlip:{rec_id}={value:.2f}")
        return exm_exen_incide_rec

    def quantiles_incident_slip_band(self, exm_exen_incide_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for IncidentSlip seat_distance."""
        if not exm_exen_incide_values:
            return {"entity": "IncidentSlip", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_exen_incide_sorted = sorted(round(v * self.EXM_INCIDENT_SLIP_FACTOR + 1.4, 4) for v in exm_exen_incide_values)
        exm_exen_incide_k = len(exm_exen_incide_sorted) - 1
        exm_exen_incide_p25 = exm_exen_incide_sorted[int(0.25 * exm_exen_incide_k)]
        exm_exen_incide_p50 = exm_exen_incide_sorted[int(0.50 * exm_exen_incide_k)]
        exm_exen_incide_p90 = exm_exen_incide_sorted[int(0.90 * exm_exen_incide_k)]
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "p25": exm_exen_incide_p25,
            "p50": exm_exen_incide_p50,
            "p90": exm_exen_incide_p90,
        }

    def filter_incident_slip_above_exen(self, min_seat_distance: float = 18.0) -> List[ExaminationsExportEngineIncidentSlipRecord]:
        """Return IncidentSlip records in export_engine where seat_distance_exen >= threshold."""
        return [r for r in self._exm_exen_incide_registry.values() if r.seat_distance_exen >= min_seat_distance]

    def export_incident_slip_snapshot_exen(self) -> str:
        """Serialize IncidentSlip export_engine registry state as JSON snapshot."""
        exm_exen_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_exen_stage,
                "seat_distance": r.seat_distance_exen,
                "score": r.compute_incident_slip_score_exen(),
            }
            for r in self._exm_exen_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "export_engine", "entity": "IncidentSlip", "rows": exm_exen_incide_rows}, indent=2)

@dataclass
class ExaminationsExportEnginePaperVariantRecord:
    """Multi-Format Export Engine record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_exen_stage: str = "SEATED"
    duration_min_exen: float = 16.6
    exm_exen_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "exen", "paper_variant"])
    exm_exen_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_exen(self, weight: float = 1.29) -> float:
        """Evaluate exen weighted duration_min score for PaperVariant."""
        exm_exen_paper__raw = (self.duration_min_exen * weight) + 1.6
        exm_exen_paper__clamped = max(15.0, min(179.0, exm_exen_paper__raw))
        return round(exm_exen_paper__clamped, 4)

    def validate_paper_variant_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant export_engine invariants and duration_min bounds [15.0, 179.0]."""
        exm_exen_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_exen_paper__issues.append("EXM-exen-06: missing paper_variant_id")
        if self.duration_min_exen < 15.0 or self.duration_min_exen > 179.0:
            exm_exen_paper__issues.append(f"EXM-exen-06: duration_min={self.duration_min_exen} outside [15.0, 179.0]")
        if self.examinations_exen_stage not in EXM_EXPORT_ENGINE_STATES:
            exm_exen_paper__issues.append(f"EXM-exen-06: invalid stage {self.examinations_exen_stage}")
        return len(exm_exen_paper__issues) == 0, exm_exen_paper__issues


class ExaminationsExportEnginePaperVariantProcessor:
    """Multi-Format Export Engine processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 179
    EXM_PAPER_VARIANT_FACTOR = 1.29

    def __init__(self):
        self._exm_exen_paper__registry: Dict[str, ExaminationsExportEnginePaperVariantRecord] = {}
        self._exm_exen_paper__audit: List[str] = []

    def upsert_paper_variant_exen(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsExportEnginePaperVariantRecord:
        """Create or update PaperVariant record with duration_min in export_engine."""
        exm_exen_paper__rec = ExaminationsExportEnginePaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_exen_stage=stage,
            duration_min_exen=float(value),
        )
        self._exm_exen_paper__registry[rec_id] = exm_exen_paper__rec
        self._exm_exen_paper__audit.append(f"EXM:exen:PaperVariant:{rec_id}={value:.2f}")
        return exm_exen_paper__rec

    def audit_paper_variant_drift(self, exm_exen_paper__obs: List[float]) -> Dict[str, Any]:
        """Evaluate PaperVariant threshold drift and integrity digest."""
        exm_exen_paper__breaches = [x for x in exm_exen_paper__obs if x < 15.0 or x > 179.0]
        exm_exen_paper__digest_src = f"EXM:exen:PaperVariant:{len(exm_exen_paper__obs)}:{len(exm_exen_paper__breaches)}"
        exm_exen_paper__digest = hashlib.sha256(exm_exen_paper__digest_src.encode("utf-8")).hexdigest()[:16]
        exm_exen_paper__ratio = round(len(exm_exen_paper__breaches) / float(len(exm_exen_paper__obs)), 4) if exm_exen_paper__obs else 0.0
        return {
            "entity": "PaperVariant",
            "total": len(exm_exen_paper__obs),
            "breaches": len(exm_exen_paper__breaches),
            "breach_ratio": exm_exen_paper__ratio,
            "digest": exm_exen_paper__digest,
        }

    def filter_paper_variant_above_exen(self, min_duration_min: float = 32.5) -> List[ExaminationsExportEnginePaperVariantRecord]:
        """Return PaperVariant records in export_engine where duration_min_exen >= threshold."""
        return [r for r in self._exm_exen_paper__registry.values() if r.duration_min_exen >= min_duration_min]

    def export_paper_variant_snapshot_exen(self) -> str:
        """Serialize PaperVariant export_engine registry state as JSON snapshot."""
        exm_exen_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_exen_stage,
                "duration_min": r.duration_min_exen,
                "score": r.compute_paper_variant_score_exen(),
            }
            for r in self._exm_exen_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "export_engine", "entity": "PaperVariant", "rows": exm_exen_paper__rows}, indent=2)
