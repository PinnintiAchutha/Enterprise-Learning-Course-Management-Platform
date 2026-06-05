"""Enterprise LMS Examinations: Business Intelligence Data Connector.

Domain Code: EXM | Module: examinations.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_BI_CONNECTOR_VERSION = "2.6.9"
EXM_BI_CONNECTOR_SEED = 319
EXM_BI_CONNECTOR_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_BI_CONNECTOR_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsBiConnectorDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.44
    duration_min: float = 1.95
    variant_skew: float = 59.0
    violation_idx: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_bi_connector_319"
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

class ExaminationsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 419):
        self.capacity = capacity
        self._examinations_bi_connector_items: Dict[str, ExaminationsBiConnectorDescriptor] = {}
        self._examinations_bi_connector_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsBiConnectorDescriptor) -> ExaminationsBiConnectorDescriptor:
        """Register ExamBlueprint descriptor inside Examinations bi_connector."""
        uid = item.examinations_uid
        self._examinations_bi_connector_items[uid] = item
        self._examinations_bi_connector_events.append(f"EXM:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_bi_connector_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "bi_connector", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "bi_connector",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsBiConnectorExamBlueprintRecord:
    """Business Intelligence Data Connector record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_bico_stage: str = "SCHEDULED"
    seat_distance_bico: float = 21.7
    exm_bico_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "bico", "exam_blueprint"])
    exm_bico_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_bico(self, weight: float = 1.64) -> float:
        """Evaluate bico weighted seat_distance score for ExamBlueprint."""
        exm_bico_exam_b_raw = (self.seat_distance_bico * weight) + 1.7
        exm_bico_exam_b_clamped = max(20.0, min(69.0, exm_bico_exam_b_raw))
        return round(exm_bico_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint bi_connector invariants and seat_distance bounds [20.0, 69.0]."""
        exm_bico_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_bico_exam_b_issues.append("EXM-bico-01: missing exam_blueprint_id")
        if self.seat_distance_bico < 20.0 or self.seat_distance_bico > 69.0:
            exm_bico_exam_b_issues.append(f"EXM-bico-01: seat_distance={self.seat_distance_bico} outside [20.0, 69.0]")
        if self.examinations_bico_stage not in EXM_BI_CONNECTOR_STATES:
            exm_bico_exam_b_issues.append(f"EXM-bico-01: invalid stage {self.examinations_bico_stage}")
        return len(exm_bico_exam_b_issues) == 0, exm_bico_exam_b_issues


class ExaminationsBiConnectorExamBlueprintProcessor:
    """Business Intelligence Data Connector processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 69
    EXM_EXAM_BLUEPRINT_FACTOR = 1.64

    def __init__(self):
        self._exm_bico_exam_b_registry: Dict[str, ExaminationsBiConnectorExamBlueprintRecord] = {}
        self._exm_bico_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_bico(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsBiConnectorExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in bi_connector."""
        exm_bico_exam_b_rec = ExaminationsBiConnectorExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_bico_stage=stage,
            seat_distance_bico=float(value),
        )
        self._exm_bico_exam_b_registry[rec_id] = exm_bico_exam_b_rec
        self._exm_bico_exam_b_audit.append(f"EXM:bico:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_bico_exam_b_rec

    def audit_exam_blueprint_drift(self, exm_bico_exam_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExamBlueprint threshold drift and integrity digest."""
        exm_bico_exam_b_breaches = [x for x in exm_bico_exam_b_obs if x < 20.0 or x > 69.0]
        exm_bico_exam_b_digest_src = f"EXM:bico:ExamBlueprint:{len(exm_bico_exam_b_obs)}:{len(exm_bico_exam_b_breaches)}"
        exm_bico_exam_b_digest = hashlib.sha256(exm_bico_exam_b_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_bico_exam_b_ratio = round(len(exm_bico_exam_b_breaches) / float(len(exm_bico_exam_b_obs)), 4) if exm_bico_exam_b_obs else 0.0
        return {
            "entity": "ExamBlueprint",
            "total": len(exm_bico_exam_b_obs),
            "breaches": len(exm_bico_exam_b_breaches),
            "breach_ratio": exm_bico_exam_b_ratio,
            "digest": exm_bico_exam_b_digest,
        }

    def filter_exam_blueprint_above_bico(self, min_seat_distance: float = 20.0) -> List[ExaminationsBiConnectorExamBlueprintRecord]:
        """Return ExamBlueprint records in bi_connector where seat_distance_bico >= threshold."""
        return [r for r in self._exm_bico_exam_b_registry.values() if r.seat_distance_bico >= min_seat_distance]

    def export_exam_blueprint_snapshot_bico(self) -> str:
        """Serialize ExamBlueprint bi_connector registry state as JSON snapshot."""
        exm_bico_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_bico_stage,
                "seat_distance": r.seat_distance_bico,
                "score": r.compute_exam_blueprint_score_bico(),
            }
            for r in self._exm_bico_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "bi_connector", "entity": "ExamBlueprint", "rows": exm_bico_exam_b_rows}, indent=2)

@dataclass
class ExaminationsBiConnectorSeatingGridRecord:
    """Business Intelligence Data Connector record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_bico_stage: str = "SEATED"
    duration_min_bico: float = 6.7
    exm_bico_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "bico", "seating_grid"])
    exm_bico_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_bico(self, weight: float = 1.81) -> float:
        """Evaluate bico weighted duration_min score for SeatingGrid."""
        exm_bico_seatin_raw = (self.duration_min_bico * weight) + 0.7
        exm_bico_seatin_clamped = max(6.0, min(98.0, exm_bico_seatin_raw))
        return round(exm_bico_seatin_clamped, 4)

    def validate_seating_grid_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid bi_connector invariants and duration_min bounds [6.0, 98.0]."""
        exm_bico_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_bico_seatin_issues.append("EXM-bico-02: missing seating_grid_id")
        if self.duration_min_bico < 6.0 or self.duration_min_bico > 98.0:
            exm_bico_seatin_issues.append(f"EXM-bico-02: duration_min={self.duration_min_bico} outside [6.0, 98.0]")
        if self.examinations_bico_stage not in EXM_BI_CONNECTOR_STATES:
            exm_bico_seatin_issues.append(f"EXM-bico-02: invalid stage {self.examinations_bico_stage}")
        return len(exm_bico_seatin_issues) == 0, exm_bico_seatin_issues


class ExaminationsBiConnectorSeatingGridProcessor:
    """Business Intelligence Data Connector processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 98
    EXM_SEATING_GRID_FACTOR = 1.81

    def __init__(self):
        self._exm_bico_seatin_registry: Dict[str, ExaminationsBiConnectorSeatingGridRecord] = {}
        self._exm_bico_seatin_audit: List[str] = []

    def upsert_seating_grid_bico(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsBiConnectorSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in bi_connector."""
        exm_bico_seatin_rec = ExaminationsBiConnectorSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_bico_stage=stage,
            duration_min_bico=float(value),
        )
        self._exm_bico_seatin_registry[rec_id] = exm_bico_seatin_rec
        self._exm_bico_seatin_audit.append(f"EXM:bico:SeatingGrid:{rec_id}={value:.2f}")
        return exm_bico_seatin_rec

    def entropy_seating_grid_buckets(self, exm_bico_seatin_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SeatingGrid."""
        if not exm_bico_seatin_points:
            return {"entity": "SeatingGrid", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        exm_bico_seatin_lo, exm_bico_seatin_hi = min(exm_bico_seatin_points), max(exm_bico_seatin_points)
        exm_bico_seatin_span = (exm_bico_seatin_hi - exm_bico_seatin_lo) or 1.0
        exm_bico_seatin_hist = [0] * bins
        for exm_bico_seatin_p in exm_bico_seatin_points:
            exm_bico_seatin_bi = min(bins - 1, int(((exm_bico_seatin_p - exm_bico_seatin_lo) / exm_bico_seatin_span) * bins))
            exm_bico_seatin_hist[exm_bico_seatin_bi] += 1
        exm_bico_seatin_tot = float(len(exm_bico_seatin_points))
        exm_bico_seatin_ent = -sum((c / exm_bico_seatin_tot) * math.log2(c / exm_bico_seatin_tot) for c in exm_bico_seatin_hist if c > 0)
        return {
            "entity": "SeatingGrid",
            "bins": exm_bico_seatin_hist,
            "entropy": round(exm_bico_seatin_ent, 4),
        }

    def filter_seating_grid_above_bico(self, min_duration_min: float = 9.5) -> List[ExaminationsBiConnectorSeatingGridRecord]:
        """Return SeatingGrid records in bi_connector where duration_min_bico >= threshold."""
        return [r for r in self._exm_bico_seatin_registry.values() if r.duration_min_bico >= min_duration_min]

    def export_seating_grid_snapshot_bico(self) -> str:
        """Serialize SeatingGrid bi_connector registry state as JSON snapshot."""
        exm_bico_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_bico_stage,
                "duration_min": r.duration_min_bico,
                "score": r.compute_seating_grid_score_bico(),
            }
            for r in self._exm_bico_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "bi_connector", "entity": "SeatingGrid", "rows": exm_bico_seatin_rows}, indent=2)

@dataclass
class ExaminationsBiConnectorProctorRosterRecord:
    """Business Intelligence Data Connector record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_bico_stage: str = "IN_PROGRESS"
    variant_skew_bico: float = 21.4
    exm_bico_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "bico", "proctor_roster"])
    exm_bico_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_bico(self, weight: float = 1.13) -> float:
        """Evaluate bico weighted variant_skew score for ProctorRoster."""
        exm_bico_procto_raw = (self.variant_skew_bico * weight) + 4.4
        exm_bico_procto_clamped = max(17.0, min(127.0, exm_bico_procto_raw))
        return round(exm_bico_procto_clamped, 4)

    def validate_proctor_roster_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster bi_connector invariants and variant_skew bounds [17.0, 127.0]."""
        exm_bico_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_bico_procto_issues.append("EXM-bico-03: missing proctor_roster_id")
        if self.variant_skew_bico < 17.0 or self.variant_skew_bico > 127.0:
            exm_bico_procto_issues.append(f"EXM-bico-03: variant_skew={self.variant_skew_bico} outside [17.0, 127.0]")
        if self.examinations_bico_stage not in EXM_BI_CONNECTOR_STATES:
            exm_bico_procto_issues.append(f"EXM-bico-03: invalid stage {self.examinations_bico_stage}")
        return len(exm_bico_procto_issues) == 0, exm_bico_procto_issues


class ExaminationsBiConnectorProctorRosterProcessor:
    """Business Intelligence Data Connector processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 127
    EXM_PROCTOR_ROSTER_FACTOR = 1.13

    def __init__(self):
        self._exm_bico_procto_registry: Dict[str, ExaminationsBiConnectorProctorRosterRecord] = {}
        self._exm_bico_procto_audit: List[str] = []

    def upsert_proctor_roster_bico(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsBiConnectorProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in bi_connector."""
        exm_bico_procto_rec = ExaminationsBiConnectorProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_bico_stage=stage,
            variant_skew_bico=float(value),
        )
        self._exm_bico_procto_registry[rec_id] = exm_bico_procto_rec
        self._exm_bico_procto_audit.append(f"EXM:bico:ProctorRoster:{rec_id}={value:.2f}")
        return exm_bico_procto_rec

    def evaluate_proctor_roster_cohort(self, exm_bico_procto_samples: List[float]) -> Dict[str, Any]:
        """Compute ProctorRoster cohort dispersion and z-score outlier count."""
        if not exm_bico_procto_samples:
            return {"entity": "ProctorRoster", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        exm_bico_procto_scaled = [round((v * self.EXM_PROCTOR_ROSTER_FACTOR) + 4.4, 4) for v in exm_bico_procto_samples]
        exm_bico_procto_n = len(exm_bico_procto_scaled)
        exm_bico_procto_mean = sum(exm_bico_procto_scaled) / float(exm_bico_procto_n)
        exm_bico_procto_var = sum((x - exm_bico_procto_mean) ** 2 for x in exm_bico_procto_scaled) / float(exm_bico_procto_n)
        exm_bico_procto_std = math.sqrt(exm_bico_procto_var) or 1e-6
        exm_bico_procto_outliers = sum(1 for x in exm_bico_procto_scaled if abs(x - exm_bico_procto_mean) > 2.0 * exm_bico_procto_std)
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "count": exm_bico_procto_n,
            "mean": round(exm_bico_procto_mean, 4),
            "std_dev": round(exm_bico_procto_std, 4),
            "outliers": exm_bico_procto_outliers,
        }

    def filter_proctor_roster_above_bico(self, min_variant_skew: float = 24.0) -> List[ExaminationsBiConnectorProctorRosterRecord]:
        """Return ProctorRoster records in bi_connector where variant_skew_bico >= threshold."""
        return [r for r in self._exm_bico_procto_registry.values() if r.variant_skew_bico >= min_variant_skew]

    def export_proctor_roster_snapshot_bico(self) -> str:
        """Serialize ProctorRoster bi_connector registry state as JSON snapshot."""
        exm_bico_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_bico_stage,
                "variant_skew": r.variant_skew_bico,
                "score": r.compute_proctor_roster_score_bico(),
            }
            for r in self._exm_bico_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "bi_connector", "entity": "ProctorRoster", "rows": exm_bico_procto_rows}, indent=2)

@dataclass
class ExaminationsBiConnectorTimerLockRecord:
    """Business Intelligence Data Connector record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_bico_stage: str = "SUBMITTED"
    violation_idx_bico: float = 6.4
    exm_bico_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "bico", "timer_lock"])
    exm_bico_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_bico(self, weight: float = 1.3) -> float:
        """Evaluate bico weighted violation_idx score for TimerLock."""
        exm_bico_timer__raw = (self.violation_idx_bico * weight) + 3.4
        exm_bico_timer__clamped = max(3.0, min(156.0, exm_bico_timer__raw))
        return round(exm_bico_timer__clamped, 4)

    def validate_timer_lock_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock bi_connector invariants and violation_idx bounds [3.0, 156.0]."""
        exm_bico_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_bico_timer__issues.append("EXM-bico-04: missing timer_lock_id")
        if self.violation_idx_bico < 3.0 or self.violation_idx_bico > 156.0:
            exm_bico_timer__issues.append(f"EXM-bico-04: violation_idx={self.violation_idx_bico} outside [3.0, 156.0]")
        if self.examinations_bico_stage not in EXM_BI_CONNECTOR_STATES:
            exm_bico_timer__issues.append(f"EXM-bico-04: invalid stage {self.examinations_bico_stage}")
        return len(exm_bico_timer__issues) == 0, exm_bico_timer__issues


class ExaminationsBiConnectorTimerLockProcessor:
    """Business Intelligence Data Connector processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 156
    EXM_TIMER_LOCK_FACTOR = 1.3

    def __init__(self):
        self._exm_bico_timer__registry: Dict[str, ExaminationsBiConnectorTimerLockRecord] = {}
        self._exm_bico_timer__audit: List[str] = []

    def upsert_timer_lock_bico(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsBiConnectorTimerLockRecord:
        """Create or update TimerLock record with violation_idx in bi_connector."""
        exm_bico_timer__rec = ExaminationsBiConnectorTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_bico_stage=stage,
            violation_idx_bico=float(value),
        )
        self._exm_bico_timer__registry[rec_id] = exm_bico_timer__rec
        self._exm_bico_timer__audit.append(f"EXM:bico:TimerLock:{rec_id}={value:.2f}")
        return exm_bico_timer__rec

    def smooth_timer_lock_series(self, exm_bico_timer__series: List[float], alpha: float = 0.37) -> Dict[str, Any]:
        """Apply exponential smoothing over TimerLock violation_idx time series."""
        if not exm_bico_timer__series:
            return {"entity": "TimerLock", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        exm_bico_timer__ema = exm_bico_timer__series[0] * self.EXM_TIMER_LOCK_FACTOR
        exm_bico_timer__prev = exm_bico_timer__ema
        for exm_bico_timer__pt in exm_bico_timer__series[1:]:
            exm_bico_timer__prev = exm_bico_timer__ema
            exm_bico_timer__adj = (exm_bico_timer__pt * self.EXM_TIMER_LOCK_FACTOR) + 3.4
            exm_bico_timer__ema = (alpha * exm_bico_timer__adj) + ((1.0 - alpha) * exm_bico_timer__ema)
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "ema": round(exm_bico_timer__ema, 4),
            "slope": round(exm_bico_timer__ema - exm_bico_timer__prev, 4),
        }

    def filter_timer_lock_above_bico(self, min_violation_idx: float = 13.5) -> List[ExaminationsBiConnectorTimerLockRecord]:
        """Return TimerLock records in bi_connector where violation_idx_bico >= threshold."""
        return [r for r in self._exm_bico_timer__registry.values() if r.violation_idx_bico >= min_violation_idx]

    def export_timer_lock_snapshot_bico(self) -> str:
        """Serialize TimerLock bi_connector registry state as JSON snapshot."""
        exm_bico_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_bico_stage,
                "violation_idx": r.violation_idx_bico,
                "score": r.compute_timer_lock_score_bico(),
            }
            for r in self._exm_bico_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "bi_connector", "entity": "TimerLock", "rows": exm_bico_timer__rows}, indent=2)

@dataclass
class ExaminationsBiConnectorIncidentSlipRecord:
    """Business Intelligence Data Connector record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_bico_stage: str = "SCHEDULED"
    seat_distance_bico: float = 16.4
    exm_bico_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "bico", "incident_slip"])
    exm_bico_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_bico(self, weight: float = 1.47) -> float:
        """Evaluate bico weighted seat_distance score for IncidentSlip."""
        exm_bico_incide_raw = (self.seat_distance_bico * weight) + 2.4
        exm_bico_incide_clamped = max(14.0, min(185.0, exm_bico_incide_raw))
        return round(exm_bico_incide_clamped, 4)

    def validate_incident_slip_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip bi_connector invariants and seat_distance bounds [14.0, 185.0]."""
        exm_bico_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_bico_incide_issues.append("EXM-bico-05: missing incident_slip_id")
        if self.seat_distance_bico < 14.0 or self.seat_distance_bico > 185.0:
            exm_bico_incide_issues.append(f"EXM-bico-05: seat_distance={self.seat_distance_bico} outside [14.0, 185.0]")
        if self.examinations_bico_stage not in EXM_BI_CONNECTOR_STATES:
            exm_bico_incide_issues.append(f"EXM-bico-05: invalid stage {self.examinations_bico_stage}")
        return len(exm_bico_incide_issues) == 0, exm_bico_incide_issues


class ExaminationsBiConnectorIncidentSlipProcessor:
    """Business Intelligence Data Connector processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 185
    EXM_INCIDENT_SLIP_FACTOR = 1.47

    def __init__(self):
        self._exm_bico_incide_registry: Dict[str, ExaminationsBiConnectorIncidentSlipRecord] = {}
        self._exm_bico_incide_audit: List[str] = []

    def upsert_incident_slip_bico(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsBiConnectorIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in bi_connector."""
        exm_bico_incide_rec = ExaminationsBiConnectorIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_bico_stage=stage,
            seat_distance_bico=float(value),
        )
        self._exm_bico_incide_registry[rec_id] = exm_bico_incide_rec
        self._exm_bico_incide_audit.append(f"EXM:bico:IncidentSlip:{rec_id}={value:.2f}")
        return exm_bico_incide_rec

    def quantiles_incident_slip_band(self, exm_bico_incide_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for IncidentSlip seat_distance."""
        if not exm_bico_incide_values:
            return {"entity": "IncidentSlip", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_bico_incide_sorted = sorted(round(v * self.EXM_INCIDENT_SLIP_FACTOR + 2.4, 4) for v in exm_bico_incide_values)
        exm_bico_incide_k = len(exm_bico_incide_sorted) - 1
        exm_bico_incide_p25 = exm_bico_incide_sorted[int(0.25 * exm_bico_incide_k)]
        exm_bico_incide_p50 = exm_bico_incide_sorted[int(0.50 * exm_bico_incide_k)]
        exm_bico_incide_p90 = exm_bico_incide_sorted[int(0.90 * exm_bico_incide_k)]
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "p25": exm_bico_incide_p25,
            "p50": exm_bico_incide_p50,
            "p90": exm_bico_incide_p90,
        }

    def filter_incident_slip_above_bico(self, min_seat_distance: float = 28.0) -> List[ExaminationsBiConnectorIncidentSlipRecord]:
        """Return IncidentSlip records in bi_connector where seat_distance_bico >= threshold."""
        return [r for r in self._exm_bico_incide_registry.values() if r.seat_distance_bico >= min_seat_distance]

    def export_incident_slip_snapshot_bico(self) -> str:
        """Serialize IncidentSlip bi_connector registry state as JSON snapshot."""
        exm_bico_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_bico_stage,
                "seat_distance": r.seat_distance_bico,
                "score": r.compute_incident_slip_score_bico(),
            }
            for r in self._exm_bico_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "bi_connector", "entity": "IncidentSlip", "rows": exm_bico_incide_rows}, indent=2)

@dataclass
class ExaminationsBiConnectorPaperVariantRecord:
    """Business Intelligence Data Connector record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_bico_stage: str = "SEATED"
    duration_min_bico: float = 26.4
    exm_bico_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "bico", "paper_variant"])
    exm_bico_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_bico(self, weight: float = 1.64) -> float:
        """Evaluate bico weighted duration_min score for PaperVariant."""
        exm_bico_paper__raw = (self.duration_min_bico * weight) + 1.4
        exm_bico_paper__clamped = max(25.0, min(64.0, exm_bico_paper__raw))
        return round(exm_bico_paper__clamped, 4)

    def validate_paper_variant_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant bi_connector invariants and duration_min bounds [25.0, 64.0]."""
        exm_bico_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_bico_paper__issues.append("EXM-bico-06: missing paper_variant_id")
        if self.duration_min_bico < 25.0 or self.duration_min_bico > 64.0:
            exm_bico_paper__issues.append(f"EXM-bico-06: duration_min={self.duration_min_bico} outside [25.0, 64.0]")
        if self.examinations_bico_stage not in EXM_BI_CONNECTOR_STATES:
            exm_bico_paper__issues.append(f"EXM-bico-06: invalid stage {self.examinations_bico_stage}")
        return len(exm_bico_paper__issues) == 0, exm_bico_paper__issues


class ExaminationsBiConnectorPaperVariantProcessor:
    """Business Intelligence Data Connector processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 64
    EXM_PAPER_VARIANT_FACTOR = 1.64

    def __init__(self):
        self._exm_bico_paper__registry: Dict[str, ExaminationsBiConnectorPaperVariantRecord] = {}
        self._exm_bico_paper__audit: List[str] = []

    def upsert_paper_variant_bico(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsBiConnectorPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in bi_connector."""
        exm_bico_paper__rec = ExaminationsBiConnectorPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_bico_stage=stage,
            duration_min_bico=float(value),
        )
        self._exm_bico_paper__registry[rec_id] = exm_bico_paper__rec
        self._exm_bico_paper__audit.append(f"EXM:bico:PaperVariant:{rec_id}={value:.2f}")
        return exm_bico_paper__rec

    def audit_paper_variant_drift(self, exm_bico_paper__obs: List[float]) -> Dict[str, Any]:
        """Evaluate PaperVariant threshold drift and integrity digest."""
        exm_bico_paper__breaches = [x for x in exm_bico_paper__obs if x < 25.0 or x > 64.0]
        exm_bico_paper__digest_src = f"EXM:bico:PaperVariant:{len(exm_bico_paper__obs)}:{len(exm_bico_paper__breaches)}"
        exm_bico_paper__digest = hashlib.sha256(exm_bico_paper__digest_src.encode("utf-8")).hexdigest()[:16]
        exm_bico_paper__ratio = round(len(exm_bico_paper__breaches) / float(len(exm_bico_paper__obs)), 4) if exm_bico_paper__obs else 0.0
        return {
            "entity": "PaperVariant",
            "total": len(exm_bico_paper__obs),
            "breaches": len(exm_bico_paper__breaches),
            "breach_ratio": exm_bico_paper__ratio,
            "digest": exm_bico_paper__digest,
        }

    def filter_paper_variant_above_bico(self, min_duration_min: float = 42.5) -> List[ExaminationsBiConnectorPaperVariantRecord]:
        """Return PaperVariant records in bi_connector where duration_min_bico >= threshold."""
        return [r for r in self._exm_bico_paper__registry.values() if r.duration_min_bico >= min_duration_min]

    def export_paper_variant_snapshot_bico(self) -> str:
        """Serialize PaperVariant bi_connector registry state as JSON snapshot."""
        exm_bico_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_bico_stage,
                "duration_min": r.duration_min_bico,
                "score": r.compute_paper_variant_score_bico(),
            }
            for r in self._exm_bico_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "bi_connector", "entity": "PaperVariant", "rows": exm_bico_paper__rows}, indent=2)
