"""Enterprise LMS Examinations: Alert & Notification Dispatcher.

Domain Code: EXM | Module: examinations.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
EXM_NOTIFICATION_DISPATCHER_SEED = 312
EXM_NOTIFICATION_DISPATCHER_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_NOTIFICATION_DISPATCHER_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsNotificationDispatcherDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.37
    duration_min: float = 1.6
    variant_skew: float = 52.0
    violation_idx: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_notification_dispatcher_312"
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

class ExaminationsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 412):
        self.capacity = capacity
        self._examinations_notification_dispatcher_items: Dict[str, ExaminationsNotificationDispatcherDescriptor] = {}
        self._examinations_notification_dispatcher_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsNotificationDispatcherDescriptor) -> ExaminationsNotificationDispatcherDescriptor:
        """Register ExamBlueprint descriptor inside Examinations notification_dispatcher."""
        uid = item.examinations_uid
        self._examinations_notification_dispatcher_items[uid] = item
        self._examinations_notification_dispatcher_events.append(f"EXM:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_notification_dispatcher_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "notification_dispatcher", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsNotificationDispatcherExamBlueprintRecord:
    """Alert & Notification Dispatcher record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_nodi_stage: str = "SCHEDULED"
    seat_distance_nodi: float = 17.3
    exm_nodi_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "nodi", "exam_blueprint"])
    exm_nodi_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_nodi(self, weight: float = 1.57) -> float:
        """Evaluate nodi weighted seat_distance score for ExamBlueprint."""
        exm_nodi_exam_b_raw = (self.seat_distance_nodi * weight) + 4.3
        exm_nodi_exam_b_clamped = max(13.0, min(62.0, exm_nodi_exam_b_raw))
        return round(exm_nodi_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint notification_dispatcher invariants and seat_distance bounds [13.0, 62.0]."""
        exm_nodi_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_nodi_exam_b_issues.append("EXM-nodi-01: missing exam_blueprint_id")
        if self.seat_distance_nodi < 13.0 or self.seat_distance_nodi > 62.0:
            exm_nodi_exam_b_issues.append(f"EXM-nodi-01: seat_distance={self.seat_distance_nodi} outside [13.0, 62.0]")
        if self.examinations_nodi_stage not in EXM_NOTIFICATION_DISPATCHER_STATES:
            exm_nodi_exam_b_issues.append(f"EXM-nodi-01: invalid stage {self.examinations_nodi_stage}")
        return len(exm_nodi_exam_b_issues) == 0, exm_nodi_exam_b_issues


class ExaminationsNotificationDispatcherExamBlueprintProcessor:
    """Alert & Notification Dispatcher processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 62
    EXM_EXAM_BLUEPRINT_FACTOR = 1.57

    def __init__(self):
        self._exm_nodi_exam_b_registry: Dict[str, ExaminationsNotificationDispatcherExamBlueprintRecord] = {}
        self._exm_nodi_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_nodi(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsNotificationDispatcherExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in notification_dispatcher."""
        exm_nodi_exam_b_rec = ExaminationsNotificationDispatcherExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_nodi_stage=stage,
            seat_distance_nodi=float(value),
        )
        self._exm_nodi_exam_b_registry[rec_id] = exm_nodi_exam_b_rec
        self._exm_nodi_exam_b_audit.append(f"EXM:nodi:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_nodi_exam_b_rec

    def quantiles_exam_blueprint_band(self, exm_nodi_exam_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExamBlueprint seat_distance."""
        if not exm_nodi_exam_b_values:
            return {"entity": "ExamBlueprint", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_nodi_exam_b_sorted = sorted(round(v * self.EXM_EXAM_BLUEPRINT_FACTOR + 4.3, 4) for v in exm_nodi_exam_b_values)
        exm_nodi_exam_b_k = len(exm_nodi_exam_b_sorted) - 1
        exm_nodi_exam_b_p25 = exm_nodi_exam_b_sorted[int(0.25 * exm_nodi_exam_b_k)]
        exm_nodi_exam_b_p50 = exm_nodi_exam_b_sorted[int(0.50 * exm_nodi_exam_b_k)]
        exm_nodi_exam_b_p90 = exm_nodi_exam_b_sorted[int(0.90 * exm_nodi_exam_b_k)]
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "p25": exm_nodi_exam_b_p25,
            "p50": exm_nodi_exam_b_p50,
            "p90": exm_nodi_exam_b_p90,
        }

    def filter_exam_blueprint_above_nodi(self, min_seat_distance: float = 13.0) -> List[ExaminationsNotificationDispatcherExamBlueprintRecord]:
        """Return ExamBlueprint records in notification_dispatcher where seat_distance_nodi >= threshold."""
        return [r for r in self._exm_nodi_exam_b_registry.values() if r.seat_distance_nodi >= min_seat_distance]

    def export_exam_blueprint_snapshot_nodi(self) -> str:
        """Serialize ExamBlueprint notification_dispatcher registry state as JSON snapshot."""
        exm_nodi_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_nodi_stage,
                "seat_distance": r.seat_distance_nodi,
                "score": r.compute_exam_blueprint_score_nodi(),
            }
            for r in self._exm_nodi_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "notification_dispatcher", "entity": "ExamBlueprint", "rows": exm_nodi_exam_b_rows}, indent=2)

@dataclass
class ExaminationsNotificationDispatcherSeatingGridRecord:
    """Alert & Notification Dispatcher record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_nodi_stage: str = "SEATED"
    duration_min_nodi: float = 26.6
    exm_nodi_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "nodi", "seating_grid"])
    exm_nodi_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_nodi(self, weight: float = 1.74) -> float:
        """Evaluate nodi weighted duration_min score for SeatingGrid."""
        exm_nodi_seatin_raw = (self.duration_min_nodi * weight) + 2.6
        exm_nodi_seatin_clamped = max(24.0, min(91.0, exm_nodi_seatin_raw))
        return round(exm_nodi_seatin_clamped, 4)

    def validate_seating_grid_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid notification_dispatcher invariants and duration_min bounds [24.0, 91.0]."""
        exm_nodi_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_nodi_seatin_issues.append("EXM-nodi-02: missing seating_grid_id")
        if self.duration_min_nodi < 24.0 or self.duration_min_nodi > 91.0:
            exm_nodi_seatin_issues.append(f"EXM-nodi-02: duration_min={self.duration_min_nodi} outside [24.0, 91.0]")
        if self.examinations_nodi_stage not in EXM_NOTIFICATION_DISPATCHER_STATES:
            exm_nodi_seatin_issues.append(f"EXM-nodi-02: invalid stage {self.examinations_nodi_stage}")
        return len(exm_nodi_seatin_issues) == 0, exm_nodi_seatin_issues


class ExaminationsNotificationDispatcherSeatingGridProcessor:
    """Alert & Notification Dispatcher processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 91
    EXM_SEATING_GRID_FACTOR = 1.74

    def __init__(self):
        self._exm_nodi_seatin_registry: Dict[str, ExaminationsNotificationDispatcherSeatingGridRecord] = {}
        self._exm_nodi_seatin_audit: List[str] = []

    def upsert_seating_grid_nodi(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsNotificationDispatcherSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in notification_dispatcher."""
        exm_nodi_seatin_rec = ExaminationsNotificationDispatcherSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_nodi_stage=stage,
            duration_min_nodi=float(value),
        )
        self._exm_nodi_seatin_registry[rec_id] = exm_nodi_seatin_rec
        self._exm_nodi_seatin_audit.append(f"EXM:nodi:SeatingGrid:{rec_id}={value:.2f}")
        return exm_nodi_seatin_rec

    def audit_seating_grid_drift(self, exm_nodi_seatin_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SeatingGrid threshold drift and integrity digest."""
        exm_nodi_seatin_breaches = [x for x in exm_nodi_seatin_obs if x < 24.0 or x > 91.0]
        exm_nodi_seatin_digest_src = f"EXM:nodi:SeatingGrid:{len(exm_nodi_seatin_obs)}:{len(exm_nodi_seatin_breaches)}"
        exm_nodi_seatin_digest = hashlib.sha256(exm_nodi_seatin_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_nodi_seatin_ratio = round(len(exm_nodi_seatin_breaches) / float(len(exm_nodi_seatin_obs)), 4) if exm_nodi_seatin_obs else 0.0
        return {
            "entity": "SeatingGrid",
            "total": len(exm_nodi_seatin_obs),
            "breaches": len(exm_nodi_seatin_breaches),
            "breach_ratio": exm_nodi_seatin_ratio,
            "digest": exm_nodi_seatin_digest,
        }

    def filter_seating_grid_above_nodi(self, min_duration_min: float = 27.5) -> List[ExaminationsNotificationDispatcherSeatingGridRecord]:
        """Return SeatingGrid records in notification_dispatcher where duration_min_nodi >= threshold."""
        return [r for r in self._exm_nodi_seatin_registry.values() if r.duration_min_nodi >= min_duration_min]

    def export_seating_grid_snapshot_nodi(self) -> str:
        """Serialize SeatingGrid notification_dispatcher registry state as JSON snapshot."""
        exm_nodi_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_nodi_stage,
                "duration_min": r.duration_min_nodi,
                "score": r.compute_seating_grid_score_nodi(),
            }
            for r in self._exm_nodi_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "notification_dispatcher", "entity": "SeatingGrid", "rows": exm_nodi_seatin_rows}, indent=2)

@dataclass
class ExaminationsNotificationDispatcherProctorRosterRecord:
    """Alert & Notification Dispatcher record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_nodi_stage: str = "IN_PROGRESS"
    variant_skew_nodi: float = 10.9
    exm_nodi_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "nodi", "proctor_roster"])
    exm_nodi_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_nodi(self, weight: float = 1.06) -> float:
        """Evaluate nodi weighted variant_skew score for ProctorRoster."""
        exm_nodi_procto_raw = (self.variant_skew_nodi * weight) + 0.9
        exm_nodi_procto_clamped = max(10.0, min(120.0, exm_nodi_procto_raw))
        return round(exm_nodi_procto_clamped, 4)

    def validate_proctor_roster_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster notification_dispatcher invariants and variant_skew bounds [10.0, 120.0]."""
        exm_nodi_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_nodi_procto_issues.append("EXM-nodi-03: missing proctor_roster_id")
        if self.variant_skew_nodi < 10.0 or self.variant_skew_nodi > 120.0:
            exm_nodi_procto_issues.append(f"EXM-nodi-03: variant_skew={self.variant_skew_nodi} outside [10.0, 120.0]")
        if self.examinations_nodi_stage not in EXM_NOTIFICATION_DISPATCHER_STATES:
            exm_nodi_procto_issues.append(f"EXM-nodi-03: invalid stage {self.examinations_nodi_stage}")
        return len(exm_nodi_procto_issues) == 0, exm_nodi_procto_issues


class ExaminationsNotificationDispatcherProctorRosterProcessor:
    """Alert & Notification Dispatcher processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 120
    EXM_PROCTOR_ROSTER_FACTOR = 1.06

    def __init__(self):
        self._exm_nodi_procto_registry: Dict[str, ExaminationsNotificationDispatcherProctorRosterRecord] = {}
        self._exm_nodi_procto_audit: List[str] = []

    def upsert_proctor_roster_nodi(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsNotificationDispatcherProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in notification_dispatcher."""
        exm_nodi_procto_rec = ExaminationsNotificationDispatcherProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_nodi_stage=stage,
            variant_skew_nodi=float(value),
        )
        self._exm_nodi_procto_registry[rec_id] = exm_nodi_procto_rec
        self._exm_nodi_procto_audit.append(f"EXM:nodi:ProctorRoster:{rec_id}={value:.2f}")
        return exm_nodi_procto_rec

    def entropy_proctor_roster_buckets(self, exm_nodi_procto_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ProctorRoster."""
        if not exm_nodi_procto_points:
            return {"entity": "ProctorRoster", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        exm_nodi_procto_lo, exm_nodi_procto_hi = min(exm_nodi_procto_points), max(exm_nodi_procto_points)
        exm_nodi_procto_span = (exm_nodi_procto_hi - exm_nodi_procto_lo) or 1.0
        exm_nodi_procto_hist = [0] * bins
        for exm_nodi_procto_p in exm_nodi_procto_points:
            exm_nodi_procto_bi = min(bins - 1, int(((exm_nodi_procto_p - exm_nodi_procto_lo) / exm_nodi_procto_span) * bins))
            exm_nodi_procto_hist[exm_nodi_procto_bi] += 1
        exm_nodi_procto_tot = float(len(exm_nodi_procto_points))
        exm_nodi_procto_ent = -sum((c / exm_nodi_procto_tot) * math.log2(c / exm_nodi_procto_tot) for c in exm_nodi_procto_hist if c > 0)
        return {
            "entity": "ProctorRoster",
            "bins": exm_nodi_procto_hist,
            "entropy": round(exm_nodi_procto_ent, 4),
        }

    def filter_proctor_roster_above_nodi(self, min_variant_skew: float = 17.0) -> List[ExaminationsNotificationDispatcherProctorRosterRecord]:
        """Return ProctorRoster records in notification_dispatcher where variant_skew_nodi >= threshold."""
        return [r for r in self._exm_nodi_procto_registry.values() if r.variant_skew_nodi >= min_variant_skew]

    def export_proctor_roster_snapshot_nodi(self) -> str:
        """Serialize ProctorRoster notification_dispatcher registry state as JSON snapshot."""
        exm_nodi_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_nodi_stage,
                "variant_skew": r.variant_skew_nodi,
                "score": r.compute_proctor_roster_score_nodi(),
            }
            for r in self._exm_nodi_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "notification_dispatcher", "entity": "ProctorRoster", "rows": exm_nodi_procto_rows}, indent=2)

@dataclass
class ExaminationsNotificationDispatcherTimerLockRecord:
    """Alert & Notification Dispatcher record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_nodi_stage: str = "SUBMITTED"
    violation_idx_nodi: float = 24.9
    exm_nodi_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "nodi", "timer_lock"])
    exm_nodi_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_nodi(self, weight: float = 1.23) -> float:
        """Evaluate nodi weighted violation_idx score for TimerLock."""
        exm_nodi_timer__raw = (self.violation_idx_nodi * weight) + 3.9
        exm_nodi_timer__clamped = max(21.0, min(149.0, exm_nodi_timer__raw))
        return round(exm_nodi_timer__clamped, 4)

    def validate_timer_lock_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock notification_dispatcher invariants and violation_idx bounds [21.0, 149.0]."""
        exm_nodi_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_nodi_timer__issues.append("EXM-nodi-04: missing timer_lock_id")
        if self.violation_idx_nodi < 21.0 or self.violation_idx_nodi > 149.0:
            exm_nodi_timer__issues.append(f"EXM-nodi-04: violation_idx={self.violation_idx_nodi} outside [21.0, 149.0]")
        if self.examinations_nodi_stage not in EXM_NOTIFICATION_DISPATCHER_STATES:
            exm_nodi_timer__issues.append(f"EXM-nodi-04: invalid stage {self.examinations_nodi_stage}")
        return len(exm_nodi_timer__issues) == 0, exm_nodi_timer__issues


class ExaminationsNotificationDispatcherTimerLockProcessor:
    """Alert & Notification Dispatcher processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 149
    EXM_TIMER_LOCK_FACTOR = 1.23

    def __init__(self):
        self._exm_nodi_timer__registry: Dict[str, ExaminationsNotificationDispatcherTimerLockRecord] = {}
        self._exm_nodi_timer__audit: List[str] = []

    def upsert_timer_lock_nodi(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsNotificationDispatcherTimerLockRecord:
        """Create or update TimerLock record with violation_idx in notification_dispatcher."""
        exm_nodi_timer__rec = ExaminationsNotificationDispatcherTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_nodi_stage=stage,
            violation_idx_nodi=float(value),
        )
        self._exm_nodi_timer__registry[rec_id] = exm_nodi_timer__rec
        self._exm_nodi_timer__audit.append(f"EXM:nodi:TimerLock:{rec_id}={value:.2f}")
        return exm_nodi_timer__rec

    def evaluate_timer_lock_cohort(self, exm_nodi_timer__samples: List[float]) -> Dict[str, Any]:
        """Compute TimerLock cohort dispersion and z-score outlier count."""
        if not exm_nodi_timer__samples:
            return {"entity": "TimerLock", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        exm_nodi_timer__scaled = [round((v * self.EXM_TIMER_LOCK_FACTOR) + 3.9, 4) for v in exm_nodi_timer__samples]
        exm_nodi_timer__n = len(exm_nodi_timer__scaled)
        exm_nodi_timer__mean = sum(exm_nodi_timer__scaled) / float(exm_nodi_timer__n)
        exm_nodi_timer__var = sum((x - exm_nodi_timer__mean) ** 2 for x in exm_nodi_timer__scaled) / float(exm_nodi_timer__n)
        exm_nodi_timer__std = math.sqrt(exm_nodi_timer__var) or 1e-6
        exm_nodi_timer__outliers = sum(1 for x in exm_nodi_timer__scaled if abs(x - exm_nodi_timer__mean) > 2.0 * exm_nodi_timer__std)
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "count": exm_nodi_timer__n,
            "mean": round(exm_nodi_timer__mean, 4),
            "std_dev": round(exm_nodi_timer__std, 4),
            "outliers": exm_nodi_timer__outliers,
        }

    def filter_timer_lock_above_nodi(self, min_violation_idx: float = 31.5) -> List[ExaminationsNotificationDispatcherTimerLockRecord]:
        """Return TimerLock records in notification_dispatcher where violation_idx_nodi >= threshold."""
        return [r for r in self._exm_nodi_timer__registry.values() if r.violation_idx_nodi >= min_violation_idx]

    def export_timer_lock_snapshot_nodi(self) -> str:
        """Serialize TimerLock notification_dispatcher registry state as JSON snapshot."""
        exm_nodi_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_nodi_stage,
                "violation_idx": r.violation_idx_nodi,
                "score": r.compute_timer_lock_score_nodi(),
            }
            for r in self._exm_nodi_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "notification_dispatcher", "entity": "TimerLock", "rows": exm_nodi_timer__rows}, indent=2)

@dataclass
class ExaminationsNotificationDispatcherIncidentSlipRecord:
    """Alert & Notification Dispatcher record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_nodi_stage: str = "SCHEDULED"
    seat_distance_nodi: float = 9.2
    exm_nodi_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "nodi", "incident_slip"])
    exm_nodi_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_nodi(self, weight: float = 1.4) -> float:
        """Evaluate nodi weighted seat_distance score for IncidentSlip."""
        exm_nodi_incide_raw = (self.seat_distance_nodi * weight) + 2.2
        exm_nodi_incide_clamped = max(7.0, min(178.0, exm_nodi_incide_raw))
        return round(exm_nodi_incide_clamped, 4)

    def validate_incident_slip_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip notification_dispatcher invariants and seat_distance bounds [7.0, 178.0]."""
        exm_nodi_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_nodi_incide_issues.append("EXM-nodi-05: missing incident_slip_id")
        if self.seat_distance_nodi < 7.0 or self.seat_distance_nodi > 178.0:
            exm_nodi_incide_issues.append(f"EXM-nodi-05: seat_distance={self.seat_distance_nodi} outside [7.0, 178.0]")
        if self.examinations_nodi_stage not in EXM_NOTIFICATION_DISPATCHER_STATES:
            exm_nodi_incide_issues.append(f"EXM-nodi-05: invalid stage {self.examinations_nodi_stage}")
        return len(exm_nodi_incide_issues) == 0, exm_nodi_incide_issues


class ExaminationsNotificationDispatcherIncidentSlipProcessor:
    """Alert & Notification Dispatcher processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 178
    EXM_INCIDENT_SLIP_FACTOR = 1.4

    def __init__(self):
        self._exm_nodi_incide_registry: Dict[str, ExaminationsNotificationDispatcherIncidentSlipRecord] = {}
        self._exm_nodi_incide_audit: List[str] = []

    def upsert_incident_slip_nodi(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsNotificationDispatcherIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in notification_dispatcher."""
        exm_nodi_incide_rec = ExaminationsNotificationDispatcherIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_nodi_stage=stage,
            seat_distance_nodi=float(value),
        )
        self._exm_nodi_incide_registry[rec_id] = exm_nodi_incide_rec
        self._exm_nodi_incide_audit.append(f"EXM:nodi:IncidentSlip:{rec_id}={value:.2f}")
        return exm_nodi_incide_rec

    def smooth_incident_slip_series(self, exm_nodi_incide_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over IncidentSlip seat_distance time series."""
        if not exm_nodi_incide_series:
            return {"entity": "IncidentSlip", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        exm_nodi_incide_ema = exm_nodi_incide_series[0] * self.EXM_INCIDENT_SLIP_FACTOR
        exm_nodi_incide_prev = exm_nodi_incide_ema
        for exm_nodi_incide_pt in exm_nodi_incide_series[1:]:
            exm_nodi_incide_prev = exm_nodi_incide_ema
            exm_nodi_incide_adj = (exm_nodi_incide_pt * self.EXM_INCIDENT_SLIP_FACTOR) + 2.2
            exm_nodi_incide_ema = (alpha * exm_nodi_incide_adj) + ((1.0 - alpha) * exm_nodi_incide_ema)
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "ema": round(exm_nodi_incide_ema, 4),
            "slope": round(exm_nodi_incide_ema - exm_nodi_incide_prev, 4),
        }

    def filter_incident_slip_above_nodi(self, min_seat_distance: float = 21.0) -> List[ExaminationsNotificationDispatcherIncidentSlipRecord]:
        """Return IncidentSlip records in notification_dispatcher where seat_distance_nodi >= threshold."""
        return [r for r in self._exm_nodi_incide_registry.values() if r.seat_distance_nodi >= min_seat_distance]

    def export_incident_slip_snapshot_nodi(self) -> str:
        """Serialize IncidentSlip notification_dispatcher registry state as JSON snapshot."""
        exm_nodi_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_nodi_stage,
                "seat_distance": r.seat_distance_nodi,
                "score": r.compute_incident_slip_score_nodi(),
            }
            for r in self._exm_nodi_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "notification_dispatcher", "entity": "IncidentSlip", "rows": exm_nodi_incide_rows}, indent=2)

@dataclass
class ExaminationsNotificationDispatcherPaperVariantRecord:
    """Alert & Notification Dispatcher record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_nodi_stage: str = "SEATED"
    duration_min_nodi: float = 18.5
    exm_nodi_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "nodi", "paper_variant"])
    exm_nodi_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_nodi(self, weight: float = 1.57) -> float:
        """Evaluate nodi weighted duration_min score for PaperVariant."""
        exm_nodi_paper__raw = (self.duration_min_nodi * weight) + 0.5
        exm_nodi_paper__clamped = max(18.0, min(57.0, exm_nodi_paper__raw))
        return round(exm_nodi_paper__clamped, 4)

    def validate_paper_variant_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant notification_dispatcher invariants and duration_min bounds [18.0, 57.0]."""
        exm_nodi_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_nodi_paper__issues.append("EXM-nodi-06: missing paper_variant_id")
        if self.duration_min_nodi < 18.0 or self.duration_min_nodi > 57.0:
            exm_nodi_paper__issues.append(f"EXM-nodi-06: duration_min={self.duration_min_nodi} outside [18.0, 57.0]")
        if self.examinations_nodi_stage not in EXM_NOTIFICATION_DISPATCHER_STATES:
            exm_nodi_paper__issues.append(f"EXM-nodi-06: invalid stage {self.examinations_nodi_stage}")
        return len(exm_nodi_paper__issues) == 0, exm_nodi_paper__issues


class ExaminationsNotificationDispatcherPaperVariantProcessor:
    """Alert & Notification Dispatcher processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 57
    EXM_PAPER_VARIANT_FACTOR = 1.57

    def __init__(self):
        self._exm_nodi_paper__registry: Dict[str, ExaminationsNotificationDispatcherPaperVariantRecord] = {}
        self._exm_nodi_paper__audit: List[str] = []

    def upsert_paper_variant_nodi(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsNotificationDispatcherPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in notification_dispatcher."""
        exm_nodi_paper__rec = ExaminationsNotificationDispatcherPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_nodi_stage=stage,
            duration_min_nodi=float(value),
        )
        self._exm_nodi_paper__registry[rec_id] = exm_nodi_paper__rec
        self._exm_nodi_paper__audit.append(f"EXM:nodi:PaperVariant:{rec_id}={value:.2f}")
        return exm_nodi_paper__rec

    def quantiles_paper_variant_band(self, exm_nodi_paper__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PaperVariant duration_min."""
        if not exm_nodi_paper__values:
            return {"entity": "PaperVariant", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_nodi_paper__sorted = sorted(round(v * self.EXM_PAPER_VARIANT_FACTOR + 0.5, 4) for v in exm_nodi_paper__values)
        exm_nodi_paper__k = len(exm_nodi_paper__sorted) - 1
        exm_nodi_paper__p25 = exm_nodi_paper__sorted[int(0.25 * exm_nodi_paper__k)]
        exm_nodi_paper__p50 = exm_nodi_paper__sorted[int(0.50 * exm_nodi_paper__k)]
        exm_nodi_paper__p90 = exm_nodi_paper__sorted[int(0.90 * exm_nodi_paper__k)]
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "p25": exm_nodi_paper__p25,
            "p50": exm_nodi_paper__p50,
            "p90": exm_nodi_paper__p90,
        }

    def filter_paper_variant_above_nodi(self, min_duration_min: float = 35.5) -> List[ExaminationsNotificationDispatcherPaperVariantRecord]:
        """Return PaperVariant records in notification_dispatcher where duration_min_nodi >= threshold."""
        return [r for r in self._exm_nodi_paper__registry.values() if r.duration_min_nodi >= min_duration_min]

    def export_paper_variant_snapshot_nodi(self) -> str:
        """Serialize PaperVariant notification_dispatcher registry state as JSON snapshot."""
        exm_nodi_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_nodi_stage,
                "duration_min": r.duration_min_nodi,
                "score": r.compute_paper_variant_score_nodi(),
            }
            for r in self._exm_nodi_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "notification_dispatcher", "entity": "PaperVariant", "rows": exm_nodi_paper__rows}, indent=2)
