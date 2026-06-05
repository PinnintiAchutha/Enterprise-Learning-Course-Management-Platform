"""Enterprise LMS Examinations: Domain Event Bus Subscriber.

Domain Code: EXM | Module: examinations.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.4"
EXM_EVENT_BUS_SUBSCRIBER_SEED = 214
EXM_EVENT_BUS_SUBSCRIBER_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_EVENT_BUS_SUBSCRIBER_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsEventBusSubscriberDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.39
    duration_min: float = 1.2
    variant_skew: float = 44.0
    violation_idx: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_event_bus_subscriber_214"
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

class ExaminationsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 314):
        self.capacity = capacity
        self._examinations_event_bus_subscriber_items: Dict[str, ExaminationsEventBusSubscriberDescriptor] = {}
        self._examinations_event_bus_subscriber_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsEventBusSubscriberDescriptor) -> ExaminationsEventBusSubscriberDescriptor:
        """Register ExamBlueprint descriptor inside Examinations event_bus_subscriber."""
        uid = item.examinations_uid
        self._examinations_event_bus_subscriber_items[uid] = item
        self._examinations_event_bus_subscriber_events.append(f"EXM:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "event_bus_subscriber", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsEventBusSubscriberExamBlueprintRecord:
    """Domain Event Bus Subscriber record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_evbusu_stage: str = "SCHEDULED"
    seat_distance_evbusu: float = 18.1
    exm_evbusu_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "evbusu", "exam_blueprint"])
    exm_evbusu_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_evbusu(self, weight: float = 1.44) -> float:
        """Evaluate evbusu weighted seat_distance score for ExamBlueprint."""
        exm_evbusu_exam_b_raw = (self.seat_distance_evbusu * weight) + 3.1
        exm_evbusu_exam_b_clamped = max(15.0, min(114.0, exm_evbusu_exam_b_raw))
        return round(exm_evbusu_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint event_bus_subscriber invariants and seat_distance bounds [15.0, 114.0]."""
        exm_evbusu_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_evbusu_exam_b_issues.append("EXM-evbusu-01: missing exam_blueprint_id")
        if self.seat_distance_evbusu < 15.0 or self.seat_distance_evbusu > 114.0:
            exm_evbusu_exam_b_issues.append(f"EXM-evbusu-01: seat_distance={self.seat_distance_evbusu} outside [15.0, 114.0]")
        if self.examinations_evbusu_stage not in EXM_EVENT_BUS_SUBSCRIBER_STATES:
            exm_evbusu_exam_b_issues.append(f"EXM-evbusu-01: invalid stage {self.examinations_evbusu_stage}")
        return len(exm_evbusu_exam_b_issues) == 0, exm_evbusu_exam_b_issues


class ExaminationsEventBusSubscriberExamBlueprintProcessor:
    """Domain Event Bus Subscriber processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 114
    EXM_EXAM_BLUEPRINT_FACTOR = 1.44

    def __init__(self):
        self._exm_evbusu_exam_b_registry: Dict[str, ExaminationsEventBusSubscriberExamBlueprintRecord] = {}
        self._exm_evbusu_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_evbusu(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsEventBusSubscriberExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in event_bus_subscriber."""
        exm_evbusu_exam_b_rec = ExaminationsEventBusSubscriberExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_evbusu_stage=stage,
            seat_distance_evbusu=float(value),
        )
        self._exm_evbusu_exam_b_registry[rec_id] = exm_evbusu_exam_b_rec
        self._exm_evbusu_exam_b_audit.append(f"EXM:evbusu:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_evbusu_exam_b_rec

    def audit_exam_blueprint_drift(self, exm_evbusu_exam_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExamBlueprint threshold drift and integrity digest."""
        exm_evbusu_exam_b_breaches = [x for x in exm_evbusu_exam_b_obs if x < 15.0 or x > 114.0]
        exm_evbusu_exam_b_digest_src = f"EXM:evbusu:ExamBlueprint:{len(exm_evbusu_exam_b_obs)}:{len(exm_evbusu_exam_b_breaches)}"
        exm_evbusu_exam_b_digest = hashlib.sha256(exm_evbusu_exam_b_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_evbusu_exam_b_ratio = round(len(exm_evbusu_exam_b_breaches) / float(len(exm_evbusu_exam_b_obs)), 4) if exm_evbusu_exam_b_obs else 0.0
        return {
            "entity": "ExamBlueprint",
            "total": len(exm_evbusu_exam_b_obs),
            "breaches": len(exm_evbusu_exam_b_breaches),
            "breach_ratio": exm_evbusu_exam_b_ratio,
            "digest": exm_evbusu_exam_b_digest,
        }

    def filter_exam_blueprint_above_evbusu(self, min_seat_distance: float = 15.0) -> List[ExaminationsEventBusSubscriberExamBlueprintRecord]:
        """Return ExamBlueprint records in event_bus_subscriber where seat_distance_evbusu >= threshold."""
        return [r for r in self._exm_evbusu_exam_b_registry.values() if r.seat_distance_evbusu >= min_seat_distance]

    def export_exam_blueprint_snapshot_evbusu(self) -> str:
        """Serialize ExamBlueprint event_bus_subscriber registry state as JSON snapshot."""
        exm_evbusu_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_evbusu_stage,
                "seat_distance": r.seat_distance_evbusu,
                "score": r.compute_exam_blueprint_score_evbusu(),
            }
            for r in self._exm_evbusu_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "event_bus_subscriber", "entity": "ExamBlueprint", "rows": exm_evbusu_exam_b_rows}, indent=2)

@dataclass
class ExaminationsEventBusSubscriberSeatingGridRecord:
    """Domain Event Bus Subscriber record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_evbusu_stage: str = "SEATED"
    duration_min_evbusu: float = 2.0
    exm_evbusu_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "evbusu", "seating_grid"])
    exm_evbusu_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_evbusu(self, weight: float = 1.61) -> float:
        """Evaluate evbusu weighted duration_min score for SeatingGrid."""
        exm_evbusu_seatin_raw = (self.duration_min_evbusu * weight) + 1.0
        exm_evbusu_seatin_clamped = max(1.0, min(143.0, exm_evbusu_seatin_raw))
        return round(exm_evbusu_seatin_clamped, 4)

    def validate_seating_grid_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid event_bus_subscriber invariants and duration_min bounds [1.0, 143.0]."""
        exm_evbusu_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_evbusu_seatin_issues.append("EXM-evbusu-02: missing seating_grid_id")
        if self.duration_min_evbusu < 1.0 or self.duration_min_evbusu > 143.0:
            exm_evbusu_seatin_issues.append(f"EXM-evbusu-02: duration_min={self.duration_min_evbusu} outside [1.0, 143.0]")
        if self.examinations_evbusu_stage not in EXM_EVENT_BUS_SUBSCRIBER_STATES:
            exm_evbusu_seatin_issues.append(f"EXM-evbusu-02: invalid stage {self.examinations_evbusu_stage}")
        return len(exm_evbusu_seatin_issues) == 0, exm_evbusu_seatin_issues


class ExaminationsEventBusSubscriberSeatingGridProcessor:
    """Domain Event Bus Subscriber processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 143
    EXM_SEATING_GRID_FACTOR = 1.61

    def __init__(self):
        self._exm_evbusu_seatin_registry: Dict[str, ExaminationsEventBusSubscriberSeatingGridRecord] = {}
        self._exm_evbusu_seatin_audit: List[str] = []

    def upsert_seating_grid_evbusu(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsEventBusSubscriberSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in event_bus_subscriber."""
        exm_evbusu_seatin_rec = ExaminationsEventBusSubscriberSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_evbusu_stage=stage,
            duration_min_evbusu=float(value),
        )
        self._exm_evbusu_seatin_registry[rec_id] = exm_evbusu_seatin_rec
        self._exm_evbusu_seatin_audit.append(f"EXM:evbusu:SeatingGrid:{rec_id}={value:.2f}")
        return exm_evbusu_seatin_rec

    def entropy_seating_grid_buckets(self, exm_evbusu_seatin_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SeatingGrid."""
        if not exm_evbusu_seatin_points:
            return {"entity": "SeatingGrid", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        exm_evbusu_seatin_lo, exm_evbusu_seatin_hi = min(exm_evbusu_seatin_points), max(exm_evbusu_seatin_points)
        exm_evbusu_seatin_span = (exm_evbusu_seatin_hi - exm_evbusu_seatin_lo) or 1.0
        exm_evbusu_seatin_hist = [0] * bins
        for exm_evbusu_seatin_p in exm_evbusu_seatin_points:
            exm_evbusu_seatin_bi = min(bins - 1, int(((exm_evbusu_seatin_p - exm_evbusu_seatin_lo) / exm_evbusu_seatin_span) * bins))
            exm_evbusu_seatin_hist[exm_evbusu_seatin_bi] += 1
        exm_evbusu_seatin_tot = float(len(exm_evbusu_seatin_points))
        exm_evbusu_seatin_ent = -sum((c / exm_evbusu_seatin_tot) * math.log2(c / exm_evbusu_seatin_tot) for c in exm_evbusu_seatin_hist if c > 0)
        return {
            "entity": "SeatingGrid",
            "bins": exm_evbusu_seatin_hist,
            "entropy": round(exm_evbusu_seatin_ent, 4),
        }

    def filter_seating_grid_above_evbusu(self, min_duration_min: float = 4.5) -> List[ExaminationsEventBusSubscriberSeatingGridRecord]:
        """Return SeatingGrid records in event_bus_subscriber where duration_min_evbusu >= threshold."""
        return [r for r in self._exm_evbusu_seatin_registry.values() if r.duration_min_evbusu >= min_duration_min]

    def export_seating_grid_snapshot_evbusu(self) -> str:
        """Serialize SeatingGrid event_bus_subscriber registry state as JSON snapshot."""
        exm_evbusu_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_evbusu_stage,
                "duration_min": r.duration_min_evbusu,
                "score": r.compute_seating_grid_score_evbusu(),
            }
            for r in self._exm_evbusu_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "event_bus_subscriber", "entity": "SeatingGrid", "rows": exm_evbusu_seatin_rows}, indent=2)

@dataclass
class ExaminationsEventBusSubscriberProctorRosterRecord:
    """Domain Event Bus Subscriber record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_evbusu_stage: str = "IN_PROGRESS"
    variant_skew_evbusu: float = 15.6
    exm_evbusu_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "evbusu", "proctor_roster"])
    exm_evbusu_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_evbusu(self, weight: float = 1.78) -> float:
        """Evaluate evbusu weighted variant_skew score for ProctorRoster."""
        exm_evbusu_procto_raw = (self.variant_skew_evbusu * weight) + 3.6
        exm_evbusu_procto_clamped = max(12.0, min(172.0, exm_evbusu_procto_raw))
        return round(exm_evbusu_procto_clamped, 4)

    def validate_proctor_roster_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster event_bus_subscriber invariants and variant_skew bounds [12.0, 172.0]."""
        exm_evbusu_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_evbusu_procto_issues.append("EXM-evbusu-03: missing proctor_roster_id")
        if self.variant_skew_evbusu < 12.0 or self.variant_skew_evbusu > 172.0:
            exm_evbusu_procto_issues.append(f"EXM-evbusu-03: variant_skew={self.variant_skew_evbusu} outside [12.0, 172.0]")
        if self.examinations_evbusu_stage not in EXM_EVENT_BUS_SUBSCRIBER_STATES:
            exm_evbusu_procto_issues.append(f"EXM-evbusu-03: invalid stage {self.examinations_evbusu_stage}")
        return len(exm_evbusu_procto_issues) == 0, exm_evbusu_procto_issues


class ExaminationsEventBusSubscriberProctorRosterProcessor:
    """Domain Event Bus Subscriber processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 172
    EXM_PROCTOR_ROSTER_FACTOR = 1.78

    def __init__(self):
        self._exm_evbusu_procto_registry: Dict[str, ExaminationsEventBusSubscriberProctorRosterRecord] = {}
        self._exm_evbusu_procto_audit: List[str] = []

    def upsert_proctor_roster_evbusu(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsEventBusSubscriberProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in event_bus_subscriber."""
        exm_evbusu_procto_rec = ExaminationsEventBusSubscriberProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_evbusu_stage=stage,
            variant_skew_evbusu=float(value),
        )
        self._exm_evbusu_procto_registry[rec_id] = exm_evbusu_procto_rec
        self._exm_evbusu_procto_audit.append(f"EXM:evbusu:ProctorRoster:{rec_id}={value:.2f}")
        return exm_evbusu_procto_rec

    def evaluate_proctor_roster_cohort(self, exm_evbusu_procto_samples: List[float]) -> Dict[str, Any]:
        """Compute ProctorRoster cohort dispersion and z-score outlier count."""
        if not exm_evbusu_procto_samples:
            return {"entity": "ProctorRoster", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        exm_evbusu_procto_scaled = [round((v * self.EXM_PROCTOR_ROSTER_FACTOR) + 3.6, 4) for v in exm_evbusu_procto_samples]
        exm_evbusu_procto_n = len(exm_evbusu_procto_scaled)
        exm_evbusu_procto_mean = sum(exm_evbusu_procto_scaled) / float(exm_evbusu_procto_n)
        exm_evbusu_procto_var = sum((x - exm_evbusu_procto_mean) ** 2 for x in exm_evbusu_procto_scaled) / float(exm_evbusu_procto_n)
        exm_evbusu_procto_std = math.sqrt(exm_evbusu_procto_var) or 1e-6
        exm_evbusu_procto_outliers = sum(1 for x in exm_evbusu_procto_scaled if abs(x - exm_evbusu_procto_mean) > 2.0 * exm_evbusu_procto_std)
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "count": exm_evbusu_procto_n,
            "mean": round(exm_evbusu_procto_mean, 4),
            "std_dev": round(exm_evbusu_procto_std, 4),
            "outliers": exm_evbusu_procto_outliers,
        }

    def filter_proctor_roster_above_evbusu(self, min_variant_skew: float = 19.0) -> List[ExaminationsEventBusSubscriberProctorRosterRecord]:
        """Return ProctorRoster records in event_bus_subscriber where variant_skew_evbusu >= threshold."""
        return [r for r in self._exm_evbusu_procto_registry.values() if r.variant_skew_evbusu >= min_variant_skew]

    def export_proctor_roster_snapshot_evbusu(self) -> str:
        """Serialize ProctorRoster event_bus_subscriber registry state as JSON snapshot."""
        exm_evbusu_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_evbusu_stage,
                "variant_skew": r.variant_skew_evbusu,
                "score": r.compute_proctor_roster_score_evbusu(),
            }
            for r in self._exm_evbusu_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "event_bus_subscriber", "entity": "ProctorRoster", "rows": exm_evbusu_procto_rows}, indent=2)

@dataclass
class ExaminationsEventBusSubscriberTimerLockRecord:
    """Domain Event Bus Subscriber record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_evbusu_stage: str = "SUBMITTED"
    violation_idx_evbusu: float = 24.5
    exm_evbusu_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "evbusu", "timer_lock"])
    exm_evbusu_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_evbusu(self, weight: float = 1.1) -> float:
        """Evaluate evbusu weighted violation_idx score for TimerLock."""
        exm_evbusu_timer__raw = (self.violation_idx_evbusu * weight) + 1.5
        exm_evbusu_timer__clamped = max(23.0, min(51.0, exm_evbusu_timer__raw))
        return round(exm_evbusu_timer__clamped, 4)

    def validate_timer_lock_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock event_bus_subscriber invariants and violation_idx bounds [23.0, 51.0]."""
        exm_evbusu_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_evbusu_timer__issues.append("EXM-evbusu-04: missing timer_lock_id")
        if self.violation_idx_evbusu < 23.0 or self.violation_idx_evbusu > 51.0:
            exm_evbusu_timer__issues.append(f"EXM-evbusu-04: violation_idx={self.violation_idx_evbusu} outside [23.0, 51.0]")
        if self.examinations_evbusu_stage not in EXM_EVENT_BUS_SUBSCRIBER_STATES:
            exm_evbusu_timer__issues.append(f"EXM-evbusu-04: invalid stage {self.examinations_evbusu_stage}")
        return len(exm_evbusu_timer__issues) == 0, exm_evbusu_timer__issues


class ExaminationsEventBusSubscriberTimerLockProcessor:
    """Domain Event Bus Subscriber processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 51
    EXM_TIMER_LOCK_FACTOR = 1.1

    def __init__(self):
        self._exm_evbusu_timer__registry: Dict[str, ExaminationsEventBusSubscriberTimerLockRecord] = {}
        self._exm_evbusu_timer__audit: List[str] = []

    def upsert_timer_lock_evbusu(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsEventBusSubscriberTimerLockRecord:
        """Create or update TimerLock record with violation_idx in event_bus_subscriber."""
        exm_evbusu_timer__rec = ExaminationsEventBusSubscriberTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_evbusu_stage=stage,
            violation_idx_evbusu=float(value),
        )
        self._exm_evbusu_timer__registry[rec_id] = exm_evbusu_timer__rec
        self._exm_evbusu_timer__audit.append(f"EXM:evbusu:TimerLock:{rec_id}={value:.2f}")
        return exm_evbusu_timer__rec

    def smooth_timer_lock_series(self, exm_evbusu_timer__series: List[float], alpha: float = 0.52) -> Dict[str, Any]:
        """Apply exponential smoothing over TimerLock violation_idx time series."""
        if not exm_evbusu_timer__series:
            return {"entity": "TimerLock", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        exm_evbusu_timer__ema = exm_evbusu_timer__series[0] * self.EXM_TIMER_LOCK_FACTOR
        exm_evbusu_timer__prev = exm_evbusu_timer__ema
        for exm_evbusu_timer__pt in exm_evbusu_timer__series[1:]:
            exm_evbusu_timer__prev = exm_evbusu_timer__ema
            exm_evbusu_timer__adj = (exm_evbusu_timer__pt * self.EXM_TIMER_LOCK_FACTOR) + 1.5
            exm_evbusu_timer__ema = (alpha * exm_evbusu_timer__adj) + ((1.0 - alpha) * exm_evbusu_timer__ema)
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "ema": round(exm_evbusu_timer__ema, 4),
            "slope": round(exm_evbusu_timer__ema - exm_evbusu_timer__prev, 4),
        }

    def filter_timer_lock_above_evbusu(self, min_violation_idx: float = 33.5) -> List[ExaminationsEventBusSubscriberTimerLockRecord]:
        """Return TimerLock records in event_bus_subscriber where violation_idx_evbusu >= threshold."""
        return [r for r in self._exm_evbusu_timer__registry.values() if r.violation_idx_evbusu >= min_violation_idx]

    def export_timer_lock_snapshot_evbusu(self) -> str:
        """Serialize TimerLock event_bus_subscriber registry state as JSON snapshot."""
        exm_evbusu_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_evbusu_stage,
                "violation_idx": r.violation_idx_evbusu,
                "score": r.compute_timer_lock_score_evbusu(),
            }
            for r in self._exm_evbusu_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "event_bus_subscriber", "entity": "TimerLock", "rows": exm_evbusu_timer__rows}, indent=2)

@dataclass
class ExaminationsEventBusSubscriberIncidentSlipRecord:
    """Domain Event Bus Subscriber record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_evbusu_stage: str = "SCHEDULED"
    seat_distance_evbusu: float = 13.1
    exm_evbusu_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "evbusu", "incident_slip"])
    exm_evbusu_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_evbusu(self, weight: float = 1.27) -> float:
        """Evaluate evbusu weighted seat_distance score for IncidentSlip."""
        exm_evbusu_incide_raw = (self.seat_distance_evbusu * weight) + 4.1
        exm_evbusu_incide_clamped = max(9.0, min(80.0, exm_evbusu_incide_raw))
        return round(exm_evbusu_incide_clamped, 4)

    def validate_incident_slip_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip event_bus_subscriber invariants and seat_distance bounds [9.0, 80.0]."""
        exm_evbusu_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_evbusu_incide_issues.append("EXM-evbusu-05: missing incident_slip_id")
        if self.seat_distance_evbusu < 9.0 or self.seat_distance_evbusu > 80.0:
            exm_evbusu_incide_issues.append(f"EXM-evbusu-05: seat_distance={self.seat_distance_evbusu} outside [9.0, 80.0]")
        if self.examinations_evbusu_stage not in EXM_EVENT_BUS_SUBSCRIBER_STATES:
            exm_evbusu_incide_issues.append(f"EXM-evbusu-05: invalid stage {self.examinations_evbusu_stage}")
        return len(exm_evbusu_incide_issues) == 0, exm_evbusu_incide_issues


class ExaminationsEventBusSubscriberIncidentSlipProcessor:
    """Domain Event Bus Subscriber processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 80
    EXM_INCIDENT_SLIP_FACTOR = 1.27

    def __init__(self):
        self._exm_evbusu_incide_registry: Dict[str, ExaminationsEventBusSubscriberIncidentSlipRecord] = {}
        self._exm_evbusu_incide_audit: List[str] = []

    def upsert_incident_slip_evbusu(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsEventBusSubscriberIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in event_bus_subscriber."""
        exm_evbusu_incide_rec = ExaminationsEventBusSubscriberIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_evbusu_stage=stage,
            seat_distance_evbusu=float(value),
        )
        self._exm_evbusu_incide_registry[rec_id] = exm_evbusu_incide_rec
        self._exm_evbusu_incide_audit.append(f"EXM:evbusu:IncidentSlip:{rec_id}={value:.2f}")
        return exm_evbusu_incide_rec

    def quantiles_incident_slip_band(self, exm_evbusu_incide_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for IncidentSlip seat_distance."""
        if not exm_evbusu_incide_values:
            return {"entity": "IncidentSlip", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_evbusu_incide_sorted = sorted(round(v * self.EXM_INCIDENT_SLIP_FACTOR + 4.1, 4) for v in exm_evbusu_incide_values)
        exm_evbusu_incide_k = len(exm_evbusu_incide_sorted) - 1
        exm_evbusu_incide_p25 = exm_evbusu_incide_sorted[int(0.25 * exm_evbusu_incide_k)]
        exm_evbusu_incide_p50 = exm_evbusu_incide_sorted[int(0.50 * exm_evbusu_incide_k)]
        exm_evbusu_incide_p90 = exm_evbusu_incide_sorted[int(0.90 * exm_evbusu_incide_k)]
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "p25": exm_evbusu_incide_p25,
            "p50": exm_evbusu_incide_p50,
            "p90": exm_evbusu_incide_p90,
        }

    def filter_incident_slip_above_evbusu(self, min_seat_distance: float = 23.0) -> List[ExaminationsEventBusSubscriberIncidentSlipRecord]:
        """Return IncidentSlip records in event_bus_subscriber where seat_distance_evbusu >= threshold."""
        return [r for r in self._exm_evbusu_incide_registry.values() if r.seat_distance_evbusu >= min_seat_distance]

    def export_incident_slip_snapshot_evbusu(self) -> str:
        """Serialize IncidentSlip event_bus_subscriber registry state as JSON snapshot."""
        exm_evbusu_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_evbusu_stage,
                "seat_distance": r.seat_distance_evbusu,
                "score": r.compute_incident_slip_score_evbusu(),
            }
            for r in self._exm_evbusu_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "event_bus_subscriber", "entity": "IncidentSlip", "rows": exm_evbusu_incide_rows}, indent=2)

@dataclass
class ExaminationsEventBusSubscriberPaperVariantRecord:
    """Domain Event Bus Subscriber record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_evbusu_stage: str = "SEATED"
    duration_min_evbusu: float = 22.0
    exm_evbusu_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "evbusu", "paper_variant"])
    exm_evbusu_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_evbusu(self, weight: float = 1.44) -> float:
        """Evaluate evbusu weighted duration_min score for PaperVariant."""
        exm_evbusu_paper__raw = (self.duration_min_evbusu * weight) + 2.0
        exm_evbusu_paper__clamped = max(20.0, min(109.0, exm_evbusu_paper__raw))
        return round(exm_evbusu_paper__clamped, 4)

    def validate_paper_variant_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant event_bus_subscriber invariants and duration_min bounds [20.0, 109.0]."""
        exm_evbusu_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_evbusu_paper__issues.append("EXM-evbusu-06: missing paper_variant_id")
        if self.duration_min_evbusu < 20.0 or self.duration_min_evbusu > 109.0:
            exm_evbusu_paper__issues.append(f"EXM-evbusu-06: duration_min={self.duration_min_evbusu} outside [20.0, 109.0]")
        if self.examinations_evbusu_stage not in EXM_EVENT_BUS_SUBSCRIBER_STATES:
            exm_evbusu_paper__issues.append(f"EXM-evbusu-06: invalid stage {self.examinations_evbusu_stage}")
        return len(exm_evbusu_paper__issues) == 0, exm_evbusu_paper__issues


class ExaminationsEventBusSubscriberPaperVariantProcessor:
    """Domain Event Bus Subscriber processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 109
    EXM_PAPER_VARIANT_FACTOR = 1.44

    def __init__(self):
        self._exm_evbusu_paper__registry: Dict[str, ExaminationsEventBusSubscriberPaperVariantRecord] = {}
        self._exm_evbusu_paper__audit: List[str] = []

    def upsert_paper_variant_evbusu(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsEventBusSubscriberPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in event_bus_subscriber."""
        exm_evbusu_paper__rec = ExaminationsEventBusSubscriberPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_evbusu_stage=stage,
            duration_min_evbusu=float(value),
        )
        self._exm_evbusu_paper__registry[rec_id] = exm_evbusu_paper__rec
        self._exm_evbusu_paper__audit.append(f"EXM:evbusu:PaperVariant:{rec_id}={value:.2f}")
        return exm_evbusu_paper__rec

    def audit_paper_variant_drift(self, exm_evbusu_paper__obs: List[float]) -> Dict[str, Any]:
        """Evaluate PaperVariant threshold drift and integrity digest."""
        exm_evbusu_paper__breaches = [x for x in exm_evbusu_paper__obs if x < 20.0 or x > 109.0]
        exm_evbusu_paper__digest_src = f"EXM:evbusu:PaperVariant:{len(exm_evbusu_paper__obs)}:{len(exm_evbusu_paper__breaches)}"
        exm_evbusu_paper__digest = hashlib.sha256(exm_evbusu_paper__digest_src.encode("utf-8")).hexdigest()[:16]
        exm_evbusu_paper__ratio = round(len(exm_evbusu_paper__breaches) / float(len(exm_evbusu_paper__obs)), 4) if exm_evbusu_paper__obs else 0.0
        return {
            "entity": "PaperVariant",
            "total": len(exm_evbusu_paper__obs),
            "breaches": len(exm_evbusu_paper__breaches),
            "breach_ratio": exm_evbusu_paper__ratio,
            "digest": exm_evbusu_paper__digest,
        }

    def filter_paper_variant_above_evbusu(self, min_duration_min: float = 37.5) -> List[ExaminationsEventBusSubscriberPaperVariantRecord]:
        """Return PaperVariant records in event_bus_subscriber where duration_min_evbusu >= threshold."""
        return [r for r in self._exm_evbusu_paper__registry.values() if r.duration_min_evbusu >= min_duration_min]

    def export_paper_variant_snapshot_evbusu(self) -> str:
        """Serialize PaperVariant event_bus_subscriber registry state as JSON snapshot."""
        exm_evbusu_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_evbusu_stage,
                "duration_min": r.duration_min_evbusu,
                "score": r.compute_paper_variant_score_evbusu(),
            }
            for r in self._exm_evbusu_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "event_bus_subscriber", "entity": "PaperVariant", "rows": exm_evbusu_paper__rows}, indent=2)
