"""Enterprise LMS Examinations: Performance Telemetry Collector.

Domain Code: EXM | Module: examinations.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_TELEMETRY_COLLECTOR_VERSION = "2.6.7"
EXM_TELEMETRY_COLLECTOR_SEED = 277
EXM_TELEMETRY_COLLECTOR_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_TELEMETRY_COLLECTOR_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsTelemetryCollectorDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.52
    duration_min: float = 1.35
    variant_skew: float = 17.0
    violation_idx: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_telemetry_collector_277"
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

class ExaminationsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Examinations (EXM)."""

    def __init__(self, window_limit: int = 477):
        self.window_limit = window_limit
        self._examinations_samples: Dict[str, List[float]] = defaultdict(list)
        self._examinations_counters: Dict[str, int] = defaultdict(int)

    def record_exam_blueprint_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._examinations_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._examinations_counters[operation] += 1

    def percentiles_seating_grid(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for SeatingGrid."""
        vals = sorted(self._examinations_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class ExaminationsTelemetryCollectorExamBlueprintRecord:
    """Performance Telemetry Collector record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_teco_stage: str = "SCHEDULED"
    seat_distance_teco: float = 6.2
    exm_teco_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "teco", "exam_blueprint"])
    exm_teco_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_teco(self, weight: float = 1.22) -> float:
        """Evaluate teco weighted seat_distance score for ExamBlueprint."""
        exm_teco_exam_b_raw = (self.seat_distance_teco * weight) + 3.2
        exm_teco_exam_b_clamped = max(3.0, min(177.0, exm_teco_exam_b_raw))
        return round(exm_teco_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint telemetry_collector invariants and seat_distance bounds [3.0, 177.0]."""
        exm_teco_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_teco_exam_b_issues.append("EXM-teco-01: missing exam_blueprint_id")
        if self.seat_distance_teco < 3.0 or self.seat_distance_teco > 177.0:
            exm_teco_exam_b_issues.append(f"EXM-teco-01: seat_distance={self.seat_distance_teco} outside [3.0, 177.0]")
        if self.examinations_teco_stage not in EXM_TELEMETRY_COLLECTOR_STATES:
            exm_teco_exam_b_issues.append(f"EXM-teco-01: invalid stage {self.examinations_teco_stage}")
        return len(exm_teco_exam_b_issues) == 0, exm_teco_exam_b_issues


class ExaminationsTelemetryCollectorExamBlueprintProcessor:
    """Performance Telemetry Collector processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 177
    EXM_EXAM_BLUEPRINT_FACTOR = 1.22

    def __init__(self):
        self._exm_teco_exam_b_registry: Dict[str, ExaminationsTelemetryCollectorExamBlueprintRecord] = {}
        self._exm_teco_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_teco(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsTelemetryCollectorExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in telemetry_collector."""
        exm_teco_exam_b_rec = ExaminationsTelemetryCollectorExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_teco_stage=stage,
            seat_distance_teco=float(value),
        )
        self._exm_teco_exam_b_registry[rec_id] = exm_teco_exam_b_rec
        self._exm_teco_exam_b_audit.append(f"EXM:teco:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_teco_exam_b_rec

    def quantiles_exam_blueprint_band(self, exm_teco_exam_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExamBlueprint seat_distance."""
        if not exm_teco_exam_b_values:
            return {"entity": "ExamBlueprint", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_teco_exam_b_sorted = sorted(round(v * self.EXM_EXAM_BLUEPRINT_FACTOR + 3.2, 4) for v in exm_teco_exam_b_values)
        exm_teco_exam_b_k = len(exm_teco_exam_b_sorted) - 1
        exm_teco_exam_b_p25 = exm_teco_exam_b_sorted[int(0.25 * exm_teco_exam_b_k)]
        exm_teco_exam_b_p50 = exm_teco_exam_b_sorted[int(0.50 * exm_teco_exam_b_k)]
        exm_teco_exam_b_p90 = exm_teco_exam_b_sorted[int(0.90 * exm_teco_exam_b_k)]
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "p25": exm_teco_exam_b_p25,
            "p50": exm_teco_exam_b_p50,
            "p90": exm_teco_exam_b_p90,
        }

    def filter_exam_blueprint_above_teco(self, min_seat_distance: float = 3.0) -> List[ExaminationsTelemetryCollectorExamBlueprintRecord]:
        """Return ExamBlueprint records in telemetry_collector where seat_distance_teco >= threshold."""
        return [r for r in self._exm_teco_exam_b_registry.values() if r.seat_distance_teco >= min_seat_distance]

    def export_exam_blueprint_snapshot_teco(self) -> str:
        """Serialize ExamBlueprint telemetry_collector registry state as JSON snapshot."""
        exm_teco_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_teco_stage,
                "seat_distance": r.seat_distance_teco,
                "score": r.compute_exam_blueprint_score_teco(),
            }
            for r in self._exm_teco_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "telemetry_collector", "entity": "ExamBlueprint", "rows": exm_teco_exam_b_rows}, indent=2)

@dataclass
class ExaminationsTelemetryCollectorSeatingGridRecord:
    """Performance Telemetry Collector record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_teco_stage: str = "SEATED"
    duration_min_teco: float = 16.7
    exm_teco_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "teco", "seating_grid"])
    exm_teco_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_teco(self, weight: float = 1.39) -> float:
        """Evaluate teco weighted duration_min score for SeatingGrid."""
        exm_teco_seatin_raw = (self.duration_min_teco * weight) + 2.7
        exm_teco_seatin_clamped = max(14.0, min(56.0, exm_teco_seatin_raw))
        return round(exm_teco_seatin_clamped, 4)

    def validate_seating_grid_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid telemetry_collector invariants and duration_min bounds [14.0, 56.0]."""
        exm_teco_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_teco_seatin_issues.append("EXM-teco-02: missing seating_grid_id")
        if self.duration_min_teco < 14.0 or self.duration_min_teco > 56.0:
            exm_teco_seatin_issues.append(f"EXM-teco-02: duration_min={self.duration_min_teco} outside [14.0, 56.0]")
        if self.examinations_teco_stage not in EXM_TELEMETRY_COLLECTOR_STATES:
            exm_teco_seatin_issues.append(f"EXM-teco-02: invalid stage {self.examinations_teco_stage}")
        return len(exm_teco_seatin_issues) == 0, exm_teco_seatin_issues


class ExaminationsTelemetryCollectorSeatingGridProcessor:
    """Performance Telemetry Collector processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 56
    EXM_SEATING_GRID_FACTOR = 1.39

    def __init__(self):
        self._exm_teco_seatin_registry: Dict[str, ExaminationsTelemetryCollectorSeatingGridRecord] = {}
        self._exm_teco_seatin_audit: List[str] = []

    def upsert_seating_grid_teco(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsTelemetryCollectorSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in telemetry_collector."""
        exm_teco_seatin_rec = ExaminationsTelemetryCollectorSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_teco_stage=stage,
            duration_min_teco=float(value),
        )
        self._exm_teco_seatin_registry[rec_id] = exm_teco_seatin_rec
        self._exm_teco_seatin_audit.append(f"EXM:teco:SeatingGrid:{rec_id}={value:.2f}")
        return exm_teco_seatin_rec

    def audit_seating_grid_drift(self, exm_teco_seatin_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SeatingGrid threshold drift and integrity digest."""
        exm_teco_seatin_breaches = [x for x in exm_teco_seatin_obs if x < 14.0 or x > 56.0]
        exm_teco_seatin_digest_src = f"EXM:teco:SeatingGrid:{len(exm_teco_seatin_obs)}:{len(exm_teco_seatin_breaches)}"
        exm_teco_seatin_digest = hashlib.sha256(exm_teco_seatin_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_teco_seatin_ratio = round(len(exm_teco_seatin_breaches) / float(len(exm_teco_seatin_obs)), 4) if exm_teco_seatin_obs else 0.0
        return {
            "entity": "SeatingGrid",
            "total": len(exm_teco_seatin_obs),
            "breaches": len(exm_teco_seatin_breaches),
            "breach_ratio": exm_teco_seatin_ratio,
            "digest": exm_teco_seatin_digest,
        }

    def filter_seating_grid_above_teco(self, min_duration_min: float = 17.5) -> List[ExaminationsTelemetryCollectorSeatingGridRecord]:
        """Return SeatingGrid records in telemetry_collector where duration_min_teco >= threshold."""
        return [r for r in self._exm_teco_seatin_registry.values() if r.duration_min_teco >= min_duration_min]

    def export_seating_grid_snapshot_teco(self) -> str:
        """Serialize SeatingGrid telemetry_collector registry state as JSON snapshot."""
        exm_teco_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_teco_stage,
                "duration_min": r.duration_min_teco,
                "score": r.compute_seating_grid_score_teco(),
            }
            for r in self._exm_teco_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "telemetry_collector", "entity": "SeatingGrid", "rows": exm_teco_seatin_rows}, indent=2)

@dataclass
class ExaminationsTelemetryCollectorProctorRosterRecord:
    """Performance Telemetry Collector record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_teco_stage: str = "IN_PROGRESS"
    variant_skew_teco: float = 27.2
    exm_teco_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "teco", "proctor_roster"])
    exm_teco_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_teco(self, weight: float = 1.56) -> float:
        """Evaluate teco weighted variant_skew score for ProctorRoster."""
        exm_teco_procto_raw = (self.variant_skew_teco * weight) + 2.2
        exm_teco_procto_clamped = max(25.0, min(85.0, exm_teco_procto_raw))
        return round(exm_teco_procto_clamped, 4)

    def validate_proctor_roster_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster telemetry_collector invariants and variant_skew bounds [25.0, 85.0]."""
        exm_teco_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_teco_procto_issues.append("EXM-teco-03: missing proctor_roster_id")
        if self.variant_skew_teco < 25.0 or self.variant_skew_teco > 85.0:
            exm_teco_procto_issues.append(f"EXM-teco-03: variant_skew={self.variant_skew_teco} outside [25.0, 85.0]")
        if self.examinations_teco_stage not in EXM_TELEMETRY_COLLECTOR_STATES:
            exm_teco_procto_issues.append(f"EXM-teco-03: invalid stage {self.examinations_teco_stage}")
        return len(exm_teco_procto_issues) == 0, exm_teco_procto_issues


class ExaminationsTelemetryCollectorProctorRosterProcessor:
    """Performance Telemetry Collector processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 85
    EXM_PROCTOR_ROSTER_FACTOR = 1.56

    def __init__(self):
        self._exm_teco_procto_registry: Dict[str, ExaminationsTelemetryCollectorProctorRosterRecord] = {}
        self._exm_teco_procto_audit: List[str] = []

    def upsert_proctor_roster_teco(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsTelemetryCollectorProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in telemetry_collector."""
        exm_teco_procto_rec = ExaminationsTelemetryCollectorProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_teco_stage=stage,
            variant_skew_teco=float(value),
        )
        self._exm_teco_procto_registry[rec_id] = exm_teco_procto_rec
        self._exm_teco_procto_audit.append(f"EXM:teco:ProctorRoster:{rec_id}={value:.2f}")
        return exm_teco_procto_rec

    def entropy_proctor_roster_buckets(self, exm_teco_procto_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ProctorRoster."""
        if not exm_teco_procto_points:
            return {"entity": "ProctorRoster", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        exm_teco_procto_lo, exm_teco_procto_hi = min(exm_teco_procto_points), max(exm_teco_procto_points)
        exm_teco_procto_span = (exm_teco_procto_hi - exm_teco_procto_lo) or 1.0
        exm_teco_procto_hist = [0] * bins
        for exm_teco_procto_p in exm_teco_procto_points:
            exm_teco_procto_bi = min(bins - 1, int(((exm_teco_procto_p - exm_teco_procto_lo) / exm_teco_procto_span) * bins))
            exm_teco_procto_hist[exm_teco_procto_bi] += 1
        exm_teco_procto_tot = float(len(exm_teco_procto_points))
        exm_teco_procto_ent = -sum((c / exm_teco_procto_tot) * math.log2(c / exm_teco_procto_tot) for c in exm_teco_procto_hist if c > 0)
        return {
            "entity": "ProctorRoster",
            "bins": exm_teco_procto_hist,
            "entropy": round(exm_teco_procto_ent, 4),
        }

    def filter_proctor_roster_above_teco(self, min_variant_skew: float = 32.0) -> List[ExaminationsTelemetryCollectorProctorRosterRecord]:
        """Return ProctorRoster records in telemetry_collector where variant_skew_teco >= threshold."""
        return [r for r in self._exm_teco_procto_registry.values() if r.variant_skew_teco >= min_variant_skew]

    def export_proctor_roster_snapshot_teco(self) -> str:
        """Serialize ProctorRoster telemetry_collector registry state as JSON snapshot."""
        exm_teco_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_teco_stage,
                "variant_skew": r.variant_skew_teco,
                "score": r.compute_proctor_roster_score_teco(),
            }
            for r in self._exm_teco_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "telemetry_collector", "entity": "ProctorRoster", "rows": exm_teco_procto_rows}, indent=2)

@dataclass
class ExaminationsTelemetryCollectorTimerLockRecord:
    """Performance Telemetry Collector record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_teco_stage: str = "SUBMITTED"
    violation_idx_teco: float = 12.7
    exm_teco_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "teco", "timer_lock"])
    exm_teco_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_teco(self, weight: float = 1.73) -> float:
        """Evaluate teco weighted violation_idx score for TimerLock."""
        exm_teco_timer__raw = (self.violation_idx_teco * weight) + 1.7
        exm_teco_timer__clamped = max(11.0, min(114.0, exm_teco_timer__raw))
        return round(exm_teco_timer__clamped, 4)

    def validate_timer_lock_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock telemetry_collector invariants and violation_idx bounds [11.0, 114.0]."""
        exm_teco_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_teco_timer__issues.append("EXM-teco-04: missing timer_lock_id")
        if self.violation_idx_teco < 11.0 or self.violation_idx_teco > 114.0:
            exm_teco_timer__issues.append(f"EXM-teco-04: violation_idx={self.violation_idx_teco} outside [11.0, 114.0]")
        if self.examinations_teco_stage not in EXM_TELEMETRY_COLLECTOR_STATES:
            exm_teco_timer__issues.append(f"EXM-teco-04: invalid stage {self.examinations_teco_stage}")
        return len(exm_teco_timer__issues) == 0, exm_teco_timer__issues


class ExaminationsTelemetryCollectorTimerLockProcessor:
    """Performance Telemetry Collector processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 114
    EXM_TIMER_LOCK_FACTOR = 1.73

    def __init__(self):
        self._exm_teco_timer__registry: Dict[str, ExaminationsTelemetryCollectorTimerLockRecord] = {}
        self._exm_teco_timer__audit: List[str] = []

    def upsert_timer_lock_teco(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsTelemetryCollectorTimerLockRecord:
        """Create or update TimerLock record with violation_idx in telemetry_collector."""
        exm_teco_timer__rec = ExaminationsTelemetryCollectorTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_teco_stage=stage,
            violation_idx_teco=float(value),
        )
        self._exm_teco_timer__registry[rec_id] = exm_teco_timer__rec
        self._exm_teco_timer__audit.append(f"EXM:teco:TimerLock:{rec_id}={value:.2f}")
        return exm_teco_timer__rec

    def evaluate_timer_lock_cohort(self, exm_teco_timer__samples: List[float]) -> Dict[str, Any]:
        """Compute TimerLock cohort dispersion and z-score outlier count."""
        if not exm_teco_timer__samples:
            return {"entity": "TimerLock", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        exm_teco_timer__scaled = [round((v * self.EXM_TIMER_LOCK_FACTOR) + 1.7, 4) for v in exm_teco_timer__samples]
        exm_teco_timer__n = len(exm_teco_timer__scaled)
        exm_teco_timer__mean = sum(exm_teco_timer__scaled) / float(exm_teco_timer__n)
        exm_teco_timer__var = sum((x - exm_teco_timer__mean) ** 2 for x in exm_teco_timer__scaled) / float(exm_teco_timer__n)
        exm_teco_timer__std = math.sqrt(exm_teco_timer__var) or 1e-6
        exm_teco_timer__outliers = sum(1 for x in exm_teco_timer__scaled if abs(x - exm_teco_timer__mean) > 2.0 * exm_teco_timer__std)
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "count": exm_teco_timer__n,
            "mean": round(exm_teco_timer__mean, 4),
            "std_dev": round(exm_teco_timer__std, 4),
            "outliers": exm_teco_timer__outliers,
        }

    def filter_timer_lock_above_teco(self, min_violation_idx: float = 21.5) -> List[ExaminationsTelemetryCollectorTimerLockRecord]:
        """Return TimerLock records in telemetry_collector where violation_idx_teco >= threshold."""
        return [r for r in self._exm_teco_timer__registry.values() if r.violation_idx_teco >= min_violation_idx]

    def export_timer_lock_snapshot_teco(self) -> str:
        """Serialize TimerLock telemetry_collector registry state as JSON snapshot."""
        exm_teco_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_teco_stage,
                "violation_idx": r.violation_idx_teco,
                "score": r.compute_timer_lock_score_teco(),
            }
            for r in self._exm_teco_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "telemetry_collector", "entity": "TimerLock", "rows": exm_teco_timer__rows}, indent=2)

@dataclass
class ExaminationsTelemetryCollectorIncidentSlipRecord:
    """Performance Telemetry Collector record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_teco_stage: str = "SCHEDULED"
    seat_distance_teco: float = 23.2
    exm_teco_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "teco", "incident_slip"])
    exm_teco_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_teco(self, weight: float = 1.05) -> float:
        """Evaluate teco weighted seat_distance score for IncidentSlip."""
        exm_teco_incide_raw = (self.seat_distance_teco * weight) + 1.2
        exm_teco_incide_clamped = max(22.0, min(143.0, exm_teco_incide_raw))
        return round(exm_teco_incide_clamped, 4)

    def validate_incident_slip_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip telemetry_collector invariants and seat_distance bounds [22.0, 143.0]."""
        exm_teco_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_teco_incide_issues.append("EXM-teco-05: missing incident_slip_id")
        if self.seat_distance_teco < 22.0 or self.seat_distance_teco > 143.0:
            exm_teco_incide_issues.append(f"EXM-teco-05: seat_distance={self.seat_distance_teco} outside [22.0, 143.0]")
        if self.examinations_teco_stage not in EXM_TELEMETRY_COLLECTOR_STATES:
            exm_teco_incide_issues.append(f"EXM-teco-05: invalid stage {self.examinations_teco_stage}")
        return len(exm_teco_incide_issues) == 0, exm_teco_incide_issues


class ExaminationsTelemetryCollectorIncidentSlipProcessor:
    """Performance Telemetry Collector processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 143
    EXM_INCIDENT_SLIP_FACTOR = 1.05

    def __init__(self):
        self._exm_teco_incide_registry: Dict[str, ExaminationsTelemetryCollectorIncidentSlipRecord] = {}
        self._exm_teco_incide_audit: List[str] = []

    def upsert_incident_slip_teco(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsTelemetryCollectorIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in telemetry_collector."""
        exm_teco_incide_rec = ExaminationsTelemetryCollectorIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_teco_stage=stage,
            seat_distance_teco=float(value),
        )
        self._exm_teco_incide_registry[rec_id] = exm_teco_incide_rec
        self._exm_teco_incide_audit.append(f"EXM:teco:IncidentSlip:{rec_id}={value:.2f}")
        return exm_teco_incide_rec

    def smooth_incident_slip_series(self, exm_teco_incide_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over IncidentSlip seat_distance time series."""
        if not exm_teco_incide_series:
            return {"entity": "IncidentSlip", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        exm_teco_incide_ema = exm_teco_incide_series[0] * self.EXM_INCIDENT_SLIP_FACTOR
        exm_teco_incide_prev = exm_teco_incide_ema
        for exm_teco_incide_pt in exm_teco_incide_series[1:]:
            exm_teco_incide_prev = exm_teco_incide_ema
            exm_teco_incide_adj = (exm_teco_incide_pt * self.EXM_INCIDENT_SLIP_FACTOR) + 1.2
            exm_teco_incide_ema = (alpha * exm_teco_incide_adj) + ((1.0 - alpha) * exm_teco_incide_ema)
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "ema": round(exm_teco_incide_ema, 4),
            "slope": round(exm_teco_incide_ema - exm_teco_incide_prev, 4),
        }

    def filter_incident_slip_above_teco(self, min_seat_distance: float = 36.0) -> List[ExaminationsTelemetryCollectorIncidentSlipRecord]:
        """Return IncidentSlip records in telemetry_collector where seat_distance_teco >= threshold."""
        return [r for r in self._exm_teco_incide_registry.values() if r.seat_distance_teco >= min_seat_distance]

    def export_incident_slip_snapshot_teco(self) -> str:
        """Serialize IncidentSlip telemetry_collector registry state as JSON snapshot."""
        exm_teco_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_teco_stage,
                "seat_distance": r.seat_distance_teco,
                "score": r.compute_incident_slip_score_teco(),
            }
            for r in self._exm_teco_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "telemetry_collector", "entity": "IncidentSlip", "rows": exm_teco_incide_rows}, indent=2)

@dataclass
class ExaminationsTelemetryCollectorPaperVariantRecord:
    """Performance Telemetry Collector record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_teco_stage: str = "SEATED"
    duration_min_teco: float = 8.7
    exm_teco_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "teco", "paper_variant"])
    exm_teco_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_teco(self, weight: float = 1.22) -> float:
        """Evaluate teco weighted duration_min score for PaperVariant."""
        exm_teco_paper__raw = (self.duration_min_teco * weight) + 0.7
        exm_teco_paper__clamped = max(8.0, min(172.0, exm_teco_paper__raw))
        return round(exm_teco_paper__clamped, 4)

    def validate_paper_variant_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant telemetry_collector invariants and duration_min bounds [8.0, 172.0]."""
        exm_teco_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_teco_paper__issues.append("EXM-teco-06: missing paper_variant_id")
        if self.duration_min_teco < 8.0 or self.duration_min_teco > 172.0:
            exm_teco_paper__issues.append(f"EXM-teco-06: duration_min={self.duration_min_teco} outside [8.0, 172.0]")
        if self.examinations_teco_stage not in EXM_TELEMETRY_COLLECTOR_STATES:
            exm_teco_paper__issues.append(f"EXM-teco-06: invalid stage {self.examinations_teco_stage}")
        return len(exm_teco_paper__issues) == 0, exm_teco_paper__issues


class ExaminationsTelemetryCollectorPaperVariantProcessor:
    """Performance Telemetry Collector processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 172
    EXM_PAPER_VARIANT_FACTOR = 1.22

    def __init__(self):
        self._exm_teco_paper__registry: Dict[str, ExaminationsTelemetryCollectorPaperVariantRecord] = {}
        self._exm_teco_paper__audit: List[str] = []

    def upsert_paper_variant_teco(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsTelemetryCollectorPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in telemetry_collector."""
        exm_teco_paper__rec = ExaminationsTelemetryCollectorPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_teco_stage=stage,
            duration_min_teco=float(value),
        )
        self._exm_teco_paper__registry[rec_id] = exm_teco_paper__rec
        self._exm_teco_paper__audit.append(f"EXM:teco:PaperVariant:{rec_id}={value:.2f}")
        return exm_teco_paper__rec

    def quantiles_paper_variant_band(self, exm_teco_paper__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PaperVariant duration_min."""
        if not exm_teco_paper__values:
            return {"entity": "PaperVariant", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_teco_paper__sorted = sorted(round(v * self.EXM_PAPER_VARIANT_FACTOR + 0.7, 4) for v in exm_teco_paper__values)
        exm_teco_paper__k = len(exm_teco_paper__sorted) - 1
        exm_teco_paper__p25 = exm_teco_paper__sorted[int(0.25 * exm_teco_paper__k)]
        exm_teco_paper__p50 = exm_teco_paper__sorted[int(0.50 * exm_teco_paper__k)]
        exm_teco_paper__p90 = exm_teco_paper__sorted[int(0.90 * exm_teco_paper__k)]
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "p25": exm_teco_paper__p25,
            "p50": exm_teco_paper__p50,
            "p90": exm_teco_paper__p90,
        }

    def filter_paper_variant_above_teco(self, min_duration_min: float = 25.5) -> List[ExaminationsTelemetryCollectorPaperVariantRecord]:
        """Return PaperVariant records in telemetry_collector where duration_min_teco >= threshold."""
        return [r for r in self._exm_teco_paper__registry.values() if r.duration_min_teco >= min_duration_min]

    def export_paper_variant_snapshot_teco(self) -> str:
        """Serialize PaperVariant telemetry_collector registry state as JSON snapshot."""
        exm_teco_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_teco_stage,
                "duration_min": r.duration_min_teco,
                "score": r.compute_paper_variant_score_teco(),
            }
            for r in self._exm_teco_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "telemetry_collector", "entity": "PaperVariant", "rows": exm_teco_paper__rows}, indent=2)
