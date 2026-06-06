"""Enterprise LMS Examinations: Security Boundary Interceptor.

Domain Code: EXM | Module: examinations.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
EXM_SECURITY_INTERCEPTOR_SEED = 291
EXM_SECURITY_INTERCEPTOR_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_SECURITY_INTERCEPTOR_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsSecurityInterceptorDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.66
    duration_min: float = 2.05
    variant_skew: float = 31.0
    violation_idx: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_security_interceptor_291"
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

class ExaminationsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Examinations (EXM)."""

    def __init__(self, capacity: float = 31.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._examinations_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_exam_blueprint_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for ExamBlueprint actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._examinations_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._examinations_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._examinations_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_seating_grid_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from SeatingGrid input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class ExaminationsSecurityInterceptorExamBlueprintRecord:
    """Security Boundary Interceptor record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_sein_stage: str = "SCHEDULED"
    seat_distance_sein: float = 19.7
    exm_sein_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "exam_blueprint"])
    exm_sein_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_sein(self, weight: float = 1.36) -> float:
        """Evaluate sein weighted seat_distance score for ExamBlueprint."""
        exm_sein_exam_b_raw = (self.seat_distance_sein * weight) + 2.7
        exm_sein_exam_b_clamped = max(17.0, min(191.0, exm_sein_exam_b_raw))
        return round(exm_sein_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint security_interceptor invariants and seat_distance bounds [17.0, 191.0]."""
        exm_sein_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_sein_exam_b_issues.append("EXM-sein-01: missing exam_blueprint_id")
        if self.seat_distance_sein < 17.0 or self.seat_distance_sein > 191.0:
            exm_sein_exam_b_issues.append(f"EXM-sein-01: seat_distance={self.seat_distance_sein} outside [17.0, 191.0]")
        if self.examinations_sein_stage not in EXM_SECURITY_INTERCEPTOR_STATES:
            exm_sein_exam_b_issues.append(f"EXM-sein-01: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_exam_b_issues) == 0, exm_sein_exam_b_issues


class ExaminationsSecurityInterceptorExamBlueprintProcessor:
    """Security Boundary Interceptor processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 191
    EXM_EXAM_BLUEPRINT_FACTOR = 1.36

    def __init__(self):
        self._exm_sein_exam_b_registry: Dict[str, ExaminationsSecurityInterceptorExamBlueprintRecord] = {}
        self._exm_sein_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_sein(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsSecurityInterceptorExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in security_interceptor."""
        exm_sein_exam_b_rec = ExaminationsSecurityInterceptorExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_sein_stage=stage,
            seat_distance_sein=float(value),
        )
        self._exm_sein_exam_b_registry[rec_id] = exm_sein_exam_b_rec
        self._exm_sein_exam_b_audit.append(f"EXM:sein:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_sein_exam_b_rec

    def entropy_exam_blueprint_buckets(self, exm_sein_exam_b_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ExamBlueprint."""
        if not exm_sein_exam_b_points:
            return {"entity": "ExamBlueprint", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        exm_sein_exam_b_lo, exm_sein_exam_b_hi = min(exm_sein_exam_b_points), max(exm_sein_exam_b_points)
        exm_sein_exam_b_span = (exm_sein_exam_b_hi - exm_sein_exam_b_lo) or 1.0
        exm_sein_exam_b_hist = [0] * bins
        for exm_sein_exam_b_p in exm_sein_exam_b_points:
            exm_sein_exam_b_bi = min(bins - 1, int(((exm_sein_exam_b_p - exm_sein_exam_b_lo) / exm_sein_exam_b_span) * bins))
            exm_sein_exam_b_hist[exm_sein_exam_b_bi] += 1
        exm_sein_exam_b_tot = float(len(exm_sein_exam_b_points))
        exm_sein_exam_b_ent = -sum((c / exm_sein_exam_b_tot) * math.log2(c / exm_sein_exam_b_tot) for c in exm_sein_exam_b_hist if c > 0)
        return {
            "entity": "ExamBlueprint",
            "bins": exm_sein_exam_b_hist,
            "entropy": round(exm_sein_exam_b_ent, 4),
        }

    def filter_exam_blueprint_above_sein(self, min_seat_distance: float = 17.0) -> List[ExaminationsSecurityInterceptorExamBlueprintRecord]:
        """Return ExamBlueprint records in security_interceptor where seat_distance_sein >= threshold."""
        return [r for r in self._exm_sein_exam_b_registry.values() if r.seat_distance_sein >= min_seat_distance]

    def export_exam_blueprint_snapshot_sein(self) -> str:
        """Serialize ExamBlueprint security_interceptor registry state as JSON snapshot."""
        exm_sein_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_sein_stage,
                "seat_distance": r.seat_distance_sein,
                "score": r.compute_exam_blueprint_score_sein(),
            }
            for r in self._exm_sein_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "security_interceptor", "entity": "ExamBlueprint", "rows": exm_sein_exam_b_rows}, indent=2)

@dataclass
class ExaminationsSecurityInterceptorSeatingGridRecord:
    """Security Boundary Interceptor record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_sein_stage: str = "SEATED"
    duration_min_sein: float = 6.6
    exm_sein_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "seating_grid"])
    exm_sein_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_sein(self, weight: float = 1.53) -> float:
        """Evaluate sein weighted duration_min score for SeatingGrid."""
        exm_sein_seatin_raw = (self.duration_min_sein * weight) + 3.6
        exm_sein_seatin_clamped = max(3.0, min(70.0, exm_sein_seatin_raw))
        return round(exm_sein_seatin_clamped, 4)

    def validate_seating_grid_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid security_interceptor invariants and duration_min bounds [3.0, 70.0]."""
        exm_sein_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_sein_seatin_issues.append("EXM-sein-02: missing seating_grid_id")
        if self.duration_min_sein < 3.0 or self.duration_min_sein > 70.0:
            exm_sein_seatin_issues.append(f"EXM-sein-02: duration_min={self.duration_min_sein} outside [3.0, 70.0]")
        if self.examinations_sein_stage not in EXM_SECURITY_INTERCEPTOR_STATES:
            exm_sein_seatin_issues.append(f"EXM-sein-02: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_seatin_issues) == 0, exm_sein_seatin_issues


class ExaminationsSecurityInterceptorSeatingGridProcessor:
    """Security Boundary Interceptor processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 70
    EXM_SEATING_GRID_FACTOR = 1.53

    def __init__(self):
        self._exm_sein_seatin_registry: Dict[str, ExaminationsSecurityInterceptorSeatingGridRecord] = {}
        self._exm_sein_seatin_audit: List[str] = []

    def upsert_seating_grid_sein(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsSecurityInterceptorSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in security_interceptor."""
        exm_sein_seatin_rec = ExaminationsSecurityInterceptorSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_sein_stage=stage,
            duration_min_sein=float(value),
        )
        self._exm_sein_seatin_registry[rec_id] = exm_sein_seatin_rec
        self._exm_sein_seatin_audit.append(f"EXM:sein:SeatingGrid:{rec_id}={value:.2f}")
        return exm_sein_seatin_rec

    def evaluate_seating_grid_cohort(self, exm_sein_seatin_samples: List[float]) -> Dict[str, Any]:
        """Compute SeatingGrid cohort dispersion and z-score outlier count."""
        if not exm_sein_seatin_samples:
            return {"entity": "SeatingGrid", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        exm_sein_seatin_scaled = [round((v * self.EXM_SEATING_GRID_FACTOR) + 3.6, 4) for v in exm_sein_seatin_samples]
        exm_sein_seatin_n = len(exm_sein_seatin_scaled)
        exm_sein_seatin_mean = sum(exm_sein_seatin_scaled) / float(exm_sein_seatin_n)
        exm_sein_seatin_var = sum((x - exm_sein_seatin_mean) ** 2 for x in exm_sein_seatin_scaled) / float(exm_sein_seatin_n)
        exm_sein_seatin_std = math.sqrt(exm_sein_seatin_var) or 1e-6
        exm_sein_seatin_outliers = sum(1 for x in exm_sein_seatin_scaled if abs(x - exm_sein_seatin_mean) > 2.0 * exm_sein_seatin_std)
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "count": exm_sein_seatin_n,
            "mean": round(exm_sein_seatin_mean, 4),
            "std_dev": round(exm_sein_seatin_std, 4),
            "outliers": exm_sein_seatin_outliers,
        }

    def filter_seating_grid_above_sein(self, min_duration_min: float = 6.5) -> List[ExaminationsSecurityInterceptorSeatingGridRecord]:
        """Return SeatingGrid records in security_interceptor where duration_min_sein >= threshold."""
        return [r for r in self._exm_sein_seatin_registry.values() if r.duration_min_sein >= min_duration_min]

    def export_seating_grid_snapshot_sein(self) -> str:
        """Serialize SeatingGrid security_interceptor registry state as JSON snapshot."""
        exm_sein_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_sein_stage,
                "duration_min": r.duration_min_sein,
                "score": r.compute_seating_grid_score_sein(),
            }
            for r in self._exm_sein_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "security_interceptor", "entity": "SeatingGrid", "rows": exm_sein_seatin_rows}, indent=2)

@dataclass
class ExaminationsSecurityInterceptorProctorRosterRecord:
    """Security Boundary Interceptor record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_sein_stage: str = "IN_PROGRESS"
    variant_skew_sein: float = 18.5
    exm_sein_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "proctor_roster"])
    exm_sein_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_sein(self, weight: float = 1.7) -> float:
        """Evaluate sein weighted variant_skew score for ProctorRoster."""
        exm_sein_procto_raw = (self.variant_skew_sein * weight) + 4.5
        exm_sein_procto_clamped = max(14.0, min(99.0, exm_sein_procto_raw))
        return round(exm_sein_procto_clamped, 4)

    def validate_proctor_roster_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster security_interceptor invariants and variant_skew bounds [14.0, 99.0]."""
        exm_sein_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_sein_procto_issues.append("EXM-sein-03: missing proctor_roster_id")
        if self.variant_skew_sein < 14.0 or self.variant_skew_sein > 99.0:
            exm_sein_procto_issues.append(f"EXM-sein-03: variant_skew={self.variant_skew_sein} outside [14.0, 99.0]")
        if self.examinations_sein_stage not in EXM_SECURITY_INTERCEPTOR_STATES:
            exm_sein_procto_issues.append(f"EXM-sein-03: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_procto_issues) == 0, exm_sein_procto_issues


class ExaminationsSecurityInterceptorProctorRosterProcessor:
    """Security Boundary Interceptor processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 99
    EXM_PROCTOR_ROSTER_FACTOR = 1.7

    def __init__(self):
        self._exm_sein_procto_registry: Dict[str, ExaminationsSecurityInterceptorProctorRosterRecord] = {}
        self._exm_sein_procto_audit: List[str] = []

    def upsert_proctor_roster_sein(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsSecurityInterceptorProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in security_interceptor."""
        exm_sein_procto_rec = ExaminationsSecurityInterceptorProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_sein_stage=stage,
            variant_skew_sein=float(value),
        )
        self._exm_sein_procto_registry[rec_id] = exm_sein_procto_rec
        self._exm_sein_procto_audit.append(f"EXM:sein:ProctorRoster:{rec_id}={value:.2f}")
        return exm_sein_procto_rec

    def smooth_proctor_roster_series(self, exm_sein_procto_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over ProctorRoster variant_skew time series."""
        if not exm_sein_procto_series:
            return {"entity": "ProctorRoster", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        exm_sein_procto_ema = exm_sein_procto_series[0] * self.EXM_PROCTOR_ROSTER_FACTOR
        exm_sein_procto_prev = exm_sein_procto_ema
        for exm_sein_procto_pt in exm_sein_procto_series[1:]:
            exm_sein_procto_prev = exm_sein_procto_ema
            exm_sein_procto_adj = (exm_sein_procto_pt * self.EXM_PROCTOR_ROSTER_FACTOR) + 4.5
            exm_sein_procto_ema = (alpha * exm_sein_procto_adj) + ((1.0 - alpha) * exm_sein_procto_ema)
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "ema": round(exm_sein_procto_ema, 4),
            "slope": round(exm_sein_procto_ema - exm_sein_procto_prev, 4),
        }

    def filter_proctor_roster_above_sein(self, min_variant_skew: float = 21.0) -> List[ExaminationsSecurityInterceptorProctorRosterRecord]:
        """Return ProctorRoster records in security_interceptor where variant_skew_sein >= threshold."""
        return [r for r in self._exm_sein_procto_registry.values() if r.variant_skew_sein >= min_variant_skew]

    def export_proctor_roster_snapshot_sein(self) -> str:
        """Serialize ProctorRoster security_interceptor registry state as JSON snapshot."""
        exm_sein_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_sein_stage,
                "variant_skew": r.variant_skew_sein,
                "score": r.compute_proctor_roster_score_sein(),
            }
            for r in self._exm_sein_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "security_interceptor", "entity": "ProctorRoster", "rows": exm_sein_procto_rows}, indent=2)

@dataclass
class ExaminationsSecurityInterceptorTimerLockRecord:
    """Security Boundary Interceptor record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_sein_stage: str = "SUBMITTED"
    violation_idx_sein: float = 25.7
    exm_sein_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "timer_lock"])
    exm_sein_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_sein(self, weight: float = 1.02) -> float:
        """Evaluate sein weighted violation_idx score for TimerLock."""
        exm_sein_timer__raw = (self.violation_idx_sein * weight) + 0.7
        exm_sein_timer__clamped = max(25.0, min(128.0, exm_sein_timer__raw))
        return round(exm_sein_timer__clamped, 4)

    def validate_timer_lock_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock security_interceptor invariants and violation_idx bounds [25.0, 128.0]."""
        exm_sein_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_sein_timer__issues.append("EXM-sein-04: missing timer_lock_id")
        if self.violation_idx_sein < 25.0 or self.violation_idx_sein > 128.0:
            exm_sein_timer__issues.append(f"EXM-sein-04: violation_idx={self.violation_idx_sein} outside [25.0, 128.0]")
        if self.examinations_sein_stage not in EXM_SECURITY_INTERCEPTOR_STATES:
            exm_sein_timer__issues.append(f"EXM-sein-04: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_timer__issues) == 0, exm_sein_timer__issues


class ExaminationsSecurityInterceptorTimerLockProcessor:
    """Security Boundary Interceptor processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 128
    EXM_TIMER_LOCK_FACTOR = 1.02

    def __init__(self):
        self._exm_sein_timer__registry: Dict[str, ExaminationsSecurityInterceptorTimerLockRecord] = {}
        self._exm_sein_timer__audit: List[str] = []

    def upsert_timer_lock_sein(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsSecurityInterceptorTimerLockRecord:
        """Create or update TimerLock record with violation_idx in security_interceptor."""
        exm_sein_timer__rec = ExaminationsSecurityInterceptorTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_sein_stage=stage,
            violation_idx_sein=float(value),
        )
        self._exm_sein_timer__registry[rec_id] = exm_sein_timer__rec
        self._exm_sein_timer__audit.append(f"EXM:sein:TimerLock:{rec_id}={value:.2f}")
        return exm_sein_timer__rec

    def quantiles_timer_lock_band(self, exm_sein_timer__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TimerLock violation_idx."""
        if not exm_sein_timer__values:
            return {"entity": "TimerLock", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_sein_timer__sorted = sorted(round(v * self.EXM_TIMER_LOCK_FACTOR + 0.7, 4) for v in exm_sein_timer__values)
        exm_sein_timer__k = len(exm_sein_timer__sorted) - 1
        exm_sein_timer__p25 = exm_sein_timer__sorted[int(0.25 * exm_sein_timer__k)]
        exm_sein_timer__p50 = exm_sein_timer__sorted[int(0.50 * exm_sein_timer__k)]
        exm_sein_timer__p90 = exm_sein_timer__sorted[int(0.90 * exm_sein_timer__k)]
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "p25": exm_sein_timer__p25,
            "p50": exm_sein_timer__p50,
            "p90": exm_sein_timer__p90,
        }

    def filter_timer_lock_above_sein(self, min_violation_idx: float = 35.5) -> List[ExaminationsSecurityInterceptorTimerLockRecord]:
        """Return TimerLock records in security_interceptor where violation_idx_sein >= threshold."""
        return [r for r in self._exm_sein_timer__registry.values() if r.violation_idx_sein >= min_violation_idx]

    def export_timer_lock_snapshot_sein(self) -> str:
        """Serialize TimerLock security_interceptor registry state as JSON snapshot."""
        exm_sein_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_sein_stage,
                "violation_idx": r.violation_idx_sein,
                "score": r.compute_timer_lock_score_sein(),
            }
            for r in self._exm_sein_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "security_interceptor", "entity": "TimerLock", "rows": exm_sein_timer__rows}, indent=2)

@dataclass
class ExaminationsSecurityInterceptorIncidentSlipRecord:
    """Security Boundary Interceptor record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_sein_stage: str = "SCHEDULED"
    seat_distance_sein: float = 12.6
    exm_sein_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "incident_slip"])
    exm_sein_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_sein(self, weight: float = 1.19) -> float:
        """Evaluate sein weighted seat_distance score for IncidentSlip."""
        exm_sein_incide_raw = (self.seat_distance_sein * weight) + 1.6
        exm_sein_incide_clamped = max(11.0, min(157.0, exm_sein_incide_raw))
        return round(exm_sein_incide_clamped, 4)

    def validate_incident_slip_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip security_interceptor invariants and seat_distance bounds [11.0, 157.0]."""
        exm_sein_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_sein_incide_issues.append("EXM-sein-05: missing incident_slip_id")
        if self.seat_distance_sein < 11.0 or self.seat_distance_sein > 157.0:
            exm_sein_incide_issues.append(f"EXM-sein-05: seat_distance={self.seat_distance_sein} outside [11.0, 157.0]")
        if self.examinations_sein_stage not in EXM_SECURITY_INTERCEPTOR_STATES:
            exm_sein_incide_issues.append(f"EXM-sein-05: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_incide_issues) == 0, exm_sein_incide_issues


class ExaminationsSecurityInterceptorIncidentSlipProcessor:
    """Security Boundary Interceptor processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 157
    EXM_INCIDENT_SLIP_FACTOR = 1.19

    def __init__(self):
        self._exm_sein_incide_registry: Dict[str, ExaminationsSecurityInterceptorIncidentSlipRecord] = {}
        self._exm_sein_incide_audit: List[str] = []

    def upsert_incident_slip_sein(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsSecurityInterceptorIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in security_interceptor."""
        exm_sein_incide_rec = ExaminationsSecurityInterceptorIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_sein_stage=stage,
            seat_distance_sein=float(value),
        )
        self._exm_sein_incide_registry[rec_id] = exm_sein_incide_rec
        self._exm_sein_incide_audit.append(f"EXM:sein:IncidentSlip:{rec_id}={value:.2f}")
        return exm_sein_incide_rec

    def audit_incident_slip_drift(self, exm_sein_incide_obs: List[float]) -> Dict[str, Any]:
        """Evaluate IncidentSlip threshold drift and integrity digest."""
        exm_sein_incide_breaches = [x for x in exm_sein_incide_obs if x < 11.0 or x > 157.0]
        exm_sein_incide_digest_src = f"EXM:sein:IncidentSlip:{len(exm_sein_incide_obs)}:{len(exm_sein_incide_breaches)}"
        exm_sein_incide_digest = hashlib.sha256(exm_sein_incide_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_sein_incide_ratio = round(len(exm_sein_incide_breaches) / float(len(exm_sein_incide_obs)), 4) if exm_sein_incide_obs else 0.0
        return {
            "entity": "IncidentSlip",
            "total": len(exm_sein_incide_obs),
            "breaches": len(exm_sein_incide_breaches),
            "breach_ratio": exm_sein_incide_ratio,
            "digest": exm_sein_incide_digest,
        }

    def filter_incident_slip_above_sein(self, min_seat_distance: float = 25.0) -> List[ExaminationsSecurityInterceptorIncidentSlipRecord]:
        """Return IncidentSlip records in security_interceptor where seat_distance_sein >= threshold."""
        return [r for r in self._exm_sein_incide_registry.values() if r.seat_distance_sein >= min_seat_distance]

    def export_incident_slip_snapshot_sein(self) -> str:
        """Serialize IncidentSlip security_interceptor registry state as JSON snapshot."""
        exm_sein_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_sein_stage,
                "seat_distance": r.seat_distance_sein,
                "score": r.compute_incident_slip_score_sein(),
            }
            for r in self._exm_sein_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "security_interceptor", "entity": "IncidentSlip", "rows": exm_sein_incide_rows}, indent=2)

@dataclass
class ExaminationsSecurityInterceptorPaperVariantRecord:
    """Security Boundary Interceptor record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_sein_stage: str = "SEATED"
    duration_min_sein: float = 24.5
    exm_sein_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "sein", "paper_variant"])
    exm_sein_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_sein(self, weight: float = 1.36) -> float:
        """Evaluate sein weighted duration_min score for PaperVariant."""
        exm_sein_paper__raw = (self.duration_min_sein * weight) + 2.5
        exm_sein_paper__clamped = max(22.0, min(186.0, exm_sein_paper__raw))
        return round(exm_sein_paper__clamped, 4)

    def validate_paper_variant_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant security_interceptor invariants and duration_min bounds [22.0, 186.0]."""
        exm_sein_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_sein_paper__issues.append("EXM-sein-06: missing paper_variant_id")
        if self.duration_min_sein < 22.0 or self.duration_min_sein > 186.0:
            exm_sein_paper__issues.append(f"EXM-sein-06: duration_min={self.duration_min_sein} outside [22.0, 186.0]")
        if self.examinations_sein_stage not in EXM_SECURITY_INTERCEPTOR_STATES:
            exm_sein_paper__issues.append(f"EXM-sein-06: invalid stage {self.examinations_sein_stage}")
        return len(exm_sein_paper__issues) == 0, exm_sein_paper__issues


class ExaminationsSecurityInterceptorPaperVariantProcessor:
    """Security Boundary Interceptor processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 186
    EXM_PAPER_VARIANT_FACTOR = 1.36

    def __init__(self):
        self._exm_sein_paper__registry: Dict[str, ExaminationsSecurityInterceptorPaperVariantRecord] = {}
        self._exm_sein_paper__audit: List[str] = []

    def upsert_paper_variant_sein(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsSecurityInterceptorPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in security_interceptor."""
        exm_sein_paper__rec = ExaminationsSecurityInterceptorPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_sein_stage=stage,
            duration_min_sein=float(value),
        )
        self._exm_sein_paper__registry[rec_id] = exm_sein_paper__rec
        self._exm_sein_paper__audit.append(f"EXM:sein:PaperVariant:{rec_id}={value:.2f}")
        return exm_sein_paper__rec

    def entropy_paper_variant_buckets(self, exm_sein_paper__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PaperVariant."""
        if not exm_sein_paper__points:
            return {"entity": "PaperVariant", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        exm_sein_paper__lo, exm_sein_paper__hi = min(exm_sein_paper__points), max(exm_sein_paper__points)
        exm_sein_paper__span = (exm_sein_paper__hi - exm_sein_paper__lo) or 1.0
        exm_sein_paper__hist = [0] * bins
        for exm_sein_paper__p in exm_sein_paper__points:
            exm_sein_paper__bi = min(bins - 1, int(((exm_sein_paper__p - exm_sein_paper__lo) / exm_sein_paper__span) * bins))
            exm_sein_paper__hist[exm_sein_paper__bi] += 1
        exm_sein_paper__tot = float(len(exm_sein_paper__points))
        exm_sein_paper__ent = -sum((c / exm_sein_paper__tot) * math.log2(c / exm_sein_paper__tot) for c in exm_sein_paper__hist if c > 0)
        return {
            "entity": "PaperVariant",
            "bins": exm_sein_paper__hist,
            "entropy": round(exm_sein_paper__ent, 4),
        }

    def filter_paper_variant_above_sein(self, min_duration_min: float = 39.5) -> List[ExaminationsSecurityInterceptorPaperVariantRecord]:
        """Return PaperVariant records in security_interceptor where duration_min_sein >= threshold."""
        return [r for r in self._exm_sein_paper__registry.values() if r.duration_min_sein >= min_duration_min]

    def export_paper_variant_snapshot_sein(self) -> str:
        """Serialize PaperVariant security_interceptor registry state as JSON snapshot."""
        exm_sein_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_sein_stage,
                "duration_min": r.duration_min_sein,
                "score": r.compute_paper_variant_score_sein(),
            }
            for r in self._exm_sein_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "security_interceptor", "entity": "PaperVariant", "rows": exm_sein_paper__rows}, indent=2)
