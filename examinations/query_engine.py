"""Enterprise LMS Examinations: Advanced Query Engine.

Domain Code: EXM | Module: examinations.query_engine
Implements predicate evaluation, composite sorting, and cursor pagination for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_QUERY_ENGINE_VERSION = "2.6.0"
EXM_QUERY_ENGINE_SEED = 200
EXM_QUERY_ENGINE_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_QUERY_ENGINE_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsQueryEngineDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.25
    duration_min: float = 2.0
    variant_skew: float = 30.0
    violation_idx: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "query_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_query_engine_200"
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

class ExaminationsQueryEnginePlanner:
    """Predicate filter, multi-key sorter, and cursor paginator for Examinations (EXM)."""

    def __init__(self, rows: Optional[List[Dict[str, Any]]] = None):
        self._examinations_rows: List[Dict[str, Any]] = list(rows or [])

    def filter_exam_blueprint_where(self, predicates: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Evaluate exact/callable predicates over ExamBlueprint records."""
        matched = []
        for row in self._examinations_rows:
            ok = True
            for k, expected in predicates.items():
                val = row.get(k)
                if callable(expected):
                    if not expected(val):
                        ok = False
                        break
                elif val != expected:
                    ok = False
                    break
            if ok:
                matched.append(row)
        return matched

    def paginate_seating_grid(self, rows: List[Dict[str, Any]], sort_key: str, offset: int = 0, limit: int = 15) -> Dict[str, Any]:
        ordered = sorted(rows, key=lambda r: (r.get(sort_key) is None, r.get(sort_key, "")))
        page = ordered[offset:offset + limit]
        return {"total": len(ordered), "offset": offset, "limit": limit, "items": page}

@dataclass
class ExaminationsQueryEngineExamBlueprintRecord:
    """Advanced Query Engine record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_quen_stage: str = "SCHEDULED"
    seat_distance_quen: float = 4.6
    exm_quen_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "quen", "exam_blueprint"])
    exm_quen_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_quen(self, weight: float = 1.3) -> float:
        """Evaluate quen weighted seat_distance score for ExamBlueprint."""
        exm_quen_exam_b_raw = (self.seat_distance_quen * weight) + 3.6
        exm_quen_exam_b_clamped = max(1.0, min(100.0, exm_quen_exam_b_raw))
        return round(exm_quen_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint query_engine invariants and seat_distance bounds [1.0, 100.0]."""
        exm_quen_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_quen_exam_b_issues.append("EXM-quen-01: missing exam_blueprint_id")
        if self.seat_distance_quen < 1.0 or self.seat_distance_quen > 100.0:
            exm_quen_exam_b_issues.append(f"EXM-quen-01: seat_distance={self.seat_distance_quen} outside [1.0, 100.0]")
        if self.examinations_quen_stage not in EXM_QUERY_ENGINE_STATES:
            exm_quen_exam_b_issues.append(f"EXM-quen-01: invalid stage {self.examinations_quen_stage}")
        return len(exm_quen_exam_b_issues) == 0, exm_quen_exam_b_issues


class ExaminationsQueryEngineExamBlueprintProcessor:
    """Advanced Query Engine processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 100
    EXM_EXAM_BLUEPRINT_FACTOR = 1.3

    def __init__(self):
        self._exm_quen_exam_b_registry: Dict[str, ExaminationsQueryEngineExamBlueprintRecord] = {}
        self._exm_quen_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_quen(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsQueryEngineExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in query_engine."""
        exm_quen_exam_b_rec = ExaminationsQueryEngineExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_quen_stage=stage,
            seat_distance_quen=float(value),
        )
        self._exm_quen_exam_b_registry[rec_id] = exm_quen_exam_b_rec
        self._exm_quen_exam_b_audit.append(f"EXM:quen:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_quen_exam_b_rec

    def smooth_exam_blueprint_series(self, exm_quen_exam_b_series: List[float], alpha: float = 0.35) -> Dict[str, Any]:
        """Apply exponential smoothing over ExamBlueprint seat_distance time series."""
        if not exm_quen_exam_b_series:
            return {"entity": "ExamBlueprint", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        exm_quen_exam_b_ema = exm_quen_exam_b_series[0] * self.EXM_EXAM_BLUEPRINT_FACTOR
        exm_quen_exam_b_prev = exm_quen_exam_b_ema
        for exm_quen_exam_b_pt in exm_quen_exam_b_series[1:]:
            exm_quen_exam_b_prev = exm_quen_exam_b_ema
            exm_quen_exam_b_adj = (exm_quen_exam_b_pt * self.EXM_EXAM_BLUEPRINT_FACTOR) + 3.6
            exm_quen_exam_b_ema = (alpha * exm_quen_exam_b_adj) + ((1.0 - alpha) * exm_quen_exam_b_ema)
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "ema": round(exm_quen_exam_b_ema, 4),
            "slope": round(exm_quen_exam_b_ema - exm_quen_exam_b_prev, 4),
        }

    def filter_exam_blueprint_above_quen(self, min_seat_distance: float = 1.0) -> List[ExaminationsQueryEngineExamBlueprintRecord]:
        """Return ExamBlueprint records in query_engine where seat_distance_quen >= threshold."""
        return [r for r in self._exm_quen_exam_b_registry.values() if r.seat_distance_quen >= min_seat_distance]

    def export_exam_blueprint_snapshot_quen(self) -> str:
        """Serialize ExamBlueprint query_engine registry state as JSON snapshot."""
        exm_quen_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_quen_stage,
                "seat_distance": r.seat_distance_quen,
                "score": r.compute_exam_blueprint_score_quen(),
            }
            for r in self._exm_quen_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "query_engine", "entity": "ExamBlueprint", "rows": exm_quen_exam_b_rows}, indent=2)

@dataclass
class ExaminationsQueryEngineSeatingGridRecord:
    """Advanced Query Engine record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_quen_stage: str = "SEATED"
    duration_min_quen: float = 12.1
    exm_quen_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "quen", "seating_grid"])
    exm_quen_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_quen(self, weight: float = 1.47) -> float:
        """Evaluate quen weighted duration_min score for SeatingGrid."""
        exm_quen_seatin_raw = (self.duration_min_quen * weight) + 0.1
        exm_quen_seatin_clamped = max(12.0, min(129.0, exm_quen_seatin_raw))
        return round(exm_quen_seatin_clamped, 4)

    def validate_seating_grid_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid query_engine invariants and duration_min bounds [12.0, 129.0]."""
        exm_quen_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_quen_seatin_issues.append("EXM-quen-02: missing seating_grid_id")
        if self.duration_min_quen < 12.0 or self.duration_min_quen > 129.0:
            exm_quen_seatin_issues.append(f"EXM-quen-02: duration_min={self.duration_min_quen} outside [12.0, 129.0]")
        if self.examinations_quen_stage not in EXM_QUERY_ENGINE_STATES:
            exm_quen_seatin_issues.append(f"EXM-quen-02: invalid stage {self.examinations_quen_stage}")
        return len(exm_quen_seatin_issues) == 0, exm_quen_seatin_issues


class ExaminationsQueryEngineSeatingGridProcessor:
    """Advanced Query Engine processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 129
    EXM_SEATING_GRID_FACTOR = 1.47

    def __init__(self):
        self._exm_quen_seatin_registry: Dict[str, ExaminationsQueryEngineSeatingGridRecord] = {}
        self._exm_quen_seatin_audit: List[str] = []

    def upsert_seating_grid_quen(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsQueryEngineSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in query_engine."""
        exm_quen_seatin_rec = ExaminationsQueryEngineSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_quen_stage=stage,
            duration_min_quen=float(value),
        )
        self._exm_quen_seatin_registry[rec_id] = exm_quen_seatin_rec
        self._exm_quen_seatin_audit.append(f"EXM:quen:SeatingGrid:{rec_id}={value:.2f}")
        return exm_quen_seatin_rec

    def quantiles_seating_grid_band(self, exm_quen_seatin_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SeatingGrid duration_min."""
        if not exm_quen_seatin_values:
            return {"entity": "SeatingGrid", "mode": "quantile_quen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_quen_seatin_sorted = sorted(round(v * self.EXM_SEATING_GRID_FACTOR + 0.1, 4) for v in exm_quen_seatin_values)
        exm_quen_seatin_k = len(exm_quen_seatin_sorted) - 1
        exm_quen_seatin_p25 = exm_quen_seatin_sorted[int(0.25 * exm_quen_seatin_k)]
        exm_quen_seatin_p50 = exm_quen_seatin_sorted[int(0.50 * exm_quen_seatin_k)]
        exm_quen_seatin_p90 = exm_quen_seatin_sorted[int(0.90 * exm_quen_seatin_k)]
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "p25": exm_quen_seatin_p25,
            "p50": exm_quen_seatin_p50,
            "p90": exm_quen_seatin_p90,
        }

    def filter_seating_grid_above_quen(self, min_duration_min: float = 15.5) -> List[ExaminationsQueryEngineSeatingGridRecord]:
        """Return SeatingGrid records in query_engine where duration_min_quen >= threshold."""
        return [r for r in self._exm_quen_seatin_registry.values() if r.duration_min_quen >= min_duration_min]

    def export_seating_grid_snapshot_quen(self) -> str:
        """Serialize SeatingGrid query_engine registry state as JSON snapshot."""
        exm_quen_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_quen_stage,
                "duration_min": r.duration_min_quen,
                "score": r.compute_seating_grid_score_quen(),
            }
            for r in self._exm_quen_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "query_engine", "entity": "SeatingGrid", "rows": exm_quen_seatin_rows}, indent=2)

@dataclass
class ExaminationsQueryEngineProctorRosterRecord:
    """Advanced Query Engine record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_quen_stage: str = "IN_PROGRESS"
    variant_skew_quen: float = 24.3
    exm_quen_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "quen", "proctor_roster"])
    exm_quen_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_quen(self, weight: float = 1.64) -> float:
        """Evaluate quen weighted variant_skew score for ProctorRoster."""
        exm_quen_procto_raw = (self.variant_skew_quen * weight) + 1.3
        exm_quen_procto_clamped = max(23.0, min(158.0, exm_quen_procto_raw))
        return round(exm_quen_procto_clamped, 4)

    def validate_proctor_roster_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster query_engine invariants and variant_skew bounds [23.0, 158.0]."""
        exm_quen_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_quen_procto_issues.append("EXM-quen-03: missing proctor_roster_id")
        if self.variant_skew_quen < 23.0 or self.variant_skew_quen > 158.0:
            exm_quen_procto_issues.append(f"EXM-quen-03: variant_skew={self.variant_skew_quen} outside [23.0, 158.0]")
        if self.examinations_quen_stage not in EXM_QUERY_ENGINE_STATES:
            exm_quen_procto_issues.append(f"EXM-quen-03: invalid stage {self.examinations_quen_stage}")
        return len(exm_quen_procto_issues) == 0, exm_quen_procto_issues


class ExaminationsQueryEngineProctorRosterProcessor:
    """Advanced Query Engine processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 158
    EXM_PROCTOR_ROSTER_FACTOR = 1.64

    def __init__(self):
        self._exm_quen_procto_registry: Dict[str, ExaminationsQueryEngineProctorRosterRecord] = {}
        self._exm_quen_procto_audit: List[str] = []

    def upsert_proctor_roster_quen(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsQueryEngineProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in query_engine."""
        exm_quen_procto_rec = ExaminationsQueryEngineProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_quen_stage=stage,
            variant_skew_quen=float(value),
        )
        self._exm_quen_procto_registry[rec_id] = exm_quen_procto_rec
        self._exm_quen_procto_audit.append(f"EXM:quen:ProctorRoster:{rec_id}={value:.2f}")
        return exm_quen_procto_rec

    def audit_proctor_roster_drift(self, exm_quen_procto_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ProctorRoster threshold drift and integrity digest."""
        exm_quen_procto_breaches = [x for x in exm_quen_procto_obs if x < 23.0 or x > 158.0]
        exm_quen_procto_digest_src = f"EXM:quen:ProctorRoster:{len(exm_quen_procto_obs)}:{len(exm_quen_procto_breaches)}"
        exm_quen_procto_digest = hashlib.sha256(exm_quen_procto_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_quen_procto_ratio = round(len(exm_quen_procto_breaches) / float(len(exm_quen_procto_obs)), 4) if exm_quen_procto_obs else 0.0
        return {
            "entity": "ProctorRoster",
            "total": len(exm_quen_procto_obs),
            "breaches": len(exm_quen_procto_breaches),
            "breach_ratio": exm_quen_procto_ratio,
            "digest": exm_quen_procto_digest,
        }

    def filter_proctor_roster_above_quen(self, min_variant_skew: float = 30.0) -> List[ExaminationsQueryEngineProctorRosterRecord]:
        """Return ProctorRoster records in query_engine where variant_skew_quen >= threshold."""
        return [r for r in self._exm_quen_procto_registry.values() if r.variant_skew_quen >= min_variant_skew]

    def export_proctor_roster_snapshot_quen(self) -> str:
        """Serialize ProctorRoster query_engine registry state as JSON snapshot."""
        exm_quen_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_quen_stage,
                "variant_skew": r.variant_skew_quen,
                "score": r.compute_proctor_roster_score_quen(),
            }
            for r in self._exm_quen_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "query_engine", "entity": "ProctorRoster", "rows": exm_quen_procto_rows}, indent=2)

@dataclass
class ExaminationsQueryEngineTimerLockRecord:
    """Advanced Query Engine record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_quen_stage: str = "SUBMITTED"
    violation_idx_quen: float = 11.5
    exm_quen_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "quen", "timer_lock"])
    exm_quen_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_quen(self, weight: float = 1.81) -> float:
        """Evaluate quen weighted violation_idx score for TimerLock."""
        exm_quen_timer__raw = (self.violation_idx_quen * weight) + 2.5
        exm_quen_timer__clamped = max(9.0, min(187.0, exm_quen_timer__raw))
        return round(exm_quen_timer__clamped, 4)

    def validate_timer_lock_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock query_engine invariants and violation_idx bounds [9.0, 187.0]."""
        exm_quen_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_quen_timer__issues.append("EXM-quen-04: missing timer_lock_id")
        if self.violation_idx_quen < 9.0 or self.violation_idx_quen > 187.0:
            exm_quen_timer__issues.append(f"EXM-quen-04: violation_idx={self.violation_idx_quen} outside [9.0, 187.0]")
        if self.examinations_quen_stage not in EXM_QUERY_ENGINE_STATES:
            exm_quen_timer__issues.append(f"EXM-quen-04: invalid stage {self.examinations_quen_stage}")
        return len(exm_quen_timer__issues) == 0, exm_quen_timer__issues


class ExaminationsQueryEngineTimerLockProcessor:
    """Advanced Query Engine processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 187
    EXM_TIMER_LOCK_FACTOR = 1.81

    def __init__(self):
        self._exm_quen_timer__registry: Dict[str, ExaminationsQueryEngineTimerLockRecord] = {}
        self._exm_quen_timer__audit: List[str] = []

    def upsert_timer_lock_quen(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsQueryEngineTimerLockRecord:
        """Create or update TimerLock record with violation_idx in query_engine."""
        exm_quen_timer__rec = ExaminationsQueryEngineTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_quen_stage=stage,
            violation_idx_quen=float(value),
        )
        self._exm_quen_timer__registry[rec_id] = exm_quen_timer__rec
        self._exm_quen_timer__audit.append(f"EXM:quen:TimerLock:{rec_id}={value:.2f}")
        return exm_quen_timer__rec

    def entropy_timer_lock_buckets(self, exm_quen_timer__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TimerLock."""
        if not exm_quen_timer__points:
            return {"entity": "TimerLock", "mode": "entropy_quen", "entropy": 0.0, "bins": bins}
        exm_quen_timer__lo, exm_quen_timer__hi = min(exm_quen_timer__points), max(exm_quen_timer__points)
        exm_quen_timer__span = (exm_quen_timer__hi - exm_quen_timer__lo) or 1.0
        exm_quen_timer__hist = [0] * bins
        for exm_quen_timer__p in exm_quen_timer__points:
            exm_quen_timer__bi = min(bins - 1, int(((exm_quen_timer__p - exm_quen_timer__lo) / exm_quen_timer__span) * bins))
            exm_quen_timer__hist[exm_quen_timer__bi] += 1
        exm_quen_timer__tot = float(len(exm_quen_timer__points))
        exm_quen_timer__ent = -sum((c / exm_quen_timer__tot) * math.log2(c / exm_quen_timer__tot) for c in exm_quen_timer__hist if c > 0)
        return {
            "entity": "TimerLock",
            "bins": exm_quen_timer__hist,
            "entropy": round(exm_quen_timer__ent, 4),
        }

    def filter_timer_lock_above_quen(self, min_violation_idx: float = 19.5) -> List[ExaminationsQueryEngineTimerLockRecord]:
        """Return TimerLock records in query_engine where violation_idx_quen >= threshold."""
        return [r for r in self._exm_quen_timer__registry.values() if r.violation_idx_quen >= min_violation_idx]

    def export_timer_lock_snapshot_quen(self) -> str:
        """Serialize TimerLock query_engine registry state as JSON snapshot."""
        exm_quen_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_quen_stage,
                "violation_idx": r.violation_idx_quen,
                "score": r.compute_timer_lock_score_quen(),
            }
            for r in self._exm_quen_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "query_engine", "entity": "TimerLock", "rows": exm_quen_timer__rows}, indent=2)

@dataclass
class ExaminationsQueryEngineIncidentSlipRecord:
    """Advanced Query Engine record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_quen_stage: str = "SCHEDULED"
    seat_distance_quen: float = 23.7
    exm_quen_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "quen", "incident_slip"])
    exm_quen_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_quen(self, weight: float = 1.13) -> float:
        """Evaluate quen weighted seat_distance score for IncidentSlip."""
        exm_quen_incide_raw = (self.seat_distance_quen * weight) + 3.7
        exm_quen_incide_clamped = max(20.0, min(66.0, exm_quen_incide_raw))
        return round(exm_quen_incide_clamped, 4)

    def validate_incident_slip_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip query_engine invariants and seat_distance bounds [20.0, 66.0]."""
        exm_quen_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_quen_incide_issues.append("EXM-quen-05: missing incident_slip_id")
        if self.seat_distance_quen < 20.0 or self.seat_distance_quen > 66.0:
            exm_quen_incide_issues.append(f"EXM-quen-05: seat_distance={self.seat_distance_quen} outside [20.0, 66.0]")
        if self.examinations_quen_stage not in EXM_QUERY_ENGINE_STATES:
            exm_quen_incide_issues.append(f"EXM-quen-05: invalid stage {self.examinations_quen_stage}")
        return len(exm_quen_incide_issues) == 0, exm_quen_incide_issues


class ExaminationsQueryEngineIncidentSlipProcessor:
    """Advanced Query Engine processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 66
    EXM_INCIDENT_SLIP_FACTOR = 1.13

    def __init__(self):
        self._exm_quen_incide_registry: Dict[str, ExaminationsQueryEngineIncidentSlipRecord] = {}
        self._exm_quen_incide_audit: List[str] = []

    def upsert_incident_slip_quen(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsQueryEngineIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in query_engine."""
        exm_quen_incide_rec = ExaminationsQueryEngineIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_quen_stage=stage,
            seat_distance_quen=float(value),
        )
        self._exm_quen_incide_registry[rec_id] = exm_quen_incide_rec
        self._exm_quen_incide_audit.append(f"EXM:quen:IncidentSlip:{rec_id}={value:.2f}")
        return exm_quen_incide_rec

    def evaluate_incident_slip_cohort(self, exm_quen_incide_samples: List[float]) -> Dict[str, Any]:
        """Compute IncidentSlip cohort dispersion and z-score outlier count."""
        if not exm_quen_incide_samples:
            return {"entity": "IncidentSlip", "mode": "zscore_quen", "count": 0, "mean": 0.0, "outliers": 0}
        exm_quen_incide_scaled = [round((v * self.EXM_INCIDENT_SLIP_FACTOR) + 3.7, 4) for v in exm_quen_incide_samples]
        exm_quen_incide_n = len(exm_quen_incide_scaled)
        exm_quen_incide_mean = sum(exm_quen_incide_scaled) / float(exm_quen_incide_n)
        exm_quen_incide_var = sum((x - exm_quen_incide_mean) ** 2 for x in exm_quen_incide_scaled) / float(exm_quen_incide_n)
        exm_quen_incide_std = math.sqrt(exm_quen_incide_var) or 1e-6
        exm_quen_incide_outliers = sum(1 for x in exm_quen_incide_scaled if abs(x - exm_quen_incide_mean) > 2.0 * exm_quen_incide_std)
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "count": exm_quen_incide_n,
            "mean": round(exm_quen_incide_mean, 4),
            "std_dev": round(exm_quen_incide_std, 4),
            "outliers": exm_quen_incide_outliers,
        }

    def filter_incident_slip_above_quen(self, min_seat_distance: float = 34.0) -> List[ExaminationsQueryEngineIncidentSlipRecord]:
        """Return IncidentSlip records in query_engine where seat_distance_quen >= threshold."""
        return [r for r in self._exm_quen_incide_registry.values() if r.seat_distance_quen >= min_seat_distance]

    def export_incident_slip_snapshot_quen(self) -> str:
        """Serialize IncidentSlip query_engine registry state as JSON snapshot."""
        exm_quen_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_quen_stage,
                "seat_distance": r.seat_distance_quen,
                "score": r.compute_incident_slip_score_quen(),
            }
            for r in self._exm_quen_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "query_engine", "entity": "IncidentSlip", "rows": exm_quen_incide_rows}, indent=2)

@dataclass
class ExaminationsQueryEnginePaperVariantRecord:
    """Advanced Query Engine record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_quen_stage: str = "SEATED"
    duration_min_quen: float = 6.2
    exm_quen_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "quen", "paper_variant"])
    exm_quen_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_quen(self, weight: float = 1.3) -> float:
        """Evaluate quen weighted duration_min score for PaperVariant."""
        exm_quen_paper__raw = (self.duration_min_quen * weight) + 0.2
        exm_quen_paper__clamped = max(6.0, min(95.0, exm_quen_paper__raw))
        return round(exm_quen_paper__clamped, 4)

    def validate_paper_variant_bounds_quen(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant query_engine invariants and duration_min bounds [6.0, 95.0]."""
        exm_quen_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_quen_paper__issues.append("EXM-quen-06: missing paper_variant_id")
        if self.duration_min_quen < 6.0 or self.duration_min_quen > 95.0:
            exm_quen_paper__issues.append(f"EXM-quen-06: duration_min={self.duration_min_quen} outside [6.0, 95.0]")
        if self.examinations_quen_stage not in EXM_QUERY_ENGINE_STATES:
            exm_quen_paper__issues.append(f"EXM-quen-06: invalid stage {self.examinations_quen_stage}")
        return len(exm_quen_paper__issues) == 0, exm_quen_paper__issues


class ExaminationsQueryEnginePaperVariantProcessor:
    """Advanced Query Engine processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 95
    EXM_PAPER_VARIANT_FACTOR = 1.3

    def __init__(self):
        self._exm_quen_paper__registry: Dict[str, ExaminationsQueryEnginePaperVariantRecord] = {}
        self._exm_quen_paper__audit: List[str] = []

    def upsert_paper_variant_quen(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsQueryEnginePaperVariantRecord:
        """Create or update PaperVariant record with duration_min in query_engine."""
        exm_quen_paper__rec = ExaminationsQueryEnginePaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_quen_stage=stage,
            duration_min_quen=float(value),
        )
        self._exm_quen_paper__registry[rec_id] = exm_quen_paper__rec
        self._exm_quen_paper__audit.append(f"EXM:quen:PaperVariant:{rec_id}={value:.2f}")
        return exm_quen_paper__rec

    def smooth_paper_variant_series(self, exm_quen_paper__series: List[float], alpha: float = 0.4) -> Dict[str, Any]:
        """Apply exponential smoothing over PaperVariant duration_min time series."""
        if not exm_quen_paper__series:
            return {"entity": "PaperVariant", "mode": "ema_quen", "ema": 0.0, "slope": 0.0}
        exm_quen_paper__ema = exm_quen_paper__series[0] * self.EXM_PAPER_VARIANT_FACTOR
        exm_quen_paper__prev = exm_quen_paper__ema
        for exm_quen_paper__pt in exm_quen_paper__series[1:]:
            exm_quen_paper__prev = exm_quen_paper__ema
            exm_quen_paper__adj = (exm_quen_paper__pt * self.EXM_PAPER_VARIANT_FACTOR) + 0.2
            exm_quen_paper__ema = (alpha * exm_quen_paper__adj) + ((1.0 - alpha) * exm_quen_paper__ema)
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "ema": round(exm_quen_paper__ema, 4),
            "slope": round(exm_quen_paper__ema - exm_quen_paper__prev, 4),
        }

    def filter_paper_variant_above_quen(self, min_duration_min: float = 23.5) -> List[ExaminationsQueryEnginePaperVariantRecord]:
        """Return PaperVariant records in query_engine where duration_min_quen >= threshold."""
        return [r for r in self._exm_quen_paper__registry.values() if r.duration_min_quen >= min_duration_min]

    def export_paper_variant_snapshot_quen(self) -> str:
        """Serialize PaperVariant query_engine registry state as JSON snapshot."""
        exm_quen_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_quen_stage,
                "duration_min": r.duration_min_quen,
                "score": r.compute_paper_variant_score_quen(),
            }
            for r in self._exm_quen_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "query_engine", "entity": "PaperVariant", "rows": exm_quen_paper__rows}, indent=2)
