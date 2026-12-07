"""Enterprise LMS Examinations: API Integration Contract.

Domain Code: EXM | Module: examinations.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_INTEGRATION_CONTRACT_VERSION = "2.6.6"
EXM_INTEGRATION_CONTRACT_SEED = 326
EXM_INTEGRATION_CONTRACT_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_INTEGRATION_CONTRACT_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsIntegrationContractDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.51
    duration_min: float = 2.3
    variant_skew: float = 66.0
    violation_idx: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_integration_contract_326"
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

class ExaminationsIntegrationContractService:
    """Specialized API Integration Contract controller for Examinations (EXM)."""

    def __init__(self, capacity: int = 426):
        self.capacity = capacity
        self._examinations_integration_contract_items: Dict[str, ExaminationsIntegrationContractDescriptor] = {}
        self._examinations_integration_contract_events: List[str] = []

    def register_exam_blueprint_exm(self, item: ExaminationsIntegrationContractDescriptor) -> ExaminationsIntegrationContractDescriptor:
        """Register ExamBlueprint descriptor inside Examinations integration_contract."""
        uid = item.examinations_uid
        self._examinations_integration_contract_items[uid] = item
        self._examinations_integration_contract_events.append(f"EXM:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_seating_grid_exm(self) -> Dict[str, Any]:
        """Summarize seat_distance and duration_min across registered SeatingGrid records."""
        items = list(self._examinations_integration_contract_items.values())
        if not items:
            return {"domain": "examinations", "archetype": "integration_contract", "count": 0, "seat_distance_avg": 0.0}
        avg_m0 = sum(getattr(it, "seat_distance", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "duration_min", 0.0) for it in items) / len(items)
        return {
            "domain": "examinations",
            "archetype": "integration_contract",
            "count": len(items),
            "seat_distance_avg": round(avg_m0, 4),
            "duration_min_avg": round(avg_m1, 4),
        }

@dataclass
class ExaminationsIntegrationContractExamBlueprintRecord:
    """API Integration Contract record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_inco_stage: str = "SCHEDULED"
    seat_distance_inco: float = 5.8
    exm_inco_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "inco", "exam_blueprint"])
    exm_inco_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_inco(self, weight: float = 1.71) -> float:
        """Evaluate inco weighted seat_distance score for ExamBlueprint."""
        exm_inco_exam_b_raw = (self.seat_distance_inco * weight) + 3.8
        exm_inco_exam_b_clamped = max(2.0, min(76.0, exm_inco_exam_b_raw))
        return round(exm_inco_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint integration_contract invariants and seat_distance bounds [2.0, 76.0]."""
        exm_inco_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_inco_exam_b_issues.append("EXM-inco-01: missing exam_blueprint_id")
        if self.seat_distance_inco < 2.0 or self.seat_distance_inco > 76.0:
            exm_inco_exam_b_issues.append(f"EXM-inco-01: seat_distance={self.seat_distance_inco} outside [2.0, 76.0]")
        if self.examinations_inco_stage not in EXM_INTEGRATION_CONTRACT_STATES:
            exm_inco_exam_b_issues.append(f"EXM-inco-01: invalid stage {self.examinations_inco_stage}")
        return len(exm_inco_exam_b_issues) == 0, exm_inco_exam_b_issues


class ExaminationsIntegrationContractExamBlueprintProcessor:
    """API Integration Contract processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 76
    EXM_EXAM_BLUEPRINT_FACTOR = 1.71

    def __init__(self):
        self._exm_inco_exam_b_registry: Dict[str, ExaminationsIntegrationContractExamBlueprintRecord] = {}
        self._exm_inco_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_inco(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsIntegrationContractExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in integration_contract."""
        exm_inco_exam_b_rec = ExaminationsIntegrationContractExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_inco_stage=stage,
            seat_distance_inco=float(value),
        )
        self._exm_inco_exam_b_registry[rec_id] = exm_inco_exam_b_rec
        self._exm_inco_exam_b_audit.append(f"EXM:inco:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_inco_exam_b_rec

    def entropy_exam_blueprint_buckets(self, exm_inco_exam_b_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ExamBlueprint."""
        if not exm_inco_exam_b_points:
            return {"entity": "ExamBlueprint", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        exm_inco_exam_b_lo, exm_inco_exam_b_hi = min(exm_inco_exam_b_points), max(exm_inco_exam_b_points)
        exm_inco_exam_b_span = (exm_inco_exam_b_hi - exm_inco_exam_b_lo) or 1.0
        exm_inco_exam_b_hist = [0] * bins
        for exm_inco_exam_b_p in exm_inco_exam_b_points:
            exm_inco_exam_b_bi = min(bins - 1, int(((exm_inco_exam_b_p - exm_inco_exam_b_lo) / exm_inco_exam_b_span) * bins))
            exm_inco_exam_b_hist[exm_inco_exam_b_bi] += 1
        exm_inco_exam_b_tot = float(len(exm_inco_exam_b_points))
        exm_inco_exam_b_ent = -sum((c / exm_inco_exam_b_tot) * math.log2(c / exm_inco_exam_b_tot) for c in exm_inco_exam_b_hist if c > 0)
        return {
            "entity": "ExamBlueprint",
            "bins": exm_inco_exam_b_hist,
            "entropy": round(exm_inco_exam_b_ent, 4),
        }

    def filter_exam_blueprint_above_inco(self, min_seat_distance: float = 2.0) -> List[ExaminationsIntegrationContractExamBlueprintRecord]:
        """Return ExamBlueprint records in integration_contract where seat_distance_inco >= threshold."""
        return [r for r in self._exm_inco_exam_b_registry.values() if r.seat_distance_inco >= min_seat_distance]

    def export_exam_blueprint_snapshot_inco(self) -> str:
        """Serialize ExamBlueprint integration_contract registry state as JSON snapshot."""
        exm_inco_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_inco_stage,
                "seat_distance": r.seat_distance_inco,
                "score": r.compute_exam_blueprint_score_inco(),
            }
            for r in self._exm_inco_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "integration_contract", "entity": "ExamBlueprint", "rows": exm_inco_exam_b_rows}, indent=2)

@dataclass
class ExaminationsIntegrationContractSeatingGridRecord:
    """API Integration Contract record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_inco_stage: str = "SEATED"
    duration_min_inco: float = 16.5
    exm_inco_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "inco", "seating_grid"])
    exm_inco_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_inco(self, weight: float = 1.03) -> float:
        """Evaluate inco weighted duration_min score for SeatingGrid."""
        exm_inco_seatin_raw = (self.duration_min_inco * weight) + 3.5
        exm_inco_seatin_clamped = max(13.0, min(105.0, exm_inco_seatin_raw))
        return round(exm_inco_seatin_clamped, 4)

    def validate_seating_grid_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid integration_contract invariants and duration_min bounds [13.0, 105.0]."""
        exm_inco_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_inco_seatin_issues.append("EXM-inco-02: missing seating_grid_id")
        if self.duration_min_inco < 13.0 or self.duration_min_inco > 105.0:
            exm_inco_seatin_issues.append(f"EXM-inco-02: duration_min={self.duration_min_inco} outside [13.0, 105.0]")
        if self.examinations_inco_stage not in EXM_INTEGRATION_CONTRACT_STATES:
            exm_inco_seatin_issues.append(f"EXM-inco-02: invalid stage {self.examinations_inco_stage}")
        return len(exm_inco_seatin_issues) == 0, exm_inco_seatin_issues


class ExaminationsIntegrationContractSeatingGridProcessor:
    """API Integration Contract processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 105
    EXM_SEATING_GRID_FACTOR = 1.03

    def __init__(self):
        self._exm_inco_seatin_registry: Dict[str, ExaminationsIntegrationContractSeatingGridRecord] = {}
        self._exm_inco_seatin_audit: List[str] = []

    def upsert_seating_grid_inco(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsIntegrationContractSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in integration_contract."""
        exm_inco_seatin_rec = ExaminationsIntegrationContractSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_inco_stage=stage,
            duration_min_inco=float(value),
        )
        self._exm_inco_seatin_registry[rec_id] = exm_inco_seatin_rec
        self._exm_inco_seatin_audit.append(f"EXM:inco:SeatingGrid:{rec_id}={value:.2f}")
        return exm_inco_seatin_rec

    def evaluate_seating_grid_cohort(self, exm_inco_seatin_samples: List[float]) -> Dict[str, Any]:
        """Compute SeatingGrid cohort dispersion and z-score outlier count."""
        if not exm_inco_seatin_samples:
            return {"entity": "SeatingGrid", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        exm_inco_seatin_scaled = [round((v * self.EXM_SEATING_GRID_FACTOR) + 3.5, 4) for v in exm_inco_seatin_samples]
        exm_inco_seatin_n = len(exm_inco_seatin_scaled)
        exm_inco_seatin_mean = sum(exm_inco_seatin_scaled) / float(exm_inco_seatin_n)
        exm_inco_seatin_var = sum((x - exm_inco_seatin_mean) ** 2 for x in exm_inco_seatin_scaled) / float(exm_inco_seatin_n)
        exm_inco_seatin_std = math.sqrt(exm_inco_seatin_var) or 1e-6
        exm_inco_seatin_outliers = sum(1 for x in exm_inco_seatin_scaled if abs(x - exm_inco_seatin_mean) > 2.0 * exm_inco_seatin_std)
        return {
            "entity": "SeatingGrid",
            "metric": "duration_min",
            "count": exm_inco_seatin_n,
            "mean": round(exm_inco_seatin_mean, 4),
            "std_dev": round(exm_inco_seatin_std, 4),
            "outliers": exm_inco_seatin_outliers,
        }

    def filter_seating_grid_above_inco(self, min_duration_min: float = 16.5) -> List[ExaminationsIntegrationContractSeatingGridRecord]:
        """Return SeatingGrid records in integration_contract where duration_min_inco >= threshold."""
        return [r for r in self._exm_inco_seatin_registry.values() if r.duration_min_inco >= min_duration_min]

    def export_seating_grid_snapshot_inco(self) -> str:
        """Serialize SeatingGrid integration_contract registry state as JSON snapshot."""
        exm_inco_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_inco_stage,
                "duration_min": r.duration_min_inco,
                "score": r.compute_seating_grid_score_inco(),
            }
            for r in self._exm_inco_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "integration_contract", "entity": "SeatingGrid", "rows": exm_inco_seatin_rows}, indent=2)

@dataclass
class ExaminationsIntegrationContractProctorRosterRecord:
    """API Integration Contract record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_inco_stage: str = "IN_PROGRESS"
    variant_skew_inco: float = 27.2
    exm_inco_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "inco", "proctor_roster"])
    exm_inco_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_inco(self, weight: float = 1.2) -> float:
        """Evaluate inco weighted variant_skew score for ProctorRoster."""
        exm_inco_procto_raw = (self.variant_skew_inco * weight) + 3.2
        exm_inco_procto_clamped = max(24.0, min(134.0, exm_inco_procto_raw))
        return round(exm_inco_procto_clamped, 4)

    def validate_proctor_roster_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster integration_contract invariants and variant_skew bounds [24.0, 134.0]."""
        exm_inco_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_inco_procto_issues.append("EXM-inco-03: missing proctor_roster_id")
        if self.variant_skew_inco < 24.0 or self.variant_skew_inco > 134.0:
            exm_inco_procto_issues.append(f"EXM-inco-03: variant_skew={self.variant_skew_inco} outside [24.0, 134.0]")
        if self.examinations_inco_stage not in EXM_INTEGRATION_CONTRACT_STATES:
            exm_inco_procto_issues.append(f"EXM-inco-03: invalid stage {self.examinations_inco_stage}")
        return len(exm_inco_procto_issues) == 0, exm_inco_procto_issues


class ExaminationsIntegrationContractProctorRosterProcessor:
    """API Integration Contract processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 134
    EXM_PROCTOR_ROSTER_FACTOR = 1.2

    def __init__(self):
        self._exm_inco_procto_registry: Dict[str, ExaminationsIntegrationContractProctorRosterRecord] = {}
        self._exm_inco_procto_audit: List[str] = []

    def upsert_proctor_roster_inco(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsIntegrationContractProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in integration_contract."""
        exm_inco_procto_rec = ExaminationsIntegrationContractProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_inco_stage=stage,
            variant_skew_inco=float(value),
        )
        self._exm_inco_procto_registry[rec_id] = exm_inco_procto_rec
        self._exm_inco_procto_audit.append(f"EXM:inco:ProctorRoster:{rec_id}={value:.2f}")
        return exm_inco_procto_rec

    def smooth_proctor_roster_series(self, exm_inco_procto_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over ProctorRoster variant_skew time series."""
        if not exm_inco_procto_series:
            return {"entity": "ProctorRoster", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        exm_inco_procto_ema = exm_inco_procto_series[0] * self.EXM_PROCTOR_ROSTER_FACTOR
        exm_inco_procto_prev = exm_inco_procto_ema
        for exm_inco_procto_pt in exm_inco_procto_series[1:]:
            exm_inco_procto_prev = exm_inco_procto_ema
            exm_inco_procto_adj = (exm_inco_procto_pt * self.EXM_PROCTOR_ROSTER_FACTOR) + 3.2
            exm_inco_procto_ema = (alpha * exm_inco_procto_adj) + ((1.0 - alpha) * exm_inco_procto_ema)
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "ema": round(exm_inco_procto_ema, 4),
            "slope": round(exm_inco_procto_ema - exm_inco_procto_prev, 4),
        }

    def filter_proctor_roster_above_inco(self, min_variant_skew: float = 31.0) -> List[ExaminationsIntegrationContractProctorRosterRecord]:
        """Return ProctorRoster records in integration_contract where variant_skew_inco >= threshold."""
        return [r for r in self._exm_inco_procto_registry.values() if r.variant_skew_inco >= min_variant_skew]

    def export_proctor_roster_snapshot_inco(self) -> str:
        """Serialize ProctorRoster integration_contract registry state as JSON snapshot."""
        exm_inco_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_inco_stage,
                "variant_skew": r.variant_skew_inco,
                "score": r.compute_proctor_roster_score_inco(),
            }
            for r in self._exm_inco_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "integration_contract", "entity": "ProctorRoster", "rows": exm_inco_procto_rows}, indent=2)

@dataclass
class ExaminationsIntegrationContractTimerLockRecord:
    """API Integration Contract record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_inco_stage: str = "SUBMITTED"
    violation_idx_inco: float = 12.9
    exm_inco_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "inco", "timer_lock"])
    exm_inco_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_inco(self, weight: float = 1.37) -> float:
        """Evaluate inco weighted violation_idx score for TimerLock."""
        exm_inco_timer__raw = (self.violation_idx_inco * weight) + 2.9
        exm_inco_timer__clamped = max(10.0, min(163.0, exm_inco_timer__raw))
        return round(exm_inco_timer__clamped, 4)

    def validate_timer_lock_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock integration_contract invariants and violation_idx bounds [10.0, 163.0]."""
        exm_inco_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_inco_timer__issues.append("EXM-inco-04: missing timer_lock_id")
        if self.violation_idx_inco < 10.0 or self.violation_idx_inco > 163.0:
            exm_inco_timer__issues.append(f"EXM-inco-04: violation_idx={self.violation_idx_inco} outside [10.0, 163.0]")
        if self.examinations_inco_stage not in EXM_INTEGRATION_CONTRACT_STATES:
            exm_inco_timer__issues.append(f"EXM-inco-04: invalid stage {self.examinations_inco_stage}")
        return len(exm_inco_timer__issues) == 0, exm_inco_timer__issues


class ExaminationsIntegrationContractTimerLockProcessor:
    """API Integration Contract processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 163
    EXM_TIMER_LOCK_FACTOR = 1.37

    def __init__(self):
        self._exm_inco_timer__registry: Dict[str, ExaminationsIntegrationContractTimerLockRecord] = {}
        self._exm_inco_timer__audit: List[str] = []

    def upsert_timer_lock_inco(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsIntegrationContractTimerLockRecord:
        """Create or update TimerLock record with violation_idx in integration_contract."""
        exm_inco_timer__rec = ExaminationsIntegrationContractTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_inco_stage=stage,
            violation_idx_inco=float(value),
        )
        self._exm_inco_timer__registry[rec_id] = exm_inco_timer__rec
        self._exm_inco_timer__audit.append(f"EXM:inco:TimerLock:{rec_id}={value:.2f}")
        return exm_inco_timer__rec

    def quantiles_timer_lock_band(self, exm_inco_timer__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TimerLock violation_idx."""
        if not exm_inco_timer__values:
            return {"entity": "TimerLock", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_inco_timer__sorted = sorted(round(v * self.EXM_TIMER_LOCK_FACTOR + 2.9, 4) for v in exm_inco_timer__values)
        exm_inco_timer__k = len(exm_inco_timer__sorted) - 1
        exm_inco_timer__p25 = exm_inco_timer__sorted[int(0.25 * exm_inco_timer__k)]
        exm_inco_timer__p50 = exm_inco_timer__sorted[int(0.50 * exm_inco_timer__k)]
        exm_inco_timer__p90 = exm_inco_timer__sorted[int(0.90 * exm_inco_timer__k)]
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "p25": exm_inco_timer__p25,
            "p50": exm_inco_timer__p50,
            "p90": exm_inco_timer__p90,
        }

    def filter_timer_lock_above_inco(self, min_violation_idx: float = 20.5) -> List[ExaminationsIntegrationContractTimerLockRecord]:
        """Return TimerLock records in integration_contract where violation_idx_inco >= threshold."""
        return [r for r in self._exm_inco_timer__registry.values() if r.violation_idx_inco >= min_violation_idx]

    def export_timer_lock_snapshot_inco(self) -> str:
        """Serialize TimerLock integration_contract registry state as JSON snapshot."""
        exm_inco_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_inco_stage,
                "violation_idx": r.violation_idx_inco,
                "score": r.compute_timer_lock_score_inco(),
            }
            for r in self._exm_inco_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "integration_contract", "entity": "TimerLock", "rows": exm_inco_timer__rows}, indent=2)

@dataclass
class ExaminationsIntegrationContractIncidentSlipRecord:
    """API Integration Contract record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_inco_stage: str = "SCHEDULED"
    seat_distance_inco: float = 23.6
    exm_inco_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "inco", "incident_slip"])
    exm_inco_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_inco(self, weight: float = 1.54) -> float:
        """Evaluate inco weighted seat_distance score for IncidentSlip."""
        exm_inco_incide_raw = (self.seat_distance_inco * weight) + 2.6
        exm_inco_incide_clamped = max(21.0, min(192.0, exm_inco_incide_raw))
        return round(exm_inco_incide_clamped, 4)

    def validate_incident_slip_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip integration_contract invariants and seat_distance bounds [21.0, 192.0]."""
        exm_inco_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_inco_incide_issues.append("EXM-inco-05: missing incident_slip_id")
        if self.seat_distance_inco < 21.0 or self.seat_distance_inco > 192.0:
            exm_inco_incide_issues.append(f"EXM-inco-05: seat_distance={self.seat_distance_inco} outside [21.0, 192.0]")
        if self.examinations_inco_stage not in EXM_INTEGRATION_CONTRACT_STATES:
            exm_inco_incide_issues.append(f"EXM-inco-05: invalid stage {self.examinations_inco_stage}")
        return len(exm_inco_incide_issues) == 0, exm_inco_incide_issues


class ExaminationsIntegrationContractIncidentSlipProcessor:
    """API Integration Contract processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 192
    EXM_INCIDENT_SLIP_FACTOR = 1.54

    def __init__(self):
        self._exm_inco_incide_registry: Dict[str, ExaminationsIntegrationContractIncidentSlipRecord] = {}
        self._exm_inco_incide_audit: List[str] = []

    def upsert_incident_slip_inco(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsIntegrationContractIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in integration_contract."""
        exm_inco_incide_rec = ExaminationsIntegrationContractIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_inco_stage=stage,
            seat_distance_inco=float(value),
        )
        self._exm_inco_incide_registry[rec_id] = exm_inco_incide_rec
        self._exm_inco_incide_audit.append(f"EXM:inco:IncidentSlip:{rec_id}={value:.2f}")
        return exm_inco_incide_rec

    def audit_incident_slip_drift(self, exm_inco_incide_obs: List[float]) -> Dict[str, Any]:
        """Evaluate IncidentSlip threshold drift and integrity digest."""
        exm_inco_incide_breaches = [x for x in exm_inco_incide_obs if x < 21.0 or x > 192.0]
        exm_inco_incide_digest_src = f"EXM:inco:IncidentSlip:{len(exm_inco_incide_obs)}:{len(exm_inco_incide_breaches)}"
        exm_inco_incide_digest = hashlib.sha256(exm_inco_incide_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_inco_incide_ratio = round(len(exm_inco_incide_breaches) / float(len(exm_inco_incide_obs)), 4) if exm_inco_incide_obs else 0.0
        return {
            "entity": "IncidentSlip",
            "total": len(exm_inco_incide_obs),
            "breaches": len(exm_inco_incide_breaches),
            "breach_ratio": exm_inco_incide_ratio,
            "digest": exm_inco_incide_digest,
        }

    def filter_incident_slip_above_inco(self, min_seat_distance: float = 35.0) -> List[ExaminationsIntegrationContractIncidentSlipRecord]:
        """Return IncidentSlip records in integration_contract where seat_distance_inco >= threshold."""
        return [r for r in self._exm_inco_incide_registry.values() if r.seat_distance_inco >= min_seat_distance]

    def export_incident_slip_snapshot_inco(self) -> str:
        """Serialize IncidentSlip integration_contract registry state as JSON snapshot."""
        exm_inco_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_inco_stage,
                "seat_distance": r.seat_distance_inco,
                "score": r.compute_incident_slip_score_inco(),
            }
            for r in self._exm_inco_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "integration_contract", "entity": "IncidentSlip", "rows": exm_inco_incide_rows}, indent=2)

@dataclass
class ExaminationsIntegrationContractPaperVariantRecord:
    """API Integration Contract record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_inco_stage: str = "SEATED"
    duration_min_inco: float = 9.3
    exm_inco_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "inco", "paper_variant"])
    exm_inco_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_inco(self, weight: float = 1.71) -> float:
        """Evaluate inco weighted duration_min score for PaperVariant."""
        exm_inco_paper__raw = (self.duration_min_inco * weight) + 2.3
        exm_inco_paper__clamped = max(7.0, min(71.0, exm_inco_paper__raw))
        return round(exm_inco_paper__clamped, 4)

    def validate_paper_variant_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant integration_contract invariants and duration_min bounds [7.0, 71.0]."""
        exm_inco_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_inco_paper__issues.append("EXM-inco-06: missing paper_variant_id")
        if self.duration_min_inco < 7.0 or self.duration_min_inco > 71.0:
            exm_inco_paper__issues.append(f"EXM-inco-06: duration_min={self.duration_min_inco} outside [7.0, 71.0]")
        if self.examinations_inco_stage not in EXM_INTEGRATION_CONTRACT_STATES:
            exm_inco_paper__issues.append(f"EXM-inco-06: invalid stage {self.examinations_inco_stage}")
        return len(exm_inco_paper__issues) == 0, exm_inco_paper__issues


class ExaminationsIntegrationContractPaperVariantProcessor:
    """API Integration Contract processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 71
    EXM_PAPER_VARIANT_FACTOR = 1.71

    def __init__(self):
        self._exm_inco_paper__registry: Dict[str, ExaminationsIntegrationContractPaperVariantRecord] = {}
        self._exm_inco_paper__audit: List[str] = []

    def upsert_paper_variant_inco(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsIntegrationContractPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in integration_contract."""
        exm_inco_paper__rec = ExaminationsIntegrationContractPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_inco_stage=stage,
            duration_min_inco=float(value),
        )
        self._exm_inco_paper__registry[rec_id] = exm_inco_paper__rec
        self._exm_inco_paper__audit.append(f"EXM:inco:PaperVariant:{rec_id}={value:.2f}")
        return exm_inco_paper__rec

    def entropy_paper_variant_buckets(self, exm_inco_paper__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for PaperVariant."""
        if not exm_inco_paper__points:
            return {"entity": "PaperVariant", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        exm_inco_paper__lo, exm_inco_paper__hi = min(exm_inco_paper__points), max(exm_inco_paper__points)
        exm_inco_paper__span = (exm_inco_paper__hi - exm_inco_paper__lo) or 1.0
        exm_inco_paper__hist = [0] * bins
        for exm_inco_paper__p in exm_inco_paper__points:
            exm_inco_paper__bi = min(bins - 1, int(((exm_inco_paper__p - exm_inco_paper__lo) / exm_inco_paper__span) * bins))
            exm_inco_paper__hist[exm_inco_paper__bi] += 1
        exm_inco_paper__tot = float(len(exm_inco_paper__points))
        exm_inco_paper__ent = -sum((c / exm_inco_paper__tot) * math.log2(c / exm_inco_paper__tot) for c in exm_inco_paper__hist if c > 0)
        return {
            "entity": "PaperVariant",
            "bins": exm_inco_paper__hist,
            "entropy": round(exm_inco_paper__ent, 4),
        }

    def filter_paper_variant_above_inco(self, min_duration_min: float = 24.5) -> List[ExaminationsIntegrationContractPaperVariantRecord]:
        """Return PaperVariant records in integration_contract where duration_min_inco >= threshold."""
        return [r for r in self._exm_inco_paper__registry.values() if r.duration_min_inco >= min_duration_min]

    def export_paper_variant_snapshot_inco(self) -> str:
        """Serialize PaperVariant integration_contract registry state as JSON snapshot."""
        exm_inco_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_inco_stage,
                "duration_min": r.duration_min_inco,
                "score": r.compute_paper_variant_score_inco(),
            }
            for r in self._exm_inco_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "integration_contract", "entity": "PaperVariant", "rows": exm_inco_paper__rows}, indent=2)
