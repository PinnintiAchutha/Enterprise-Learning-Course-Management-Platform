"""Enterprise LMS Examinations: Transaction & Rollback Manager.

Domain Code: EXM | Module: examinations.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_TRANSACTION_MANAGER_VERSION = "2.6.7"
EXM_TRANSACTION_MANAGER_SEED = 207
EXM_TRANSACTION_MANAGER_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_TRANSACTION_MANAGER_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsTransactionManagerDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.32
    duration_min: float = 2.35
    variant_skew: float = 37.0
    violation_idx: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_transaction_manager_207"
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

class ExaminationsTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Examinations (EXM)."""

    def __init__(self):
        self._examinations_locks: Dict[str, str] = {}
        self._examinations_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_exam_blueprint_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on ExamBlueprint resource_key for tx_id."""
        holder = self._examinations_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._examinations_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._examinations_journal)
        return True

    def record_seating_grid_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._examinations_journal.append((tx_id, key, dict(previous_state)))

    def rollback_seating_grid(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo SeatingGrid mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._examinations_journal) > mark:
            j_tx, j_key, prev = self._examinations_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._examinations_locks.items() if v == tx_id]:
            del self._examinations_locks[rk]
        return reverted

@dataclass
class ExaminationsTransactionManagerExamBlueprintRecord:
    """Transaction & Rollback Manager record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_trma_stage: str = "SCHEDULED"
    seat_distance_trma: float = 9.0
    exm_trma_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "trma", "exam_blueprint"])
    exm_trma_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_trma(self, weight: float = 1.37) -> float:
        """Evaluate trma weighted seat_distance score for ExamBlueprint."""
        exm_trma_exam_b_raw = (self.seat_distance_trma * weight) + 1.0
        exm_trma_exam_b_clamped = max(8.0, min(107.0, exm_trma_exam_b_raw))
        return round(exm_trma_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint transaction_manager invariants and seat_distance bounds [8.0, 107.0]."""
        exm_trma_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_trma_exam_b_issues.append("EXM-trma-01: missing exam_blueprint_id")
        if self.seat_distance_trma < 8.0 or self.seat_distance_trma > 107.0:
            exm_trma_exam_b_issues.append(f"EXM-trma-01: seat_distance={self.seat_distance_trma} outside [8.0, 107.0]")
        if self.examinations_trma_stage not in EXM_TRANSACTION_MANAGER_STATES:
            exm_trma_exam_b_issues.append(f"EXM-trma-01: invalid stage {self.examinations_trma_stage}")
        return len(exm_trma_exam_b_issues) == 0, exm_trma_exam_b_issues


class ExaminationsTransactionManagerExamBlueprintProcessor:
    """Transaction & Rollback Manager processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 107
    EXM_EXAM_BLUEPRINT_FACTOR = 1.37

    def __init__(self):
        self._exm_trma_exam_b_registry: Dict[str, ExaminationsTransactionManagerExamBlueprintRecord] = {}
        self._exm_trma_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_trma(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsTransactionManagerExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in transaction_manager."""
        exm_trma_exam_b_rec = ExaminationsTransactionManagerExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_trma_stage=stage,
            seat_distance_trma=float(value),
        )
        self._exm_trma_exam_b_registry[rec_id] = exm_trma_exam_b_rec
        self._exm_trma_exam_b_audit.append(f"EXM:trma:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_trma_exam_b_rec

    def quantiles_exam_blueprint_band(self, exm_trma_exam_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExamBlueprint seat_distance."""
        if not exm_trma_exam_b_values:
            return {"entity": "ExamBlueprint", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_trma_exam_b_sorted = sorted(round(v * self.EXM_EXAM_BLUEPRINT_FACTOR + 1.0, 4) for v in exm_trma_exam_b_values)
        exm_trma_exam_b_k = len(exm_trma_exam_b_sorted) - 1
        exm_trma_exam_b_p25 = exm_trma_exam_b_sorted[int(0.25 * exm_trma_exam_b_k)]
        exm_trma_exam_b_p50 = exm_trma_exam_b_sorted[int(0.50 * exm_trma_exam_b_k)]
        exm_trma_exam_b_p90 = exm_trma_exam_b_sorted[int(0.90 * exm_trma_exam_b_k)]
        return {
            "entity": "ExamBlueprint",
            "metric": "seat_distance",
            "p25": exm_trma_exam_b_p25,
            "p50": exm_trma_exam_b_p50,
            "p90": exm_trma_exam_b_p90,
        }

    def filter_exam_blueprint_above_trma(self, min_seat_distance: float = 8.0) -> List[ExaminationsTransactionManagerExamBlueprintRecord]:
        """Return ExamBlueprint records in transaction_manager where seat_distance_trma >= threshold."""
        return [r for r in self._exm_trma_exam_b_registry.values() if r.seat_distance_trma >= min_seat_distance]

    def export_exam_blueprint_snapshot_trma(self) -> str:
        """Serialize ExamBlueprint transaction_manager registry state as JSON snapshot."""
        exm_trma_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_trma_stage,
                "seat_distance": r.seat_distance_trma,
                "score": r.compute_exam_blueprint_score_trma(),
            }
            for r in self._exm_trma_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "transaction_manager", "entity": "ExamBlueprint", "rows": exm_trma_exam_b_rows}, indent=2)

@dataclass
class ExaminationsTransactionManagerSeatingGridRecord:
    """Transaction & Rollback Manager record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_trma_stage: str = "SEATED"
    duration_min_trma: float = 21.9
    exm_trma_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "trma", "seating_grid"])
    exm_trma_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_trma(self, weight: float = 1.54) -> float:
        """Evaluate trma weighted duration_min score for SeatingGrid."""
        exm_trma_seatin_raw = (self.duration_min_trma * weight) + 2.9
        exm_trma_seatin_clamped = max(19.0, min(136.0, exm_trma_seatin_raw))
        return round(exm_trma_seatin_clamped, 4)

    def validate_seating_grid_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid transaction_manager invariants and duration_min bounds [19.0, 136.0]."""
        exm_trma_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_trma_seatin_issues.append("EXM-trma-02: missing seating_grid_id")
        if self.duration_min_trma < 19.0 or self.duration_min_trma > 136.0:
            exm_trma_seatin_issues.append(f"EXM-trma-02: duration_min={self.duration_min_trma} outside [19.0, 136.0]")
        if self.examinations_trma_stage not in EXM_TRANSACTION_MANAGER_STATES:
            exm_trma_seatin_issues.append(f"EXM-trma-02: invalid stage {self.examinations_trma_stage}")
        return len(exm_trma_seatin_issues) == 0, exm_trma_seatin_issues


class ExaminationsTransactionManagerSeatingGridProcessor:
    """Transaction & Rollback Manager processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 136
    EXM_SEATING_GRID_FACTOR = 1.54

    def __init__(self):
        self._exm_trma_seatin_registry: Dict[str, ExaminationsTransactionManagerSeatingGridRecord] = {}
        self._exm_trma_seatin_audit: List[str] = []

    def upsert_seating_grid_trma(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsTransactionManagerSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in transaction_manager."""
        exm_trma_seatin_rec = ExaminationsTransactionManagerSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_trma_stage=stage,
            duration_min_trma=float(value),
        )
        self._exm_trma_seatin_registry[rec_id] = exm_trma_seatin_rec
        self._exm_trma_seatin_audit.append(f"EXM:trma:SeatingGrid:{rec_id}={value:.2f}")
        return exm_trma_seatin_rec

    def audit_seating_grid_drift(self, exm_trma_seatin_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SeatingGrid threshold drift and integrity digest."""
        exm_trma_seatin_breaches = [x for x in exm_trma_seatin_obs if x < 19.0 or x > 136.0]
        exm_trma_seatin_digest_src = f"EXM:trma:SeatingGrid:{len(exm_trma_seatin_obs)}:{len(exm_trma_seatin_breaches)}"
        exm_trma_seatin_digest = hashlib.sha256(exm_trma_seatin_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_trma_seatin_ratio = round(len(exm_trma_seatin_breaches) / float(len(exm_trma_seatin_obs)), 4) if exm_trma_seatin_obs else 0.0
        return {
            "entity": "SeatingGrid",
            "total": len(exm_trma_seatin_obs),
            "breaches": len(exm_trma_seatin_breaches),
            "breach_ratio": exm_trma_seatin_ratio,
            "digest": exm_trma_seatin_digest,
        }

    def filter_seating_grid_above_trma(self, min_duration_min: float = 22.5) -> List[ExaminationsTransactionManagerSeatingGridRecord]:
        """Return SeatingGrid records in transaction_manager where duration_min_trma >= threshold."""
        return [r for r in self._exm_trma_seatin_registry.values() if r.duration_min_trma >= min_duration_min]

    def export_seating_grid_snapshot_trma(self) -> str:
        """Serialize SeatingGrid transaction_manager registry state as JSON snapshot."""
        exm_trma_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_trma_stage,
                "duration_min": r.duration_min_trma,
                "score": r.compute_seating_grid_score_trma(),
            }
            for r in self._exm_trma_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "transaction_manager", "entity": "SeatingGrid", "rows": exm_trma_seatin_rows}, indent=2)

@dataclass
class ExaminationsTransactionManagerProctorRosterRecord:
    """Transaction & Rollback Manager record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_trma_stage: str = "IN_PROGRESS"
    variant_skew_trma: float = 5.1
    exm_trma_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "trma", "proctor_roster"])
    exm_trma_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_trma(self, weight: float = 1.71) -> float:
        """Evaluate trma weighted variant_skew score for ProctorRoster."""
        exm_trma_procto_raw = (self.variant_skew_trma * weight) + 0.1
        exm_trma_procto_clamped = max(5.0, min(165.0, exm_trma_procto_raw))
        return round(exm_trma_procto_clamped, 4)

    def validate_proctor_roster_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster transaction_manager invariants and variant_skew bounds [5.0, 165.0]."""
        exm_trma_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_trma_procto_issues.append("EXM-trma-03: missing proctor_roster_id")
        if self.variant_skew_trma < 5.0 or self.variant_skew_trma > 165.0:
            exm_trma_procto_issues.append(f"EXM-trma-03: variant_skew={self.variant_skew_trma} outside [5.0, 165.0]")
        if self.examinations_trma_stage not in EXM_TRANSACTION_MANAGER_STATES:
            exm_trma_procto_issues.append(f"EXM-trma-03: invalid stage {self.examinations_trma_stage}")
        return len(exm_trma_procto_issues) == 0, exm_trma_procto_issues


class ExaminationsTransactionManagerProctorRosterProcessor:
    """Transaction & Rollback Manager processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 165
    EXM_PROCTOR_ROSTER_FACTOR = 1.71

    def __init__(self):
        self._exm_trma_procto_registry: Dict[str, ExaminationsTransactionManagerProctorRosterRecord] = {}
        self._exm_trma_procto_audit: List[str] = []

    def upsert_proctor_roster_trma(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsTransactionManagerProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in transaction_manager."""
        exm_trma_procto_rec = ExaminationsTransactionManagerProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_trma_stage=stage,
            variant_skew_trma=float(value),
        )
        self._exm_trma_procto_registry[rec_id] = exm_trma_procto_rec
        self._exm_trma_procto_audit.append(f"EXM:trma:ProctorRoster:{rec_id}={value:.2f}")
        return exm_trma_procto_rec

    def entropy_proctor_roster_buckets(self, exm_trma_procto_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ProctorRoster."""
        if not exm_trma_procto_points:
            return {"entity": "ProctorRoster", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        exm_trma_procto_lo, exm_trma_procto_hi = min(exm_trma_procto_points), max(exm_trma_procto_points)
        exm_trma_procto_span = (exm_trma_procto_hi - exm_trma_procto_lo) or 1.0
        exm_trma_procto_hist = [0] * bins
        for exm_trma_procto_p in exm_trma_procto_points:
            exm_trma_procto_bi = min(bins - 1, int(((exm_trma_procto_p - exm_trma_procto_lo) / exm_trma_procto_span) * bins))
            exm_trma_procto_hist[exm_trma_procto_bi] += 1
        exm_trma_procto_tot = float(len(exm_trma_procto_points))
        exm_trma_procto_ent = -sum((c / exm_trma_procto_tot) * math.log2(c / exm_trma_procto_tot) for c in exm_trma_procto_hist if c > 0)
        return {
            "entity": "ProctorRoster",
            "bins": exm_trma_procto_hist,
            "entropy": round(exm_trma_procto_ent, 4),
        }

    def filter_proctor_roster_above_trma(self, min_variant_skew: float = 12.0) -> List[ExaminationsTransactionManagerProctorRosterRecord]:
        """Return ProctorRoster records in transaction_manager where variant_skew_trma >= threshold."""
        return [r for r in self._exm_trma_procto_registry.values() if r.variant_skew_trma >= min_variant_skew]

    def export_proctor_roster_snapshot_trma(self) -> str:
        """Serialize ProctorRoster transaction_manager registry state as JSON snapshot."""
        exm_trma_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_trma_stage,
                "variant_skew": r.variant_skew_trma,
                "score": r.compute_proctor_roster_score_trma(),
            }
            for r in self._exm_trma_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "transaction_manager", "entity": "ProctorRoster", "rows": exm_trma_procto_rows}, indent=2)

@dataclass
class ExaminationsTransactionManagerTimerLockRecord:
    """Transaction & Rollback Manager record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_trma_stage: str = "SUBMITTED"
    violation_idx_trma: float = 18.0
    exm_trma_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "trma", "timer_lock"])
    exm_trma_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_trma(self, weight: float = 1.03) -> float:
        """Evaluate trma weighted violation_idx score for TimerLock."""
        exm_trma_timer__raw = (self.violation_idx_trma * weight) + 2.0
        exm_trma_timer__clamped = max(16.0, min(194.0, exm_trma_timer__raw))
        return round(exm_trma_timer__clamped, 4)

    def validate_timer_lock_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock transaction_manager invariants and violation_idx bounds [16.0, 194.0]."""
        exm_trma_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_trma_timer__issues.append("EXM-trma-04: missing timer_lock_id")
        if self.violation_idx_trma < 16.0 or self.violation_idx_trma > 194.0:
            exm_trma_timer__issues.append(f"EXM-trma-04: violation_idx={self.violation_idx_trma} outside [16.0, 194.0]")
        if self.examinations_trma_stage not in EXM_TRANSACTION_MANAGER_STATES:
            exm_trma_timer__issues.append(f"EXM-trma-04: invalid stage {self.examinations_trma_stage}")
        return len(exm_trma_timer__issues) == 0, exm_trma_timer__issues


class ExaminationsTransactionManagerTimerLockProcessor:
    """Transaction & Rollback Manager processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 194
    EXM_TIMER_LOCK_FACTOR = 1.03

    def __init__(self):
        self._exm_trma_timer__registry: Dict[str, ExaminationsTransactionManagerTimerLockRecord] = {}
        self._exm_trma_timer__audit: List[str] = []

    def upsert_timer_lock_trma(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsTransactionManagerTimerLockRecord:
        """Create or update TimerLock record with violation_idx in transaction_manager."""
        exm_trma_timer__rec = ExaminationsTransactionManagerTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_trma_stage=stage,
            violation_idx_trma=float(value),
        )
        self._exm_trma_timer__registry[rec_id] = exm_trma_timer__rec
        self._exm_trma_timer__audit.append(f"EXM:trma:TimerLock:{rec_id}={value:.2f}")
        return exm_trma_timer__rec

    def evaluate_timer_lock_cohort(self, exm_trma_timer__samples: List[float]) -> Dict[str, Any]:
        """Compute TimerLock cohort dispersion and z-score outlier count."""
        if not exm_trma_timer__samples:
            return {"entity": "TimerLock", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        exm_trma_timer__scaled = [round((v * self.EXM_TIMER_LOCK_FACTOR) + 2.0, 4) for v in exm_trma_timer__samples]
        exm_trma_timer__n = len(exm_trma_timer__scaled)
        exm_trma_timer__mean = sum(exm_trma_timer__scaled) / float(exm_trma_timer__n)
        exm_trma_timer__var = sum((x - exm_trma_timer__mean) ** 2 for x in exm_trma_timer__scaled) / float(exm_trma_timer__n)
        exm_trma_timer__std = math.sqrt(exm_trma_timer__var) or 1e-6
        exm_trma_timer__outliers = sum(1 for x in exm_trma_timer__scaled if abs(x - exm_trma_timer__mean) > 2.0 * exm_trma_timer__std)
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "count": exm_trma_timer__n,
            "mean": round(exm_trma_timer__mean, 4),
            "std_dev": round(exm_trma_timer__std, 4),
            "outliers": exm_trma_timer__outliers,
        }

    def filter_timer_lock_above_trma(self, min_violation_idx: float = 26.5) -> List[ExaminationsTransactionManagerTimerLockRecord]:
        """Return TimerLock records in transaction_manager where violation_idx_trma >= threshold."""
        return [r for r in self._exm_trma_timer__registry.values() if r.violation_idx_trma >= min_violation_idx]

    def export_timer_lock_snapshot_trma(self) -> str:
        """Serialize TimerLock transaction_manager registry state as JSON snapshot."""
        exm_trma_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_trma_stage,
                "violation_idx": r.violation_idx_trma,
                "score": r.compute_timer_lock_score_trma(),
            }
            for r in self._exm_trma_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "transaction_manager", "entity": "TimerLock", "rows": exm_trma_timer__rows}, indent=2)

@dataclass
class ExaminationsTransactionManagerIncidentSlipRecord:
    """Transaction & Rollback Manager record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_trma_stage: str = "SCHEDULED"
    seat_distance_trma: float = 5.9
    exm_trma_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "trma", "incident_slip"])
    exm_trma_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_trma(self, weight: float = 1.2) -> float:
        """Evaluate trma weighted seat_distance score for IncidentSlip."""
        exm_trma_incide_raw = (self.seat_distance_trma * weight) + 3.9
        exm_trma_incide_clamped = max(2.0, min(73.0, exm_trma_incide_raw))
        return round(exm_trma_incide_clamped, 4)

    def validate_incident_slip_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip transaction_manager invariants and seat_distance bounds [2.0, 73.0]."""
        exm_trma_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_trma_incide_issues.append("EXM-trma-05: missing incident_slip_id")
        if self.seat_distance_trma < 2.0 or self.seat_distance_trma > 73.0:
            exm_trma_incide_issues.append(f"EXM-trma-05: seat_distance={self.seat_distance_trma} outside [2.0, 73.0]")
        if self.examinations_trma_stage not in EXM_TRANSACTION_MANAGER_STATES:
            exm_trma_incide_issues.append(f"EXM-trma-05: invalid stage {self.examinations_trma_stage}")
        return len(exm_trma_incide_issues) == 0, exm_trma_incide_issues


class ExaminationsTransactionManagerIncidentSlipProcessor:
    """Transaction & Rollback Manager processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 73
    EXM_INCIDENT_SLIP_FACTOR = 1.2

    def __init__(self):
        self._exm_trma_incide_registry: Dict[str, ExaminationsTransactionManagerIncidentSlipRecord] = {}
        self._exm_trma_incide_audit: List[str] = []

    def upsert_incident_slip_trma(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsTransactionManagerIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in transaction_manager."""
        exm_trma_incide_rec = ExaminationsTransactionManagerIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_trma_stage=stage,
            seat_distance_trma=float(value),
        )
        self._exm_trma_incide_registry[rec_id] = exm_trma_incide_rec
        self._exm_trma_incide_audit.append(f"EXM:trma:IncidentSlip:{rec_id}={value:.2f}")
        return exm_trma_incide_rec

    def smooth_incident_slip_series(self, exm_trma_incide_series: List[float], alpha: float = 0.46) -> Dict[str, Any]:
        """Apply exponential smoothing over IncidentSlip seat_distance time series."""
        if not exm_trma_incide_series:
            return {"entity": "IncidentSlip", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        exm_trma_incide_ema = exm_trma_incide_series[0] * self.EXM_INCIDENT_SLIP_FACTOR
        exm_trma_incide_prev = exm_trma_incide_ema
        for exm_trma_incide_pt in exm_trma_incide_series[1:]:
            exm_trma_incide_prev = exm_trma_incide_ema
            exm_trma_incide_adj = (exm_trma_incide_pt * self.EXM_INCIDENT_SLIP_FACTOR) + 3.9
            exm_trma_incide_ema = (alpha * exm_trma_incide_adj) + ((1.0 - alpha) * exm_trma_incide_ema)
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "ema": round(exm_trma_incide_ema, 4),
            "slope": round(exm_trma_incide_ema - exm_trma_incide_prev, 4),
        }

    def filter_incident_slip_above_trma(self, min_seat_distance: float = 16.0) -> List[ExaminationsTransactionManagerIncidentSlipRecord]:
        """Return IncidentSlip records in transaction_manager where seat_distance_trma >= threshold."""
        return [r for r in self._exm_trma_incide_registry.values() if r.seat_distance_trma >= min_seat_distance]

    def export_incident_slip_snapshot_trma(self) -> str:
        """Serialize IncidentSlip transaction_manager registry state as JSON snapshot."""
        exm_trma_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_trma_stage,
                "seat_distance": r.seat_distance_trma,
                "score": r.compute_incident_slip_score_trma(),
            }
            for r in self._exm_trma_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "transaction_manager", "entity": "IncidentSlip", "rows": exm_trma_incide_rows}, indent=2)

@dataclass
class ExaminationsTransactionManagerPaperVariantRecord:
    """Transaction & Rollback Manager record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_trma_stage: str = "SEATED"
    duration_min_trma: float = 14.1
    exm_trma_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "trma", "paper_variant"])
    exm_trma_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_trma(self, weight: float = 1.37) -> float:
        """Evaluate trma weighted duration_min score for PaperVariant."""
        exm_trma_paper__raw = (self.duration_min_trma * weight) + 1.1
        exm_trma_paper__clamped = max(13.0, min(102.0, exm_trma_paper__raw))
        return round(exm_trma_paper__clamped, 4)

    def validate_paper_variant_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant transaction_manager invariants and duration_min bounds [13.0, 102.0]."""
        exm_trma_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_trma_paper__issues.append("EXM-trma-06: missing paper_variant_id")
        if self.duration_min_trma < 13.0 or self.duration_min_trma > 102.0:
            exm_trma_paper__issues.append(f"EXM-trma-06: duration_min={self.duration_min_trma} outside [13.0, 102.0]")
        if self.examinations_trma_stage not in EXM_TRANSACTION_MANAGER_STATES:
            exm_trma_paper__issues.append(f"EXM-trma-06: invalid stage {self.examinations_trma_stage}")
        return len(exm_trma_paper__issues) == 0, exm_trma_paper__issues


class ExaminationsTransactionManagerPaperVariantProcessor:
    """Transaction & Rollback Manager processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 102
    EXM_PAPER_VARIANT_FACTOR = 1.37

    def __init__(self):
        self._exm_trma_paper__registry: Dict[str, ExaminationsTransactionManagerPaperVariantRecord] = {}
        self._exm_trma_paper__audit: List[str] = []

    def upsert_paper_variant_trma(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsTransactionManagerPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in transaction_manager."""
        exm_trma_paper__rec = ExaminationsTransactionManagerPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_trma_stage=stage,
            duration_min_trma=float(value),
        )
        self._exm_trma_paper__registry[rec_id] = exm_trma_paper__rec
        self._exm_trma_paper__audit.append(f"EXM:trma:PaperVariant:{rec_id}={value:.2f}")
        return exm_trma_paper__rec

    def quantiles_paper_variant_band(self, exm_trma_paper__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PaperVariant duration_min."""
        if not exm_trma_paper__values:
            return {"entity": "PaperVariant", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_trma_paper__sorted = sorted(round(v * self.EXM_PAPER_VARIANT_FACTOR + 1.1, 4) for v in exm_trma_paper__values)
        exm_trma_paper__k = len(exm_trma_paper__sorted) - 1
        exm_trma_paper__p25 = exm_trma_paper__sorted[int(0.25 * exm_trma_paper__k)]
        exm_trma_paper__p50 = exm_trma_paper__sorted[int(0.50 * exm_trma_paper__k)]
        exm_trma_paper__p90 = exm_trma_paper__sorted[int(0.90 * exm_trma_paper__k)]
        return {
            "entity": "PaperVariant",
            "metric": "duration_min",
            "p25": exm_trma_paper__p25,
            "p50": exm_trma_paper__p50,
            "p90": exm_trma_paper__p90,
        }

    def filter_paper_variant_above_trma(self, min_duration_min: float = 30.5) -> List[ExaminationsTransactionManagerPaperVariantRecord]:
        """Return PaperVariant records in transaction_manager where duration_min_trma >= threshold."""
        return [r for r in self._exm_trma_paper__registry.values() if r.duration_min_trma >= min_duration_min]

    def export_paper_variant_snapshot_trma(self) -> str:
        """Serialize PaperVariant transaction_manager registry state as JSON snapshot."""
        exm_trma_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_trma_stage,
                "duration_min": r.duration_min_trma,
                "score": r.compute_paper_variant_score_trma(),
            }
            for r in self._exm_trma_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "transaction_manager", "entity": "PaperVariant", "rows": exm_trma_paper__rows}, indent=2)
