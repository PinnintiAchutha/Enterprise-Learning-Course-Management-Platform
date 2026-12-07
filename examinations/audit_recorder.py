"""Enterprise LMS Examinations: Cryptographic Audit Recorder.

Domain Code: EXM | Module: examinations.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for ExamBlueprint, SeatingGrid, and ProctorRoster.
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

EXM_AUDIT_RECORDER_VERSION = "2.6.9"
EXM_AUDIT_RECORDER_SEED = 249
EXM_AUDIT_RECORDER_STATES = ('SCHEDULED', 'SEATED', 'IN_PROGRESS', 'SUBMITTED')
EXM_AUDIT_RECORDER_METRICS = ('seat_distance', 'duration_min', 'variant_skew', 'violation_idx')


@dataclass
class ExaminationsAuditRecorderDescriptor:
    """Typed descriptor for Examinations ExamBlueprint (EXM)."""
    examinations_uid: str = field(default_factory=lambda: f"EXM-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "ExamBlueprint"
    lifecycle_state: str = "SCHEDULED"
    seat_distance: float = 0.74
    duration_min: float = 1.45
    variant_skew: float = 79.0
    violation_idx: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["examinations", "exm", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_exm(self) -> str:
        """Generate deterministic SHA-256 signature for ExamBlueprint."""
        raw_str = f"{self.examinations_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.seat_distance:.4f}|exm_audit_recorder_249"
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

class ExaminationsAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Examinations (EXM)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"exm_audit_recorder_249_genesis").hexdigest()
        self._examinations_blocks: List[Dict[str, Any]] = []

    def append_exam_blueprint_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable ExamBlueprint audit block linked to previous SHA-256 digest."""
        prev = self._examinations_blocks[-1]["block_hash"] if self._examinations_blocks else self._genesis
        seq = len(self._examinations_blocks) + 1
        body = {
            "seq": seq,
            "domain": "examinations",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._examinations_blocks.append(body)
        return body

    def verify_seating_grid_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full SeatingGrid ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._examinations_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class ExaminationsAuditRecorderExamBlueprintRecord:
    """Cryptographic Audit Recorder record for ExamBlueprint in Examinations (EXM)."""
    exam_blueprint_id: str
    examinations_aure_stage: str = "SCHEDULED"
    seat_distance_aure: float = 29.2
    exm_aure_exam_b_tags: List[str] = field(default_factory=lambda: ["EXM", "aure", "exam_blueprint"])
    exm_aure_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_blueprint_score_aure(self, weight: float = 1.79) -> float:
        """Evaluate aure weighted seat_distance score for ExamBlueprint."""
        exm_aure_exam_b_raw = (self.seat_distance_aure * weight) + 4.2
        exm_aure_exam_b_clamped = max(25.0, min(149.0, exm_aure_exam_b_raw))
        return round(exm_aure_exam_b_clamped, 4)

    def validate_exam_blueprint_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlueprint audit_recorder invariants and seat_distance bounds [25.0, 149.0]."""
        exm_aure_exam_b_issues: List[str] = []
        if not self.exam_blueprint_id:
            exm_aure_exam_b_issues.append("EXM-aure-01: missing exam_blueprint_id")
        if self.seat_distance_aure < 25.0 or self.seat_distance_aure > 149.0:
            exm_aure_exam_b_issues.append(f"EXM-aure-01: seat_distance={self.seat_distance_aure} outside [25.0, 149.0]")
        if self.examinations_aure_stage not in EXM_AUDIT_RECORDER_STATES:
            exm_aure_exam_b_issues.append(f"EXM-aure-01: invalid stage {self.examinations_aure_stage}")
        return len(exm_aure_exam_b_issues) == 0, exm_aure_exam_b_issues


class ExaminationsAuditRecorderExamBlueprintProcessor:
    """Cryptographic Audit Recorder processor for ExamBlueprint within Examinations (EXM)."""

    EXM_EXAM_BLUEPRINT_LIMIT = 149
    EXM_EXAM_BLUEPRINT_FACTOR = 1.79

    def __init__(self):
        self._exm_aure_exam_b_registry: Dict[str, ExaminationsAuditRecorderExamBlueprintRecord] = {}
        self._exm_aure_exam_b_audit: List[str] = []

    def upsert_exam_blueprint_aure(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsAuditRecorderExamBlueprintRecord:
        """Create or update ExamBlueprint record with seat_distance in audit_recorder."""
        exm_aure_exam_b_rec = ExaminationsAuditRecorderExamBlueprintRecord(
            exam_blueprint_id=rec_id,
            examinations_aure_stage=stage,
            seat_distance_aure=float(value),
        )
        self._exm_aure_exam_b_registry[rec_id] = exm_aure_exam_b_rec
        self._exm_aure_exam_b_audit.append(f"EXM:aure:ExamBlueprint:{rec_id}={value:.2f}")
        return exm_aure_exam_b_rec

    def audit_exam_blueprint_drift(self, exm_aure_exam_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExamBlueprint threshold drift and integrity digest."""
        exm_aure_exam_b_breaches = [x for x in exm_aure_exam_b_obs if x < 25.0 or x > 149.0]
        exm_aure_exam_b_digest_src = f"EXM:aure:ExamBlueprint:{len(exm_aure_exam_b_obs)}:{len(exm_aure_exam_b_breaches)}"
        exm_aure_exam_b_digest = hashlib.sha256(exm_aure_exam_b_digest_src.encode("utf-8")).hexdigest()[:16]
        exm_aure_exam_b_ratio = round(len(exm_aure_exam_b_breaches) / float(len(exm_aure_exam_b_obs)), 4) if exm_aure_exam_b_obs else 0.0
        return {
            "entity": "ExamBlueprint",
            "total": len(exm_aure_exam_b_obs),
            "breaches": len(exm_aure_exam_b_breaches),
            "breach_ratio": exm_aure_exam_b_ratio,
            "digest": exm_aure_exam_b_digest,
        }

    def filter_exam_blueprint_above_aure(self, min_seat_distance: float = 25.0) -> List[ExaminationsAuditRecorderExamBlueprintRecord]:
        """Return ExamBlueprint records in audit_recorder where seat_distance_aure >= threshold."""
        return [r for r in self._exm_aure_exam_b_registry.values() if r.seat_distance_aure >= min_seat_distance]

    def export_exam_blueprint_snapshot_aure(self) -> str:
        """Serialize ExamBlueprint audit_recorder registry state as JSON snapshot."""
        exm_aure_exam_b_rows = [
            {
                "id": r.exam_blueprint_id,
                "stage": r.examinations_aure_stage,
                "seat_distance": r.seat_distance_aure,
                "score": r.compute_exam_blueprint_score_aure(),
            }
            for r in self._exm_aure_exam_b_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "audit_recorder", "entity": "ExamBlueprint", "rows": exm_aure_exam_b_rows}, indent=2)

@dataclass
class ExaminationsAuditRecorderSeatingGridRecord:
    """Cryptographic Audit Recorder record for SeatingGrid in Examinations (EXM)."""
    seating_grid_id: str
    examinations_aure_stage: str = "SEATED"
    duration_min_aure: float = 11.9
    exm_aure_seatin_tags: List[str] = field(default_factory=lambda: ["EXM", "aure", "seating_grid"])
    exm_aure_seatin_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seating_grid_score_aure(self, weight: float = 1.11) -> float:
        """Evaluate aure weighted duration_min score for SeatingGrid."""
        exm_aure_seatin_raw = (self.duration_min_aure * weight) + 0.9
        exm_aure_seatin_clamped = max(11.0, min(178.0, exm_aure_seatin_raw))
        return round(exm_aure_seatin_clamped, 4)

    def validate_seating_grid_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SeatingGrid audit_recorder invariants and duration_min bounds [11.0, 178.0]."""
        exm_aure_seatin_issues: List[str] = []
        if not self.seating_grid_id:
            exm_aure_seatin_issues.append("EXM-aure-02: missing seating_grid_id")
        if self.duration_min_aure < 11.0 or self.duration_min_aure > 178.0:
            exm_aure_seatin_issues.append(f"EXM-aure-02: duration_min={self.duration_min_aure} outside [11.0, 178.0]")
        if self.examinations_aure_stage not in EXM_AUDIT_RECORDER_STATES:
            exm_aure_seatin_issues.append(f"EXM-aure-02: invalid stage {self.examinations_aure_stage}")
        return len(exm_aure_seatin_issues) == 0, exm_aure_seatin_issues


class ExaminationsAuditRecorderSeatingGridProcessor:
    """Cryptographic Audit Recorder processor for SeatingGrid within Examinations (EXM)."""

    EXM_SEATING_GRID_LIMIT = 178
    EXM_SEATING_GRID_FACTOR = 1.11

    def __init__(self):
        self._exm_aure_seatin_registry: Dict[str, ExaminationsAuditRecorderSeatingGridRecord] = {}
        self._exm_aure_seatin_audit: List[str] = []

    def upsert_seating_grid_aure(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsAuditRecorderSeatingGridRecord:
        """Create or update SeatingGrid record with duration_min in audit_recorder."""
        exm_aure_seatin_rec = ExaminationsAuditRecorderSeatingGridRecord(
            seating_grid_id=rec_id,
            examinations_aure_stage=stage,
            duration_min_aure=float(value),
        )
        self._exm_aure_seatin_registry[rec_id] = exm_aure_seatin_rec
        self._exm_aure_seatin_audit.append(f"EXM:aure:SeatingGrid:{rec_id}={value:.2f}")
        return exm_aure_seatin_rec

    def entropy_seating_grid_buckets(self, exm_aure_seatin_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SeatingGrid."""
        if not exm_aure_seatin_points:
            return {"entity": "SeatingGrid", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        exm_aure_seatin_lo, exm_aure_seatin_hi = min(exm_aure_seatin_points), max(exm_aure_seatin_points)
        exm_aure_seatin_span = (exm_aure_seatin_hi - exm_aure_seatin_lo) or 1.0
        exm_aure_seatin_hist = [0] * bins
        for exm_aure_seatin_p in exm_aure_seatin_points:
            exm_aure_seatin_bi = min(bins - 1, int(((exm_aure_seatin_p - exm_aure_seatin_lo) / exm_aure_seatin_span) * bins))
            exm_aure_seatin_hist[exm_aure_seatin_bi] += 1
        exm_aure_seatin_tot = float(len(exm_aure_seatin_points))
        exm_aure_seatin_ent = -sum((c / exm_aure_seatin_tot) * math.log2(c / exm_aure_seatin_tot) for c in exm_aure_seatin_hist if c > 0)
        return {
            "entity": "SeatingGrid",
            "bins": exm_aure_seatin_hist,
            "entropy": round(exm_aure_seatin_ent, 4),
        }

    def filter_seating_grid_above_aure(self, min_duration_min: float = 14.5) -> List[ExaminationsAuditRecorderSeatingGridRecord]:
        """Return SeatingGrid records in audit_recorder where duration_min_aure >= threshold."""
        return [r for r in self._exm_aure_seatin_registry.values() if r.duration_min_aure >= min_duration_min]

    def export_seating_grid_snapshot_aure(self) -> str:
        """Serialize SeatingGrid audit_recorder registry state as JSON snapshot."""
        exm_aure_seatin_rows = [
            {
                "id": r.seating_grid_id,
                "stage": r.examinations_aure_stage,
                "duration_min": r.duration_min_aure,
                "score": r.compute_seating_grid_score_aure(),
            }
            for r in self._exm_aure_seatin_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "audit_recorder", "entity": "SeatingGrid", "rows": exm_aure_seatin_rows}, indent=2)

@dataclass
class ExaminationsAuditRecorderProctorRosterRecord:
    """Cryptographic Audit Recorder record for ProctorRoster in Examinations (EXM)."""
    proctor_roster_id: str
    examinations_aure_stage: str = "IN_PROGRESS"
    variant_skew_aure: float = 24.3
    exm_aure_procto_tags: List[str] = field(default_factory=lambda: ["EXM", "aure", "proctor_roster"])
    exm_aure_procto_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_proctor_roster_score_aure(self, weight: float = 1.28) -> float:
        """Evaluate aure weighted variant_skew score for ProctorRoster."""
        exm_aure_procto_raw = (self.variant_skew_aure * weight) + 2.3
        exm_aure_procto_clamped = max(22.0, min(57.0, exm_aure_procto_raw))
        return round(exm_aure_procto_clamped, 4)

    def validate_proctor_roster_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ProctorRoster audit_recorder invariants and variant_skew bounds [22.0, 57.0]."""
        exm_aure_procto_issues: List[str] = []
        if not self.proctor_roster_id:
            exm_aure_procto_issues.append("EXM-aure-03: missing proctor_roster_id")
        if self.variant_skew_aure < 22.0 or self.variant_skew_aure > 57.0:
            exm_aure_procto_issues.append(f"EXM-aure-03: variant_skew={self.variant_skew_aure} outside [22.0, 57.0]")
        if self.examinations_aure_stage not in EXM_AUDIT_RECORDER_STATES:
            exm_aure_procto_issues.append(f"EXM-aure-03: invalid stage {self.examinations_aure_stage}")
        return len(exm_aure_procto_issues) == 0, exm_aure_procto_issues


class ExaminationsAuditRecorderProctorRosterProcessor:
    """Cryptographic Audit Recorder processor for ProctorRoster within Examinations (EXM)."""

    EXM_PROCTOR_ROSTER_LIMIT = 57
    EXM_PROCTOR_ROSTER_FACTOR = 1.28

    def __init__(self):
        self._exm_aure_procto_registry: Dict[str, ExaminationsAuditRecorderProctorRosterRecord] = {}
        self._exm_aure_procto_audit: List[str] = []

    def upsert_proctor_roster_aure(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ExaminationsAuditRecorderProctorRosterRecord:
        """Create or update ProctorRoster record with variant_skew in audit_recorder."""
        exm_aure_procto_rec = ExaminationsAuditRecorderProctorRosterRecord(
            proctor_roster_id=rec_id,
            examinations_aure_stage=stage,
            variant_skew_aure=float(value),
        )
        self._exm_aure_procto_registry[rec_id] = exm_aure_procto_rec
        self._exm_aure_procto_audit.append(f"EXM:aure:ProctorRoster:{rec_id}={value:.2f}")
        return exm_aure_procto_rec

    def evaluate_proctor_roster_cohort(self, exm_aure_procto_samples: List[float]) -> Dict[str, Any]:
        """Compute ProctorRoster cohort dispersion and z-score outlier count."""
        if not exm_aure_procto_samples:
            return {"entity": "ProctorRoster", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        exm_aure_procto_scaled = [round((v * self.EXM_PROCTOR_ROSTER_FACTOR) + 2.3, 4) for v in exm_aure_procto_samples]
        exm_aure_procto_n = len(exm_aure_procto_scaled)
        exm_aure_procto_mean = sum(exm_aure_procto_scaled) / float(exm_aure_procto_n)
        exm_aure_procto_var = sum((x - exm_aure_procto_mean) ** 2 for x in exm_aure_procto_scaled) / float(exm_aure_procto_n)
        exm_aure_procto_std = math.sqrt(exm_aure_procto_var) or 1e-6
        exm_aure_procto_outliers = sum(1 for x in exm_aure_procto_scaled if abs(x - exm_aure_procto_mean) > 2.0 * exm_aure_procto_std)
        return {
            "entity": "ProctorRoster",
            "metric": "variant_skew",
            "count": exm_aure_procto_n,
            "mean": round(exm_aure_procto_mean, 4),
            "std_dev": round(exm_aure_procto_std, 4),
            "outliers": exm_aure_procto_outliers,
        }

    def filter_proctor_roster_above_aure(self, min_variant_skew: float = 29.0) -> List[ExaminationsAuditRecorderProctorRosterRecord]:
        """Return ProctorRoster records in audit_recorder where variant_skew_aure >= threshold."""
        return [r for r in self._exm_aure_procto_registry.values() if r.variant_skew_aure >= min_variant_skew]

    def export_proctor_roster_snapshot_aure(self) -> str:
        """Serialize ProctorRoster audit_recorder registry state as JSON snapshot."""
        exm_aure_procto_rows = [
            {
                "id": r.proctor_roster_id,
                "stage": r.examinations_aure_stage,
                "variant_skew": r.variant_skew_aure,
                "score": r.compute_proctor_roster_score_aure(),
            }
            for r in self._exm_aure_procto_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "audit_recorder", "entity": "ProctorRoster", "rows": exm_aure_procto_rows}, indent=2)

@dataclass
class ExaminationsAuditRecorderTimerLockRecord:
    """Cryptographic Audit Recorder record for TimerLock in Examinations (EXM)."""
    timer_lock_id: str
    examinations_aure_stage: str = "SUBMITTED"
    violation_idx_aure: float = 11.7
    exm_aure_timer__tags: List[str] = field(default_factory=lambda: ["EXM", "aure", "timer_lock"])
    exm_aure_timer__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_timer_lock_score_aure(self, weight: float = 1.45) -> float:
        """Evaluate aure weighted violation_idx score for TimerLock."""
        exm_aure_timer__raw = (self.violation_idx_aure * weight) + 3.7
        exm_aure_timer__clamped = max(8.0, min(86.0, exm_aure_timer__raw))
        return round(exm_aure_timer__clamped, 4)

    def validate_timer_lock_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify TimerLock audit_recorder invariants and violation_idx bounds [8.0, 86.0]."""
        exm_aure_timer__issues: List[str] = []
        if not self.timer_lock_id:
            exm_aure_timer__issues.append("EXM-aure-04: missing timer_lock_id")
        if self.violation_idx_aure < 8.0 or self.violation_idx_aure > 86.0:
            exm_aure_timer__issues.append(f"EXM-aure-04: violation_idx={self.violation_idx_aure} outside [8.0, 86.0]")
        if self.examinations_aure_stage not in EXM_AUDIT_RECORDER_STATES:
            exm_aure_timer__issues.append(f"EXM-aure-04: invalid stage {self.examinations_aure_stage}")
        return len(exm_aure_timer__issues) == 0, exm_aure_timer__issues


class ExaminationsAuditRecorderTimerLockProcessor:
    """Cryptographic Audit Recorder processor for TimerLock within Examinations (EXM)."""

    EXM_TIMER_LOCK_LIMIT = 86
    EXM_TIMER_LOCK_FACTOR = 1.45

    def __init__(self):
        self._exm_aure_timer__registry: Dict[str, ExaminationsAuditRecorderTimerLockRecord] = {}
        self._exm_aure_timer__audit: List[str] = []

    def upsert_timer_lock_aure(self, rec_id: str, value: float, stage: str = "SUBMITTED") -> ExaminationsAuditRecorderTimerLockRecord:
        """Create or update TimerLock record with violation_idx in audit_recorder."""
        exm_aure_timer__rec = ExaminationsAuditRecorderTimerLockRecord(
            timer_lock_id=rec_id,
            examinations_aure_stage=stage,
            violation_idx_aure=float(value),
        )
        self._exm_aure_timer__registry[rec_id] = exm_aure_timer__rec
        self._exm_aure_timer__audit.append(f"EXM:aure:TimerLock:{rec_id}={value:.2f}")
        return exm_aure_timer__rec

    def smooth_timer_lock_series(self, exm_aure_timer__series: List[float], alpha: float = 0.27) -> Dict[str, Any]:
        """Apply exponential smoothing over TimerLock violation_idx time series."""
        if not exm_aure_timer__series:
            return {"entity": "TimerLock", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        exm_aure_timer__ema = exm_aure_timer__series[0] * self.EXM_TIMER_LOCK_FACTOR
        exm_aure_timer__prev = exm_aure_timer__ema
        for exm_aure_timer__pt in exm_aure_timer__series[1:]:
            exm_aure_timer__prev = exm_aure_timer__ema
            exm_aure_timer__adj = (exm_aure_timer__pt * self.EXM_TIMER_LOCK_FACTOR) + 3.7
            exm_aure_timer__ema = (alpha * exm_aure_timer__adj) + ((1.0 - alpha) * exm_aure_timer__ema)
        return {
            "entity": "TimerLock",
            "metric": "violation_idx",
            "ema": round(exm_aure_timer__ema, 4),
            "slope": round(exm_aure_timer__ema - exm_aure_timer__prev, 4),
        }

    def filter_timer_lock_above_aure(self, min_violation_idx: float = 18.5) -> List[ExaminationsAuditRecorderTimerLockRecord]:
        """Return TimerLock records in audit_recorder where violation_idx_aure >= threshold."""
        return [r for r in self._exm_aure_timer__registry.values() if r.violation_idx_aure >= min_violation_idx]

    def export_timer_lock_snapshot_aure(self) -> str:
        """Serialize TimerLock audit_recorder registry state as JSON snapshot."""
        exm_aure_timer__rows = [
            {
                "id": r.timer_lock_id,
                "stage": r.examinations_aure_stage,
                "violation_idx": r.violation_idx_aure,
                "score": r.compute_timer_lock_score_aure(),
            }
            for r in self._exm_aure_timer__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "audit_recorder", "entity": "TimerLock", "rows": exm_aure_timer__rows}, indent=2)

@dataclass
class ExaminationsAuditRecorderIncidentSlipRecord:
    """Cryptographic Audit Recorder record for IncidentSlip in Examinations (EXM)."""
    incident_slip_id: str
    examinations_aure_stage: str = "SCHEDULED"
    seat_distance_aure: float = 19.4
    exm_aure_incide_tags: List[str] = field(default_factory=lambda: ["EXM", "aure", "incident_slip"])
    exm_aure_incide_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_incident_slip_score_aure(self, weight: float = 1.62) -> float:
        """Evaluate aure weighted seat_distance score for IncidentSlip."""
        exm_aure_incide_raw = (self.seat_distance_aure * weight) + 0.4
        exm_aure_incide_clamped = max(19.0, min(115.0, exm_aure_incide_raw))
        return round(exm_aure_incide_clamped, 4)

    def validate_incident_slip_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify IncidentSlip audit_recorder invariants and seat_distance bounds [19.0, 115.0]."""
        exm_aure_incide_issues: List[str] = []
        if not self.incident_slip_id:
            exm_aure_incide_issues.append("EXM-aure-05: missing incident_slip_id")
        if self.seat_distance_aure < 19.0 or self.seat_distance_aure > 115.0:
            exm_aure_incide_issues.append(f"EXM-aure-05: seat_distance={self.seat_distance_aure} outside [19.0, 115.0]")
        if self.examinations_aure_stage not in EXM_AUDIT_RECORDER_STATES:
            exm_aure_incide_issues.append(f"EXM-aure-05: invalid stage {self.examinations_aure_stage}")
        return len(exm_aure_incide_issues) == 0, exm_aure_incide_issues


class ExaminationsAuditRecorderIncidentSlipProcessor:
    """Cryptographic Audit Recorder processor for IncidentSlip within Examinations (EXM)."""

    EXM_INCIDENT_SLIP_LIMIT = 115
    EXM_INCIDENT_SLIP_FACTOR = 1.62

    def __init__(self):
        self._exm_aure_incide_registry: Dict[str, ExaminationsAuditRecorderIncidentSlipRecord] = {}
        self._exm_aure_incide_audit: List[str] = []

    def upsert_incident_slip_aure(self, rec_id: str, value: float, stage: str = "SCHEDULED") -> ExaminationsAuditRecorderIncidentSlipRecord:
        """Create or update IncidentSlip record with seat_distance in audit_recorder."""
        exm_aure_incide_rec = ExaminationsAuditRecorderIncidentSlipRecord(
            incident_slip_id=rec_id,
            examinations_aure_stage=stage,
            seat_distance_aure=float(value),
        )
        self._exm_aure_incide_registry[rec_id] = exm_aure_incide_rec
        self._exm_aure_incide_audit.append(f"EXM:aure:IncidentSlip:{rec_id}={value:.2f}")
        return exm_aure_incide_rec

    def quantiles_incident_slip_band(self, exm_aure_incide_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for IncidentSlip seat_distance."""
        if not exm_aure_incide_values:
            return {"entity": "IncidentSlip", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        exm_aure_incide_sorted = sorted(round(v * self.EXM_INCIDENT_SLIP_FACTOR + 0.4, 4) for v in exm_aure_incide_values)
        exm_aure_incide_k = len(exm_aure_incide_sorted) - 1
        exm_aure_incide_p25 = exm_aure_incide_sorted[int(0.25 * exm_aure_incide_k)]
        exm_aure_incide_p50 = exm_aure_incide_sorted[int(0.50 * exm_aure_incide_k)]
        exm_aure_incide_p90 = exm_aure_incide_sorted[int(0.90 * exm_aure_incide_k)]
        return {
            "entity": "IncidentSlip",
            "metric": "seat_distance",
            "p25": exm_aure_incide_p25,
            "p50": exm_aure_incide_p50,
            "p90": exm_aure_incide_p90,
        }

    def filter_incident_slip_above_aure(self, min_seat_distance: float = 33.0) -> List[ExaminationsAuditRecorderIncidentSlipRecord]:
        """Return IncidentSlip records in audit_recorder where seat_distance_aure >= threshold."""
        return [r for r in self._exm_aure_incide_registry.values() if r.seat_distance_aure >= min_seat_distance]

    def export_incident_slip_snapshot_aure(self) -> str:
        """Serialize IncidentSlip audit_recorder registry state as JSON snapshot."""
        exm_aure_incide_rows = [
            {
                "id": r.incident_slip_id,
                "stage": r.examinations_aure_stage,
                "seat_distance": r.seat_distance_aure,
                "score": r.compute_incident_slip_score_aure(),
            }
            for r in self._exm_aure_incide_registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "audit_recorder", "entity": "IncidentSlip", "rows": exm_aure_incide_rows}, indent=2)

@dataclass
class ExaminationsAuditRecorderPaperVariantRecord:
    """Cryptographic Audit Recorder record for PaperVariant in Examinations (EXM)."""
    paper_variant_id: str
    examinations_aure_stage: str = "SEATED"
    duration_min_aure: float = 6.8
    exm_aure_paper__tags: List[str] = field(default_factory=lambda: ["EXM", "aure", "paper_variant"])
    exm_aure_paper__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_paper_variant_score_aure(self, weight: float = 1.79) -> float:
        """Evaluate aure weighted duration_min score for PaperVariant."""
        exm_aure_paper__raw = (self.duration_min_aure * weight) + 1.8
        exm_aure_paper__clamped = max(5.0, min(144.0, exm_aure_paper__raw))
        return round(exm_aure_paper__clamped, 4)

    def validate_paper_variant_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PaperVariant audit_recorder invariants and duration_min bounds [5.0, 144.0]."""
        exm_aure_paper__issues: List[str] = []
        if not self.paper_variant_id:
            exm_aure_paper__issues.append("EXM-aure-06: missing paper_variant_id")
        if self.duration_min_aure < 5.0 or self.duration_min_aure > 144.0:
            exm_aure_paper__issues.append(f"EXM-aure-06: duration_min={self.duration_min_aure} outside [5.0, 144.0]")
        if self.examinations_aure_stage not in EXM_AUDIT_RECORDER_STATES:
            exm_aure_paper__issues.append(f"EXM-aure-06: invalid stage {self.examinations_aure_stage}")
        return len(exm_aure_paper__issues) == 0, exm_aure_paper__issues


class ExaminationsAuditRecorderPaperVariantProcessor:
    """Cryptographic Audit Recorder processor for PaperVariant within Examinations (EXM)."""

    EXM_PAPER_VARIANT_LIMIT = 144
    EXM_PAPER_VARIANT_FACTOR = 1.79

    def __init__(self):
        self._exm_aure_paper__registry: Dict[str, ExaminationsAuditRecorderPaperVariantRecord] = {}
        self._exm_aure_paper__audit: List[str] = []

    def upsert_paper_variant_aure(self, rec_id: str, value: float, stage: str = "SEATED") -> ExaminationsAuditRecorderPaperVariantRecord:
        """Create or update PaperVariant record with duration_min in audit_recorder."""
        exm_aure_paper__rec = ExaminationsAuditRecorderPaperVariantRecord(
            paper_variant_id=rec_id,
            examinations_aure_stage=stage,
            duration_min_aure=float(value),
        )
        self._exm_aure_paper__registry[rec_id] = exm_aure_paper__rec
        self._exm_aure_paper__audit.append(f"EXM:aure:PaperVariant:{rec_id}={value:.2f}")
        return exm_aure_paper__rec

    def audit_paper_variant_drift(self, exm_aure_paper__obs: List[float]) -> Dict[str, Any]:
        """Evaluate PaperVariant threshold drift and integrity digest."""
        exm_aure_paper__breaches = [x for x in exm_aure_paper__obs if x < 5.0 or x > 144.0]
        exm_aure_paper__digest_src = f"EXM:aure:PaperVariant:{len(exm_aure_paper__obs)}:{len(exm_aure_paper__breaches)}"
        exm_aure_paper__digest = hashlib.sha256(exm_aure_paper__digest_src.encode("utf-8")).hexdigest()[:16]
        exm_aure_paper__ratio = round(len(exm_aure_paper__breaches) / float(len(exm_aure_paper__obs)), 4) if exm_aure_paper__obs else 0.0
        return {
            "entity": "PaperVariant",
            "total": len(exm_aure_paper__obs),
            "breaches": len(exm_aure_paper__breaches),
            "breach_ratio": exm_aure_paper__ratio,
            "digest": exm_aure_paper__digest,
        }

    def filter_paper_variant_above_aure(self, min_duration_min: float = 22.5) -> List[ExaminationsAuditRecorderPaperVariantRecord]:
        """Return PaperVariant records in audit_recorder where duration_min_aure >= threshold."""
        return [r for r in self._exm_aure_paper__registry.values() if r.duration_min_aure >= min_duration_min]

    def export_paper_variant_snapshot_aure(self) -> str:
        """Serialize PaperVariant audit_recorder registry state as JSON snapshot."""
        exm_aure_paper__rows = [
            {
                "id": r.paper_variant_id,
                "stage": r.examinations_aure_stage,
                "duration_min": r.duration_min_aure,
                "score": r.compute_paper_variant_score_aure(),
            }
            for r in self._exm_aure_paper__registry.values()
        ]
        return json.dumps({"domain": "examinations", "module": "audit_recorder", "entity": "PaperVariant", "rows": exm_aure_paper__rows}, indent=2)
