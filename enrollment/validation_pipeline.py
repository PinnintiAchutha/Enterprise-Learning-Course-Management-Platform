"""Enterprise LMS Enrollment: Business Invariant Validator.

Domain Code: ENR | Module: enrollment.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_VALIDATION_PIPELINE_VERSION = "2.6.9"
ENR_VALIDATION_PIPELINE_SEED = 219
ENR_VALIDATION_PIPELINE_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_VALIDATION_PIPELINE_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentValidationPipelineDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.44
    waitlist_rank: float = 1.45
    drop_rate: float = 49.0
    seat_velocity: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_validation_pipeline_219"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_enr_map(self) -> Dict[str, Any]:
        """Convert SeatAllocation descriptor to canonical dictionary."""
        return {
            "enrollment_uid": self.enrollment_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "capacity_pct": self.capacity_pct,
            "waitlist_rank": self.waitlist_rank,
            "drop_rate": self.drop_rate,
            "seat_velocity": self.seat_velocity,
            "signature": self.signature_enr(),
        }

class EnrollmentValidationPipelineService:
    """Specialized Business Invariant Validator controller for Enrollment (ENR)."""

    def __init__(self, capacity: int = 319):
        self.capacity = capacity
        self._enrollment_validation_pipeline_items: Dict[str, EnrollmentValidationPipelineDescriptor] = {}
        self._enrollment_validation_pipeline_events: List[str] = []

    def register_seat_allocation_enr(self, item: EnrollmentValidationPipelineDescriptor) -> EnrollmentValidationPipelineDescriptor:
        """Register SeatAllocation descriptor inside Enrollment validation_pipeline."""
        uid = item.enrollment_uid
        self._enrollment_validation_pipeline_items[uid] = item
        self._enrollment_validation_pipeline_events.append(f"ENR:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_waitlist_queue_enr(self) -> Dict[str, Any]:
        """Summarize capacity_pct and waitlist_rank across registered WaitlistQueue records."""
        items = list(self._enrollment_validation_pipeline_items.values())
        if not items:
            return {"domain": "enrollment", "archetype": "validation_pipeline", "count": 0, "capacity_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "capacity_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "waitlist_rank", 0.0) for it in items) / len(items)
        return {
            "domain": "enrollment",
            "archetype": "validation_pipeline",
            "count": len(items),
            "capacity_pct_avg": round(avg_m0, 4),
            "waitlist_rank_avg": round(avg_m1, 4),
        }

@dataclass
class EnrollmentValidationPipelineSeatAllocationRecord:
    """Business Invariant Validator record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_vapi_stage: str = "WAITLISTED"
    capacity_pct_vapi: float = 24.6
    enr_vapi_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "vapi", "seat_allocation"])
    enr_vapi_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_vapi(self, weight: float = 1.49) -> float:
        """Evaluate vapi weighted capacity_pct score for SeatAllocation."""
        enr_vapi_seat_a_raw = (self.capacity_pct_vapi * weight) + 4.6
        enr_vapi_seat_a_clamped = max(20.0, min(119.0, enr_vapi_seat_a_raw))
        return round(enr_vapi_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation validation_pipeline invariants and capacity_pct bounds [20.0, 119.0]."""
        enr_vapi_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_vapi_seat_a_issues.append("ENR-vapi-01: missing seat_allocation_id")
        if self.capacity_pct_vapi < 20.0 or self.capacity_pct_vapi > 119.0:
            enr_vapi_seat_a_issues.append(f"ENR-vapi-01: capacity_pct={self.capacity_pct_vapi} outside [20.0, 119.0]")
        if self.enrollment_vapi_stage not in ENR_VALIDATION_PIPELINE_STATES:
            enr_vapi_seat_a_issues.append(f"ENR-vapi-01: invalid stage {self.enrollment_vapi_stage}")
        return len(enr_vapi_seat_a_issues) == 0, enr_vapi_seat_a_issues


class EnrollmentValidationPipelineSeatAllocationProcessor:
    """Business Invariant Validator processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 119
    ENR_SEAT_ALLOCATION_FACTOR = 1.49

    def __init__(self):
        self._enr_vapi_seat_a_registry: Dict[str, EnrollmentValidationPipelineSeatAllocationRecord] = {}
        self._enr_vapi_seat_a_audit: List[str] = []

    def upsert_seat_allocation_vapi(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentValidationPipelineSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in validation_pipeline."""
        enr_vapi_seat_a_rec = EnrollmentValidationPipelineSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_vapi_stage=stage,
            capacity_pct_vapi=float(value),
        )
        self._enr_vapi_seat_a_registry[rec_id] = enr_vapi_seat_a_rec
        self._enr_vapi_seat_a_audit.append(f"ENR:vapi:SeatAllocation:{rec_id}={value:.2f}")
        return enr_vapi_seat_a_rec

    def entropy_seat_allocation_buckets(self, enr_vapi_seat_a_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SeatAllocation."""
        if not enr_vapi_seat_a_points:
            return {"entity": "SeatAllocation", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        enr_vapi_seat_a_lo, enr_vapi_seat_a_hi = min(enr_vapi_seat_a_points), max(enr_vapi_seat_a_points)
        enr_vapi_seat_a_span = (enr_vapi_seat_a_hi - enr_vapi_seat_a_lo) or 1.0
        enr_vapi_seat_a_hist = [0] * bins
        for enr_vapi_seat_a_p in enr_vapi_seat_a_points:
            enr_vapi_seat_a_bi = min(bins - 1, int(((enr_vapi_seat_a_p - enr_vapi_seat_a_lo) / enr_vapi_seat_a_span) * bins))
            enr_vapi_seat_a_hist[enr_vapi_seat_a_bi] += 1
        enr_vapi_seat_a_tot = float(len(enr_vapi_seat_a_points))
        enr_vapi_seat_a_ent = -sum((c / enr_vapi_seat_a_tot) * math.log2(c / enr_vapi_seat_a_tot) for c in enr_vapi_seat_a_hist if c > 0)
        return {
            "entity": "SeatAllocation",
            "bins": enr_vapi_seat_a_hist,
            "entropy": round(enr_vapi_seat_a_ent, 4),
        }

    def filter_seat_allocation_above_vapi(self, min_capacity_pct: float = 20.0) -> List[EnrollmentValidationPipelineSeatAllocationRecord]:
        """Return SeatAllocation records in validation_pipeline where capacity_pct_vapi >= threshold."""
        return [r for r in self._enr_vapi_seat_a_registry.values() if r.capacity_pct_vapi >= min_capacity_pct]

    def export_seat_allocation_snapshot_vapi(self) -> str:
        """Serialize SeatAllocation validation_pipeline registry state as JSON snapshot."""
        enr_vapi_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_vapi_stage,
                "capacity_pct": r.capacity_pct_vapi,
                "score": r.compute_seat_allocation_score_vapi(),
            }
            for r in self._enr_vapi_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "validation_pipeline", "entity": "SeatAllocation", "rows": enr_vapi_seat_a_rows}, indent=2)

@dataclass
class EnrollmentValidationPipelineWaitlistQueueRecord:
    """Business Invariant Validator record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_vapi_stage: str = "ENROLLED"
    waitlist_rank_vapi: float = 9.0
    enr_vapi_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "vapi", "waitlist_queue"])
    enr_vapi_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_vapi(self, weight: float = 1.66) -> float:
        """Evaluate vapi weighted waitlist_rank score for WaitlistQueue."""
        enr_vapi_waitli_raw = (self.waitlist_rank_vapi * weight) + 3.0
        enr_vapi_waitli_clamped = max(6.0, min(148.0, enr_vapi_waitli_raw))
        return round(enr_vapi_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue validation_pipeline invariants and waitlist_rank bounds [6.0, 148.0]."""
        enr_vapi_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_vapi_waitli_issues.append("ENR-vapi-02: missing waitlist_queue_id")
        if self.waitlist_rank_vapi < 6.0 or self.waitlist_rank_vapi > 148.0:
            enr_vapi_waitli_issues.append(f"ENR-vapi-02: waitlist_rank={self.waitlist_rank_vapi} outside [6.0, 148.0]")
        if self.enrollment_vapi_stage not in ENR_VALIDATION_PIPELINE_STATES:
            enr_vapi_waitli_issues.append(f"ENR-vapi-02: invalid stage {self.enrollment_vapi_stage}")
        return len(enr_vapi_waitli_issues) == 0, enr_vapi_waitli_issues


class EnrollmentValidationPipelineWaitlistQueueProcessor:
    """Business Invariant Validator processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 148
    ENR_WAITLIST_QUEUE_FACTOR = 1.66

    def __init__(self):
        self._enr_vapi_waitli_registry: Dict[str, EnrollmentValidationPipelineWaitlistQueueRecord] = {}
        self._enr_vapi_waitli_audit: List[str] = []

    def upsert_waitlist_queue_vapi(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentValidationPipelineWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in validation_pipeline."""
        enr_vapi_waitli_rec = EnrollmentValidationPipelineWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_vapi_stage=stage,
            waitlist_rank_vapi=float(value),
        )
        self._enr_vapi_waitli_registry[rec_id] = enr_vapi_waitli_rec
        self._enr_vapi_waitli_audit.append(f"ENR:vapi:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_vapi_waitli_rec

    def evaluate_waitlist_queue_cohort(self, enr_vapi_waitli_samples: List[float]) -> Dict[str, Any]:
        """Compute WaitlistQueue cohort dispersion and z-score outlier count."""
        if not enr_vapi_waitli_samples:
            return {"entity": "WaitlistQueue", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        enr_vapi_waitli_scaled = [round((v * self.ENR_WAITLIST_QUEUE_FACTOR) + 3.0, 4) for v in enr_vapi_waitli_samples]
        enr_vapi_waitli_n = len(enr_vapi_waitli_scaled)
        enr_vapi_waitli_mean = sum(enr_vapi_waitli_scaled) / float(enr_vapi_waitli_n)
        enr_vapi_waitli_var = sum((x - enr_vapi_waitli_mean) ** 2 for x in enr_vapi_waitli_scaled) / float(enr_vapi_waitli_n)
        enr_vapi_waitli_std = math.sqrt(enr_vapi_waitli_var) or 1e-6
        enr_vapi_waitli_outliers = sum(1 for x in enr_vapi_waitli_scaled if abs(x - enr_vapi_waitli_mean) > 2.0 * enr_vapi_waitli_std)
        return {
            "entity": "WaitlistQueue",
            "metric": "waitlist_rank",
            "count": enr_vapi_waitli_n,
            "mean": round(enr_vapi_waitli_mean, 4),
            "std_dev": round(enr_vapi_waitli_std, 4),
            "outliers": enr_vapi_waitli_outliers,
        }

    def filter_waitlist_queue_above_vapi(self, min_waitlist_rank: float = 9.5) -> List[EnrollmentValidationPipelineWaitlistQueueRecord]:
        """Return WaitlistQueue records in validation_pipeline where waitlist_rank_vapi >= threshold."""
        return [r for r in self._enr_vapi_waitli_registry.values() if r.waitlist_rank_vapi >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_vapi(self) -> str:
        """Serialize WaitlistQueue validation_pipeline registry state as JSON snapshot."""
        enr_vapi_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_vapi_stage,
                "waitlist_rank": r.waitlist_rank_vapi,
                "score": r.compute_waitlist_queue_score_vapi(),
            }
            for r in self._enr_vapi_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "validation_pipeline", "entity": "WaitlistQueue", "rows": enr_vapi_waitli_rows}, indent=2)

@dataclass
class EnrollmentValidationPipelinePrereqCheckRecord:
    """Business Invariant Validator record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_vapi_stage: str = "DEFERRED"
    drop_rate_vapi: float = 18.4
    enr_vapi_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "vapi", "prereq_check"])
    enr_vapi_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_vapi(self, weight: float = 1.83) -> float:
        """Evaluate vapi weighted drop_rate score for PrereqCheck."""
        enr_vapi_prereq_raw = (self.drop_rate_vapi * weight) + 1.4
        enr_vapi_prereq_clamped = max(17.0, min(177.0, enr_vapi_prereq_raw))
        return round(enr_vapi_prereq_clamped, 4)

    def validate_prereq_check_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck validation_pipeline invariants and drop_rate bounds [17.0, 177.0]."""
        enr_vapi_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_vapi_prereq_issues.append("ENR-vapi-03: missing prereq_check_id")
        if self.drop_rate_vapi < 17.0 or self.drop_rate_vapi > 177.0:
            enr_vapi_prereq_issues.append(f"ENR-vapi-03: drop_rate={self.drop_rate_vapi} outside [17.0, 177.0]")
        if self.enrollment_vapi_stage not in ENR_VALIDATION_PIPELINE_STATES:
            enr_vapi_prereq_issues.append(f"ENR-vapi-03: invalid stage {self.enrollment_vapi_stage}")
        return len(enr_vapi_prereq_issues) == 0, enr_vapi_prereq_issues


class EnrollmentValidationPipelinePrereqCheckProcessor:
    """Business Invariant Validator processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 177
    ENR_PREREQ_CHECK_FACTOR = 1.83

    def __init__(self):
        self._enr_vapi_prereq_registry: Dict[str, EnrollmentValidationPipelinePrereqCheckRecord] = {}
        self._enr_vapi_prereq_audit: List[str] = []

    def upsert_prereq_check_vapi(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentValidationPipelinePrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in validation_pipeline."""
        enr_vapi_prereq_rec = EnrollmentValidationPipelinePrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_vapi_stage=stage,
            drop_rate_vapi=float(value),
        )
        self._enr_vapi_prereq_registry[rec_id] = enr_vapi_prereq_rec
        self._enr_vapi_prereq_audit.append(f"ENR:vapi:PrereqCheck:{rec_id}={value:.2f}")
        return enr_vapi_prereq_rec

    def smooth_prereq_check_series(self, enr_vapi_prereq_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over PrereqCheck drop_rate time series."""
        if not enr_vapi_prereq_series:
            return {"entity": "PrereqCheck", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        enr_vapi_prereq_ema = enr_vapi_prereq_series[0] * self.ENR_PREREQ_CHECK_FACTOR
        enr_vapi_prereq_prev = enr_vapi_prereq_ema
        for enr_vapi_prereq_pt in enr_vapi_prereq_series[1:]:
            enr_vapi_prereq_prev = enr_vapi_prereq_ema
            enr_vapi_prereq_adj = (enr_vapi_prereq_pt * self.ENR_PREREQ_CHECK_FACTOR) + 1.4
            enr_vapi_prereq_ema = (alpha * enr_vapi_prereq_adj) + ((1.0 - alpha) * enr_vapi_prereq_ema)
        return {
            "entity": "PrereqCheck",
            "metric": "drop_rate",
            "ema": round(enr_vapi_prereq_ema, 4),
            "slope": round(enr_vapi_prereq_ema - enr_vapi_prereq_prev, 4),
        }

    def filter_prereq_check_above_vapi(self, min_drop_rate: float = 24.0) -> List[EnrollmentValidationPipelinePrereqCheckRecord]:
        """Return PrereqCheck records in validation_pipeline where drop_rate_vapi >= threshold."""
        return [r for r in self._enr_vapi_prereq_registry.values() if r.drop_rate_vapi >= min_drop_rate]

    def export_prereq_check_snapshot_vapi(self) -> str:
        """Serialize PrereqCheck validation_pipeline registry state as JSON snapshot."""
        enr_vapi_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_vapi_stage,
                "drop_rate": r.drop_rate_vapi,
                "score": r.compute_prereq_check_score_vapi(),
            }
            for r in self._enr_vapi_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "validation_pipeline", "entity": "PrereqCheck", "rows": enr_vapi_prereq_rows}, indent=2)

@dataclass
class EnrollmentValidationPipelineDropDeadlineRecord:
    """Business Invariant Validator record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_vapi_stage: str = "WITHDRAWN"
    seat_velocity_vapi: float = 7.5
    enr_vapi_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "vapi", "drop_deadline"])
    enr_vapi_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_vapi(self, weight: float = 1.15) -> float:
        """Evaluate vapi weighted seat_velocity score for DropDeadline."""
        enr_vapi_drop_d_raw = (self.seat_velocity_vapi * weight) + 4.5
        enr_vapi_drop_d_clamped = max(3.0, min(56.0, enr_vapi_drop_d_raw))
        return round(enr_vapi_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline validation_pipeline invariants and seat_velocity bounds [3.0, 56.0]."""
        enr_vapi_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_vapi_drop_d_issues.append("ENR-vapi-04: missing drop_deadline_id")
        if self.seat_velocity_vapi < 3.0 or self.seat_velocity_vapi > 56.0:
            enr_vapi_drop_d_issues.append(f"ENR-vapi-04: seat_velocity={self.seat_velocity_vapi} outside [3.0, 56.0]")
        if self.enrollment_vapi_stage not in ENR_VALIDATION_PIPELINE_STATES:
            enr_vapi_drop_d_issues.append(f"ENR-vapi-04: invalid stage {self.enrollment_vapi_stage}")
        return len(enr_vapi_drop_d_issues) == 0, enr_vapi_drop_d_issues


class EnrollmentValidationPipelineDropDeadlineProcessor:
    """Business Invariant Validator processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 56
    ENR_DROP_DEADLINE_FACTOR = 1.15

    def __init__(self):
        self._enr_vapi_drop_d_registry: Dict[str, EnrollmentValidationPipelineDropDeadlineRecord] = {}
        self._enr_vapi_drop_d_audit: List[str] = []

    def upsert_drop_deadline_vapi(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentValidationPipelineDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in validation_pipeline."""
        enr_vapi_drop_d_rec = EnrollmentValidationPipelineDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_vapi_stage=stage,
            seat_velocity_vapi=float(value),
        )
        self._enr_vapi_drop_d_registry[rec_id] = enr_vapi_drop_d_rec
        self._enr_vapi_drop_d_audit.append(f"ENR:vapi:DropDeadline:{rec_id}={value:.2f}")
        return enr_vapi_drop_d_rec

    def quantiles_drop_deadline_band(self, enr_vapi_drop_d_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DropDeadline seat_velocity."""
        if not enr_vapi_drop_d_values:
            return {"entity": "DropDeadline", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_vapi_drop_d_sorted = sorted(round(v * self.ENR_DROP_DEADLINE_FACTOR + 4.5, 4) for v in enr_vapi_drop_d_values)
        enr_vapi_drop_d_k = len(enr_vapi_drop_d_sorted) - 1
        enr_vapi_drop_d_p25 = enr_vapi_drop_d_sorted[int(0.25 * enr_vapi_drop_d_k)]
        enr_vapi_drop_d_p50 = enr_vapi_drop_d_sorted[int(0.50 * enr_vapi_drop_d_k)]
        enr_vapi_drop_d_p90 = enr_vapi_drop_d_sorted[int(0.90 * enr_vapi_drop_d_k)]
        return {
            "entity": "DropDeadline",
            "metric": "seat_velocity",
            "p25": enr_vapi_drop_d_p25,
            "p50": enr_vapi_drop_d_p50,
            "p90": enr_vapi_drop_d_p90,
        }

    def filter_drop_deadline_above_vapi(self, min_seat_velocity: float = 13.5) -> List[EnrollmentValidationPipelineDropDeadlineRecord]:
        """Return DropDeadline records in validation_pipeline where seat_velocity_vapi >= threshold."""
        return [r for r in self._enr_vapi_drop_d_registry.values() if r.seat_velocity_vapi >= min_seat_velocity]

    def export_drop_deadline_snapshot_vapi(self) -> str:
        """Serialize DropDeadline validation_pipeline registry state as JSON snapshot."""
        enr_vapi_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_vapi_stage,
                "seat_velocity": r.seat_velocity_vapi,
                "score": r.compute_drop_deadline_score_vapi(),
            }
            for r in self._enr_vapi_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "validation_pipeline", "entity": "DropDeadline", "rows": enr_vapi_drop_d_rows}, indent=2)

@dataclass
class EnrollmentValidationPipelineCohortRosterRecord:
    """Business Invariant Validator record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_vapi_stage: str = "WAITLISTED"
    capacity_pct_vapi: float = 16.9
    enr_vapi_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "vapi", "cohort_roster"])
    enr_vapi_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_vapi(self, weight: float = 1.32) -> float:
        """Evaluate vapi weighted capacity_pct score for CohortRoster."""
        enr_vapi_cohort_raw = (self.capacity_pct_vapi * weight) + 2.9
        enr_vapi_cohort_clamped = max(14.0, min(85.0, enr_vapi_cohort_raw))
        return round(enr_vapi_cohort_clamped, 4)

    def validate_cohort_roster_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster validation_pipeline invariants and capacity_pct bounds [14.0, 85.0]."""
        enr_vapi_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_vapi_cohort_issues.append("ENR-vapi-05: missing cohort_roster_id")
        if self.capacity_pct_vapi < 14.0 or self.capacity_pct_vapi > 85.0:
            enr_vapi_cohort_issues.append(f"ENR-vapi-05: capacity_pct={self.capacity_pct_vapi} outside [14.0, 85.0]")
        if self.enrollment_vapi_stage not in ENR_VALIDATION_PIPELINE_STATES:
            enr_vapi_cohort_issues.append(f"ENR-vapi-05: invalid stage {self.enrollment_vapi_stage}")
        return len(enr_vapi_cohort_issues) == 0, enr_vapi_cohort_issues


class EnrollmentValidationPipelineCohortRosterProcessor:
    """Business Invariant Validator processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 85
    ENR_COHORT_ROSTER_FACTOR = 1.32

    def __init__(self):
        self._enr_vapi_cohort_registry: Dict[str, EnrollmentValidationPipelineCohortRosterRecord] = {}
        self._enr_vapi_cohort_audit: List[str] = []

    def upsert_cohort_roster_vapi(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentValidationPipelineCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in validation_pipeline."""
        enr_vapi_cohort_rec = EnrollmentValidationPipelineCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_vapi_stage=stage,
            capacity_pct_vapi=float(value),
        )
        self._enr_vapi_cohort_registry[rec_id] = enr_vapi_cohort_rec
        self._enr_vapi_cohort_audit.append(f"ENR:vapi:CohortRoster:{rec_id}={value:.2f}")
        return enr_vapi_cohort_rec

    def audit_cohort_roster_drift(self, enr_vapi_cohort_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CohortRoster threshold drift and integrity digest."""
        enr_vapi_cohort_breaches = [x for x in enr_vapi_cohort_obs if x < 14.0 or x > 85.0]
        enr_vapi_cohort_digest_src = f"ENR:vapi:CohortRoster:{len(enr_vapi_cohort_obs)}:{len(enr_vapi_cohort_breaches)}"
        enr_vapi_cohort_digest = hashlib.sha256(enr_vapi_cohort_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_vapi_cohort_ratio = round(len(enr_vapi_cohort_breaches) / float(len(enr_vapi_cohort_obs)), 4) if enr_vapi_cohort_obs else 0.0
        return {
            "entity": "CohortRoster",
            "total": len(enr_vapi_cohort_obs),
            "breaches": len(enr_vapi_cohort_breaches),
            "breach_ratio": enr_vapi_cohort_ratio,
            "digest": enr_vapi_cohort_digest,
        }

    def filter_cohort_roster_above_vapi(self, min_capacity_pct: float = 28.0) -> List[EnrollmentValidationPipelineCohortRosterRecord]:
        """Return CohortRoster records in validation_pipeline where capacity_pct_vapi >= threshold."""
        return [r for r in self._enr_vapi_cohort_registry.values() if r.capacity_pct_vapi >= min_capacity_pct]

    def export_cohort_roster_snapshot_vapi(self) -> str:
        """Serialize CohortRoster validation_pipeline registry state as JSON snapshot."""
        enr_vapi_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_vapi_stage,
                "capacity_pct": r.capacity_pct_vapi,
                "score": r.compute_cohort_roster_score_vapi(),
            }
            for r in self._enr_vapi_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "validation_pipeline", "entity": "CohortRoster", "rows": enr_vapi_cohort_rows}, indent=2)

@dataclass
class EnrollmentValidationPipelineOverrideTokenRecord:
    """Business Invariant Validator record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_vapi_stage: str = "ENROLLED"
    waitlist_rank_vapi: float = 26.3
    enr_vapi_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "vapi", "override_token"])
    enr_vapi_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_vapi(self, weight: float = 1.49) -> float:
        """Evaluate vapi weighted waitlist_rank score for OverrideToken."""
        enr_vapi_overri_raw = (self.waitlist_rank_vapi * weight) + 1.3
        enr_vapi_overri_clamped = max(25.0, min(114.0, enr_vapi_overri_raw))
        return round(enr_vapi_overri_clamped, 4)

    def validate_override_token_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken validation_pipeline invariants and waitlist_rank bounds [25.0, 114.0]."""
        enr_vapi_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_vapi_overri_issues.append("ENR-vapi-06: missing override_token_id")
        if self.waitlist_rank_vapi < 25.0 or self.waitlist_rank_vapi > 114.0:
            enr_vapi_overri_issues.append(f"ENR-vapi-06: waitlist_rank={self.waitlist_rank_vapi} outside [25.0, 114.0]")
        if self.enrollment_vapi_stage not in ENR_VALIDATION_PIPELINE_STATES:
            enr_vapi_overri_issues.append(f"ENR-vapi-06: invalid stage {self.enrollment_vapi_stage}")
        return len(enr_vapi_overri_issues) == 0, enr_vapi_overri_issues


class EnrollmentValidationPipelineOverrideTokenProcessor:
    """Business Invariant Validator processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 114
    ENR_OVERRIDE_TOKEN_FACTOR = 1.49

    def __init__(self):
        self._enr_vapi_overri_registry: Dict[str, EnrollmentValidationPipelineOverrideTokenRecord] = {}
        self._enr_vapi_overri_audit: List[str] = []

    def upsert_override_token_vapi(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentValidationPipelineOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in validation_pipeline."""
        enr_vapi_overri_rec = EnrollmentValidationPipelineOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_vapi_stage=stage,
            waitlist_rank_vapi=float(value),
        )
        self._enr_vapi_overri_registry[rec_id] = enr_vapi_overri_rec
        self._enr_vapi_overri_audit.append(f"ENR:vapi:OverrideToken:{rec_id}={value:.2f}")
        return enr_vapi_overri_rec

    def entropy_override_token_buckets(self, enr_vapi_overri_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for OverrideToken."""
        if not enr_vapi_overri_points:
            return {"entity": "OverrideToken", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        enr_vapi_overri_lo, enr_vapi_overri_hi = min(enr_vapi_overri_points), max(enr_vapi_overri_points)
        enr_vapi_overri_span = (enr_vapi_overri_hi - enr_vapi_overri_lo) or 1.0
        enr_vapi_overri_hist = [0] * bins
        for enr_vapi_overri_p in enr_vapi_overri_points:
            enr_vapi_overri_bi = min(bins - 1, int(((enr_vapi_overri_p - enr_vapi_overri_lo) / enr_vapi_overri_span) * bins))
            enr_vapi_overri_hist[enr_vapi_overri_bi] += 1
        enr_vapi_overri_tot = float(len(enr_vapi_overri_points))
        enr_vapi_overri_ent = -sum((c / enr_vapi_overri_tot) * math.log2(c / enr_vapi_overri_tot) for c in enr_vapi_overri_hist if c > 0)
        return {
            "entity": "OverrideToken",
            "bins": enr_vapi_overri_hist,
            "entropy": round(enr_vapi_overri_ent, 4),
        }

    def filter_override_token_above_vapi(self, min_waitlist_rank: float = 42.5) -> List[EnrollmentValidationPipelineOverrideTokenRecord]:
        """Return OverrideToken records in validation_pipeline where waitlist_rank_vapi >= threshold."""
        return [r for r in self._enr_vapi_overri_registry.values() if r.waitlist_rank_vapi >= min_waitlist_rank]

    def export_override_token_snapshot_vapi(self) -> str:
        """Serialize OverrideToken validation_pipeline registry state as JSON snapshot."""
        enr_vapi_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_vapi_stage,
                "waitlist_rank": r.waitlist_rank_vapi,
                "score": r.compute_override_token_score_vapi(),
            }
            for r in self._enr_vapi_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "validation_pipeline", "entity": "OverrideToken", "rows": enr_vapi_overri_rows}, indent=2)
