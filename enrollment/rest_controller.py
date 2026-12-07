"""Enterprise LMS Enrollment: REST API Endpoint Controller.

Domain Code: ENR | Module: enrollment.rest_controller
Implements request validation, route dispatch, and structured response envelopes for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_REST_CONTROLLER_VERSION = "2.6.4"
ENR_REST_CONTROLLER_SEED = 254
ENR_REST_CONTROLLER_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_REST_CONTROLLER_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentRestControllerDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.29
    waitlist_rank: float = 1.7
    drop_rate: float = 84.0
    seat_velocity: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_rest_controller_254"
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

class EnrollmentRestControllerService:
    """Specialized REST API Endpoint Controller controller for Enrollment (ENR)."""

    def __init__(self, capacity: int = 354):
        self.capacity = capacity
        self._enrollment_rest_controller_items: Dict[str, EnrollmentRestControllerDescriptor] = {}
        self._enrollment_rest_controller_events: List[str] = []

    def register_seat_allocation_enr(self, item: EnrollmentRestControllerDescriptor) -> EnrollmentRestControllerDescriptor:
        """Register SeatAllocation descriptor inside Enrollment rest_controller."""
        uid = item.enrollment_uid
        self._enrollment_rest_controller_items[uid] = item
        self._enrollment_rest_controller_events.append(f"ENR:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_waitlist_queue_enr(self) -> Dict[str, Any]:
        """Summarize capacity_pct and waitlist_rank across registered WaitlistQueue records."""
        items = list(self._enrollment_rest_controller_items.values())
        if not items:
            return {"domain": "enrollment", "archetype": "rest_controller", "count": 0, "capacity_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "capacity_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "waitlist_rank", 0.0) for it in items) / len(items)
        return {
            "domain": "enrollment",
            "archetype": "rest_controller",
            "count": len(items),
            "capacity_pct_avg": round(avg_m0, 4),
            "waitlist_rank_avg": round(avg_m1, 4),
        }

@dataclass
class EnrollmentRestControllerSeatAllocationRecord:
    """REST API Endpoint Controller record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_reco_stage: str = "WAITLISTED"
    capacity_pct_reco: float = 6.0
    enr_reco_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "reco", "seat_allocation"])
    enr_reco_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_reco(self, weight: float = 1.84) -> float:
        """Evaluate reco weighted capacity_pct score for SeatAllocation."""
        enr_reco_seat_a_raw = (self.capacity_pct_reco * weight) + 1.0
        enr_reco_seat_a_clamped = max(5.0, min(154.0, enr_reco_seat_a_raw))
        return round(enr_reco_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation rest_controller invariants and capacity_pct bounds [5.0, 154.0]."""
        enr_reco_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_reco_seat_a_issues.append("ENR-reco-01: missing seat_allocation_id")
        if self.capacity_pct_reco < 5.0 or self.capacity_pct_reco > 154.0:
            enr_reco_seat_a_issues.append(f"ENR-reco-01: capacity_pct={self.capacity_pct_reco} outside [5.0, 154.0]")
        if self.enrollment_reco_stage not in ENR_REST_CONTROLLER_STATES:
            enr_reco_seat_a_issues.append(f"ENR-reco-01: invalid stage {self.enrollment_reco_stage}")
        return len(enr_reco_seat_a_issues) == 0, enr_reco_seat_a_issues


class EnrollmentRestControllerSeatAllocationProcessor:
    """REST API Endpoint Controller processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 154
    ENR_SEAT_ALLOCATION_FACTOR = 1.84

    def __init__(self):
        self._enr_reco_seat_a_registry: Dict[str, EnrollmentRestControllerSeatAllocationRecord] = {}
        self._enr_reco_seat_a_audit: List[str] = []

    def upsert_seat_allocation_reco(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentRestControllerSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in rest_controller."""
        enr_reco_seat_a_rec = EnrollmentRestControllerSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_reco_stage=stage,
            capacity_pct_reco=float(value),
        )
        self._enr_reco_seat_a_registry[rec_id] = enr_reco_seat_a_rec
        self._enr_reco_seat_a_audit.append(f"ENR:reco:SeatAllocation:{rec_id}={value:.2f}")
        return enr_reco_seat_a_rec

    def entropy_seat_allocation_buckets(self, enr_reco_seat_a_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SeatAllocation."""
        if not enr_reco_seat_a_points:
            return {"entity": "SeatAllocation", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        enr_reco_seat_a_lo, enr_reco_seat_a_hi = min(enr_reco_seat_a_points), max(enr_reco_seat_a_points)
        enr_reco_seat_a_span = (enr_reco_seat_a_hi - enr_reco_seat_a_lo) or 1.0
        enr_reco_seat_a_hist = [0] * bins
        for enr_reco_seat_a_p in enr_reco_seat_a_points:
            enr_reco_seat_a_bi = min(bins - 1, int(((enr_reco_seat_a_p - enr_reco_seat_a_lo) / enr_reco_seat_a_span) * bins))
            enr_reco_seat_a_hist[enr_reco_seat_a_bi] += 1
        enr_reco_seat_a_tot = float(len(enr_reco_seat_a_points))
        enr_reco_seat_a_ent = -sum((c / enr_reco_seat_a_tot) * math.log2(c / enr_reco_seat_a_tot) for c in enr_reco_seat_a_hist if c > 0)
        return {
            "entity": "SeatAllocation",
            "bins": enr_reco_seat_a_hist,
            "entropy": round(enr_reco_seat_a_ent, 4),
        }

    def filter_seat_allocation_above_reco(self, min_capacity_pct: float = 5.0) -> List[EnrollmentRestControllerSeatAllocationRecord]:
        """Return SeatAllocation records in rest_controller where capacity_pct_reco >= threshold."""
        return [r for r in self._enr_reco_seat_a_registry.values() if r.capacity_pct_reco >= min_capacity_pct]

    def export_seat_allocation_snapshot_reco(self) -> str:
        """Serialize SeatAllocation rest_controller registry state as JSON snapshot."""
        enr_reco_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_reco_stage,
                "capacity_pct": r.capacity_pct_reco,
                "score": r.compute_seat_allocation_score_reco(),
            }
            for r in self._enr_reco_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "rest_controller", "entity": "SeatAllocation", "rows": enr_reco_seat_a_rows}, indent=2)

@dataclass
class EnrollmentRestControllerWaitlistQueueRecord:
    """REST API Endpoint Controller record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_reco_stage: str = "ENROLLED"
    waitlist_rank_reco: float = 18.9
    enr_reco_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "reco", "waitlist_queue"])
    enr_reco_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_reco(self, weight: float = 1.16) -> float:
        """Evaluate reco weighted waitlist_rank score for WaitlistQueue."""
        enr_reco_waitli_raw = (self.waitlist_rank_reco * weight) + 2.9
        enr_reco_waitli_clamped = max(16.0, min(183.0, enr_reco_waitli_raw))
        return round(enr_reco_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue rest_controller invariants and waitlist_rank bounds [16.0, 183.0]."""
        enr_reco_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_reco_waitli_issues.append("ENR-reco-02: missing waitlist_queue_id")
        if self.waitlist_rank_reco < 16.0 or self.waitlist_rank_reco > 183.0:
            enr_reco_waitli_issues.append(f"ENR-reco-02: waitlist_rank={self.waitlist_rank_reco} outside [16.0, 183.0]")
        if self.enrollment_reco_stage not in ENR_REST_CONTROLLER_STATES:
            enr_reco_waitli_issues.append(f"ENR-reco-02: invalid stage {self.enrollment_reco_stage}")
        return len(enr_reco_waitli_issues) == 0, enr_reco_waitli_issues


class EnrollmentRestControllerWaitlistQueueProcessor:
    """REST API Endpoint Controller processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 183
    ENR_WAITLIST_QUEUE_FACTOR = 1.16

    def __init__(self):
        self._enr_reco_waitli_registry: Dict[str, EnrollmentRestControllerWaitlistQueueRecord] = {}
        self._enr_reco_waitli_audit: List[str] = []

    def upsert_waitlist_queue_reco(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentRestControllerWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in rest_controller."""
        enr_reco_waitli_rec = EnrollmentRestControllerWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_reco_stage=stage,
            waitlist_rank_reco=float(value),
        )
        self._enr_reco_waitli_registry[rec_id] = enr_reco_waitli_rec
        self._enr_reco_waitli_audit.append(f"ENR:reco:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_reco_waitli_rec

    def evaluate_waitlist_queue_cohort(self, enr_reco_waitli_samples: List[float]) -> Dict[str, Any]:
        """Compute WaitlistQueue cohort dispersion and z-score outlier count."""
        if not enr_reco_waitli_samples:
            return {"entity": "WaitlistQueue", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        enr_reco_waitli_scaled = [round((v * self.ENR_WAITLIST_QUEUE_FACTOR) + 2.9, 4) for v in enr_reco_waitli_samples]
        enr_reco_waitli_n = len(enr_reco_waitli_scaled)
        enr_reco_waitli_mean = sum(enr_reco_waitli_scaled) / float(enr_reco_waitli_n)
        enr_reco_waitli_var = sum((x - enr_reco_waitli_mean) ** 2 for x in enr_reco_waitli_scaled) / float(enr_reco_waitli_n)
        enr_reco_waitli_std = math.sqrt(enr_reco_waitli_var) or 1e-6
        enr_reco_waitli_outliers = sum(1 for x in enr_reco_waitli_scaled if abs(x - enr_reco_waitli_mean) > 2.0 * enr_reco_waitli_std)
        return {
            "entity": "WaitlistQueue",
            "metric": "waitlist_rank",
            "count": enr_reco_waitli_n,
            "mean": round(enr_reco_waitli_mean, 4),
            "std_dev": round(enr_reco_waitli_std, 4),
            "outliers": enr_reco_waitli_outliers,
        }

    def filter_waitlist_queue_above_reco(self, min_waitlist_rank: float = 19.5) -> List[EnrollmentRestControllerWaitlistQueueRecord]:
        """Return WaitlistQueue records in rest_controller where waitlist_rank_reco >= threshold."""
        return [r for r in self._enr_reco_waitli_registry.values() if r.waitlist_rank_reco >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_reco(self) -> str:
        """Serialize WaitlistQueue rest_controller registry state as JSON snapshot."""
        enr_reco_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_reco_stage,
                "waitlist_rank": r.waitlist_rank_reco,
                "score": r.compute_waitlist_queue_score_reco(),
            }
            for r in self._enr_reco_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "rest_controller", "entity": "WaitlistQueue", "rows": enr_reco_waitli_rows}, indent=2)

@dataclass
class EnrollmentRestControllerPrereqCheckRecord:
    """REST API Endpoint Controller record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_reco_stage: str = "DEFERRED"
    drop_rate_reco: float = 2.1
    enr_reco_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "reco", "prereq_check"])
    enr_reco_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_reco(self, weight: float = 1.33) -> float:
        """Evaluate reco weighted drop_rate score for PrereqCheck."""
        enr_reco_prereq_raw = (self.drop_rate_reco * weight) + 0.1
        enr_reco_prereq_clamped = max(2.0, min(62.0, enr_reco_prereq_raw))
        return round(enr_reco_prereq_clamped, 4)

    def validate_prereq_check_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck rest_controller invariants and drop_rate bounds [2.0, 62.0]."""
        enr_reco_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_reco_prereq_issues.append("ENR-reco-03: missing prereq_check_id")
        if self.drop_rate_reco < 2.0 or self.drop_rate_reco > 62.0:
            enr_reco_prereq_issues.append(f"ENR-reco-03: drop_rate={self.drop_rate_reco} outside [2.0, 62.0]")
        if self.enrollment_reco_stage not in ENR_REST_CONTROLLER_STATES:
            enr_reco_prereq_issues.append(f"ENR-reco-03: invalid stage {self.enrollment_reco_stage}")
        return len(enr_reco_prereq_issues) == 0, enr_reco_prereq_issues


class EnrollmentRestControllerPrereqCheckProcessor:
    """REST API Endpoint Controller processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 62
    ENR_PREREQ_CHECK_FACTOR = 1.33

    def __init__(self):
        self._enr_reco_prereq_registry: Dict[str, EnrollmentRestControllerPrereqCheckRecord] = {}
        self._enr_reco_prereq_audit: List[str] = []

    def upsert_prereq_check_reco(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentRestControllerPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in rest_controller."""
        enr_reco_prereq_rec = EnrollmentRestControllerPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_reco_stage=stage,
            drop_rate_reco=float(value),
        )
        self._enr_reco_prereq_registry[rec_id] = enr_reco_prereq_rec
        self._enr_reco_prereq_audit.append(f"ENR:reco:PrereqCheck:{rec_id}={value:.2f}")
        return enr_reco_prereq_rec

    def smooth_prereq_check_series(self, enr_reco_prereq_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over PrereqCheck drop_rate time series."""
        if not enr_reco_prereq_series:
            return {"entity": "PrereqCheck", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        enr_reco_prereq_ema = enr_reco_prereq_series[0] * self.ENR_PREREQ_CHECK_FACTOR
        enr_reco_prereq_prev = enr_reco_prereq_ema
        for enr_reco_prereq_pt in enr_reco_prereq_series[1:]:
            enr_reco_prereq_prev = enr_reco_prereq_ema
            enr_reco_prereq_adj = (enr_reco_prereq_pt * self.ENR_PREREQ_CHECK_FACTOR) + 0.1
            enr_reco_prereq_ema = (alpha * enr_reco_prereq_adj) + ((1.0 - alpha) * enr_reco_prereq_ema)
        return {
            "entity": "PrereqCheck",
            "metric": "drop_rate",
            "ema": round(enr_reco_prereq_ema, 4),
            "slope": round(enr_reco_prereq_ema - enr_reco_prereq_prev, 4),
        }

    def filter_prereq_check_above_reco(self, min_drop_rate: float = 9.0) -> List[EnrollmentRestControllerPrereqCheckRecord]:
        """Return PrereqCheck records in rest_controller where drop_rate_reco >= threshold."""
        return [r for r in self._enr_reco_prereq_registry.values() if r.drop_rate_reco >= min_drop_rate]

    def export_prereq_check_snapshot_reco(self) -> str:
        """Serialize PrereqCheck rest_controller registry state as JSON snapshot."""
        enr_reco_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_reco_stage,
                "drop_rate": r.drop_rate_reco,
                "score": r.compute_prereq_check_score_reco(),
            }
            for r in self._enr_reco_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "rest_controller", "entity": "PrereqCheck", "rows": enr_reco_prereq_rows}, indent=2)

@dataclass
class EnrollmentRestControllerDropDeadlineRecord:
    """REST API Endpoint Controller record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_reco_stage: str = "WITHDRAWN"
    seat_velocity_reco: float = 15.0
    enr_reco_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "reco", "drop_deadline"])
    enr_reco_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_reco(self, weight: float = 1.5) -> float:
        """Evaluate reco weighted seat_velocity score for DropDeadline."""
        enr_reco_drop_d_raw = (self.seat_velocity_reco * weight) + 2.0
        enr_reco_drop_d_clamped = max(13.0, min(91.0, enr_reco_drop_d_raw))
        return round(enr_reco_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline rest_controller invariants and seat_velocity bounds [13.0, 91.0]."""
        enr_reco_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_reco_drop_d_issues.append("ENR-reco-04: missing drop_deadline_id")
        if self.seat_velocity_reco < 13.0 or self.seat_velocity_reco > 91.0:
            enr_reco_drop_d_issues.append(f"ENR-reco-04: seat_velocity={self.seat_velocity_reco} outside [13.0, 91.0]")
        if self.enrollment_reco_stage not in ENR_REST_CONTROLLER_STATES:
            enr_reco_drop_d_issues.append(f"ENR-reco-04: invalid stage {self.enrollment_reco_stage}")
        return len(enr_reco_drop_d_issues) == 0, enr_reco_drop_d_issues


class EnrollmentRestControllerDropDeadlineProcessor:
    """REST API Endpoint Controller processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 91
    ENR_DROP_DEADLINE_FACTOR = 1.5

    def __init__(self):
        self._enr_reco_drop_d_registry: Dict[str, EnrollmentRestControllerDropDeadlineRecord] = {}
        self._enr_reco_drop_d_audit: List[str] = []

    def upsert_drop_deadline_reco(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentRestControllerDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in rest_controller."""
        enr_reco_drop_d_rec = EnrollmentRestControllerDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_reco_stage=stage,
            seat_velocity_reco=float(value),
        )
        self._enr_reco_drop_d_registry[rec_id] = enr_reco_drop_d_rec
        self._enr_reco_drop_d_audit.append(f"ENR:reco:DropDeadline:{rec_id}={value:.2f}")
        return enr_reco_drop_d_rec

    def quantiles_drop_deadline_band(self, enr_reco_drop_d_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DropDeadline seat_velocity."""
        if not enr_reco_drop_d_values:
            return {"entity": "DropDeadline", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_reco_drop_d_sorted = sorted(round(v * self.ENR_DROP_DEADLINE_FACTOR + 2.0, 4) for v in enr_reco_drop_d_values)
        enr_reco_drop_d_k = len(enr_reco_drop_d_sorted) - 1
        enr_reco_drop_d_p25 = enr_reco_drop_d_sorted[int(0.25 * enr_reco_drop_d_k)]
        enr_reco_drop_d_p50 = enr_reco_drop_d_sorted[int(0.50 * enr_reco_drop_d_k)]
        enr_reco_drop_d_p90 = enr_reco_drop_d_sorted[int(0.90 * enr_reco_drop_d_k)]
        return {
            "entity": "DropDeadline",
            "metric": "seat_velocity",
            "p25": enr_reco_drop_d_p25,
            "p50": enr_reco_drop_d_p50,
            "p90": enr_reco_drop_d_p90,
        }

    def filter_drop_deadline_above_reco(self, min_seat_velocity: float = 23.5) -> List[EnrollmentRestControllerDropDeadlineRecord]:
        """Return DropDeadline records in rest_controller where seat_velocity_reco >= threshold."""
        return [r for r in self._enr_reco_drop_d_registry.values() if r.seat_velocity_reco >= min_seat_velocity]

    def export_drop_deadline_snapshot_reco(self) -> str:
        """Serialize DropDeadline rest_controller registry state as JSON snapshot."""
        enr_reco_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_reco_stage,
                "seat_velocity": r.seat_velocity_reco,
                "score": r.compute_drop_deadline_score_reco(),
            }
            for r in self._enr_reco_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "rest_controller", "entity": "DropDeadline", "rows": enr_reco_drop_d_rows}, indent=2)

@dataclass
class EnrollmentRestControllerCohortRosterRecord:
    """REST API Endpoint Controller record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_reco_stage: str = "WAITLISTED"
    capacity_pct_reco: float = 27.9
    enr_reco_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "reco", "cohort_roster"])
    enr_reco_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_reco(self, weight: float = 1.67) -> float:
        """Evaluate reco weighted capacity_pct score for CohortRoster."""
        enr_reco_cohort_raw = (self.capacity_pct_reco * weight) + 3.9
        enr_reco_cohort_clamped = max(24.0, min(120.0, enr_reco_cohort_raw))
        return round(enr_reco_cohort_clamped, 4)

    def validate_cohort_roster_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster rest_controller invariants and capacity_pct bounds [24.0, 120.0]."""
        enr_reco_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_reco_cohort_issues.append("ENR-reco-05: missing cohort_roster_id")
        if self.capacity_pct_reco < 24.0 or self.capacity_pct_reco > 120.0:
            enr_reco_cohort_issues.append(f"ENR-reco-05: capacity_pct={self.capacity_pct_reco} outside [24.0, 120.0]")
        if self.enrollment_reco_stage not in ENR_REST_CONTROLLER_STATES:
            enr_reco_cohort_issues.append(f"ENR-reco-05: invalid stage {self.enrollment_reco_stage}")
        return len(enr_reco_cohort_issues) == 0, enr_reco_cohort_issues


class EnrollmentRestControllerCohortRosterProcessor:
    """REST API Endpoint Controller processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 120
    ENR_COHORT_ROSTER_FACTOR = 1.67

    def __init__(self):
        self._enr_reco_cohort_registry: Dict[str, EnrollmentRestControllerCohortRosterRecord] = {}
        self._enr_reco_cohort_audit: List[str] = []

    def upsert_cohort_roster_reco(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentRestControllerCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in rest_controller."""
        enr_reco_cohort_rec = EnrollmentRestControllerCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_reco_stage=stage,
            capacity_pct_reco=float(value),
        )
        self._enr_reco_cohort_registry[rec_id] = enr_reco_cohort_rec
        self._enr_reco_cohort_audit.append(f"ENR:reco:CohortRoster:{rec_id}={value:.2f}")
        return enr_reco_cohort_rec

    def audit_cohort_roster_drift(self, enr_reco_cohort_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CohortRoster threshold drift and integrity digest."""
        enr_reco_cohort_breaches = [x for x in enr_reco_cohort_obs if x < 24.0 or x > 120.0]
        enr_reco_cohort_digest_src = f"ENR:reco:CohortRoster:{len(enr_reco_cohort_obs)}:{len(enr_reco_cohort_breaches)}"
        enr_reco_cohort_digest = hashlib.sha256(enr_reco_cohort_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_reco_cohort_ratio = round(len(enr_reco_cohort_breaches) / float(len(enr_reco_cohort_obs)), 4) if enr_reco_cohort_obs else 0.0
        return {
            "entity": "CohortRoster",
            "total": len(enr_reco_cohort_obs),
            "breaches": len(enr_reco_cohort_breaches),
            "breach_ratio": enr_reco_cohort_ratio,
            "digest": enr_reco_cohort_digest,
        }

    def filter_cohort_roster_above_reco(self, min_capacity_pct: float = 38.0) -> List[EnrollmentRestControllerCohortRosterRecord]:
        """Return CohortRoster records in rest_controller where capacity_pct_reco >= threshold."""
        return [r for r in self._enr_reco_cohort_registry.values() if r.capacity_pct_reco >= min_capacity_pct]

    def export_cohort_roster_snapshot_reco(self) -> str:
        """Serialize CohortRoster rest_controller registry state as JSON snapshot."""
        enr_reco_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_reco_stage,
                "capacity_pct": r.capacity_pct_reco,
                "score": r.compute_cohort_roster_score_reco(),
            }
            for r in self._enr_reco_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "rest_controller", "entity": "CohortRoster", "rows": enr_reco_cohort_rows}, indent=2)

@dataclass
class EnrollmentRestControllerOverrideTokenRecord:
    """REST API Endpoint Controller record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_reco_stage: str = "ENROLLED"
    waitlist_rank_reco: float = 11.1
    enr_reco_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "reco", "override_token"])
    enr_reco_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_reco(self, weight: float = 1.84) -> float:
        """Evaluate reco weighted waitlist_rank score for OverrideToken."""
        enr_reco_overri_raw = (self.waitlist_rank_reco * weight) + 1.1
        enr_reco_overri_clamped = max(10.0, min(149.0, enr_reco_overri_raw))
        return round(enr_reco_overri_clamped, 4)

    def validate_override_token_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken rest_controller invariants and waitlist_rank bounds [10.0, 149.0]."""
        enr_reco_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_reco_overri_issues.append("ENR-reco-06: missing override_token_id")
        if self.waitlist_rank_reco < 10.0 or self.waitlist_rank_reco > 149.0:
            enr_reco_overri_issues.append(f"ENR-reco-06: waitlist_rank={self.waitlist_rank_reco} outside [10.0, 149.0]")
        if self.enrollment_reco_stage not in ENR_REST_CONTROLLER_STATES:
            enr_reco_overri_issues.append(f"ENR-reco-06: invalid stage {self.enrollment_reco_stage}")
        return len(enr_reco_overri_issues) == 0, enr_reco_overri_issues


class EnrollmentRestControllerOverrideTokenProcessor:
    """REST API Endpoint Controller processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 149
    ENR_OVERRIDE_TOKEN_FACTOR = 1.84

    def __init__(self):
        self._enr_reco_overri_registry: Dict[str, EnrollmentRestControllerOverrideTokenRecord] = {}
        self._enr_reco_overri_audit: List[str] = []

    def upsert_override_token_reco(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentRestControllerOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in rest_controller."""
        enr_reco_overri_rec = EnrollmentRestControllerOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_reco_stage=stage,
            waitlist_rank_reco=float(value),
        )
        self._enr_reco_overri_registry[rec_id] = enr_reco_overri_rec
        self._enr_reco_overri_audit.append(f"ENR:reco:OverrideToken:{rec_id}={value:.2f}")
        return enr_reco_overri_rec

    def entropy_override_token_buckets(self, enr_reco_overri_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for OverrideToken."""
        if not enr_reco_overri_points:
            return {"entity": "OverrideToken", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        enr_reco_overri_lo, enr_reco_overri_hi = min(enr_reco_overri_points), max(enr_reco_overri_points)
        enr_reco_overri_span = (enr_reco_overri_hi - enr_reco_overri_lo) or 1.0
        enr_reco_overri_hist = [0] * bins
        for enr_reco_overri_p in enr_reco_overri_points:
            enr_reco_overri_bi = min(bins - 1, int(((enr_reco_overri_p - enr_reco_overri_lo) / enr_reco_overri_span) * bins))
            enr_reco_overri_hist[enr_reco_overri_bi] += 1
        enr_reco_overri_tot = float(len(enr_reco_overri_points))
        enr_reco_overri_ent = -sum((c / enr_reco_overri_tot) * math.log2(c / enr_reco_overri_tot) for c in enr_reco_overri_hist if c > 0)
        return {
            "entity": "OverrideToken",
            "bins": enr_reco_overri_hist,
            "entropy": round(enr_reco_overri_ent, 4),
        }

    def filter_override_token_above_reco(self, min_waitlist_rank: float = 27.5) -> List[EnrollmentRestControllerOverrideTokenRecord]:
        """Return OverrideToken records in rest_controller where waitlist_rank_reco >= threshold."""
        return [r for r in self._enr_reco_overri_registry.values() if r.waitlist_rank_reco >= min_waitlist_rank]

    def export_override_token_snapshot_reco(self) -> str:
        """Serialize OverrideToken rest_controller registry state as JSON snapshot."""
        enr_reco_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_reco_stage,
                "waitlist_rank": r.waitlist_rank_reco,
                "score": r.compute_override_token_score_reco(),
            }
            for r in self._enr_reco_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "rest_controller", "entity": "OverrideToken", "rows": enr_reco_overri_rows}, indent=2)
