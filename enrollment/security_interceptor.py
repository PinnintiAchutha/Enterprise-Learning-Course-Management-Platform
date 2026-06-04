"""Enterprise LMS Enrollment: Security Boundary Interceptor.

Domain Code: ENR | Module: enrollment.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
ENR_SECURITY_INTERCEPTOR_SEED = 289
ENR_SECURITY_INTERCEPTOR_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_SECURITY_INTERCEPTOR_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentSecurityInterceptorDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.64
    waitlist_rank: float = 1.95
    drop_rate: float = 29.0
    seat_velocity: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_security_interceptor_289"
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

class EnrollmentSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Enrollment (ENR)."""

    def __init__(self, capacity: float = 29.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._enrollment_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_seat_allocation_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for SeatAllocation actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._enrollment_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._enrollment_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._enrollment_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_waitlist_queue_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from WaitlistQueue input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class EnrollmentSecurityInterceptorSeatAllocationRecord:
    """Security Boundary Interceptor record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_sein_stage: str = "WAITLISTED"
    capacity_pct_sein: float = 17.1
    enr_sein_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "seat_allocation"])
    enr_sein_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_sein(self, weight: float = 1.34) -> float:
        """Evaluate sein weighted capacity_pct score for SeatAllocation."""
        enr_sein_seat_a_raw = (self.capacity_pct_sein * weight) + 2.1
        enr_sein_seat_a_clamped = max(15.0, min(189.0, enr_sein_seat_a_raw))
        return round(enr_sein_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation security_interceptor invariants and capacity_pct bounds [15.0, 189.0]."""
        enr_sein_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_sein_seat_a_issues.append("ENR-sein-01: missing seat_allocation_id")
        if self.capacity_pct_sein < 15.0 or self.capacity_pct_sein > 189.0:
            enr_sein_seat_a_issues.append(f"ENR-sein-01: capacity_pct={self.capacity_pct_sein} outside [15.0, 189.0]")
        if self.enrollment_sein_stage not in ENR_SECURITY_INTERCEPTOR_STATES:
            enr_sein_seat_a_issues.append(f"ENR-sein-01: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_seat_a_issues) == 0, enr_sein_seat_a_issues


class EnrollmentSecurityInterceptorSeatAllocationProcessor:
    """Security Boundary Interceptor processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 189
    ENR_SEAT_ALLOCATION_FACTOR = 1.34

    def __init__(self):
        self._enr_sein_seat_a_registry: Dict[str, EnrollmentSecurityInterceptorSeatAllocationRecord] = {}
        self._enr_sein_seat_a_audit: List[str] = []

    def upsert_seat_allocation_sein(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentSecurityInterceptorSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in security_interceptor."""
        enr_sein_seat_a_rec = EnrollmentSecurityInterceptorSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_sein_stage=stage,
            capacity_pct_sein=float(value),
        )
        self._enr_sein_seat_a_registry[rec_id] = enr_sein_seat_a_rec
        self._enr_sein_seat_a_audit.append(f"ENR:sein:SeatAllocation:{rec_id}={value:.2f}")
        return enr_sein_seat_a_rec

    def entropy_seat_allocation_buckets(self, enr_sein_seat_a_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SeatAllocation."""
        if not enr_sein_seat_a_points:
            return {"entity": "SeatAllocation", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        enr_sein_seat_a_lo, enr_sein_seat_a_hi = min(enr_sein_seat_a_points), max(enr_sein_seat_a_points)
        enr_sein_seat_a_span = (enr_sein_seat_a_hi - enr_sein_seat_a_lo) or 1.0
        enr_sein_seat_a_hist = [0] * bins
        for enr_sein_seat_a_p in enr_sein_seat_a_points:
            enr_sein_seat_a_bi = min(bins - 1, int(((enr_sein_seat_a_p - enr_sein_seat_a_lo) / enr_sein_seat_a_span) * bins))
            enr_sein_seat_a_hist[enr_sein_seat_a_bi] += 1
        enr_sein_seat_a_tot = float(len(enr_sein_seat_a_points))
        enr_sein_seat_a_ent = -sum((c / enr_sein_seat_a_tot) * math.log2(c / enr_sein_seat_a_tot) for c in enr_sein_seat_a_hist if c > 0)
        return {
            "entity": "SeatAllocation",
            "bins": enr_sein_seat_a_hist,
            "entropy": round(enr_sein_seat_a_ent, 4),
        }

    def filter_seat_allocation_above_sein(self, min_capacity_pct: float = 15.0) -> List[EnrollmentSecurityInterceptorSeatAllocationRecord]:
        """Return SeatAllocation records in security_interceptor where capacity_pct_sein >= threshold."""
        return [r for r in self._enr_sein_seat_a_registry.values() if r.capacity_pct_sein >= min_capacity_pct]

    def export_seat_allocation_snapshot_sein(self) -> str:
        """Serialize SeatAllocation security_interceptor registry state as JSON snapshot."""
        enr_sein_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_sein_stage,
                "capacity_pct": r.capacity_pct_sein,
                "score": r.compute_seat_allocation_score_sein(),
            }
            for r in self._enr_sein_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "security_interceptor", "entity": "SeatAllocation", "rows": enr_sein_seat_a_rows}, indent=2)

@dataclass
class EnrollmentSecurityInterceptorWaitlistQueueRecord:
    """Security Boundary Interceptor record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_sein_stage: str = "ENROLLED"
    waitlist_rank_sein: float = 3.8
    enr_sein_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "waitlist_queue"])
    enr_sein_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_sein(self, weight: float = 1.51) -> float:
        """Evaluate sein weighted waitlist_rank score for WaitlistQueue."""
        enr_sein_waitli_raw = (self.waitlist_rank_sein * weight) + 2.8
        enr_sein_waitli_clamped = max(1.0, min(68.0, enr_sein_waitli_raw))
        return round(enr_sein_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue security_interceptor invariants and waitlist_rank bounds [1.0, 68.0]."""
        enr_sein_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_sein_waitli_issues.append("ENR-sein-02: missing waitlist_queue_id")
        if self.waitlist_rank_sein < 1.0 or self.waitlist_rank_sein > 68.0:
            enr_sein_waitli_issues.append(f"ENR-sein-02: waitlist_rank={self.waitlist_rank_sein} outside [1.0, 68.0]")
        if self.enrollment_sein_stage not in ENR_SECURITY_INTERCEPTOR_STATES:
            enr_sein_waitli_issues.append(f"ENR-sein-02: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_waitli_issues) == 0, enr_sein_waitli_issues


class EnrollmentSecurityInterceptorWaitlistQueueProcessor:
    """Security Boundary Interceptor processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 68
    ENR_WAITLIST_QUEUE_FACTOR = 1.51

    def __init__(self):
        self._enr_sein_waitli_registry: Dict[str, EnrollmentSecurityInterceptorWaitlistQueueRecord] = {}
        self._enr_sein_waitli_audit: List[str] = []

    def upsert_waitlist_queue_sein(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentSecurityInterceptorWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in security_interceptor."""
        enr_sein_waitli_rec = EnrollmentSecurityInterceptorWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_sein_stage=stage,
            waitlist_rank_sein=float(value),
        )
        self._enr_sein_waitli_registry[rec_id] = enr_sein_waitli_rec
        self._enr_sein_waitli_audit.append(f"ENR:sein:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_sein_waitli_rec

    def evaluate_waitlist_queue_cohort(self, enr_sein_waitli_samples: List[float]) -> Dict[str, Any]:
        """Compute WaitlistQueue cohort dispersion and z-score outlier count."""
        if not enr_sein_waitli_samples:
            return {"entity": "WaitlistQueue", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        enr_sein_waitli_scaled = [round((v * self.ENR_WAITLIST_QUEUE_FACTOR) + 2.8, 4) for v in enr_sein_waitli_samples]
        enr_sein_waitli_n = len(enr_sein_waitli_scaled)
        enr_sein_waitli_mean = sum(enr_sein_waitli_scaled) / float(enr_sein_waitli_n)
        enr_sein_waitli_var = sum((x - enr_sein_waitli_mean) ** 2 for x in enr_sein_waitli_scaled) / float(enr_sein_waitli_n)
        enr_sein_waitli_std = math.sqrt(enr_sein_waitli_var) or 1e-6
        enr_sein_waitli_outliers = sum(1 for x in enr_sein_waitli_scaled if abs(x - enr_sein_waitli_mean) > 2.0 * enr_sein_waitli_std)
        return {
            "entity": "WaitlistQueue",
            "metric": "waitlist_rank",
            "count": enr_sein_waitli_n,
            "mean": round(enr_sein_waitli_mean, 4),
            "std_dev": round(enr_sein_waitli_std, 4),
            "outliers": enr_sein_waitli_outliers,
        }

    def filter_waitlist_queue_above_sein(self, min_waitlist_rank: float = 4.5) -> List[EnrollmentSecurityInterceptorWaitlistQueueRecord]:
        """Return WaitlistQueue records in security_interceptor where waitlist_rank_sein >= threshold."""
        return [r for r in self._enr_sein_waitli_registry.values() if r.waitlist_rank_sein >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_sein(self) -> str:
        """Serialize WaitlistQueue security_interceptor registry state as JSON snapshot."""
        enr_sein_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_sein_stage,
                "waitlist_rank": r.waitlist_rank_sein,
                "score": r.compute_waitlist_queue_score_sein(),
            }
            for r in self._enr_sein_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "security_interceptor", "entity": "WaitlistQueue", "rows": enr_sein_waitli_rows}, indent=2)

@dataclass
class EnrollmentSecurityInterceptorPrereqCheckRecord:
    """Security Boundary Interceptor record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_sein_stage: str = "DEFERRED"
    drop_rate_sein: float = 15.5
    enr_sein_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "prereq_check"])
    enr_sein_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_sein(self, weight: float = 1.68) -> float:
        """Evaluate sein weighted drop_rate score for PrereqCheck."""
        enr_sein_prereq_raw = (self.drop_rate_sein * weight) + 3.5
        enr_sein_prereq_clamped = max(12.0, min(97.0, enr_sein_prereq_raw))
        return round(enr_sein_prereq_clamped, 4)

    def validate_prereq_check_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck security_interceptor invariants and drop_rate bounds [12.0, 97.0]."""
        enr_sein_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_sein_prereq_issues.append("ENR-sein-03: missing prereq_check_id")
        if self.drop_rate_sein < 12.0 or self.drop_rate_sein > 97.0:
            enr_sein_prereq_issues.append(f"ENR-sein-03: drop_rate={self.drop_rate_sein} outside [12.0, 97.0]")
        if self.enrollment_sein_stage not in ENR_SECURITY_INTERCEPTOR_STATES:
            enr_sein_prereq_issues.append(f"ENR-sein-03: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_prereq_issues) == 0, enr_sein_prereq_issues


class EnrollmentSecurityInterceptorPrereqCheckProcessor:
    """Security Boundary Interceptor processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 97
    ENR_PREREQ_CHECK_FACTOR = 1.68

    def __init__(self):
        self._enr_sein_prereq_registry: Dict[str, EnrollmentSecurityInterceptorPrereqCheckRecord] = {}
        self._enr_sein_prereq_audit: List[str] = []

    def upsert_prereq_check_sein(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentSecurityInterceptorPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in security_interceptor."""
        enr_sein_prereq_rec = EnrollmentSecurityInterceptorPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_sein_stage=stage,
            drop_rate_sein=float(value),
        )
        self._enr_sein_prereq_registry[rec_id] = enr_sein_prereq_rec
        self._enr_sein_prereq_audit.append(f"ENR:sein:PrereqCheck:{rec_id}={value:.2f}")
        return enr_sein_prereq_rec

    def smooth_prereq_check_series(self, enr_sein_prereq_series: List[float], alpha: float = 0.66) -> Dict[str, Any]:
        """Apply exponential smoothing over PrereqCheck drop_rate time series."""
        if not enr_sein_prereq_series:
            return {"entity": "PrereqCheck", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        enr_sein_prereq_ema = enr_sein_prereq_series[0] * self.ENR_PREREQ_CHECK_FACTOR
        enr_sein_prereq_prev = enr_sein_prereq_ema
        for enr_sein_prereq_pt in enr_sein_prereq_series[1:]:
            enr_sein_prereq_prev = enr_sein_prereq_ema
            enr_sein_prereq_adj = (enr_sein_prereq_pt * self.ENR_PREREQ_CHECK_FACTOR) + 3.5
            enr_sein_prereq_ema = (alpha * enr_sein_prereq_adj) + ((1.0 - alpha) * enr_sein_prereq_ema)
        return {
            "entity": "PrereqCheck",
            "metric": "drop_rate",
            "ema": round(enr_sein_prereq_ema, 4),
            "slope": round(enr_sein_prereq_ema - enr_sein_prereq_prev, 4),
        }

    def filter_prereq_check_above_sein(self, min_drop_rate: float = 19.0) -> List[EnrollmentSecurityInterceptorPrereqCheckRecord]:
        """Return PrereqCheck records in security_interceptor where drop_rate_sein >= threshold."""
        return [r for r in self._enr_sein_prereq_registry.values() if r.drop_rate_sein >= min_drop_rate]

    def export_prereq_check_snapshot_sein(self) -> str:
        """Serialize PrereqCheck security_interceptor registry state as JSON snapshot."""
        enr_sein_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_sein_stage,
                "drop_rate": r.drop_rate_sein,
                "score": r.compute_prereq_check_score_sein(),
            }
            for r in self._enr_sein_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "security_interceptor", "entity": "PrereqCheck", "rows": enr_sein_prereq_rows}, indent=2)

@dataclass
class EnrollmentSecurityInterceptorDropDeadlineRecord:
    """Security Boundary Interceptor record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_sein_stage: str = "WITHDRAWN"
    seat_velocity_sein: float = 27.2
    enr_sein_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "drop_deadline"])
    enr_sein_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_sein(self, weight: float = 1.0) -> float:
        """Evaluate sein weighted seat_velocity score for DropDeadline."""
        enr_sein_drop_d_raw = (self.seat_velocity_sein * weight) + 4.2
        enr_sein_drop_d_clamped = max(23.0, min(126.0, enr_sein_drop_d_raw))
        return round(enr_sein_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline security_interceptor invariants and seat_velocity bounds [23.0, 126.0]."""
        enr_sein_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_sein_drop_d_issues.append("ENR-sein-04: missing drop_deadline_id")
        if self.seat_velocity_sein < 23.0 or self.seat_velocity_sein > 126.0:
            enr_sein_drop_d_issues.append(f"ENR-sein-04: seat_velocity={self.seat_velocity_sein} outside [23.0, 126.0]")
        if self.enrollment_sein_stage not in ENR_SECURITY_INTERCEPTOR_STATES:
            enr_sein_drop_d_issues.append(f"ENR-sein-04: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_drop_d_issues) == 0, enr_sein_drop_d_issues


class EnrollmentSecurityInterceptorDropDeadlineProcessor:
    """Security Boundary Interceptor processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 126
    ENR_DROP_DEADLINE_FACTOR = 1.0

    def __init__(self):
        self._enr_sein_drop_d_registry: Dict[str, EnrollmentSecurityInterceptorDropDeadlineRecord] = {}
        self._enr_sein_drop_d_audit: List[str] = []

    def upsert_drop_deadline_sein(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentSecurityInterceptorDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in security_interceptor."""
        enr_sein_drop_d_rec = EnrollmentSecurityInterceptorDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_sein_stage=stage,
            seat_velocity_sein=float(value),
        )
        self._enr_sein_drop_d_registry[rec_id] = enr_sein_drop_d_rec
        self._enr_sein_drop_d_audit.append(f"ENR:sein:DropDeadline:{rec_id}={value:.2f}")
        return enr_sein_drop_d_rec

    def quantiles_drop_deadline_band(self, enr_sein_drop_d_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DropDeadline seat_velocity."""
        if not enr_sein_drop_d_values:
            return {"entity": "DropDeadline", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_sein_drop_d_sorted = sorted(round(v * self.ENR_DROP_DEADLINE_FACTOR + 4.2, 4) for v in enr_sein_drop_d_values)
        enr_sein_drop_d_k = len(enr_sein_drop_d_sorted) - 1
        enr_sein_drop_d_p25 = enr_sein_drop_d_sorted[int(0.25 * enr_sein_drop_d_k)]
        enr_sein_drop_d_p50 = enr_sein_drop_d_sorted[int(0.50 * enr_sein_drop_d_k)]
        enr_sein_drop_d_p90 = enr_sein_drop_d_sorted[int(0.90 * enr_sein_drop_d_k)]
        return {
            "entity": "DropDeadline",
            "metric": "seat_velocity",
            "p25": enr_sein_drop_d_p25,
            "p50": enr_sein_drop_d_p50,
            "p90": enr_sein_drop_d_p90,
        }

    def filter_drop_deadline_above_sein(self, min_seat_velocity: float = 33.5) -> List[EnrollmentSecurityInterceptorDropDeadlineRecord]:
        """Return DropDeadline records in security_interceptor where seat_velocity_sein >= threshold."""
        return [r for r in self._enr_sein_drop_d_registry.values() if r.seat_velocity_sein >= min_seat_velocity]

    def export_drop_deadline_snapshot_sein(self) -> str:
        """Serialize DropDeadline security_interceptor registry state as JSON snapshot."""
        enr_sein_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_sein_stage,
                "seat_velocity": r.seat_velocity_sein,
                "score": r.compute_drop_deadline_score_sein(),
            }
            for r in self._enr_sein_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "security_interceptor", "entity": "DropDeadline", "rows": enr_sein_drop_d_rows}, indent=2)

@dataclass
class EnrollmentSecurityInterceptorCohortRosterRecord:
    """Security Boundary Interceptor record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_sein_stage: str = "WAITLISTED"
    capacity_pct_sein: float = 9.2
    enr_sein_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "cohort_roster"])
    enr_sein_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_sein(self, weight: float = 1.17) -> float:
        """Evaluate sein weighted capacity_pct score for CohortRoster."""
        enr_sein_cohort_raw = (self.capacity_pct_sein * weight) + 0.2
        enr_sein_cohort_clamped = max(9.0, min(155.0, enr_sein_cohort_raw))
        return round(enr_sein_cohort_clamped, 4)

    def validate_cohort_roster_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster security_interceptor invariants and capacity_pct bounds [9.0, 155.0]."""
        enr_sein_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_sein_cohort_issues.append("ENR-sein-05: missing cohort_roster_id")
        if self.capacity_pct_sein < 9.0 or self.capacity_pct_sein > 155.0:
            enr_sein_cohort_issues.append(f"ENR-sein-05: capacity_pct={self.capacity_pct_sein} outside [9.0, 155.0]")
        if self.enrollment_sein_stage not in ENR_SECURITY_INTERCEPTOR_STATES:
            enr_sein_cohort_issues.append(f"ENR-sein-05: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_cohort_issues) == 0, enr_sein_cohort_issues


class EnrollmentSecurityInterceptorCohortRosterProcessor:
    """Security Boundary Interceptor processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 155
    ENR_COHORT_ROSTER_FACTOR = 1.17

    def __init__(self):
        self._enr_sein_cohort_registry: Dict[str, EnrollmentSecurityInterceptorCohortRosterRecord] = {}
        self._enr_sein_cohort_audit: List[str] = []

    def upsert_cohort_roster_sein(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentSecurityInterceptorCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in security_interceptor."""
        enr_sein_cohort_rec = EnrollmentSecurityInterceptorCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_sein_stage=stage,
            capacity_pct_sein=float(value),
        )
        self._enr_sein_cohort_registry[rec_id] = enr_sein_cohort_rec
        self._enr_sein_cohort_audit.append(f"ENR:sein:CohortRoster:{rec_id}={value:.2f}")
        return enr_sein_cohort_rec

    def audit_cohort_roster_drift(self, enr_sein_cohort_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CohortRoster threshold drift and integrity digest."""
        enr_sein_cohort_breaches = [x for x in enr_sein_cohort_obs if x < 9.0 or x > 155.0]
        enr_sein_cohort_digest_src = f"ENR:sein:CohortRoster:{len(enr_sein_cohort_obs)}:{len(enr_sein_cohort_breaches)}"
        enr_sein_cohort_digest = hashlib.sha256(enr_sein_cohort_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_sein_cohort_ratio = round(len(enr_sein_cohort_breaches) / float(len(enr_sein_cohort_obs)), 4) if enr_sein_cohort_obs else 0.0
        return {
            "entity": "CohortRoster",
            "total": len(enr_sein_cohort_obs),
            "breaches": len(enr_sein_cohort_breaches),
            "breach_ratio": enr_sein_cohort_ratio,
            "digest": enr_sein_cohort_digest,
        }

    def filter_cohort_roster_above_sein(self, min_capacity_pct: float = 23.0) -> List[EnrollmentSecurityInterceptorCohortRosterRecord]:
        """Return CohortRoster records in security_interceptor where capacity_pct_sein >= threshold."""
        return [r for r in self._enr_sein_cohort_registry.values() if r.capacity_pct_sein >= min_capacity_pct]

    def export_cohort_roster_snapshot_sein(self) -> str:
        """Serialize CohortRoster security_interceptor registry state as JSON snapshot."""
        enr_sein_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_sein_stage,
                "capacity_pct": r.capacity_pct_sein,
                "score": r.compute_cohort_roster_score_sein(),
            }
            for r in self._enr_sein_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "security_interceptor", "entity": "CohortRoster", "rows": enr_sein_cohort_rows}, indent=2)

@dataclass
class EnrollmentSecurityInterceptorOverrideTokenRecord:
    """Security Boundary Interceptor record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_sein_stage: str = "ENROLLED"
    waitlist_rank_sein: float = 20.9
    enr_sein_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "sein", "override_token"])
    enr_sein_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_sein(self, weight: float = 1.34) -> float:
        """Evaluate sein weighted waitlist_rank score for OverrideToken."""
        enr_sein_overri_raw = (self.waitlist_rank_sein * weight) + 0.9
        enr_sein_overri_clamped = max(20.0, min(184.0, enr_sein_overri_raw))
        return round(enr_sein_overri_clamped, 4)

    def validate_override_token_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken security_interceptor invariants and waitlist_rank bounds [20.0, 184.0]."""
        enr_sein_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_sein_overri_issues.append("ENR-sein-06: missing override_token_id")
        if self.waitlist_rank_sein < 20.0 or self.waitlist_rank_sein > 184.0:
            enr_sein_overri_issues.append(f"ENR-sein-06: waitlist_rank={self.waitlist_rank_sein} outside [20.0, 184.0]")
        if self.enrollment_sein_stage not in ENR_SECURITY_INTERCEPTOR_STATES:
            enr_sein_overri_issues.append(f"ENR-sein-06: invalid stage {self.enrollment_sein_stage}")
        return len(enr_sein_overri_issues) == 0, enr_sein_overri_issues


class EnrollmentSecurityInterceptorOverrideTokenProcessor:
    """Security Boundary Interceptor processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 184
    ENR_OVERRIDE_TOKEN_FACTOR = 1.34

    def __init__(self):
        self._enr_sein_overri_registry: Dict[str, EnrollmentSecurityInterceptorOverrideTokenRecord] = {}
        self._enr_sein_overri_audit: List[str] = []

    def upsert_override_token_sein(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentSecurityInterceptorOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in security_interceptor."""
        enr_sein_overri_rec = EnrollmentSecurityInterceptorOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_sein_stage=stage,
            waitlist_rank_sein=float(value),
        )
        self._enr_sein_overri_registry[rec_id] = enr_sein_overri_rec
        self._enr_sein_overri_audit.append(f"ENR:sein:OverrideToken:{rec_id}={value:.2f}")
        return enr_sein_overri_rec

    def entropy_override_token_buckets(self, enr_sein_overri_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for OverrideToken."""
        if not enr_sein_overri_points:
            return {"entity": "OverrideToken", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        enr_sein_overri_lo, enr_sein_overri_hi = min(enr_sein_overri_points), max(enr_sein_overri_points)
        enr_sein_overri_span = (enr_sein_overri_hi - enr_sein_overri_lo) or 1.0
        enr_sein_overri_hist = [0] * bins
        for enr_sein_overri_p in enr_sein_overri_points:
            enr_sein_overri_bi = min(bins - 1, int(((enr_sein_overri_p - enr_sein_overri_lo) / enr_sein_overri_span) * bins))
            enr_sein_overri_hist[enr_sein_overri_bi] += 1
        enr_sein_overri_tot = float(len(enr_sein_overri_points))
        enr_sein_overri_ent = -sum((c / enr_sein_overri_tot) * math.log2(c / enr_sein_overri_tot) for c in enr_sein_overri_hist if c > 0)
        return {
            "entity": "OverrideToken",
            "bins": enr_sein_overri_hist,
            "entropy": round(enr_sein_overri_ent, 4),
        }

    def filter_override_token_above_sein(self, min_waitlist_rank: float = 37.5) -> List[EnrollmentSecurityInterceptorOverrideTokenRecord]:
        """Return OverrideToken records in security_interceptor where waitlist_rank_sein >= threshold."""
        return [r for r in self._enr_sein_overri_registry.values() if r.waitlist_rank_sein >= min_waitlist_rank]

    def export_override_token_snapshot_sein(self) -> str:
        """Serialize OverrideToken security_interceptor registry state as JSON snapshot."""
        enr_sein_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_sein_stage,
                "waitlist_rank": r.waitlist_rank_sein,
                "score": r.compute_override_token_score_sein(),
            }
            for r in self._enr_sein_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "security_interceptor", "entity": "OverrideToken", "rows": enr_sein_overri_rows}, indent=2)
