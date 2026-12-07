"""Enterprise LMS Enrollment: Alert & Notification Dispatcher.

Domain Code: ENR | Module: enrollment.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
ENR_NOTIFICATION_DISPATCHER_SEED = 310
ENR_NOTIFICATION_DISPATCHER_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_NOTIFICATION_DISPATCHER_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentNotificationDispatcherDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.35
    waitlist_rank: float = 1.5
    drop_rate: float = 50.0
    seat_velocity: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_notification_dispatcher_310"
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

class EnrollmentNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Enrollment (ENR)."""

    def __init__(self, capacity: int = 410):
        self.capacity = capacity
        self._enrollment_notification_dispatcher_items: Dict[str, EnrollmentNotificationDispatcherDescriptor] = {}
        self._enrollment_notification_dispatcher_events: List[str] = []

    def register_seat_allocation_enr(self, item: EnrollmentNotificationDispatcherDescriptor) -> EnrollmentNotificationDispatcherDescriptor:
        """Register SeatAllocation descriptor inside Enrollment notification_dispatcher."""
        uid = item.enrollment_uid
        self._enrollment_notification_dispatcher_items[uid] = item
        self._enrollment_notification_dispatcher_events.append(f"ENR:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_waitlist_queue_enr(self) -> Dict[str, Any]:
        """Summarize capacity_pct and waitlist_rank across registered WaitlistQueue records."""
        items = list(self._enrollment_notification_dispatcher_items.values())
        if not items:
            return {"domain": "enrollment", "archetype": "notification_dispatcher", "count": 0, "capacity_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "capacity_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "waitlist_rank", 0.0) for it in items) / len(items)
        return {
            "domain": "enrollment",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "capacity_pct_avg": round(avg_m0, 4),
            "waitlist_rank_avg": round(avg_m1, 4),
        }

@dataclass
class EnrollmentNotificationDispatcherSeatAllocationRecord:
    """Alert & Notification Dispatcher record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_nodi_stage: str = "WAITLISTED"
    capacity_pct_nodi: float = 14.7
    enr_nodi_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "nodi", "seat_allocation"])
    enr_nodi_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_nodi(self, weight: float = 1.55) -> float:
        """Evaluate nodi weighted capacity_pct score for SeatAllocation."""
        enr_nodi_seat_a_raw = (self.capacity_pct_nodi * weight) + 3.7
        enr_nodi_seat_a_clamped = max(11.0, min(60.0, enr_nodi_seat_a_raw))
        return round(enr_nodi_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation notification_dispatcher invariants and capacity_pct bounds [11.0, 60.0]."""
        enr_nodi_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_nodi_seat_a_issues.append("ENR-nodi-01: missing seat_allocation_id")
        if self.capacity_pct_nodi < 11.0 or self.capacity_pct_nodi > 60.0:
            enr_nodi_seat_a_issues.append(f"ENR-nodi-01: capacity_pct={self.capacity_pct_nodi} outside [11.0, 60.0]")
        if self.enrollment_nodi_stage not in ENR_NOTIFICATION_DISPATCHER_STATES:
            enr_nodi_seat_a_issues.append(f"ENR-nodi-01: invalid stage {self.enrollment_nodi_stage}")
        return len(enr_nodi_seat_a_issues) == 0, enr_nodi_seat_a_issues


class EnrollmentNotificationDispatcherSeatAllocationProcessor:
    """Alert & Notification Dispatcher processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 60
    ENR_SEAT_ALLOCATION_FACTOR = 1.55

    def __init__(self):
        self._enr_nodi_seat_a_registry: Dict[str, EnrollmentNotificationDispatcherSeatAllocationRecord] = {}
        self._enr_nodi_seat_a_audit: List[str] = []

    def upsert_seat_allocation_nodi(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentNotificationDispatcherSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in notification_dispatcher."""
        enr_nodi_seat_a_rec = EnrollmentNotificationDispatcherSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_nodi_stage=stage,
            capacity_pct_nodi=float(value),
        )
        self._enr_nodi_seat_a_registry[rec_id] = enr_nodi_seat_a_rec
        self._enr_nodi_seat_a_audit.append(f"ENR:nodi:SeatAllocation:{rec_id}={value:.2f}")
        return enr_nodi_seat_a_rec

    def quantiles_seat_allocation_band(self, enr_nodi_seat_a_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SeatAllocation capacity_pct."""
        if not enr_nodi_seat_a_values:
            return {"entity": "SeatAllocation", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_nodi_seat_a_sorted = sorted(round(v * self.ENR_SEAT_ALLOCATION_FACTOR + 3.7, 4) for v in enr_nodi_seat_a_values)
        enr_nodi_seat_a_k = len(enr_nodi_seat_a_sorted) - 1
        enr_nodi_seat_a_p25 = enr_nodi_seat_a_sorted[int(0.25 * enr_nodi_seat_a_k)]
        enr_nodi_seat_a_p50 = enr_nodi_seat_a_sorted[int(0.50 * enr_nodi_seat_a_k)]
        enr_nodi_seat_a_p90 = enr_nodi_seat_a_sorted[int(0.90 * enr_nodi_seat_a_k)]
        return {
            "entity": "SeatAllocation",
            "metric": "capacity_pct",
            "p25": enr_nodi_seat_a_p25,
            "p50": enr_nodi_seat_a_p50,
            "p90": enr_nodi_seat_a_p90,
        }

    def filter_seat_allocation_above_nodi(self, min_capacity_pct: float = 11.0) -> List[EnrollmentNotificationDispatcherSeatAllocationRecord]:
        """Return SeatAllocation records in notification_dispatcher where capacity_pct_nodi >= threshold."""
        return [r for r in self._enr_nodi_seat_a_registry.values() if r.capacity_pct_nodi >= min_capacity_pct]

    def export_seat_allocation_snapshot_nodi(self) -> str:
        """Serialize SeatAllocation notification_dispatcher registry state as JSON snapshot."""
        enr_nodi_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_nodi_stage,
                "capacity_pct": r.capacity_pct_nodi,
                "score": r.compute_seat_allocation_score_nodi(),
            }
            for r in self._enr_nodi_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "notification_dispatcher", "entity": "SeatAllocation", "rows": enr_nodi_seat_a_rows}, indent=2)

@dataclass
class EnrollmentNotificationDispatcherWaitlistQueueRecord:
    """Alert & Notification Dispatcher record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_nodi_stage: str = "ENROLLED"
    waitlist_rank_nodi: float = 23.8
    enr_nodi_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "nodi", "waitlist_queue"])
    enr_nodi_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_nodi(self, weight: float = 1.72) -> float:
        """Evaluate nodi weighted waitlist_rank score for WaitlistQueue."""
        enr_nodi_waitli_raw = (self.waitlist_rank_nodi * weight) + 1.8
        enr_nodi_waitli_clamped = max(22.0, min(89.0, enr_nodi_waitli_raw))
        return round(enr_nodi_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue notification_dispatcher invariants and waitlist_rank bounds [22.0, 89.0]."""
        enr_nodi_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_nodi_waitli_issues.append("ENR-nodi-02: missing waitlist_queue_id")
        if self.waitlist_rank_nodi < 22.0 or self.waitlist_rank_nodi > 89.0:
            enr_nodi_waitli_issues.append(f"ENR-nodi-02: waitlist_rank={self.waitlist_rank_nodi} outside [22.0, 89.0]")
        if self.enrollment_nodi_stage not in ENR_NOTIFICATION_DISPATCHER_STATES:
            enr_nodi_waitli_issues.append(f"ENR-nodi-02: invalid stage {self.enrollment_nodi_stage}")
        return len(enr_nodi_waitli_issues) == 0, enr_nodi_waitli_issues


class EnrollmentNotificationDispatcherWaitlistQueueProcessor:
    """Alert & Notification Dispatcher processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 89
    ENR_WAITLIST_QUEUE_FACTOR = 1.72

    def __init__(self):
        self._enr_nodi_waitli_registry: Dict[str, EnrollmentNotificationDispatcherWaitlistQueueRecord] = {}
        self._enr_nodi_waitli_audit: List[str] = []

    def upsert_waitlist_queue_nodi(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentNotificationDispatcherWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in notification_dispatcher."""
        enr_nodi_waitli_rec = EnrollmentNotificationDispatcherWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_nodi_stage=stage,
            waitlist_rank_nodi=float(value),
        )
        self._enr_nodi_waitli_registry[rec_id] = enr_nodi_waitli_rec
        self._enr_nodi_waitli_audit.append(f"ENR:nodi:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_nodi_waitli_rec

    def audit_waitlist_queue_drift(self, enr_nodi_waitli_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WaitlistQueue threshold drift and integrity digest."""
        enr_nodi_waitli_breaches = [x for x in enr_nodi_waitli_obs if x < 22.0 or x > 89.0]
        enr_nodi_waitli_digest_src = f"ENR:nodi:WaitlistQueue:{len(enr_nodi_waitli_obs)}:{len(enr_nodi_waitli_breaches)}"
        enr_nodi_waitli_digest = hashlib.sha256(enr_nodi_waitli_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_nodi_waitli_ratio = round(len(enr_nodi_waitli_breaches) / float(len(enr_nodi_waitli_obs)), 4) if enr_nodi_waitli_obs else 0.0
        return {
            "entity": "WaitlistQueue",
            "total": len(enr_nodi_waitli_obs),
            "breaches": len(enr_nodi_waitli_breaches),
            "breach_ratio": enr_nodi_waitli_ratio,
            "digest": enr_nodi_waitli_digest,
        }

    def filter_waitlist_queue_above_nodi(self, min_waitlist_rank: float = 25.5) -> List[EnrollmentNotificationDispatcherWaitlistQueueRecord]:
        """Return WaitlistQueue records in notification_dispatcher where waitlist_rank_nodi >= threshold."""
        return [r for r in self._enr_nodi_waitli_registry.values() if r.waitlist_rank_nodi >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_nodi(self) -> str:
        """Serialize WaitlistQueue notification_dispatcher registry state as JSON snapshot."""
        enr_nodi_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_nodi_stage,
                "waitlist_rank": r.waitlist_rank_nodi,
                "score": r.compute_waitlist_queue_score_nodi(),
            }
            for r in self._enr_nodi_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "notification_dispatcher", "entity": "WaitlistQueue", "rows": enr_nodi_waitli_rows}, indent=2)

@dataclass
class EnrollmentNotificationDispatcherPrereqCheckRecord:
    """Alert & Notification Dispatcher record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_nodi_stage: str = "DEFERRED"
    drop_rate_nodi: float = 12.6
    enr_nodi_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "nodi", "prereq_check"])
    enr_nodi_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_nodi(self, weight: float = 1.04) -> float:
        """Evaluate nodi weighted drop_rate score for PrereqCheck."""
        enr_nodi_prereq_raw = (self.drop_rate_nodi * weight) + 4.6
        enr_nodi_prereq_clamped = max(8.0, min(118.0, enr_nodi_prereq_raw))
        return round(enr_nodi_prereq_clamped, 4)

    def validate_prereq_check_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck notification_dispatcher invariants and drop_rate bounds [8.0, 118.0]."""
        enr_nodi_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_nodi_prereq_issues.append("ENR-nodi-03: missing prereq_check_id")
        if self.drop_rate_nodi < 8.0 or self.drop_rate_nodi > 118.0:
            enr_nodi_prereq_issues.append(f"ENR-nodi-03: drop_rate={self.drop_rate_nodi} outside [8.0, 118.0]")
        if self.enrollment_nodi_stage not in ENR_NOTIFICATION_DISPATCHER_STATES:
            enr_nodi_prereq_issues.append(f"ENR-nodi-03: invalid stage {self.enrollment_nodi_stage}")
        return len(enr_nodi_prereq_issues) == 0, enr_nodi_prereq_issues


class EnrollmentNotificationDispatcherPrereqCheckProcessor:
    """Alert & Notification Dispatcher processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 118
    ENR_PREREQ_CHECK_FACTOR = 1.04

    def __init__(self):
        self._enr_nodi_prereq_registry: Dict[str, EnrollmentNotificationDispatcherPrereqCheckRecord] = {}
        self._enr_nodi_prereq_audit: List[str] = []

    def upsert_prereq_check_nodi(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentNotificationDispatcherPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in notification_dispatcher."""
        enr_nodi_prereq_rec = EnrollmentNotificationDispatcherPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_nodi_stage=stage,
            drop_rate_nodi=float(value),
        )
        self._enr_nodi_prereq_registry[rec_id] = enr_nodi_prereq_rec
        self._enr_nodi_prereq_audit.append(f"ENR:nodi:PrereqCheck:{rec_id}={value:.2f}")
        return enr_nodi_prereq_rec

    def entropy_prereq_check_buckets(self, enr_nodi_prereq_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for PrereqCheck."""
        if not enr_nodi_prereq_points:
            return {"entity": "PrereqCheck", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        enr_nodi_prereq_lo, enr_nodi_prereq_hi = min(enr_nodi_prereq_points), max(enr_nodi_prereq_points)
        enr_nodi_prereq_span = (enr_nodi_prereq_hi - enr_nodi_prereq_lo) or 1.0
        enr_nodi_prereq_hist = [0] * bins
        for enr_nodi_prereq_p in enr_nodi_prereq_points:
            enr_nodi_prereq_bi = min(bins - 1, int(((enr_nodi_prereq_p - enr_nodi_prereq_lo) / enr_nodi_prereq_span) * bins))
            enr_nodi_prereq_hist[enr_nodi_prereq_bi] += 1
        enr_nodi_prereq_tot = float(len(enr_nodi_prereq_points))
        enr_nodi_prereq_ent = -sum((c / enr_nodi_prereq_tot) * math.log2(c / enr_nodi_prereq_tot) for c in enr_nodi_prereq_hist if c > 0)
        return {
            "entity": "PrereqCheck",
            "bins": enr_nodi_prereq_hist,
            "entropy": round(enr_nodi_prereq_ent, 4),
        }

    def filter_prereq_check_above_nodi(self, min_drop_rate: float = 15.0) -> List[EnrollmentNotificationDispatcherPrereqCheckRecord]:
        """Return PrereqCheck records in notification_dispatcher where drop_rate_nodi >= threshold."""
        return [r for r in self._enr_nodi_prereq_registry.values() if r.drop_rate_nodi >= min_drop_rate]

    def export_prereq_check_snapshot_nodi(self) -> str:
        """Serialize PrereqCheck notification_dispatcher registry state as JSON snapshot."""
        enr_nodi_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_nodi_stage,
                "drop_rate": r.drop_rate_nodi,
                "score": r.compute_prereq_check_score_nodi(),
            }
            for r in self._enr_nodi_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "notification_dispatcher", "entity": "PrereqCheck", "rows": enr_nodi_prereq_rows}, indent=2)

@dataclass
class EnrollmentNotificationDispatcherDropDeadlineRecord:
    """Alert & Notification Dispatcher record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_nodi_stage: str = "WITHDRAWN"
    seat_velocity_nodi: float = 21.7
    enr_nodi_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "nodi", "drop_deadline"])
    enr_nodi_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_nodi(self, weight: float = 1.21) -> float:
        """Evaluate nodi weighted seat_velocity score for DropDeadline."""
        enr_nodi_drop_d_raw = (self.seat_velocity_nodi * weight) + 2.7
        enr_nodi_drop_d_clamped = max(19.0, min(147.0, enr_nodi_drop_d_raw))
        return round(enr_nodi_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline notification_dispatcher invariants and seat_velocity bounds [19.0, 147.0]."""
        enr_nodi_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_nodi_drop_d_issues.append("ENR-nodi-04: missing drop_deadline_id")
        if self.seat_velocity_nodi < 19.0 or self.seat_velocity_nodi > 147.0:
            enr_nodi_drop_d_issues.append(f"ENR-nodi-04: seat_velocity={self.seat_velocity_nodi} outside [19.0, 147.0]")
        if self.enrollment_nodi_stage not in ENR_NOTIFICATION_DISPATCHER_STATES:
            enr_nodi_drop_d_issues.append(f"ENR-nodi-04: invalid stage {self.enrollment_nodi_stage}")
        return len(enr_nodi_drop_d_issues) == 0, enr_nodi_drop_d_issues


class EnrollmentNotificationDispatcherDropDeadlineProcessor:
    """Alert & Notification Dispatcher processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 147
    ENR_DROP_DEADLINE_FACTOR = 1.21

    def __init__(self):
        self._enr_nodi_drop_d_registry: Dict[str, EnrollmentNotificationDispatcherDropDeadlineRecord] = {}
        self._enr_nodi_drop_d_audit: List[str] = []

    def upsert_drop_deadline_nodi(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentNotificationDispatcherDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in notification_dispatcher."""
        enr_nodi_drop_d_rec = EnrollmentNotificationDispatcherDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_nodi_stage=stage,
            seat_velocity_nodi=float(value),
        )
        self._enr_nodi_drop_d_registry[rec_id] = enr_nodi_drop_d_rec
        self._enr_nodi_drop_d_audit.append(f"ENR:nodi:DropDeadline:{rec_id}={value:.2f}")
        return enr_nodi_drop_d_rec

    def evaluate_drop_deadline_cohort(self, enr_nodi_drop_d_samples: List[float]) -> Dict[str, Any]:
        """Compute DropDeadline cohort dispersion and z-score outlier count."""
        if not enr_nodi_drop_d_samples:
            return {"entity": "DropDeadline", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        enr_nodi_drop_d_scaled = [round((v * self.ENR_DROP_DEADLINE_FACTOR) + 2.7, 4) for v in enr_nodi_drop_d_samples]
        enr_nodi_drop_d_n = len(enr_nodi_drop_d_scaled)
        enr_nodi_drop_d_mean = sum(enr_nodi_drop_d_scaled) / float(enr_nodi_drop_d_n)
        enr_nodi_drop_d_var = sum((x - enr_nodi_drop_d_mean) ** 2 for x in enr_nodi_drop_d_scaled) / float(enr_nodi_drop_d_n)
        enr_nodi_drop_d_std = math.sqrt(enr_nodi_drop_d_var) or 1e-6
        enr_nodi_drop_d_outliers = sum(1 for x in enr_nodi_drop_d_scaled if abs(x - enr_nodi_drop_d_mean) > 2.0 * enr_nodi_drop_d_std)
        return {
            "entity": "DropDeadline",
            "metric": "seat_velocity",
            "count": enr_nodi_drop_d_n,
            "mean": round(enr_nodi_drop_d_mean, 4),
            "std_dev": round(enr_nodi_drop_d_std, 4),
            "outliers": enr_nodi_drop_d_outliers,
        }

    def filter_drop_deadline_above_nodi(self, min_seat_velocity: float = 29.5) -> List[EnrollmentNotificationDispatcherDropDeadlineRecord]:
        """Return DropDeadline records in notification_dispatcher where seat_velocity_nodi >= threshold."""
        return [r for r in self._enr_nodi_drop_d_registry.values() if r.seat_velocity_nodi >= min_seat_velocity]

    def export_drop_deadline_snapshot_nodi(self) -> str:
        """Serialize DropDeadline notification_dispatcher registry state as JSON snapshot."""
        enr_nodi_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_nodi_stage,
                "seat_velocity": r.seat_velocity_nodi,
                "score": r.compute_drop_deadline_score_nodi(),
            }
            for r in self._enr_nodi_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "notification_dispatcher", "entity": "DropDeadline", "rows": enr_nodi_drop_d_rows}, indent=2)

@dataclass
class EnrollmentNotificationDispatcherCohortRosterRecord:
    """Alert & Notification Dispatcher record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_nodi_stage: str = "WAITLISTED"
    capacity_pct_nodi: float = 5.8
    enr_nodi_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "nodi", "cohort_roster"])
    enr_nodi_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_nodi(self, weight: float = 1.38) -> float:
        """Evaluate nodi weighted capacity_pct score for CohortRoster."""
        enr_nodi_cohort_raw = (self.capacity_pct_nodi * weight) + 0.8
        enr_nodi_cohort_clamped = max(5.0, min(176.0, enr_nodi_cohort_raw))
        return round(enr_nodi_cohort_clamped, 4)

    def validate_cohort_roster_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster notification_dispatcher invariants and capacity_pct bounds [5.0, 176.0]."""
        enr_nodi_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_nodi_cohort_issues.append("ENR-nodi-05: missing cohort_roster_id")
        if self.capacity_pct_nodi < 5.0 or self.capacity_pct_nodi > 176.0:
            enr_nodi_cohort_issues.append(f"ENR-nodi-05: capacity_pct={self.capacity_pct_nodi} outside [5.0, 176.0]")
        if self.enrollment_nodi_stage not in ENR_NOTIFICATION_DISPATCHER_STATES:
            enr_nodi_cohort_issues.append(f"ENR-nodi-05: invalid stage {self.enrollment_nodi_stage}")
        return len(enr_nodi_cohort_issues) == 0, enr_nodi_cohort_issues


class EnrollmentNotificationDispatcherCohortRosterProcessor:
    """Alert & Notification Dispatcher processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 176
    ENR_COHORT_ROSTER_FACTOR = 1.38

    def __init__(self):
        self._enr_nodi_cohort_registry: Dict[str, EnrollmentNotificationDispatcherCohortRosterRecord] = {}
        self._enr_nodi_cohort_audit: List[str] = []

    def upsert_cohort_roster_nodi(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentNotificationDispatcherCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in notification_dispatcher."""
        enr_nodi_cohort_rec = EnrollmentNotificationDispatcherCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_nodi_stage=stage,
            capacity_pct_nodi=float(value),
        )
        self._enr_nodi_cohort_registry[rec_id] = enr_nodi_cohort_rec
        self._enr_nodi_cohort_audit.append(f"ENR:nodi:CohortRoster:{rec_id}={value:.2f}")
        return enr_nodi_cohort_rec

    def smooth_cohort_roster_series(self, enr_nodi_cohort_series: List[float], alpha: float = 0.29) -> Dict[str, Any]:
        """Apply exponential smoothing over CohortRoster capacity_pct time series."""
        if not enr_nodi_cohort_series:
            return {"entity": "CohortRoster", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        enr_nodi_cohort_ema = enr_nodi_cohort_series[0] * self.ENR_COHORT_ROSTER_FACTOR
        enr_nodi_cohort_prev = enr_nodi_cohort_ema
        for enr_nodi_cohort_pt in enr_nodi_cohort_series[1:]:
            enr_nodi_cohort_prev = enr_nodi_cohort_ema
            enr_nodi_cohort_adj = (enr_nodi_cohort_pt * self.ENR_COHORT_ROSTER_FACTOR) + 0.8
            enr_nodi_cohort_ema = (alpha * enr_nodi_cohort_adj) + ((1.0 - alpha) * enr_nodi_cohort_ema)
        return {
            "entity": "CohortRoster",
            "metric": "capacity_pct",
            "ema": round(enr_nodi_cohort_ema, 4),
            "slope": round(enr_nodi_cohort_ema - enr_nodi_cohort_prev, 4),
        }

    def filter_cohort_roster_above_nodi(self, min_capacity_pct: float = 19.0) -> List[EnrollmentNotificationDispatcherCohortRosterRecord]:
        """Return CohortRoster records in notification_dispatcher where capacity_pct_nodi >= threshold."""
        return [r for r in self._enr_nodi_cohort_registry.values() if r.capacity_pct_nodi >= min_capacity_pct]

    def export_cohort_roster_snapshot_nodi(self) -> str:
        """Serialize CohortRoster notification_dispatcher registry state as JSON snapshot."""
        enr_nodi_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_nodi_stage,
                "capacity_pct": r.capacity_pct_nodi,
                "score": r.compute_cohort_roster_score_nodi(),
            }
            for r in self._enr_nodi_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "notification_dispatcher", "entity": "CohortRoster", "rows": enr_nodi_cohort_rows}, indent=2)

@dataclass
class EnrollmentNotificationDispatcherOverrideTokenRecord:
    """Alert & Notification Dispatcher record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_nodi_stage: str = "ENROLLED"
    waitlist_rank_nodi: float = 19.6
    enr_nodi_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "nodi", "override_token"])
    enr_nodi_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_nodi(self, weight: float = 1.55) -> float:
        """Evaluate nodi weighted waitlist_rank score for OverrideToken."""
        enr_nodi_overri_raw = (self.waitlist_rank_nodi * weight) + 3.6
        enr_nodi_overri_clamped = max(16.0, min(55.0, enr_nodi_overri_raw))
        return round(enr_nodi_overri_clamped, 4)

    def validate_override_token_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken notification_dispatcher invariants and waitlist_rank bounds [16.0, 55.0]."""
        enr_nodi_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_nodi_overri_issues.append("ENR-nodi-06: missing override_token_id")
        if self.waitlist_rank_nodi < 16.0 or self.waitlist_rank_nodi > 55.0:
            enr_nodi_overri_issues.append(f"ENR-nodi-06: waitlist_rank={self.waitlist_rank_nodi} outside [16.0, 55.0]")
        if self.enrollment_nodi_stage not in ENR_NOTIFICATION_DISPATCHER_STATES:
            enr_nodi_overri_issues.append(f"ENR-nodi-06: invalid stage {self.enrollment_nodi_stage}")
        return len(enr_nodi_overri_issues) == 0, enr_nodi_overri_issues


class EnrollmentNotificationDispatcherOverrideTokenProcessor:
    """Alert & Notification Dispatcher processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 55
    ENR_OVERRIDE_TOKEN_FACTOR = 1.55

    def __init__(self):
        self._enr_nodi_overri_registry: Dict[str, EnrollmentNotificationDispatcherOverrideTokenRecord] = {}
        self._enr_nodi_overri_audit: List[str] = []

    def upsert_override_token_nodi(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentNotificationDispatcherOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in notification_dispatcher."""
        enr_nodi_overri_rec = EnrollmentNotificationDispatcherOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_nodi_stage=stage,
            waitlist_rank_nodi=float(value),
        )
        self._enr_nodi_overri_registry[rec_id] = enr_nodi_overri_rec
        self._enr_nodi_overri_audit.append(f"ENR:nodi:OverrideToken:{rec_id}={value:.2f}")
        return enr_nodi_overri_rec

    def quantiles_override_token_band(self, enr_nodi_overri_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for OverrideToken waitlist_rank."""
        if not enr_nodi_overri_values:
            return {"entity": "OverrideToken", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_nodi_overri_sorted = sorted(round(v * self.ENR_OVERRIDE_TOKEN_FACTOR + 3.6, 4) for v in enr_nodi_overri_values)
        enr_nodi_overri_k = len(enr_nodi_overri_sorted) - 1
        enr_nodi_overri_p25 = enr_nodi_overri_sorted[int(0.25 * enr_nodi_overri_k)]
        enr_nodi_overri_p50 = enr_nodi_overri_sorted[int(0.50 * enr_nodi_overri_k)]
        enr_nodi_overri_p90 = enr_nodi_overri_sorted[int(0.90 * enr_nodi_overri_k)]
        return {
            "entity": "OverrideToken",
            "metric": "waitlist_rank",
            "p25": enr_nodi_overri_p25,
            "p50": enr_nodi_overri_p50,
            "p90": enr_nodi_overri_p90,
        }

    def filter_override_token_above_nodi(self, min_waitlist_rank: float = 33.5) -> List[EnrollmentNotificationDispatcherOverrideTokenRecord]:
        """Return OverrideToken records in notification_dispatcher where waitlist_rank_nodi >= threshold."""
        return [r for r in self._enr_nodi_overri_registry.values() if r.waitlist_rank_nodi >= min_waitlist_rank]

    def export_override_token_snapshot_nodi(self) -> str:
        """Serialize OverrideToken notification_dispatcher registry state as JSON snapshot."""
        enr_nodi_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_nodi_stage,
                "waitlist_rank": r.waitlist_rank_nodi,
                "score": r.compute_override_token_score_nodi(),
            }
            for r in self._enr_nodi_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "notification_dispatcher", "entity": "OverrideToken", "rows": enr_nodi_overri_rows}, indent=2)
