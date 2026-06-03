"""Enterprise LMS Enrollment: Domain Event Bus Subscriber.

Domain Code: ENR | Module: enrollment.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.2"
ENR_EVENT_BUS_SUBSCRIBER_SEED = 212
ENR_EVENT_BUS_SUBSCRIBER_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_EVENT_BUS_SUBSCRIBER_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentEventBusSubscriberDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.37
    waitlist_rank: float = 1.1
    drop_rate: float = 42.0
    seat_velocity: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_event_bus_subscriber_212"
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

class EnrollmentEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Enrollment (ENR)."""

    def __init__(self, capacity: int = 312):
        self.capacity = capacity
        self._enrollment_event_bus_subscriber_items: Dict[str, EnrollmentEventBusSubscriberDescriptor] = {}
        self._enrollment_event_bus_subscriber_events: List[str] = []

    def register_seat_allocation_enr(self, item: EnrollmentEventBusSubscriberDescriptor) -> EnrollmentEventBusSubscriberDescriptor:
        """Register SeatAllocation descriptor inside Enrollment event_bus_subscriber."""
        uid = item.enrollment_uid
        self._enrollment_event_bus_subscriber_items[uid] = item
        self._enrollment_event_bus_subscriber_events.append(f"ENR:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_waitlist_queue_enr(self) -> Dict[str, Any]:
        """Summarize capacity_pct and waitlist_rank across registered WaitlistQueue records."""
        items = list(self._enrollment_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "enrollment", "archetype": "event_bus_subscriber", "count": 0, "capacity_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "capacity_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "waitlist_rank", 0.0) for it in items) / len(items)
        return {
            "domain": "enrollment",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "capacity_pct_avg": round(avg_m0, 4),
            "waitlist_rank_avg": round(avg_m1, 4),
        }

@dataclass
class EnrollmentEventBusSubscriberSeatAllocationRecord:
    """Domain Event Bus Subscriber record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_evbusu_stage: str = "WAITLISTED"
    capacity_pct_evbusu: float = 15.5
    enr_evbusu_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "evbusu", "seat_allocation"])
    enr_evbusu_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_evbusu(self, weight: float = 1.42) -> float:
        """Evaluate evbusu weighted capacity_pct score for SeatAllocation."""
        enr_evbusu_seat_a_raw = (self.capacity_pct_evbusu * weight) + 2.5
        enr_evbusu_seat_a_clamped = max(13.0, min(112.0, enr_evbusu_seat_a_raw))
        return round(enr_evbusu_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation event_bus_subscriber invariants and capacity_pct bounds [13.0, 112.0]."""
        enr_evbusu_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_evbusu_seat_a_issues.append("ENR-evbusu-01: missing seat_allocation_id")
        if self.capacity_pct_evbusu < 13.0 or self.capacity_pct_evbusu > 112.0:
            enr_evbusu_seat_a_issues.append(f"ENR-evbusu-01: capacity_pct={self.capacity_pct_evbusu} outside [13.0, 112.0]")
        if self.enrollment_evbusu_stage not in ENR_EVENT_BUS_SUBSCRIBER_STATES:
            enr_evbusu_seat_a_issues.append(f"ENR-evbusu-01: invalid stage {self.enrollment_evbusu_stage}")
        return len(enr_evbusu_seat_a_issues) == 0, enr_evbusu_seat_a_issues


class EnrollmentEventBusSubscriberSeatAllocationProcessor:
    """Domain Event Bus Subscriber processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 112
    ENR_SEAT_ALLOCATION_FACTOR = 1.42

    def __init__(self):
        self._enr_evbusu_seat_a_registry: Dict[str, EnrollmentEventBusSubscriberSeatAllocationRecord] = {}
        self._enr_evbusu_seat_a_audit: List[str] = []

    def upsert_seat_allocation_evbusu(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentEventBusSubscriberSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in event_bus_subscriber."""
        enr_evbusu_seat_a_rec = EnrollmentEventBusSubscriberSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_evbusu_stage=stage,
            capacity_pct_evbusu=float(value),
        )
        self._enr_evbusu_seat_a_registry[rec_id] = enr_evbusu_seat_a_rec
        self._enr_evbusu_seat_a_audit.append(f"ENR:evbusu:SeatAllocation:{rec_id}={value:.2f}")
        return enr_evbusu_seat_a_rec

    def audit_seat_allocation_drift(self, enr_evbusu_seat_a_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SeatAllocation threshold drift and integrity digest."""
        enr_evbusu_seat_a_breaches = [x for x in enr_evbusu_seat_a_obs if x < 13.0 or x > 112.0]
        enr_evbusu_seat_a_digest_src = f"ENR:evbusu:SeatAllocation:{len(enr_evbusu_seat_a_obs)}:{len(enr_evbusu_seat_a_breaches)}"
        enr_evbusu_seat_a_digest = hashlib.sha256(enr_evbusu_seat_a_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_evbusu_seat_a_ratio = round(len(enr_evbusu_seat_a_breaches) / float(len(enr_evbusu_seat_a_obs)), 4) if enr_evbusu_seat_a_obs else 0.0
        return {
            "entity": "SeatAllocation",
            "total": len(enr_evbusu_seat_a_obs),
            "breaches": len(enr_evbusu_seat_a_breaches),
            "breach_ratio": enr_evbusu_seat_a_ratio,
            "digest": enr_evbusu_seat_a_digest,
        }

    def filter_seat_allocation_above_evbusu(self, min_capacity_pct: float = 13.0) -> List[EnrollmentEventBusSubscriberSeatAllocationRecord]:
        """Return SeatAllocation records in event_bus_subscriber where capacity_pct_evbusu >= threshold."""
        return [r for r in self._enr_evbusu_seat_a_registry.values() if r.capacity_pct_evbusu >= min_capacity_pct]

    def export_seat_allocation_snapshot_evbusu(self) -> str:
        """Serialize SeatAllocation event_bus_subscriber registry state as JSON snapshot."""
        enr_evbusu_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_evbusu_stage,
                "capacity_pct": r.capacity_pct_evbusu,
                "score": r.compute_seat_allocation_score_evbusu(),
            }
            for r in self._enr_evbusu_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "event_bus_subscriber", "entity": "SeatAllocation", "rows": enr_evbusu_seat_a_rows}, indent=2)

@dataclass
class EnrollmentEventBusSubscriberWaitlistQueueRecord:
    """Domain Event Bus Subscriber record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_evbusu_stage: str = "ENROLLED"
    waitlist_rank_evbusu: float = 24.2
    enr_evbusu_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "evbusu", "waitlist_queue"])
    enr_evbusu_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_evbusu(self, weight: float = 1.59) -> float:
        """Evaluate evbusu weighted waitlist_rank score for WaitlistQueue."""
        enr_evbusu_waitli_raw = (self.waitlist_rank_evbusu * weight) + 0.2
        enr_evbusu_waitli_clamped = max(24.0, min(141.0, enr_evbusu_waitli_raw))
        return round(enr_evbusu_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue event_bus_subscriber invariants and waitlist_rank bounds [24.0, 141.0]."""
        enr_evbusu_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_evbusu_waitli_issues.append("ENR-evbusu-02: missing waitlist_queue_id")
        if self.waitlist_rank_evbusu < 24.0 or self.waitlist_rank_evbusu > 141.0:
            enr_evbusu_waitli_issues.append(f"ENR-evbusu-02: waitlist_rank={self.waitlist_rank_evbusu} outside [24.0, 141.0]")
        if self.enrollment_evbusu_stage not in ENR_EVENT_BUS_SUBSCRIBER_STATES:
            enr_evbusu_waitli_issues.append(f"ENR-evbusu-02: invalid stage {self.enrollment_evbusu_stage}")
        return len(enr_evbusu_waitli_issues) == 0, enr_evbusu_waitli_issues


class EnrollmentEventBusSubscriberWaitlistQueueProcessor:
    """Domain Event Bus Subscriber processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 141
    ENR_WAITLIST_QUEUE_FACTOR = 1.59

    def __init__(self):
        self._enr_evbusu_waitli_registry: Dict[str, EnrollmentEventBusSubscriberWaitlistQueueRecord] = {}
        self._enr_evbusu_waitli_audit: List[str] = []

    def upsert_waitlist_queue_evbusu(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentEventBusSubscriberWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in event_bus_subscriber."""
        enr_evbusu_waitli_rec = EnrollmentEventBusSubscriberWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_evbusu_stage=stage,
            waitlist_rank_evbusu=float(value),
        )
        self._enr_evbusu_waitli_registry[rec_id] = enr_evbusu_waitli_rec
        self._enr_evbusu_waitli_audit.append(f"ENR:evbusu:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_evbusu_waitli_rec

    def entropy_waitlist_queue_buckets(self, enr_evbusu_waitli_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for WaitlistQueue."""
        if not enr_evbusu_waitli_points:
            return {"entity": "WaitlistQueue", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        enr_evbusu_waitli_lo, enr_evbusu_waitli_hi = min(enr_evbusu_waitli_points), max(enr_evbusu_waitli_points)
        enr_evbusu_waitli_span = (enr_evbusu_waitli_hi - enr_evbusu_waitli_lo) or 1.0
        enr_evbusu_waitli_hist = [0] * bins
        for enr_evbusu_waitli_p in enr_evbusu_waitli_points:
            enr_evbusu_waitli_bi = min(bins - 1, int(((enr_evbusu_waitli_p - enr_evbusu_waitli_lo) / enr_evbusu_waitli_span) * bins))
            enr_evbusu_waitli_hist[enr_evbusu_waitli_bi] += 1
        enr_evbusu_waitli_tot = float(len(enr_evbusu_waitli_points))
        enr_evbusu_waitli_ent = -sum((c / enr_evbusu_waitli_tot) * math.log2(c / enr_evbusu_waitli_tot) for c in enr_evbusu_waitli_hist if c > 0)
        return {
            "entity": "WaitlistQueue",
            "bins": enr_evbusu_waitli_hist,
            "entropy": round(enr_evbusu_waitli_ent, 4),
        }

    def filter_waitlist_queue_above_evbusu(self, min_waitlist_rank: float = 27.5) -> List[EnrollmentEventBusSubscriberWaitlistQueueRecord]:
        """Return WaitlistQueue records in event_bus_subscriber where waitlist_rank_evbusu >= threshold."""
        return [r for r in self._enr_evbusu_waitli_registry.values() if r.waitlist_rank_evbusu >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_evbusu(self) -> str:
        """Serialize WaitlistQueue event_bus_subscriber registry state as JSON snapshot."""
        enr_evbusu_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_evbusu_stage,
                "waitlist_rank": r.waitlist_rank_evbusu,
                "score": r.compute_waitlist_queue_score_evbusu(),
            }
            for r in self._enr_evbusu_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "event_bus_subscriber", "entity": "WaitlistQueue", "rows": enr_evbusu_waitli_rows}, indent=2)

@dataclass
class EnrollmentEventBusSubscriberPrereqCheckRecord:
    """Domain Event Bus Subscriber record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_evbusu_stage: str = "DEFERRED"
    drop_rate_evbusu: float = 12.6
    enr_evbusu_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "evbusu", "prereq_check"])
    enr_evbusu_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_evbusu(self, weight: float = 1.76) -> float:
        """Evaluate evbusu weighted drop_rate score for PrereqCheck."""
        enr_evbusu_prereq_raw = (self.drop_rate_evbusu * weight) + 2.6
        enr_evbusu_prereq_clamped = max(10.0, min(170.0, enr_evbusu_prereq_raw))
        return round(enr_evbusu_prereq_clamped, 4)

    def validate_prereq_check_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck event_bus_subscriber invariants and drop_rate bounds [10.0, 170.0]."""
        enr_evbusu_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_evbusu_prereq_issues.append("ENR-evbusu-03: missing prereq_check_id")
        if self.drop_rate_evbusu < 10.0 or self.drop_rate_evbusu > 170.0:
            enr_evbusu_prereq_issues.append(f"ENR-evbusu-03: drop_rate={self.drop_rate_evbusu} outside [10.0, 170.0]")
        if self.enrollment_evbusu_stage not in ENR_EVENT_BUS_SUBSCRIBER_STATES:
            enr_evbusu_prereq_issues.append(f"ENR-evbusu-03: invalid stage {self.enrollment_evbusu_stage}")
        return len(enr_evbusu_prereq_issues) == 0, enr_evbusu_prereq_issues


class EnrollmentEventBusSubscriberPrereqCheckProcessor:
    """Domain Event Bus Subscriber processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 170
    ENR_PREREQ_CHECK_FACTOR = 1.76

    def __init__(self):
        self._enr_evbusu_prereq_registry: Dict[str, EnrollmentEventBusSubscriberPrereqCheckRecord] = {}
        self._enr_evbusu_prereq_audit: List[str] = []

    def upsert_prereq_check_evbusu(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentEventBusSubscriberPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in event_bus_subscriber."""
        enr_evbusu_prereq_rec = EnrollmentEventBusSubscriberPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_evbusu_stage=stage,
            drop_rate_evbusu=float(value),
        )
        self._enr_evbusu_prereq_registry[rec_id] = enr_evbusu_prereq_rec
        self._enr_evbusu_prereq_audit.append(f"ENR:evbusu:PrereqCheck:{rec_id}={value:.2f}")
        return enr_evbusu_prereq_rec

    def evaluate_prereq_check_cohort(self, enr_evbusu_prereq_samples: List[float]) -> Dict[str, Any]:
        """Compute PrereqCheck cohort dispersion and z-score outlier count."""
        if not enr_evbusu_prereq_samples:
            return {"entity": "PrereqCheck", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        enr_evbusu_prereq_scaled = [round((v * self.ENR_PREREQ_CHECK_FACTOR) + 2.6, 4) for v in enr_evbusu_prereq_samples]
        enr_evbusu_prereq_n = len(enr_evbusu_prereq_scaled)
        enr_evbusu_prereq_mean = sum(enr_evbusu_prereq_scaled) / float(enr_evbusu_prereq_n)
        enr_evbusu_prereq_var = sum((x - enr_evbusu_prereq_mean) ** 2 for x in enr_evbusu_prereq_scaled) / float(enr_evbusu_prereq_n)
        enr_evbusu_prereq_std = math.sqrt(enr_evbusu_prereq_var) or 1e-6
        enr_evbusu_prereq_outliers = sum(1 for x in enr_evbusu_prereq_scaled if abs(x - enr_evbusu_prereq_mean) > 2.0 * enr_evbusu_prereq_std)
        return {
            "entity": "PrereqCheck",
            "metric": "drop_rate",
            "count": enr_evbusu_prereq_n,
            "mean": round(enr_evbusu_prereq_mean, 4),
            "std_dev": round(enr_evbusu_prereq_std, 4),
            "outliers": enr_evbusu_prereq_outliers,
        }

    def filter_prereq_check_above_evbusu(self, min_drop_rate: float = 17.0) -> List[EnrollmentEventBusSubscriberPrereqCheckRecord]:
        """Return PrereqCheck records in event_bus_subscriber where drop_rate_evbusu >= threshold."""
        return [r for r in self._enr_evbusu_prereq_registry.values() if r.drop_rate_evbusu >= min_drop_rate]

    def export_prereq_check_snapshot_evbusu(self) -> str:
        """Serialize PrereqCheck event_bus_subscriber registry state as JSON snapshot."""
        enr_evbusu_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_evbusu_stage,
                "drop_rate": r.drop_rate_evbusu,
                "score": r.compute_prereq_check_score_evbusu(),
            }
            for r in self._enr_evbusu_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "event_bus_subscriber", "entity": "PrereqCheck", "rows": enr_evbusu_prereq_rows}, indent=2)

@dataclass
class EnrollmentEventBusSubscriberDropDeadlineRecord:
    """Domain Event Bus Subscriber record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_evbusu_stage: str = "WITHDRAWN"
    seat_velocity_evbusu: float = 21.3
    enr_evbusu_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "evbusu", "drop_deadline"])
    enr_evbusu_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_evbusu(self, weight: float = 1.08) -> float:
        """Evaluate evbusu weighted seat_velocity score for DropDeadline."""
        enr_evbusu_drop_d_raw = (self.seat_velocity_evbusu * weight) + 0.3
        enr_evbusu_drop_d_clamped = max(21.0, min(199.0, enr_evbusu_drop_d_raw))
        return round(enr_evbusu_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline event_bus_subscriber invariants and seat_velocity bounds [21.0, 199.0]."""
        enr_evbusu_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_evbusu_drop_d_issues.append("ENR-evbusu-04: missing drop_deadline_id")
        if self.seat_velocity_evbusu < 21.0 or self.seat_velocity_evbusu > 199.0:
            enr_evbusu_drop_d_issues.append(f"ENR-evbusu-04: seat_velocity={self.seat_velocity_evbusu} outside [21.0, 199.0]")
        if self.enrollment_evbusu_stage not in ENR_EVENT_BUS_SUBSCRIBER_STATES:
            enr_evbusu_drop_d_issues.append(f"ENR-evbusu-04: invalid stage {self.enrollment_evbusu_stage}")
        return len(enr_evbusu_drop_d_issues) == 0, enr_evbusu_drop_d_issues


class EnrollmentEventBusSubscriberDropDeadlineProcessor:
    """Domain Event Bus Subscriber processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 199
    ENR_DROP_DEADLINE_FACTOR = 1.08

    def __init__(self):
        self._enr_evbusu_drop_d_registry: Dict[str, EnrollmentEventBusSubscriberDropDeadlineRecord] = {}
        self._enr_evbusu_drop_d_audit: List[str] = []

    def upsert_drop_deadline_evbusu(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentEventBusSubscriberDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in event_bus_subscriber."""
        enr_evbusu_drop_d_rec = EnrollmentEventBusSubscriberDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_evbusu_stage=stage,
            seat_velocity_evbusu=float(value),
        )
        self._enr_evbusu_drop_d_registry[rec_id] = enr_evbusu_drop_d_rec
        self._enr_evbusu_drop_d_audit.append(f"ENR:evbusu:DropDeadline:{rec_id}={value:.2f}")
        return enr_evbusu_drop_d_rec

    def smooth_drop_deadline_series(self, enr_evbusu_drop_d_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over DropDeadline seat_velocity time series."""
        if not enr_evbusu_drop_d_series:
            return {"entity": "DropDeadline", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        enr_evbusu_drop_d_ema = enr_evbusu_drop_d_series[0] * self.ENR_DROP_DEADLINE_FACTOR
        enr_evbusu_drop_d_prev = enr_evbusu_drop_d_ema
        for enr_evbusu_drop_d_pt in enr_evbusu_drop_d_series[1:]:
            enr_evbusu_drop_d_prev = enr_evbusu_drop_d_ema
            enr_evbusu_drop_d_adj = (enr_evbusu_drop_d_pt * self.ENR_DROP_DEADLINE_FACTOR) + 0.3
            enr_evbusu_drop_d_ema = (alpha * enr_evbusu_drop_d_adj) + ((1.0 - alpha) * enr_evbusu_drop_d_ema)
        return {
            "entity": "DropDeadline",
            "metric": "seat_velocity",
            "ema": round(enr_evbusu_drop_d_ema, 4),
            "slope": round(enr_evbusu_drop_d_ema - enr_evbusu_drop_d_prev, 4),
        }

    def filter_drop_deadline_above_evbusu(self, min_seat_velocity: float = 31.5) -> List[EnrollmentEventBusSubscriberDropDeadlineRecord]:
        """Return DropDeadline records in event_bus_subscriber where seat_velocity_evbusu >= threshold."""
        return [r for r in self._enr_evbusu_drop_d_registry.values() if r.seat_velocity_evbusu >= min_seat_velocity]

    def export_drop_deadline_snapshot_evbusu(self) -> str:
        """Serialize DropDeadline event_bus_subscriber registry state as JSON snapshot."""
        enr_evbusu_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_evbusu_stage,
                "seat_velocity": r.seat_velocity_evbusu,
                "score": r.compute_drop_deadline_score_evbusu(),
            }
            for r in self._enr_evbusu_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "event_bus_subscriber", "entity": "DropDeadline", "rows": enr_evbusu_drop_d_rows}, indent=2)

@dataclass
class EnrollmentEventBusSubscriberCohortRosterRecord:
    """Domain Event Bus Subscriber record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_evbusu_stage: str = "WAITLISTED"
    capacity_pct_evbusu: float = 9.7
    enr_evbusu_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "evbusu", "cohort_roster"])
    enr_evbusu_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_evbusu(self, weight: float = 1.25) -> float:
        """Evaluate evbusu weighted capacity_pct score for CohortRoster."""
        enr_evbusu_cohort_raw = (self.capacity_pct_evbusu * weight) + 2.7
        enr_evbusu_cohort_clamped = max(7.0, min(78.0, enr_evbusu_cohort_raw))
        return round(enr_evbusu_cohort_clamped, 4)

    def validate_cohort_roster_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster event_bus_subscriber invariants and capacity_pct bounds [7.0, 78.0]."""
        enr_evbusu_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_evbusu_cohort_issues.append("ENR-evbusu-05: missing cohort_roster_id")
        if self.capacity_pct_evbusu < 7.0 or self.capacity_pct_evbusu > 78.0:
            enr_evbusu_cohort_issues.append(f"ENR-evbusu-05: capacity_pct={self.capacity_pct_evbusu} outside [7.0, 78.0]")
        if self.enrollment_evbusu_stage not in ENR_EVENT_BUS_SUBSCRIBER_STATES:
            enr_evbusu_cohort_issues.append(f"ENR-evbusu-05: invalid stage {self.enrollment_evbusu_stage}")
        return len(enr_evbusu_cohort_issues) == 0, enr_evbusu_cohort_issues


class EnrollmentEventBusSubscriberCohortRosterProcessor:
    """Domain Event Bus Subscriber processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 78
    ENR_COHORT_ROSTER_FACTOR = 1.25

    def __init__(self):
        self._enr_evbusu_cohort_registry: Dict[str, EnrollmentEventBusSubscriberCohortRosterRecord] = {}
        self._enr_evbusu_cohort_audit: List[str] = []

    def upsert_cohort_roster_evbusu(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentEventBusSubscriberCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in event_bus_subscriber."""
        enr_evbusu_cohort_rec = EnrollmentEventBusSubscriberCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_evbusu_stage=stage,
            capacity_pct_evbusu=float(value),
        )
        self._enr_evbusu_cohort_registry[rec_id] = enr_evbusu_cohort_rec
        self._enr_evbusu_cohort_audit.append(f"ENR:evbusu:CohortRoster:{rec_id}={value:.2f}")
        return enr_evbusu_cohort_rec

    def quantiles_cohort_roster_band(self, enr_evbusu_cohort_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CohortRoster capacity_pct."""
        if not enr_evbusu_cohort_values:
            return {"entity": "CohortRoster", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_evbusu_cohort_sorted = sorted(round(v * self.ENR_COHORT_ROSTER_FACTOR + 2.7, 4) for v in enr_evbusu_cohort_values)
        enr_evbusu_cohort_k = len(enr_evbusu_cohort_sorted) - 1
        enr_evbusu_cohort_p25 = enr_evbusu_cohort_sorted[int(0.25 * enr_evbusu_cohort_k)]
        enr_evbusu_cohort_p50 = enr_evbusu_cohort_sorted[int(0.50 * enr_evbusu_cohort_k)]
        enr_evbusu_cohort_p90 = enr_evbusu_cohort_sorted[int(0.90 * enr_evbusu_cohort_k)]
        return {
            "entity": "CohortRoster",
            "metric": "capacity_pct",
            "p25": enr_evbusu_cohort_p25,
            "p50": enr_evbusu_cohort_p50,
            "p90": enr_evbusu_cohort_p90,
        }

    def filter_cohort_roster_above_evbusu(self, min_capacity_pct: float = 21.0) -> List[EnrollmentEventBusSubscriberCohortRosterRecord]:
        """Return CohortRoster records in event_bus_subscriber where capacity_pct_evbusu >= threshold."""
        return [r for r in self._enr_evbusu_cohort_registry.values() if r.capacity_pct_evbusu >= min_capacity_pct]

    def export_cohort_roster_snapshot_evbusu(self) -> str:
        """Serialize CohortRoster event_bus_subscriber registry state as JSON snapshot."""
        enr_evbusu_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_evbusu_stage,
                "capacity_pct": r.capacity_pct_evbusu,
                "score": r.compute_cohort_roster_score_evbusu(),
            }
            for r in self._enr_evbusu_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "event_bus_subscriber", "entity": "CohortRoster", "rows": enr_evbusu_cohort_rows}, indent=2)

@dataclass
class EnrollmentEventBusSubscriberOverrideTokenRecord:
    """Domain Event Bus Subscriber record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_evbusu_stage: str = "ENROLLED"
    waitlist_rank_evbusu: float = 18.4
    enr_evbusu_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "evbusu", "override_token"])
    enr_evbusu_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_evbusu(self, weight: float = 1.42) -> float:
        """Evaluate evbusu weighted waitlist_rank score for OverrideToken."""
        enr_evbusu_overri_raw = (self.waitlist_rank_evbusu * weight) + 0.4
        enr_evbusu_overri_clamped = max(18.0, min(107.0, enr_evbusu_overri_raw))
        return round(enr_evbusu_overri_clamped, 4)

    def validate_override_token_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken event_bus_subscriber invariants and waitlist_rank bounds [18.0, 107.0]."""
        enr_evbusu_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_evbusu_overri_issues.append("ENR-evbusu-06: missing override_token_id")
        if self.waitlist_rank_evbusu < 18.0 or self.waitlist_rank_evbusu > 107.0:
            enr_evbusu_overri_issues.append(f"ENR-evbusu-06: waitlist_rank={self.waitlist_rank_evbusu} outside [18.0, 107.0]")
        if self.enrollment_evbusu_stage not in ENR_EVENT_BUS_SUBSCRIBER_STATES:
            enr_evbusu_overri_issues.append(f"ENR-evbusu-06: invalid stage {self.enrollment_evbusu_stage}")
        return len(enr_evbusu_overri_issues) == 0, enr_evbusu_overri_issues


class EnrollmentEventBusSubscriberOverrideTokenProcessor:
    """Domain Event Bus Subscriber processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 107
    ENR_OVERRIDE_TOKEN_FACTOR = 1.42

    def __init__(self):
        self._enr_evbusu_overri_registry: Dict[str, EnrollmentEventBusSubscriberOverrideTokenRecord] = {}
        self._enr_evbusu_overri_audit: List[str] = []

    def upsert_override_token_evbusu(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentEventBusSubscriberOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in event_bus_subscriber."""
        enr_evbusu_overri_rec = EnrollmentEventBusSubscriberOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_evbusu_stage=stage,
            waitlist_rank_evbusu=float(value),
        )
        self._enr_evbusu_overri_registry[rec_id] = enr_evbusu_overri_rec
        self._enr_evbusu_overri_audit.append(f"ENR:evbusu:OverrideToken:{rec_id}={value:.2f}")
        return enr_evbusu_overri_rec

    def audit_override_token_drift(self, enr_evbusu_overri_obs: List[float]) -> Dict[str, Any]:
        """Evaluate OverrideToken threshold drift and integrity digest."""
        enr_evbusu_overri_breaches = [x for x in enr_evbusu_overri_obs if x < 18.0 or x > 107.0]
        enr_evbusu_overri_digest_src = f"ENR:evbusu:OverrideToken:{len(enr_evbusu_overri_obs)}:{len(enr_evbusu_overri_breaches)}"
        enr_evbusu_overri_digest = hashlib.sha256(enr_evbusu_overri_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_evbusu_overri_ratio = round(len(enr_evbusu_overri_breaches) / float(len(enr_evbusu_overri_obs)), 4) if enr_evbusu_overri_obs else 0.0
        return {
            "entity": "OverrideToken",
            "total": len(enr_evbusu_overri_obs),
            "breaches": len(enr_evbusu_overri_breaches),
            "breach_ratio": enr_evbusu_overri_ratio,
            "digest": enr_evbusu_overri_digest,
        }

    def filter_override_token_above_evbusu(self, min_waitlist_rank: float = 35.5) -> List[EnrollmentEventBusSubscriberOverrideTokenRecord]:
        """Return OverrideToken records in event_bus_subscriber where waitlist_rank_evbusu >= threshold."""
        return [r for r in self._enr_evbusu_overri_registry.values() if r.waitlist_rank_evbusu >= min_waitlist_rank]

    def export_override_token_snapshot_evbusu(self) -> str:
        """Serialize OverrideToken event_bus_subscriber registry state as JSON snapshot."""
        enr_evbusu_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_evbusu_stage,
                "waitlist_rank": r.waitlist_rank_evbusu,
                "score": r.compute_override_token_score_evbusu(),
            }
            for r in self._enr_evbusu_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "event_bus_subscriber", "entity": "OverrideToken", "rows": enr_evbusu_overri_rows}, indent=2)
