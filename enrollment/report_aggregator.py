"""Enterprise LMS Enrollment: Analytical Report Aggregator.

Domain Code: ENR | Module: enrollment.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_REPORT_AGGREGATOR_VERSION = "2.6.3"
ENR_REPORT_AGGREGATOR_SEED = 233
ENR_REPORT_AGGREGATOR_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_REPORT_AGGREGATOR_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentReportAggregatorDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.58
    waitlist_rank: float = 2.15
    drop_rate: float = 63.0
    seat_velocity: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_report_aggregator_233"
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

class EnrollmentReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Enrollment (ENR)."""

    def __init__(self, capacity: int = 333):
        self.capacity = capacity
        self._enrollment_report_aggregator_items: Dict[str, EnrollmentReportAggregatorDescriptor] = {}
        self._enrollment_report_aggregator_events: List[str] = []

    def register_seat_allocation_enr(self, item: EnrollmentReportAggregatorDescriptor) -> EnrollmentReportAggregatorDescriptor:
        """Register SeatAllocation descriptor inside Enrollment report_aggregator."""
        uid = item.enrollment_uid
        self._enrollment_report_aggregator_items[uid] = item
        self._enrollment_report_aggregator_events.append(f"ENR:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_waitlist_queue_enr(self) -> Dict[str, Any]:
        """Summarize capacity_pct and waitlist_rank across registered WaitlistQueue records."""
        items = list(self._enrollment_report_aggregator_items.values())
        if not items:
            return {"domain": "enrollment", "archetype": "report_aggregator", "count": 0, "capacity_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "capacity_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "waitlist_rank", 0.0) for it in items) / len(items)
        return {
            "domain": "enrollment",
            "archetype": "report_aggregator",
            "count": len(items),
            "capacity_pct_avg": round(avg_m0, 4),
            "waitlist_rank_avg": round(avg_m1, 4),
        }

@dataclass
class EnrollmentReportAggregatorSeatAllocationRecord:
    """Analytical Report Aggregator record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_reag_stage: str = "WAITLISTED"
    capacity_pct_reag: float = 13.1
    enr_reag_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "reag", "seat_allocation"])
    enr_reag_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_reag(self, weight: float = 1.63) -> float:
        """Evaluate reag weighted capacity_pct score for SeatAllocation."""
        enr_reag_seat_a_raw = (self.capacity_pct_reag * weight) + 4.1
        enr_reag_seat_a_clamped = max(9.0, min(133.0, enr_reag_seat_a_raw))
        return round(enr_reag_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation report_aggregator invariants and capacity_pct bounds [9.0, 133.0]."""
        enr_reag_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_reag_seat_a_issues.append("ENR-reag-01: missing seat_allocation_id")
        if self.capacity_pct_reag < 9.0 or self.capacity_pct_reag > 133.0:
            enr_reag_seat_a_issues.append(f"ENR-reag-01: capacity_pct={self.capacity_pct_reag} outside [9.0, 133.0]")
        if self.enrollment_reag_stage not in ENR_REPORT_AGGREGATOR_STATES:
            enr_reag_seat_a_issues.append(f"ENR-reag-01: invalid stage {self.enrollment_reag_stage}")
        return len(enr_reag_seat_a_issues) == 0, enr_reag_seat_a_issues


class EnrollmentReportAggregatorSeatAllocationProcessor:
    """Analytical Report Aggregator processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 133
    ENR_SEAT_ALLOCATION_FACTOR = 1.63

    def __init__(self):
        self._enr_reag_seat_a_registry: Dict[str, EnrollmentReportAggregatorSeatAllocationRecord] = {}
        self._enr_reag_seat_a_audit: List[str] = []

    def upsert_seat_allocation_reag(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentReportAggregatorSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in report_aggregator."""
        enr_reag_seat_a_rec = EnrollmentReportAggregatorSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_reag_stage=stage,
            capacity_pct_reag=float(value),
        )
        self._enr_reag_seat_a_registry[rec_id] = enr_reag_seat_a_rec
        self._enr_reag_seat_a_audit.append(f"ENR:reag:SeatAllocation:{rec_id}={value:.2f}")
        return enr_reag_seat_a_rec

    def smooth_seat_allocation_series(self, enr_reag_seat_a_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over SeatAllocation capacity_pct time series."""
        if not enr_reag_seat_a_series:
            return {"entity": "SeatAllocation", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        enr_reag_seat_a_ema = enr_reag_seat_a_series[0] * self.ENR_SEAT_ALLOCATION_FACTOR
        enr_reag_seat_a_prev = enr_reag_seat_a_ema
        for enr_reag_seat_a_pt in enr_reag_seat_a_series[1:]:
            enr_reag_seat_a_prev = enr_reag_seat_a_ema
            enr_reag_seat_a_adj = (enr_reag_seat_a_pt * self.ENR_SEAT_ALLOCATION_FACTOR) + 4.1
            enr_reag_seat_a_ema = (alpha * enr_reag_seat_a_adj) + ((1.0 - alpha) * enr_reag_seat_a_ema)
        return {
            "entity": "SeatAllocation",
            "metric": "capacity_pct",
            "ema": round(enr_reag_seat_a_ema, 4),
            "slope": round(enr_reag_seat_a_ema - enr_reag_seat_a_prev, 4),
        }

    def filter_seat_allocation_above_reag(self, min_capacity_pct: float = 9.0) -> List[EnrollmentReportAggregatorSeatAllocationRecord]:
        """Return SeatAllocation records in report_aggregator where capacity_pct_reag >= threshold."""
        return [r for r in self._enr_reag_seat_a_registry.values() if r.capacity_pct_reag >= min_capacity_pct]

    def export_seat_allocation_snapshot_reag(self) -> str:
        """Serialize SeatAllocation report_aggregator registry state as JSON snapshot."""
        enr_reag_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_reag_stage,
                "capacity_pct": r.capacity_pct_reag,
                "score": r.compute_seat_allocation_score_reag(),
            }
            for r in self._enr_reag_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "report_aggregator", "entity": "SeatAllocation", "rows": enr_reag_seat_a_rows}, indent=2)

@dataclass
class EnrollmentReportAggregatorWaitlistQueueRecord:
    """Analytical Report Aggregator record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_reag_stage: str = "ENROLLED"
    waitlist_rank_reag: float = 23.9
    enr_reag_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "reag", "waitlist_queue"])
    enr_reag_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_reag(self, weight: float = 1.8) -> float:
        """Evaluate reag weighted waitlist_rank score for WaitlistQueue."""
        enr_reag_waitli_raw = (self.waitlist_rank_reag * weight) + 3.9
        enr_reag_waitli_clamped = max(20.0, min(162.0, enr_reag_waitli_raw))
        return round(enr_reag_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue report_aggregator invariants and waitlist_rank bounds [20.0, 162.0]."""
        enr_reag_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_reag_waitli_issues.append("ENR-reag-02: missing waitlist_queue_id")
        if self.waitlist_rank_reag < 20.0 or self.waitlist_rank_reag > 162.0:
            enr_reag_waitli_issues.append(f"ENR-reag-02: waitlist_rank={self.waitlist_rank_reag} outside [20.0, 162.0]")
        if self.enrollment_reag_stage not in ENR_REPORT_AGGREGATOR_STATES:
            enr_reag_waitli_issues.append(f"ENR-reag-02: invalid stage {self.enrollment_reag_stage}")
        return len(enr_reag_waitli_issues) == 0, enr_reag_waitli_issues


class EnrollmentReportAggregatorWaitlistQueueProcessor:
    """Analytical Report Aggregator processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 162
    ENR_WAITLIST_QUEUE_FACTOR = 1.8

    def __init__(self):
        self._enr_reag_waitli_registry: Dict[str, EnrollmentReportAggregatorWaitlistQueueRecord] = {}
        self._enr_reag_waitli_audit: List[str] = []

    def upsert_waitlist_queue_reag(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentReportAggregatorWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in report_aggregator."""
        enr_reag_waitli_rec = EnrollmentReportAggregatorWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_reag_stage=stage,
            waitlist_rank_reag=float(value),
        )
        self._enr_reag_waitli_registry[rec_id] = enr_reag_waitli_rec
        self._enr_reag_waitli_audit.append(f"ENR:reag:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_reag_waitli_rec

    def quantiles_waitlist_queue_band(self, enr_reag_waitli_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WaitlistQueue waitlist_rank."""
        if not enr_reag_waitli_values:
            return {"entity": "WaitlistQueue", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_reag_waitli_sorted = sorted(round(v * self.ENR_WAITLIST_QUEUE_FACTOR + 3.9, 4) for v in enr_reag_waitli_values)
        enr_reag_waitli_k = len(enr_reag_waitli_sorted) - 1
        enr_reag_waitli_p25 = enr_reag_waitli_sorted[int(0.25 * enr_reag_waitli_k)]
        enr_reag_waitli_p50 = enr_reag_waitli_sorted[int(0.50 * enr_reag_waitli_k)]
        enr_reag_waitli_p90 = enr_reag_waitli_sorted[int(0.90 * enr_reag_waitli_k)]
        return {
            "entity": "WaitlistQueue",
            "metric": "waitlist_rank",
            "p25": enr_reag_waitli_p25,
            "p50": enr_reag_waitli_p50,
            "p90": enr_reag_waitli_p90,
        }

    def filter_waitlist_queue_above_reag(self, min_waitlist_rank: float = 23.5) -> List[EnrollmentReportAggregatorWaitlistQueueRecord]:
        """Return WaitlistQueue records in report_aggregator where waitlist_rank_reag >= threshold."""
        return [r for r in self._enr_reag_waitli_registry.values() if r.waitlist_rank_reag >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_reag(self) -> str:
        """Serialize WaitlistQueue report_aggregator registry state as JSON snapshot."""
        enr_reag_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_reag_stage,
                "waitlist_rank": r.waitlist_rank_reag,
                "score": r.compute_waitlist_queue_score_reag(),
            }
            for r in self._enr_reag_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "report_aggregator", "entity": "WaitlistQueue", "rows": enr_reag_waitli_rows}, indent=2)

@dataclass
class EnrollmentReportAggregatorPrereqCheckRecord:
    """Analytical Report Aggregator record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_reag_stage: str = "DEFERRED"
    drop_rate_reag: float = 9.7
    enr_reag_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "reag", "prereq_check"])
    enr_reag_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_reag(self, weight: float = 1.12) -> float:
        """Evaluate reag weighted drop_rate score for PrereqCheck."""
        enr_reag_prereq_raw = (self.drop_rate_reag * weight) + 3.7
        enr_reag_prereq_clamped = max(6.0, min(191.0, enr_reag_prereq_raw))
        return round(enr_reag_prereq_clamped, 4)

    def validate_prereq_check_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck report_aggregator invariants and drop_rate bounds [6.0, 191.0]."""
        enr_reag_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_reag_prereq_issues.append("ENR-reag-03: missing prereq_check_id")
        if self.drop_rate_reag < 6.0 or self.drop_rate_reag > 191.0:
            enr_reag_prereq_issues.append(f"ENR-reag-03: drop_rate={self.drop_rate_reag} outside [6.0, 191.0]")
        if self.enrollment_reag_stage not in ENR_REPORT_AGGREGATOR_STATES:
            enr_reag_prereq_issues.append(f"ENR-reag-03: invalid stage {self.enrollment_reag_stage}")
        return len(enr_reag_prereq_issues) == 0, enr_reag_prereq_issues


class EnrollmentReportAggregatorPrereqCheckProcessor:
    """Analytical Report Aggregator processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 191
    ENR_PREREQ_CHECK_FACTOR = 1.12

    def __init__(self):
        self._enr_reag_prereq_registry: Dict[str, EnrollmentReportAggregatorPrereqCheckRecord] = {}
        self._enr_reag_prereq_audit: List[str] = []

    def upsert_prereq_check_reag(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentReportAggregatorPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in report_aggregator."""
        enr_reag_prereq_rec = EnrollmentReportAggregatorPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_reag_stage=stage,
            drop_rate_reag=float(value),
        )
        self._enr_reag_prereq_registry[rec_id] = enr_reag_prereq_rec
        self._enr_reag_prereq_audit.append(f"ENR:reag:PrereqCheck:{rec_id}={value:.2f}")
        return enr_reag_prereq_rec

    def audit_prereq_check_drift(self, enr_reag_prereq_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PrereqCheck threshold drift and integrity digest."""
        enr_reag_prereq_breaches = [x for x in enr_reag_prereq_obs if x < 6.0 or x > 191.0]
        enr_reag_prereq_digest_src = f"ENR:reag:PrereqCheck:{len(enr_reag_prereq_obs)}:{len(enr_reag_prereq_breaches)}"
        enr_reag_prereq_digest = hashlib.sha256(enr_reag_prereq_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_reag_prereq_ratio = round(len(enr_reag_prereq_breaches) / float(len(enr_reag_prereq_obs)), 4) if enr_reag_prereq_obs else 0.0
        return {
            "entity": "PrereqCheck",
            "total": len(enr_reag_prereq_obs),
            "breaches": len(enr_reag_prereq_breaches),
            "breach_ratio": enr_reag_prereq_ratio,
            "digest": enr_reag_prereq_digest,
        }

    def filter_prereq_check_above_reag(self, min_drop_rate: float = 13.0) -> List[EnrollmentReportAggregatorPrereqCheckRecord]:
        """Return PrereqCheck records in report_aggregator where drop_rate_reag >= threshold."""
        return [r for r in self._enr_reag_prereq_registry.values() if r.drop_rate_reag >= min_drop_rate]

    def export_prereq_check_snapshot_reag(self) -> str:
        """Serialize PrereqCheck report_aggregator registry state as JSON snapshot."""
        enr_reag_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_reag_stage,
                "drop_rate": r.drop_rate_reag,
                "score": r.compute_prereq_check_score_reag(),
            }
            for r in self._enr_reag_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "report_aggregator", "entity": "PrereqCheck", "rows": enr_reag_prereq_rows}, indent=2)

@dataclass
class EnrollmentReportAggregatorDropDeadlineRecord:
    """Analytical Report Aggregator record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_reag_stage: str = "WITHDRAWN"
    seat_velocity_reag: float = 20.5
    enr_reag_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "reag", "drop_deadline"])
    enr_reag_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_reag(self, weight: float = 1.29) -> float:
        """Evaluate reag weighted seat_velocity score for DropDeadline."""
        enr_reag_drop_d_raw = (self.seat_velocity_reag * weight) + 3.5
        enr_reag_drop_d_clamped = max(17.0, min(70.0, enr_reag_drop_d_raw))
        return round(enr_reag_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline report_aggregator invariants and seat_velocity bounds [17.0, 70.0]."""
        enr_reag_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_reag_drop_d_issues.append("ENR-reag-04: missing drop_deadline_id")
        if self.seat_velocity_reag < 17.0 or self.seat_velocity_reag > 70.0:
            enr_reag_drop_d_issues.append(f"ENR-reag-04: seat_velocity={self.seat_velocity_reag} outside [17.0, 70.0]")
        if self.enrollment_reag_stage not in ENR_REPORT_AGGREGATOR_STATES:
            enr_reag_drop_d_issues.append(f"ENR-reag-04: invalid stage {self.enrollment_reag_stage}")
        return len(enr_reag_drop_d_issues) == 0, enr_reag_drop_d_issues


class EnrollmentReportAggregatorDropDeadlineProcessor:
    """Analytical Report Aggregator processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 70
    ENR_DROP_DEADLINE_FACTOR = 1.29

    def __init__(self):
        self._enr_reag_drop_d_registry: Dict[str, EnrollmentReportAggregatorDropDeadlineRecord] = {}
        self._enr_reag_drop_d_audit: List[str] = []

    def upsert_drop_deadline_reag(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentReportAggregatorDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in report_aggregator."""
        enr_reag_drop_d_rec = EnrollmentReportAggregatorDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_reag_stage=stage,
            seat_velocity_reag=float(value),
        )
        self._enr_reag_drop_d_registry[rec_id] = enr_reag_drop_d_rec
        self._enr_reag_drop_d_audit.append(f"ENR:reag:DropDeadline:{rec_id}={value:.2f}")
        return enr_reag_drop_d_rec

    def entropy_drop_deadline_buckets(self, enr_reag_drop_d_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for DropDeadline."""
        if not enr_reag_drop_d_points:
            return {"entity": "DropDeadline", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        enr_reag_drop_d_lo, enr_reag_drop_d_hi = min(enr_reag_drop_d_points), max(enr_reag_drop_d_points)
        enr_reag_drop_d_span = (enr_reag_drop_d_hi - enr_reag_drop_d_lo) or 1.0
        enr_reag_drop_d_hist = [0] * bins
        for enr_reag_drop_d_p in enr_reag_drop_d_points:
            enr_reag_drop_d_bi = min(bins - 1, int(((enr_reag_drop_d_p - enr_reag_drop_d_lo) / enr_reag_drop_d_span) * bins))
            enr_reag_drop_d_hist[enr_reag_drop_d_bi] += 1
        enr_reag_drop_d_tot = float(len(enr_reag_drop_d_points))
        enr_reag_drop_d_ent = -sum((c / enr_reag_drop_d_tot) * math.log2(c / enr_reag_drop_d_tot) for c in enr_reag_drop_d_hist if c > 0)
        return {
            "entity": "DropDeadline",
            "bins": enr_reag_drop_d_hist,
            "entropy": round(enr_reag_drop_d_ent, 4),
        }

    def filter_drop_deadline_above_reag(self, min_seat_velocity: float = 27.5) -> List[EnrollmentReportAggregatorDropDeadlineRecord]:
        """Return DropDeadline records in report_aggregator where seat_velocity_reag >= threshold."""
        return [r for r in self._enr_reag_drop_d_registry.values() if r.seat_velocity_reag >= min_seat_velocity]

    def export_drop_deadline_snapshot_reag(self) -> str:
        """Serialize DropDeadline report_aggregator registry state as JSON snapshot."""
        enr_reag_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_reag_stage,
                "seat_velocity": r.seat_velocity_reag,
                "score": r.compute_drop_deadline_score_reag(),
            }
            for r in self._enr_reag_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "report_aggregator", "entity": "DropDeadline", "rows": enr_reag_drop_d_rows}, indent=2)

@dataclass
class EnrollmentReportAggregatorCohortRosterRecord:
    """Analytical Report Aggregator record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_reag_stage: str = "WAITLISTED"
    capacity_pct_reag: float = 6.3
    enr_reag_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "reag", "cohort_roster"])
    enr_reag_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_reag(self, weight: float = 1.46) -> float:
        """Evaluate reag weighted capacity_pct score for CohortRoster."""
        enr_reag_cohort_raw = (self.capacity_pct_reag * weight) + 3.3
        enr_reag_cohort_clamped = max(3.0, min(99.0, enr_reag_cohort_raw))
        return round(enr_reag_cohort_clamped, 4)

    def validate_cohort_roster_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster report_aggregator invariants and capacity_pct bounds [3.0, 99.0]."""
        enr_reag_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_reag_cohort_issues.append("ENR-reag-05: missing cohort_roster_id")
        if self.capacity_pct_reag < 3.0 or self.capacity_pct_reag > 99.0:
            enr_reag_cohort_issues.append(f"ENR-reag-05: capacity_pct={self.capacity_pct_reag} outside [3.0, 99.0]")
        if self.enrollment_reag_stage not in ENR_REPORT_AGGREGATOR_STATES:
            enr_reag_cohort_issues.append(f"ENR-reag-05: invalid stage {self.enrollment_reag_stage}")
        return len(enr_reag_cohort_issues) == 0, enr_reag_cohort_issues


class EnrollmentReportAggregatorCohortRosterProcessor:
    """Analytical Report Aggregator processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 99
    ENR_COHORT_ROSTER_FACTOR = 1.46

    def __init__(self):
        self._enr_reag_cohort_registry: Dict[str, EnrollmentReportAggregatorCohortRosterRecord] = {}
        self._enr_reag_cohort_audit: List[str] = []

    def upsert_cohort_roster_reag(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentReportAggregatorCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in report_aggregator."""
        enr_reag_cohort_rec = EnrollmentReportAggregatorCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_reag_stage=stage,
            capacity_pct_reag=float(value),
        )
        self._enr_reag_cohort_registry[rec_id] = enr_reag_cohort_rec
        self._enr_reag_cohort_audit.append(f"ENR:reag:CohortRoster:{rec_id}={value:.2f}")
        return enr_reag_cohort_rec

    def evaluate_cohort_roster_cohort(self, enr_reag_cohort_samples: List[float]) -> Dict[str, Any]:
        """Compute CohortRoster cohort dispersion and z-score outlier count."""
        if not enr_reag_cohort_samples:
            return {"entity": "CohortRoster", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        enr_reag_cohort_scaled = [round((v * self.ENR_COHORT_ROSTER_FACTOR) + 3.3, 4) for v in enr_reag_cohort_samples]
        enr_reag_cohort_n = len(enr_reag_cohort_scaled)
        enr_reag_cohort_mean = sum(enr_reag_cohort_scaled) / float(enr_reag_cohort_n)
        enr_reag_cohort_var = sum((x - enr_reag_cohort_mean) ** 2 for x in enr_reag_cohort_scaled) / float(enr_reag_cohort_n)
        enr_reag_cohort_std = math.sqrt(enr_reag_cohort_var) or 1e-6
        enr_reag_cohort_outliers = sum(1 for x in enr_reag_cohort_scaled if abs(x - enr_reag_cohort_mean) > 2.0 * enr_reag_cohort_std)
        return {
            "entity": "CohortRoster",
            "metric": "capacity_pct",
            "count": enr_reag_cohort_n,
            "mean": round(enr_reag_cohort_mean, 4),
            "std_dev": round(enr_reag_cohort_std, 4),
            "outliers": enr_reag_cohort_outliers,
        }

    def filter_cohort_roster_above_reag(self, min_capacity_pct: float = 17.0) -> List[EnrollmentReportAggregatorCohortRosterRecord]:
        """Return CohortRoster records in report_aggregator where capacity_pct_reag >= threshold."""
        return [r for r in self._enr_reag_cohort_registry.values() if r.capacity_pct_reag >= min_capacity_pct]

    def export_cohort_roster_snapshot_reag(self) -> str:
        """Serialize CohortRoster report_aggregator registry state as JSON snapshot."""
        enr_reag_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_reag_stage,
                "capacity_pct": r.capacity_pct_reag,
                "score": r.compute_cohort_roster_score_reag(),
            }
            for r in self._enr_reag_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "report_aggregator", "entity": "CohortRoster", "rows": enr_reag_cohort_rows}, indent=2)

@dataclass
class EnrollmentReportAggregatorOverrideTokenRecord:
    """Analytical Report Aggregator record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_reag_stage: str = "ENROLLED"
    waitlist_rank_reag: float = 17.1
    enr_reag_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "reag", "override_token"])
    enr_reag_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_reag(self, weight: float = 1.63) -> float:
        """Evaluate reag weighted waitlist_rank score for OverrideToken."""
        enr_reag_overri_raw = (self.waitlist_rank_reag * weight) + 3.1
        enr_reag_overri_clamped = max(14.0, min(128.0, enr_reag_overri_raw))
        return round(enr_reag_overri_clamped, 4)

    def validate_override_token_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken report_aggregator invariants and waitlist_rank bounds [14.0, 128.0]."""
        enr_reag_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_reag_overri_issues.append("ENR-reag-06: missing override_token_id")
        if self.waitlist_rank_reag < 14.0 or self.waitlist_rank_reag > 128.0:
            enr_reag_overri_issues.append(f"ENR-reag-06: waitlist_rank={self.waitlist_rank_reag} outside [14.0, 128.0]")
        if self.enrollment_reag_stage not in ENR_REPORT_AGGREGATOR_STATES:
            enr_reag_overri_issues.append(f"ENR-reag-06: invalid stage {self.enrollment_reag_stage}")
        return len(enr_reag_overri_issues) == 0, enr_reag_overri_issues


class EnrollmentReportAggregatorOverrideTokenProcessor:
    """Analytical Report Aggregator processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 128
    ENR_OVERRIDE_TOKEN_FACTOR = 1.63

    def __init__(self):
        self._enr_reag_overri_registry: Dict[str, EnrollmentReportAggregatorOverrideTokenRecord] = {}
        self._enr_reag_overri_audit: List[str] = []

    def upsert_override_token_reag(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentReportAggregatorOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in report_aggregator."""
        enr_reag_overri_rec = EnrollmentReportAggregatorOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_reag_stage=stage,
            waitlist_rank_reag=float(value),
        )
        self._enr_reag_overri_registry[rec_id] = enr_reag_overri_rec
        self._enr_reag_overri_audit.append(f"ENR:reag:OverrideToken:{rec_id}={value:.2f}")
        return enr_reag_overri_rec

    def smooth_override_token_series(self, enr_reag_overri_series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over OverrideToken waitlist_rank time series."""
        if not enr_reag_overri_series:
            return {"entity": "OverrideToken", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        enr_reag_overri_ema = enr_reag_overri_series[0] * self.ENR_OVERRIDE_TOKEN_FACTOR
        enr_reag_overri_prev = enr_reag_overri_ema
        for enr_reag_overri_pt in enr_reag_overri_series[1:]:
            enr_reag_overri_prev = enr_reag_overri_ema
            enr_reag_overri_adj = (enr_reag_overri_pt * self.ENR_OVERRIDE_TOKEN_FACTOR) + 3.1
            enr_reag_overri_ema = (alpha * enr_reag_overri_adj) + ((1.0 - alpha) * enr_reag_overri_ema)
        return {
            "entity": "OverrideToken",
            "metric": "waitlist_rank",
            "ema": round(enr_reag_overri_ema, 4),
            "slope": round(enr_reag_overri_ema - enr_reag_overri_prev, 4),
        }

    def filter_override_token_above_reag(self, min_waitlist_rank: float = 31.5) -> List[EnrollmentReportAggregatorOverrideTokenRecord]:
        """Return OverrideToken records in report_aggregator where waitlist_rank_reag >= threshold."""
        return [r for r in self._enr_reag_overri_registry.values() if r.waitlist_rank_reag >= min_waitlist_rank]

    def export_override_token_snapshot_reag(self) -> str:
        """Serialize OverrideToken report_aggregator registry state as JSON snapshot."""
        enr_reag_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_reag_stage,
                "waitlist_rank": r.waitlist_rank_reag,
                "score": r.compute_override_token_score_reag(),
            }
            for r in self._enr_reag_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "report_aggregator", "entity": "OverrideToken", "rows": enr_reag_overri_rows}, indent=2)
