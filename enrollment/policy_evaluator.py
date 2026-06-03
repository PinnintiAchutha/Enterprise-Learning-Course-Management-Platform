"""Enterprise LMS Enrollment: Institutional Policy Evaluator.

Domain Code: ENR | Module: enrollment.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_POLICY_EVALUATOR_VERSION = "2.6.8"
ENR_POLICY_EVALUATOR_SEED = 268
ENR_POLICY_EVALUATOR_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_POLICY_EVALUATOR_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentPolicyEvaluatorDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.43
    waitlist_rank: float = 2.4
    drop_rate: float = 98.0
    seat_velocity: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_policy_evaluator_268"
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

class EnrollmentPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Enrollment (ENR)."""

    def __init__(self, capacity: int = 368):
        self.capacity = capacity
        self._enrollment_policy_evaluator_items: Dict[str, EnrollmentPolicyEvaluatorDescriptor] = {}
        self._enrollment_policy_evaluator_events: List[str] = []

    def register_seat_allocation_enr(self, item: EnrollmentPolicyEvaluatorDescriptor) -> EnrollmentPolicyEvaluatorDescriptor:
        """Register SeatAllocation descriptor inside Enrollment policy_evaluator."""
        uid = item.enrollment_uid
        self._enrollment_policy_evaluator_items[uid] = item
        self._enrollment_policy_evaluator_events.append(f"ENR:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_waitlist_queue_enr(self) -> Dict[str, Any]:
        """Summarize capacity_pct and waitlist_rank across registered WaitlistQueue records."""
        items = list(self._enrollment_policy_evaluator_items.values())
        if not items:
            return {"domain": "enrollment", "archetype": "policy_evaluator", "count": 0, "capacity_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "capacity_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "waitlist_rank", 0.0) for it in items) / len(items)
        return {
            "domain": "enrollment",
            "archetype": "policy_evaluator",
            "count": len(items),
            "capacity_pct_avg": round(avg_m0, 4),
            "waitlist_rank_avg": round(avg_m1, 4),
        }

@dataclass
class EnrollmentPolicyEvaluatorSeatAllocationRecord:
    """Institutional Policy Evaluator record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_poev_stage: str = "WAITLISTED"
    capacity_pct_poev: float = 19.5
    enr_poev_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "poev", "seat_allocation"])
    enr_poev_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_poev(self, weight: float = 1.13) -> float:
        """Evaluate poev weighted capacity_pct score for SeatAllocation."""
        enr_poev_seat_a_raw = (self.capacity_pct_poev * weight) + 0.5
        enr_poev_seat_a_clamped = max(19.0, min(168.0, enr_poev_seat_a_raw))
        return round(enr_poev_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation policy_evaluator invariants and capacity_pct bounds [19.0, 168.0]."""
        enr_poev_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_poev_seat_a_issues.append("ENR-poev-01: missing seat_allocation_id")
        if self.capacity_pct_poev < 19.0 or self.capacity_pct_poev > 168.0:
            enr_poev_seat_a_issues.append(f"ENR-poev-01: capacity_pct={self.capacity_pct_poev} outside [19.0, 168.0]")
        if self.enrollment_poev_stage not in ENR_POLICY_EVALUATOR_STATES:
            enr_poev_seat_a_issues.append(f"ENR-poev-01: invalid stage {self.enrollment_poev_stage}")
        return len(enr_poev_seat_a_issues) == 0, enr_poev_seat_a_issues


class EnrollmentPolicyEvaluatorSeatAllocationProcessor:
    """Institutional Policy Evaluator processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 168
    ENR_SEAT_ALLOCATION_FACTOR = 1.13

    def __init__(self):
        self._enr_poev_seat_a_registry: Dict[str, EnrollmentPolicyEvaluatorSeatAllocationRecord] = {}
        self._enr_poev_seat_a_audit: List[str] = []

    def upsert_seat_allocation_poev(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentPolicyEvaluatorSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in policy_evaluator."""
        enr_poev_seat_a_rec = EnrollmentPolicyEvaluatorSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_poev_stage=stage,
            capacity_pct_poev=float(value),
        )
        self._enr_poev_seat_a_registry[rec_id] = enr_poev_seat_a_rec
        self._enr_poev_seat_a_audit.append(f"ENR:poev:SeatAllocation:{rec_id}={value:.2f}")
        return enr_poev_seat_a_rec

    def smooth_seat_allocation_series(self, enr_poev_seat_a_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over SeatAllocation capacity_pct time series."""
        if not enr_poev_seat_a_series:
            return {"entity": "SeatAllocation", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        enr_poev_seat_a_ema = enr_poev_seat_a_series[0] * self.ENR_SEAT_ALLOCATION_FACTOR
        enr_poev_seat_a_prev = enr_poev_seat_a_ema
        for enr_poev_seat_a_pt in enr_poev_seat_a_series[1:]:
            enr_poev_seat_a_prev = enr_poev_seat_a_ema
            enr_poev_seat_a_adj = (enr_poev_seat_a_pt * self.ENR_SEAT_ALLOCATION_FACTOR) + 0.5
            enr_poev_seat_a_ema = (alpha * enr_poev_seat_a_adj) + ((1.0 - alpha) * enr_poev_seat_a_ema)
        return {
            "entity": "SeatAllocation",
            "metric": "capacity_pct",
            "ema": round(enr_poev_seat_a_ema, 4),
            "slope": round(enr_poev_seat_a_ema - enr_poev_seat_a_prev, 4),
        }

    def filter_seat_allocation_above_poev(self, min_capacity_pct: float = 19.0) -> List[EnrollmentPolicyEvaluatorSeatAllocationRecord]:
        """Return SeatAllocation records in policy_evaluator where capacity_pct_poev >= threshold."""
        return [r for r in self._enr_poev_seat_a_registry.values() if r.capacity_pct_poev >= min_capacity_pct]

    def export_seat_allocation_snapshot_poev(self) -> str:
        """Serialize SeatAllocation policy_evaluator registry state as JSON snapshot."""
        enr_poev_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_poev_stage,
                "capacity_pct": r.capacity_pct_poev,
                "score": r.compute_seat_allocation_score_poev(),
            }
            for r in self._enr_poev_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "policy_evaluator", "entity": "SeatAllocation", "rows": enr_poev_seat_a_rows}, indent=2)

@dataclass
class EnrollmentPolicyEvaluatorWaitlistQueueRecord:
    """Institutional Policy Evaluator record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_poev_stage: str = "ENROLLED"
    waitlist_rank_poev: float = 8.8
    enr_poev_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "poev", "waitlist_queue"])
    enr_poev_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_poev(self, weight: float = 1.3) -> float:
        """Evaluate poev weighted waitlist_rank score for WaitlistQueue."""
        enr_poev_waitli_raw = (self.waitlist_rank_poev * weight) + 3.8
        enr_poev_waitli_clamped = max(5.0, min(197.0, enr_poev_waitli_raw))
        return round(enr_poev_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue policy_evaluator invariants and waitlist_rank bounds [5.0, 197.0]."""
        enr_poev_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_poev_waitli_issues.append("ENR-poev-02: missing waitlist_queue_id")
        if self.waitlist_rank_poev < 5.0 or self.waitlist_rank_poev > 197.0:
            enr_poev_waitli_issues.append(f"ENR-poev-02: waitlist_rank={self.waitlist_rank_poev} outside [5.0, 197.0]")
        if self.enrollment_poev_stage not in ENR_POLICY_EVALUATOR_STATES:
            enr_poev_waitli_issues.append(f"ENR-poev-02: invalid stage {self.enrollment_poev_stage}")
        return len(enr_poev_waitli_issues) == 0, enr_poev_waitli_issues


class EnrollmentPolicyEvaluatorWaitlistQueueProcessor:
    """Institutional Policy Evaluator processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 197
    ENR_WAITLIST_QUEUE_FACTOR = 1.3

    def __init__(self):
        self._enr_poev_waitli_registry: Dict[str, EnrollmentPolicyEvaluatorWaitlistQueueRecord] = {}
        self._enr_poev_waitli_audit: List[str] = []

    def upsert_waitlist_queue_poev(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentPolicyEvaluatorWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in policy_evaluator."""
        enr_poev_waitli_rec = EnrollmentPolicyEvaluatorWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_poev_stage=stage,
            waitlist_rank_poev=float(value),
        )
        self._enr_poev_waitli_registry[rec_id] = enr_poev_waitli_rec
        self._enr_poev_waitli_audit.append(f"ENR:poev:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_poev_waitli_rec

    def quantiles_waitlist_queue_band(self, enr_poev_waitli_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WaitlistQueue waitlist_rank."""
        if not enr_poev_waitli_values:
            return {"entity": "WaitlistQueue", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_poev_waitli_sorted = sorted(round(v * self.ENR_WAITLIST_QUEUE_FACTOR + 3.8, 4) for v in enr_poev_waitli_values)
        enr_poev_waitli_k = len(enr_poev_waitli_sorted) - 1
        enr_poev_waitli_p25 = enr_poev_waitli_sorted[int(0.25 * enr_poev_waitli_k)]
        enr_poev_waitli_p50 = enr_poev_waitli_sorted[int(0.50 * enr_poev_waitli_k)]
        enr_poev_waitli_p90 = enr_poev_waitli_sorted[int(0.90 * enr_poev_waitli_k)]
        return {
            "entity": "WaitlistQueue",
            "metric": "waitlist_rank",
            "p25": enr_poev_waitli_p25,
            "p50": enr_poev_waitli_p50,
            "p90": enr_poev_waitli_p90,
        }

    def filter_waitlist_queue_above_poev(self, min_waitlist_rank: float = 8.5) -> List[EnrollmentPolicyEvaluatorWaitlistQueueRecord]:
        """Return WaitlistQueue records in policy_evaluator where waitlist_rank_poev >= threshold."""
        return [r for r in self._enr_poev_waitli_registry.values() if r.waitlist_rank_poev >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_poev(self) -> str:
        """Serialize WaitlistQueue policy_evaluator registry state as JSON snapshot."""
        enr_poev_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_poev_stage,
                "waitlist_rank": r.waitlist_rank_poev,
                "score": r.compute_waitlist_queue_score_poev(),
            }
            for r in self._enr_poev_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "policy_evaluator", "entity": "WaitlistQueue", "rows": enr_poev_waitli_rows}, indent=2)

@dataclass
class EnrollmentPolicyEvaluatorPrereqCheckRecord:
    """Institutional Policy Evaluator record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_poev_stage: str = "DEFERRED"
    drop_rate_poev: float = 18.4
    enr_poev_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "poev", "prereq_check"])
    enr_poev_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_poev(self, weight: float = 1.47) -> float:
        """Evaluate poev weighted drop_rate score for PrereqCheck."""
        enr_poev_prereq_raw = (self.drop_rate_poev * weight) + 2.4
        enr_poev_prereq_clamped = max(16.0, min(76.0, enr_poev_prereq_raw))
        return round(enr_poev_prereq_clamped, 4)

    def validate_prereq_check_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck policy_evaluator invariants and drop_rate bounds [16.0, 76.0]."""
        enr_poev_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_poev_prereq_issues.append("ENR-poev-03: missing prereq_check_id")
        if self.drop_rate_poev < 16.0 or self.drop_rate_poev > 76.0:
            enr_poev_prereq_issues.append(f"ENR-poev-03: drop_rate={self.drop_rate_poev} outside [16.0, 76.0]")
        if self.enrollment_poev_stage not in ENR_POLICY_EVALUATOR_STATES:
            enr_poev_prereq_issues.append(f"ENR-poev-03: invalid stage {self.enrollment_poev_stage}")
        return len(enr_poev_prereq_issues) == 0, enr_poev_prereq_issues


class EnrollmentPolicyEvaluatorPrereqCheckProcessor:
    """Institutional Policy Evaluator processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 76
    ENR_PREREQ_CHECK_FACTOR = 1.47

    def __init__(self):
        self._enr_poev_prereq_registry: Dict[str, EnrollmentPolicyEvaluatorPrereqCheckRecord] = {}
        self._enr_poev_prereq_audit: List[str] = []

    def upsert_prereq_check_poev(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentPolicyEvaluatorPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in policy_evaluator."""
        enr_poev_prereq_rec = EnrollmentPolicyEvaluatorPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_poev_stage=stage,
            drop_rate_poev=float(value),
        )
        self._enr_poev_prereq_registry[rec_id] = enr_poev_prereq_rec
        self._enr_poev_prereq_audit.append(f"ENR:poev:PrereqCheck:{rec_id}={value:.2f}")
        return enr_poev_prereq_rec

    def audit_prereq_check_drift(self, enr_poev_prereq_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PrereqCheck threshold drift and integrity digest."""
        enr_poev_prereq_breaches = [x for x in enr_poev_prereq_obs if x < 16.0 or x > 76.0]
        enr_poev_prereq_digest_src = f"ENR:poev:PrereqCheck:{len(enr_poev_prereq_obs)}:{len(enr_poev_prereq_breaches)}"
        enr_poev_prereq_digest = hashlib.sha256(enr_poev_prereq_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_poev_prereq_ratio = round(len(enr_poev_prereq_breaches) / float(len(enr_poev_prereq_obs)), 4) if enr_poev_prereq_obs else 0.0
        return {
            "entity": "PrereqCheck",
            "total": len(enr_poev_prereq_obs),
            "breaches": len(enr_poev_prereq_breaches),
            "breach_ratio": enr_poev_prereq_ratio,
            "digest": enr_poev_prereq_digest,
        }

    def filter_prereq_check_above_poev(self, min_drop_rate: float = 23.0) -> List[EnrollmentPolicyEvaluatorPrereqCheckRecord]:
        """Return PrereqCheck records in policy_evaluator where drop_rate_poev >= threshold."""
        return [r for r in self._enr_poev_prereq_registry.values() if r.drop_rate_poev >= min_drop_rate]

    def export_prereq_check_snapshot_poev(self) -> str:
        """Serialize PrereqCheck policy_evaluator registry state as JSON snapshot."""
        enr_poev_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_poev_stage,
                "drop_rate": r.drop_rate_poev,
                "score": r.compute_prereq_check_score_poev(),
            }
            for r in self._enr_poev_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "policy_evaluator", "entity": "PrereqCheck", "rows": enr_poev_prereq_rows}, indent=2)

@dataclass
class EnrollmentPolicyEvaluatorDropDeadlineRecord:
    """Institutional Policy Evaluator record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_poev_stage: str = "WITHDRAWN"
    seat_velocity_poev: float = 3.0
    enr_poev_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "poev", "drop_deadline"])
    enr_poev_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_poev(self, weight: float = 1.64) -> float:
        """Evaluate poev weighted seat_velocity score for DropDeadline."""
        enr_poev_drop_d_raw = (self.seat_velocity_poev * weight) + 1.0
        enr_poev_drop_d_clamped = max(2.0, min(105.0, enr_poev_drop_d_raw))
        return round(enr_poev_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline policy_evaluator invariants and seat_velocity bounds [2.0, 105.0]."""
        enr_poev_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_poev_drop_d_issues.append("ENR-poev-04: missing drop_deadline_id")
        if self.seat_velocity_poev < 2.0 or self.seat_velocity_poev > 105.0:
            enr_poev_drop_d_issues.append(f"ENR-poev-04: seat_velocity={self.seat_velocity_poev} outside [2.0, 105.0]")
        if self.enrollment_poev_stage not in ENR_POLICY_EVALUATOR_STATES:
            enr_poev_drop_d_issues.append(f"ENR-poev-04: invalid stage {self.enrollment_poev_stage}")
        return len(enr_poev_drop_d_issues) == 0, enr_poev_drop_d_issues


class EnrollmentPolicyEvaluatorDropDeadlineProcessor:
    """Institutional Policy Evaluator processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 105
    ENR_DROP_DEADLINE_FACTOR = 1.64

    def __init__(self):
        self._enr_poev_drop_d_registry: Dict[str, EnrollmentPolicyEvaluatorDropDeadlineRecord] = {}
        self._enr_poev_drop_d_audit: List[str] = []

    def upsert_drop_deadline_poev(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentPolicyEvaluatorDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in policy_evaluator."""
        enr_poev_drop_d_rec = EnrollmentPolicyEvaluatorDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_poev_stage=stage,
            seat_velocity_poev=float(value),
        )
        self._enr_poev_drop_d_registry[rec_id] = enr_poev_drop_d_rec
        self._enr_poev_drop_d_audit.append(f"ENR:poev:DropDeadline:{rec_id}={value:.2f}")
        return enr_poev_drop_d_rec

    def entropy_drop_deadline_buckets(self, enr_poev_drop_d_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for DropDeadline."""
        if not enr_poev_drop_d_points:
            return {"entity": "DropDeadline", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        enr_poev_drop_d_lo, enr_poev_drop_d_hi = min(enr_poev_drop_d_points), max(enr_poev_drop_d_points)
        enr_poev_drop_d_span = (enr_poev_drop_d_hi - enr_poev_drop_d_lo) or 1.0
        enr_poev_drop_d_hist = [0] * bins
        for enr_poev_drop_d_p in enr_poev_drop_d_points:
            enr_poev_drop_d_bi = min(bins - 1, int(((enr_poev_drop_d_p - enr_poev_drop_d_lo) / enr_poev_drop_d_span) * bins))
            enr_poev_drop_d_hist[enr_poev_drop_d_bi] += 1
        enr_poev_drop_d_tot = float(len(enr_poev_drop_d_points))
        enr_poev_drop_d_ent = -sum((c / enr_poev_drop_d_tot) * math.log2(c / enr_poev_drop_d_tot) for c in enr_poev_drop_d_hist if c > 0)
        return {
            "entity": "DropDeadline",
            "bins": enr_poev_drop_d_hist,
            "entropy": round(enr_poev_drop_d_ent, 4),
        }

    def filter_drop_deadline_above_poev(self, min_seat_velocity: float = 12.5) -> List[EnrollmentPolicyEvaluatorDropDeadlineRecord]:
        """Return DropDeadline records in policy_evaluator where seat_velocity_poev >= threshold."""
        return [r for r in self._enr_poev_drop_d_registry.values() if r.seat_velocity_poev >= min_seat_velocity]

    def export_drop_deadline_snapshot_poev(self) -> str:
        """Serialize DropDeadline policy_evaluator registry state as JSON snapshot."""
        enr_poev_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_poev_stage,
                "seat_velocity": r.seat_velocity_poev,
                "score": r.compute_drop_deadline_score_poev(),
            }
            for r in self._enr_poev_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "policy_evaluator", "entity": "DropDeadline", "rows": enr_poev_drop_d_rows}, indent=2)

@dataclass
class EnrollmentPolicyEvaluatorCohortRosterRecord:
    """Institutional Policy Evaluator record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_poev_stage: str = "WAITLISTED"
    capacity_pct_poev: float = 17.3
    enr_poev_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "poev", "cohort_roster"])
    enr_poev_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_poev(self, weight: float = 1.81) -> float:
        """Evaluate poev weighted capacity_pct score for CohortRoster."""
        enr_poev_cohort_raw = (self.capacity_pct_poev * weight) + 4.3
        enr_poev_cohort_clamped = max(13.0, min(134.0, enr_poev_cohort_raw))
        return round(enr_poev_cohort_clamped, 4)

    def validate_cohort_roster_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster policy_evaluator invariants and capacity_pct bounds [13.0, 134.0]."""
        enr_poev_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_poev_cohort_issues.append("ENR-poev-05: missing cohort_roster_id")
        if self.capacity_pct_poev < 13.0 or self.capacity_pct_poev > 134.0:
            enr_poev_cohort_issues.append(f"ENR-poev-05: capacity_pct={self.capacity_pct_poev} outside [13.0, 134.0]")
        if self.enrollment_poev_stage not in ENR_POLICY_EVALUATOR_STATES:
            enr_poev_cohort_issues.append(f"ENR-poev-05: invalid stage {self.enrollment_poev_stage}")
        return len(enr_poev_cohort_issues) == 0, enr_poev_cohort_issues


class EnrollmentPolicyEvaluatorCohortRosterProcessor:
    """Institutional Policy Evaluator processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 134
    ENR_COHORT_ROSTER_FACTOR = 1.81

    def __init__(self):
        self._enr_poev_cohort_registry: Dict[str, EnrollmentPolicyEvaluatorCohortRosterRecord] = {}
        self._enr_poev_cohort_audit: List[str] = []

    def upsert_cohort_roster_poev(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentPolicyEvaluatorCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in policy_evaluator."""
        enr_poev_cohort_rec = EnrollmentPolicyEvaluatorCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_poev_stage=stage,
            capacity_pct_poev=float(value),
        )
        self._enr_poev_cohort_registry[rec_id] = enr_poev_cohort_rec
        self._enr_poev_cohort_audit.append(f"ENR:poev:CohortRoster:{rec_id}={value:.2f}")
        return enr_poev_cohort_rec

    def evaluate_cohort_roster_cohort(self, enr_poev_cohort_samples: List[float]) -> Dict[str, Any]:
        """Compute CohortRoster cohort dispersion and z-score outlier count."""
        if not enr_poev_cohort_samples:
            return {"entity": "CohortRoster", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        enr_poev_cohort_scaled = [round((v * self.ENR_COHORT_ROSTER_FACTOR) + 4.3, 4) for v in enr_poev_cohort_samples]
        enr_poev_cohort_n = len(enr_poev_cohort_scaled)
        enr_poev_cohort_mean = sum(enr_poev_cohort_scaled) / float(enr_poev_cohort_n)
        enr_poev_cohort_var = sum((x - enr_poev_cohort_mean) ** 2 for x in enr_poev_cohort_scaled) / float(enr_poev_cohort_n)
        enr_poev_cohort_std = math.sqrt(enr_poev_cohort_var) or 1e-6
        enr_poev_cohort_outliers = sum(1 for x in enr_poev_cohort_scaled if abs(x - enr_poev_cohort_mean) > 2.0 * enr_poev_cohort_std)
        return {
            "entity": "CohortRoster",
            "metric": "capacity_pct",
            "count": enr_poev_cohort_n,
            "mean": round(enr_poev_cohort_mean, 4),
            "std_dev": round(enr_poev_cohort_std, 4),
            "outliers": enr_poev_cohort_outliers,
        }

    def filter_cohort_roster_above_poev(self, min_capacity_pct: float = 27.0) -> List[EnrollmentPolicyEvaluatorCohortRosterRecord]:
        """Return CohortRoster records in policy_evaluator where capacity_pct_poev >= threshold."""
        return [r for r in self._enr_poev_cohort_registry.values() if r.capacity_pct_poev >= min_capacity_pct]

    def export_cohort_roster_snapshot_poev(self) -> str:
        """Serialize CohortRoster policy_evaluator registry state as JSON snapshot."""
        enr_poev_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_poev_stage,
                "capacity_pct": r.capacity_pct_poev,
                "score": r.compute_cohort_roster_score_poev(),
            }
            for r in self._enr_poev_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "policy_evaluator", "entity": "CohortRoster", "rows": enr_poev_cohort_rows}, indent=2)

@dataclass
class EnrollmentPolicyEvaluatorOverrideTokenRecord:
    """Institutional Policy Evaluator record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_poev_stage: str = "ENROLLED"
    waitlist_rank_poev: float = 26.9
    enr_poev_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "poev", "override_token"])
    enr_poev_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_poev(self, weight: float = 1.13) -> float:
        """Evaluate poev weighted waitlist_rank score for OverrideToken."""
        enr_poev_overri_raw = (self.waitlist_rank_poev * weight) + 2.9
        enr_poev_overri_clamped = max(24.0, min(163.0, enr_poev_overri_raw))
        return round(enr_poev_overri_clamped, 4)

    def validate_override_token_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken policy_evaluator invariants and waitlist_rank bounds [24.0, 163.0]."""
        enr_poev_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_poev_overri_issues.append("ENR-poev-06: missing override_token_id")
        if self.waitlist_rank_poev < 24.0 or self.waitlist_rank_poev > 163.0:
            enr_poev_overri_issues.append(f"ENR-poev-06: waitlist_rank={self.waitlist_rank_poev} outside [24.0, 163.0]")
        if self.enrollment_poev_stage not in ENR_POLICY_EVALUATOR_STATES:
            enr_poev_overri_issues.append(f"ENR-poev-06: invalid stage {self.enrollment_poev_stage}")
        return len(enr_poev_overri_issues) == 0, enr_poev_overri_issues


class EnrollmentPolicyEvaluatorOverrideTokenProcessor:
    """Institutional Policy Evaluator processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 163
    ENR_OVERRIDE_TOKEN_FACTOR = 1.13

    def __init__(self):
        self._enr_poev_overri_registry: Dict[str, EnrollmentPolicyEvaluatorOverrideTokenRecord] = {}
        self._enr_poev_overri_audit: List[str] = []

    def upsert_override_token_poev(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentPolicyEvaluatorOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in policy_evaluator."""
        enr_poev_overri_rec = EnrollmentPolicyEvaluatorOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_poev_stage=stage,
            waitlist_rank_poev=float(value),
        )
        self._enr_poev_overri_registry[rec_id] = enr_poev_overri_rec
        self._enr_poev_overri_audit.append(f"ENR:poev:OverrideToken:{rec_id}={value:.2f}")
        return enr_poev_overri_rec

    def smooth_override_token_series(self, enr_poev_overri_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over OverrideToken waitlist_rank time series."""
        if not enr_poev_overri_series:
            return {"entity": "OverrideToken", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        enr_poev_overri_ema = enr_poev_overri_series[0] * self.ENR_OVERRIDE_TOKEN_FACTOR
        enr_poev_overri_prev = enr_poev_overri_ema
        for enr_poev_overri_pt in enr_poev_overri_series[1:]:
            enr_poev_overri_prev = enr_poev_overri_ema
            enr_poev_overri_adj = (enr_poev_overri_pt * self.ENR_OVERRIDE_TOKEN_FACTOR) + 2.9
            enr_poev_overri_ema = (alpha * enr_poev_overri_adj) + ((1.0 - alpha) * enr_poev_overri_ema)
        return {
            "entity": "OverrideToken",
            "metric": "waitlist_rank",
            "ema": round(enr_poev_overri_ema, 4),
            "slope": round(enr_poev_overri_ema - enr_poev_overri_prev, 4),
        }

    def filter_override_token_above_poev(self, min_waitlist_rank: float = 41.5) -> List[EnrollmentPolicyEvaluatorOverrideTokenRecord]:
        """Return OverrideToken records in policy_evaluator where waitlist_rank_poev >= threshold."""
        return [r for r in self._enr_poev_overri_registry.values() if r.waitlist_rank_poev >= min_waitlist_rank]

    def export_override_token_snapshot_poev(self) -> str:
        """Serialize OverrideToken policy_evaluator registry state as JSON snapshot."""
        enr_poev_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_poev_stage,
                "waitlist_rank": r.waitlist_rank_poev,
                "score": r.compute_override_token_score_poev(),
            }
            for r in self._enr_poev_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "policy_evaluator", "entity": "OverrideToken", "rows": enr_poev_overri_rows}, indent=2)
