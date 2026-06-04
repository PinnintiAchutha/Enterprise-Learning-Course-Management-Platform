"""Enterprise LMS Enrollment: Business Intelligence Data Connector.

Domain Code: ENR | Module: enrollment.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_BI_CONNECTOR_VERSION = "2.6.7"
ENR_BI_CONNECTOR_SEED = 317
ENR_BI_CONNECTOR_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_BI_CONNECTOR_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentBiConnectorDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.42
    waitlist_rank: float = 1.85
    drop_rate: float = 57.0
    seat_velocity: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_bi_connector_317"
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

class EnrollmentBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Enrollment (ENR)."""

    def __init__(self, capacity: int = 417):
        self.capacity = capacity
        self._enrollment_bi_connector_items: Dict[str, EnrollmentBiConnectorDescriptor] = {}
        self._enrollment_bi_connector_events: List[str] = []

    def register_seat_allocation_enr(self, item: EnrollmentBiConnectorDescriptor) -> EnrollmentBiConnectorDescriptor:
        """Register SeatAllocation descriptor inside Enrollment bi_connector."""
        uid = item.enrollment_uid
        self._enrollment_bi_connector_items[uid] = item
        self._enrollment_bi_connector_events.append(f"ENR:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_waitlist_queue_enr(self) -> Dict[str, Any]:
        """Summarize capacity_pct and waitlist_rank across registered WaitlistQueue records."""
        items = list(self._enrollment_bi_connector_items.values())
        if not items:
            return {"domain": "enrollment", "archetype": "bi_connector", "count": 0, "capacity_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "capacity_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "waitlist_rank", 0.0) for it in items) / len(items)
        return {
            "domain": "enrollment",
            "archetype": "bi_connector",
            "count": len(items),
            "capacity_pct_avg": round(avg_m0, 4),
            "waitlist_rank_avg": round(avg_m1, 4),
        }

@dataclass
class EnrollmentBiConnectorSeatAllocationRecord:
    """Business Intelligence Data Connector record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_bico_stage: str = "WAITLISTED"
    capacity_pct_bico: float = 19.1
    enr_bico_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "bico", "seat_allocation"])
    enr_bico_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_bico(self, weight: float = 1.62) -> float:
        """Evaluate bico weighted capacity_pct score for SeatAllocation."""
        enr_bico_seat_a_raw = (self.capacity_pct_bico * weight) + 1.1
        enr_bico_seat_a_clamped = max(18.0, min(67.0, enr_bico_seat_a_raw))
        return round(enr_bico_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation bi_connector invariants and capacity_pct bounds [18.0, 67.0]."""
        enr_bico_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_bico_seat_a_issues.append("ENR-bico-01: missing seat_allocation_id")
        if self.capacity_pct_bico < 18.0 or self.capacity_pct_bico > 67.0:
            enr_bico_seat_a_issues.append(f"ENR-bico-01: capacity_pct={self.capacity_pct_bico} outside [18.0, 67.0]")
        if self.enrollment_bico_stage not in ENR_BI_CONNECTOR_STATES:
            enr_bico_seat_a_issues.append(f"ENR-bico-01: invalid stage {self.enrollment_bico_stage}")
        return len(enr_bico_seat_a_issues) == 0, enr_bico_seat_a_issues


class EnrollmentBiConnectorSeatAllocationProcessor:
    """Business Intelligence Data Connector processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 67
    ENR_SEAT_ALLOCATION_FACTOR = 1.62

    def __init__(self):
        self._enr_bico_seat_a_registry: Dict[str, EnrollmentBiConnectorSeatAllocationRecord] = {}
        self._enr_bico_seat_a_audit: List[str] = []

    def upsert_seat_allocation_bico(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentBiConnectorSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in bi_connector."""
        enr_bico_seat_a_rec = EnrollmentBiConnectorSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_bico_stage=stage,
            capacity_pct_bico=float(value),
        )
        self._enr_bico_seat_a_registry[rec_id] = enr_bico_seat_a_rec
        self._enr_bico_seat_a_audit.append(f"ENR:bico:SeatAllocation:{rec_id}={value:.2f}")
        return enr_bico_seat_a_rec

    def audit_seat_allocation_drift(self, enr_bico_seat_a_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SeatAllocation threshold drift and integrity digest."""
        enr_bico_seat_a_breaches = [x for x in enr_bico_seat_a_obs if x < 18.0 or x > 67.0]
        enr_bico_seat_a_digest_src = f"ENR:bico:SeatAllocation:{len(enr_bico_seat_a_obs)}:{len(enr_bico_seat_a_breaches)}"
        enr_bico_seat_a_digest = hashlib.sha256(enr_bico_seat_a_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_bico_seat_a_ratio = round(len(enr_bico_seat_a_breaches) / float(len(enr_bico_seat_a_obs)), 4) if enr_bico_seat_a_obs else 0.0
        return {
            "entity": "SeatAllocation",
            "total": len(enr_bico_seat_a_obs),
            "breaches": len(enr_bico_seat_a_breaches),
            "breach_ratio": enr_bico_seat_a_ratio,
            "digest": enr_bico_seat_a_digest,
        }

    def filter_seat_allocation_above_bico(self, min_capacity_pct: float = 18.0) -> List[EnrollmentBiConnectorSeatAllocationRecord]:
        """Return SeatAllocation records in bi_connector where capacity_pct_bico >= threshold."""
        return [r for r in self._enr_bico_seat_a_registry.values() if r.capacity_pct_bico >= min_capacity_pct]

    def export_seat_allocation_snapshot_bico(self) -> str:
        """Serialize SeatAllocation bi_connector registry state as JSON snapshot."""
        enr_bico_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_bico_stage,
                "capacity_pct": r.capacity_pct_bico,
                "score": r.compute_seat_allocation_score_bico(),
            }
            for r in self._enr_bico_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "bi_connector", "entity": "SeatAllocation", "rows": enr_bico_seat_a_rows}, indent=2)

@dataclass
class EnrollmentBiConnectorWaitlistQueueRecord:
    """Business Intelligence Data Connector record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_bico_stage: str = "ENROLLED"
    waitlist_rank_bico: float = 8.6
    enr_bico_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "bico", "waitlist_queue"])
    enr_bico_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_bico(self, weight: float = 1.79) -> float:
        """Evaluate bico weighted waitlist_rank score for WaitlistQueue."""
        enr_bico_waitli_raw = (self.waitlist_rank_bico * weight) + 4.6
        enr_bico_waitli_clamped = max(4.0, min(96.0, enr_bico_waitli_raw))
        return round(enr_bico_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue bi_connector invariants and waitlist_rank bounds [4.0, 96.0]."""
        enr_bico_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_bico_waitli_issues.append("ENR-bico-02: missing waitlist_queue_id")
        if self.waitlist_rank_bico < 4.0 or self.waitlist_rank_bico > 96.0:
            enr_bico_waitli_issues.append(f"ENR-bico-02: waitlist_rank={self.waitlist_rank_bico} outside [4.0, 96.0]")
        if self.enrollment_bico_stage not in ENR_BI_CONNECTOR_STATES:
            enr_bico_waitli_issues.append(f"ENR-bico-02: invalid stage {self.enrollment_bico_stage}")
        return len(enr_bico_waitli_issues) == 0, enr_bico_waitli_issues


class EnrollmentBiConnectorWaitlistQueueProcessor:
    """Business Intelligence Data Connector processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 96
    ENR_WAITLIST_QUEUE_FACTOR = 1.79

    def __init__(self):
        self._enr_bico_waitli_registry: Dict[str, EnrollmentBiConnectorWaitlistQueueRecord] = {}
        self._enr_bico_waitli_audit: List[str] = []

    def upsert_waitlist_queue_bico(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentBiConnectorWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in bi_connector."""
        enr_bico_waitli_rec = EnrollmentBiConnectorWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_bico_stage=stage,
            waitlist_rank_bico=float(value),
        )
        self._enr_bico_waitli_registry[rec_id] = enr_bico_waitli_rec
        self._enr_bico_waitli_audit.append(f"ENR:bico:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_bico_waitli_rec

    def entropy_waitlist_queue_buckets(self, enr_bico_waitli_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for WaitlistQueue."""
        if not enr_bico_waitli_points:
            return {"entity": "WaitlistQueue", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        enr_bico_waitli_lo, enr_bico_waitli_hi = min(enr_bico_waitli_points), max(enr_bico_waitli_points)
        enr_bico_waitli_span = (enr_bico_waitli_hi - enr_bico_waitli_lo) or 1.0
        enr_bico_waitli_hist = [0] * bins
        for enr_bico_waitli_p in enr_bico_waitli_points:
            enr_bico_waitli_bi = min(bins - 1, int(((enr_bico_waitli_p - enr_bico_waitli_lo) / enr_bico_waitli_span) * bins))
            enr_bico_waitli_hist[enr_bico_waitli_bi] += 1
        enr_bico_waitli_tot = float(len(enr_bico_waitli_points))
        enr_bico_waitli_ent = -sum((c / enr_bico_waitli_tot) * math.log2(c / enr_bico_waitli_tot) for c in enr_bico_waitli_hist if c > 0)
        return {
            "entity": "WaitlistQueue",
            "bins": enr_bico_waitli_hist,
            "entropy": round(enr_bico_waitli_ent, 4),
        }

    def filter_waitlist_queue_above_bico(self, min_waitlist_rank: float = 7.5) -> List[EnrollmentBiConnectorWaitlistQueueRecord]:
        """Return WaitlistQueue records in bi_connector where waitlist_rank_bico >= threshold."""
        return [r for r in self._enr_bico_waitli_registry.values() if r.waitlist_rank_bico >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_bico(self) -> str:
        """Serialize WaitlistQueue bi_connector registry state as JSON snapshot."""
        enr_bico_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_bico_stage,
                "waitlist_rank": r.waitlist_rank_bico,
                "score": r.compute_waitlist_queue_score_bico(),
            }
            for r in self._enr_bico_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "bi_connector", "entity": "WaitlistQueue", "rows": enr_bico_waitli_rows}, indent=2)

@dataclass
class EnrollmentBiConnectorPrereqCheckRecord:
    """Business Intelligence Data Connector record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_bico_stage: str = "DEFERRED"
    drop_rate_bico: float = 18.4
    enr_bico_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "bico", "prereq_check"])
    enr_bico_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_bico(self, weight: float = 1.11) -> float:
        """Evaluate bico weighted drop_rate score for PrereqCheck."""
        enr_bico_prereq_raw = (self.drop_rate_bico * weight) + 3.4
        enr_bico_prereq_clamped = max(15.0, min(125.0, enr_bico_prereq_raw))
        return round(enr_bico_prereq_clamped, 4)

    def validate_prereq_check_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck bi_connector invariants and drop_rate bounds [15.0, 125.0]."""
        enr_bico_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_bico_prereq_issues.append("ENR-bico-03: missing prereq_check_id")
        if self.drop_rate_bico < 15.0 or self.drop_rate_bico > 125.0:
            enr_bico_prereq_issues.append(f"ENR-bico-03: drop_rate={self.drop_rate_bico} outside [15.0, 125.0]")
        if self.enrollment_bico_stage not in ENR_BI_CONNECTOR_STATES:
            enr_bico_prereq_issues.append(f"ENR-bico-03: invalid stage {self.enrollment_bico_stage}")
        return len(enr_bico_prereq_issues) == 0, enr_bico_prereq_issues


class EnrollmentBiConnectorPrereqCheckProcessor:
    """Business Intelligence Data Connector processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 125
    ENR_PREREQ_CHECK_FACTOR = 1.11

    def __init__(self):
        self._enr_bico_prereq_registry: Dict[str, EnrollmentBiConnectorPrereqCheckRecord] = {}
        self._enr_bico_prereq_audit: List[str] = []

    def upsert_prereq_check_bico(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentBiConnectorPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in bi_connector."""
        enr_bico_prereq_rec = EnrollmentBiConnectorPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_bico_stage=stage,
            drop_rate_bico=float(value),
        )
        self._enr_bico_prereq_registry[rec_id] = enr_bico_prereq_rec
        self._enr_bico_prereq_audit.append(f"ENR:bico:PrereqCheck:{rec_id}={value:.2f}")
        return enr_bico_prereq_rec

    def evaluate_prereq_check_cohort(self, enr_bico_prereq_samples: List[float]) -> Dict[str, Any]:
        """Compute PrereqCheck cohort dispersion and z-score outlier count."""
        if not enr_bico_prereq_samples:
            return {"entity": "PrereqCheck", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        enr_bico_prereq_scaled = [round((v * self.ENR_PREREQ_CHECK_FACTOR) + 3.4, 4) for v in enr_bico_prereq_samples]
        enr_bico_prereq_n = len(enr_bico_prereq_scaled)
        enr_bico_prereq_mean = sum(enr_bico_prereq_scaled) / float(enr_bico_prereq_n)
        enr_bico_prereq_var = sum((x - enr_bico_prereq_mean) ** 2 for x in enr_bico_prereq_scaled) / float(enr_bico_prereq_n)
        enr_bico_prereq_std = math.sqrt(enr_bico_prereq_var) or 1e-6
        enr_bico_prereq_outliers = sum(1 for x in enr_bico_prereq_scaled if abs(x - enr_bico_prereq_mean) > 2.0 * enr_bico_prereq_std)
        return {
            "entity": "PrereqCheck",
            "metric": "drop_rate",
            "count": enr_bico_prereq_n,
            "mean": round(enr_bico_prereq_mean, 4),
            "std_dev": round(enr_bico_prereq_std, 4),
            "outliers": enr_bico_prereq_outliers,
        }

    def filter_prereq_check_above_bico(self, min_drop_rate: float = 22.0) -> List[EnrollmentBiConnectorPrereqCheckRecord]:
        """Return PrereqCheck records in bi_connector where drop_rate_bico >= threshold."""
        return [r for r in self._enr_bico_prereq_registry.values() if r.drop_rate_bico >= min_drop_rate]

    def export_prereq_check_snapshot_bico(self) -> str:
        """Serialize PrereqCheck bi_connector registry state as JSON snapshot."""
        enr_bico_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_bico_stage,
                "drop_rate": r.drop_rate_bico,
                "score": r.compute_prereq_check_score_bico(),
            }
            for r in self._enr_bico_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "bi_connector", "entity": "PrereqCheck", "rows": enr_bico_prereq_rows}, indent=2)

@dataclass
class EnrollmentBiConnectorDropDeadlineRecord:
    """Business Intelligence Data Connector record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_bico_stage: str = "WITHDRAWN"
    seat_velocity_bico: float = 3.2
    enr_bico_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "bico", "drop_deadline"])
    enr_bico_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_bico(self, weight: float = 1.28) -> float:
        """Evaluate bico weighted seat_velocity score for DropDeadline."""
        enr_bico_drop_d_raw = (self.seat_velocity_bico * weight) + 2.2
        enr_bico_drop_d_clamped = max(1.0, min(154.0, enr_bico_drop_d_raw))
        return round(enr_bico_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline bi_connector invariants and seat_velocity bounds [1.0, 154.0]."""
        enr_bico_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_bico_drop_d_issues.append("ENR-bico-04: missing drop_deadline_id")
        if self.seat_velocity_bico < 1.0 or self.seat_velocity_bico > 154.0:
            enr_bico_drop_d_issues.append(f"ENR-bico-04: seat_velocity={self.seat_velocity_bico} outside [1.0, 154.0]")
        if self.enrollment_bico_stage not in ENR_BI_CONNECTOR_STATES:
            enr_bico_drop_d_issues.append(f"ENR-bico-04: invalid stage {self.enrollment_bico_stage}")
        return len(enr_bico_drop_d_issues) == 0, enr_bico_drop_d_issues


class EnrollmentBiConnectorDropDeadlineProcessor:
    """Business Intelligence Data Connector processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 154
    ENR_DROP_DEADLINE_FACTOR = 1.28

    def __init__(self):
        self._enr_bico_drop_d_registry: Dict[str, EnrollmentBiConnectorDropDeadlineRecord] = {}
        self._enr_bico_drop_d_audit: List[str] = []

    def upsert_drop_deadline_bico(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentBiConnectorDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in bi_connector."""
        enr_bico_drop_d_rec = EnrollmentBiConnectorDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_bico_stage=stage,
            seat_velocity_bico=float(value),
        )
        self._enr_bico_drop_d_registry[rec_id] = enr_bico_drop_d_rec
        self._enr_bico_drop_d_audit.append(f"ENR:bico:DropDeadline:{rec_id}={value:.2f}")
        return enr_bico_drop_d_rec

    def smooth_drop_deadline_series(self, enr_bico_drop_d_series: List[float], alpha: float = 0.35) -> Dict[str, Any]:
        """Apply exponential smoothing over DropDeadline seat_velocity time series."""
        if not enr_bico_drop_d_series:
            return {"entity": "DropDeadline", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        enr_bico_drop_d_ema = enr_bico_drop_d_series[0] * self.ENR_DROP_DEADLINE_FACTOR
        enr_bico_drop_d_prev = enr_bico_drop_d_ema
        for enr_bico_drop_d_pt in enr_bico_drop_d_series[1:]:
            enr_bico_drop_d_prev = enr_bico_drop_d_ema
            enr_bico_drop_d_adj = (enr_bico_drop_d_pt * self.ENR_DROP_DEADLINE_FACTOR) + 2.2
            enr_bico_drop_d_ema = (alpha * enr_bico_drop_d_adj) + ((1.0 - alpha) * enr_bico_drop_d_ema)
        return {
            "entity": "DropDeadline",
            "metric": "seat_velocity",
            "ema": round(enr_bico_drop_d_ema, 4),
            "slope": round(enr_bico_drop_d_ema - enr_bico_drop_d_prev, 4),
        }

    def filter_drop_deadline_above_bico(self, min_seat_velocity: float = 11.5) -> List[EnrollmentBiConnectorDropDeadlineRecord]:
        """Return DropDeadline records in bi_connector where seat_velocity_bico >= threshold."""
        return [r for r in self._enr_bico_drop_d_registry.values() if r.seat_velocity_bico >= min_seat_velocity]

    def export_drop_deadline_snapshot_bico(self) -> str:
        """Serialize DropDeadline bi_connector registry state as JSON snapshot."""
        enr_bico_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_bico_stage,
                "seat_velocity": r.seat_velocity_bico,
                "score": r.compute_drop_deadline_score_bico(),
            }
            for r in self._enr_bico_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "bi_connector", "entity": "DropDeadline", "rows": enr_bico_drop_d_rows}, indent=2)

@dataclass
class EnrollmentBiConnectorCohortRosterRecord:
    """Business Intelligence Data Connector record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_bico_stage: str = "WAITLISTED"
    capacity_pct_bico: float = 13.0
    enr_bico_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "bico", "cohort_roster"])
    enr_bico_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_bico(self, weight: float = 1.45) -> float:
        """Evaluate bico weighted capacity_pct score for CohortRoster."""
        enr_bico_cohort_raw = (self.capacity_pct_bico * weight) + 1.0
        enr_bico_cohort_clamped = max(12.0, min(183.0, enr_bico_cohort_raw))
        return round(enr_bico_cohort_clamped, 4)

    def validate_cohort_roster_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster bi_connector invariants and capacity_pct bounds [12.0, 183.0]."""
        enr_bico_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_bico_cohort_issues.append("ENR-bico-05: missing cohort_roster_id")
        if self.capacity_pct_bico < 12.0 or self.capacity_pct_bico > 183.0:
            enr_bico_cohort_issues.append(f"ENR-bico-05: capacity_pct={self.capacity_pct_bico} outside [12.0, 183.0]")
        if self.enrollment_bico_stage not in ENR_BI_CONNECTOR_STATES:
            enr_bico_cohort_issues.append(f"ENR-bico-05: invalid stage {self.enrollment_bico_stage}")
        return len(enr_bico_cohort_issues) == 0, enr_bico_cohort_issues


class EnrollmentBiConnectorCohortRosterProcessor:
    """Business Intelligence Data Connector processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 183
    ENR_COHORT_ROSTER_FACTOR = 1.45

    def __init__(self):
        self._enr_bico_cohort_registry: Dict[str, EnrollmentBiConnectorCohortRosterRecord] = {}
        self._enr_bico_cohort_audit: List[str] = []

    def upsert_cohort_roster_bico(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentBiConnectorCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in bi_connector."""
        enr_bico_cohort_rec = EnrollmentBiConnectorCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_bico_stage=stage,
            capacity_pct_bico=float(value),
        )
        self._enr_bico_cohort_registry[rec_id] = enr_bico_cohort_rec
        self._enr_bico_cohort_audit.append(f"ENR:bico:CohortRoster:{rec_id}={value:.2f}")
        return enr_bico_cohort_rec

    def quantiles_cohort_roster_band(self, enr_bico_cohort_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CohortRoster capacity_pct."""
        if not enr_bico_cohort_values:
            return {"entity": "CohortRoster", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_bico_cohort_sorted = sorted(round(v * self.ENR_COHORT_ROSTER_FACTOR + 1.0, 4) for v in enr_bico_cohort_values)
        enr_bico_cohort_k = len(enr_bico_cohort_sorted) - 1
        enr_bico_cohort_p25 = enr_bico_cohort_sorted[int(0.25 * enr_bico_cohort_k)]
        enr_bico_cohort_p50 = enr_bico_cohort_sorted[int(0.50 * enr_bico_cohort_k)]
        enr_bico_cohort_p90 = enr_bico_cohort_sorted[int(0.90 * enr_bico_cohort_k)]
        return {
            "entity": "CohortRoster",
            "metric": "capacity_pct",
            "p25": enr_bico_cohort_p25,
            "p50": enr_bico_cohort_p50,
            "p90": enr_bico_cohort_p90,
        }

    def filter_cohort_roster_above_bico(self, min_capacity_pct: float = 26.0) -> List[EnrollmentBiConnectorCohortRosterRecord]:
        """Return CohortRoster records in bi_connector where capacity_pct_bico >= threshold."""
        return [r for r in self._enr_bico_cohort_registry.values() if r.capacity_pct_bico >= min_capacity_pct]

    def export_cohort_roster_snapshot_bico(self) -> str:
        """Serialize CohortRoster bi_connector registry state as JSON snapshot."""
        enr_bico_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_bico_stage,
                "capacity_pct": r.capacity_pct_bico,
                "score": r.compute_cohort_roster_score_bico(),
            }
            for r in self._enr_bico_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "bi_connector", "entity": "CohortRoster", "rows": enr_bico_cohort_rows}, indent=2)

@dataclass
class EnrollmentBiConnectorOverrideTokenRecord:
    """Business Intelligence Data Connector record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_bico_stage: str = "ENROLLED"
    waitlist_rank_bico: float = 27.5
    enr_bico_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "bico", "override_token"])
    enr_bico_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_bico(self, weight: float = 1.62) -> float:
        """Evaluate bico weighted waitlist_rank score for OverrideToken."""
        enr_bico_overri_raw = (self.waitlist_rank_bico * weight) + 4.5
        enr_bico_overri_clamped = max(23.0, min(62.0, enr_bico_overri_raw))
        return round(enr_bico_overri_clamped, 4)

    def validate_override_token_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken bi_connector invariants and waitlist_rank bounds [23.0, 62.0]."""
        enr_bico_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_bico_overri_issues.append("ENR-bico-06: missing override_token_id")
        if self.waitlist_rank_bico < 23.0 or self.waitlist_rank_bico > 62.0:
            enr_bico_overri_issues.append(f"ENR-bico-06: waitlist_rank={self.waitlist_rank_bico} outside [23.0, 62.0]")
        if self.enrollment_bico_stage not in ENR_BI_CONNECTOR_STATES:
            enr_bico_overri_issues.append(f"ENR-bico-06: invalid stage {self.enrollment_bico_stage}")
        return len(enr_bico_overri_issues) == 0, enr_bico_overri_issues


class EnrollmentBiConnectorOverrideTokenProcessor:
    """Business Intelligence Data Connector processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 62
    ENR_OVERRIDE_TOKEN_FACTOR = 1.62

    def __init__(self):
        self._enr_bico_overri_registry: Dict[str, EnrollmentBiConnectorOverrideTokenRecord] = {}
        self._enr_bico_overri_audit: List[str] = []

    def upsert_override_token_bico(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentBiConnectorOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in bi_connector."""
        enr_bico_overri_rec = EnrollmentBiConnectorOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_bico_stage=stage,
            waitlist_rank_bico=float(value),
        )
        self._enr_bico_overri_registry[rec_id] = enr_bico_overri_rec
        self._enr_bico_overri_audit.append(f"ENR:bico:OverrideToken:{rec_id}={value:.2f}")
        return enr_bico_overri_rec

    def audit_override_token_drift(self, enr_bico_overri_obs: List[float]) -> Dict[str, Any]:
        """Evaluate OverrideToken threshold drift and integrity digest."""
        enr_bico_overri_breaches = [x for x in enr_bico_overri_obs if x < 23.0 or x > 62.0]
        enr_bico_overri_digest_src = f"ENR:bico:OverrideToken:{len(enr_bico_overri_obs)}:{len(enr_bico_overri_breaches)}"
        enr_bico_overri_digest = hashlib.sha256(enr_bico_overri_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_bico_overri_ratio = round(len(enr_bico_overri_breaches) / float(len(enr_bico_overri_obs)), 4) if enr_bico_overri_obs else 0.0
        return {
            "entity": "OverrideToken",
            "total": len(enr_bico_overri_obs),
            "breaches": len(enr_bico_overri_breaches),
            "breach_ratio": enr_bico_overri_ratio,
            "digest": enr_bico_overri_digest,
        }

    def filter_override_token_above_bico(self, min_waitlist_rank: float = 40.5) -> List[EnrollmentBiConnectorOverrideTokenRecord]:
        """Return OverrideToken records in bi_connector where waitlist_rank_bico >= threshold."""
        return [r for r in self._enr_bico_overri_registry.values() if r.waitlist_rank_bico >= min_waitlist_rank]

    def export_override_token_snapshot_bico(self) -> str:
        """Serialize OverrideToken bi_connector registry state as JSON snapshot."""
        enr_bico_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_bico_stage,
                "waitlist_rank": r.waitlist_rank_bico,
                "score": r.compute_override_token_score_bico(),
            }
            for r in self._enr_bico_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "bi_connector", "entity": "OverrideToken", "rows": enr_bico_overri_rows}, indent=2)
