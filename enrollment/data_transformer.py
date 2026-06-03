"""Enterprise LMS Enrollment: ETL Data Transformer.

Domain Code: ENR | Module: enrollment.data_transformer
Implements field normalization, enrichment mapping, and schema projection for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_DATA_TRANSFORMER_VERSION = "2.6.6"
ENR_DATA_TRANSFORMER_SEED = 226
ENR_DATA_TRANSFORMER_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_DATA_TRANSFORMER_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentDataTransformerDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.51
    waitlist_rank: float = 1.8
    drop_rate: float = 56.0
    seat_velocity: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_data_transformer_226"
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

class EnrollmentDataTransformerService:
    """Specialized ETL Data Transformer controller for Enrollment (ENR)."""

    def __init__(self, capacity: int = 326):
        self.capacity = capacity
        self._enrollment_data_transformer_items: Dict[str, EnrollmentDataTransformerDescriptor] = {}
        self._enrollment_data_transformer_events: List[str] = []

    def register_seat_allocation_enr(self, item: EnrollmentDataTransformerDescriptor) -> EnrollmentDataTransformerDescriptor:
        """Register SeatAllocation descriptor inside Enrollment data_transformer."""
        uid = item.enrollment_uid
        self._enrollment_data_transformer_items[uid] = item
        self._enrollment_data_transformer_events.append(f"ENR:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_waitlist_queue_enr(self) -> Dict[str, Any]:
        """Summarize capacity_pct and waitlist_rank across registered WaitlistQueue records."""
        items = list(self._enrollment_data_transformer_items.values())
        if not items:
            return {"domain": "enrollment", "archetype": "data_transformer", "count": 0, "capacity_pct_avg": 0.0}
        avg_m0 = sum(getattr(it, "capacity_pct", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "waitlist_rank", 0.0) for it in items) / len(items)
        return {
            "domain": "enrollment",
            "archetype": "data_transformer",
            "count": len(items),
            "capacity_pct_avg": round(avg_m0, 4),
            "waitlist_rank_avg": round(avg_m1, 4),
        }

@dataclass
class EnrollmentDataTransformerSeatAllocationRecord:
    """ETL Data Transformer record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_datr_stage: str = "WAITLISTED"
    capacity_pct_datr: float = 4.0
    enr_datr_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "datr", "seat_allocation"])
    enr_datr_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_datr(self, weight: float = 1.56) -> float:
        """Evaluate datr weighted capacity_pct score for SeatAllocation."""
        enr_datr_seat_a_raw = (self.capacity_pct_datr * weight) + 2.0
        enr_datr_seat_a_clamped = max(2.0, min(126.0, enr_datr_seat_a_raw))
        return round(enr_datr_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation data_transformer invariants and capacity_pct bounds [2.0, 126.0]."""
        enr_datr_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_datr_seat_a_issues.append("ENR-datr-01: missing seat_allocation_id")
        if self.capacity_pct_datr < 2.0 or self.capacity_pct_datr > 126.0:
            enr_datr_seat_a_issues.append(f"ENR-datr-01: capacity_pct={self.capacity_pct_datr} outside [2.0, 126.0]")
        if self.enrollment_datr_stage not in ENR_DATA_TRANSFORMER_STATES:
            enr_datr_seat_a_issues.append(f"ENR-datr-01: invalid stage {self.enrollment_datr_stage}")
        return len(enr_datr_seat_a_issues) == 0, enr_datr_seat_a_issues


class EnrollmentDataTransformerSeatAllocationProcessor:
    """ETL Data Transformer processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 126
    ENR_SEAT_ALLOCATION_FACTOR = 1.56

    def __init__(self):
        self._enr_datr_seat_a_registry: Dict[str, EnrollmentDataTransformerSeatAllocationRecord] = {}
        self._enr_datr_seat_a_audit: List[str] = []

    def upsert_seat_allocation_datr(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentDataTransformerSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in data_transformer."""
        enr_datr_seat_a_rec = EnrollmentDataTransformerSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_datr_stage=stage,
            capacity_pct_datr=float(value),
        )
        self._enr_datr_seat_a_registry[rec_id] = enr_datr_seat_a_rec
        self._enr_datr_seat_a_audit.append(f"ENR:datr:SeatAllocation:{rec_id}={value:.2f}")
        return enr_datr_seat_a_rec

    def evaluate_seat_allocation_cohort(self, enr_datr_seat_a_samples: List[float]) -> Dict[str, Any]:
        """Compute SeatAllocation cohort dispersion and z-score outlier count."""
        if not enr_datr_seat_a_samples:
            return {"entity": "SeatAllocation", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        enr_datr_seat_a_scaled = [round((v * self.ENR_SEAT_ALLOCATION_FACTOR) + 2.0, 4) for v in enr_datr_seat_a_samples]
        enr_datr_seat_a_n = len(enr_datr_seat_a_scaled)
        enr_datr_seat_a_mean = sum(enr_datr_seat_a_scaled) / float(enr_datr_seat_a_n)
        enr_datr_seat_a_var = sum((x - enr_datr_seat_a_mean) ** 2 for x in enr_datr_seat_a_scaled) / float(enr_datr_seat_a_n)
        enr_datr_seat_a_std = math.sqrt(enr_datr_seat_a_var) or 1e-6
        enr_datr_seat_a_outliers = sum(1 for x in enr_datr_seat_a_scaled if abs(x - enr_datr_seat_a_mean) > 2.0 * enr_datr_seat_a_std)
        return {
            "entity": "SeatAllocation",
            "metric": "capacity_pct",
            "count": enr_datr_seat_a_n,
            "mean": round(enr_datr_seat_a_mean, 4),
            "std_dev": round(enr_datr_seat_a_std, 4),
            "outliers": enr_datr_seat_a_outliers,
        }

    def filter_seat_allocation_above_datr(self, min_capacity_pct: float = 2.0) -> List[EnrollmentDataTransformerSeatAllocationRecord]:
        """Return SeatAllocation records in data_transformer where capacity_pct_datr >= threshold."""
        return [r for r in self._enr_datr_seat_a_registry.values() if r.capacity_pct_datr >= min_capacity_pct]

    def export_seat_allocation_snapshot_datr(self) -> str:
        """Serialize SeatAllocation data_transformer registry state as JSON snapshot."""
        enr_datr_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_datr_stage,
                "capacity_pct": r.capacity_pct_datr,
                "score": r.compute_seat_allocation_score_datr(),
            }
            for r in self._enr_datr_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "data_transformer", "entity": "SeatAllocation", "rows": enr_datr_seat_a_rows}, indent=2)

@dataclass
class EnrollmentDataTransformerWaitlistQueueRecord:
    """ETL Data Transformer record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_datr_stage: str = "ENROLLED"
    waitlist_rank_datr: float = 14.1
    enr_datr_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "datr", "waitlist_queue"])
    enr_datr_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_datr(self, weight: float = 1.73) -> float:
        """Evaluate datr weighted waitlist_rank score for WaitlistQueue."""
        enr_datr_waitli_raw = (self.waitlist_rank_datr * weight) + 1.1
        enr_datr_waitli_clamped = max(13.0, min(155.0, enr_datr_waitli_raw))
        return round(enr_datr_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue data_transformer invariants and waitlist_rank bounds [13.0, 155.0]."""
        enr_datr_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_datr_waitli_issues.append("ENR-datr-02: missing waitlist_queue_id")
        if self.waitlist_rank_datr < 13.0 or self.waitlist_rank_datr > 155.0:
            enr_datr_waitli_issues.append(f"ENR-datr-02: waitlist_rank={self.waitlist_rank_datr} outside [13.0, 155.0]")
        if self.enrollment_datr_stage not in ENR_DATA_TRANSFORMER_STATES:
            enr_datr_waitli_issues.append(f"ENR-datr-02: invalid stage {self.enrollment_datr_stage}")
        return len(enr_datr_waitli_issues) == 0, enr_datr_waitli_issues


class EnrollmentDataTransformerWaitlistQueueProcessor:
    """ETL Data Transformer processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 155
    ENR_WAITLIST_QUEUE_FACTOR = 1.73

    def __init__(self):
        self._enr_datr_waitli_registry: Dict[str, EnrollmentDataTransformerWaitlistQueueRecord] = {}
        self._enr_datr_waitli_audit: List[str] = []

    def upsert_waitlist_queue_datr(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentDataTransformerWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in data_transformer."""
        enr_datr_waitli_rec = EnrollmentDataTransformerWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_datr_stage=stage,
            waitlist_rank_datr=float(value),
        )
        self._enr_datr_waitli_registry[rec_id] = enr_datr_waitli_rec
        self._enr_datr_waitli_audit.append(f"ENR:datr:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_datr_waitli_rec

    def smooth_waitlist_queue_series(self, enr_datr_waitli_series: List[float], alpha: float = 0.62) -> Dict[str, Any]:
        """Apply exponential smoothing over WaitlistQueue waitlist_rank time series."""
        if not enr_datr_waitli_series:
            return {"entity": "WaitlistQueue", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        enr_datr_waitli_ema = enr_datr_waitli_series[0] * self.ENR_WAITLIST_QUEUE_FACTOR
        enr_datr_waitli_prev = enr_datr_waitli_ema
        for enr_datr_waitli_pt in enr_datr_waitli_series[1:]:
            enr_datr_waitli_prev = enr_datr_waitli_ema
            enr_datr_waitli_adj = (enr_datr_waitli_pt * self.ENR_WAITLIST_QUEUE_FACTOR) + 1.1
            enr_datr_waitli_ema = (alpha * enr_datr_waitli_adj) + ((1.0 - alpha) * enr_datr_waitli_ema)
        return {
            "entity": "WaitlistQueue",
            "metric": "waitlist_rank",
            "ema": round(enr_datr_waitli_ema, 4),
            "slope": round(enr_datr_waitli_ema - enr_datr_waitli_prev, 4),
        }

    def filter_waitlist_queue_above_datr(self, min_waitlist_rank: float = 16.5) -> List[EnrollmentDataTransformerWaitlistQueueRecord]:
        """Return WaitlistQueue records in data_transformer where waitlist_rank_datr >= threshold."""
        return [r for r in self._enr_datr_waitli_registry.values() if r.waitlist_rank_datr >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_datr(self) -> str:
        """Serialize WaitlistQueue data_transformer registry state as JSON snapshot."""
        enr_datr_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_datr_stage,
                "waitlist_rank": r.waitlist_rank_datr,
                "score": r.compute_waitlist_queue_score_datr(),
            }
            for r in self._enr_datr_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "data_transformer", "entity": "WaitlistQueue", "rows": enr_datr_waitli_rows}, indent=2)

@dataclass
class EnrollmentDataTransformerPrereqCheckRecord:
    """ETL Data Transformer record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_datr_stage: str = "DEFERRED"
    drop_rate_datr: float = 24.2
    enr_datr_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "datr", "prereq_check"])
    enr_datr_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_datr(self, weight: float = 1.05) -> float:
        """Evaluate datr weighted drop_rate score for PrereqCheck."""
        enr_datr_prereq_raw = (self.drop_rate_datr * weight) + 0.2
        enr_datr_prereq_clamped = max(24.0, min(184.0, enr_datr_prereq_raw))
        return round(enr_datr_prereq_clamped, 4)

    def validate_prereq_check_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck data_transformer invariants and drop_rate bounds [24.0, 184.0]."""
        enr_datr_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_datr_prereq_issues.append("ENR-datr-03: missing prereq_check_id")
        if self.drop_rate_datr < 24.0 or self.drop_rate_datr > 184.0:
            enr_datr_prereq_issues.append(f"ENR-datr-03: drop_rate={self.drop_rate_datr} outside [24.0, 184.0]")
        if self.enrollment_datr_stage not in ENR_DATA_TRANSFORMER_STATES:
            enr_datr_prereq_issues.append(f"ENR-datr-03: invalid stage {self.enrollment_datr_stage}")
        return len(enr_datr_prereq_issues) == 0, enr_datr_prereq_issues


class EnrollmentDataTransformerPrereqCheckProcessor:
    """ETL Data Transformer processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 184
    ENR_PREREQ_CHECK_FACTOR = 1.05

    def __init__(self):
        self._enr_datr_prereq_registry: Dict[str, EnrollmentDataTransformerPrereqCheckRecord] = {}
        self._enr_datr_prereq_audit: List[str] = []

    def upsert_prereq_check_datr(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentDataTransformerPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in data_transformer."""
        enr_datr_prereq_rec = EnrollmentDataTransformerPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_datr_stage=stage,
            drop_rate_datr=float(value),
        )
        self._enr_datr_prereq_registry[rec_id] = enr_datr_prereq_rec
        self._enr_datr_prereq_audit.append(f"ENR:datr:PrereqCheck:{rec_id}={value:.2f}")
        return enr_datr_prereq_rec

    def quantiles_prereq_check_band(self, enr_datr_prereq_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PrereqCheck drop_rate."""
        if not enr_datr_prereq_values:
            return {"entity": "PrereqCheck", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_datr_prereq_sorted = sorted(round(v * self.ENR_PREREQ_CHECK_FACTOR + 0.2, 4) for v in enr_datr_prereq_values)
        enr_datr_prereq_k = len(enr_datr_prereq_sorted) - 1
        enr_datr_prereq_p25 = enr_datr_prereq_sorted[int(0.25 * enr_datr_prereq_k)]
        enr_datr_prereq_p50 = enr_datr_prereq_sorted[int(0.50 * enr_datr_prereq_k)]
        enr_datr_prereq_p90 = enr_datr_prereq_sorted[int(0.90 * enr_datr_prereq_k)]
        return {
            "entity": "PrereqCheck",
            "metric": "drop_rate",
            "p25": enr_datr_prereq_p25,
            "p50": enr_datr_prereq_p50,
            "p90": enr_datr_prereq_p90,
        }

    def filter_prereq_check_above_datr(self, min_drop_rate: float = 31.0) -> List[EnrollmentDataTransformerPrereqCheckRecord]:
        """Return PrereqCheck records in data_transformer where drop_rate_datr >= threshold."""
        return [r for r in self._enr_datr_prereq_registry.values() if r.drop_rate_datr >= min_drop_rate]

    def export_prereq_check_snapshot_datr(self) -> str:
        """Serialize PrereqCheck data_transformer registry state as JSON snapshot."""
        enr_datr_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_datr_stage,
                "drop_rate": r.drop_rate_datr,
                "score": r.compute_prereq_check_score_datr(),
            }
            for r in self._enr_datr_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "data_transformer", "entity": "PrereqCheck", "rows": enr_datr_prereq_rows}, indent=2)

@dataclass
class EnrollmentDataTransformerDropDeadlineRecord:
    """ETL Data Transformer record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_datr_stage: str = "WITHDRAWN"
    seat_velocity_datr: float = 14.0
    enr_datr_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "datr", "drop_deadline"])
    enr_datr_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_datr(self, weight: float = 1.22) -> float:
        """Evaluate datr weighted seat_velocity score for DropDeadline."""
        enr_datr_drop_d_raw = (self.seat_velocity_datr * weight) + 4.0
        enr_datr_drop_d_clamped = max(10.0, min(63.0, enr_datr_drop_d_raw))
        return round(enr_datr_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline data_transformer invariants and seat_velocity bounds [10.0, 63.0]."""
        enr_datr_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_datr_drop_d_issues.append("ENR-datr-04: missing drop_deadline_id")
        if self.seat_velocity_datr < 10.0 or self.seat_velocity_datr > 63.0:
            enr_datr_drop_d_issues.append(f"ENR-datr-04: seat_velocity={self.seat_velocity_datr} outside [10.0, 63.0]")
        if self.enrollment_datr_stage not in ENR_DATA_TRANSFORMER_STATES:
            enr_datr_drop_d_issues.append(f"ENR-datr-04: invalid stage {self.enrollment_datr_stage}")
        return len(enr_datr_drop_d_issues) == 0, enr_datr_drop_d_issues


class EnrollmentDataTransformerDropDeadlineProcessor:
    """ETL Data Transformer processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 63
    ENR_DROP_DEADLINE_FACTOR = 1.22

    def __init__(self):
        self._enr_datr_drop_d_registry: Dict[str, EnrollmentDataTransformerDropDeadlineRecord] = {}
        self._enr_datr_drop_d_audit: List[str] = []

    def upsert_drop_deadline_datr(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentDataTransformerDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in data_transformer."""
        enr_datr_drop_d_rec = EnrollmentDataTransformerDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_datr_stage=stage,
            seat_velocity_datr=float(value),
        )
        self._enr_datr_drop_d_registry[rec_id] = enr_datr_drop_d_rec
        self._enr_datr_drop_d_audit.append(f"ENR:datr:DropDeadline:{rec_id}={value:.2f}")
        return enr_datr_drop_d_rec

    def audit_drop_deadline_drift(self, enr_datr_drop_d_obs: List[float]) -> Dict[str, Any]:
        """Evaluate DropDeadline threshold drift and integrity digest."""
        enr_datr_drop_d_breaches = [x for x in enr_datr_drop_d_obs if x < 10.0 or x > 63.0]
        enr_datr_drop_d_digest_src = f"ENR:datr:DropDeadline:{len(enr_datr_drop_d_obs)}:{len(enr_datr_drop_d_breaches)}"
        enr_datr_drop_d_digest = hashlib.sha256(enr_datr_drop_d_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_datr_drop_d_ratio = round(len(enr_datr_drop_d_breaches) / float(len(enr_datr_drop_d_obs)), 4) if enr_datr_drop_d_obs else 0.0
        return {
            "entity": "DropDeadline",
            "total": len(enr_datr_drop_d_obs),
            "breaches": len(enr_datr_drop_d_breaches),
            "breach_ratio": enr_datr_drop_d_ratio,
            "digest": enr_datr_drop_d_digest,
        }

    def filter_drop_deadline_above_datr(self, min_seat_velocity: float = 20.5) -> List[EnrollmentDataTransformerDropDeadlineRecord]:
        """Return DropDeadline records in data_transformer where seat_velocity_datr >= threshold."""
        return [r for r in self._enr_datr_drop_d_registry.values() if r.seat_velocity_datr >= min_seat_velocity]

    def export_drop_deadline_snapshot_datr(self) -> str:
        """Serialize DropDeadline data_transformer registry state as JSON snapshot."""
        enr_datr_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_datr_stage,
                "seat_velocity": r.seat_velocity_datr,
                "score": r.compute_drop_deadline_score_datr(),
            }
            for r in self._enr_datr_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "data_transformer", "entity": "DropDeadline", "rows": enr_datr_drop_d_rows}, indent=2)

@dataclass
class EnrollmentDataTransformerCohortRosterRecord:
    """ETL Data Transformer record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_datr_stage: str = "WAITLISTED"
    capacity_pct_datr: float = 24.1
    enr_datr_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "datr", "cohort_roster"])
    enr_datr_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_datr(self, weight: float = 1.39) -> float:
        """Evaluate datr weighted capacity_pct score for CohortRoster."""
        enr_datr_cohort_raw = (self.capacity_pct_datr * weight) + 3.1
        enr_datr_cohort_clamped = max(21.0, min(92.0, enr_datr_cohort_raw))
        return round(enr_datr_cohort_clamped, 4)

    def validate_cohort_roster_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster data_transformer invariants and capacity_pct bounds [21.0, 92.0]."""
        enr_datr_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_datr_cohort_issues.append("ENR-datr-05: missing cohort_roster_id")
        if self.capacity_pct_datr < 21.0 or self.capacity_pct_datr > 92.0:
            enr_datr_cohort_issues.append(f"ENR-datr-05: capacity_pct={self.capacity_pct_datr} outside [21.0, 92.0]")
        if self.enrollment_datr_stage not in ENR_DATA_TRANSFORMER_STATES:
            enr_datr_cohort_issues.append(f"ENR-datr-05: invalid stage {self.enrollment_datr_stage}")
        return len(enr_datr_cohort_issues) == 0, enr_datr_cohort_issues


class EnrollmentDataTransformerCohortRosterProcessor:
    """ETL Data Transformer processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 92
    ENR_COHORT_ROSTER_FACTOR = 1.39

    def __init__(self):
        self._enr_datr_cohort_registry: Dict[str, EnrollmentDataTransformerCohortRosterRecord] = {}
        self._enr_datr_cohort_audit: List[str] = []

    def upsert_cohort_roster_datr(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentDataTransformerCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in data_transformer."""
        enr_datr_cohort_rec = EnrollmentDataTransformerCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_datr_stage=stage,
            capacity_pct_datr=float(value),
        )
        self._enr_datr_cohort_registry[rec_id] = enr_datr_cohort_rec
        self._enr_datr_cohort_audit.append(f"ENR:datr:CohortRoster:{rec_id}={value:.2f}")
        return enr_datr_cohort_rec

    def entropy_cohort_roster_buckets(self, enr_datr_cohort_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CohortRoster."""
        if not enr_datr_cohort_points:
            return {"entity": "CohortRoster", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        enr_datr_cohort_lo, enr_datr_cohort_hi = min(enr_datr_cohort_points), max(enr_datr_cohort_points)
        enr_datr_cohort_span = (enr_datr_cohort_hi - enr_datr_cohort_lo) or 1.0
        enr_datr_cohort_hist = [0] * bins
        for enr_datr_cohort_p in enr_datr_cohort_points:
            enr_datr_cohort_bi = min(bins - 1, int(((enr_datr_cohort_p - enr_datr_cohort_lo) / enr_datr_cohort_span) * bins))
            enr_datr_cohort_hist[enr_datr_cohort_bi] += 1
        enr_datr_cohort_tot = float(len(enr_datr_cohort_points))
        enr_datr_cohort_ent = -sum((c / enr_datr_cohort_tot) * math.log2(c / enr_datr_cohort_tot) for c in enr_datr_cohort_hist if c > 0)
        return {
            "entity": "CohortRoster",
            "bins": enr_datr_cohort_hist,
            "entropy": round(enr_datr_cohort_ent, 4),
        }

    def filter_cohort_roster_above_datr(self, min_capacity_pct: float = 35.0) -> List[EnrollmentDataTransformerCohortRosterRecord]:
        """Return CohortRoster records in data_transformer where capacity_pct_datr >= threshold."""
        return [r for r in self._enr_datr_cohort_registry.values() if r.capacity_pct_datr >= min_capacity_pct]

    def export_cohort_roster_snapshot_datr(self) -> str:
        """Serialize CohortRoster data_transformer registry state as JSON snapshot."""
        enr_datr_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_datr_stage,
                "capacity_pct": r.capacity_pct_datr,
                "score": r.compute_cohort_roster_score_datr(),
            }
            for r in self._enr_datr_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "data_transformer", "entity": "CohortRoster", "rows": enr_datr_cohort_rows}, indent=2)

@dataclass
class EnrollmentDataTransformerOverrideTokenRecord:
    """ETL Data Transformer record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_datr_stage: str = "ENROLLED"
    waitlist_rank_datr: float = 9.2
    enr_datr_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "datr", "override_token"])
    enr_datr_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_datr(self, weight: float = 1.56) -> float:
        """Evaluate datr weighted waitlist_rank score for OverrideToken."""
        enr_datr_overri_raw = (self.waitlist_rank_datr * weight) + 2.2
        enr_datr_overri_clamped = max(7.0, min(121.0, enr_datr_overri_raw))
        return round(enr_datr_overri_clamped, 4)

    def validate_override_token_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken data_transformer invariants and waitlist_rank bounds [7.0, 121.0]."""
        enr_datr_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_datr_overri_issues.append("ENR-datr-06: missing override_token_id")
        if self.waitlist_rank_datr < 7.0 or self.waitlist_rank_datr > 121.0:
            enr_datr_overri_issues.append(f"ENR-datr-06: waitlist_rank={self.waitlist_rank_datr} outside [7.0, 121.0]")
        if self.enrollment_datr_stage not in ENR_DATA_TRANSFORMER_STATES:
            enr_datr_overri_issues.append(f"ENR-datr-06: invalid stage {self.enrollment_datr_stage}")
        return len(enr_datr_overri_issues) == 0, enr_datr_overri_issues


class EnrollmentDataTransformerOverrideTokenProcessor:
    """ETL Data Transformer processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 121
    ENR_OVERRIDE_TOKEN_FACTOR = 1.56

    def __init__(self):
        self._enr_datr_overri_registry: Dict[str, EnrollmentDataTransformerOverrideTokenRecord] = {}
        self._enr_datr_overri_audit: List[str] = []

    def upsert_override_token_datr(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentDataTransformerOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in data_transformer."""
        enr_datr_overri_rec = EnrollmentDataTransformerOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_datr_stage=stage,
            waitlist_rank_datr=float(value),
        )
        self._enr_datr_overri_registry[rec_id] = enr_datr_overri_rec
        self._enr_datr_overri_audit.append(f"ENR:datr:OverrideToken:{rec_id}={value:.2f}")
        return enr_datr_overri_rec

    def evaluate_override_token_cohort(self, enr_datr_overri_samples: List[float]) -> Dict[str, Any]:
        """Compute OverrideToken cohort dispersion and z-score outlier count."""
        if not enr_datr_overri_samples:
            return {"entity": "OverrideToken", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        enr_datr_overri_scaled = [round((v * self.ENR_OVERRIDE_TOKEN_FACTOR) + 2.2, 4) for v in enr_datr_overri_samples]
        enr_datr_overri_n = len(enr_datr_overri_scaled)
        enr_datr_overri_mean = sum(enr_datr_overri_scaled) / float(enr_datr_overri_n)
        enr_datr_overri_var = sum((x - enr_datr_overri_mean) ** 2 for x in enr_datr_overri_scaled) / float(enr_datr_overri_n)
        enr_datr_overri_std = math.sqrt(enr_datr_overri_var) or 1e-6
        enr_datr_overri_outliers = sum(1 for x in enr_datr_overri_scaled if abs(x - enr_datr_overri_mean) > 2.0 * enr_datr_overri_std)
        return {
            "entity": "OverrideToken",
            "metric": "waitlist_rank",
            "count": enr_datr_overri_n,
            "mean": round(enr_datr_overri_mean, 4),
            "std_dev": round(enr_datr_overri_std, 4),
            "outliers": enr_datr_overri_outliers,
        }

    def filter_override_token_above_datr(self, min_waitlist_rank: float = 24.5) -> List[EnrollmentDataTransformerOverrideTokenRecord]:
        """Return OverrideToken records in data_transformer where waitlist_rank_datr >= threshold."""
        return [r for r in self._enr_datr_overri_registry.values() if r.waitlist_rank_datr >= min_waitlist_rank]

    def export_override_token_snapshot_datr(self) -> str:
        """Serialize OverrideToken data_transformer registry state as JSON snapshot."""
        enr_datr_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_datr_stage,
                "waitlist_rank": r.waitlist_rank_datr,
                "score": r.compute_override_token_score_datr(),
            }
            for r in self._enr_datr_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "data_transformer", "entity": "OverrideToken", "rows": enr_datr_overri_rows}, indent=2)
