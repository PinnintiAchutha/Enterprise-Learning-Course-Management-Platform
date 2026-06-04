"""Enterprise LMS Enrollment: Performance Telemetry Collector.

Domain Code: ENR | Module: enrollment.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_TELEMETRY_COLLECTOR_VERSION = "2.6.5"
ENR_TELEMETRY_COLLECTOR_SEED = 275
ENR_TELEMETRY_COLLECTOR_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_TELEMETRY_COLLECTOR_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentTelemetryCollectorDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.5
    waitlist_rank: float = 1.25
    drop_rate: float = 15.0
    seat_velocity: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_telemetry_collector_275"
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

class EnrollmentTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Enrollment (ENR)."""

    def __init__(self, window_limit: int = 475):
        self.window_limit = window_limit
        self._enrollment_samples: Dict[str, List[float]] = defaultdict(list)
        self._enrollment_counters: Dict[str, int] = defaultdict(int)

    def record_seat_allocation_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._enrollment_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._enrollment_counters[operation] += 1

    def percentiles_waitlist_queue(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for WaitlistQueue."""
        vals = sorted(self._enrollment_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class EnrollmentTelemetryCollectorSeatAllocationRecord:
    """Performance Telemetry Collector record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_teco_stage: str = "WAITLISTED"
    capacity_pct_teco: float = 3.6
    enr_teco_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "teco", "seat_allocation"])
    enr_teco_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_teco(self, weight: float = 1.2) -> float:
        """Evaluate teco weighted capacity_pct score for SeatAllocation."""
        enr_teco_seat_a_raw = (self.capacity_pct_teco * weight) + 2.6
        enr_teco_seat_a_clamped = max(1.0, min(175.0, enr_teco_seat_a_raw))
        return round(enr_teco_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation telemetry_collector invariants and capacity_pct bounds [1.0, 175.0]."""
        enr_teco_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_teco_seat_a_issues.append("ENR-teco-01: missing seat_allocation_id")
        if self.capacity_pct_teco < 1.0 or self.capacity_pct_teco > 175.0:
            enr_teco_seat_a_issues.append(f"ENR-teco-01: capacity_pct={self.capacity_pct_teco} outside [1.0, 175.0]")
        if self.enrollment_teco_stage not in ENR_TELEMETRY_COLLECTOR_STATES:
            enr_teco_seat_a_issues.append(f"ENR-teco-01: invalid stage {self.enrollment_teco_stage}")
        return len(enr_teco_seat_a_issues) == 0, enr_teco_seat_a_issues


class EnrollmentTelemetryCollectorSeatAllocationProcessor:
    """Performance Telemetry Collector processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 175
    ENR_SEAT_ALLOCATION_FACTOR = 1.2

    def __init__(self):
        self._enr_teco_seat_a_registry: Dict[str, EnrollmentTelemetryCollectorSeatAllocationRecord] = {}
        self._enr_teco_seat_a_audit: List[str] = []

    def upsert_seat_allocation_teco(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentTelemetryCollectorSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in telemetry_collector."""
        enr_teco_seat_a_rec = EnrollmentTelemetryCollectorSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_teco_stage=stage,
            capacity_pct_teco=float(value),
        )
        self._enr_teco_seat_a_registry[rec_id] = enr_teco_seat_a_rec
        self._enr_teco_seat_a_audit.append(f"ENR:teco:SeatAllocation:{rec_id}={value:.2f}")
        return enr_teco_seat_a_rec

    def quantiles_seat_allocation_band(self, enr_teco_seat_a_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SeatAllocation capacity_pct."""
        if not enr_teco_seat_a_values:
            return {"entity": "SeatAllocation", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_teco_seat_a_sorted = sorted(round(v * self.ENR_SEAT_ALLOCATION_FACTOR + 2.6, 4) for v in enr_teco_seat_a_values)
        enr_teco_seat_a_k = len(enr_teco_seat_a_sorted) - 1
        enr_teco_seat_a_p25 = enr_teco_seat_a_sorted[int(0.25 * enr_teco_seat_a_k)]
        enr_teco_seat_a_p50 = enr_teco_seat_a_sorted[int(0.50 * enr_teco_seat_a_k)]
        enr_teco_seat_a_p90 = enr_teco_seat_a_sorted[int(0.90 * enr_teco_seat_a_k)]
        return {
            "entity": "SeatAllocation",
            "metric": "capacity_pct",
            "p25": enr_teco_seat_a_p25,
            "p50": enr_teco_seat_a_p50,
            "p90": enr_teco_seat_a_p90,
        }

    def filter_seat_allocation_above_teco(self, min_capacity_pct: float = 1.0) -> List[EnrollmentTelemetryCollectorSeatAllocationRecord]:
        """Return SeatAllocation records in telemetry_collector where capacity_pct_teco >= threshold."""
        return [r for r in self._enr_teco_seat_a_registry.values() if r.capacity_pct_teco >= min_capacity_pct]

    def export_seat_allocation_snapshot_teco(self) -> str:
        """Serialize SeatAllocation telemetry_collector registry state as JSON snapshot."""
        enr_teco_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_teco_stage,
                "capacity_pct": r.capacity_pct_teco,
                "score": r.compute_seat_allocation_score_teco(),
            }
            for r in self._enr_teco_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "telemetry_collector", "entity": "SeatAllocation", "rows": enr_teco_seat_a_rows}, indent=2)

@dataclass
class EnrollmentTelemetryCollectorWaitlistQueueRecord:
    """Performance Telemetry Collector record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_teco_stage: str = "ENROLLED"
    waitlist_rank_teco: float = 13.9
    enr_teco_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "teco", "waitlist_queue"])
    enr_teco_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_teco(self, weight: float = 1.37) -> float:
        """Evaluate teco weighted waitlist_rank score for WaitlistQueue."""
        enr_teco_waitli_raw = (self.waitlist_rank_teco * weight) + 1.9
        enr_teco_waitli_clamped = max(12.0, min(54.0, enr_teco_waitli_raw))
        return round(enr_teco_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue telemetry_collector invariants and waitlist_rank bounds [12.0, 54.0]."""
        enr_teco_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_teco_waitli_issues.append("ENR-teco-02: missing waitlist_queue_id")
        if self.waitlist_rank_teco < 12.0 or self.waitlist_rank_teco > 54.0:
            enr_teco_waitli_issues.append(f"ENR-teco-02: waitlist_rank={self.waitlist_rank_teco} outside [12.0, 54.0]")
        if self.enrollment_teco_stage not in ENR_TELEMETRY_COLLECTOR_STATES:
            enr_teco_waitli_issues.append(f"ENR-teco-02: invalid stage {self.enrollment_teco_stage}")
        return len(enr_teco_waitli_issues) == 0, enr_teco_waitli_issues


class EnrollmentTelemetryCollectorWaitlistQueueProcessor:
    """Performance Telemetry Collector processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 54
    ENR_WAITLIST_QUEUE_FACTOR = 1.37

    def __init__(self):
        self._enr_teco_waitli_registry: Dict[str, EnrollmentTelemetryCollectorWaitlistQueueRecord] = {}
        self._enr_teco_waitli_audit: List[str] = []

    def upsert_waitlist_queue_teco(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentTelemetryCollectorWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in telemetry_collector."""
        enr_teco_waitli_rec = EnrollmentTelemetryCollectorWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_teco_stage=stage,
            waitlist_rank_teco=float(value),
        )
        self._enr_teco_waitli_registry[rec_id] = enr_teco_waitli_rec
        self._enr_teco_waitli_audit.append(f"ENR:teco:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_teco_waitli_rec

    def audit_waitlist_queue_drift(self, enr_teco_waitli_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WaitlistQueue threshold drift and integrity digest."""
        enr_teco_waitli_breaches = [x for x in enr_teco_waitli_obs if x < 12.0 or x > 54.0]
        enr_teco_waitli_digest_src = f"ENR:teco:WaitlistQueue:{len(enr_teco_waitli_obs)}:{len(enr_teco_waitli_breaches)}"
        enr_teco_waitli_digest = hashlib.sha256(enr_teco_waitli_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_teco_waitli_ratio = round(len(enr_teco_waitli_breaches) / float(len(enr_teco_waitli_obs)), 4) if enr_teco_waitli_obs else 0.0
        return {
            "entity": "WaitlistQueue",
            "total": len(enr_teco_waitli_obs),
            "breaches": len(enr_teco_waitli_breaches),
            "breach_ratio": enr_teco_waitli_ratio,
            "digest": enr_teco_waitli_digest,
        }

    def filter_waitlist_queue_above_teco(self, min_waitlist_rank: float = 15.5) -> List[EnrollmentTelemetryCollectorWaitlistQueueRecord]:
        """Return WaitlistQueue records in telemetry_collector where waitlist_rank_teco >= threshold."""
        return [r for r in self._enr_teco_waitli_registry.values() if r.waitlist_rank_teco >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_teco(self) -> str:
        """Serialize WaitlistQueue telemetry_collector registry state as JSON snapshot."""
        enr_teco_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_teco_stage,
                "waitlist_rank": r.waitlist_rank_teco,
                "score": r.compute_waitlist_queue_score_teco(),
            }
            for r in self._enr_teco_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "telemetry_collector", "entity": "WaitlistQueue", "rows": enr_teco_waitli_rows}, indent=2)

@dataclass
class EnrollmentTelemetryCollectorPrereqCheckRecord:
    """Performance Telemetry Collector record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_teco_stage: str = "DEFERRED"
    drop_rate_teco: float = 24.2
    enr_teco_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "teco", "prereq_check"])
    enr_teco_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_teco(self, weight: float = 1.54) -> float:
        """Evaluate teco weighted drop_rate score for PrereqCheck."""
        enr_teco_prereq_raw = (self.drop_rate_teco * weight) + 1.2
        enr_teco_prereq_clamped = max(23.0, min(83.0, enr_teco_prereq_raw))
        return round(enr_teco_prereq_clamped, 4)

    def validate_prereq_check_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck telemetry_collector invariants and drop_rate bounds [23.0, 83.0]."""
        enr_teco_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_teco_prereq_issues.append("ENR-teco-03: missing prereq_check_id")
        if self.drop_rate_teco < 23.0 or self.drop_rate_teco > 83.0:
            enr_teco_prereq_issues.append(f"ENR-teco-03: drop_rate={self.drop_rate_teco} outside [23.0, 83.0]")
        if self.enrollment_teco_stage not in ENR_TELEMETRY_COLLECTOR_STATES:
            enr_teco_prereq_issues.append(f"ENR-teco-03: invalid stage {self.enrollment_teco_stage}")
        return len(enr_teco_prereq_issues) == 0, enr_teco_prereq_issues


class EnrollmentTelemetryCollectorPrereqCheckProcessor:
    """Performance Telemetry Collector processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 83
    ENR_PREREQ_CHECK_FACTOR = 1.54

    def __init__(self):
        self._enr_teco_prereq_registry: Dict[str, EnrollmentTelemetryCollectorPrereqCheckRecord] = {}
        self._enr_teco_prereq_audit: List[str] = []

    def upsert_prereq_check_teco(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentTelemetryCollectorPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in telemetry_collector."""
        enr_teco_prereq_rec = EnrollmentTelemetryCollectorPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_teco_stage=stage,
            drop_rate_teco=float(value),
        )
        self._enr_teco_prereq_registry[rec_id] = enr_teco_prereq_rec
        self._enr_teco_prereq_audit.append(f"ENR:teco:PrereqCheck:{rec_id}={value:.2f}")
        return enr_teco_prereq_rec

    def entropy_prereq_check_buckets(self, enr_teco_prereq_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for PrereqCheck."""
        if not enr_teco_prereq_points:
            return {"entity": "PrereqCheck", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        enr_teco_prereq_lo, enr_teco_prereq_hi = min(enr_teco_prereq_points), max(enr_teco_prereq_points)
        enr_teco_prereq_span = (enr_teco_prereq_hi - enr_teco_prereq_lo) or 1.0
        enr_teco_prereq_hist = [0] * bins
        for enr_teco_prereq_p in enr_teco_prereq_points:
            enr_teco_prereq_bi = min(bins - 1, int(((enr_teco_prereq_p - enr_teco_prereq_lo) / enr_teco_prereq_span) * bins))
            enr_teco_prereq_hist[enr_teco_prereq_bi] += 1
        enr_teco_prereq_tot = float(len(enr_teco_prereq_points))
        enr_teco_prereq_ent = -sum((c / enr_teco_prereq_tot) * math.log2(c / enr_teco_prereq_tot) for c in enr_teco_prereq_hist if c > 0)
        return {
            "entity": "PrereqCheck",
            "bins": enr_teco_prereq_hist,
            "entropy": round(enr_teco_prereq_ent, 4),
        }

    def filter_prereq_check_above_teco(self, min_drop_rate: float = 30.0) -> List[EnrollmentTelemetryCollectorPrereqCheckRecord]:
        """Return PrereqCheck records in telemetry_collector where drop_rate_teco >= threshold."""
        return [r for r in self._enr_teco_prereq_registry.values() if r.drop_rate_teco >= min_drop_rate]

    def export_prereq_check_snapshot_teco(self) -> str:
        """Serialize PrereqCheck telemetry_collector registry state as JSON snapshot."""
        enr_teco_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_teco_stage,
                "drop_rate": r.drop_rate_teco,
                "score": r.compute_prereq_check_score_teco(),
            }
            for r in self._enr_teco_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "telemetry_collector", "entity": "PrereqCheck", "rows": enr_teco_prereq_rows}, indent=2)

@dataclass
class EnrollmentTelemetryCollectorDropDeadlineRecord:
    """Performance Telemetry Collector record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_teco_stage: str = "WITHDRAWN"
    seat_velocity_teco: float = 9.5
    enr_teco_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "teco", "drop_deadline"])
    enr_teco_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_teco(self, weight: float = 1.71) -> float:
        """Evaluate teco weighted seat_velocity score for DropDeadline."""
        enr_teco_drop_d_raw = (self.seat_velocity_teco * weight) + 0.5
        enr_teco_drop_d_clamped = max(9.0, min(112.0, enr_teco_drop_d_raw))
        return round(enr_teco_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline telemetry_collector invariants and seat_velocity bounds [9.0, 112.0]."""
        enr_teco_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_teco_drop_d_issues.append("ENR-teco-04: missing drop_deadline_id")
        if self.seat_velocity_teco < 9.0 or self.seat_velocity_teco > 112.0:
            enr_teco_drop_d_issues.append(f"ENR-teco-04: seat_velocity={self.seat_velocity_teco} outside [9.0, 112.0]")
        if self.enrollment_teco_stage not in ENR_TELEMETRY_COLLECTOR_STATES:
            enr_teco_drop_d_issues.append(f"ENR-teco-04: invalid stage {self.enrollment_teco_stage}")
        return len(enr_teco_drop_d_issues) == 0, enr_teco_drop_d_issues


class EnrollmentTelemetryCollectorDropDeadlineProcessor:
    """Performance Telemetry Collector processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 112
    ENR_DROP_DEADLINE_FACTOR = 1.71

    def __init__(self):
        self._enr_teco_drop_d_registry: Dict[str, EnrollmentTelemetryCollectorDropDeadlineRecord] = {}
        self._enr_teco_drop_d_audit: List[str] = []

    def upsert_drop_deadline_teco(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentTelemetryCollectorDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in telemetry_collector."""
        enr_teco_drop_d_rec = EnrollmentTelemetryCollectorDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_teco_stage=stage,
            seat_velocity_teco=float(value),
        )
        self._enr_teco_drop_d_registry[rec_id] = enr_teco_drop_d_rec
        self._enr_teco_drop_d_audit.append(f"ENR:teco:DropDeadline:{rec_id}={value:.2f}")
        return enr_teco_drop_d_rec

    def evaluate_drop_deadline_cohort(self, enr_teco_drop_d_samples: List[float]) -> Dict[str, Any]:
        """Compute DropDeadline cohort dispersion and z-score outlier count."""
        if not enr_teco_drop_d_samples:
            return {"entity": "DropDeadline", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        enr_teco_drop_d_scaled = [round((v * self.ENR_DROP_DEADLINE_FACTOR) + 0.5, 4) for v in enr_teco_drop_d_samples]
        enr_teco_drop_d_n = len(enr_teco_drop_d_scaled)
        enr_teco_drop_d_mean = sum(enr_teco_drop_d_scaled) / float(enr_teco_drop_d_n)
        enr_teco_drop_d_var = sum((x - enr_teco_drop_d_mean) ** 2 for x in enr_teco_drop_d_scaled) / float(enr_teco_drop_d_n)
        enr_teco_drop_d_std = math.sqrt(enr_teco_drop_d_var) or 1e-6
        enr_teco_drop_d_outliers = sum(1 for x in enr_teco_drop_d_scaled if abs(x - enr_teco_drop_d_mean) > 2.0 * enr_teco_drop_d_std)
        return {
            "entity": "DropDeadline",
            "metric": "seat_velocity",
            "count": enr_teco_drop_d_n,
            "mean": round(enr_teco_drop_d_mean, 4),
            "std_dev": round(enr_teco_drop_d_std, 4),
            "outliers": enr_teco_drop_d_outliers,
        }

    def filter_drop_deadline_above_teco(self, min_seat_velocity: float = 19.5) -> List[EnrollmentTelemetryCollectorDropDeadlineRecord]:
        """Return DropDeadline records in telemetry_collector where seat_velocity_teco >= threshold."""
        return [r for r in self._enr_teco_drop_d_registry.values() if r.seat_velocity_teco >= min_seat_velocity]

    def export_drop_deadline_snapshot_teco(self) -> str:
        """Serialize DropDeadline telemetry_collector registry state as JSON snapshot."""
        enr_teco_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_teco_stage,
                "seat_velocity": r.seat_velocity_teco,
                "score": r.compute_drop_deadline_score_teco(),
            }
            for r in self._enr_teco_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "telemetry_collector", "entity": "DropDeadline", "rows": enr_teco_drop_d_rows}, indent=2)

@dataclass
class EnrollmentTelemetryCollectorCohortRosterRecord:
    """Performance Telemetry Collector record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_teco_stage: str = "WAITLISTED"
    capacity_pct_teco: float = 24.5
    enr_teco_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "teco", "cohort_roster"])
    enr_teco_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_teco(self, weight: float = 1.03) -> float:
        """Evaluate teco weighted capacity_pct score for CohortRoster."""
        enr_teco_cohort_raw = (self.capacity_pct_teco * weight) + 4.5
        enr_teco_cohort_clamped = max(20.0, min(141.0, enr_teco_cohort_raw))
        return round(enr_teco_cohort_clamped, 4)

    def validate_cohort_roster_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster telemetry_collector invariants and capacity_pct bounds [20.0, 141.0]."""
        enr_teco_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_teco_cohort_issues.append("ENR-teco-05: missing cohort_roster_id")
        if self.capacity_pct_teco < 20.0 or self.capacity_pct_teco > 141.0:
            enr_teco_cohort_issues.append(f"ENR-teco-05: capacity_pct={self.capacity_pct_teco} outside [20.0, 141.0]")
        if self.enrollment_teco_stage not in ENR_TELEMETRY_COLLECTOR_STATES:
            enr_teco_cohort_issues.append(f"ENR-teco-05: invalid stage {self.enrollment_teco_stage}")
        return len(enr_teco_cohort_issues) == 0, enr_teco_cohort_issues


class EnrollmentTelemetryCollectorCohortRosterProcessor:
    """Performance Telemetry Collector processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 141
    ENR_COHORT_ROSTER_FACTOR = 1.03

    def __init__(self):
        self._enr_teco_cohort_registry: Dict[str, EnrollmentTelemetryCollectorCohortRosterRecord] = {}
        self._enr_teco_cohort_audit: List[str] = []

    def upsert_cohort_roster_teco(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentTelemetryCollectorCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in telemetry_collector."""
        enr_teco_cohort_rec = EnrollmentTelemetryCollectorCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_teco_stage=stage,
            capacity_pct_teco=float(value),
        )
        self._enr_teco_cohort_registry[rec_id] = enr_teco_cohort_rec
        self._enr_teco_cohort_audit.append(f"ENR:teco:CohortRoster:{rec_id}={value:.2f}")
        return enr_teco_cohort_rec

    def smooth_cohort_roster_series(self, enr_teco_cohort_series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over CohortRoster capacity_pct time series."""
        if not enr_teco_cohort_series:
            return {"entity": "CohortRoster", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        enr_teco_cohort_ema = enr_teco_cohort_series[0] * self.ENR_COHORT_ROSTER_FACTOR
        enr_teco_cohort_prev = enr_teco_cohort_ema
        for enr_teco_cohort_pt in enr_teco_cohort_series[1:]:
            enr_teco_cohort_prev = enr_teco_cohort_ema
            enr_teco_cohort_adj = (enr_teco_cohort_pt * self.ENR_COHORT_ROSTER_FACTOR) + 4.5
            enr_teco_cohort_ema = (alpha * enr_teco_cohort_adj) + ((1.0 - alpha) * enr_teco_cohort_ema)
        return {
            "entity": "CohortRoster",
            "metric": "capacity_pct",
            "ema": round(enr_teco_cohort_ema, 4),
            "slope": round(enr_teco_cohort_ema - enr_teco_cohort_prev, 4),
        }

    def filter_cohort_roster_above_teco(self, min_capacity_pct: float = 34.0) -> List[EnrollmentTelemetryCollectorCohortRosterRecord]:
        """Return CohortRoster records in telemetry_collector where capacity_pct_teco >= threshold."""
        return [r for r in self._enr_teco_cohort_registry.values() if r.capacity_pct_teco >= min_capacity_pct]

    def export_cohort_roster_snapshot_teco(self) -> str:
        """Serialize CohortRoster telemetry_collector registry state as JSON snapshot."""
        enr_teco_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_teco_stage,
                "capacity_pct": r.capacity_pct_teco,
                "score": r.compute_cohort_roster_score_teco(),
            }
            for r in self._enr_teco_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "telemetry_collector", "entity": "CohortRoster", "rows": enr_teco_cohort_rows}, indent=2)

@dataclass
class EnrollmentTelemetryCollectorOverrideTokenRecord:
    """Performance Telemetry Collector record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_teco_stage: str = "ENROLLED"
    waitlist_rank_teco: float = 9.8
    enr_teco_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "teco", "override_token"])
    enr_teco_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_teco(self, weight: float = 1.2) -> float:
        """Evaluate teco weighted waitlist_rank score for OverrideToken."""
        enr_teco_overri_raw = (self.waitlist_rank_teco * weight) + 3.8
        enr_teco_overri_clamped = max(6.0, min(170.0, enr_teco_overri_raw))
        return round(enr_teco_overri_clamped, 4)

    def validate_override_token_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken telemetry_collector invariants and waitlist_rank bounds [6.0, 170.0]."""
        enr_teco_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_teco_overri_issues.append("ENR-teco-06: missing override_token_id")
        if self.waitlist_rank_teco < 6.0 or self.waitlist_rank_teco > 170.0:
            enr_teco_overri_issues.append(f"ENR-teco-06: waitlist_rank={self.waitlist_rank_teco} outside [6.0, 170.0]")
        if self.enrollment_teco_stage not in ENR_TELEMETRY_COLLECTOR_STATES:
            enr_teco_overri_issues.append(f"ENR-teco-06: invalid stage {self.enrollment_teco_stage}")
        return len(enr_teco_overri_issues) == 0, enr_teco_overri_issues


class EnrollmentTelemetryCollectorOverrideTokenProcessor:
    """Performance Telemetry Collector processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 170
    ENR_OVERRIDE_TOKEN_FACTOR = 1.2

    def __init__(self):
        self._enr_teco_overri_registry: Dict[str, EnrollmentTelemetryCollectorOverrideTokenRecord] = {}
        self._enr_teco_overri_audit: List[str] = []

    def upsert_override_token_teco(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentTelemetryCollectorOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in telemetry_collector."""
        enr_teco_overri_rec = EnrollmentTelemetryCollectorOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_teco_stage=stage,
            waitlist_rank_teco=float(value),
        )
        self._enr_teco_overri_registry[rec_id] = enr_teco_overri_rec
        self._enr_teco_overri_audit.append(f"ENR:teco:OverrideToken:{rec_id}={value:.2f}")
        return enr_teco_overri_rec

    def quantiles_override_token_band(self, enr_teco_overri_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for OverrideToken waitlist_rank."""
        if not enr_teco_overri_values:
            return {"entity": "OverrideToken", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_teco_overri_sorted = sorted(round(v * self.ENR_OVERRIDE_TOKEN_FACTOR + 3.8, 4) for v in enr_teco_overri_values)
        enr_teco_overri_k = len(enr_teco_overri_sorted) - 1
        enr_teco_overri_p25 = enr_teco_overri_sorted[int(0.25 * enr_teco_overri_k)]
        enr_teco_overri_p50 = enr_teco_overri_sorted[int(0.50 * enr_teco_overri_k)]
        enr_teco_overri_p90 = enr_teco_overri_sorted[int(0.90 * enr_teco_overri_k)]
        return {
            "entity": "OverrideToken",
            "metric": "waitlist_rank",
            "p25": enr_teco_overri_p25,
            "p50": enr_teco_overri_p50,
            "p90": enr_teco_overri_p90,
        }

    def filter_override_token_above_teco(self, min_waitlist_rank: float = 23.5) -> List[EnrollmentTelemetryCollectorOverrideTokenRecord]:
        """Return OverrideToken records in telemetry_collector where waitlist_rank_teco >= threshold."""
        return [r for r in self._enr_teco_overri_registry.values() if r.waitlist_rank_teco >= min_waitlist_rank]

    def export_override_token_snapshot_teco(self) -> str:
        """Serialize OverrideToken telemetry_collector registry state as JSON snapshot."""
        enr_teco_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_teco_stage,
                "waitlist_rank": r.waitlist_rank_teco,
                "score": r.compute_override_token_score_teco(),
            }
            for r in self._enr_teco_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "telemetry_collector", "entity": "OverrideToken", "rows": enr_teco_overri_rows}, indent=2)
