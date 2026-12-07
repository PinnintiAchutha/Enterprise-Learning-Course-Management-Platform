"""Enterprise LMS Enrollment: Transaction & Rollback Manager.

Domain Code: ENR | Module: enrollment.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_TRANSACTION_MANAGER_VERSION = "2.6.5"
ENR_TRANSACTION_MANAGER_SEED = 205
ENR_TRANSACTION_MANAGER_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_TRANSACTION_MANAGER_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentTransactionManagerDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.3
    waitlist_rank: float = 2.25
    drop_rate: float = 35.0
    seat_velocity: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_transaction_manager_205"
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

class EnrollmentTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Enrollment (ENR)."""

    def __init__(self):
        self._enrollment_locks: Dict[str, str] = {}
        self._enrollment_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_seat_allocation_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on SeatAllocation resource_key for tx_id."""
        holder = self._enrollment_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._enrollment_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._enrollment_journal)
        return True

    def record_waitlist_queue_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._enrollment_journal.append((tx_id, key, dict(previous_state)))

    def rollback_waitlist_queue(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo WaitlistQueue mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._enrollment_journal) > mark:
            j_tx, j_key, prev = self._enrollment_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._enrollment_locks.items() if v == tx_id]:
            del self._enrollment_locks[rk]
        return reverted

@dataclass
class EnrollmentTransactionManagerSeatAllocationRecord:
    """Transaction & Rollback Manager record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_trma_stage: str = "WAITLISTED"
    capacity_pct_trma: float = 6.4
    enr_trma_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "trma", "seat_allocation"])
    enr_trma_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_trma(self, weight: float = 1.35) -> float:
        """Evaluate trma weighted capacity_pct score for SeatAllocation."""
        enr_trma_seat_a_raw = (self.capacity_pct_trma * weight) + 0.4
        enr_trma_seat_a_clamped = max(6.0, min(105.0, enr_trma_seat_a_raw))
        return round(enr_trma_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation transaction_manager invariants and capacity_pct bounds [6.0, 105.0]."""
        enr_trma_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_trma_seat_a_issues.append("ENR-trma-01: missing seat_allocation_id")
        if self.capacity_pct_trma < 6.0 or self.capacity_pct_trma > 105.0:
            enr_trma_seat_a_issues.append(f"ENR-trma-01: capacity_pct={self.capacity_pct_trma} outside [6.0, 105.0]")
        if self.enrollment_trma_stage not in ENR_TRANSACTION_MANAGER_STATES:
            enr_trma_seat_a_issues.append(f"ENR-trma-01: invalid stage {self.enrollment_trma_stage}")
        return len(enr_trma_seat_a_issues) == 0, enr_trma_seat_a_issues


class EnrollmentTransactionManagerSeatAllocationProcessor:
    """Transaction & Rollback Manager processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 105
    ENR_SEAT_ALLOCATION_FACTOR = 1.35

    def __init__(self):
        self._enr_trma_seat_a_registry: Dict[str, EnrollmentTransactionManagerSeatAllocationRecord] = {}
        self._enr_trma_seat_a_audit: List[str] = []

    def upsert_seat_allocation_trma(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentTransactionManagerSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in transaction_manager."""
        enr_trma_seat_a_rec = EnrollmentTransactionManagerSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_trma_stage=stage,
            capacity_pct_trma=float(value),
        )
        self._enr_trma_seat_a_registry[rec_id] = enr_trma_seat_a_rec
        self._enr_trma_seat_a_audit.append(f"ENR:trma:SeatAllocation:{rec_id}={value:.2f}")
        return enr_trma_seat_a_rec

    def quantiles_seat_allocation_band(self, enr_trma_seat_a_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SeatAllocation capacity_pct."""
        if not enr_trma_seat_a_values:
            return {"entity": "SeatAllocation", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_trma_seat_a_sorted = sorted(round(v * self.ENR_SEAT_ALLOCATION_FACTOR + 0.4, 4) for v in enr_trma_seat_a_values)
        enr_trma_seat_a_k = len(enr_trma_seat_a_sorted) - 1
        enr_trma_seat_a_p25 = enr_trma_seat_a_sorted[int(0.25 * enr_trma_seat_a_k)]
        enr_trma_seat_a_p50 = enr_trma_seat_a_sorted[int(0.50 * enr_trma_seat_a_k)]
        enr_trma_seat_a_p90 = enr_trma_seat_a_sorted[int(0.90 * enr_trma_seat_a_k)]
        return {
            "entity": "SeatAllocation",
            "metric": "capacity_pct",
            "p25": enr_trma_seat_a_p25,
            "p50": enr_trma_seat_a_p50,
            "p90": enr_trma_seat_a_p90,
        }

    def filter_seat_allocation_above_trma(self, min_capacity_pct: float = 6.0) -> List[EnrollmentTransactionManagerSeatAllocationRecord]:
        """Return SeatAllocation records in transaction_manager where capacity_pct_trma >= threshold."""
        return [r for r in self._enr_trma_seat_a_registry.values() if r.capacity_pct_trma >= min_capacity_pct]

    def export_seat_allocation_snapshot_trma(self) -> str:
        """Serialize SeatAllocation transaction_manager registry state as JSON snapshot."""
        enr_trma_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_trma_stage,
                "capacity_pct": r.capacity_pct_trma,
                "score": r.compute_seat_allocation_score_trma(),
            }
            for r in self._enr_trma_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "transaction_manager", "entity": "SeatAllocation", "rows": enr_trma_seat_a_rows}, indent=2)

@dataclass
class EnrollmentTransactionManagerWaitlistQueueRecord:
    """Transaction & Rollback Manager record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_trma_stage: str = "ENROLLED"
    waitlist_rank_trma: float = 19.1
    enr_trma_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "trma", "waitlist_queue"])
    enr_trma_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_trma(self, weight: float = 1.52) -> float:
        """Evaluate trma weighted waitlist_rank score for WaitlistQueue."""
        enr_trma_waitli_raw = (self.waitlist_rank_trma * weight) + 2.1
        enr_trma_waitli_clamped = max(17.0, min(134.0, enr_trma_waitli_raw))
        return round(enr_trma_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue transaction_manager invariants and waitlist_rank bounds [17.0, 134.0]."""
        enr_trma_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_trma_waitli_issues.append("ENR-trma-02: missing waitlist_queue_id")
        if self.waitlist_rank_trma < 17.0 or self.waitlist_rank_trma > 134.0:
            enr_trma_waitli_issues.append(f"ENR-trma-02: waitlist_rank={self.waitlist_rank_trma} outside [17.0, 134.0]")
        if self.enrollment_trma_stage not in ENR_TRANSACTION_MANAGER_STATES:
            enr_trma_waitli_issues.append(f"ENR-trma-02: invalid stage {self.enrollment_trma_stage}")
        return len(enr_trma_waitli_issues) == 0, enr_trma_waitli_issues


class EnrollmentTransactionManagerWaitlistQueueProcessor:
    """Transaction & Rollback Manager processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 134
    ENR_WAITLIST_QUEUE_FACTOR = 1.52

    def __init__(self):
        self._enr_trma_waitli_registry: Dict[str, EnrollmentTransactionManagerWaitlistQueueRecord] = {}
        self._enr_trma_waitli_audit: List[str] = []

    def upsert_waitlist_queue_trma(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentTransactionManagerWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in transaction_manager."""
        enr_trma_waitli_rec = EnrollmentTransactionManagerWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_trma_stage=stage,
            waitlist_rank_trma=float(value),
        )
        self._enr_trma_waitli_registry[rec_id] = enr_trma_waitli_rec
        self._enr_trma_waitli_audit.append(f"ENR:trma:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_trma_waitli_rec

    def audit_waitlist_queue_drift(self, enr_trma_waitli_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WaitlistQueue threshold drift and integrity digest."""
        enr_trma_waitli_breaches = [x for x in enr_trma_waitli_obs if x < 17.0 or x > 134.0]
        enr_trma_waitli_digest_src = f"ENR:trma:WaitlistQueue:{len(enr_trma_waitli_obs)}:{len(enr_trma_waitli_breaches)}"
        enr_trma_waitli_digest = hashlib.sha256(enr_trma_waitli_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_trma_waitli_ratio = round(len(enr_trma_waitli_breaches) / float(len(enr_trma_waitli_obs)), 4) if enr_trma_waitli_obs else 0.0
        return {
            "entity": "WaitlistQueue",
            "total": len(enr_trma_waitli_obs),
            "breaches": len(enr_trma_waitli_breaches),
            "breach_ratio": enr_trma_waitli_ratio,
            "digest": enr_trma_waitli_digest,
        }

    def filter_waitlist_queue_above_trma(self, min_waitlist_rank: float = 20.5) -> List[EnrollmentTransactionManagerWaitlistQueueRecord]:
        """Return WaitlistQueue records in transaction_manager where waitlist_rank_trma >= threshold."""
        return [r for r in self._enr_trma_waitli_registry.values() if r.waitlist_rank_trma >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_trma(self) -> str:
        """Serialize WaitlistQueue transaction_manager registry state as JSON snapshot."""
        enr_trma_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_trma_stage,
                "waitlist_rank": r.waitlist_rank_trma,
                "score": r.compute_waitlist_queue_score_trma(),
            }
            for r in self._enr_trma_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "transaction_manager", "entity": "WaitlistQueue", "rows": enr_trma_waitli_rows}, indent=2)

@dataclass
class EnrollmentTransactionManagerPrereqCheckRecord:
    """Transaction & Rollback Manager record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_trma_stage: str = "DEFERRED"
    drop_rate_trma: float = 6.8
    enr_trma_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "trma", "prereq_check"])
    enr_trma_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_trma(self, weight: float = 1.69) -> float:
        """Evaluate trma weighted drop_rate score for PrereqCheck."""
        enr_trma_prereq_raw = (self.drop_rate_trma * weight) + 3.8
        enr_trma_prereq_clamped = max(3.0, min(163.0, enr_trma_prereq_raw))
        return round(enr_trma_prereq_clamped, 4)

    def validate_prereq_check_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck transaction_manager invariants and drop_rate bounds [3.0, 163.0]."""
        enr_trma_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_trma_prereq_issues.append("ENR-trma-03: missing prereq_check_id")
        if self.drop_rate_trma < 3.0 or self.drop_rate_trma > 163.0:
            enr_trma_prereq_issues.append(f"ENR-trma-03: drop_rate={self.drop_rate_trma} outside [3.0, 163.0]")
        if self.enrollment_trma_stage not in ENR_TRANSACTION_MANAGER_STATES:
            enr_trma_prereq_issues.append(f"ENR-trma-03: invalid stage {self.enrollment_trma_stage}")
        return len(enr_trma_prereq_issues) == 0, enr_trma_prereq_issues


class EnrollmentTransactionManagerPrereqCheckProcessor:
    """Transaction & Rollback Manager processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 163
    ENR_PREREQ_CHECK_FACTOR = 1.69

    def __init__(self):
        self._enr_trma_prereq_registry: Dict[str, EnrollmentTransactionManagerPrereqCheckRecord] = {}
        self._enr_trma_prereq_audit: List[str] = []

    def upsert_prereq_check_trma(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentTransactionManagerPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in transaction_manager."""
        enr_trma_prereq_rec = EnrollmentTransactionManagerPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_trma_stage=stage,
            drop_rate_trma=float(value),
        )
        self._enr_trma_prereq_registry[rec_id] = enr_trma_prereq_rec
        self._enr_trma_prereq_audit.append(f"ENR:trma:PrereqCheck:{rec_id}={value:.2f}")
        return enr_trma_prereq_rec

    def entropy_prereq_check_buckets(self, enr_trma_prereq_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for PrereqCheck."""
        if not enr_trma_prereq_points:
            return {"entity": "PrereqCheck", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        enr_trma_prereq_lo, enr_trma_prereq_hi = min(enr_trma_prereq_points), max(enr_trma_prereq_points)
        enr_trma_prereq_span = (enr_trma_prereq_hi - enr_trma_prereq_lo) or 1.0
        enr_trma_prereq_hist = [0] * bins
        for enr_trma_prereq_p in enr_trma_prereq_points:
            enr_trma_prereq_bi = min(bins - 1, int(((enr_trma_prereq_p - enr_trma_prereq_lo) / enr_trma_prereq_span) * bins))
            enr_trma_prereq_hist[enr_trma_prereq_bi] += 1
        enr_trma_prereq_tot = float(len(enr_trma_prereq_points))
        enr_trma_prereq_ent = -sum((c / enr_trma_prereq_tot) * math.log2(c / enr_trma_prereq_tot) for c in enr_trma_prereq_hist if c > 0)
        return {
            "entity": "PrereqCheck",
            "bins": enr_trma_prereq_hist,
            "entropy": round(enr_trma_prereq_ent, 4),
        }

    def filter_prereq_check_above_trma(self, min_drop_rate: float = 10.0) -> List[EnrollmentTransactionManagerPrereqCheckRecord]:
        """Return PrereqCheck records in transaction_manager where drop_rate_trma >= threshold."""
        return [r for r in self._enr_trma_prereq_registry.values() if r.drop_rate_trma >= min_drop_rate]

    def export_prereq_check_snapshot_trma(self) -> str:
        """Serialize PrereqCheck transaction_manager registry state as JSON snapshot."""
        enr_trma_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_trma_stage,
                "drop_rate": r.drop_rate_trma,
                "score": r.compute_prereq_check_score_trma(),
            }
            for r in self._enr_trma_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "transaction_manager", "entity": "PrereqCheck", "rows": enr_trma_prereq_rows}, indent=2)

@dataclass
class EnrollmentTransactionManagerDropDeadlineRecord:
    """Transaction & Rollback Manager record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_trma_stage: str = "WITHDRAWN"
    seat_velocity_trma: float = 14.8
    enr_trma_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "trma", "drop_deadline"])
    enr_trma_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_trma(self, weight: float = 1.01) -> float:
        """Evaluate trma weighted seat_velocity score for DropDeadline."""
        enr_trma_drop_d_raw = (self.seat_velocity_trma * weight) + 0.8
        enr_trma_drop_d_clamped = max(14.0, min(192.0, enr_trma_drop_d_raw))
        return round(enr_trma_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline transaction_manager invariants and seat_velocity bounds [14.0, 192.0]."""
        enr_trma_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_trma_drop_d_issues.append("ENR-trma-04: missing drop_deadline_id")
        if self.seat_velocity_trma < 14.0 or self.seat_velocity_trma > 192.0:
            enr_trma_drop_d_issues.append(f"ENR-trma-04: seat_velocity={self.seat_velocity_trma} outside [14.0, 192.0]")
        if self.enrollment_trma_stage not in ENR_TRANSACTION_MANAGER_STATES:
            enr_trma_drop_d_issues.append(f"ENR-trma-04: invalid stage {self.enrollment_trma_stage}")
        return len(enr_trma_drop_d_issues) == 0, enr_trma_drop_d_issues


class EnrollmentTransactionManagerDropDeadlineProcessor:
    """Transaction & Rollback Manager processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 192
    ENR_DROP_DEADLINE_FACTOR = 1.01

    def __init__(self):
        self._enr_trma_drop_d_registry: Dict[str, EnrollmentTransactionManagerDropDeadlineRecord] = {}
        self._enr_trma_drop_d_audit: List[str] = []

    def upsert_drop_deadline_trma(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentTransactionManagerDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in transaction_manager."""
        enr_trma_drop_d_rec = EnrollmentTransactionManagerDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_trma_stage=stage,
            seat_velocity_trma=float(value),
        )
        self._enr_trma_drop_d_registry[rec_id] = enr_trma_drop_d_rec
        self._enr_trma_drop_d_audit.append(f"ENR:trma:DropDeadline:{rec_id}={value:.2f}")
        return enr_trma_drop_d_rec

    def evaluate_drop_deadline_cohort(self, enr_trma_drop_d_samples: List[float]) -> Dict[str, Any]:
        """Compute DropDeadline cohort dispersion and z-score outlier count."""
        if not enr_trma_drop_d_samples:
            return {"entity": "DropDeadline", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        enr_trma_drop_d_scaled = [round((v * self.ENR_DROP_DEADLINE_FACTOR) + 0.8, 4) for v in enr_trma_drop_d_samples]
        enr_trma_drop_d_n = len(enr_trma_drop_d_scaled)
        enr_trma_drop_d_mean = sum(enr_trma_drop_d_scaled) / float(enr_trma_drop_d_n)
        enr_trma_drop_d_var = sum((x - enr_trma_drop_d_mean) ** 2 for x in enr_trma_drop_d_scaled) / float(enr_trma_drop_d_n)
        enr_trma_drop_d_std = math.sqrt(enr_trma_drop_d_var) or 1e-6
        enr_trma_drop_d_outliers = sum(1 for x in enr_trma_drop_d_scaled if abs(x - enr_trma_drop_d_mean) > 2.0 * enr_trma_drop_d_std)
        return {
            "entity": "DropDeadline",
            "metric": "seat_velocity",
            "count": enr_trma_drop_d_n,
            "mean": round(enr_trma_drop_d_mean, 4),
            "std_dev": round(enr_trma_drop_d_std, 4),
            "outliers": enr_trma_drop_d_outliers,
        }

    def filter_drop_deadline_above_trma(self, min_seat_velocity: float = 24.5) -> List[EnrollmentTransactionManagerDropDeadlineRecord]:
        """Return DropDeadline records in transaction_manager where seat_velocity_trma >= threshold."""
        return [r for r in self._enr_trma_drop_d_registry.values() if r.seat_velocity_trma >= min_seat_velocity]

    def export_drop_deadline_snapshot_trma(self) -> str:
        """Serialize DropDeadline transaction_manager registry state as JSON snapshot."""
        enr_trma_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_trma_stage,
                "seat_velocity": r.seat_velocity_trma,
                "score": r.compute_drop_deadline_score_trma(),
            }
            for r in self._enr_trma_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "transaction_manager", "entity": "DropDeadline", "rows": enr_trma_drop_d_rows}, indent=2)

@dataclass
class EnrollmentTransactionManagerCohortRosterRecord:
    """Transaction & Rollback Manager record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_trma_stage: str = "WAITLISTED"
    capacity_pct_trma: float = 27.5
    enr_trma_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "trma", "cohort_roster"])
    enr_trma_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_trma(self, weight: float = 1.18) -> float:
        """Evaluate trma weighted capacity_pct score for CohortRoster."""
        enr_trma_cohort_raw = (self.capacity_pct_trma * weight) + 2.5
        enr_trma_cohort_clamped = max(25.0, min(71.0, enr_trma_cohort_raw))
        return round(enr_trma_cohort_clamped, 4)

    def validate_cohort_roster_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster transaction_manager invariants and capacity_pct bounds [25.0, 71.0]."""
        enr_trma_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_trma_cohort_issues.append("ENR-trma-05: missing cohort_roster_id")
        if self.capacity_pct_trma < 25.0 or self.capacity_pct_trma > 71.0:
            enr_trma_cohort_issues.append(f"ENR-trma-05: capacity_pct={self.capacity_pct_trma} outside [25.0, 71.0]")
        if self.enrollment_trma_stage not in ENR_TRANSACTION_MANAGER_STATES:
            enr_trma_cohort_issues.append(f"ENR-trma-05: invalid stage {self.enrollment_trma_stage}")
        return len(enr_trma_cohort_issues) == 0, enr_trma_cohort_issues


class EnrollmentTransactionManagerCohortRosterProcessor:
    """Transaction & Rollback Manager processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 71
    ENR_COHORT_ROSTER_FACTOR = 1.18

    def __init__(self):
        self._enr_trma_cohort_registry: Dict[str, EnrollmentTransactionManagerCohortRosterRecord] = {}
        self._enr_trma_cohort_audit: List[str] = []

    def upsert_cohort_roster_trma(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentTransactionManagerCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in transaction_manager."""
        enr_trma_cohort_rec = EnrollmentTransactionManagerCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_trma_stage=stage,
            capacity_pct_trma=float(value),
        )
        self._enr_trma_cohort_registry[rec_id] = enr_trma_cohort_rec
        self._enr_trma_cohort_audit.append(f"ENR:trma:CohortRoster:{rec_id}={value:.2f}")
        return enr_trma_cohort_rec

    def smooth_cohort_roster_series(self, enr_trma_cohort_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over CohortRoster capacity_pct time series."""
        if not enr_trma_cohort_series:
            return {"entity": "CohortRoster", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        enr_trma_cohort_ema = enr_trma_cohort_series[0] * self.ENR_COHORT_ROSTER_FACTOR
        enr_trma_cohort_prev = enr_trma_cohort_ema
        for enr_trma_cohort_pt in enr_trma_cohort_series[1:]:
            enr_trma_cohort_prev = enr_trma_cohort_ema
            enr_trma_cohort_adj = (enr_trma_cohort_pt * self.ENR_COHORT_ROSTER_FACTOR) + 2.5
            enr_trma_cohort_ema = (alpha * enr_trma_cohort_adj) + ((1.0 - alpha) * enr_trma_cohort_ema)
        return {
            "entity": "CohortRoster",
            "metric": "capacity_pct",
            "ema": round(enr_trma_cohort_ema, 4),
            "slope": round(enr_trma_cohort_ema - enr_trma_cohort_prev, 4),
        }

    def filter_cohort_roster_above_trma(self, min_capacity_pct: float = 39.0) -> List[EnrollmentTransactionManagerCohortRosterRecord]:
        """Return CohortRoster records in transaction_manager where capacity_pct_trma >= threshold."""
        return [r for r in self._enr_trma_cohort_registry.values() if r.capacity_pct_trma >= min_capacity_pct]

    def export_cohort_roster_snapshot_trma(self) -> str:
        """Serialize CohortRoster transaction_manager registry state as JSON snapshot."""
        enr_trma_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_trma_stage,
                "capacity_pct": r.capacity_pct_trma,
                "score": r.compute_cohort_roster_score_trma(),
            }
            for r in self._enr_trma_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "transaction_manager", "entity": "CohortRoster", "rows": enr_trma_cohort_rows}, indent=2)

@dataclass
class EnrollmentTransactionManagerOverrideTokenRecord:
    """Transaction & Rollback Manager record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_trma_stage: str = "ENROLLED"
    waitlist_rank_trma: float = 15.2
    enr_trma_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "trma", "override_token"])
    enr_trma_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_trma(self, weight: float = 1.35) -> float:
        """Evaluate trma weighted waitlist_rank score for OverrideToken."""
        enr_trma_overri_raw = (self.waitlist_rank_trma * weight) + 4.2
        enr_trma_overri_clamped = max(11.0, min(100.0, enr_trma_overri_raw))
        return round(enr_trma_overri_clamped, 4)

    def validate_override_token_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken transaction_manager invariants and waitlist_rank bounds [11.0, 100.0]."""
        enr_trma_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_trma_overri_issues.append("ENR-trma-06: missing override_token_id")
        if self.waitlist_rank_trma < 11.0 or self.waitlist_rank_trma > 100.0:
            enr_trma_overri_issues.append(f"ENR-trma-06: waitlist_rank={self.waitlist_rank_trma} outside [11.0, 100.0]")
        if self.enrollment_trma_stage not in ENR_TRANSACTION_MANAGER_STATES:
            enr_trma_overri_issues.append(f"ENR-trma-06: invalid stage {self.enrollment_trma_stage}")
        return len(enr_trma_overri_issues) == 0, enr_trma_overri_issues


class EnrollmentTransactionManagerOverrideTokenProcessor:
    """Transaction & Rollback Manager processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 100
    ENR_OVERRIDE_TOKEN_FACTOR = 1.35

    def __init__(self):
        self._enr_trma_overri_registry: Dict[str, EnrollmentTransactionManagerOverrideTokenRecord] = {}
        self._enr_trma_overri_audit: List[str] = []

    def upsert_override_token_trma(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentTransactionManagerOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in transaction_manager."""
        enr_trma_overri_rec = EnrollmentTransactionManagerOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_trma_stage=stage,
            waitlist_rank_trma=float(value),
        )
        self._enr_trma_overri_registry[rec_id] = enr_trma_overri_rec
        self._enr_trma_overri_audit.append(f"ENR:trma:OverrideToken:{rec_id}={value:.2f}")
        return enr_trma_overri_rec

    def quantiles_override_token_band(self, enr_trma_overri_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for OverrideToken waitlist_rank."""
        if not enr_trma_overri_values:
            return {"entity": "OverrideToken", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_trma_overri_sorted = sorted(round(v * self.ENR_OVERRIDE_TOKEN_FACTOR + 4.2, 4) for v in enr_trma_overri_values)
        enr_trma_overri_k = len(enr_trma_overri_sorted) - 1
        enr_trma_overri_p25 = enr_trma_overri_sorted[int(0.25 * enr_trma_overri_k)]
        enr_trma_overri_p50 = enr_trma_overri_sorted[int(0.50 * enr_trma_overri_k)]
        enr_trma_overri_p90 = enr_trma_overri_sorted[int(0.90 * enr_trma_overri_k)]
        return {
            "entity": "OverrideToken",
            "metric": "waitlist_rank",
            "p25": enr_trma_overri_p25,
            "p50": enr_trma_overri_p50,
            "p90": enr_trma_overri_p90,
        }

    def filter_override_token_above_trma(self, min_waitlist_rank: float = 28.5) -> List[EnrollmentTransactionManagerOverrideTokenRecord]:
        """Return OverrideToken records in transaction_manager where waitlist_rank_trma >= threshold."""
        return [r for r in self._enr_trma_overri_registry.values() if r.waitlist_rank_trma >= min_waitlist_rank]

    def export_override_token_snapshot_trma(self) -> str:
        """Serialize OverrideToken transaction_manager registry state as JSON snapshot."""
        enr_trma_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_trma_stage,
                "waitlist_rank": r.waitlist_rank_trma,
                "score": r.compute_override_token_score_trma(),
            }
            for r in self._enr_trma_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "transaction_manager", "entity": "OverrideToken", "rows": enr_trma_overri_rows}, indent=2)
