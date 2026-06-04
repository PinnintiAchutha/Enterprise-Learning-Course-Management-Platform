"""Enterprise LMS Enrollment: Cryptographic Audit Recorder.

Domain Code: ENR | Module: enrollment.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_AUDIT_RECORDER_VERSION = "2.6.7"
ENR_AUDIT_RECORDER_SEED = 247
ENR_AUDIT_RECORDER_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_AUDIT_RECORDER_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentAuditRecorderDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.72
    waitlist_rank: float = 1.35
    drop_rate: float = 77.0
    seat_velocity: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_audit_recorder_247"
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

class EnrollmentAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Enrollment (ENR)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"enr_audit_recorder_247_genesis").hexdigest()
        self._enrollment_blocks: List[Dict[str, Any]] = []

    def append_seat_allocation_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable SeatAllocation audit block linked to previous SHA-256 digest."""
        prev = self._enrollment_blocks[-1]["block_hash"] if self._enrollment_blocks else self._genesis
        seq = len(self._enrollment_blocks) + 1
        body = {
            "seq": seq,
            "domain": "enrollment",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._enrollment_blocks.append(body)
        return body

    def verify_waitlist_queue_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full WaitlistQueue ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._enrollment_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class EnrollmentAuditRecorderSeatAllocationRecord:
    """Cryptographic Audit Recorder record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_aure_stage: str = "WAITLISTED"
    capacity_pct_aure: float = 26.6
    enr_aure_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "aure", "seat_allocation"])
    enr_aure_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_aure(self, weight: float = 1.77) -> float:
        """Evaluate aure weighted capacity_pct score for SeatAllocation."""
        enr_aure_seat_a_raw = (self.capacity_pct_aure * weight) + 3.6
        enr_aure_seat_a_clamped = max(23.0, min(147.0, enr_aure_seat_a_raw))
        return round(enr_aure_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation audit_recorder invariants and capacity_pct bounds [23.0, 147.0]."""
        enr_aure_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_aure_seat_a_issues.append("ENR-aure-01: missing seat_allocation_id")
        if self.capacity_pct_aure < 23.0 or self.capacity_pct_aure > 147.0:
            enr_aure_seat_a_issues.append(f"ENR-aure-01: capacity_pct={self.capacity_pct_aure} outside [23.0, 147.0]")
        if self.enrollment_aure_stage not in ENR_AUDIT_RECORDER_STATES:
            enr_aure_seat_a_issues.append(f"ENR-aure-01: invalid stage {self.enrollment_aure_stage}")
        return len(enr_aure_seat_a_issues) == 0, enr_aure_seat_a_issues


class EnrollmentAuditRecorderSeatAllocationProcessor:
    """Cryptographic Audit Recorder processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 147
    ENR_SEAT_ALLOCATION_FACTOR = 1.77

    def __init__(self):
        self._enr_aure_seat_a_registry: Dict[str, EnrollmentAuditRecorderSeatAllocationRecord] = {}
        self._enr_aure_seat_a_audit: List[str] = []

    def upsert_seat_allocation_aure(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentAuditRecorderSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in audit_recorder."""
        enr_aure_seat_a_rec = EnrollmentAuditRecorderSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_aure_stage=stage,
            capacity_pct_aure=float(value),
        )
        self._enr_aure_seat_a_registry[rec_id] = enr_aure_seat_a_rec
        self._enr_aure_seat_a_audit.append(f"ENR:aure:SeatAllocation:{rec_id}={value:.2f}")
        return enr_aure_seat_a_rec

    def audit_seat_allocation_drift(self, enr_aure_seat_a_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SeatAllocation threshold drift and integrity digest."""
        enr_aure_seat_a_breaches = [x for x in enr_aure_seat_a_obs if x < 23.0 or x > 147.0]
        enr_aure_seat_a_digest_src = f"ENR:aure:SeatAllocation:{len(enr_aure_seat_a_obs)}:{len(enr_aure_seat_a_breaches)}"
        enr_aure_seat_a_digest = hashlib.sha256(enr_aure_seat_a_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_aure_seat_a_ratio = round(len(enr_aure_seat_a_breaches) / float(len(enr_aure_seat_a_obs)), 4) if enr_aure_seat_a_obs else 0.0
        return {
            "entity": "SeatAllocation",
            "total": len(enr_aure_seat_a_obs),
            "breaches": len(enr_aure_seat_a_breaches),
            "breach_ratio": enr_aure_seat_a_ratio,
            "digest": enr_aure_seat_a_digest,
        }

    def filter_seat_allocation_above_aure(self, min_capacity_pct: float = 23.0) -> List[EnrollmentAuditRecorderSeatAllocationRecord]:
        """Return SeatAllocation records in audit_recorder where capacity_pct_aure >= threshold."""
        return [r for r in self._enr_aure_seat_a_registry.values() if r.capacity_pct_aure >= min_capacity_pct]

    def export_seat_allocation_snapshot_aure(self) -> str:
        """Serialize SeatAllocation audit_recorder registry state as JSON snapshot."""
        enr_aure_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_aure_stage,
                "capacity_pct": r.capacity_pct_aure,
                "score": r.compute_seat_allocation_score_aure(),
            }
            for r in self._enr_aure_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "audit_recorder", "entity": "SeatAllocation", "rows": enr_aure_seat_a_rows}, indent=2)

@dataclass
class EnrollmentAuditRecorderWaitlistQueueRecord:
    """Cryptographic Audit Recorder record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_aure_stage: str = "ENROLLED"
    waitlist_rank_aure: float = 9.1
    enr_aure_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "aure", "waitlist_queue"])
    enr_aure_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_aure(self, weight: float = 1.09) -> float:
        """Evaluate aure weighted waitlist_rank score for WaitlistQueue."""
        enr_aure_waitli_raw = (self.waitlist_rank_aure * weight) + 0.1
        enr_aure_waitli_clamped = max(9.0, min(176.0, enr_aure_waitli_raw))
        return round(enr_aure_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue audit_recorder invariants and waitlist_rank bounds [9.0, 176.0]."""
        enr_aure_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_aure_waitli_issues.append("ENR-aure-02: missing waitlist_queue_id")
        if self.waitlist_rank_aure < 9.0 or self.waitlist_rank_aure > 176.0:
            enr_aure_waitli_issues.append(f"ENR-aure-02: waitlist_rank={self.waitlist_rank_aure} outside [9.0, 176.0]")
        if self.enrollment_aure_stage not in ENR_AUDIT_RECORDER_STATES:
            enr_aure_waitli_issues.append(f"ENR-aure-02: invalid stage {self.enrollment_aure_stage}")
        return len(enr_aure_waitli_issues) == 0, enr_aure_waitli_issues


class EnrollmentAuditRecorderWaitlistQueueProcessor:
    """Cryptographic Audit Recorder processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 176
    ENR_WAITLIST_QUEUE_FACTOR = 1.09

    def __init__(self):
        self._enr_aure_waitli_registry: Dict[str, EnrollmentAuditRecorderWaitlistQueueRecord] = {}
        self._enr_aure_waitli_audit: List[str] = []

    def upsert_waitlist_queue_aure(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentAuditRecorderWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in audit_recorder."""
        enr_aure_waitli_rec = EnrollmentAuditRecorderWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_aure_stage=stage,
            waitlist_rank_aure=float(value),
        )
        self._enr_aure_waitli_registry[rec_id] = enr_aure_waitli_rec
        self._enr_aure_waitli_audit.append(f"ENR:aure:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_aure_waitli_rec

    def entropy_waitlist_queue_buckets(self, enr_aure_waitli_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for WaitlistQueue."""
        if not enr_aure_waitli_points:
            return {"entity": "WaitlistQueue", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        enr_aure_waitli_lo, enr_aure_waitli_hi = min(enr_aure_waitli_points), max(enr_aure_waitli_points)
        enr_aure_waitli_span = (enr_aure_waitli_hi - enr_aure_waitli_lo) or 1.0
        enr_aure_waitli_hist = [0] * bins
        for enr_aure_waitli_p in enr_aure_waitli_points:
            enr_aure_waitli_bi = min(bins - 1, int(((enr_aure_waitli_p - enr_aure_waitli_lo) / enr_aure_waitli_span) * bins))
            enr_aure_waitli_hist[enr_aure_waitli_bi] += 1
        enr_aure_waitli_tot = float(len(enr_aure_waitli_points))
        enr_aure_waitli_ent = -sum((c / enr_aure_waitli_tot) * math.log2(c / enr_aure_waitli_tot) for c in enr_aure_waitli_hist if c > 0)
        return {
            "entity": "WaitlistQueue",
            "bins": enr_aure_waitli_hist,
            "entropy": round(enr_aure_waitli_ent, 4),
        }

    def filter_waitlist_queue_above_aure(self, min_waitlist_rank: float = 12.5) -> List[EnrollmentAuditRecorderWaitlistQueueRecord]:
        """Return WaitlistQueue records in audit_recorder where waitlist_rank_aure >= threshold."""
        return [r for r in self._enr_aure_waitli_registry.values() if r.waitlist_rank_aure >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_aure(self) -> str:
        """Serialize WaitlistQueue audit_recorder registry state as JSON snapshot."""
        enr_aure_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_aure_stage,
                "waitlist_rank": r.waitlist_rank_aure,
                "score": r.compute_waitlist_queue_score_aure(),
            }
            for r in self._enr_aure_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "audit_recorder", "entity": "WaitlistQueue", "rows": enr_aure_waitli_rows}, indent=2)

@dataclass
class EnrollmentAuditRecorderPrereqCheckRecord:
    """Cryptographic Audit Recorder record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_aure_stage: str = "DEFERRED"
    drop_rate_aure: float = 21.3
    enr_aure_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "aure", "prereq_check"])
    enr_aure_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_aure(self, weight: float = 1.26) -> float:
        """Evaluate aure weighted drop_rate score for PrereqCheck."""
        enr_aure_prereq_raw = (self.drop_rate_aure * weight) + 1.3
        enr_aure_prereq_clamped = max(20.0, min(55.0, enr_aure_prereq_raw))
        return round(enr_aure_prereq_clamped, 4)

    def validate_prereq_check_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck audit_recorder invariants and drop_rate bounds [20.0, 55.0]."""
        enr_aure_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_aure_prereq_issues.append("ENR-aure-03: missing prereq_check_id")
        if self.drop_rate_aure < 20.0 or self.drop_rate_aure > 55.0:
            enr_aure_prereq_issues.append(f"ENR-aure-03: drop_rate={self.drop_rate_aure} outside [20.0, 55.0]")
        if self.enrollment_aure_stage not in ENR_AUDIT_RECORDER_STATES:
            enr_aure_prereq_issues.append(f"ENR-aure-03: invalid stage {self.enrollment_aure_stage}")
        return len(enr_aure_prereq_issues) == 0, enr_aure_prereq_issues


class EnrollmentAuditRecorderPrereqCheckProcessor:
    """Cryptographic Audit Recorder processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 55
    ENR_PREREQ_CHECK_FACTOR = 1.26

    def __init__(self):
        self._enr_aure_prereq_registry: Dict[str, EnrollmentAuditRecorderPrereqCheckRecord] = {}
        self._enr_aure_prereq_audit: List[str] = []

    def upsert_prereq_check_aure(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentAuditRecorderPrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in audit_recorder."""
        enr_aure_prereq_rec = EnrollmentAuditRecorderPrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_aure_stage=stage,
            drop_rate_aure=float(value),
        )
        self._enr_aure_prereq_registry[rec_id] = enr_aure_prereq_rec
        self._enr_aure_prereq_audit.append(f"ENR:aure:PrereqCheck:{rec_id}={value:.2f}")
        return enr_aure_prereq_rec

    def evaluate_prereq_check_cohort(self, enr_aure_prereq_samples: List[float]) -> Dict[str, Any]:
        """Compute PrereqCheck cohort dispersion and z-score outlier count."""
        if not enr_aure_prereq_samples:
            return {"entity": "PrereqCheck", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        enr_aure_prereq_scaled = [round((v * self.ENR_PREREQ_CHECK_FACTOR) + 1.3, 4) for v in enr_aure_prereq_samples]
        enr_aure_prereq_n = len(enr_aure_prereq_scaled)
        enr_aure_prereq_mean = sum(enr_aure_prereq_scaled) / float(enr_aure_prereq_n)
        enr_aure_prereq_var = sum((x - enr_aure_prereq_mean) ** 2 for x in enr_aure_prereq_scaled) / float(enr_aure_prereq_n)
        enr_aure_prereq_std = math.sqrt(enr_aure_prereq_var) or 1e-6
        enr_aure_prereq_outliers = sum(1 for x in enr_aure_prereq_scaled if abs(x - enr_aure_prereq_mean) > 2.0 * enr_aure_prereq_std)
        return {
            "entity": "PrereqCheck",
            "metric": "drop_rate",
            "count": enr_aure_prereq_n,
            "mean": round(enr_aure_prereq_mean, 4),
            "std_dev": round(enr_aure_prereq_std, 4),
            "outliers": enr_aure_prereq_outliers,
        }

    def filter_prereq_check_above_aure(self, min_drop_rate: float = 27.0) -> List[EnrollmentAuditRecorderPrereqCheckRecord]:
        """Return PrereqCheck records in audit_recorder where drop_rate_aure >= threshold."""
        return [r for r in self._enr_aure_prereq_registry.values() if r.drop_rate_aure >= min_drop_rate]

    def export_prereq_check_snapshot_aure(self) -> str:
        """Serialize PrereqCheck audit_recorder registry state as JSON snapshot."""
        enr_aure_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_aure_stage,
                "drop_rate": r.drop_rate_aure,
                "score": r.compute_prereq_check_score_aure(),
            }
            for r in self._enr_aure_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "audit_recorder", "entity": "PrereqCheck", "rows": enr_aure_prereq_rows}, indent=2)

@dataclass
class EnrollmentAuditRecorderDropDeadlineRecord:
    """Cryptographic Audit Recorder record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_aure_stage: str = "WITHDRAWN"
    seat_velocity_aure: float = 8.5
    enr_aure_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "aure", "drop_deadline"])
    enr_aure_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_aure(self, weight: float = 1.43) -> float:
        """Evaluate aure weighted seat_velocity score for DropDeadline."""
        enr_aure_drop_d_raw = (self.seat_velocity_aure * weight) + 2.5
        enr_aure_drop_d_clamped = max(6.0, min(84.0, enr_aure_drop_d_raw))
        return round(enr_aure_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline audit_recorder invariants and seat_velocity bounds [6.0, 84.0]."""
        enr_aure_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_aure_drop_d_issues.append("ENR-aure-04: missing drop_deadline_id")
        if self.seat_velocity_aure < 6.0 or self.seat_velocity_aure > 84.0:
            enr_aure_drop_d_issues.append(f"ENR-aure-04: seat_velocity={self.seat_velocity_aure} outside [6.0, 84.0]")
        if self.enrollment_aure_stage not in ENR_AUDIT_RECORDER_STATES:
            enr_aure_drop_d_issues.append(f"ENR-aure-04: invalid stage {self.enrollment_aure_stage}")
        return len(enr_aure_drop_d_issues) == 0, enr_aure_drop_d_issues


class EnrollmentAuditRecorderDropDeadlineProcessor:
    """Cryptographic Audit Recorder processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 84
    ENR_DROP_DEADLINE_FACTOR = 1.43

    def __init__(self):
        self._enr_aure_drop_d_registry: Dict[str, EnrollmentAuditRecorderDropDeadlineRecord] = {}
        self._enr_aure_drop_d_audit: List[str] = []

    def upsert_drop_deadline_aure(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentAuditRecorderDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in audit_recorder."""
        enr_aure_drop_d_rec = EnrollmentAuditRecorderDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_aure_stage=stage,
            seat_velocity_aure=float(value),
        )
        self._enr_aure_drop_d_registry[rec_id] = enr_aure_drop_d_rec
        self._enr_aure_drop_d_audit.append(f"ENR:aure:DropDeadline:{rec_id}={value:.2f}")
        return enr_aure_drop_d_rec

    def smooth_drop_deadline_series(self, enr_aure_drop_d_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over DropDeadline seat_velocity time series."""
        if not enr_aure_drop_d_series:
            return {"entity": "DropDeadline", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        enr_aure_drop_d_ema = enr_aure_drop_d_series[0] * self.ENR_DROP_DEADLINE_FACTOR
        enr_aure_drop_d_prev = enr_aure_drop_d_ema
        for enr_aure_drop_d_pt in enr_aure_drop_d_series[1:]:
            enr_aure_drop_d_prev = enr_aure_drop_d_ema
            enr_aure_drop_d_adj = (enr_aure_drop_d_pt * self.ENR_DROP_DEADLINE_FACTOR) + 2.5
            enr_aure_drop_d_ema = (alpha * enr_aure_drop_d_adj) + ((1.0 - alpha) * enr_aure_drop_d_ema)
        return {
            "entity": "DropDeadline",
            "metric": "seat_velocity",
            "ema": round(enr_aure_drop_d_ema, 4),
            "slope": round(enr_aure_drop_d_ema - enr_aure_drop_d_prev, 4),
        }

    def filter_drop_deadline_above_aure(self, min_seat_velocity: float = 16.5) -> List[EnrollmentAuditRecorderDropDeadlineRecord]:
        """Return DropDeadline records in audit_recorder where seat_velocity_aure >= threshold."""
        return [r for r in self._enr_aure_drop_d_registry.values() if r.seat_velocity_aure >= min_seat_velocity]

    def export_drop_deadline_snapshot_aure(self) -> str:
        """Serialize DropDeadline audit_recorder registry state as JSON snapshot."""
        enr_aure_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_aure_stage,
                "seat_velocity": r.seat_velocity_aure,
                "score": r.compute_drop_deadline_score_aure(),
            }
            for r in self._enr_aure_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "audit_recorder", "entity": "DropDeadline", "rows": enr_aure_drop_d_rows}, indent=2)

@dataclass
class EnrollmentAuditRecorderCohortRosterRecord:
    """Cryptographic Audit Recorder record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_aure_stage: str = "WAITLISTED"
    capacity_pct_aure: float = 20.7
    enr_aure_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "aure", "cohort_roster"])
    enr_aure_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_aure(self, weight: float = 1.6) -> float:
        """Evaluate aure weighted capacity_pct score for CohortRoster."""
        enr_aure_cohort_raw = (self.capacity_pct_aure * weight) + 3.7
        enr_aure_cohort_clamped = max(17.0, min(113.0, enr_aure_cohort_raw))
        return round(enr_aure_cohort_clamped, 4)

    def validate_cohort_roster_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster audit_recorder invariants and capacity_pct bounds [17.0, 113.0]."""
        enr_aure_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_aure_cohort_issues.append("ENR-aure-05: missing cohort_roster_id")
        if self.capacity_pct_aure < 17.0 or self.capacity_pct_aure > 113.0:
            enr_aure_cohort_issues.append(f"ENR-aure-05: capacity_pct={self.capacity_pct_aure} outside [17.0, 113.0]")
        if self.enrollment_aure_stage not in ENR_AUDIT_RECORDER_STATES:
            enr_aure_cohort_issues.append(f"ENR-aure-05: invalid stage {self.enrollment_aure_stage}")
        return len(enr_aure_cohort_issues) == 0, enr_aure_cohort_issues


class EnrollmentAuditRecorderCohortRosterProcessor:
    """Cryptographic Audit Recorder processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 113
    ENR_COHORT_ROSTER_FACTOR = 1.6

    def __init__(self):
        self._enr_aure_cohort_registry: Dict[str, EnrollmentAuditRecorderCohortRosterRecord] = {}
        self._enr_aure_cohort_audit: List[str] = []

    def upsert_cohort_roster_aure(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentAuditRecorderCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in audit_recorder."""
        enr_aure_cohort_rec = EnrollmentAuditRecorderCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_aure_stage=stage,
            capacity_pct_aure=float(value),
        )
        self._enr_aure_cohort_registry[rec_id] = enr_aure_cohort_rec
        self._enr_aure_cohort_audit.append(f"ENR:aure:CohortRoster:{rec_id}={value:.2f}")
        return enr_aure_cohort_rec

    def quantiles_cohort_roster_band(self, enr_aure_cohort_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CohortRoster capacity_pct."""
        if not enr_aure_cohort_values:
            return {"entity": "CohortRoster", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_aure_cohort_sorted = sorted(round(v * self.ENR_COHORT_ROSTER_FACTOR + 3.7, 4) for v in enr_aure_cohort_values)
        enr_aure_cohort_k = len(enr_aure_cohort_sorted) - 1
        enr_aure_cohort_p25 = enr_aure_cohort_sorted[int(0.25 * enr_aure_cohort_k)]
        enr_aure_cohort_p50 = enr_aure_cohort_sorted[int(0.50 * enr_aure_cohort_k)]
        enr_aure_cohort_p90 = enr_aure_cohort_sorted[int(0.90 * enr_aure_cohort_k)]
        return {
            "entity": "CohortRoster",
            "metric": "capacity_pct",
            "p25": enr_aure_cohort_p25,
            "p50": enr_aure_cohort_p50,
            "p90": enr_aure_cohort_p90,
        }

    def filter_cohort_roster_above_aure(self, min_capacity_pct: float = 31.0) -> List[EnrollmentAuditRecorderCohortRosterRecord]:
        """Return CohortRoster records in audit_recorder where capacity_pct_aure >= threshold."""
        return [r for r in self._enr_aure_cohort_registry.values() if r.capacity_pct_aure >= min_capacity_pct]

    def export_cohort_roster_snapshot_aure(self) -> str:
        """Serialize CohortRoster audit_recorder registry state as JSON snapshot."""
        enr_aure_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_aure_stage,
                "capacity_pct": r.capacity_pct_aure,
                "score": r.compute_cohort_roster_score_aure(),
            }
            for r in self._enr_aure_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "audit_recorder", "entity": "CohortRoster", "rows": enr_aure_cohort_rows}, indent=2)

@dataclass
class EnrollmentAuditRecorderOverrideTokenRecord:
    """Cryptographic Audit Recorder record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_aure_stage: str = "ENROLLED"
    waitlist_rank_aure: float = 3.2
    enr_aure_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "aure", "override_token"])
    enr_aure_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_aure(self, weight: float = 1.77) -> float:
        """Evaluate aure weighted waitlist_rank score for OverrideToken."""
        enr_aure_overri_raw = (self.waitlist_rank_aure * weight) + 0.2
        enr_aure_overri_clamped = max(3.0, min(142.0, enr_aure_overri_raw))
        return round(enr_aure_overri_clamped, 4)

    def validate_override_token_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken audit_recorder invariants and waitlist_rank bounds [3.0, 142.0]."""
        enr_aure_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_aure_overri_issues.append("ENR-aure-06: missing override_token_id")
        if self.waitlist_rank_aure < 3.0 or self.waitlist_rank_aure > 142.0:
            enr_aure_overri_issues.append(f"ENR-aure-06: waitlist_rank={self.waitlist_rank_aure} outside [3.0, 142.0]")
        if self.enrollment_aure_stage not in ENR_AUDIT_RECORDER_STATES:
            enr_aure_overri_issues.append(f"ENR-aure-06: invalid stage {self.enrollment_aure_stage}")
        return len(enr_aure_overri_issues) == 0, enr_aure_overri_issues


class EnrollmentAuditRecorderOverrideTokenProcessor:
    """Cryptographic Audit Recorder processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 142
    ENR_OVERRIDE_TOKEN_FACTOR = 1.77

    def __init__(self):
        self._enr_aure_overri_registry: Dict[str, EnrollmentAuditRecorderOverrideTokenRecord] = {}
        self._enr_aure_overri_audit: List[str] = []

    def upsert_override_token_aure(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentAuditRecorderOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in audit_recorder."""
        enr_aure_overri_rec = EnrollmentAuditRecorderOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_aure_stage=stage,
            waitlist_rank_aure=float(value),
        )
        self._enr_aure_overri_registry[rec_id] = enr_aure_overri_rec
        self._enr_aure_overri_audit.append(f"ENR:aure:OverrideToken:{rec_id}={value:.2f}")
        return enr_aure_overri_rec

    def audit_override_token_drift(self, enr_aure_overri_obs: List[float]) -> Dict[str, Any]:
        """Evaluate OverrideToken threshold drift and integrity digest."""
        enr_aure_overri_breaches = [x for x in enr_aure_overri_obs if x < 3.0 or x > 142.0]
        enr_aure_overri_digest_src = f"ENR:aure:OverrideToken:{len(enr_aure_overri_obs)}:{len(enr_aure_overri_breaches)}"
        enr_aure_overri_digest = hashlib.sha256(enr_aure_overri_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_aure_overri_ratio = round(len(enr_aure_overri_breaches) / float(len(enr_aure_overri_obs)), 4) if enr_aure_overri_obs else 0.0
        return {
            "entity": "OverrideToken",
            "total": len(enr_aure_overri_obs),
            "breaches": len(enr_aure_overri_breaches),
            "breach_ratio": enr_aure_overri_ratio,
            "digest": enr_aure_overri_digest,
        }

    def filter_override_token_above_aure(self, min_waitlist_rank: float = 20.5) -> List[EnrollmentAuditRecorderOverrideTokenRecord]:
        """Return OverrideToken records in audit_recorder where waitlist_rank_aure >= threshold."""
        return [r for r in self._enr_aure_overri_registry.values() if r.waitlist_rank_aure >= min_waitlist_rank]

    def export_override_token_snapshot_aure(self) -> str:
        """Serialize OverrideToken audit_recorder registry state as JSON snapshot."""
        enr_aure_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_aure_stage,
                "waitlist_rank": r.waitlist_rank_aure,
                "score": r.compute_override_token_score_aure(),
            }
            for r in self._enr_aure_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "audit_recorder", "entity": "OverrideToken", "rows": enr_aure_overri_rows}, indent=2)
