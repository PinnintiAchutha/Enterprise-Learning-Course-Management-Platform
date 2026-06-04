"""Enterprise LMS Enrollment: Finite State Machine Engine.

Domain Code: ENR | Module: enrollment.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for SeatAllocation, WaitlistQueue, and PrereqCheck.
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

ENR_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
ENR_WORKFLOW_STATE_MACHINE_SEED = 303
ENR_WORKFLOW_STATE_MACHINE_STATES = ('WAITLISTED', 'ENROLLED', 'DEFERRED', 'WITHDRAWN')
ENR_WORKFLOW_STATE_MACHINE_METRICS = ('capacity_pct', 'waitlist_rank', 'drop_rate', 'seat_velocity')


@dataclass
class EnrollmentWorkflowStateMachineDescriptor:
    """Typed descriptor for Enrollment SeatAllocation (ENR)."""
    enrollment_uid: str = field(default_factory=lambda: f"ENR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "SeatAllocation"
    lifecycle_state: str = "WAITLISTED"
    capacity_pct: float = 0.28
    waitlist_rank: float = 1.15
    drop_rate: float = 43.0
    seat_velocity: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["enrollment", "enr", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_enr(self) -> str:
        """Generate deterministic SHA-256 signature for SeatAllocation."""
        raw_str = f"{self.enrollment_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.capacity_pct:.4f}|enr_workflow_state_machine_303"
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

class EnrollmentWorkflowStateMachineMachine:
    """Deterministic finite state machine for Enrollment (ENR)."""

    TRANSITIONS_ENR: Dict[str, Set[str]] = {
        "WAITLISTED": {"ENROLLED", "WITHDRAWN"},
        "ENROLLED": {"DEFERRED", "WITHDRAWN"},
        "DEFERRED": {"WITHDRAWN", "ENROLLED"},
        "WITHDRAWN": set(),
    }

    def __init__(self):
        self._enrollment_states: Dict[str, str] = {}
        self._enrollment_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_seat_allocation_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_waitlist_queue(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for WaitlistQueue to target_state."""
        current = self._enrollment_states.get(entity_id, "WAITLISTED")
        allowed = self.TRANSITIONS_ENR.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed enrollment transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked enrollment transition {current} -> {target_state}"
        self._enrollment_states[entity_id] = target_state
        self._enrollment_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class EnrollmentWorkflowStateMachineSeatAllocationRecord:
    """Finite State Machine Engine record for SeatAllocation in Enrollment (ENR)."""
    seat_allocation_id: str
    enrollment_wostma_stage: str = "WAITLISTED"
    capacity_pct_wostma: float = 5.6
    enr_wostma_seat_a_tags: List[str] = field(default_factory=lambda: ["ENR", "wostma", "seat_allocation"])
    enr_wostma_seat_a_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_seat_allocation_score_wostma(self, weight: float = 1.48) -> float:
        """Evaluate wostma weighted capacity_pct score for SeatAllocation."""
        enr_wostma_seat_a_raw = (self.capacity_pct_wostma * weight) + 1.6
        enr_wostma_seat_a_clamped = max(4.0, min(53.0, enr_wostma_seat_a_raw))
        return round(enr_wostma_seat_a_clamped, 4)

    def validate_seat_allocation_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SeatAllocation workflow_state_machine invariants and capacity_pct bounds [4.0, 53.0]."""
        enr_wostma_seat_a_issues: List[str] = []
        if not self.seat_allocation_id:
            enr_wostma_seat_a_issues.append("ENR-wostma-01: missing seat_allocation_id")
        if self.capacity_pct_wostma < 4.0 or self.capacity_pct_wostma > 53.0:
            enr_wostma_seat_a_issues.append(f"ENR-wostma-01: capacity_pct={self.capacity_pct_wostma} outside [4.0, 53.0]")
        if self.enrollment_wostma_stage not in ENR_WORKFLOW_STATE_MACHINE_STATES:
            enr_wostma_seat_a_issues.append(f"ENR-wostma-01: invalid stage {self.enrollment_wostma_stage}")
        return len(enr_wostma_seat_a_issues) == 0, enr_wostma_seat_a_issues


class EnrollmentWorkflowStateMachineSeatAllocationProcessor:
    """Finite State Machine Engine processor for SeatAllocation within Enrollment (ENR)."""

    ENR_SEAT_ALLOCATION_LIMIT = 53
    ENR_SEAT_ALLOCATION_FACTOR = 1.48

    def __init__(self):
        self._enr_wostma_seat_a_registry: Dict[str, EnrollmentWorkflowStateMachineSeatAllocationRecord] = {}
        self._enr_wostma_seat_a_audit: List[str] = []

    def upsert_seat_allocation_wostma(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentWorkflowStateMachineSeatAllocationRecord:
        """Create or update SeatAllocation record with capacity_pct in workflow_state_machine."""
        enr_wostma_seat_a_rec = EnrollmentWorkflowStateMachineSeatAllocationRecord(
            seat_allocation_id=rec_id,
            enrollment_wostma_stage=stage,
            capacity_pct_wostma=float(value),
        )
        self._enr_wostma_seat_a_registry[rec_id] = enr_wostma_seat_a_rec
        self._enr_wostma_seat_a_audit.append(f"ENR:wostma:SeatAllocation:{rec_id}={value:.2f}")
        return enr_wostma_seat_a_rec

    def smooth_seat_allocation_series(self, enr_wostma_seat_a_series: List[float], alpha: float = 0.18) -> Dict[str, Any]:
        """Apply exponential smoothing over SeatAllocation capacity_pct time series."""
        if not enr_wostma_seat_a_series:
            return {"entity": "SeatAllocation", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        enr_wostma_seat_a_ema = enr_wostma_seat_a_series[0] * self.ENR_SEAT_ALLOCATION_FACTOR
        enr_wostma_seat_a_prev = enr_wostma_seat_a_ema
        for enr_wostma_seat_a_pt in enr_wostma_seat_a_series[1:]:
            enr_wostma_seat_a_prev = enr_wostma_seat_a_ema
            enr_wostma_seat_a_adj = (enr_wostma_seat_a_pt * self.ENR_SEAT_ALLOCATION_FACTOR) + 1.6
            enr_wostma_seat_a_ema = (alpha * enr_wostma_seat_a_adj) + ((1.0 - alpha) * enr_wostma_seat_a_ema)
        return {
            "entity": "SeatAllocation",
            "metric": "capacity_pct",
            "ema": round(enr_wostma_seat_a_ema, 4),
            "slope": round(enr_wostma_seat_a_ema - enr_wostma_seat_a_prev, 4),
        }

    def filter_seat_allocation_above_wostma(self, min_capacity_pct: float = 4.0) -> List[EnrollmentWorkflowStateMachineSeatAllocationRecord]:
        """Return SeatAllocation records in workflow_state_machine where capacity_pct_wostma >= threshold."""
        return [r for r in self._enr_wostma_seat_a_registry.values() if r.capacity_pct_wostma >= min_capacity_pct]

    def export_seat_allocation_snapshot_wostma(self) -> str:
        """Serialize SeatAllocation workflow_state_machine registry state as JSON snapshot."""
        enr_wostma_seat_a_rows = [
            {
                "id": r.seat_allocation_id,
                "stage": r.enrollment_wostma_stage,
                "capacity_pct": r.capacity_pct_wostma,
                "score": r.compute_seat_allocation_score_wostma(),
            }
            for r in self._enr_wostma_seat_a_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "workflow_state_machine", "entity": "SeatAllocation", "rows": enr_wostma_seat_a_rows}, indent=2)

@dataclass
class EnrollmentWorkflowStateMachineWaitlistQueueRecord:
    """Finite State Machine Engine record for WaitlistQueue in Enrollment (ENR)."""
    waitlist_queue_id: str
    enrollment_wostma_stage: str = "ENROLLED"
    waitlist_rank_wostma: float = 18.7
    enr_wostma_waitli_tags: List[str] = field(default_factory=lambda: ["ENR", "wostma", "waitlist_queue"])
    enr_wostma_waitli_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_waitlist_queue_score_wostma(self, weight: float = 1.65) -> float:
        """Evaluate wostma weighted waitlist_rank score for WaitlistQueue."""
        enr_wostma_waitli_raw = (self.waitlist_rank_wostma * weight) + 3.7
        enr_wostma_waitli_clamped = max(15.0, min(82.0, enr_wostma_waitli_raw))
        return round(enr_wostma_waitli_clamped, 4)

    def validate_waitlist_queue_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify WaitlistQueue workflow_state_machine invariants and waitlist_rank bounds [15.0, 82.0]."""
        enr_wostma_waitli_issues: List[str] = []
        if not self.waitlist_queue_id:
            enr_wostma_waitli_issues.append("ENR-wostma-02: missing waitlist_queue_id")
        if self.waitlist_rank_wostma < 15.0 or self.waitlist_rank_wostma > 82.0:
            enr_wostma_waitli_issues.append(f"ENR-wostma-02: waitlist_rank={self.waitlist_rank_wostma} outside [15.0, 82.0]")
        if self.enrollment_wostma_stage not in ENR_WORKFLOW_STATE_MACHINE_STATES:
            enr_wostma_waitli_issues.append(f"ENR-wostma-02: invalid stage {self.enrollment_wostma_stage}")
        return len(enr_wostma_waitli_issues) == 0, enr_wostma_waitli_issues


class EnrollmentWorkflowStateMachineWaitlistQueueProcessor:
    """Finite State Machine Engine processor for WaitlistQueue within Enrollment (ENR)."""

    ENR_WAITLIST_QUEUE_LIMIT = 82
    ENR_WAITLIST_QUEUE_FACTOR = 1.65

    def __init__(self):
        self._enr_wostma_waitli_registry: Dict[str, EnrollmentWorkflowStateMachineWaitlistQueueRecord] = {}
        self._enr_wostma_waitli_audit: List[str] = []

    def upsert_waitlist_queue_wostma(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentWorkflowStateMachineWaitlistQueueRecord:
        """Create or update WaitlistQueue record with waitlist_rank in workflow_state_machine."""
        enr_wostma_waitli_rec = EnrollmentWorkflowStateMachineWaitlistQueueRecord(
            waitlist_queue_id=rec_id,
            enrollment_wostma_stage=stage,
            waitlist_rank_wostma=float(value),
        )
        self._enr_wostma_waitli_registry[rec_id] = enr_wostma_waitli_rec
        self._enr_wostma_waitli_audit.append(f"ENR:wostma:WaitlistQueue:{rec_id}={value:.2f}")
        return enr_wostma_waitli_rec

    def quantiles_waitlist_queue_band(self, enr_wostma_waitli_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WaitlistQueue waitlist_rank."""
        if not enr_wostma_waitli_values:
            return {"entity": "WaitlistQueue", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        enr_wostma_waitli_sorted = sorted(round(v * self.ENR_WAITLIST_QUEUE_FACTOR + 3.7, 4) for v in enr_wostma_waitli_values)
        enr_wostma_waitli_k = len(enr_wostma_waitli_sorted) - 1
        enr_wostma_waitli_p25 = enr_wostma_waitli_sorted[int(0.25 * enr_wostma_waitli_k)]
        enr_wostma_waitli_p50 = enr_wostma_waitli_sorted[int(0.50 * enr_wostma_waitli_k)]
        enr_wostma_waitli_p90 = enr_wostma_waitli_sorted[int(0.90 * enr_wostma_waitli_k)]
        return {
            "entity": "WaitlistQueue",
            "metric": "waitlist_rank",
            "p25": enr_wostma_waitli_p25,
            "p50": enr_wostma_waitli_p50,
            "p90": enr_wostma_waitli_p90,
        }

    def filter_waitlist_queue_above_wostma(self, min_waitlist_rank: float = 18.5) -> List[EnrollmentWorkflowStateMachineWaitlistQueueRecord]:
        """Return WaitlistQueue records in workflow_state_machine where waitlist_rank_wostma >= threshold."""
        return [r for r in self._enr_wostma_waitli_registry.values() if r.waitlist_rank_wostma >= min_waitlist_rank]

    def export_waitlist_queue_snapshot_wostma(self) -> str:
        """Serialize WaitlistQueue workflow_state_machine registry state as JSON snapshot."""
        enr_wostma_waitli_rows = [
            {
                "id": r.waitlist_queue_id,
                "stage": r.enrollment_wostma_stage,
                "waitlist_rank": r.waitlist_rank_wostma,
                "score": r.compute_waitlist_queue_score_wostma(),
            }
            for r in self._enr_wostma_waitli_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "workflow_state_machine", "entity": "WaitlistQueue", "rows": enr_wostma_waitli_rows}, indent=2)

@dataclass
class EnrollmentWorkflowStateMachinePrereqCheckRecord:
    """Finite State Machine Engine record for PrereqCheck in Enrollment (ENR)."""
    prereq_check_id: str
    enrollment_wostma_stage: str = "DEFERRED"
    drop_rate_wostma: float = 2.1
    enr_wostma_prereq_tags: List[str] = field(default_factory=lambda: ["ENR", "wostma", "prereq_check"])
    enr_wostma_prereq_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_prereq_check_score_wostma(self, weight: float = 1.82) -> float:
        """Evaluate wostma weighted drop_rate score for PrereqCheck."""
        enr_wostma_prereq_raw = (self.drop_rate_wostma * weight) + 1.1
        enr_wostma_prereq_clamped = max(1.0, min(111.0, enr_wostma_prereq_raw))
        return round(enr_wostma_prereq_clamped, 4)

    def validate_prereq_check_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PrereqCheck workflow_state_machine invariants and drop_rate bounds [1.0, 111.0]."""
        enr_wostma_prereq_issues: List[str] = []
        if not self.prereq_check_id:
            enr_wostma_prereq_issues.append("ENR-wostma-03: missing prereq_check_id")
        if self.drop_rate_wostma < 1.0 or self.drop_rate_wostma > 111.0:
            enr_wostma_prereq_issues.append(f"ENR-wostma-03: drop_rate={self.drop_rate_wostma} outside [1.0, 111.0]")
        if self.enrollment_wostma_stage not in ENR_WORKFLOW_STATE_MACHINE_STATES:
            enr_wostma_prereq_issues.append(f"ENR-wostma-03: invalid stage {self.enrollment_wostma_stage}")
        return len(enr_wostma_prereq_issues) == 0, enr_wostma_prereq_issues


class EnrollmentWorkflowStateMachinePrereqCheckProcessor:
    """Finite State Machine Engine processor for PrereqCheck within Enrollment (ENR)."""

    ENR_PREREQ_CHECK_LIMIT = 111
    ENR_PREREQ_CHECK_FACTOR = 1.82

    def __init__(self):
        self._enr_wostma_prereq_registry: Dict[str, EnrollmentWorkflowStateMachinePrereqCheckRecord] = {}
        self._enr_wostma_prereq_audit: List[str] = []

    def upsert_prereq_check_wostma(self, rec_id: str, value: float, stage: str = "DEFERRED") -> EnrollmentWorkflowStateMachinePrereqCheckRecord:
        """Create or update PrereqCheck record with drop_rate in workflow_state_machine."""
        enr_wostma_prereq_rec = EnrollmentWorkflowStateMachinePrereqCheckRecord(
            prereq_check_id=rec_id,
            enrollment_wostma_stage=stage,
            drop_rate_wostma=float(value),
        )
        self._enr_wostma_prereq_registry[rec_id] = enr_wostma_prereq_rec
        self._enr_wostma_prereq_audit.append(f"ENR:wostma:PrereqCheck:{rec_id}={value:.2f}")
        return enr_wostma_prereq_rec

    def audit_prereq_check_drift(self, enr_wostma_prereq_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PrereqCheck threshold drift and integrity digest."""
        enr_wostma_prereq_breaches = [x for x in enr_wostma_prereq_obs if x < 1.0 or x > 111.0]
        enr_wostma_prereq_digest_src = f"ENR:wostma:PrereqCheck:{len(enr_wostma_prereq_obs)}:{len(enr_wostma_prereq_breaches)}"
        enr_wostma_prereq_digest = hashlib.sha256(enr_wostma_prereq_digest_src.encode("utf-8")).hexdigest()[:16]
        enr_wostma_prereq_ratio = round(len(enr_wostma_prereq_breaches) / float(len(enr_wostma_prereq_obs)), 4) if enr_wostma_prereq_obs else 0.0
        return {
            "entity": "PrereqCheck",
            "total": len(enr_wostma_prereq_obs),
            "breaches": len(enr_wostma_prereq_breaches),
            "breach_ratio": enr_wostma_prereq_ratio,
            "digest": enr_wostma_prereq_digest,
        }

    def filter_prereq_check_above_wostma(self, min_drop_rate: float = 8.0) -> List[EnrollmentWorkflowStateMachinePrereqCheckRecord]:
        """Return PrereqCheck records in workflow_state_machine where drop_rate_wostma >= threshold."""
        return [r for r in self._enr_wostma_prereq_registry.values() if r.drop_rate_wostma >= min_drop_rate]

    def export_prereq_check_snapshot_wostma(self) -> str:
        """Serialize PrereqCheck workflow_state_machine registry state as JSON snapshot."""
        enr_wostma_prereq_rows = [
            {
                "id": r.prereq_check_id,
                "stage": r.enrollment_wostma_stage,
                "drop_rate": r.drop_rate_wostma,
                "score": r.compute_prereq_check_score_wostma(),
            }
            for r in self._enr_wostma_prereq_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "workflow_state_machine", "entity": "PrereqCheck", "rows": enr_wostma_prereq_rows}, indent=2)

@dataclass
class EnrollmentWorkflowStateMachineDropDeadlineRecord:
    """Finite State Machine Engine record for DropDeadline in Enrollment (ENR)."""
    drop_deadline_id: str
    enrollment_wostma_stage: str = "WITHDRAWN"
    seat_velocity_wostma: float = 15.2
    enr_wostma_drop_d_tags: List[str] = field(default_factory=lambda: ["ENR", "wostma", "drop_deadline"])
    enr_wostma_drop_d_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_drop_deadline_score_wostma(self, weight: float = 1.14) -> float:
        """Evaluate wostma weighted seat_velocity score for DropDeadline."""
        enr_wostma_drop_d_raw = (self.seat_velocity_wostma * weight) + 3.2
        enr_wostma_drop_d_clamped = max(12.0, min(140.0, enr_wostma_drop_d_raw))
        return round(enr_wostma_drop_d_clamped, 4)

    def validate_drop_deadline_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DropDeadline workflow_state_machine invariants and seat_velocity bounds [12.0, 140.0]."""
        enr_wostma_drop_d_issues: List[str] = []
        if not self.drop_deadline_id:
            enr_wostma_drop_d_issues.append("ENR-wostma-04: missing drop_deadline_id")
        if self.seat_velocity_wostma < 12.0 or self.seat_velocity_wostma > 140.0:
            enr_wostma_drop_d_issues.append(f"ENR-wostma-04: seat_velocity={self.seat_velocity_wostma} outside [12.0, 140.0]")
        if self.enrollment_wostma_stage not in ENR_WORKFLOW_STATE_MACHINE_STATES:
            enr_wostma_drop_d_issues.append(f"ENR-wostma-04: invalid stage {self.enrollment_wostma_stage}")
        return len(enr_wostma_drop_d_issues) == 0, enr_wostma_drop_d_issues


class EnrollmentWorkflowStateMachineDropDeadlineProcessor:
    """Finite State Machine Engine processor for DropDeadline within Enrollment (ENR)."""

    ENR_DROP_DEADLINE_LIMIT = 140
    ENR_DROP_DEADLINE_FACTOR = 1.14

    def __init__(self):
        self._enr_wostma_drop_d_registry: Dict[str, EnrollmentWorkflowStateMachineDropDeadlineRecord] = {}
        self._enr_wostma_drop_d_audit: List[str] = []

    def upsert_drop_deadline_wostma(self, rec_id: str, value: float, stage: str = "WITHDRAWN") -> EnrollmentWorkflowStateMachineDropDeadlineRecord:
        """Create or update DropDeadline record with seat_velocity in workflow_state_machine."""
        enr_wostma_drop_d_rec = EnrollmentWorkflowStateMachineDropDeadlineRecord(
            drop_deadline_id=rec_id,
            enrollment_wostma_stage=stage,
            seat_velocity_wostma=float(value),
        )
        self._enr_wostma_drop_d_registry[rec_id] = enr_wostma_drop_d_rec
        self._enr_wostma_drop_d_audit.append(f"ENR:wostma:DropDeadline:{rec_id}={value:.2f}")
        return enr_wostma_drop_d_rec

    def entropy_drop_deadline_buckets(self, enr_wostma_drop_d_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for DropDeadline."""
        if not enr_wostma_drop_d_points:
            return {"entity": "DropDeadline", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        enr_wostma_drop_d_lo, enr_wostma_drop_d_hi = min(enr_wostma_drop_d_points), max(enr_wostma_drop_d_points)
        enr_wostma_drop_d_span = (enr_wostma_drop_d_hi - enr_wostma_drop_d_lo) or 1.0
        enr_wostma_drop_d_hist = [0] * bins
        for enr_wostma_drop_d_p in enr_wostma_drop_d_points:
            enr_wostma_drop_d_bi = min(bins - 1, int(((enr_wostma_drop_d_p - enr_wostma_drop_d_lo) / enr_wostma_drop_d_span) * bins))
            enr_wostma_drop_d_hist[enr_wostma_drop_d_bi] += 1
        enr_wostma_drop_d_tot = float(len(enr_wostma_drop_d_points))
        enr_wostma_drop_d_ent = -sum((c / enr_wostma_drop_d_tot) * math.log2(c / enr_wostma_drop_d_tot) for c in enr_wostma_drop_d_hist if c > 0)
        return {
            "entity": "DropDeadline",
            "bins": enr_wostma_drop_d_hist,
            "entropy": round(enr_wostma_drop_d_ent, 4),
        }

    def filter_drop_deadline_above_wostma(self, min_seat_velocity: float = 22.5) -> List[EnrollmentWorkflowStateMachineDropDeadlineRecord]:
        """Return DropDeadline records in workflow_state_machine where seat_velocity_wostma >= threshold."""
        return [r for r in self._enr_wostma_drop_d_registry.values() if r.seat_velocity_wostma >= min_seat_velocity]

    def export_drop_deadline_snapshot_wostma(self) -> str:
        """Serialize DropDeadline workflow_state_machine registry state as JSON snapshot."""
        enr_wostma_drop_d_rows = [
            {
                "id": r.drop_deadline_id,
                "stage": r.enrollment_wostma_stage,
                "seat_velocity": r.seat_velocity_wostma,
                "score": r.compute_drop_deadline_score_wostma(),
            }
            for r in self._enr_wostma_drop_d_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "workflow_state_machine", "entity": "DropDeadline", "rows": enr_wostma_drop_d_rows}, indent=2)

@dataclass
class EnrollmentWorkflowStateMachineCohortRosterRecord:
    """Finite State Machine Engine record for CohortRoster in Enrollment (ENR)."""
    cohort_roster_id: str
    enrollment_wostma_stage: str = "WAITLISTED"
    capacity_pct_wostma: float = 23.6
    enr_wostma_cohort_tags: List[str] = field(default_factory=lambda: ["ENR", "wostma", "cohort_roster"])
    enr_wostma_cohort_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_cohort_roster_score_wostma(self, weight: float = 1.31) -> float:
        """Evaluate wostma weighted capacity_pct score for CohortRoster."""
        enr_wostma_cohort_raw = (self.capacity_pct_wostma * weight) + 0.6
        enr_wostma_cohort_clamped = max(23.0, min(169.0, enr_wostma_cohort_raw))
        return round(enr_wostma_cohort_clamped, 4)

    def validate_cohort_roster_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CohortRoster workflow_state_machine invariants and capacity_pct bounds [23.0, 169.0]."""
        enr_wostma_cohort_issues: List[str] = []
        if not self.cohort_roster_id:
            enr_wostma_cohort_issues.append("ENR-wostma-05: missing cohort_roster_id")
        if self.capacity_pct_wostma < 23.0 or self.capacity_pct_wostma > 169.0:
            enr_wostma_cohort_issues.append(f"ENR-wostma-05: capacity_pct={self.capacity_pct_wostma} outside [23.0, 169.0]")
        if self.enrollment_wostma_stage not in ENR_WORKFLOW_STATE_MACHINE_STATES:
            enr_wostma_cohort_issues.append(f"ENR-wostma-05: invalid stage {self.enrollment_wostma_stage}")
        return len(enr_wostma_cohort_issues) == 0, enr_wostma_cohort_issues


class EnrollmentWorkflowStateMachineCohortRosterProcessor:
    """Finite State Machine Engine processor for CohortRoster within Enrollment (ENR)."""

    ENR_COHORT_ROSTER_LIMIT = 169
    ENR_COHORT_ROSTER_FACTOR = 1.31

    def __init__(self):
        self._enr_wostma_cohort_registry: Dict[str, EnrollmentWorkflowStateMachineCohortRosterRecord] = {}
        self._enr_wostma_cohort_audit: List[str] = []

    def upsert_cohort_roster_wostma(self, rec_id: str, value: float, stage: str = "WAITLISTED") -> EnrollmentWorkflowStateMachineCohortRosterRecord:
        """Create or update CohortRoster record with capacity_pct in workflow_state_machine."""
        enr_wostma_cohort_rec = EnrollmentWorkflowStateMachineCohortRosterRecord(
            cohort_roster_id=rec_id,
            enrollment_wostma_stage=stage,
            capacity_pct_wostma=float(value),
        )
        self._enr_wostma_cohort_registry[rec_id] = enr_wostma_cohort_rec
        self._enr_wostma_cohort_audit.append(f"ENR:wostma:CohortRoster:{rec_id}={value:.2f}")
        return enr_wostma_cohort_rec

    def evaluate_cohort_roster_cohort(self, enr_wostma_cohort_samples: List[float]) -> Dict[str, Any]:
        """Compute CohortRoster cohort dispersion and z-score outlier count."""
        if not enr_wostma_cohort_samples:
            return {"entity": "CohortRoster", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        enr_wostma_cohort_scaled = [round((v * self.ENR_COHORT_ROSTER_FACTOR) + 0.6, 4) for v in enr_wostma_cohort_samples]
        enr_wostma_cohort_n = len(enr_wostma_cohort_scaled)
        enr_wostma_cohort_mean = sum(enr_wostma_cohort_scaled) / float(enr_wostma_cohort_n)
        enr_wostma_cohort_var = sum((x - enr_wostma_cohort_mean) ** 2 for x in enr_wostma_cohort_scaled) / float(enr_wostma_cohort_n)
        enr_wostma_cohort_std = math.sqrt(enr_wostma_cohort_var) or 1e-6
        enr_wostma_cohort_outliers = sum(1 for x in enr_wostma_cohort_scaled if abs(x - enr_wostma_cohort_mean) > 2.0 * enr_wostma_cohort_std)
        return {
            "entity": "CohortRoster",
            "metric": "capacity_pct",
            "count": enr_wostma_cohort_n,
            "mean": round(enr_wostma_cohort_mean, 4),
            "std_dev": round(enr_wostma_cohort_std, 4),
            "outliers": enr_wostma_cohort_outliers,
        }

    def filter_cohort_roster_above_wostma(self, min_capacity_pct: float = 37.0) -> List[EnrollmentWorkflowStateMachineCohortRosterRecord]:
        """Return CohortRoster records in workflow_state_machine where capacity_pct_wostma >= threshold."""
        return [r for r in self._enr_wostma_cohort_registry.values() if r.capacity_pct_wostma >= min_capacity_pct]

    def export_cohort_roster_snapshot_wostma(self) -> str:
        """Serialize CohortRoster workflow_state_machine registry state as JSON snapshot."""
        enr_wostma_cohort_rows = [
            {
                "id": r.cohort_roster_id,
                "stage": r.enrollment_wostma_stage,
                "capacity_pct": r.capacity_pct_wostma,
                "score": r.compute_cohort_roster_score_wostma(),
            }
            for r in self._enr_wostma_cohort_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "workflow_state_machine", "entity": "CohortRoster", "rows": enr_wostma_cohort_rows}, indent=2)

@dataclass
class EnrollmentWorkflowStateMachineOverrideTokenRecord:
    """Finite State Machine Engine record for OverrideToken in Enrollment (ENR)."""
    override_token_id: str
    enrollment_wostma_stage: str = "ENROLLED"
    waitlist_rank_wostma: float = 11.7
    enr_wostma_overri_tags: List[str] = field(default_factory=lambda: ["ENR", "wostma", "override_token"])
    enr_wostma_overri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_override_token_score_wostma(self, weight: float = 1.48) -> float:
        """Evaluate wostma weighted waitlist_rank score for OverrideToken."""
        enr_wostma_overri_raw = (self.waitlist_rank_wostma * weight) + 2.7
        enr_wostma_overri_clamped = max(9.0, min(198.0, enr_wostma_overri_raw))
        return round(enr_wostma_overri_clamped, 4)

    def validate_override_token_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify OverrideToken workflow_state_machine invariants and waitlist_rank bounds [9.0, 198.0]."""
        enr_wostma_overri_issues: List[str] = []
        if not self.override_token_id:
            enr_wostma_overri_issues.append("ENR-wostma-06: missing override_token_id")
        if self.waitlist_rank_wostma < 9.0 or self.waitlist_rank_wostma > 198.0:
            enr_wostma_overri_issues.append(f"ENR-wostma-06: waitlist_rank={self.waitlist_rank_wostma} outside [9.0, 198.0]")
        if self.enrollment_wostma_stage not in ENR_WORKFLOW_STATE_MACHINE_STATES:
            enr_wostma_overri_issues.append(f"ENR-wostma-06: invalid stage {self.enrollment_wostma_stage}")
        return len(enr_wostma_overri_issues) == 0, enr_wostma_overri_issues


class EnrollmentWorkflowStateMachineOverrideTokenProcessor:
    """Finite State Machine Engine processor for OverrideToken within Enrollment (ENR)."""

    ENR_OVERRIDE_TOKEN_LIMIT = 198
    ENR_OVERRIDE_TOKEN_FACTOR = 1.48

    def __init__(self):
        self._enr_wostma_overri_registry: Dict[str, EnrollmentWorkflowStateMachineOverrideTokenRecord] = {}
        self._enr_wostma_overri_audit: List[str] = []

    def upsert_override_token_wostma(self, rec_id: str, value: float, stage: str = "ENROLLED") -> EnrollmentWorkflowStateMachineOverrideTokenRecord:
        """Create or update OverrideToken record with waitlist_rank in workflow_state_machine."""
        enr_wostma_overri_rec = EnrollmentWorkflowStateMachineOverrideTokenRecord(
            override_token_id=rec_id,
            enrollment_wostma_stage=stage,
            waitlist_rank_wostma=float(value),
        )
        self._enr_wostma_overri_registry[rec_id] = enr_wostma_overri_rec
        self._enr_wostma_overri_audit.append(f"ENR:wostma:OverrideToken:{rec_id}={value:.2f}")
        return enr_wostma_overri_rec

    def smooth_override_token_series(self, enr_wostma_overri_series: List[float], alpha: float = 0.23) -> Dict[str, Any]:
        """Apply exponential smoothing over OverrideToken waitlist_rank time series."""
        if not enr_wostma_overri_series:
            return {"entity": "OverrideToken", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        enr_wostma_overri_ema = enr_wostma_overri_series[0] * self.ENR_OVERRIDE_TOKEN_FACTOR
        enr_wostma_overri_prev = enr_wostma_overri_ema
        for enr_wostma_overri_pt in enr_wostma_overri_series[1:]:
            enr_wostma_overri_prev = enr_wostma_overri_ema
            enr_wostma_overri_adj = (enr_wostma_overri_pt * self.ENR_OVERRIDE_TOKEN_FACTOR) + 2.7
            enr_wostma_overri_ema = (alpha * enr_wostma_overri_adj) + ((1.0 - alpha) * enr_wostma_overri_ema)
        return {
            "entity": "OverrideToken",
            "metric": "waitlist_rank",
            "ema": round(enr_wostma_overri_ema, 4),
            "slope": round(enr_wostma_overri_ema - enr_wostma_overri_prev, 4),
        }

    def filter_override_token_above_wostma(self, min_waitlist_rank: float = 26.5) -> List[EnrollmentWorkflowStateMachineOverrideTokenRecord]:
        """Return OverrideToken records in workflow_state_machine where waitlist_rank_wostma >= threshold."""
        return [r for r in self._enr_wostma_overri_registry.values() if r.waitlist_rank_wostma >= min_waitlist_rank]

    def export_override_token_snapshot_wostma(self) -> str:
        """Serialize OverrideToken workflow_state_machine registry state as JSON snapshot."""
        enr_wostma_overri_rows = [
            {
                "id": r.override_token_id,
                "stage": r.enrollment_wostma_stage,
                "waitlist_rank": r.waitlist_rank_wostma,
                "score": r.compute_override_token_score_wostma(),
            }
            for r in self._enr_wostma_overri_registry.values()
        ]
        return json.dumps({"domain": "enrollment", "module": "workflow_state_machine", "entity": "OverrideToken", "rows": enr_wostma_overri_rows}, indent=2)
