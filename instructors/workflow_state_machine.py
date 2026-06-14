"""Enterprise LMS Instructors: Finite State Machine Engine.

Domain Code: INS | Module: instructors.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
INS_WORKFLOW_STATE_MACHINE_SEED = 323
INS_WORKFLOW_STATE_MACHINE_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_WORKFLOW_STATE_MACHINE_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsWorkflowStateMachineDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.48
    eval_rating: float = 2.15
    response_hrs: float = 63.0
    cohort_size: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_workflow_state_machine_323"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_ins_map(self) -> Dict[str, Any]:
        """Convert FacultyProfile descriptor to canonical dictionary."""
        return {
            "instructors_uid": self.instructors_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "teaching_load": self.teaching_load,
            "eval_rating": self.eval_rating,
            "response_hrs": self.response_hrs,
            "cohort_size": self.cohort_size,
            "signature": self.signature_ins(),
        }

class InstructorsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Instructors (INS)."""

    TRANSITIONS_INS: Dict[str, Set[str]] = {
        "ONBOARDED": {"ASSIGNED", "SABBATICAL"},
        "ASSIGNED": {"ACTIVE", "SABBATICAL"},
        "ACTIVE": {"SABBATICAL", "ASSIGNED"},
        "SABBATICAL": set(),
    }

    def __init__(self):
        self._instructors_states: Dict[str, str] = {}
        self._instructors_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_faculty_profile_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_workload_quota(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for WorkloadQuota to target_state."""
        current = self._instructors_states.get(entity_id, "ONBOARDED")
        allowed = self.TRANSITIONS_INS.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed instructors transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked instructors transition {current} -> {target_state}"
        self._instructors_states[entity_id] = target_state
        self._instructors_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class InstructorsWorkflowStateMachineFacultyProfileRecord:
    """Finite State Machine Engine record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_wostma_stage: str = "ONBOARDED"
    teaching_load_wostma: float = 26.9
    ins_wostma_facult_tags: List[str] = field(default_factory=lambda: ["INS", "wostma", "faculty_profile"])
    ins_wostma_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_wostma(self, weight: float = 1.68) -> float:
        """Evaluate wostma weighted teaching_load score for FacultyProfile."""
        ins_wostma_facult_raw = (self.teaching_load_wostma * weight) + 2.9
        ins_wostma_facult_clamped = max(24.0, min(73.0, ins_wostma_facult_raw))
        return round(ins_wostma_facult_clamped, 4)

    def validate_faculty_profile_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile workflow_state_machine invariants and teaching_load bounds [24.0, 73.0]."""
        ins_wostma_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_wostma_facult_issues.append("INS-wostma-01: missing faculty_profile_id")
        if self.teaching_load_wostma < 24.0 or self.teaching_load_wostma > 73.0:
            ins_wostma_facult_issues.append(f"INS-wostma-01: teaching_load={self.teaching_load_wostma} outside [24.0, 73.0]")
        if self.instructors_wostma_stage not in INS_WORKFLOW_STATE_MACHINE_STATES:
            ins_wostma_facult_issues.append(f"INS-wostma-01: invalid stage {self.instructors_wostma_stage}")
        return len(ins_wostma_facult_issues) == 0, ins_wostma_facult_issues


class InstructorsWorkflowStateMachineFacultyProfileProcessor:
    """Finite State Machine Engine processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 73
    INS_FACULTY_PROFILE_FACTOR = 1.68

    def __init__(self):
        self._ins_wostma_facult_registry: Dict[str, InstructorsWorkflowStateMachineFacultyProfileRecord] = {}
        self._ins_wostma_facult_audit: List[str] = []

    def upsert_faculty_profile_wostma(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsWorkflowStateMachineFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in workflow_state_machine."""
        ins_wostma_facult_rec = InstructorsWorkflowStateMachineFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_wostma_stage=stage,
            teaching_load_wostma=float(value),
        )
        self._ins_wostma_facult_registry[rec_id] = ins_wostma_facult_rec
        self._ins_wostma_facult_audit.append(f"INS:wostma:FacultyProfile:{rec_id}={value:.2f}")
        return ins_wostma_facult_rec

    def smooth_faculty_profile_series(self, ins_wostma_facult_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over FacultyProfile teaching_load time series."""
        if not ins_wostma_facult_series:
            return {"entity": "FacultyProfile", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        ins_wostma_facult_ema = ins_wostma_facult_series[0] * self.INS_FACULTY_PROFILE_FACTOR
        ins_wostma_facult_prev = ins_wostma_facult_ema
        for ins_wostma_facult_pt in ins_wostma_facult_series[1:]:
            ins_wostma_facult_prev = ins_wostma_facult_ema
            ins_wostma_facult_adj = (ins_wostma_facult_pt * self.INS_FACULTY_PROFILE_FACTOR) + 2.9
            ins_wostma_facult_ema = (alpha * ins_wostma_facult_adj) + ((1.0 - alpha) * ins_wostma_facult_ema)
        return {
            "entity": "FacultyProfile",
            "metric": "teaching_load",
            "ema": round(ins_wostma_facult_ema, 4),
            "slope": round(ins_wostma_facult_ema - ins_wostma_facult_prev, 4),
        }

    def filter_faculty_profile_above_wostma(self, min_teaching_load: float = 24.0) -> List[InstructorsWorkflowStateMachineFacultyProfileRecord]:
        """Return FacultyProfile records in workflow_state_machine where teaching_load_wostma >= threshold."""
        return [r for r in self._ins_wostma_facult_registry.values() if r.teaching_load_wostma >= min_teaching_load]

    def export_faculty_profile_snapshot_wostma(self) -> str:
        """Serialize FacultyProfile workflow_state_machine registry state as JSON snapshot."""
        ins_wostma_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_wostma_stage,
                "teaching_load": r.teaching_load_wostma,
                "score": r.compute_faculty_profile_score_wostma(),
            }
            for r in self._ins_wostma_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "workflow_state_machine", "entity": "FacultyProfile", "rows": ins_wostma_facult_rows}, indent=2)

@dataclass
class InstructorsWorkflowStateMachineWorkloadQuotaRecord:
    """Finite State Machine Engine record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_wostma_stage: str = "ASSIGNED"
    eval_rating_wostma: float = 12.3
    ins_wostma_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "wostma", "workload_quota"])
    ins_wostma_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_wostma(self, weight: float = 1.0) -> float:
        """Evaluate wostma weighted eval_rating score for WorkloadQuota."""
        ins_wostma_worklo_raw = (self.eval_rating_wostma * weight) + 2.3
        ins_wostma_worklo_clamped = max(10.0, min(102.0, ins_wostma_worklo_raw))
        return round(ins_wostma_worklo_clamped, 4)

    def validate_workload_quota_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota workflow_state_machine invariants and eval_rating bounds [10.0, 102.0]."""
        ins_wostma_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_wostma_worklo_issues.append("INS-wostma-02: missing workload_quota_id")
        if self.eval_rating_wostma < 10.0 or self.eval_rating_wostma > 102.0:
            ins_wostma_worklo_issues.append(f"INS-wostma-02: eval_rating={self.eval_rating_wostma} outside [10.0, 102.0]")
        if self.instructors_wostma_stage not in INS_WORKFLOW_STATE_MACHINE_STATES:
            ins_wostma_worklo_issues.append(f"INS-wostma-02: invalid stage {self.instructors_wostma_stage}")
        return len(ins_wostma_worklo_issues) == 0, ins_wostma_worklo_issues


class InstructorsWorkflowStateMachineWorkloadQuotaProcessor:
    """Finite State Machine Engine processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 102
    INS_WORKLOAD_QUOTA_FACTOR = 1.0

    def __init__(self):
        self._ins_wostma_worklo_registry: Dict[str, InstructorsWorkflowStateMachineWorkloadQuotaRecord] = {}
        self._ins_wostma_worklo_audit: List[str] = []

    def upsert_workload_quota_wostma(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsWorkflowStateMachineWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in workflow_state_machine."""
        ins_wostma_worklo_rec = InstructorsWorkflowStateMachineWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_wostma_stage=stage,
            eval_rating_wostma=float(value),
        )
        self._ins_wostma_worklo_registry[rec_id] = ins_wostma_worklo_rec
        self._ins_wostma_worklo_audit.append(f"INS:wostma:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_wostma_worklo_rec

    def quantiles_workload_quota_band(self, ins_wostma_worklo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WorkloadQuota eval_rating."""
        if not ins_wostma_worklo_values:
            return {"entity": "WorkloadQuota", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_wostma_worklo_sorted = sorted(round(v * self.INS_WORKLOAD_QUOTA_FACTOR + 2.3, 4) for v in ins_wostma_worklo_values)
        ins_wostma_worklo_k = len(ins_wostma_worklo_sorted) - 1
        ins_wostma_worklo_p25 = ins_wostma_worklo_sorted[int(0.25 * ins_wostma_worklo_k)]
        ins_wostma_worklo_p50 = ins_wostma_worklo_sorted[int(0.50 * ins_wostma_worklo_k)]
        ins_wostma_worklo_p90 = ins_wostma_worklo_sorted[int(0.90 * ins_wostma_worklo_k)]
        return {
            "entity": "WorkloadQuota",
            "metric": "eval_rating",
            "p25": ins_wostma_worklo_p25,
            "p50": ins_wostma_worklo_p50,
            "p90": ins_wostma_worklo_p90,
        }

    def filter_workload_quota_above_wostma(self, min_eval_rating: float = 13.5) -> List[InstructorsWorkflowStateMachineWorkloadQuotaRecord]:
        """Return WorkloadQuota records in workflow_state_machine where eval_rating_wostma >= threshold."""
        return [r for r in self._ins_wostma_worklo_registry.values() if r.eval_rating_wostma >= min_eval_rating]

    def export_workload_quota_snapshot_wostma(self) -> str:
        """Serialize WorkloadQuota workflow_state_machine registry state as JSON snapshot."""
        ins_wostma_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_wostma_stage,
                "eval_rating": r.eval_rating_wostma,
                "score": r.compute_workload_quota_score_wostma(),
            }
            for r in self._ins_wostma_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "workflow_state_machine", "entity": "WorkloadQuota", "rows": ins_wostma_worklo_rows}, indent=2)

@dataclass
class InstructorsWorkflowStateMachineOfficeSlotRecord:
    """Finite State Machine Engine record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_wostma_stage: str = "ACTIVE"
    response_hrs_wostma: float = 22.7
    ins_wostma_office_tags: List[str] = field(default_factory=lambda: ["INS", "wostma", "office_slot"])
    ins_wostma_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_wostma(self, weight: float = 1.17) -> float:
        """Evaluate wostma weighted response_hrs score for OfficeSlot."""
        ins_wostma_office_raw = (self.response_hrs_wostma * weight) + 1.7
        ins_wostma_office_clamped = max(21.0, min(131.0, ins_wostma_office_raw))
        return round(ins_wostma_office_clamped, 4)

    def validate_office_slot_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot workflow_state_machine invariants and response_hrs bounds [21.0, 131.0]."""
        ins_wostma_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_wostma_office_issues.append("INS-wostma-03: missing office_slot_id")
        if self.response_hrs_wostma < 21.0 or self.response_hrs_wostma > 131.0:
            ins_wostma_office_issues.append(f"INS-wostma-03: response_hrs={self.response_hrs_wostma} outside [21.0, 131.0]")
        if self.instructors_wostma_stage not in INS_WORKFLOW_STATE_MACHINE_STATES:
            ins_wostma_office_issues.append(f"INS-wostma-03: invalid stage {self.instructors_wostma_stage}")
        return len(ins_wostma_office_issues) == 0, ins_wostma_office_issues


class InstructorsWorkflowStateMachineOfficeSlotProcessor:
    """Finite State Machine Engine processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 131
    INS_OFFICE_SLOT_FACTOR = 1.17

    def __init__(self):
        self._ins_wostma_office_registry: Dict[str, InstructorsWorkflowStateMachineOfficeSlotRecord] = {}
        self._ins_wostma_office_audit: List[str] = []

    def upsert_office_slot_wostma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsWorkflowStateMachineOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in workflow_state_machine."""
        ins_wostma_office_rec = InstructorsWorkflowStateMachineOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_wostma_stage=stage,
            response_hrs_wostma=float(value),
        )
        self._ins_wostma_office_registry[rec_id] = ins_wostma_office_rec
        self._ins_wostma_office_audit.append(f"INS:wostma:OfficeSlot:{rec_id}={value:.2f}")
        return ins_wostma_office_rec

    def audit_office_slot_drift(self, ins_wostma_office_obs: List[float]) -> Dict[str, Any]:
        """Evaluate OfficeSlot threshold drift and integrity digest."""
        ins_wostma_office_breaches = [x for x in ins_wostma_office_obs if x < 21.0 or x > 131.0]
        ins_wostma_office_digest_src = f"INS:wostma:OfficeSlot:{len(ins_wostma_office_obs)}:{len(ins_wostma_office_breaches)}"
        ins_wostma_office_digest = hashlib.sha256(ins_wostma_office_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_wostma_office_ratio = round(len(ins_wostma_office_breaches) / float(len(ins_wostma_office_obs)), 4) if ins_wostma_office_obs else 0.0
        return {
            "entity": "OfficeSlot",
            "total": len(ins_wostma_office_obs),
            "breaches": len(ins_wostma_office_breaches),
            "breach_ratio": ins_wostma_office_ratio,
            "digest": ins_wostma_office_digest,
        }

    def filter_office_slot_above_wostma(self, min_response_hrs: float = 28.0) -> List[InstructorsWorkflowStateMachineOfficeSlotRecord]:
        """Return OfficeSlot records in workflow_state_machine where response_hrs_wostma >= threshold."""
        return [r for r in self._ins_wostma_office_registry.values() if r.response_hrs_wostma >= min_response_hrs]

    def export_office_slot_snapshot_wostma(self) -> str:
        """Serialize OfficeSlot workflow_state_machine registry state as JSON snapshot."""
        ins_wostma_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_wostma_stage,
                "response_hrs": r.response_hrs_wostma,
                "score": r.compute_office_slot_score_wostma(),
            }
            for r in self._ins_wostma_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "workflow_state_machine", "entity": "OfficeSlot", "rows": ins_wostma_office_rows}, indent=2)

@dataclass
class InstructorsWorkflowStateMachinePeerEvalRecord:
    """Finite State Machine Engine record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_wostma_stage: str = "SABBATICAL"
    cohort_size_wostma: float = 8.1
    ins_wostma_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "wostma", "peer_eval"])
    ins_wostma_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_wostma(self, weight: float = 1.34) -> float:
        """Evaluate wostma weighted cohort_size score for PeerEval."""
        ins_wostma_peer_e_raw = (self.cohort_size_wostma * weight) + 1.1
        ins_wostma_peer_e_clamped = max(7.0, min(160.0, ins_wostma_peer_e_raw))
        return round(ins_wostma_peer_e_clamped, 4)

    def validate_peer_eval_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval workflow_state_machine invariants and cohort_size bounds [7.0, 160.0]."""
        ins_wostma_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_wostma_peer_e_issues.append("INS-wostma-04: missing peer_eval_id")
        if self.cohort_size_wostma < 7.0 or self.cohort_size_wostma > 160.0:
            ins_wostma_peer_e_issues.append(f"INS-wostma-04: cohort_size={self.cohort_size_wostma} outside [7.0, 160.0]")
        if self.instructors_wostma_stage not in INS_WORKFLOW_STATE_MACHINE_STATES:
            ins_wostma_peer_e_issues.append(f"INS-wostma-04: invalid stage {self.instructors_wostma_stage}")
        return len(ins_wostma_peer_e_issues) == 0, ins_wostma_peer_e_issues


class InstructorsWorkflowStateMachinePeerEvalProcessor:
    """Finite State Machine Engine processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 160
    INS_PEER_EVAL_FACTOR = 1.34

    def __init__(self):
        self._ins_wostma_peer_e_registry: Dict[str, InstructorsWorkflowStateMachinePeerEvalRecord] = {}
        self._ins_wostma_peer_e_audit: List[str] = []

    def upsert_peer_eval_wostma(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsWorkflowStateMachinePeerEvalRecord:
        """Create or update PeerEval record with cohort_size in workflow_state_machine."""
        ins_wostma_peer_e_rec = InstructorsWorkflowStateMachinePeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_wostma_stage=stage,
            cohort_size_wostma=float(value),
        )
        self._ins_wostma_peer_e_registry[rec_id] = ins_wostma_peer_e_rec
        self._ins_wostma_peer_e_audit.append(f"INS:wostma:PeerEval:{rec_id}={value:.2f}")
        return ins_wostma_peer_e_rec

    def entropy_peer_eval_buckets(self, ins_wostma_peer_e_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PeerEval."""
        if not ins_wostma_peer_e_points:
            return {"entity": "PeerEval", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        ins_wostma_peer_e_lo, ins_wostma_peer_e_hi = min(ins_wostma_peer_e_points), max(ins_wostma_peer_e_points)
        ins_wostma_peer_e_span = (ins_wostma_peer_e_hi - ins_wostma_peer_e_lo) or 1.0
        ins_wostma_peer_e_hist = [0] * bins
        for ins_wostma_peer_e_p in ins_wostma_peer_e_points:
            ins_wostma_peer_e_bi = min(bins - 1, int(((ins_wostma_peer_e_p - ins_wostma_peer_e_lo) / ins_wostma_peer_e_span) * bins))
            ins_wostma_peer_e_hist[ins_wostma_peer_e_bi] += 1
        ins_wostma_peer_e_tot = float(len(ins_wostma_peer_e_points))
        ins_wostma_peer_e_ent = -sum((c / ins_wostma_peer_e_tot) * math.log2(c / ins_wostma_peer_e_tot) for c in ins_wostma_peer_e_hist if c > 0)
        return {
            "entity": "PeerEval",
            "bins": ins_wostma_peer_e_hist,
            "entropy": round(ins_wostma_peer_e_ent, 4),
        }

    def filter_peer_eval_above_wostma(self, min_cohort_size: float = 17.5) -> List[InstructorsWorkflowStateMachinePeerEvalRecord]:
        """Return PeerEval records in workflow_state_machine where cohort_size_wostma >= threshold."""
        return [r for r in self._ins_wostma_peer_e_registry.values() if r.cohort_size_wostma >= min_cohort_size]

    def export_peer_eval_snapshot_wostma(self) -> str:
        """Serialize PeerEval workflow_state_machine registry state as JSON snapshot."""
        ins_wostma_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_wostma_stage,
                "cohort_size": r.cohort_size_wostma,
                "score": r.compute_peer_eval_score_wostma(),
            }
            for r in self._ins_wostma_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "workflow_state_machine", "entity": "PeerEval", "rows": ins_wostma_peer_e_rows}, indent=2)

@dataclass
class InstructorsWorkflowStateMachineCourseLeadRecord:
    """Finite State Machine Engine record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_wostma_stage: str = "ONBOARDED"
    teaching_load_wostma: float = 18.5
    ins_wostma_course_tags: List[str] = field(default_factory=lambda: ["INS", "wostma", "course_lead"])
    ins_wostma_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_wostma(self, weight: float = 1.51) -> float:
        """Evaluate wostma weighted teaching_load score for CourseLead."""
        ins_wostma_course_raw = (self.teaching_load_wostma * weight) + 0.5
        ins_wostma_course_clamped = max(18.0, min(189.0, ins_wostma_course_raw))
        return round(ins_wostma_course_clamped, 4)

    def validate_course_lead_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead workflow_state_machine invariants and teaching_load bounds [18.0, 189.0]."""
        ins_wostma_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_wostma_course_issues.append("INS-wostma-05: missing course_lead_id")
        if self.teaching_load_wostma < 18.0 or self.teaching_load_wostma > 189.0:
            ins_wostma_course_issues.append(f"INS-wostma-05: teaching_load={self.teaching_load_wostma} outside [18.0, 189.0]")
        if self.instructors_wostma_stage not in INS_WORKFLOW_STATE_MACHINE_STATES:
            ins_wostma_course_issues.append(f"INS-wostma-05: invalid stage {self.instructors_wostma_stage}")
        return len(ins_wostma_course_issues) == 0, ins_wostma_course_issues


class InstructorsWorkflowStateMachineCourseLeadProcessor:
    """Finite State Machine Engine processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 189
    INS_COURSE_LEAD_FACTOR = 1.51

    def __init__(self):
        self._ins_wostma_course_registry: Dict[str, InstructorsWorkflowStateMachineCourseLeadRecord] = {}
        self._ins_wostma_course_audit: List[str] = []

    def upsert_course_lead_wostma(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsWorkflowStateMachineCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in workflow_state_machine."""
        ins_wostma_course_rec = InstructorsWorkflowStateMachineCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_wostma_stage=stage,
            teaching_load_wostma=float(value),
        )
        self._ins_wostma_course_registry[rec_id] = ins_wostma_course_rec
        self._ins_wostma_course_audit.append(f"INS:wostma:CourseLead:{rec_id}={value:.2f}")
        return ins_wostma_course_rec

    def evaluate_course_lead_cohort(self, ins_wostma_course_samples: List[float]) -> Dict[str, Any]:
        """Compute CourseLead cohort dispersion and z-score outlier count."""
        if not ins_wostma_course_samples:
            return {"entity": "CourseLead", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        ins_wostma_course_scaled = [round((v * self.INS_COURSE_LEAD_FACTOR) + 0.5, 4) for v in ins_wostma_course_samples]
        ins_wostma_course_n = len(ins_wostma_course_scaled)
        ins_wostma_course_mean = sum(ins_wostma_course_scaled) / float(ins_wostma_course_n)
        ins_wostma_course_var = sum((x - ins_wostma_course_mean) ** 2 for x in ins_wostma_course_scaled) / float(ins_wostma_course_n)
        ins_wostma_course_std = math.sqrt(ins_wostma_course_var) or 1e-6
        ins_wostma_course_outliers = sum(1 for x in ins_wostma_course_scaled if abs(x - ins_wostma_course_mean) > 2.0 * ins_wostma_course_std)
        return {
            "entity": "CourseLead",
            "metric": "teaching_load",
            "count": ins_wostma_course_n,
            "mean": round(ins_wostma_course_mean, 4),
            "std_dev": round(ins_wostma_course_std, 4),
            "outliers": ins_wostma_course_outliers,
        }

    def filter_course_lead_above_wostma(self, min_teaching_load: float = 32.0) -> List[InstructorsWorkflowStateMachineCourseLeadRecord]:
        """Return CourseLead records in workflow_state_machine where teaching_load_wostma >= threshold."""
        return [r for r in self._ins_wostma_course_registry.values() if r.teaching_load_wostma >= min_teaching_load]

    def export_course_lead_snapshot_wostma(self) -> str:
        """Serialize CourseLead workflow_state_machine registry state as JSON snapshot."""
        ins_wostma_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_wostma_stage,
                "teaching_load": r.teaching_load_wostma,
                "score": r.compute_course_lead_score_wostma(),
            }
            for r in self._ins_wostma_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "workflow_state_machine", "entity": "CourseLead", "rows": ins_wostma_course_rows}, indent=2)

@dataclass
class InstructorsWorkflowStateMachineCredentialRecordRecord:
    """Finite State Machine Engine record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_wostma_stage: str = "ASSIGNED"
    eval_rating_wostma: float = 8.6
    ins_wostma_creden_tags: List[str] = field(default_factory=lambda: ["INS", "wostma", "credential_record"])
    ins_wostma_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_wostma(self, weight: float = 1.68) -> float:
        """Evaluate wostma weighted eval_rating score for CredentialRecord."""
        ins_wostma_creden_raw = (self.eval_rating_wostma * weight) + 4.6
        ins_wostma_creden_clamped = max(4.0, min(68.0, ins_wostma_creden_raw))
        return round(ins_wostma_creden_clamped, 4)

    def validate_credential_record_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord workflow_state_machine invariants and eval_rating bounds [4.0, 68.0]."""
        ins_wostma_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_wostma_creden_issues.append("INS-wostma-06: missing credential_record_id")
        if self.eval_rating_wostma < 4.0 or self.eval_rating_wostma > 68.0:
            ins_wostma_creden_issues.append(f"INS-wostma-06: eval_rating={self.eval_rating_wostma} outside [4.0, 68.0]")
        if self.instructors_wostma_stage not in INS_WORKFLOW_STATE_MACHINE_STATES:
            ins_wostma_creden_issues.append(f"INS-wostma-06: invalid stage {self.instructors_wostma_stage}")
        return len(ins_wostma_creden_issues) == 0, ins_wostma_creden_issues


class InstructorsWorkflowStateMachineCredentialRecordProcessor:
    """Finite State Machine Engine processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 68
    INS_CREDENTIAL_RECORD_FACTOR = 1.68

    def __init__(self):
        self._ins_wostma_creden_registry: Dict[str, InstructorsWorkflowStateMachineCredentialRecordRecord] = {}
        self._ins_wostma_creden_audit: List[str] = []

    def upsert_credential_record_wostma(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsWorkflowStateMachineCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in workflow_state_machine."""
        ins_wostma_creden_rec = InstructorsWorkflowStateMachineCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_wostma_stage=stage,
            eval_rating_wostma=float(value),
        )
        self._ins_wostma_creden_registry[rec_id] = ins_wostma_creden_rec
        self._ins_wostma_creden_audit.append(f"INS:wostma:CredentialRecord:{rec_id}={value:.2f}")
        return ins_wostma_creden_rec

    def smooth_credential_record_series(self, ins_wostma_creden_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over CredentialRecord eval_rating time series."""
        if not ins_wostma_creden_series:
            return {"entity": "CredentialRecord", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        ins_wostma_creden_ema = ins_wostma_creden_series[0] * self.INS_CREDENTIAL_RECORD_FACTOR
        ins_wostma_creden_prev = ins_wostma_creden_ema
        for ins_wostma_creden_pt in ins_wostma_creden_series[1:]:
            ins_wostma_creden_prev = ins_wostma_creden_ema
            ins_wostma_creden_adj = (ins_wostma_creden_pt * self.INS_CREDENTIAL_RECORD_FACTOR) + 4.6
            ins_wostma_creden_ema = (alpha * ins_wostma_creden_adj) + ((1.0 - alpha) * ins_wostma_creden_ema)
        return {
            "entity": "CredentialRecord",
            "metric": "eval_rating",
            "ema": round(ins_wostma_creden_ema, 4),
            "slope": round(ins_wostma_creden_ema - ins_wostma_creden_prev, 4),
        }

    def filter_credential_record_above_wostma(self, min_eval_rating: float = 21.5) -> List[InstructorsWorkflowStateMachineCredentialRecordRecord]:
        """Return CredentialRecord records in workflow_state_machine where eval_rating_wostma >= threshold."""
        return [r for r in self._ins_wostma_creden_registry.values() if r.eval_rating_wostma >= min_eval_rating]

    def export_credential_record_snapshot_wostma(self) -> str:
        """Serialize CredentialRecord workflow_state_machine registry state as JSON snapshot."""
        ins_wostma_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_wostma_stage,
                "eval_rating": r.eval_rating_wostma,
                "score": r.compute_credential_record_score_wostma(),
            }
            for r in self._ins_wostma_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "workflow_state_machine", "entity": "CredentialRecord", "rows": ins_wostma_creden_rows}, indent=2)
