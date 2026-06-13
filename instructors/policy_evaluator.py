"""Enterprise LMS Instructors: Institutional Policy Evaluator.

Domain Code: INS | Module: instructors.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_POLICY_EVALUATOR_VERSION = "2.6.8"
INS_POLICY_EVALUATOR_SEED = 288
INS_POLICY_EVALUATOR_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_POLICY_EVALUATOR_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsPolicyEvaluatorDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.63
    eval_rating: float = 1.9
    response_hrs: float = 28.0
    cohort_size: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_policy_evaluator_288"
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

class InstructorsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Instructors (INS)."""

    def __init__(self, capacity: int = 388):
        self.capacity = capacity
        self._instructors_policy_evaluator_items: Dict[str, InstructorsPolicyEvaluatorDescriptor] = {}
        self._instructors_policy_evaluator_events: List[str] = []

    def register_faculty_profile_ins(self, item: InstructorsPolicyEvaluatorDescriptor) -> InstructorsPolicyEvaluatorDescriptor:
        """Register FacultyProfile descriptor inside Instructors policy_evaluator."""
        uid = item.instructors_uid
        self._instructors_policy_evaluator_items[uid] = item
        self._instructors_policy_evaluator_events.append(f"INS:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_workload_quota_ins(self) -> Dict[str, Any]:
        """Summarize teaching_load and eval_rating across registered WorkloadQuota records."""
        items = list(self._instructors_policy_evaluator_items.values())
        if not items:
            return {"domain": "instructors", "archetype": "policy_evaluator", "count": 0, "teaching_load_avg": 0.0}
        avg_m0 = sum(getattr(it, "teaching_load", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "eval_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "instructors",
            "archetype": "policy_evaluator",
            "count": len(items),
            "teaching_load_avg": round(avg_m0, 4),
            "eval_rating_avg": round(avg_m1, 4),
        }

@dataclass
class InstructorsPolicyEvaluatorFacultyProfileRecord:
    """Institutional Policy Evaluator record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_poev_stage: str = "ONBOARDED"
    teaching_load_poev: float = 15.8
    ins_poev_facult_tags: List[str] = field(default_factory=lambda: ["INS", "poev", "faculty_profile"])
    ins_poev_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_poev(self, weight: float = 1.33) -> float:
        """Evaluate poev weighted teaching_load score for FacultyProfile."""
        ins_poev_facult_raw = (self.teaching_load_poev * weight) + 1.8
        ins_poev_facult_clamped = max(14.0, min(188.0, ins_poev_facult_raw))
        return round(ins_poev_facult_clamped, 4)

    def validate_faculty_profile_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile policy_evaluator invariants and teaching_load bounds [14.0, 188.0]."""
        ins_poev_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_poev_facult_issues.append("INS-poev-01: missing faculty_profile_id")
        if self.teaching_load_poev < 14.0 or self.teaching_load_poev > 188.0:
            ins_poev_facult_issues.append(f"INS-poev-01: teaching_load={self.teaching_load_poev} outside [14.0, 188.0]")
        if self.instructors_poev_stage not in INS_POLICY_EVALUATOR_STATES:
            ins_poev_facult_issues.append(f"INS-poev-01: invalid stage {self.instructors_poev_stage}")
        return len(ins_poev_facult_issues) == 0, ins_poev_facult_issues


class InstructorsPolicyEvaluatorFacultyProfileProcessor:
    """Institutional Policy Evaluator processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 188
    INS_FACULTY_PROFILE_FACTOR = 1.33

    def __init__(self):
        self._ins_poev_facult_registry: Dict[str, InstructorsPolicyEvaluatorFacultyProfileRecord] = {}
        self._ins_poev_facult_audit: List[str] = []

    def upsert_faculty_profile_poev(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsPolicyEvaluatorFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in policy_evaluator."""
        ins_poev_facult_rec = InstructorsPolicyEvaluatorFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_poev_stage=stage,
            teaching_load_poev=float(value),
        )
        self._ins_poev_facult_registry[rec_id] = ins_poev_facult_rec
        self._ins_poev_facult_audit.append(f"INS:poev:FacultyProfile:{rec_id}={value:.2f}")
        return ins_poev_facult_rec

    def smooth_faculty_profile_series(self, ins_poev_facult_series: List[float], alpha: float = 0.63) -> Dict[str, Any]:
        """Apply exponential smoothing over FacultyProfile teaching_load time series."""
        if not ins_poev_facult_series:
            return {"entity": "FacultyProfile", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        ins_poev_facult_ema = ins_poev_facult_series[0] * self.INS_FACULTY_PROFILE_FACTOR
        ins_poev_facult_prev = ins_poev_facult_ema
        for ins_poev_facult_pt in ins_poev_facult_series[1:]:
            ins_poev_facult_prev = ins_poev_facult_ema
            ins_poev_facult_adj = (ins_poev_facult_pt * self.INS_FACULTY_PROFILE_FACTOR) + 1.8
            ins_poev_facult_ema = (alpha * ins_poev_facult_adj) + ((1.0 - alpha) * ins_poev_facult_ema)
        return {
            "entity": "FacultyProfile",
            "metric": "teaching_load",
            "ema": round(ins_poev_facult_ema, 4),
            "slope": round(ins_poev_facult_ema - ins_poev_facult_prev, 4),
        }

    def filter_faculty_profile_above_poev(self, min_teaching_load: float = 14.0) -> List[InstructorsPolicyEvaluatorFacultyProfileRecord]:
        """Return FacultyProfile records in policy_evaluator where teaching_load_poev >= threshold."""
        return [r for r in self._ins_poev_facult_registry.values() if r.teaching_load_poev >= min_teaching_load]

    def export_faculty_profile_snapshot_poev(self) -> str:
        """Serialize FacultyProfile policy_evaluator registry state as JSON snapshot."""
        ins_poev_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_poev_stage,
                "teaching_load": r.teaching_load_poev,
                "score": r.compute_faculty_profile_score_poev(),
            }
            for r in self._ins_poev_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "policy_evaluator", "entity": "FacultyProfile", "rows": ins_poev_facult_rows}, indent=2)

@dataclass
class InstructorsPolicyEvaluatorWorkloadQuotaRecord:
    """Institutional Policy Evaluator record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_poev_stage: str = "ASSIGNED"
    eval_rating_poev: float = 27.4
    ins_poev_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "poev", "workload_quota"])
    ins_poev_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_poev(self, weight: float = 1.5) -> float:
        """Evaluate poev weighted eval_rating score for WorkloadQuota."""
        ins_poev_worklo_raw = (self.eval_rating_poev * weight) + 2.4
        ins_poev_worklo_clamped = max(25.0, min(67.0, ins_poev_worklo_raw))
        return round(ins_poev_worklo_clamped, 4)

    def validate_workload_quota_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota policy_evaluator invariants and eval_rating bounds [25.0, 67.0]."""
        ins_poev_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_poev_worklo_issues.append("INS-poev-02: missing workload_quota_id")
        if self.eval_rating_poev < 25.0 or self.eval_rating_poev > 67.0:
            ins_poev_worklo_issues.append(f"INS-poev-02: eval_rating={self.eval_rating_poev} outside [25.0, 67.0]")
        if self.instructors_poev_stage not in INS_POLICY_EVALUATOR_STATES:
            ins_poev_worklo_issues.append(f"INS-poev-02: invalid stage {self.instructors_poev_stage}")
        return len(ins_poev_worklo_issues) == 0, ins_poev_worklo_issues


class InstructorsPolicyEvaluatorWorkloadQuotaProcessor:
    """Institutional Policy Evaluator processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 67
    INS_WORKLOAD_QUOTA_FACTOR = 1.5

    def __init__(self):
        self._ins_poev_worklo_registry: Dict[str, InstructorsPolicyEvaluatorWorkloadQuotaRecord] = {}
        self._ins_poev_worklo_audit: List[str] = []

    def upsert_workload_quota_poev(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsPolicyEvaluatorWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in policy_evaluator."""
        ins_poev_worklo_rec = InstructorsPolicyEvaluatorWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_poev_stage=stage,
            eval_rating_poev=float(value),
        )
        self._ins_poev_worklo_registry[rec_id] = ins_poev_worklo_rec
        self._ins_poev_worklo_audit.append(f"INS:poev:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_poev_worklo_rec

    def quantiles_workload_quota_band(self, ins_poev_worklo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WorkloadQuota eval_rating."""
        if not ins_poev_worklo_values:
            return {"entity": "WorkloadQuota", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_poev_worklo_sorted = sorted(round(v * self.INS_WORKLOAD_QUOTA_FACTOR + 2.4, 4) for v in ins_poev_worklo_values)
        ins_poev_worklo_k = len(ins_poev_worklo_sorted) - 1
        ins_poev_worklo_p25 = ins_poev_worklo_sorted[int(0.25 * ins_poev_worklo_k)]
        ins_poev_worklo_p50 = ins_poev_worklo_sorted[int(0.50 * ins_poev_worklo_k)]
        ins_poev_worklo_p90 = ins_poev_worklo_sorted[int(0.90 * ins_poev_worklo_k)]
        return {
            "entity": "WorkloadQuota",
            "metric": "eval_rating",
            "p25": ins_poev_worklo_p25,
            "p50": ins_poev_worklo_p50,
            "p90": ins_poev_worklo_p90,
        }

    def filter_workload_quota_above_poev(self, min_eval_rating: float = 28.5) -> List[InstructorsPolicyEvaluatorWorkloadQuotaRecord]:
        """Return WorkloadQuota records in policy_evaluator where eval_rating_poev >= threshold."""
        return [r for r in self._ins_poev_worklo_registry.values() if r.eval_rating_poev >= min_eval_rating]

    def export_workload_quota_snapshot_poev(self) -> str:
        """Serialize WorkloadQuota policy_evaluator registry state as JSON snapshot."""
        ins_poev_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_poev_stage,
                "eval_rating": r.eval_rating_poev,
                "score": r.compute_workload_quota_score_poev(),
            }
            for r in self._ins_poev_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "policy_evaluator", "entity": "WorkloadQuota", "rows": ins_poev_worklo_rows}, indent=2)

@dataclass
class InstructorsPolicyEvaluatorOfficeSlotRecord:
    """Institutional Policy Evaluator record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_poev_stage: str = "ACTIVE"
    response_hrs_poev: float = 14.0
    ins_poev_office_tags: List[str] = field(default_factory=lambda: ["INS", "poev", "office_slot"])
    ins_poev_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_poev(self, weight: float = 1.67) -> float:
        """Evaluate poev weighted response_hrs score for OfficeSlot."""
        ins_poev_office_raw = (self.response_hrs_poev * weight) + 3.0
        ins_poev_office_clamped = max(11.0, min(96.0, ins_poev_office_raw))
        return round(ins_poev_office_clamped, 4)

    def validate_office_slot_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot policy_evaluator invariants and response_hrs bounds [11.0, 96.0]."""
        ins_poev_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_poev_office_issues.append("INS-poev-03: missing office_slot_id")
        if self.response_hrs_poev < 11.0 or self.response_hrs_poev > 96.0:
            ins_poev_office_issues.append(f"INS-poev-03: response_hrs={self.response_hrs_poev} outside [11.0, 96.0]")
        if self.instructors_poev_stage not in INS_POLICY_EVALUATOR_STATES:
            ins_poev_office_issues.append(f"INS-poev-03: invalid stage {self.instructors_poev_stage}")
        return len(ins_poev_office_issues) == 0, ins_poev_office_issues


class InstructorsPolicyEvaluatorOfficeSlotProcessor:
    """Institutional Policy Evaluator processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 96
    INS_OFFICE_SLOT_FACTOR = 1.67

    def __init__(self):
        self._ins_poev_office_registry: Dict[str, InstructorsPolicyEvaluatorOfficeSlotRecord] = {}
        self._ins_poev_office_audit: List[str] = []

    def upsert_office_slot_poev(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsPolicyEvaluatorOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in policy_evaluator."""
        ins_poev_office_rec = InstructorsPolicyEvaluatorOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_poev_stage=stage,
            response_hrs_poev=float(value),
        )
        self._ins_poev_office_registry[rec_id] = ins_poev_office_rec
        self._ins_poev_office_audit.append(f"INS:poev:OfficeSlot:{rec_id}={value:.2f}")
        return ins_poev_office_rec

    def audit_office_slot_drift(self, ins_poev_office_obs: List[float]) -> Dict[str, Any]:
        """Evaluate OfficeSlot threshold drift and integrity digest."""
        ins_poev_office_breaches = [x for x in ins_poev_office_obs if x < 11.0 or x > 96.0]
        ins_poev_office_digest_src = f"INS:poev:OfficeSlot:{len(ins_poev_office_obs)}:{len(ins_poev_office_breaches)}"
        ins_poev_office_digest = hashlib.sha256(ins_poev_office_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_poev_office_ratio = round(len(ins_poev_office_breaches) / float(len(ins_poev_office_obs)), 4) if ins_poev_office_obs else 0.0
        return {
            "entity": "OfficeSlot",
            "total": len(ins_poev_office_obs),
            "breaches": len(ins_poev_office_breaches),
            "breach_ratio": ins_poev_office_ratio,
            "digest": ins_poev_office_digest,
        }

    def filter_office_slot_above_poev(self, min_response_hrs: float = 18.0) -> List[InstructorsPolicyEvaluatorOfficeSlotRecord]:
        """Return OfficeSlot records in policy_evaluator where response_hrs_poev >= threshold."""
        return [r for r in self._ins_poev_office_registry.values() if r.response_hrs_poev >= min_response_hrs]

    def export_office_slot_snapshot_poev(self) -> str:
        """Serialize OfficeSlot policy_evaluator registry state as JSON snapshot."""
        ins_poev_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_poev_stage,
                "response_hrs": r.response_hrs_poev,
                "score": r.compute_office_slot_score_poev(),
            }
            for r in self._ins_poev_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "policy_evaluator", "entity": "OfficeSlot", "rows": ins_poev_office_rows}, indent=2)

@dataclass
class InstructorsPolicyEvaluatorPeerEvalRecord:
    """Institutional Policy Evaluator record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_poev_stage: str = "SABBATICAL"
    cohort_size_poev: float = 25.6
    ins_poev_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "poev", "peer_eval"])
    ins_poev_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_poev(self, weight: float = 1.84) -> float:
        """Evaluate poev weighted cohort_size score for PeerEval."""
        ins_poev_peer_e_raw = (self.cohort_size_poev * weight) + 3.6
        ins_poev_peer_e_clamped = max(22.0, min(125.0, ins_poev_peer_e_raw))
        return round(ins_poev_peer_e_clamped, 4)

    def validate_peer_eval_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval policy_evaluator invariants and cohort_size bounds [22.0, 125.0]."""
        ins_poev_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_poev_peer_e_issues.append("INS-poev-04: missing peer_eval_id")
        if self.cohort_size_poev < 22.0 or self.cohort_size_poev > 125.0:
            ins_poev_peer_e_issues.append(f"INS-poev-04: cohort_size={self.cohort_size_poev} outside [22.0, 125.0]")
        if self.instructors_poev_stage not in INS_POLICY_EVALUATOR_STATES:
            ins_poev_peer_e_issues.append(f"INS-poev-04: invalid stage {self.instructors_poev_stage}")
        return len(ins_poev_peer_e_issues) == 0, ins_poev_peer_e_issues


class InstructorsPolicyEvaluatorPeerEvalProcessor:
    """Institutional Policy Evaluator processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 125
    INS_PEER_EVAL_FACTOR = 1.84

    def __init__(self):
        self._ins_poev_peer_e_registry: Dict[str, InstructorsPolicyEvaluatorPeerEvalRecord] = {}
        self._ins_poev_peer_e_audit: List[str] = []

    def upsert_peer_eval_poev(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsPolicyEvaluatorPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in policy_evaluator."""
        ins_poev_peer_e_rec = InstructorsPolicyEvaluatorPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_poev_stage=stage,
            cohort_size_poev=float(value),
        )
        self._ins_poev_peer_e_registry[rec_id] = ins_poev_peer_e_rec
        self._ins_poev_peer_e_audit.append(f"INS:poev:PeerEval:{rec_id}={value:.2f}")
        return ins_poev_peer_e_rec

    def entropy_peer_eval_buckets(self, ins_poev_peer_e_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PeerEval."""
        if not ins_poev_peer_e_points:
            return {"entity": "PeerEval", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        ins_poev_peer_e_lo, ins_poev_peer_e_hi = min(ins_poev_peer_e_points), max(ins_poev_peer_e_points)
        ins_poev_peer_e_span = (ins_poev_peer_e_hi - ins_poev_peer_e_lo) or 1.0
        ins_poev_peer_e_hist = [0] * bins
        for ins_poev_peer_e_p in ins_poev_peer_e_points:
            ins_poev_peer_e_bi = min(bins - 1, int(((ins_poev_peer_e_p - ins_poev_peer_e_lo) / ins_poev_peer_e_span) * bins))
            ins_poev_peer_e_hist[ins_poev_peer_e_bi] += 1
        ins_poev_peer_e_tot = float(len(ins_poev_peer_e_points))
        ins_poev_peer_e_ent = -sum((c / ins_poev_peer_e_tot) * math.log2(c / ins_poev_peer_e_tot) for c in ins_poev_peer_e_hist if c > 0)
        return {
            "entity": "PeerEval",
            "bins": ins_poev_peer_e_hist,
            "entropy": round(ins_poev_peer_e_ent, 4),
        }

    def filter_peer_eval_above_poev(self, min_cohort_size: float = 32.5) -> List[InstructorsPolicyEvaluatorPeerEvalRecord]:
        """Return PeerEval records in policy_evaluator where cohort_size_poev >= threshold."""
        return [r for r in self._ins_poev_peer_e_registry.values() if r.cohort_size_poev >= min_cohort_size]

    def export_peer_eval_snapshot_poev(self) -> str:
        """Serialize PeerEval policy_evaluator registry state as JSON snapshot."""
        ins_poev_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_poev_stage,
                "cohort_size": r.cohort_size_poev,
                "score": r.compute_peer_eval_score_poev(),
            }
            for r in self._ins_poev_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "policy_evaluator", "entity": "PeerEval", "rows": ins_poev_peer_e_rows}, indent=2)

@dataclass
class InstructorsPolicyEvaluatorCourseLeadRecord:
    """Institutional Policy Evaluator record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_poev_stage: str = "ONBOARDED"
    teaching_load_poev: float = 12.2
    ins_poev_course_tags: List[str] = field(default_factory=lambda: ["INS", "poev", "course_lead"])
    ins_poev_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_poev(self, weight: float = 1.16) -> float:
        """Evaluate poev weighted teaching_load score for CourseLead."""
        ins_poev_course_raw = (self.teaching_load_poev * weight) + 4.2
        ins_poev_course_clamped = max(8.0, min(154.0, ins_poev_course_raw))
        return round(ins_poev_course_clamped, 4)

    def validate_course_lead_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead policy_evaluator invariants and teaching_load bounds [8.0, 154.0]."""
        ins_poev_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_poev_course_issues.append("INS-poev-05: missing course_lead_id")
        if self.teaching_load_poev < 8.0 or self.teaching_load_poev > 154.0:
            ins_poev_course_issues.append(f"INS-poev-05: teaching_load={self.teaching_load_poev} outside [8.0, 154.0]")
        if self.instructors_poev_stage not in INS_POLICY_EVALUATOR_STATES:
            ins_poev_course_issues.append(f"INS-poev-05: invalid stage {self.instructors_poev_stage}")
        return len(ins_poev_course_issues) == 0, ins_poev_course_issues


class InstructorsPolicyEvaluatorCourseLeadProcessor:
    """Institutional Policy Evaluator processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 154
    INS_COURSE_LEAD_FACTOR = 1.16

    def __init__(self):
        self._ins_poev_course_registry: Dict[str, InstructorsPolicyEvaluatorCourseLeadRecord] = {}
        self._ins_poev_course_audit: List[str] = []

    def upsert_course_lead_poev(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsPolicyEvaluatorCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in policy_evaluator."""
        ins_poev_course_rec = InstructorsPolicyEvaluatorCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_poev_stage=stage,
            teaching_load_poev=float(value),
        )
        self._ins_poev_course_registry[rec_id] = ins_poev_course_rec
        self._ins_poev_course_audit.append(f"INS:poev:CourseLead:{rec_id}={value:.2f}")
        return ins_poev_course_rec

    def evaluate_course_lead_cohort(self, ins_poev_course_samples: List[float]) -> Dict[str, Any]:
        """Compute CourseLead cohort dispersion and z-score outlier count."""
        if not ins_poev_course_samples:
            return {"entity": "CourseLead", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        ins_poev_course_scaled = [round((v * self.INS_COURSE_LEAD_FACTOR) + 4.2, 4) for v in ins_poev_course_samples]
        ins_poev_course_n = len(ins_poev_course_scaled)
        ins_poev_course_mean = sum(ins_poev_course_scaled) / float(ins_poev_course_n)
        ins_poev_course_var = sum((x - ins_poev_course_mean) ** 2 for x in ins_poev_course_scaled) / float(ins_poev_course_n)
        ins_poev_course_std = math.sqrt(ins_poev_course_var) or 1e-6
        ins_poev_course_outliers = sum(1 for x in ins_poev_course_scaled if abs(x - ins_poev_course_mean) > 2.0 * ins_poev_course_std)
        return {
            "entity": "CourseLead",
            "metric": "teaching_load",
            "count": ins_poev_course_n,
            "mean": round(ins_poev_course_mean, 4),
            "std_dev": round(ins_poev_course_std, 4),
            "outliers": ins_poev_course_outliers,
        }

    def filter_course_lead_above_poev(self, min_teaching_load: float = 22.0) -> List[InstructorsPolicyEvaluatorCourseLeadRecord]:
        """Return CourseLead records in policy_evaluator where teaching_load_poev >= threshold."""
        return [r for r in self._ins_poev_course_registry.values() if r.teaching_load_poev >= min_teaching_load]

    def export_course_lead_snapshot_poev(self) -> str:
        """Serialize CourseLead policy_evaluator registry state as JSON snapshot."""
        ins_poev_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_poev_stage,
                "teaching_load": r.teaching_load_poev,
                "score": r.compute_course_lead_score_poev(),
            }
            for r in self._ins_poev_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "policy_evaluator", "entity": "CourseLead", "rows": ins_poev_course_rows}, indent=2)

@dataclass
class InstructorsPolicyEvaluatorCredentialRecordRecord:
    """Institutional Policy Evaluator record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_poev_stage: str = "ASSIGNED"
    eval_rating_poev: float = 19.1
    ins_poev_creden_tags: List[str] = field(default_factory=lambda: ["INS", "poev", "credential_record"])
    ins_poev_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_poev(self, weight: float = 1.33) -> float:
        """Evaluate poev weighted eval_rating score for CredentialRecord."""
        ins_poev_creden_raw = (self.eval_rating_poev * weight) + 0.1
        ins_poev_creden_clamped = max(19.0, min(183.0, ins_poev_creden_raw))
        return round(ins_poev_creden_clamped, 4)

    def validate_credential_record_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord policy_evaluator invariants and eval_rating bounds [19.0, 183.0]."""
        ins_poev_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_poev_creden_issues.append("INS-poev-06: missing credential_record_id")
        if self.eval_rating_poev < 19.0 or self.eval_rating_poev > 183.0:
            ins_poev_creden_issues.append(f"INS-poev-06: eval_rating={self.eval_rating_poev} outside [19.0, 183.0]")
        if self.instructors_poev_stage not in INS_POLICY_EVALUATOR_STATES:
            ins_poev_creden_issues.append(f"INS-poev-06: invalid stage {self.instructors_poev_stage}")
        return len(ins_poev_creden_issues) == 0, ins_poev_creden_issues


class InstructorsPolicyEvaluatorCredentialRecordProcessor:
    """Institutional Policy Evaluator processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 183
    INS_CREDENTIAL_RECORD_FACTOR = 1.33

    def __init__(self):
        self._ins_poev_creden_registry: Dict[str, InstructorsPolicyEvaluatorCredentialRecordRecord] = {}
        self._ins_poev_creden_audit: List[str] = []

    def upsert_credential_record_poev(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsPolicyEvaluatorCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in policy_evaluator."""
        ins_poev_creden_rec = InstructorsPolicyEvaluatorCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_poev_stage=stage,
            eval_rating_poev=float(value),
        )
        self._ins_poev_creden_registry[rec_id] = ins_poev_creden_rec
        self._ins_poev_creden_audit.append(f"INS:poev:CredentialRecord:{rec_id}={value:.2f}")
        return ins_poev_creden_rec

    def smooth_credential_record_series(self, ins_poev_creden_series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over CredentialRecord eval_rating time series."""
        if not ins_poev_creden_series:
            return {"entity": "CredentialRecord", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        ins_poev_creden_ema = ins_poev_creden_series[0] * self.INS_CREDENTIAL_RECORD_FACTOR
        ins_poev_creden_prev = ins_poev_creden_ema
        for ins_poev_creden_pt in ins_poev_creden_series[1:]:
            ins_poev_creden_prev = ins_poev_creden_ema
            ins_poev_creden_adj = (ins_poev_creden_pt * self.INS_CREDENTIAL_RECORD_FACTOR) + 0.1
            ins_poev_creden_ema = (alpha * ins_poev_creden_adj) + ((1.0 - alpha) * ins_poev_creden_ema)
        return {
            "entity": "CredentialRecord",
            "metric": "eval_rating",
            "ema": round(ins_poev_creden_ema, 4),
            "slope": round(ins_poev_creden_ema - ins_poev_creden_prev, 4),
        }

    def filter_credential_record_above_poev(self, min_eval_rating: float = 36.5) -> List[InstructorsPolicyEvaluatorCredentialRecordRecord]:
        """Return CredentialRecord records in policy_evaluator where eval_rating_poev >= threshold."""
        return [r for r in self._ins_poev_creden_registry.values() if r.eval_rating_poev >= min_eval_rating]

    def export_credential_record_snapshot_poev(self) -> str:
        """Serialize CredentialRecord policy_evaluator registry state as JSON snapshot."""
        ins_poev_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_poev_stage,
                "eval_rating": r.eval_rating_poev,
                "score": r.compute_credential_record_score_poev(),
            }
            for r in self._ins_poev_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "policy_evaluator", "entity": "CredentialRecord", "rows": ins_poev_creden_rows}, indent=2)
