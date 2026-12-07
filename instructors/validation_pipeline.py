"""Enterprise LMS Instructors: Business Invariant Validator.

Domain Code: INS | Module: instructors.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_VALIDATION_PIPELINE_VERSION = "2.6.9"
INS_VALIDATION_PIPELINE_SEED = 239
INS_VALIDATION_PIPELINE_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_VALIDATION_PIPELINE_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsValidationPipelineDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.64
    eval_rating: float = 2.45
    response_hrs: float = 69.0
    cohort_size: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_validation_pipeline_239"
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

class InstructorsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Instructors (INS)."""

    def __init__(self, capacity: int = 339):
        self.capacity = capacity
        self._instructors_validation_pipeline_items: Dict[str, InstructorsValidationPipelineDescriptor] = {}
        self._instructors_validation_pipeline_events: List[str] = []

    def register_faculty_profile_ins(self, item: InstructorsValidationPipelineDescriptor) -> InstructorsValidationPipelineDescriptor:
        """Register FacultyProfile descriptor inside Instructors validation_pipeline."""
        uid = item.instructors_uid
        self._instructors_validation_pipeline_items[uid] = item
        self._instructors_validation_pipeline_events.append(f"INS:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_workload_quota_ins(self) -> Dict[str, Any]:
        """Summarize teaching_load and eval_rating across registered WorkloadQuota records."""
        items = list(self._instructors_validation_pipeline_items.values())
        if not items:
            return {"domain": "instructors", "archetype": "validation_pipeline", "count": 0, "teaching_load_avg": 0.0}
        avg_m0 = sum(getattr(it, "teaching_load", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "eval_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "instructors",
            "archetype": "validation_pipeline",
            "count": len(items),
            "teaching_load_avg": round(avg_m0, 4),
            "eval_rating_avg": round(avg_m1, 4),
        }

@dataclass
class InstructorsValidationPipelineFacultyProfileRecord:
    """Business Invariant Validator record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_vapi_stage: str = "ONBOARDED"
    teaching_load_vapi: float = 16.2
    ins_vapi_facult_tags: List[str] = field(default_factory=lambda: ["INS", "vapi", "faculty_profile"])
    ins_vapi_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_vapi(self, weight: float = 1.69) -> float:
        """Evaluate vapi weighted teaching_load score for FacultyProfile."""
        ins_vapi_facult_raw = (self.teaching_load_vapi * weight) + 1.2
        ins_vapi_facult_clamped = max(15.0, min(139.0, ins_vapi_facult_raw))
        return round(ins_vapi_facult_clamped, 4)

    def validate_faculty_profile_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile validation_pipeline invariants and teaching_load bounds [15.0, 139.0]."""
        ins_vapi_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_vapi_facult_issues.append("INS-vapi-01: missing faculty_profile_id")
        if self.teaching_load_vapi < 15.0 or self.teaching_load_vapi > 139.0:
            ins_vapi_facult_issues.append(f"INS-vapi-01: teaching_load={self.teaching_load_vapi} outside [15.0, 139.0]")
        if self.instructors_vapi_stage not in INS_VALIDATION_PIPELINE_STATES:
            ins_vapi_facult_issues.append(f"INS-vapi-01: invalid stage {self.instructors_vapi_stage}")
        return len(ins_vapi_facult_issues) == 0, ins_vapi_facult_issues


class InstructorsValidationPipelineFacultyProfileProcessor:
    """Business Invariant Validator processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 139
    INS_FACULTY_PROFILE_FACTOR = 1.69

    def __init__(self):
        self._ins_vapi_facult_registry: Dict[str, InstructorsValidationPipelineFacultyProfileRecord] = {}
        self._ins_vapi_facult_audit: List[str] = []

    def upsert_faculty_profile_vapi(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsValidationPipelineFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in validation_pipeline."""
        ins_vapi_facult_rec = InstructorsValidationPipelineFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_vapi_stage=stage,
            teaching_load_vapi=float(value),
        )
        self._ins_vapi_facult_registry[rec_id] = ins_vapi_facult_rec
        self._ins_vapi_facult_audit.append(f"INS:vapi:FacultyProfile:{rec_id}={value:.2f}")
        return ins_vapi_facult_rec

    def entropy_faculty_profile_buckets(self, ins_vapi_facult_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for FacultyProfile."""
        if not ins_vapi_facult_points:
            return {"entity": "FacultyProfile", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        ins_vapi_facult_lo, ins_vapi_facult_hi = min(ins_vapi_facult_points), max(ins_vapi_facult_points)
        ins_vapi_facult_span = (ins_vapi_facult_hi - ins_vapi_facult_lo) or 1.0
        ins_vapi_facult_hist = [0] * bins
        for ins_vapi_facult_p in ins_vapi_facult_points:
            ins_vapi_facult_bi = min(bins - 1, int(((ins_vapi_facult_p - ins_vapi_facult_lo) / ins_vapi_facult_span) * bins))
            ins_vapi_facult_hist[ins_vapi_facult_bi] += 1
        ins_vapi_facult_tot = float(len(ins_vapi_facult_points))
        ins_vapi_facult_ent = -sum((c / ins_vapi_facult_tot) * math.log2(c / ins_vapi_facult_tot) for c in ins_vapi_facult_hist if c > 0)
        return {
            "entity": "FacultyProfile",
            "bins": ins_vapi_facult_hist,
            "entropy": round(ins_vapi_facult_ent, 4),
        }

    def filter_faculty_profile_above_vapi(self, min_teaching_load: float = 15.0) -> List[InstructorsValidationPipelineFacultyProfileRecord]:
        """Return FacultyProfile records in validation_pipeline where teaching_load_vapi >= threshold."""
        return [r for r in self._ins_vapi_facult_registry.values() if r.teaching_load_vapi >= min_teaching_load]

    def export_faculty_profile_snapshot_vapi(self) -> str:
        """Serialize FacultyProfile validation_pipeline registry state as JSON snapshot."""
        ins_vapi_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_vapi_stage,
                "teaching_load": r.teaching_load_vapi,
                "score": r.compute_faculty_profile_score_vapi(),
            }
            for r in self._ins_vapi_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "validation_pipeline", "entity": "FacultyProfile", "rows": ins_vapi_facult_rows}, indent=2)

@dataclass
class InstructorsValidationPipelineWorkloadQuotaRecord:
    """Business Invariant Validator record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_vapi_stage: str = "ASSIGNED"
    eval_rating_vapi: float = 2.6
    ins_vapi_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "vapi", "workload_quota"])
    ins_vapi_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_vapi(self, weight: float = 1.01) -> float:
        """Evaluate vapi weighted eval_rating score for WorkloadQuota."""
        ins_vapi_worklo_raw = (self.eval_rating_vapi * weight) + 1.6
        ins_vapi_worklo_clamped = max(1.0, min(168.0, ins_vapi_worklo_raw))
        return round(ins_vapi_worklo_clamped, 4)

    def validate_workload_quota_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota validation_pipeline invariants and eval_rating bounds [1.0, 168.0]."""
        ins_vapi_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_vapi_worklo_issues.append("INS-vapi-02: missing workload_quota_id")
        if self.eval_rating_vapi < 1.0 or self.eval_rating_vapi > 168.0:
            ins_vapi_worklo_issues.append(f"INS-vapi-02: eval_rating={self.eval_rating_vapi} outside [1.0, 168.0]")
        if self.instructors_vapi_stage not in INS_VALIDATION_PIPELINE_STATES:
            ins_vapi_worklo_issues.append(f"INS-vapi-02: invalid stage {self.instructors_vapi_stage}")
        return len(ins_vapi_worklo_issues) == 0, ins_vapi_worklo_issues


class InstructorsValidationPipelineWorkloadQuotaProcessor:
    """Business Invariant Validator processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 168
    INS_WORKLOAD_QUOTA_FACTOR = 1.01

    def __init__(self):
        self._ins_vapi_worklo_registry: Dict[str, InstructorsValidationPipelineWorkloadQuotaRecord] = {}
        self._ins_vapi_worklo_audit: List[str] = []

    def upsert_workload_quota_vapi(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsValidationPipelineWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in validation_pipeline."""
        ins_vapi_worklo_rec = InstructorsValidationPipelineWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_vapi_stage=stage,
            eval_rating_vapi=float(value),
        )
        self._ins_vapi_worklo_registry[rec_id] = ins_vapi_worklo_rec
        self._ins_vapi_worklo_audit.append(f"INS:vapi:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_vapi_worklo_rec

    def evaluate_workload_quota_cohort(self, ins_vapi_worklo_samples: List[float]) -> Dict[str, Any]:
        """Compute WorkloadQuota cohort dispersion and z-score outlier count."""
        if not ins_vapi_worklo_samples:
            return {"entity": "WorkloadQuota", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        ins_vapi_worklo_scaled = [round((v * self.INS_WORKLOAD_QUOTA_FACTOR) + 1.6, 4) for v in ins_vapi_worklo_samples]
        ins_vapi_worklo_n = len(ins_vapi_worklo_scaled)
        ins_vapi_worklo_mean = sum(ins_vapi_worklo_scaled) / float(ins_vapi_worklo_n)
        ins_vapi_worklo_var = sum((x - ins_vapi_worklo_mean) ** 2 for x in ins_vapi_worklo_scaled) / float(ins_vapi_worklo_n)
        ins_vapi_worklo_std = math.sqrt(ins_vapi_worklo_var) or 1e-6
        ins_vapi_worklo_outliers = sum(1 for x in ins_vapi_worklo_scaled if abs(x - ins_vapi_worklo_mean) > 2.0 * ins_vapi_worklo_std)
        return {
            "entity": "WorkloadQuota",
            "metric": "eval_rating",
            "count": ins_vapi_worklo_n,
            "mean": round(ins_vapi_worklo_mean, 4),
            "std_dev": round(ins_vapi_worklo_std, 4),
            "outliers": ins_vapi_worklo_outliers,
        }

    def filter_workload_quota_above_vapi(self, min_eval_rating: float = 4.5) -> List[InstructorsValidationPipelineWorkloadQuotaRecord]:
        """Return WorkloadQuota records in validation_pipeline where eval_rating_vapi >= threshold."""
        return [r for r in self._ins_vapi_worklo_registry.values() if r.eval_rating_vapi >= min_eval_rating]

    def export_workload_quota_snapshot_vapi(self) -> str:
        """Serialize WorkloadQuota validation_pipeline registry state as JSON snapshot."""
        ins_vapi_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_vapi_stage,
                "eval_rating": r.eval_rating_vapi,
                "score": r.compute_workload_quota_score_vapi(),
            }
            for r in self._ins_vapi_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "validation_pipeline", "entity": "WorkloadQuota", "rows": ins_vapi_worklo_rows}, indent=2)

@dataclass
class InstructorsValidationPipelineOfficeSlotRecord:
    """Business Invariant Validator record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_vapi_stage: str = "ACTIVE"
    response_hrs_vapi: float = 14.0
    ins_vapi_office_tags: List[str] = field(default_factory=lambda: ["INS", "vapi", "office_slot"])
    ins_vapi_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_vapi(self, weight: float = 1.18) -> float:
        """Evaluate vapi weighted response_hrs score for OfficeSlot."""
        ins_vapi_office_raw = (self.response_hrs_vapi * weight) + 2.0
        ins_vapi_office_clamped = max(12.0, min(197.0, ins_vapi_office_raw))
        return round(ins_vapi_office_clamped, 4)

    def validate_office_slot_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot validation_pipeline invariants and response_hrs bounds [12.0, 197.0]."""
        ins_vapi_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_vapi_office_issues.append("INS-vapi-03: missing office_slot_id")
        if self.response_hrs_vapi < 12.0 or self.response_hrs_vapi > 197.0:
            ins_vapi_office_issues.append(f"INS-vapi-03: response_hrs={self.response_hrs_vapi} outside [12.0, 197.0]")
        if self.instructors_vapi_stage not in INS_VALIDATION_PIPELINE_STATES:
            ins_vapi_office_issues.append(f"INS-vapi-03: invalid stage {self.instructors_vapi_stage}")
        return len(ins_vapi_office_issues) == 0, ins_vapi_office_issues


class InstructorsValidationPipelineOfficeSlotProcessor:
    """Business Invariant Validator processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 197
    INS_OFFICE_SLOT_FACTOR = 1.18

    def __init__(self):
        self._ins_vapi_office_registry: Dict[str, InstructorsValidationPipelineOfficeSlotRecord] = {}
        self._ins_vapi_office_audit: List[str] = []

    def upsert_office_slot_vapi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsValidationPipelineOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in validation_pipeline."""
        ins_vapi_office_rec = InstructorsValidationPipelineOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_vapi_stage=stage,
            response_hrs_vapi=float(value),
        )
        self._ins_vapi_office_registry[rec_id] = ins_vapi_office_rec
        self._ins_vapi_office_audit.append(f"INS:vapi:OfficeSlot:{rec_id}={value:.2f}")
        return ins_vapi_office_rec

    def smooth_office_slot_series(self, ins_vapi_office_series: List[float], alpha: float = 0.16) -> Dict[str, Any]:
        """Apply exponential smoothing over OfficeSlot response_hrs time series."""
        if not ins_vapi_office_series:
            return {"entity": "OfficeSlot", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        ins_vapi_office_ema = ins_vapi_office_series[0] * self.INS_OFFICE_SLOT_FACTOR
        ins_vapi_office_prev = ins_vapi_office_ema
        for ins_vapi_office_pt in ins_vapi_office_series[1:]:
            ins_vapi_office_prev = ins_vapi_office_ema
            ins_vapi_office_adj = (ins_vapi_office_pt * self.INS_OFFICE_SLOT_FACTOR) + 2.0
            ins_vapi_office_ema = (alpha * ins_vapi_office_adj) + ((1.0 - alpha) * ins_vapi_office_ema)
        return {
            "entity": "OfficeSlot",
            "metric": "response_hrs",
            "ema": round(ins_vapi_office_ema, 4),
            "slope": round(ins_vapi_office_ema - ins_vapi_office_prev, 4),
        }

    def filter_office_slot_above_vapi(self, min_response_hrs: float = 19.0) -> List[InstructorsValidationPipelineOfficeSlotRecord]:
        """Return OfficeSlot records in validation_pipeline where response_hrs_vapi >= threshold."""
        return [r for r in self._ins_vapi_office_registry.values() if r.response_hrs_vapi >= min_response_hrs]

    def export_office_slot_snapshot_vapi(self) -> str:
        """Serialize OfficeSlot validation_pipeline registry state as JSON snapshot."""
        ins_vapi_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_vapi_stage,
                "response_hrs": r.response_hrs_vapi,
                "score": r.compute_office_slot_score_vapi(),
            }
            for r in self._ins_vapi_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "validation_pipeline", "entity": "OfficeSlot", "rows": ins_vapi_office_rows}, indent=2)

@dataclass
class InstructorsValidationPipelinePeerEvalRecord:
    """Business Invariant Validator record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_vapi_stage: str = "SABBATICAL"
    cohort_size_vapi: float = 25.4
    ins_vapi_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "vapi", "peer_eval"])
    ins_vapi_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_vapi(self, weight: float = 1.35) -> float:
        """Evaluate vapi weighted cohort_size score for PeerEval."""
        ins_vapi_peer_e_raw = (self.cohort_size_vapi * weight) + 2.4
        ins_vapi_peer_e_clamped = max(23.0, min(76.0, ins_vapi_peer_e_raw))
        return round(ins_vapi_peer_e_clamped, 4)

    def validate_peer_eval_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval validation_pipeline invariants and cohort_size bounds [23.0, 76.0]."""
        ins_vapi_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_vapi_peer_e_issues.append("INS-vapi-04: missing peer_eval_id")
        if self.cohort_size_vapi < 23.0 or self.cohort_size_vapi > 76.0:
            ins_vapi_peer_e_issues.append(f"INS-vapi-04: cohort_size={self.cohort_size_vapi} outside [23.0, 76.0]")
        if self.instructors_vapi_stage not in INS_VALIDATION_PIPELINE_STATES:
            ins_vapi_peer_e_issues.append(f"INS-vapi-04: invalid stage {self.instructors_vapi_stage}")
        return len(ins_vapi_peer_e_issues) == 0, ins_vapi_peer_e_issues


class InstructorsValidationPipelinePeerEvalProcessor:
    """Business Invariant Validator processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 76
    INS_PEER_EVAL_FACTOR = 1.35

    def __init__(self):
        self._ins_vapi_peer_e_registry: Dict[str, InstructorsValidationPipelinePeerEvalRecord] = {}
        self._ins_vapi_peer_e_audit: List[str] = []

    def upsert_peer_eval_vapi(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsValidationPipelinePeerEvalRecord:
        """Create or update PeerEval record with cohort_size in validation_pipeline."""
        ins_vapi_peer_e_rec = InstructorsValidationPipelinePeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_vapi_stage=stage,
            cohort_size_vapi=float(value),
        )
        self._ins_vapi_peer_e_registry[rec_id] = ins_vapi_peer_e_rec
        self._ins_vapi_peer_e_audit.append(f"INS:vapi:PeerEval:{rec_id}={value:.2f}")
        return ins_vapi_peer_e_rec

    def quantiles_peer_eval_band(self, ins_vapi_peer_e_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PeerEval cohort_size."""
        if not ins_vapi_peer_e_values:
            return {"entity": "PeerEval", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_vapi_peer_e_sorted = sorted(round(v * self.INS_PEER_EVAL_FACTOR + 2.4, 4) for v in ins_vapi_peer_e_values)
        ins_vapi_peer_e_k = len(ins_vapi_peer_e_sorted) - 1
        ins_vapi_peer_e_p25 = ins_vapi_peer_e_sorted[int(0.25 * ins_vapi_peer_e_k)]
        ins_vapi_peer_e_p50 = ins_vapi_peer_e_sorted[int(0.50 * ins_vapi_peer_e_k)]
        ins_vapi_peer_e_p90 = ins_vapi_peer_e_sorted[int(0.90 * ins_vapi_peer_e_k)]
        return {
            "entity": "PeerEval",
            "metric": "cohort_size",
            "p25": ins_vapi_peer_e_p25,
            "p50": ins_vapi_peer_e_p50,
            "p90": ins_vapi_peer_e_p90,
        }

    def filter_peer_eval_above_vapi(self, min_cohort_size: float = 33.5) -> List[InstructorsValidationPipelinePeerEvalRecord]:
        """Return PeerEval records in validation_pipeline where cohort_size_vapi >= threshold."""
        return [r for r in self._ins_vapi_peer_e_registry.values() if r.cohort_size_vapi >= min_cohort_size]

    def export_peer_eval_snapshot_vapi(self) -> str:
        """Serialize PeerEval validation_pipeline registry state as JSON snapshot."""
        ins_vapi_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_vapi_stage,
                "cohort_size": r.cohort_size_vapi,
                "score": r.compute_peer_eval_score_vapi(),
            }
            for r in self._ins_vapi_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "validation_pipeline", "entity": "PeerEval", "rows": ins_vapi_peer_e_rows}, indent=2)

@dataclass
class InstructorsValidationPipelineCourseLeadRecord:
    """Business Invariant Validator record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_vapi_stage: str = "ONBOARDED"
    teaching_load_vapi: float = 11.8
    ins_vapi_course_tags: List[str] = field(default_factory=lambda: ["INS", "vapi", "course_lead"])
    ins_vapi_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_vapi(self, weight: float = 1.52) -> float:
        """Evaluate vapi weighted teaching_load score for CourseLead."""
        ins_vapi_course_raw = (self.teaching_load_vapi * weight) + 2.8
        ins_vapi_course_clamped = max(9.0, min(105.0, ins_vapi_course_raw))
        return round(ins_vapi_course_clamped, 4)

    def validate_course_lead_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead validation_pipeline invariants and teaching_load bounds [9.0, 105.0]."""
        ins_vapi_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_vapi_course_issues.append("INS-vapi-05: missing course_lead_id")
        if self.teaching_load_vapi < 9.0 or self.teaching_load_vapi > 105.0:
            ins_vapi_course_issues.append(f"INS-vapi-05: teaching_load={self.teaching_load_vapi} outside [9.0, 105.0]")
        if self.instructors_vapi_stage not in INS_VALIDATION_PIPELINE_STATES:
            ins_vapi_course_issues.append(f"INS-vapi-05: invalid stage {self.instructors_vapi_stage}")
        return len(ins_vapi_course_issues) == 0, ins_vapi_course_issues


class InstructorsValidationPipelineCourseLeadProcessor:
    """Business Invariant Validator processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 105
    INS_COURSE_LEAD_FACTOR = 1.52

    def __init__(self):
        self._ins_vapi_course_registry: Dict[str, InstructorsValidationPipelineCourseLeadRecord] = {}
        self._ins_vapi_course_audit: List[str] = []

    def upsert_course_lead_vapi(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsValidationPipelineCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in validation_pipeline."""
        ins_vapi_course_rec = InstructorsValidationPipelineCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_vapi_stage=stage,
            teaching_load_vapi=float(value),
        )
        self._ins_vapi_course_registry[rec_id] = ins_vapi_course_rec
        self._ins_vapi_course_audit.append(f"INS:vapi:CourseLead:{rec_id}={value:.2f}")
        return ins_vapi_course_rec

    def audit_course_lead_drift(self, ins_vapi_course_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CourseLead threshold drift and integrity digest."""
        ins_vapi_course_breaches = [x for x in ins_vapi_course_obs if x < 9.0 or x > 105.0]
        ins_vapi_course_digest_src = f"INS:vapi:CourseLead:{len(ins_vapi_course_obs)}:{len(ins_vapi_course_breaches)}"
        ins_vapi_course_digest = hashlib.sha256(ins_vapi_course_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_vapi_course_ratio = round(len(ins_vapi_course_breaches) / float(len(ins_vapi_course_obs)), 4) if ins_vapi_course_obs else 0.0
        return {
            "entity": "CourseLead",
            "total": len(ins_vapi_course_obs),
            "breaches": len(ins_vapi_course_breaches),
            "breach_ratio": ins_vapi_course_ratio,
            "digest": ins_vapi_course_digest,
        }

    def filter_course_lead_above_vapi(self, min_teaching_load: float = 23.0) -> List[InstructorsValidationPipelineCourseLeadRecord]:
        """Return CourseLead records in validation_pipeline where teaching_load_vapi >= threshold."""
        return [r for r in self._ins_vapi_course_registry.values() if r.teaching_load_vapi >= min_teaching_load]

    def export_course_lead_snapshot_vapi(self) -> str:
        """Serialize CourseLead validation_pipeline registry state as JSON snapshot."""
        ins_vapi_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_vapi_stage,
                "teaching_load": r.teaching_load_vapi,
                "score": r.compute_course_lead_score_vapi(),
            }
            for r in self._ins_vapi_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "validation_pipeline", "entity": "CourseLead", "rows": ins_vapi_course_rows}, indent=2)

@dataclass
class InstructorsValidationPipelineCredentialRecordRecord:
    """Business Invariant Validator record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_vapi_stage: str = "ASSIGNED"
    eval_rating_vapi: float = 23.2
    ins_vapi_creden_tags: List[str] = field(default_factory=lambda: ["INS", "vapi", "credential_record"])
    ins_vapi_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_vapi(self, weight: float = 1.69) -> float:
        """Evaluate vapi weighted eval_rating score for CredentialRecord."""
        ins_vapi_creden_raw = (self.eval_rating_vapi * weight) + 3.2
        ins_vapi_creden_clamped = max(20.0, min(134.0, ins_vapi_creden_raw))
        return round(ins_vapi_creden_clamped, 4)

    def validate_credential_record_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord validation_pipeline invariants and eval_rating bounds [20.0, 134.0]."""
        ins_vapi_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_vapi_creden_issues.append("INS-vapi-06: missing credential_record_id")
        if self.eval_rating_vapi < 20.0 or self.eval_rating_vapi > 134.0:
            ins_vapi_creden_issues.append(f"INS-vapi-06: eval_rating={self.eval_rating_vapi} outside [20.0, 134.0]")
        if self.instructors_vapi_stage not in INS_VALIDATION_PIPELINE_STATES:
            ins_vapi_creden_issues.append(f"INS-vapi-06: invalid stage {self.instructors_vapi_stage}")
        return len(ins_vapi_creden_issues) == 0, ins_vapi_creden_issues


class InstructorsValidationPipelineCredentialRecordProcessor:
    """Business Invariant Validator processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 134
    INS_CREDENTIAL_RECORD_FACTOR = 1.69

    def __init__(self):
        self._ins_vapi_creden_registry: Dict[str, InstructorsValidationPipelineCredentialRecordRecord] = {}
        self._ins_vapi_creden_audit: List[str] = []

    def upsert_credential_record_vapi(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsValidationPipelineCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in validation_pipeline."""
        ins_vapi_creden_rec = InstructorsValidationPipelineCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_vapi_stage=stage,
            eval_rating_vapi=float(value),
        )
        self._ins_vapi_creden_registry[rec_id] = ins_vapi_creden_rec
        self._ins_vapi_creden_audit.append(f"INS:vapi:CredentialRecord:{rec_id}={value:.2f}")
        return ins_vapi_creden_rec

    def entropy_credential_record_buckets(self, ins_vapi_creden_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CredentialRecord."""
        if not ins_vapi_creden_points:
            return {"entity": "CredentialRecord", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        ins_vapi_creden_lo, ins_vapi_creden_hi = min(ins_vapi_creden_points), max(ins_vapi_creden_points)
        ins_vapi_creden_span = (ins_vapi_creden_hi - ins_vapi_creden_lo) or 1.0
        ins_vapi_creden_hist = [0] * bins
        for ins_vapi_creden_p in ins_vapi_creden_points:
            ins_vapi_creden_bi = min(bins - 1, int(((ins_vapi_creden_p - ins_vapi_creden_lo) / ins_vapi_creden_span) * bins))
            ins_vapi_creden_hist[ins_vapi_creden_bi] += 1
        ins_vapi_creden_tot = float(len(ins_vapi_creden_points))
        ins_vapi_creden_ent = -sum((c / ins_vapi_creden_tot) * math.log2(c / ins_vapi_creden_tot) for c in ins_vapi_creden_hist if c > 0)
        return {
            "entity": "CredentialRecord",
            "bins": ins_vapi_creden_hist,
            "entropy": round(ins_vapi_creden_ent, 4),
        }

    def filter_credential_record_above_vapi(self, min_eval_rating: float = 37.5) -> List[InstructorsValidationPipelineCredentialRecordRecord]:
        """Return CredentialRecord records in validation_pipeline where eval_rating_vapi >= threshold."""
        return [r for r in self._ins_vapi_creden_registry.values() if r.eval_rating_vapi >= min_eval_rating]

    def export_credential_record_snapshot_vapi(self) -> str:
        """Serialize CredentialRecord validation_pipeline registry state as JSON snapshot."""
        ins_vapi_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_vapi_stage,
                "eval_rating": r.eval_rating_vapi,
                "score": r.compute_credential_record_score_vapi(),
            }
            for r in self._ins_vapi_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "validation_pipeline", "entity": "CredentialRecord", "rows": ins_vapi_creden_rows}, indent=2)
