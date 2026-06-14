"""Enterprise LMS Instructors: ETL Data Transformer.

Domain Code: INS | Module: instructors.data_transformer
Implements field normalization, enrichment mapping, and schema projection for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_DATA_TRANSFORMER_VERSION = "2.6.6"
INS_DATA_TRANSFORMER_SEED = 246
INS_DATA_TRANSFORMER_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_DATA_TRANSFORMER_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsDataTransformerDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.71
    eval_rating: float = 1.3
    response_hrs: float = 76.0
    cohort_size: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_data_transformer_246"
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

class InstructorsDataTransformerService:
    """Specialized ETL Data Transformer controller for Instructors (INS)."""

    def __init__(self, capacity: int = 346):
        self.capacity = capacity
        self._instructors_data_transformer_items: Dict[str, InstructorsDataTransformerDescriptor] = {}
        self._instructors_data_transformer_events: List[str] = []

    def register_faculty_profile_ins(self, item: InstructorsDataTransformerDescriptor) -> InstructorsDataTransformerDescriptor:
        """Register FacultyProfile descriptor inside Instructors data_transformer."""
        uid = item.instructors_uid
        self._instructors_data_transformer_items[uid] = item
        self._instructors_data_transformer_events.append(f"INS:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_workload_quota_ins(self) -> Dict[str, Any]:
        """Summarize teaching_load and eval_rating across registered WorkloadQuota records."""
        items = list(self._instructors_data_transformer_items.values())
        if not items:
            return {"domain": "instructors", "archetype": "data_transformer", "count": 0, "teaching_load_avg": 0.0}
        avg_m0 = sum(getattr(it, "teaching_load", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "eval_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "instructors",
            "archetype": "data_transformer",
            "count": len(items),
            "teaching_load_avg": round(avg_m0, 4),
            "eval_rating_avg": round(avg_m1, 4),
        }

@dataclass
class InstructorsDataTransformerFacultyProfileRecord:
    """ETL Data Transformer record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_datr_stage: str = "ONBOARDED"
    teaching_load_datr: float = 25.3
    ins_datr_facult_tags: List[str] = field(default_factory=lambda: ["INS", "datr", "faculty_profile"])
    ins_datr_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_datr(self, weight: float = 1.76) -> float:
        """Evaluate datr weighted teaching_load score for FacultyProfile."""
        ins_datr_facult_raw = (self.teaching_load_datr * weight) + 3.3
        ins_datr_facult_clamped = max(22.0, min(146.0, ins_datr_facult_raw))
        return round(ins_datr_facult_clamped, 4)

    def validate_faculty_profile_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile data_transformer invariants and teaching_load bounds [22.0, 146.0]."""
        ins_datr_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_datr_facult_issues.append("INS-datr-01: missing faculty_profile_id")
        if self.teaching_load_datr < 22.0 or self.teaching_load_datr > 146.0:
            ins_datr_facult_issues.append(f"INS-datr-01: teaching_load={self.teaching_load_datr} outside [22.0, 146.0]")
        if self.instructors_datr_stage not in INS_DATA_TRANSFORMER_STATES:
            ins_datr_facult_issues.append(f"INS-datr-01: invalid stage {self.instructors_datr_stage}")
        return len(ins_datr_facult_issues) == 0, ins_datr_facult_issues


class InstructorsDataTransformerFacultyProfileProcessor:
    """ETL Data Transformer processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 146
    INS_FACULTY_PROFILE_FACTOR = 1.76

    def __init__(self):
        self._ins_datr_facult_registry: Dict[str, InstructorsDataTransformerFacultyProfileRecord] = {}
        self._ins_datr_facult_audit: List[str] = []

    def upsert_faculty_profile_datr(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsDataTransformerFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in data_transformer."""
        ins_datr_facult_rec = InstructorsDataTransformerFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_datr_stage=stage,
            teaching_load_datr=float(value),
        )
        self._ins_datr_facult_registry[rec_id] = ins_datr_facult_rec
        self._ins_datr_facult_audit.append(f"INS:datr:FacultyProfile:{rec_id}={value:.2f}")
        return ins_datr_facult_rec

    def evaluate_faculty_profile_cohort(self, ins_datr_facult_samples: List[float]) -> Dict[str, Any]:
        """Compute FacultyProfile cohort dispersion and z-score outlier count."""
        if not ins_datr_facult_samples:
            return {"entity": "FacultyProfile", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        ins_datr_facult_scaled = [round((v * self.INS_FACULTY_PROFILE_FACTOR) + 3.3, 4) for v in ins_datr_facult_samples]
        ins_datr_facult_n = len(ins_datr_facult_scaled)
        ins_datr_facult_mean = sum(ins_datr_facult_scaled) / float(ins_datr_facult_n)
        ins_datr_facult_var = sum((x - ins_datr_facult_mean) ** 2 for x in ins_datr_facult_scaled) / float(ins_datr_facult_n)
        ins_datr_facult_std = math.sqrt(ins_datr_facult_var) or 1e-6
        ins_datr_facult_outliers = sum(1 for x in ins_datr_facult_scaled if abs(x - ins_datr_facult_mean) > 2.0 * ins_datr_facult_std)
        return {
            "entity": "FacultyProfile",
            "metric": "teaching_load",
            "count": ins_datr_facult_n,
            "mean": round(ins_datr_facult_mean, 4),
            "std_dev": round(ins_datr_facult_std, 4),
            "outliers": ins_datr_facult_outliers,
        }

    def filter_faculty_profile_above_datr(self, min_teaching_load: float = 22.0) -> List[InstructorsDataTransformerFacultyProfileRecord]:
        """Return FacultyProfile records in data_transformer where teaching_load_datr >= threshold."""
        return [r for r in self._ins_datr_facult_registry.values() if r.teaching_load_datr >= min_teaching_load]

    def export_faculty_profile_snapshot_datr(self) -> str:
        """Serialize FacultyProfile data_transformer registry state as JSON snapshot."""
        ins_datr_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_datr_stage,
                "teaching_load": r.teaching_load_datr,
                "score": r.compute_faculty_profile_score_datr(),
            }
            for r in self._ins_datr_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "data_transformer", "entity": "FacultyProfile", "rows": ins_datr_facult_rows}, indent=2)

@dataclass
class InstructorsDataTransformerWorkloadQuotaRecord:
    """ETL Data Transformer record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_datr_stage: str = "ASSIGNED"
    eval_rating_datr: float = 12.4
    ins_datr_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "datr", "workload_quota"])
    ins_datr_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_datr(self, weight: float = 1.08) -> float:
        """Evaluate datr weighted eval_rating score for WorkloadQuota."""
        ins_datr_worklo_raw = (self.eval_rating_datr * weight) + 4.4
        ins_datr_worklo_clamped = max(8.0, min(175.0, ins_datr_worklo_raw))
        return round(ins_datr_worklo_clamped, 4)

    def validate_workload_quota_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota data_transformer invariants and eval_rating bounds [8.0, 175.0]."""
        ins_datr_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_datr_worklo_issues.append("INS-datr-02: missing workload_quota_id")
        if self.eval_rating_datr < 8.0 or self.eval_rating_datr > 175.0:
            ins_datr_worklo_issues.append(f"INS-datr-02: eval_rating={self.eval_rating_datr} outside [8.0, 175.0]")
        if self.instructors_datr_stage not in INS_DATA_TRANSFORMER_STATES:
            ins_datr_worklo_issues.append(f"INS-datr-02: invalid stage {self.instructors_datr_stage}")
        return len(ins_datr_worklo_issues) == 0, ins_datr_worklo_issues


class InstructorsDataTransformerWorkloadQuotaProcessor:
    """ETL Data Transformer processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 175
    INS_WORKLOAD_QUOTA_FACTOR = 1.08

    def __init__(self):
        self._ins_datr_worklo_registry: Dict[str, InstructorsDataTransformerWorkloadQuotaRecord] = {}
        self._ins_datr_worklo_audit: List[str] = []

    def upsert_workload_quota_datr(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsDataTransformerWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in data_transformer."""
        ins_datr_worklo_rec = InstructorsDataTransformerWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_datr_stage=stage,
            eval_rating_datr=float(value),
        )
        self._ins_datr_worklo_registry[rec_id] = ins_datr_worklo_rec
        self._ins_datr_worklo_audit.append(f"INS:datr:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_datr_worklo_rec

    def smooth_workload_quota_series(self, ins_datr_worklo_series: List[float], alpha: float = 0.22) -> Dict[str, Any]:
        """Apply exponential smoothing over WorkloadQuota eval_rating time series."""
        if not ins_datr_worklo_series:
            return {"entity": "WorkloadQuota", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        ins_datr_worklo_ema = ins_datr_worklo_series[0] * self.INS_WORKLOAD_QUOTA_FACTOR
        ins_datr_worklo_prev = ins_datr_worklo_ema
        for ins_datr_worklo_pt in ins_datr_worklo_series[1:]:
            ins_datr_worklo_prev = ins_datr_worklo_ema
            ins_datr_worklo_adj = (ins_datr_worklo_pt * self.INS_WORKLOAD_QUOTA_FACTOR) + 4.4
            ins_datr_worklo_ema = (alpha * ins_datr_worklo_adj) + ((1.0 - alpha) * ins_datr_worklo_ema)
        return {
            "entity": "WorkloadQuota",
            "metric": "eval_rating",
            "ema": round(ins_datr_worklo_ema, 4),
            "slope": round(ins_datr_worklo_ema - ins_datr_worklo_prev, 4),
        }

    def filter_workload_quota_above_datr(self, min_eval_rating: float = 11.5) -> List[InstructorsDataTransformerWorkloadQuotaRecord]:
        """Return WorkloadQuota records in data_transformer where eval_rating_datr >= threshold."""
        return [r for r in self._ins_datr_worklo_registry.values() if r.eval_rating_datr >= min_eval_rating]

    def export_workload_quota_snapshot_datr(self) -> str:
        """Serialize WorkloadQuota data_transformer registry state as JSON snapshot."""
        ins_datr_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_datr_stage,
                "eval_rating": r.eval_rating_datr,
                "score": r.compute_workload_quota_score_datr(),
            }
            for r in self._ins_datr_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "data_transformer", "entity": "WorkloadQuota", "rows": ins_datr_worklo_rows}, indent=2)

@dataclass
class InstructorsDataTransformerOfficeSlotRecord:
    """ETL Data Transformer record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_datr_stage: str = "ACTIVE"
    response_hrs_datr: float = 19.8
    ins_datr_office_tags: List[str] = field(default_factory=lambda: ["INS", "datr", "office_slot"])
    ins_datr_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_datr(self, weight: float = 1.25) -> float:
        """Evaluate datr weighted response_hrs score for OfficeSlot."""
        ins_datr_office_raw = (self.response_hrs_datr * weight) + 0.8
        ins_datr_office_clamped = max(19.0, min(54.0, ins_datr_office_raw))
        return round(ins_datr_office_clamped, 4)

    def validate_office_slot_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot data_transformer invariants and response_hrs bounds [19.0, 54.0]."""
        ins_datr_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_datr_office_issues.append("INS-datr-03: missing office_slot_id")
        if self.response_hrs_datr < 19.0 or self.response_hrs_datr > 54.0:
            ins_datr_office_issues.append(f"INS-datr-03: response_hrs={self.response_hrs_datr} outside [19.0, 54.0]")
        if self.instructors_datr_stage not in INS_DATA_TRANSFORMER_STATES:
            ins_datr_office_issues.append(f"INS-datr-03: invalid stage {self.instructors_datr_stage}")
        return len(ins_datr_office_issues) == 0, ins_datr_office_issues


class InstructorsDataTransformerOfficeSlotProcessor:
    """ETL Data Transformer processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 54
    INS_OFFICE_SLOT_FACTOR = 1.25

    def __init__(self):
        self._ins_datr_office_registry: Dict[str, InstructorsDataTransformerOfficeSlotRecord] = {}
        self._ins_datr_office_audit: List[str] = []

    def upsert_office_slot_datr(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsDataTransformerOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in data_transformer."""
        ins_datr_office_rec = InstructorsDataTransformerOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_datr_stage=stage,
            response_hrs_datr=float(value),
        )
        self._ins_datr_office_registry[rec_id] = ins_datr_office_rec
        self._ins_datr_office_audit.append(f"INS:datr:OfficeSlot:{rec_id}={value:.2f}")
        return ins_datr_office_rec

    def quantiles_office_slot_band(self, ins_datr_office_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for OfficeSlot response_hrs."""
        if not ins_datr_office_values:
            return {"entity": "OfficeSlot", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_datr_office_sorted = sorted(round(v * self.INS_OFFICE_SLOT_FACTOR + 0.8, 4) for v in ins_datr_office_values)
        ins_datr_office_k = len(ins_datr_office_sorted) - 1
        ins_datr_office_p25 = ins_datr_office_sorted[int(0.25 * ins_datr_office_k)]
        ins_datr_office_p50 = ins_datr_office_sorted[int(0.50 * ins_datr_office_k)]
        ins_datr_office_p90 = ins_datr_office_sorted[int(0.90 * ins_datr_office_k)]
        return {
            "entity": "OfficeSlot",
            "metric": "response_hrs",
            "p25": ins_datr_office_p25,
            "p50": ins_datr_office_p50,
            "p90": ins_datr_office_p90,
        }

    def filter_office_slot_above_datr(self, min_response_hrs: float = 26.0) -> List[InstructorsDataTransformerOfficeSlotRecord]:
        """Return OfficeSlot records in data_transformer where response_hrs_datr >= threshold."""
        return [r for r in self._ins_datr_office_registry.values() if r.response_hrs_datr >= min_response_hrs]

    def export_office_slot_snapshot_datr(self) -> str:
        """Serialize OfficeSlot data_transformer registry state as JSON snapshot."""
        ins_datr_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_datr_stage,
                "response_hrs": r.response_hrs_datr,
                "score": r.compute_office_slot_score_datr(),
            }
            for r in self._ins_datr_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "data_transformer", "entity": "OfficeSlot", "rows": ins_datr_office_rows}, indent=2)

@dataclass
class InstructorsDataTransformerPeerEvalRecord:
    """ETL Data Transformer record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_datr_stage: str = "SABBATICAL"
    cohort_size_datr: float = 6.9
    ins_datr_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "datr", "peer_eval"])
    ins_datr_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_datr(self, weight: float = 1.42) -> float:
        """Evaluate datr weighted cohort_size score for PeerEval."""
        ins_datr_peer_e_raw = (self.cohort_size_datr * weight) + 1.9
        ins_datr_peer_e_clamped = max(5.0, min(83.0, ins_datr_peer_e_raw))
        return round(ins_datr_peer_e_clamped, 4)

    def validate_peer_eval_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval data_transformer invariants and cohort_size bounds [5.0, 83.0]."""
        ins_datr_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_datr_peer_e_issues.append("INS-datr-04: missing peer_eval_id")
        if self.cohort_size_datr < 5.0 or self.cohort_size_datr > 83.0:
            ins_datr_peer_e_issues.append(f"INS-datr-04: cohort_size={self.cohort_size_datr} outside [5.0, 83.0]")
        if self.instructors_datr_stage not in INS_DATA_TRANSFORMER_STATES:
            ins_datr_peer_e_issues.append(f"INS-datr-04: invalid stage {self.instructors_datr_stage}")
        return len(ins_datr_peer_e_issues) == 0, ins_datr_peer_e_issues


class InstructorsDataTransformerPeerEvalProcessor:
    """ETL Data Transformer processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 83
    INS_PEER_EVAL_FACTOR = 1.42

    def __init__(self):
        self._ins_datr_peer_e_registry: Dict[str, InstructorsDataTransformerPeerEvalRecord] = {}
        self._ins_datr_peer_e_audit: List[str] = []

    def upsert_peer_eval_datr(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsDataTransformerPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in data_transformer."""
        ins_datr_peer_e_rec = InstructorsDataTransformerPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_datr_stage=stage,
            cohort_size_datr=float(value),
        )
        self._ins_datr_peer_e_registry[rec_id] = ins_datr_peer_e_rec
        self._ins_datr_peer_e_audit.append(f"INS:datr:PeerEval:{rec_id}={value:.2f}")
        return ins_datr_peer_e_rec

    def audit_peer_eval_drift(self, ins_datr_peer_e_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PeerEval threshold drift and integrity digest."""
        ins_datr_peer_e_breaches = [x for x in ins_datr_peer_e_obs if x < 5.0 or x > 83.0]
        ins_datr_peer_e_digest_src = f"INS:datr:PeerEval:{len(ins_datr_peer_e_obs)}:{len(ins_datr_peer_e_breaches)}"
        ins_datr_peer_e_digest = hashlib.sha256(ins_datr_peer_e_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_datr_peer_e_ratio = round(len(ins_datr_peer_e_breaches) / float(len(ins_datr_peer_e_obs)), 4) if ins_datr_peer_e_obs else 0.0
        return {
            "entity": "PeerEval",
            "total": len(ins_datr_peer_e_obs),
            "breaches": len(ins_datr_peer_e_breaches),
            "breach_ratio": ins_datr_peer_e_ratio,
            "digest": ins_datr_peer_e_digest,
        }

    def filter_peer_eval_above_datr(self, min_cohort_size: float = 15.5) -> List[InstructorsDataTransformerPeerEvalRecord]:
        """Return PeerEval records in data_transformer where cohort_size_datr >= threshold."""
        return [r for r in self._ins_datr_peer_e_registry.values() if r.cohort_size_datr >= min_cohort_size]

    def export_peer_eval_snapshot_datr(self) -> str:
        """Serialize PeerEval data_transformer registry state as JSON snapshot."""
        ins_datr_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_datr_stage,
                "cohort_size": r.cohort_size_datr,
                "score": r.compute_peer_eval_score_datr(),
            }
            for r in self._ins_datr_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "data_transformer", "entity": "PeerEval", "rows": ins_datr_peer_e_rows}, indent=2)

@dataclass
class InstructorsDataTransformerCourseLeadRecord:
    """ETL Data Transformer record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_datr_stage: str = "ONBOARDED"
    teaching_load_datr: float = 19.0
    ins_datr_course_tags: List[str] = field(default_factory=lambda: ["INS", "datr", "course_lead"])
    ins_datr_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_datr(self, weight: float = 1.59) -> float:
        """Evaluate datr weighted teaching_load score for CourseLead."""
        ins_datr_course_raw = (self.teaching_load_datr * weight) + 3.0
        ins_datr_course_clamped = max(16.0, min(112.0, ins_datr_course_raw))
        return round(ins_datr_course_clamped, 4)

    def validate_course_lead_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead data_transformer invariants and teaching_load bounds [16.0, 112.0]."""
        ins_datr_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_datr_course_issues.append("INS-datr-05: missing course_lead_id")
        if self.teaching_load_datr < 16.0 or self.teaching_load_datr > 112.0:
            ins_datr_course_issues.append(f"INS-datr-05: teaching_load={self.teaching_load_datr} outside [16.0, 112.0]")
        if self.instructors_datr_stage not in INS_DATA_TRANSFORMER_STATES:
            ins_datr_course_issues.append(f"INS-datr-05: invalid stage {self.instructors_datr_stage}")
        return len(ins_datr_course_issues) == 0, ins_datr_course_issues


class InstructorsDataTransformerCourseLeadProcessor:
    """ETL Data Transformer processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 112
    INS_COURSE_LEAD_FACTOR = 1.59

    def __init__(self):
        self._ins_datr_course_registry: Dict[str, InstructorsDataTransformerCourseLeadRecord] = {}
        self._ins_datr_course_audit: List[str] = []

    def upsert_course_lead_datr(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsDataTransformerCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in data_transformer."""
        ins_datr_course_rec = InstructorsDataTransformerCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_datr_stage=stage,
            teaching_load_datr=float(value),
        )
        self._ins_datr_course_registry[rec_id] = ins_datr_course_rec
        self._ins_datr_course_audit.append(f"INS:datr:CourseLead:{rec_id}={value:.2f}")
        return ins_datr_course_rec

    def entropy_course_lead_buckets(self, ins_datr_course_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CourseLead."""
        if not ins_datr_course_points:
            return {"entity": "CourseLead", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        ins_datr_course_lo, ins_datr_course_hi = min(ins_datr_course_points), max(ins_datr_course_points)
        ins_datr_course_span = (ins_datr_course_hi - ins_datr_course_lo) or 1.0
        ins_datr_course_hist = [0] * bins
        for ins_datr_course_p in ins_datr_course_points:
            ins_datr_course_bi = min(bins - 1, int(((ins_datr_course_p - ins_datr_course_lo) / ins_datr_course_span) * bins))
            ins_datr_course_hist[ins_datr_course_bi] += 1
        ins_datr_course_tot = float(len(ins_datr_course_points))
        ins_datr_course_ent = -sum((c / ins_datr_course_tot) * math.log2(c / ins_datr_course_tot) for c in ins_datr_course_hist if c > 0)
        return {
            "entity": "CourseLead",
            "bins": ins_datr_course_hist,
            "entropy": round(ins_datr_course_ent, 4),
        }

    def filter_course_lead_above_datr(self, min_teaching_load: float = 30.0) -> List[InstructorsDataTransformerCourseLeadRecord]:
        """Return CourseLead records in data_transformer where teaching_load_datr >= threshold."""
        return [r for r in self._ins_datr_course_registry.values() if r.teaching_load_datr >= min_teaching_load]

    def export_course_lead_snapshot_datr(self) -> str:
        """Serialize CourseLead data_transformer registry state as JSON snapshot."""
        ins_datr_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_datr_stage,
                "teaching_load": r.teaching_load_datr,
                "score": r.compute_course_lead_score_datr(),
            }
            for r in self._ins_datr_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "data_transformer", "entity": "CourseLead", "rows": ins_datr_course_rows}, indent=2)

@dataclass
class InstructorsDataTransformerCredentialRecordRecord:
    """ETL Data Transformer record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_datr_stage: str = "ASSIGNED"
    eval_rating_datr: float = 6.1
    ins_datr_creden_tags: List[str] = field(default_factory=lambda: ["INS", "datr", "credential_record"])
    ins_datr_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_datr(self, weight: float = 1.76) -> float:
        """Evaluate datr weighted eval_rating score for CredentialRecord."""
        ins_datr_creden_raw = (self.eval_rating_datr * weight) + 4.1
        ins_datr_creden_clamped = max(2.0, min(141.0, ins_datr_creden_raw))
        return round(ins_datr_creden_clamped, 4)

    def validate_credential_record_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord data_transformer invariants and eval_rating bounds [2.0, 141.0]."""
        ins_datr_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_datr_creden_issues.append("INS-datr-06: missing credential_record_id")
        if self.eval_rating_datr < 2.0 or self.eval_rating_datr > 141.0:
            ins_datr_creden_issues.append(f"INS-datr-06: eval_rating={self.eval_rating_datr} outside [2.0, 141.0]")
        if self.instructors_datr_stage not in INS_DATA_TRANSFORMER_STATES:
            ins_datr_creden_issues.append(f"INS-datr-06: invalid stage {self.instructors_datr_stage}")
        return len(ins_datr_creden_issues) == 0, ins_datr_creden_issues


class InstructorsDataTransformerCredentialRecordProcessor:
    """ETL Data Transformer processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 141
    INS_CREDENTIAL_RECORD_FACTOR = 1.76

    def __init__(self):
        self._ins_datr_creden_registry: Dict[str, InstructorsDataTransformerCredentialRecordRecord] = {}
        self._ins_datr_creden_audit: List[str] = []

    def upsert_credential_record_datr(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsDataTransformerCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in data_transformer."""
        ins_datr_creden_rec = InstructorsDataTransformerCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_datr_stage=stage,
            eval_rating_datr=float(value),
        )
        self._ins_datr_creden_registry[rec_id] = ins_datr_creden_rec
        self._ins_datr_creden_audit.append(f"INS:datr:CredentialRecord:{rec_id}={value:.2f}")
        return ins_datr_creden_rec

    def evaluate_credential_record_cohort(self, ins_datr_creden_samples: List[float]) -> Dict[str, Any]:
        """Compute CredentialRecord cohort dispersion and z-score outlier count."""
        if not ins_datr_creden_samples:
            return {"entity": "CredentialRecord", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        ins_datr_creden_scaled = [round((v * self.INS_CREDENTIAL_RECORD_FACTOR) + 4.1, 4) for v in ins_datr_creden_samples]
        ins_datr_creden_n = len(ins_datr_creden_scaled)
        ins_datr_creden_mean = sum(ins_datr_creden_scaled) / float(ins_datr_creden_n)
        ins_datr_creden_var = sum((x - ins_datr_creden_mean) ** 2 for x in ins_datr_creden_scaled) / float(ins_datr_creden_n)
        ins_datr_creden_std = math.sqrt(ins_datr_creden_var) or 1e-6
        ins_datr_creden_outliers = sum(1 for x in ins_datr_creden_scaled if abs(x - ins_datr_creden_mean) > 2.0 * ins_datr_creden_std)
        return {
            "entity": "CredentialRecord",
            "metric": "eval_rating",
            "count": ins_datr_creden_n,
            "mean": round(ins_datr_creden_mean, 4),
            "std_dev": round(ins_datr_creden_std, 4),
            "outliers": ins_datr_creden_outliers,
        }

    def filter_credential_record_above_datr(self, min_eval_rating: float = 19.5) -> List[InstructorsDataTransformerCredentialRecordRecord]:
        """Return CredentialRecord records in data_transformer where eval_rating_datr >= threshold."""
        return [r for r in self._ins_datr_creden_registry.values() if r.eval_rating_datr >= min_eval_rating]

    def export_credential_record_snapshot_datr(self) -> str:
        """Serialize CredentialRecord data_transformer registry state as JSON snapshot."""
        ins_datr_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_datr_stage,
                "eval_rating": r.eval_rating_datr,
                "score": r.compute_credential_record_score_datr(),
            }
            for r in self._ins_datr_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "data_transformer", "entity": "CredentialRecord", "rows": ins_datr_creden_rows}, indent=2)
