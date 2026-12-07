"""Enterprise LMS Instructors: REST API Endpoint Controller.

Domain Code: INS | Module: instructors.rest_controller
Implements request validation, route dispatch, and structured response envelopes for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_REST_CONTROLLER_VERSION = "2.6.4"
INS_REST_CONTROLLER_SEED = 274
INS_REST_CONTROLLER_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_REST_CONTROLLER_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsRestControllerDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.49
    eval_rating: float = 1.2
    response_hrs: float = 14.0
    cohort_size: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_rest_controller_274"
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

class InstructorsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Instructors (INS)."""

    def __init__(self, capacity: int = 374):
        self.capacity = capacity
        self._instructors_rest_controller_items: Dict[str, InstructorsRestControllerDescriptor] = {}
        self._instructors_rest_controller_events: List[str] = []

    def register_faculty_profile_ins(self, item: InstructorsRestControllerDescriptor) -> InstructorsRestControllerDescriptor:
        """Register FacultyProfile descriptor inside Instructors rest_controller."""
        uid = item.instructors_uid
        self._instructors_rest_controller_items[uid] = item
        self._instructors_rest_controller_events.append(f"INS:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_workload_quota_ins(self) -> Dict[str, Any]:
        """Summarize teaching_load and eval_rating across registered WorkloadQuota records."""
        items = list(self._instructors_rest_controller_items.values())
        if not items:
            return {"domain": "instructors", "archetype": "rest_controller", "count": 0, "teaching_load_avg": 0.0}
        avg_m0 = sum(getattr(it, "teaching_load", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "eval_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "instructors",
            "archetype": "rest_controller",
            "count": len(items),
            "teaching_load_avg": round(avg_m0, 4),
            "eval_rating_avg": round(avg_m1, 4),
        }

@dataclass
class InstructorsRestControllerFacultyProfileRecord:
    """REST API Endpoint Controller record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_reco_stage: str = "ONBOARDED"
    teaching_load_reco: float = 27.3
    ins_reco_facult_tags: List[str] = field(default_factory=lambda: ["INS", "reco", "faculty_profile"])
    ins_reco_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_reco(self, weight: float = 1.19) -> float:
        """Evaluate reco weighted teaching_load score for FacultyProfile."""
        ins_reco_facult_raw = (self.teaching_load_reco * weight) + 2.3
        ins_reco_facult_clamped = max(25.0, min(174.0, ins_reco_facult_raw))
        return round(ins_reco_facult_clamped, 4)

    def validate_faculty_profile_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile rest_controller invariants and teaching_load bounds [25.0, 174.0]."""
        ins_reco_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_reco_facult_issues.append("INS-reco-01: missing faculty_profile_id")
        if self.teaching_load_reco < 25.0 or self.teaching_load_reco > 174.0:
            ins_reco_facult_issues.append(f"INS-reco-01: teaching_load={self.teaching_load_reco} outside [25.0, 174.0]")
        if self.instructors_reco_stage not in INS_REST_CONTROLLER_STATES:
            ins_reco_facult_issues.append(f"INS-reco-01: invalid stage {self.instructors_reco_stage}")
        return len(ins_reco_facult_issues) == 0, ins_reco_facult_issues


class InstructorsRestControllerFacultyProfileProcessor:
    """REST API Endpoint Controller processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 174
    INS_FACULTY_PROFILE_FACTOR = 1.19

    def __init__(self):
        self._ins_reco_facult_registry: Dict[str, InstructorsRestControllerFacultyProfileRecord] = {}
        self._ins_reco_facult_audit: List[str] = []

    def upsert_faculty_profile_reco(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsRestControllerFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in rest_controller."""
        ins_reco_facult_rec = InstructorsRestControllerFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_reco_stage=stage,
            teaching_load_reco=float(value),
        )
        self._ins_reco_facult_registry[rec_id] = ins_reco_facult_rec
        self._ins_reco_facult_audit.append(f"INS:reco:FacultyProfile:{rec_id}={value:.2f}")
        return ins_reco_facult_rec

    def entropy_faculty_profile_buckets(self, ins_reco_facult_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for FacultyProfile."""
        if not ins_reco_facult_points:
            return {"entity": "FacultyProfile", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        ins_reco_facult_lo, ins_reco_facult_hi = min(ins_reco_facult_points), max(ins_reco_facult_points)
        ins_reco_facult_span = (ins_reco_facult_hi - ins_reco_facult_lo) or 1.0
        ins_reco_facult_hist = [0] * bins
        for ins_reco_facult_p in ins_reco_facult_points:
            ins_reco_facult_bi = min(bins - 1, int(((ins_reco_facult_p - ins_reco_facult_lo) / ins_reco_facult_span) * bins))
            ins_reco_facult_hist[ins_reco_facult_bi] += 1
        ins_reco_facult_tot = float(len(ins_reco_facult_points))
        ins_reco_facult_ent = -sum((c / ins_reco_facult_tot) * math.log2(c / ins_reco_facult_tot) for c in ins_reco_facult_hist if c > 0)
        return {
            "entity": "FacultyProfile",
            "bins": ins_reco_facult_hist,
            "entropy": round(ins_reco_facult_ent, 4),
        }

    def filter_faculty_profile_above_reco(self, min_teaching_load: float = 25.0) -> List[InstructorsRestControllerFacultyProfileRecord]:
        """Return FacultyProfile records in rest_controller where teaching_load_reco >= threshold."""
        return [r for r in self._ins_reco_facult_registry.values() if r.teaching_load_reco >= min_teaching_load]

    def export_faculty_profile_snapshot_reco(self) -> str:
        """Serialize FacultyProfile rest_controller registry state as JSON snapshot."""
        ins_reco_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_reco_stage,
                "teaching_load": r.teaching_load_reco,
                "score": r.compute_faculty_profile_score_reco(),
            }
            for r in self._ins_reco_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "rest_controller", "entity": "FacultyProfile", "rows": ins_reco_facult_rows}, indent=2)

@dataclass
class InstructorsRestControllerWorkloadQuotaRecord:
    """REST API Endpoint Controller record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_reco_stage: str = "ASSIGNED"
    eval_rating_reco: float = 12.5
    ins_reco_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "reco", "workload_quota"])
    ins_reco_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_reco(self, weight: float = 1.36) -> float:
        """Evaluate reco weighted eval_rating score for WorkloadQuota."""
        ins_reco_worklo_raw = (self.eval_rating_reco * weight) + 1.5
        ins_reco_worklo_clamped = max(11.0, min(53.0, ins_reco_worklo_raw))
        return round(ins_reco_worklo_clamped, 4)

    def validate_workload_quota_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota rest_controller invariants and eval_rating bounds [11.0, 53.0]."""
        ins_reco_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_reco_worklo_issues.append("INS-reco-02: missing workload_quota_id")
        if self.eval_rating_reco < 11.0 or self.eval_rating_reco > 53.0:
            ins_reco_worklo_issues.append(f"INS-reco-02: eval_rating={self.eval_rating_reco} outside [11.0, 53.0]")
        if self.instructors_reco_stage not in INS_REST_CONTROLLER_STATES:
            ins_reco_worklo_issues.append(f"INS-reco-02: invalid stage {self.instructors_reco_stage}")
        return len(ins_reco_worklo_issues) == 0, ins_reco_worklo_issues


class InstructorsRestControllerWorkloadQuotaProcessor:
    """REST API Endpoint Controller processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 53
    INS_WORKLOAD_QUOTA_FACTOR = 1.36

    def __init__(self):
        self._ins_reco_worklo_registry: Dict[str, InstructorsRestControllerWorkloadQuotaRecord] = {}
        self._ins_reco_worklo_audit: List[str] = []

    def upsert_workload_quota_reco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsRestControllerWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in rest_controller."""
        ins_reco_worklo_rec = InstructorsRestControllerWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_reco_stage=stage,
            eval_rating_reco=float(value),
        )
        self._ins_reco_worklo_registry[rec_id] = ins_reco_worklo_rec
        self._ins_reco_worklo_audit.append(f"INS:reco:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_reco_worklo_rec

    def evaluate_workload_quota_cohort(self, ins_reco_worklo_samples: List[float]) -> Dict[str, Any]:
        """Compute WorkloadQuota cohort dispersion and z-score outlier count."""
        if not ins_reco_worklo_samples:
            return {"entity": "WorkloadQuota", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        ins_reco_worklo_scaled = [round((v * self.INS_WORKLOAD_QUOTA_FACTOR) + 1.5, 4) for v in ins_reco_worklo_samples]
        ins_reco_worklo_n = len(ins_reco_worklo_scaled)
        ins_reco_worklo_mean = sum(ins_reco_worklo_scaled) / float(ins_reco_worklo_n)
        ins_reco_worklo_var = sum((x - ins_reco_worklo_mean) ** 2 for x in ins_reco_worklo_scaled) / float(ins_reco_worklo_n)
        ins_reco_worklo_std = math.sqrt(ins_reco_worklo_var) or 1e-6
        ins_reco_worklo_outliers = sum(1 for x in ins_reco_worklo_scaled if abs(x - ins_reco_worklo_mean) > 2.0 * ins_reco_worklo_std)
        return {
            "entity": "WorkloadQuota",
            "metric": "eval_rating",
            "count": ins_reco_worklo_n,
            "mean": round(ins_reco_worklo_mean, 4),
            "std_dev": round(ins_reco_worklo_std, 4),
            "outliers": ins_reco_worklo_outliers,
        }

    def filter_workload_quota_above_reco(self, min_eval_rating: float = 14.5) -> List[InstructorsRestControllerWorkloadQuotaRecord]:
        """Return WorkloadQuota records in rest_controller where eval_rating_reco >= threshold."""
        return [r for r in self._ins_reco_worklo_registry.values() if r.eval_rating_reco >= min_eval_rating]

    def export_workload_quota_snapshot_reco(self) -> str:
        """Serialize WorkloadQuota rest_controller registry state as JSON snapshot."""
        ins_reco_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_reco_stage,
                "eval_rating": r.eval_rating_reco,
                "score": r.compute_workload_quota_score_reco(),
            }
            for r in self._ins_reco_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "rest_controller", "entity": "WorkloadQuota", "rows": ins_reco_worklo_rows}, indent=2)

@dataclass
class InstructorsRestControllerOfficeSlotRecord:
    """REST API Endpoint Controller record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_reco_stage: str = "ACTIVE"
    response_hrs_reco: float = 22.7
    ins_reco_office_tags: List[str] = field(default_factory=lambda: ["INS", "reco", "office_slot"])
    ins_reco_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_reco(self, weight: float = 1.53) -> float:
        """Evaluate reco weighted response_hrs score for OfficeSlot."""
        ins_reco_office_raw = (self.response_hrs_reco * weight) + 0.7
        ins_reco_office_clamped = max(22.0, min(82.0, ins_reco_office_raw))
        return round(ins_reco_office_clamped, 4)

    def validate_office_slot_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot rest_controller invariants and response_hrs bounds [22.0, 82.0]."""
        ins_reco_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_reco_office_issues.append("INS-reco-03: missing office_slot_id")
        if self.response_hrs_reco < 22.0 or self.response_hrs_reco > 82.0:
            ins_reco_office_issues.append(f"INS-reco-03: response_hrs={self.response_hrs_reco} outside [22.0, 82.0]")
        if self.instructors_reco_stage not in INS_REST_CONTROLLER_STATES:
            ins_reco_office_issues.append(f"INS-reco-03: invalid stage {self.instructors_reco_stage}")
        return len(ins_reco_office_issues) == 0, ins_reco_office_issues


class InstructorsRestControllerOfficeSlotProcessor:
    """REST API Endpoint Controller processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 82
    INS_OFFICE_SLOT_FACTOR = 1.53

    def __init__(self):
        self._ins_reco_office_registry: Dict[str, InstructorsRestControllerOfficeSlotRecord] = {}
        self._ins_reco_office_audit: List[str] = []

    def upsert_office_slot_reco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsRestControllerOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in rest_controller."""
        ins_reco_office_rec = InstructorsRestControllerOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_reco_stage=stage,
            response_hrs_reco=float(value),
        )
        self._ins_reco_office_registry[rec_id] = ins_reco_office_rec
        self._ins_reco_office_audit.append(f"INS:reco:OfficeSlot:{rec_id}={value:.2f}")
        return ins_reco_office_rec

    def smooth_office_slot_series(self, ins_reco_office_series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over OfficeSlot response_hrs time series."""
        if not ins_reco_office_series:
            return {"entity": "OfficeSlot", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        ins_reco_office_ema = ins_reco_office_series[0] * self.INS_OFFICE_SLOT_FACTOR
        ins_reco_office_prev = ins_reco_office_ema
        for ins_reco_office_pt in ins_reco_office_series[1:]:
            ins_reco_office_prev = ins_reco_office_ema
            ins_reco_office_adj = (ins_reco_office_pt * self.INS_OFFICE_SLOT_FACTOR) + 0.7
            ins_reco_office_ema = (alpha * ins_reco_office_adj) + ((1.0 - alpha) * ins_reco_office_ema)
        return {
            "entity": "OfficeSlot",
            "metric": "response_hrs",
            "ema": round(ins_reco_office_ema, 4),
            "slope": round(ins_reco_office_ema - ins_reco_office_prev, 4),
        }

    def filter_office_slot_above_reco(self, min_response_hrs: float = 29.0) -> List[InstructorsRestControllerOfficeSlotRecord]:
        """Return OfficeSlot records in rest_controller where response_hrs_reco >= threshold."""
        return [r for r in self._ins_reco_office_registry.values() if r.response_hrs_reco >= min_response_hrs]

    def export_office_slot_snapshot_reco(self) -> str:
        """Serialize OfficeSlot rest_controller registry state as JSON snapshot."""
        ins_reco_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_reco_stage,
                "response_hrs": r.response_hrs_reco,
                "score": r.compute_office_slot_score_reco(),
            }
            for r in self._ins_reco_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "rest_controller", "entity": "OfficeSlot", "rows": ins_reco_office_rows}, indent=2)

@dataclass
class InstructorsRestControllerPeerEvalRecord:
    """REST API Endpoint Controller record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_reco_stage: str = "SABBATICAL"
    cohort_size_reco: float = 12.6
    ins_reco_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "reco", "peer_eval"])
    ins_reco_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_reco(self, weight: float = 1.7) -> float:
        """Evaluate reco weighted cohort_size score for PeerEval."""
        ins_reco_peer_e_raw = (self.cohort_size_reco * weight) + 4.6
        ins_reco_peer_e_clamped = max(8.0, min(111.0, ins_reco_peer_e_raw))
        return round(ins_reco_peer_e_clamped, 4)

    def validate_peer_eval_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval rest_controller invariants and cohort_size bounds [8.0, 111.0]."""
        ins_reco_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_reco_peer_e_issues.append("INS-reco-04: missing peer_eval_id")
        if self.cohort_size_reco < 8.0 or self.cohort_size_reco > 111.0:
            ins_reco_peer_e_issues.append(f"INS-reco-04: cohort_size={self.cohort_size_reco} outside [8.0, 111.0]")
        if self.instructors_reco_stage not in INS_REST_CONTROLLER_STATES:
            ins_reco_peer_e_issues.append(f"INS-reco-04: invalid stage {self.instructors_reco_stage}")
        return len(ins_reco_peer_e_issues) == 0, ins_reco_peer_e_issues


class InstructorsRestControllerPeerEvalProcessor:
    """REST API Endpoint Controller processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 111
    INS_PEER_EVAL_FACTOR = 1.7

    def __init__(self):
        self._ins_reco_peer_e_registry: Dict[str, InstructorsRestControllerPeerEvalRecord] = {}
        self._ins_reco_peer_e_audit: List[str] = []

    def upsert_peer_eval_reco(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsRestControllerPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in rest_controller."""
        ins_reco_peer_e_rec = InstructorsRestControllerPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_reco_stage=stage,
            cohort_size_reco=float(value),
        )
        self._ins_reco_peer_e_registry[rec_id] = ins_reco_peer_e_rec
        self._ins_reco_peer_e_audit.append(f"INS:reco:PeerEval:{rec_id}={value:.2f}")
        return ins_reco_peer_e_rec

    def quantiles_peer_eval_band(self, ins_reco_peer_e_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PeerEval cohort_size."""
        if not ins_reco_peer_e_values:
            return {"entity": "PeerEval", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_reco_peer_e_sorted = sorted(round(v * self.INS_PEER_EVAL_FACTOR + 4.6, 4) for v in ins_reco_peer_e_values)
        ins_reco_peer_e_k = len(ins_reco_peer_e_sorted) - 1
        ins_reco_peer_e_p25 = ins_reco_peer_e_sorted[int(0.25 * ins_reco_peer_e_k)]
        ins_reco_peer_e_p50 = ins_reco_peer_e_sorted[int(0.50 * ins_reco_peer_e_k)]
        ins_reco_peer_e_p90 = ins_reco_peer_e_sorted[int(0.90 * ins_reco_peer_e_k)]
        return {
            "entity": "PeerEval",
            "metric": "cohort_size",
            "p25": ins_reco_peer_e_p25,
            "p50": ins_reco_peer_e_p50,
            "p90": ins_reco_peer_e_p90,
        }

    def filter_peer_eval_above_reco(self, min_cohort_size: float = 18.5) -> List[InstructorsRestControllerPeerEvalRecord]:
        """Return PeerEval records in rest_controller where cohort_size_reco >= threshold."""
        return [r for r in self._ins_reco_peer_e_registry.values() if r.cohort_size_reco >= min_cohort_size]

    def export_peer_eval_snapshot_reco(self) -> str:
        """Serialize PeerEval rest_controller registry state as JSON snapshot."""
        ins_reco_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_reco_stage,
                "cohort_size": r.cohort_size_reco,
                "score": r.compute_peer_eval_score_reco(),
            }
            for r in self._ins_reco_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "rest_controller", "entity": "PeerEval", "rows": ins_reco_peer_e_rows}, indent=2)

@dataclass
class InstructorsRestControllerCourseLeadRecord:
    """REST API Endpoint Controller record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_reco_stage: str = "ONBOARDED"
    teaching_load_reco: float = 22.8
    ins_reco_course_tags: List[str] = field(default_factory=lambda: ["INS", "reco", "course_lead"])
    ins_reco_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_reco(self, weight: float = 1.02) -> float:
        """Evaluate reco weighted teaching_load score for CourseLead."""
        ins_reco_course_raw = (self.teaching_load_reco * weight) + 3.8
        ins_reco_course_clamped = max(19.0, min(140.0, ins_reco_course_raw))
        return round(ins_reco_course_clamped, 4)

    def validate_course_lead_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead rest_controller invariants and teaching_load bounds [19.0, 140.0]."""
        ins_reco_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_reco_course_issues.append("INS-reco-05: missing course_lead_id")
        if self.teaching_load_reco < 19.0 or self.teaching_load_reco > 140.0:
            ins_reco_course_issues.append(f"INS-reco-05: teaching_load={self.teaching_load_reco} outside [19.0, 140.0]")
        if self.instructors_reco_stage not in INS_REST_CONTROLLER_STATES:
            ins_reco_course_issues.append(f"INS-reco-05: invalid stage {self.instructors_reco_stage}")
        return len(ins_reco_course_issues) == 0, ins_reco_course_issues


class InstructorsRestControllerCourseLeadProcessor:
    """REST API Endpoint Controller processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 140
    INS_COURSE_LEAD_FACTOR = 1.02

    def __init__(self):
        self._ins_reco_course_registry: Dict[str, InstructorsRestControllerCourseLeadRecord] = {}
        self._ins_reco_course_audit: List[str] = []

    def upsert_course_lead_reco(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsRestControllerCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in rest_controller."""
        ins_reco_course_rec = InstructorsRestControllerCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_reco_stage=stage,
            teaching_load_reco=float(value),
        )
        self._ins_reco_course_registry[rec_id] = ins_reco_course_rec
        self._ins_reco_course_audit.append(f"INS:reco:CourseLead:{rec_id}={value:.2f}")
        return ins_reco_course_rec

    def audit_course_lead_drift(self, ins_reco_course_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CourseLead threshold drift and integrity digest."""
        ins_reco_course_breaches = [x for x in ins_reco_course_obs if x < 19.0 or x > 140.0]
        ins_reco_course_digest_src = f"INS:reco:CourseLead:{len(ins_reco_course_obs)}:{len(ins_reco_course_breaches)}"
        ins_reco_course_digest = hashlib.sha256(ins_reco_course_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_reco_course_ratio = round(len(ins_reco_course_breaches) / float(len(ins_reco_course_obs)), 4) if ins_reco_course_obs else 0.0
        return {
            "entity": "CourseLead",
            "total": len(ins_reco_course_obs),
            "breaches": len(ins_reco_course_breaches),
            "breach_ratio": ins_reco_course_ratio,
            "digest": ins_reco_course_digest,
        }

    def filter_course_lead_above_reco(self, min_teaching_load: float = 33.0) -> List[InstructorsRestControllerCourseLeadRecord]:
        """Return CourseLead records in rest_controller where teaching_load_reco >= threshold."""
        return [r for r in self._ins_reco_course_registry.values() if r.teaching_load_reco >= min_teaching_load]

    def export_course_lead_snapshot_reco(self) -> str:
        """Serialize CourseLead rest_controller registry state as JSON snapshot."""
        ins_reco_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_reco_stage,
                "teaching_load": r.teaching_load_reco,
                "score": r.compute_course_lead_score_reco(),
            }
            for r in self._ins_reco_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "rest_controller", "entity": "CourseLead", "rows": ins_reco_course_rows}, indent=2)

@dataclass
class InstructorsRestControllerCredentialRecordRecord:
    """REST API Endpoint Controller record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_reco_stage: str = "ASSIGNED"
    eval_rating_reco: float = 8.0
    ins_reco_creden_tags: List[str] = field(default_factory=lambda: ["INS", "reco", "credential_record"])
    ins_reco_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_reco(self, weight: float = 1.19) -> float:
        """Evaluate reco weighted eval_rating score for CredentialRecord."""
        ins_reco_creden_raw = (self.eval_rating_reco * weight) + 3.0
        ins_reco_creden_clamped = max(5.0, min(169.0, ins_reco_creden_raw))
        return round(ins_reco_creden_clamped, 4)

    def validate_credential_record_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord rest_controller invariants and eval_rating bounds [5.0, 169.0]."""
        ins_reco_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_reco_creden_issues.append("INS-reco-06: missing credential_record_id")
        if self.eval_rating_reco < 5.0 or self.eval_rating_reco > 169.0:
            ins_reco_creden_issues.append(f"INS-reco-06: eval_rating={self.eval_rating_reco} outside [5.0, 169.0]")
        if self.instructors_reco_stage not in INS_REST_CONTROLLER_STATES:
            ins_reco_creden_issues.append(f"INS-reco-06: invalid stage {self.instructors_reco_stage}")
        return len(ins_reco_creden_issues) == 0, ins_reco_creden_issues


class InstructorsRestControllerCredentialRecordProcessor:
    """REST API Endpoint Controller processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 169
    INS_CREDENTIAL_RECORD_FACTOR = 1.19

    def __init__(self):
        self._ins_reco_creden_registry: Dict[str, InstructorsRestControllerCredentialRecordRecord] = {}
        self._ins_reco_creden_audit: List[str] = []

    def upsert_credential_record_reco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsRestControllerCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in rest_controller."""
        ins_reco_creden_rec = InstructorsRestControllerCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_reco_stage=stage,
            eval_rating_reco=float(value),
        )
        self._ins_reco_creden_registry[rec_id] = ins_reco_creden_rec
        self._ins_reco_creden_audit.append(f"INS:reco:CredentialRecord:{rec_id}={value:.2f}")
        return ins_reco_creden_rec

    def entropy_credential_record_buckets(self, ins_reco_creden_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CredentialRecord."""
        if not ins_reco_creden_points:
            return {"entity": "CredentialRecord", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        ins_reco_creden_lo, ins_reco_creden_hi = min(ins_reco_creden_points), max(ins_reco_creden_points)
        ins_reco_creden_span = (ins_reco_creden_hi - ins_reco_creden_lo) or 1.0
        ins_reco_creden_hist = [0] * bins
        for ins_reco_creden_p in ins_reco_creden_points:
            ins_reco_creden_bi = min(bins - 1, int(((ins_reco_creden_p - ins_reco_creden_lo) / ins_reco_creden_span) * bins))
            ins_reco_creden_hist[ins_reco_creden_bi] += 1
        ins_reco_creden_tot = float(len(ins_reco_creden_points))
        ins_reco_creden_ent = -sum((c / ins_reco_creden_tot) * math.log2(c / ins_reco_creden_tot) for c in ins_reco_creden_hist if c > 0)
        return {
            "entity": "CredentialRecord",
            "bins": ins_reco_creden_hist,
            "entropy": round(ins_reco_creden_ent, 4),
        }

    def filter_credential_record_above_reco(self, min_eval_rating: float = 22.5) -> List[InstructorsRestControllerCredentialRecordRecord]:
        """Return CredentialRecord records in rest_controller where eval_rating_reco >= threshold."""
        return [r for r in self._ins_reco_creden_registry.values() if r.eval_rating_reco >= min_eval_rating]

    def export_credential_record_snapshot_reco(self) -> str:
        """Serialize CredentialRecord rest_controller registry state as JSON snapshot."""
        ins_reco_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_reco_stage,
                "eval_rating": r.eval_rating_reco,
                "score": r.compute_credential_record_score_reco(),
            }
            for r in self._ins_reco_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "rest_controller", "entity": "CredentialRecord", "rows": ins_reco_creden_rows}, indent=2)
