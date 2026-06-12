"""Enterprise LMS Instructors: Business Intelligence Data Connector.

Domain Code: INS | Module: instructors.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_BI_CONNECTOR_VERSION = "2.6.7"
INS_BI_CONNECTOR_SEED = 337
INS_BI_CONNECTOR_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_BI_CONNECTOR_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsBiConnectorDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.62
    eval_rating: float = 1.35
    response_hrs: float = 77.0
    cohort_size: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_bi_connector_337"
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

class InstructorsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Instructors (INS)."""

    def __init__(self, capacity: int = 437):
        self.capacity = capacity
        self._instructors_bi_connector_items: Dict[str, InstructorsBiConnectorDescriptor] = {}
        self._instructors_bi_connector_events: List[str] = []

    def register_faculty_profile_ins(self, item: InstructorsBiConnectorDescriptor) -> InstructorsBiConnectorDescriptor:
        """Register FacultyProfile descriptor inside Instructors bi_connector."""
        uid = item.instructors_uid
        self._instructors_bi_connector_items[uid] = item
        self._instructors_bi_connector_events.append(f"INS:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_workload_quota_ins(self) -> Dict[str, Any]:
        """Summarize teaching_load and eval_rating across registered WorkloadQuota records."""
        items = list(self._instructors_bi_connector_items.values())
        if not items:
            return {"domain": "instructors", "archetype": "bi_connector", "count": 0, "teaching_load_avg": 0.0}
        avg_m0 = sum(getattr(it, "teaching_load", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "eval_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "instructors",
            "archetype": "bi_connector",
            "count": len(items),
            "teaching_load_avg": round(avg_m0, 4),
            "eval_rating_avg": round(avg_m1, 4),
        }

@dataclass
class InstructorsBiConnectorFacultyProfileRecord:
    """Business Intelligence Data Connector record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_bico_stage: str = "ONBOARDED"
    teaching_load_bico: float = 15.4
    ins_bico_facult_tags: List[str] = field(default_factory=lambda: ["INS", "bico", "faculty_profile"])
    ins_bico_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_bico(self, weight: float = 1.82) -> float:
        """Evaluate bico weighted teaching_load score for FacultyProfile."""
        ins_bico_facult_raw = (self.teaching_load_bico * weight) + 2.4
        ins_bico_facult_clamped = max(13.0, min(87.0, ins_bico_facult_raw))
        return round(ins_bico_facult_clamped, 4)

    def validate_faculty_profile_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile bi_connector invariants and teaching_load bounds [13.0, 87.0]."""
        ins_bico_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_bico_facult_issues.append("INS-bico-01: missing faculty_profile_id")
        if self.teaching_load_bico < 13.0 or self.teaching_load_bico > 87.0:
            ins_bico_facult_issues.append(f"INS-bico-01: teaching_load={self.teaching_load_bico} outside [13.0, 87.0]")
        if self.instructors_bico_stage not in INS_BI_CONNECTOR_STATES:
            ins_bico_facult_issues.append(f"INS-bico-01: invalid stage {self.instructors_bico_stage}")
        return len(ins_bico_facult_issues) == 0, ins_bico_facult_issues


class InstructorsBiConnectorFacultyProfileProcessor:
    """Business Intelligence Data Connector processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 87
    INS_FACULTY_PROFILE_FACTOR = 1.82

    def __init__(self):
        self._ins_bico_facult_registry: Dict[str, InstructorsBiConnectorFacultyProfileRecord] = {}
        self._ins_bico_facult_audit: List[str] = []

    def upsert_faculty_profile_bico(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsBiConnectorFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in bi_connector."""
        ins_bico_facult_rec = InstructorsBiConnectorFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_bico_stage=stage,
            teaching_load_bico=float(value),
        )
        self._ins_bico_facult_registry[rec_id] = ins_bico_facult_rec
        self._ins_bico_facult_audit.append(f"INS:bico:FacultyProfile:{rec_id}={value:.2f}")
        return ins_bico_facult_rec

    def audit_faculty_profile_drift(self, ins_bico_facult_obs: List[float]) -> Dict[str, Any]:
        """Evaluate FacultyProfile threshold drift and integrity digest."""
        ins_bico_facult_breaches = [x for x in ins_bico_facult_obs if x < 13.0 or x > 87.0]
        ins_bico_facult_digest_src = f"INS:bico:FacultyProfile:{len(ins_bico_facult_obs)}:{len(ins_bico_facult_breaches)}"
        ins_bico_facult_digest = hashlib.sha256(ins_bico_facult_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_bico_facult_ratio = round(len(ins_bico_facult_breaches) / float(len(ins_bico_facult_obs)), 4) if ins_bico_facult_obs else 0.0
        return {
            "entity": "FacultyProfile",
            "total": len(ins_bico_facult_obs),
            "breaches": len(ins_bico_facult_breaches),
            "breach_ratio": ins_bico_facult_ratio,
            "digest": ins_bico_facult_digest,
        }

    def filter_faculty_profile_above_bico(self, min_teaching_load: float = 13.0) -> List[InstructorsBiConnectorFacultyProfileRecord]:
        """Return FacultyProfile records in bi_connector where teaching_load_bico >= threshold."""
        return [r for r in self._ins_bico_facult_registry.values() if r.teaching_load_bico >= min_teaching_load]

    def export_faculty_profile_snapshot_bico(self) -> str:
        """Serialize FacultyProfile bi_connector registry state as JSON snapshot."""
        ins_bico_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_bico_stage,
                "teaching_load": r.teaching_load_bico,
                "score": r.compute_faculty_profile_score_bico(),
            }
            for r in self._ins_bico_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "bi_connector", "entity": "FacultyProfile", "rows": ins_bico_facult_rows}, indent=2)

@dataclass
class InstructorsBiConnectorWorkloadQuotaRecord:
    """Business Intelligence Data Connector record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_bico_stage: str = "ASSIGNED"
    eval_rating_bico: float = 27.2
    ins_bico_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "bico", "workload_quota"])
    ins_bico_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_bico(self, weight: float = 1.14) -> float:
        """Evaluate bico weighted eval_rating score for WorkloadQuota."""
        ins_bico_worklo_raw = (self.eval_rating_bico * weight) + 3.2
        ins_bico_worklo_clamped = max(24.0, min(116.0, ins_bico_worklo_raw))
        return round(ins_bico_worklo_clamped, 4)

    def validate_workload_quota_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota bi_connector invariants and eval_rating bounds [24.0, 116.0]."""
        ins_bico_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_bico_worklo_issues.append("INS-bico-02: missing workload_quota_id")
        if self.eval_rating_bico < 24.0 or self.eval_rating_bico > 116.0:
            ins_bico_worklo_issues.append(f"INS-bico-02: eval_rating={self.eval_rating_bico} outside [24.0, 116.0]")
        if self.instructors_bico_stage not in INS_BI_CONNECTOR_STATES:
            ins_bico_worklo_issues.append(f"INS-bico-02: invalid stage {self.instructors_bico_stage}")
        return len(ins_bico_worklo_issues) == 0, ins_bico_worklo_issues


class InstructorsBiConnectorWorkloadQuotaProcessor:
    """Business Intelligence Data Connector processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 116
    INS_WORKLOAD_QUOTA_FACTOR = 1.14

    def __init__(self):
        self._ins_bico_worklo_registry: Dict[str, InstructorsBiConnectorWorkloadQuotaRecord] = {}
        self._ins_bico_worklo_audit: List[str] = []

    def upsert_workload_quota_bico(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsBiConnectorWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in bi_connector."""
        ins_bico_worklo_rec = InstructorsBiConnectorWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_bico_stage=stage,
            eval_rating_bico=float(value),
        )
        self._ins_bico_worklo_registry[rec_id] = ins_bico_worklo_rec
        self._ins_bico_worklo_audit.append(f"INS:bico:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_bico_worklo_rec

    def entropy_workload_quota_buckets(self, ins_bico_worklo_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for WorkloadQuota."""
        if not ins_bico_worklo_points:
            return {"entity": "WorkloadQuota", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        ins_bico_worklo_lo, ins_bico_worklo_hi = min(ins_bico_worklo_points), max(ins_bico_worklo_points)
        ins_bico_worklo_span = (ins_bico_worklo_hi - ins_bico_worklo_lo) or 1.0
        ins_bico_worklo_hist = [0] * bins
        for ins_bico_worklo_p in ins_bico_worklo_points:
            ins_bico_worklo_bi = min(bins - 1, int(((ins_bico_worklo_p - ins_bico_worklo_lo) / ins_bico_worklo_span) * bins))
            ins_bico_worklo_hist[ins_bico_worklo_bi] += 1
        ins_bico_worklo_tot = float(len(ins_bico_worklo_points))
        ins_bico_worklo_ent = -sum((c / ins_bico_worklo_tot) * math.log2(c / ins_bico_worklo_tot) for c in ins_bico_worklo_hist if c > 0)
        return {
            "entity": "WorkloadQuota",
            "bins": ins_bico_worklo_hist,
            "entropy": round(ins_bico_worklo_ent, 4),
        }

    def filter_workload_quota_above_bico(self, min_eval_rating: float = 27.5) -> List[InstructorsBiConnectorWorkloadQuotaRecord]:
        """Return WorkloadQuota records in bi_connector where eval_rating_bico >= threshold."""
        return [r for r in self._ins_bico_worklo_registry.values() if r.eval_rating_bico >= min_eval_rating]

    def export_workload_quota_snapshot_bico(self) -> str:
        """Serialize WorkloadQuota bi_connector registry state as JSON snapshot."""
        ins_bico_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_bico_stage,
                "eval_rating": r.eval_rating_bico,
                "score": r.compute_workload_quota_score_bico(),
            }
            for r in self._ins_bico_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "bi_connector", "entity": "WorkloadQuota", "rows": ins_bico_worklo_rows}, indent=2)

@dataclass
class InstructorsBiConnectorOfficeSlotRecord:
    """Business Intelligence Data Connector record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_bico_stage: str = "ACTIVE"
    response_hrs_bico: float = 14.0
    ins_bico_office_tags: List[str] = field(default_factory=lambda: ["INS", "bico", "office_slot"])
    ins_bico_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_bico(self, weight: float = 1.31) -> float:
        """Evaluate bico weighted response_hrs score for OfficeSlot."""
        ins_bico_office_raw = (self.response_hrs_bico * weight) + 4.0
        ins_bico_office_clamped = max(10.0, min(145.0, ins_bico_office_raw))
        return round(ins_bico_office_clamped, 4)

    def validate_office_slot_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot bi_connector invariants and response_hrs bounds [10.0, 145.0]."""
        ins_bico_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_bico_office_issues.append("INS-bico-03: missing office_slot_id")
        if self.response_hrs_bico < 10.0 or self.response_hrs_bico > 145.0:
            ins_bico_office_issues.append(f"INS-bico-03: response_hrs={self.response_hrs_bico} outside [10.0, 145.0]")
        if self.instructors_bico_stage not in INS_BI_CONNECTOR_STATES:
            ins_bico_office_issues.append(f"INS-bico-03: invalid stage {self.instructors_bico_stage}")
        return len(ins_bico_office_issues) == 0, ins_bico_office_issues


class InstructorsBiConnectorOfficeSlotProcessor:
    """Business Intelligence Data Connector processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 145
    INS_OFFICE_SLOT_FACTOR = 1.31

    def __init__(self):
        self._ins_bico_office_registry: Dict[str, InstructorsBiConnectorOfficeSlotRecord] = {}
        self._ins_bico_office_audit: List[str] = []

    def upsert_office_slot_bico(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsBiConnectorOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in bi_connector."""
        ins_bico_office_rec = InstructorsBiConnectorOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_bico_stage=stage,
            response_hrs_bico=float(value),
        )
        self._ins_bico_office_registry[rec_id] = ins_bico_office_rec
        self._ins_bico_office_audit.append(f"INS:bico:OfficeSlot:{rec_id}={value:.2f}")
        return ins_bico_office_rec

    def evaluate_office_slot_cohort(self, ins_bico_office_samples: List[float]) -> Dict[str, Any]:
        """Compute OfficeSlot cohort dispersion and z-score outlier count."""
        if not ins_bico_office_samples:
            return {"entity": "OfficeSlot", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        ins_bico_office_scaled = [round((v * self.INS_OFFICE_SLOT_FACTOR) + 4.0, 4) for v in ins_bico_office_samples]
        ins_bico_office_n = len(ins_bico_office_scaled)
        ins_bico_office_mean = sum(ins_bico_office_scaled) / float(ins_bico_office_n)
        ins_bico_office_var = sum((x - ins_bico_office_mean) ** 2 for x in ins_bico_office_scaled) / float(ins_bico_office_n)
        ins_bico_office_std = math.sqrt(ins_bico_office_var) or 1e-6
        ins_bico_office_outliers = sum(1 for x in ins_bico_office_scaled if abs(x - ins_bico_office_mean) > 2.0 * ins_bico_office_std)
        return {
            "entity": "OfficeSlot",
            "metric": "response_hrs",
            "count": ins_bico_office_n,
            "mean": round(ins_bico_office_mean, 4),
            "std_dev": round(ins_bico_office_std, 4),
            "outliers": ins_bico_office_outliers,
        }

    def filter_office_slot_above_bico(self, min_response_hrs: float = 17.0) -> List[InstructorsBiConnectorOfficeSlotRecord]:
        """Return OfficeSlot records in bi_connector where response_hrs_bico >= threshold."""
        return [r for r in self._ins_bico_office_registry.values() if r.response_hrs_bico >= min_response_hrs]

    def export_office_slot_snapshot_bico(self) -> str:
        """Serialize OfficeSlot bi_connector registry state as JSON snapshot."""
        ins_bico_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_bico_stage,
                "response_hrs": r.response_hrs_bico,
                "score": r.compute_office_slot_score_bico(),
            }
            for r in self._ins_bico_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "bi_connector", "entity": "OfficeSlot", "rows": ins_bico_office_rows}, indent=2)

@dataclass
class InstructorsBiConnectorPeerEvalRecord:
    """Business Intelligence Data Connector record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_bico_stage: str = "SABBATICAL"
    cohort_size_bico: float = 21.1
    ins_bico_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "bico", "peer_eval"])
    ins_bico_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_bico(self, weight: float = 1.48) -> float:
        """Evaluate bico weighted cohort_size score for PeerEval."""
        ins_bico_peer_e_raw = (self.cohort_size_bico * weight) + 0.1
        ins_bico_peer_e_clamped = max(21.0, min(174.0, ins_bico_peer_e_raw))
        return round(ins_bico_peer_e_clamped, 4)

    def validate_peer_eval_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval bi_connector invariants and cohort_size bounds [21.0, 174.0]."""
        ins_bico_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_bico_peer_e_issues.append("INS-bico-04: missing peer_eval_id")
        if self.cohort_size_bico < 21.0 or self.cohort_size_bico > 174.0:
            ins_bico_peer_e_issues.append(f"INS-bico-04: cohort_size={self.cohort_size_bico} outside [21.0, 174.0]")
        if self.instructors_bico_stage not in INS_BI_CONNECTOR_STATES:
            ins_bico_peer_e_issues.append(f"INS-bico-04: invalid stage {self.instructors_bico_stage}")
        return len(ins_bico_peer_e_issues) == 0, ins_bico_peer_e_issues


class InstructorsBiConnectorPeerEvalProcessor:
    """Business Intelligence Data Connector processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 174
    INS_PEER_EVAL_FACTOR = 1.48

    def __init__(self):
        self._ins_bico_peer_e_registry: Dict[str, InstructorsBiConnectorPeerEvalRecord] = {}
        self._ins_bico_peer_e_audit: List[str] = []

    def upsert_peer_eval_bico(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsBiConnectorPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in bi_connector."""
        ins_bico_peer_e_rec = InstructorsBiConnectorPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_bico_stage=stage,
            cohort_size_bico=float(value),
        )
        self._ins_bico_peer_e_registry[rec_id] = ins_bico_peer_e_rec
        self._ins_bico_peer_e_audit.append(f"INS:bico:PeerEval:{rec_id}={value:.2f}")
        return ins_bico_peer_e_rec

    def smooth_peer_eval_series(self, ins_bico_peer_e_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over PeerEval cohort_size time series."""
        if not ins_bico_peer_e_series:
            return {"entity": "PeerEval", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        ins_bico_peer_e_ema = ins_bico_peer_e_series[0] * self.INS_PEER_EVAL_FACTOR
        ins_bico_peer_e_prev = ins_bico_peer_e_ema
        for ins_bico_peer_e_pt in ins_bico_peer_e_series[1:]:
            ins_bico_peer_e_prev = ins_bico_peer_e_ema
            ins_bico_peer_e_adj = (ins_bico_peer_e_pt * self.INS_PEER_EVAL_FACTOR) + 0.1
            ins_bico_peer_e_ema = (alpha * ins_bico_peer_e_adj) + ((1.0 - alpha) * ins_bico_peer_e_ema)
        return {
            "entity": "PeerEval",
            "metric": "cohort_size",
            "ema": round(ins_bico_peer_e_ema, 4),
            "slope": round(ins_bico_peer_e_ema - ins_bico_peer_e_prev, 4),
        }

    def filter_peer_eval_above_bico(self, min_cohort_size: float = 31.5) -> List[InstructorsBiConnectorPeerEvalRecord]:
        """Return PeerEval records in bi_connector where cohort_size_bico >= threshold."""
        return [r for r in self._ins_bico_peer_e_registry.values() if r.cohort_size_bico >= min_cohort_size]

    def export_peer_eval_snapshot_bico(self) -> str:
        """Serialize PeerEval bi_connector registry state as JSON snapshot."""
        ins_bico_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_bico_stage,
                "cohort_size": r.cohort_size_bico,
                "score": r.compute_peer_eval_score_bico(),
            }
            for r in self._ins_bico_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "bi_connector", "entity": "PeerEval", "rows": ins_bico_peer_e_rows}, indent=2)

@dataclass
class InstructorsBiConnectorCourseLeadRecord:
    """Business Intelligence Data Connector record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_bico_stage: str = "ONBOARDED"
    teaching_load_bico: float = 7.9
    ins_bico_course_tags: List[str] = field(default_factory=lambda: ["INS", "bico", "course_lead"])
    ins_bico_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_bico(self, weight: float = 1.65) -> float:
        """Evaluate bico weighted teaching_load score for CourseLead."""
        ins_bico_course_raw = (self.teaching_load_bico * weight) + 0.9
        ins_bico_course_clamped = max(7.0, min(53.0, ins_bico_course_raw))
        return round(ins_bico_course_clamped, 4)

    def validate_course_lead_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead bi_connector invariants and teaching_load bounds [7.0, 53.0]."""
        ins_bico_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_bico_course_issues.append("INS-bico-05: missing course_lead_id")
        if self.teaching_load_bico < 7.0 or self.teaching_load_bico > 53.0:
            ins_bico_course_issues.append(f"INS-bico-05: teaching_load={self.teaching_load_bico} outside [7.0, 53.0]")
        if self.instructors_bico_stage not in INS_BI_CONNECTOR_STATES:
            ins_bico_course_issues.append(f"INS-bico-05: invalid stage {self.instructors_bico_stage}")
        return len(ins_bico_course_issues) == 0, ins_bico_course_issues


class InstructorsBiConnectorCourseLeadProcessor:
    """Business Intelligence Data Connector processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 53
    INS_COURSE_LEAD_FACTOR = 1.65

    def __init__(self):
        self._ins_bico_course_registry: Dict[str, InstructorsBiConnectorCourseLeadRecord] = {}
        self._ins_bico_course_audit: List[str] = []

    def upsert_course_lead_bico(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsBiConnectorCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in bi_connector."""
        ins_bico_course_rec = InstructorsBiConnectorCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_bico_stage=stage,
            teaching_load_bico=float(value),
        )
        self._ins_bico_course_registry[rec_id] = ins_bico_course_rec
        self._ins_bico_course_audit.append(f"INS:bico:CourseLead:{rec_id}={value:.2f}")
        return ins_bico_course_rec

    def quantiles_course_lead_band(self, ins_bico_course_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CourseLead teaching_load."""
        if not ins_bico_course_values:
            return {"entity": "CourseLead", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_bico_course_sorted = sorted(round(v * self.INS_COURSE_LEAD_FACTOR + 0.9, 4) for v in ins_bico_course_values)
        ins_bico_course_k = len(ins_bico_course_sorted) - 1
        ins_bico_course_p25 = ins_bico_course_sorted[int(0.25 * ins_bico_course_k)]
        ins_bico_course_p50 = ins_bico_course_sorted[int(0.50 * ins_bico_course_k)]
        ins_bico_course_p90 = ins_bico_course_sorted[int(0.90 * ins_bico_course_k)]
        return {
            "entity": "CourseLead",
            "metric": "teaching_load",
            "p25": ins_bico_course_p25,
            "p50": ins_bico_course_p50,
            "p90": ins_bico_course_p90,
        }

    def filter_course_lead_above_bico(self, min_teaching_load: float = 21.0) -> List[InstructorsBiConnectorCourseLeadRecord]:
        """Return CourseLead records in bi_connector where teaching_load_bico >= threshold."""
        return [r for r in self._ins_bico_course_registry.values() if r.teaching_load_bico >= min_teaching_load]

    def export_course_lead_snapshot_bico(self) -> str:
        """Serialize CourseLead bi_connector registry state as JSON snapshot."""
        ins_bico_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_bico_stage,
                "teaching_load": r.teaching_load_bico,
                "score": r.compute_course_lead_score_bico(),
            }
            for r in self._ins_bico_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "bi_connector", "entity": "CourseLead", "rows": ins_bico_course_rows}, indent=2)

@dataclass
class InstructorsBiConnectorCredentialRecordRecord:
    """Business Intelligence Data Connector record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_bico_stage: str = "ASSIGNED"
    eval_rating_bico: float = 19.7
    ins_bico_creden_tags: List[str] = field(default_factory=lambda: ["INS", "bico", "credential_record"])
    ins_bico_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_bico(self, weight: float = 1.82) -> float:
        """Evaluate bico weighted eval_rating score for CredentialRecord."""
        ins_bico_creden_raw = (self.eval_rating_bico * weight) + 1.7
        ins_bico_creden_clamped = max(18.0, min(82.0, ins_bico_creden_raw))
        return round(ins_bico_creden_clamped, 4)

    def validate_credential_record_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord bi_connector invariants and eval_rating bounds [18.0, 82.0]."""
        ins_bico_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_bico_creden_issues.append("INS-bico-06: missing credential_record_id")
        if self.eval_rating_bico < 18.0 or self.eval_rating_bico > 82.0:
            ins_bico_creden_issues.append(f"INS-bico-06: eval_rating={self.eval_rating_bico} outside [18.0, 82.0]")
        if self.instructors_bico_stage not in INS_BI_CONNECTOR_STATES:
            ins_bico_creden_issues.append(f"INS-bico-06: invalid stage {self.instructors_bico_stage}")
        return len(ins_bico_creden_issues) == 0, ins_bico_creden_issues


class InstructorsBiConnectorCredentialRecordProcessor:
    """Business Intelligence Data Connector processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 82
    INS_CREDENTIAL_RECORD_FACTOR = 1.82

    def __init__(self):
        self._ins_bico_creden_registry: Dict[str, InstructorsBiConnectorCredentialRecordRecord] = {}
        self._ins_bico_creden_audit: List[str] = []

    def upsert_credential_record_bico(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsBiConnectorCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in bi_connector."""
        ins_bico_creden_rec = InstructorsBiConnectorCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_bico_stage=stage,
            eval_rating_bico=float(value),
        )
        self._ins_bico_creden_registry[rec_id] = ins_bico_creden_rec
        self._ins_bico_creden_audit.append(f"INS:bico:CredentialRecord:{rec_id}={value:.2f}")
        return ins_bico_creden_rec

    def audit_credential_record_drift(self, ins_bico_creden_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CredentialRecord threshold drift and integrity digest."""
        ins_bico_creden_breaches = [x for x in ins_bico_creden_obs if x < 18.0 or x > 82.0]
        ins_bico_creden_digest_src = f"INS:bico:CredentialRecord:{len(ins_bico_creden_obs)}:{len(ins_bico_creden_breaches)}"
        ins_bico_creden_digest = hashlib.sha256(ins_bico_creden_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_bico_creden_ratio = round(len(ins_bico_creden_breaches) / float(len(ins_bico_creden_obs)), 4) if ins_bico_creden_obs else 0.0
        return {
            "entity": "CredentialRecord",
            "total": len(ins_bico_creden_obs),
            "breaches": len(ins_bico_creden_breaches),
            "breach_ratio": ins_bico_creden_ratio,
            "digest": ins_bico_creden_digest,
        }

    def filter_credential_record_above_bico(self, min_eval_rating: float = 35.5) -> List[InstructorsBiConnectorCredentialRecordRecord]:
        """Return CredentialRecord records in bi_connector where eval_rating_bico >= threshold."""
        return [r for r in self._ins_bico_creden_registry.values() if r.eval_rating_bico >= min_eval_rating]

    def export_credential_record_snapshot_bico(self) -> str:
        """Serialize CredentialRecord bi_connector registry state as JSON snapshot."""
        ins_bico_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_bico_stage,
                "eval_rating": r.eval_rating_bico,
                "score": r.compute_credential_record_score_bico(),
            }
            for r in self._ins_bico_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "bi_connector", "entity": "CredentialRecord", "rows": ins_bico_creden_rows}, indent=2)
