"""Enterprise LMS Instructors: Analytical Report Aggregator.

Domain Code: INS | Module: instructors.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_REPORT_AGGREGATOR_VERSION = "2.6.3"
INS_REPORT_AGGREGATOR_SEED = 253
INS_REPORT_AGGREGATOR_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_REPORT_AGGREGATOR_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsReportAggregatorDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.28
    eval_rating: float = 1.65
    response_hrs: float = 83.0
    cohort_size: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_report_aggregator_253"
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

class InstructorsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Instructors (INS)."""

    def __init__(self, capacity: int = 353):
        self.capacity = capacity
        self._instructors_report_aggregator_items: Dict[str, InstructorsReportAggregatorDescriptor] = {}
        self._instructors_report_aggregator_events: List[str] = []

    def register_faculty_profile_ins(self, item: InstructorsReportAggregatorDescriptor) -> InstructorsReportAggregatorDescriptor:
        """Register FacultyProfile descriptor inside Instructors report_aggregator."""
        uid = item.instructors_uid
        self._instructors_report_aggregator_items[uid] = item
        self._instructors_report_aggregator_events.append(f"INS:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_workload_quota_ins(self) -> Dict[str, Any]:
        """Summarize teaching_load and eval_rating across registered WorkloadQuota records."""
        items = list(self._instructors_report_aggregator_items.values())
        if not items:
            return {"domain": "instructors", "archetype": "report_aggregator", "count": 0, "teaching_load_avg": 0.0}
        avg_m0 = sum(getattr(it, "teaching_load", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "eval_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "instructors",
            "archetype": "report_aggregator",
            "count": len(items),
            "teaching_load_avg": round(avg_m0, 4),
            "eval_rating_avg": round(avg_m1, 4),
        }

@dataclass
class InstructorsReportAggregatorFacultyProfileRecord:
    """Analytical Report Aggregator record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_reag_stage: str = "ONBOARDED"
    teaching_load_reag: float = 4.7
    ins_reag_facult_tags: List[str] = field(default_factory=lambda: ["INS", "reag", "faculty_profile"])
    ins_reag_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_reag(self, weight: float = 1.83) -> float:
        """Evaluate reag weighted teaching_load score for FacultyProfile."""
        ins_reag_facult_raw = (self.teaching_load_reag * weight) + 0.7
        ins_reag_facult_clamped = max(4.0, min(153.0, ins_reag_facult_raw))
        return round(ins_reag_facult_clamped, 4)

    def validate_faculty_profile_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile report_aggregator invariants and teaching_load bounds [4.0, 153.0]."""
        ins_reag_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_reag_facult_issues.append("INS-reag-01: missing faculty_profile_id")
        if self.teaching_load_reag < 4.0 or self.teaching_load_reag > 153.0:
            ins_reag_facult_issues.append(f"INS-reag-01: teaching_load={self.teaching_load_reag} outside [4.0, 153.0]")
        if self.instructors_reag_stage not in INS_REPORT_AGGREGATOR_STATES:
            ins_reag_facult_issues.append(f"INS-reag-01: invalid stage {self.instructors_reag_stage}")
        return len(ins_reag_facult_issues) == 0, ins_reag_facult_issues


class InstructorsReportAggregatorFacultyProfileProcessor:
    """Analytical Report Aggregator processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 153
    INS_FACULTY_PROFILE_FACTOR = 1.83

    def __init__(self):
        self._ins_reag_facult_registry: Dict[str, InstructorsReportAggregatorFacultyProfileRecord] = {}
        self._ins_reag_facult_audit: List[str] = []

    def upsert_faculty_profile_reag(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsReportAggregatorFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in report_aggregator."""
        ins_reag_facult_rec = InstructorsReportAggregatorFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_reag_stage=stage,
            teaching_load_reag=float(value),
        )
        self._ins_reag_facult_registry[rec_id] = ins_reag_facult_rec
        self._ins_reag_facult_audit.append(f"INS:reag:FacultyProfile:{rec_id}={value:.2f}")
        return ins_reag_facult_rec

    def smooth_faculty_profile_series(self, ins_reag_facult_series: List[float], alpha: float = 0.28) -> Dict[str, Any]:
        """Apply exponential smoothing over FacultyProfile teaching_load time series."""
        if not ins_reag_facult_series:
            return {"entity": "FacultyProfile", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        ins_reag_facult_ema = ins_reag_facult_series[0] * self.INS_FACULTY_PROFILE_FACTOR
        ins_reag_facult_prev = ins_reag_facult_ema
        for ins_reag_facult_pt in ins_reag_facult_series[1:]:
            ins_reag_facult_prev = ins_reag_facult_ema
            ins_reag_facult_adj = (ins_reag_facult_pt * self.INS_FACULTY_PROFILE_FACTOR) + 0.7
            ins_reag_facult_ema = (alpha * ins_reag_facult_adj) + ((1.0 - alpha) * ins_reag_facult_ema)
        return {
            "entity": "FacultyProfile",
            "metric": "teaching_load",
            "ema": round(ins_reag_facult_ema, 4),
            "slope": round(ins_reag_facult_ema - ins_reag_facult_prev, 4),
        }

    def filter_faculty_profile_above_reag(self, min_teaching_load: float = 4.0) -> List[InstructorsReportAggregatorFacultyProfileRecord]:
        """Return FacultyProfile records in report_aggregator where teaching_load_reag >= threshold."""
        return [r for r in self._ins_reag_facult_registry.values() if r.teaching_load_reag >= min_teaching_load]

    def export_faculty_profile_snapshot_reag(self) -> str:
        """Serialize FacultyProfile report_aggregator registry state as JSON snapshot."""
        ins_reag_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_reag_stage,
                "teaching_load": r.teaching_load_reag,
                "score": r.compute_faculty_profile_score_reag(),
            }
            for r in self._ins_reag_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "report_aggregator", "entity": "FacultyProfile", "rows": ins_reag_facult_rows}, indent=2)

@dataclass
class InstructorsReportAggregatorWorkloadQuotaRecord:
    """Analytical Report Aggregator record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_reag_stage: str = "ASSIGNED"
    eval_rating_reag: float = 17.5
    ins_reag_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "reag", "workload_quota"])
    ins_reag_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_reag(self, weight: float = 1.15) -> float:
        """Evaluate reag weighted eval_rating score for WorkloadQuota."""
        ins_reag_worklo_raw = (self.eval_rating_reag * weight) + 2.5
        ins_reag_worklo_clamped = max(15.0, min(182.0, ins_reag_worklo_raw))
        return round(ins_reag_worklo_clamped, 4)

    def validate_workload_quota_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota report_aggregator invariants and eval_rating bounds [15.0, 182.0]."""
        ins_reag_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_reag_worklo_issues.append("INS-reag-02: missing workload_quota_id")
        if self.eval_rating_reag < 15.0 or self.eval_rating_reag > 182.0:
            ins_reag_worklo_issues.append(f"INS-reag-02: eval_rating={self.eval_rating_reag} outside [15.0, 182.0]")
        if self.instructors_reag_stage not in INS_REPORT_AGGREGATOR_STATES:
            ins_reag_worklo_issues.append(f"INS-reag-02: invalid stage {self.instructors_reag_stage}")
        return len(ins_reag_worklo_issues) == 0, ins_reag_worklo_issues


class InstructorsReportAggregatorWorkloadQuotaProcessor:
    """Analytical Report Aggregator processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 182
    INS_WORKLOAD_QUOTA_FACTOR = 1.15

    def __init__(self):
        self._ins_reag_worklo_registry: Dict[str, InstructorsReportAggregatorWorkloadQuotaRecord] = {}
        self._ins_reag_worklo_audit: List[str] = []

    def upsert_workload_quota_reag(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsReportAggregatorWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in report_aggregator."""
        ins_reag_worklo_rec = InstructorsReportAggregatorWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_reag_stage=stage,
            eval_rating_reag=float(value),
        )
        self._ins_reag_worklo_registry[rec_id] = ins_reag_worklo_rec
        self._ins_reag_worklo_audit.append(f"INS:reag:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_reag_worklo_rec

    def quantiles_workload_quota_band(self, ins_reag_worklo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WorkloadQuota eval_rating."""
        if not ins_reag_worklo_values:
            return {"entity": "WorkloadQuota", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_reag_worklo_sorted = sorted(round(v * self.INS_WORKLOAD_QUOTA_FACTOR + 2.5, 4) for v in ins_reag_worklo_values)
        ins_reag_worklo_k = len(ins_reag_worklo_sorted) - 1
        ins_reag_worklo_p25 = ins_reag_worklo_sorted[int(0.25 * ins_reag_worklo_k)]
        ins_reag_worklo_p50 = ins_reag_worklo_sorted[int(0.50 * ins_reag_worklo_k)]
        ins_reag_worklo_p90 = ins_reag_worklo_sorted[int(0.90 * ins_reag_worklo_k)]
        return {
            "entity": "WorkloadQuota",
            "metric": "eval_rating",
            "p25": ins_reag_worklo_p25,
            "p50": ins_reag_worklo_p50,
            "p90": ins_reag_worklo_p90,
        }

    def filter_workload_quota_above_reag(self, min_eval_rating: float = 18.5) -> List[InstructorsReportAggregatorWorkloadQuotaRecord]:
        """Return WorkloadQuota records in report_aggregator where eval_rating_reag >= threshold."""
        return [r for r in self._ins_reag_worklo_registry.values() if r.eval_rating_reag >= min_eval_rating]

    def export_workload_quota_snapshot_reag(self) -> str:
        """Serialize WorkloadQuota report_aggregator registry state as JSON snapshot."""
        ins_reag_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_reag_stage,
                "eval_rating": r.eval_rating_reag,
                "score": r.compute_workload_quota_score_reag(),
            }
            for r in self._ins_reag_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "report_aggregator", "entity": "WorkloadQuota", "rows": ins_reag_worklo_rows}, indent=2)

@dataclass
class InstructorsReportAggregatorOfficeSlotRecord:
    """Analytical Report Aggregator record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_reag_stage: str = "ACTIVE"
    response_hrs_reag: float = 5.3
    ins_reag_office_tags: List[str] = field(default_factory=lambda: ["INS", "reag", "office_slot"])
    ins_reag_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_reag(self, weight: float = 1.32) -> float:
        """Evaluate reag weighted response_hrs score for OfficeSlot."""
        ins_reag_office_raw = (self.response_hrs_reag * weight) + 4.3
        ins_reag_office_clamped = max(1.0, min(61.0, ins_reag_office_raw))
        return round(ins_reag_office_clamped, 4)

    def validate_office_slot_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot report_aggregator invariants and response_hrs bounds [1.0, 61.0]."""
        ins_reag_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_reag_office_issues.append("INS-reag-03: missing office_slot_id")
        if self.response_hrs_reag < 1.0 or self.response_hrs_reag > 61.0:
            ins_reag_office_issues.append(f"INS-reag-03: response_hrs={self.response_hrs_reag} outside [1.0, 61.0]")
        if self.instructors_reag_stage not in INS_REPORT_AGGREGATOR_STATES:
            ins_reag_office_issues.append(f"INS-reag-03: invalid stage {self.instructors_reag_stage}")
        return len(ins_reag_office_issues) == 0, ins_reag_office_issues


class InstructorsReportAggregatorOfficeSlotProcessor:
    """Analytical Report Aggregator processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 61
    INS_OFFICE_SLOT_FACTOR = 1.32

    def __init__(self):
        self._ins_reag_office_registry: Dict[str, InstructorsReportAggregatorOfficeSlotRecord] = {}
        self._ins_reag_office_audit: List[str] = []

    def upsert_office_slot_reag(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsReportAggregatorOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in report_aggregator."""
        ins_reag_office_rec = InstructorsReportAggregatorOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_reag_stage=stage,
            response_hrs_reag=float(value),
        )
        self._ins_reag_office_registry[rec_id] = ins_reag_office_rec
        self._ins_reag_office_audit.append(f"INS:reag:OfficeSlot:{rec_id}={value:.2f}")
        return ins_reag_office_rec

    def audit_office_slot_drift(self, ins_reag_office_obs: List[float]) -> Dict[str, Any]:
        """Evaluate OfficeSlot threshold drift and integrity digest."""
        ins_reag_office_breaches = [x for x in ins_reag_office_obs if x < 1.0 or x > 61.0]
        ins_reag_office_digest_src = f"INS:reag:OfficeSlot:{len(ins_reag_office_obs)}:{len(ins_reag_office_breaches)}"
        ins_reag_office_digest = hashlib.sha256(ins_reag_office_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_reag_office_ratio = round(len(ins_reag_office_breaches) / float(len(ins_reag_office_obs)), 4) if ins_reag_office_obs else 0.0
        return {
            "entity": "OfficeSlot",
            "total": len(ins_reag_office_obs),
            "breaches": len(ins_reag_office_breaches),
            "breach_ratio": ins_reag_office_ratio,
            "digest": ins_reag_office_digest,
        }

    def filter_office_slot_above_reag(self, min_response_hrs: float = 8.0) -> List[InstructorsReportAggregatorOfficeSlotRecord]:
        """Return OfficeSlot records in report_aggregator where response_hrs_reag >= threshold."""
        return [r for r in self._ins_reag_office_registry.values() if r.response_hrs_reag >= min_response_hrs]

    def export_office_slot_snapshot_reag(self) -> str:
        """Serialize OfficeSlot report_aggregator registry state as JSON snapshot."""
        ins_reag_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_reag_stage,
                "response_hrs": r.response_hrs_reag,
                "score": r.compute_office_slot_score_reag(),
            }
            for r in self._ins_reag_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "report_aggregator", "entity": "OfficeSlot", "rows": ins_reag_office_rows}, indent=2)

@dataclass
class InstructorsReportAggregatorPeerEvalRecord:
    """Analytical Report Aggregator record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_reag_stage: str = "SABBATICAL"
    cohort_size_reag: float = 13.4
    ins_reag_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "reag", "peer_eval"])
    ins_reag_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_reag(self, weight: float = 1.49) -> float:
        """Evaluate reag weighted cohort_size score for PeerEval."""
        ins_reag_peer_e_raw = (self.cohort_size_reag * weight) + 1.4
        ins_reag_peer_e_clamped = max(12.0, min(90.0, ins_reag_peer_e_raw))
        return round(ins_reag_peer_e_clamped, 4)

    def validate_peer_eval_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval report_aggregator invariants and cohort_size bounds [12.0, 90.0]."""
        ins_reag_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_reag_peer_e_issues.append("INS-reag-04: missing peer_eval_id")
        if self.cohort_size_reag < 12.0 or self.cohort_size_reag > 90.0:
            ins_reag_peer_e_issues.append(f"INS-reag-04: cohort_size={self.cohort_size_reag} outside [12.0, 90.0]")
        if self.instructors_reag_stage not in INS_REPORT_AGGREGATOR_STATES:
            ins_reag_peer_e_issues.append(f"INS-reag-04: invalid stage {self.instructors_reag_stage}")
        return len(ins_reag_peer_e_issues) == 0, ins_reag_peer_e_issues


class InstructorsReportAggregatorPeerEvalProcessor:
    """Analytical Report Aggregator processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 90
    INS_PEER_EVAL_FACTOR = 1.49

    def __init__(self):
        self._ins_reag_peer_e_registry: Dict[str, InstructorsReportAggregatorPeerEvalRecord] = {}
        self._ins_reag_peer_e_audit: List[str] = []

    def upsert_peer_eval_reag(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsReportAggregatorPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in report_aggregator."""
        ins_reag_peer_e_rec = InstructorsReportAggregatorPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_reag_stage=stage,
            cohort_size_reag=float(value),
        )
        self._ins_reag_peer_e_registry[rec_id] = ins_reag_peer_e_rec
        self._ins_reag_peer_e_audit.append(f"INS:reag:PeerEval:{rec_id}={value:.2f}")
        return ins_reag_peer_e_rec

    def entropy_peer_eval_buckets(self, ins_reag_peer_e_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PeerEval."""
        if not ins_reag_peer_e_points:
            return {"entity": "PeerEval", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        ins_reag_peer_e_lo, ins_reag_peer_e_hi = min(ins_reag_peer_e_points), max(ins_reag_peer_e_points)
        ins_reag_peer_e_span = (ins_reag_peer_e_hi - ins_reag_peer_e_lo) or 1.0
        ins_reag_peer_e_hist = [0] * bins
        for ins_reag_peer_e_p in ins_reag_peer_e_points:
            ins_reag_peer_e_bi = min(bins - 1, int(((ins_reag_peer_e_p - ins_reag_peer_e_lo) / ins_reag_peer_e_span) * bins))
            ins_reag_peer_e_hist[ins_reag_peer_e_bi] += 1
        ins_reag_peer_e_tot = float(len(ins_reag_peer_e_points))
        ins_reag_peer_e_ent = -sum((c / ins_reag_peer_e_tot) * math.log2(c / ins_reag_peer_e_tot) for c in ins_reag_peer_e_hist if c > 0)
        return {
            "entity": "PeerEval",
            "bins": ins_reag_peer_e_hist,
            "entropy": round(ins_reag_peer_e_ent, 4),
        }

    def filter_peer_eval_above_reag(self, min_cohort_size: float = 22.5) -> List[InstructorsReportAggregatorPeerEvalRecord]:
        """Return PeerEval records in report_aggregator where cohort_size_reag >= threshold."""
        return [r for r in self._ins_reag_peer_e_registry.values() if r.cohort_size_reag >= min_cohort_size]

    def export_peer_eval_snapshot_reag(self) -> str:
        """Serialize PeerEval report_aggregator registry state as JSON snapshot."""
        ins_reag_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_reag_stage,
                "cohort_size": r.cohort_size_reag,
                "score": r.compute_peer_eval_score_reag(),
            }
            for r in self._ins_reag_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "report_aggregator", "entity": "PeerEval", "rows": ins_reag_peer_e_rows}, indent=2)

@dataclass
class InstructorsReportAggregatorCourseLeadRecord:
    """Analytical Report Aggregator record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_reag_stage: str = "ONBOARDED"
    teaching_load_reag: float = 26.2
    ins_reag_course_tags: List[str] = field(default_factory=lambda: ["INS", "reag", "course_lead"])
    ins_reag_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_reag(self, weight: float = 1.66) -> float:
        """Evaluate reag weighted teaching_load score for CourseLead."""
        ins_reag_course_raw = (self.teaching_load_reag * weight) + 3.2
        ins_reag_course_clamped = max(23.0, min(119.0, ins_reag_course_raw))
        return round(ins_reag_course_clamped, 4)

    def validate_course_lead_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead report_aggregator invariants and teaching_load bounds [23.0, 119.0]."""
        ins_reag_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_reag_course_issues.append("INS-reag-05: missing course_lead_id")
        if self.teaching_load_reag < 23.0 or self.teaching_load_reag > 119.0:
            ins_reag_course_issues.append(f"INS-reag-05: teaching_load={self.teaching_load_reag} outside [23.0, 119.0]")
        if self.instructors_reag_stage not in INS_REPORT_AGGREGATOR_STATES:
            ins_reag_course_issues.append(f"INS-reag-05: invalid stage {self.instructors_reag_stage}")
        return len(ins_reag_course_issues) == 0, ins_reag_course_issues


class InstructorsReportAggregatorCourseLeadProcessor:
    """Analytical Report Aggregator processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 119
    INS_COURSE_LEAD_FACTOR = 1.66

    def __init__(self):
        self._ins_reag_course_registry: Dict[str, InstructorsReportAggregatorCourseLeadRecord] = {}
        self._ins_reag_course_audit: List[str] = []

    def upsert_course_lead_reag(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsReportAggregatorCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in report_aggregator."""
        ins_reag_course_rec = InstructorsReportAggregatorCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_reag_stage=stage,
            teaching_load_reag=float(value),
        )
        self._ins_reag_course_registry[rec_id] = ins_reag_course_rec
        self._ins_reag_course_audit.append(f"INS:reag:CourseLead:{rec_id}={value:.2f}")
        return ins_reag_course_rec

    def evaluate_course_lead_cohort(self, ins_reag_course_samples: List[float]) -> Dict[str, Any]:
        """Compute CourseLead cohort dispersion and z-score outlier count."""
        if not ins_reag_course_samples:
            return {"entity": "CourseLead", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        ins_reag_course_scaled = [round((v * self.INS_COURSE_LEAD_FACTOR) + 3.2, 4) for v in ins_reag_course_samples]
        ins_reag_course_n = len(ins_reag_course_scaled)
        ins_reag_course_mean = sum(ins_reag_course_scaled) / float(ins_reag_course_n)
        ins_reag_course_var = sum((x - ins_reag_course_mean) ** 2 for x in ins_reag_course_scaled) / float(ins_reag_course_n)
        ins_reag_course_std = math.sqrt(ins_reag_course_var) or 1e-6
        ins_reag_course_outliers = sum(1 for x in ins_reag_course_scaled if abs(x - ins_reag_course_mean) > 2.0 * ins_reag_course_std)
        return {
            "entity": "CourseLead",
            "metric": "teaching_load",
            "count": ins_reag_course_n,
            "mean": round(ins_reag_course_mean, 4),
            "std_dev": round(ins_reag_course_std, 4),
            "outliers": ins_reag_course_outliers,
        }

    def filter_course_lead_above_reag(self, min_teaching_load: float = 37.0) -> List[InstructorsReportAggregatorCourseLeadRecord]:
        """Return CourseLead records in report_aggregator where teaching_load_reag >= threshold."""
        return [r for r in self._ins_reag_course_registry.values() if r.teaching_load_reag >= min_teaching_load]

    def export_course_lead_snapshot_reag(self) -> str:
        """Serialize CourseLead report_aggregator registry state as JSON snapshot."""
        ins_reag_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_reag_stage,
                "teaching_load": r.teaching_load_reag,
                "score": r.compute_course_lead_score_reag(),
            }
            for r in self._ins_reag_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "report_aggregator", "entity": "CourseLead", "rows": ins_reag_course_rows}, indent=2)

@dataclass
class InstructorsReportAggregatorCredentialRecordRecord:
    """Analytical Report Aggregator record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_reag_stage: str = "ASSIGNED"
    eval_rating_reag: float = 9.3
    ins_reag_creden_tags: List[str] = field(default_factory=lambda: ["INS", "reag", "credential_record"])
    ins_reag_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_reag(self, weight: float = 1.83) -> float:
        """Evaluate reag weighted eval_rating score for CredentialRecord."""
        ins_reag_creden_raw = (self.eval_rating_reag * weight) + 0.3
        ins_reag_creden_clamped = max(9.0, min(148.0, ins_reag_creden_raw))
        return round(ins_reag_creden_clamped, 4)

    def validate_credential_record_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord report_aggregator invariants and eval_rating bounds [9.0, 148.0]."""
        ins_reag_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_reag_creden_issues.append("INS-reag-06: missing credential_record_id")
        if self.eval_rating_reag < 9.0 or self.eval_rating_reag > 148.0:
            ins_reag_creden_issues.append(f"INS-reag-06: eval_rating={self.eval_rating_reag} outside [9.0, 148.0]")
        if self.instructors_reag_stage not in INS_REPORT_AGGREGATOR_STATES:
            ins_reag_creden_issues.append(f"INS-reag-06: invalid stage {self.instructors_reag_stage}")
        return len(ins_reag_creden_issues) == 0, ins_reag_creden_issues


class InstructorsReportAggregatorCredentialRecordProcessor:
    """Analytical Report Aggregator processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 148
    INS_CREDENTIAL_RECORD_FACTOR = 1.83

    def __init__(self):
        self._ins_reag_creden_registry: Dict[str, InstructorsReportAggregatorCredentialRecordRecord] = {}
        self._ins_reag_creden_audit: List[str] = []

    def upsert_credential_record_reag(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsReportAggregatorCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in report_aggregator."""
        ins_reag_creden_rec = InstructorsReportAggregatorCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_reag_stage=stage,
            eval_rating_reag=float(value),
        )
        self._ins_reag_creden_registry[rec_id] = ins_reag_creden_rec
        self._ins_reag_creden_audit.append(f"INS:reag:CredentialRecord:{rec_id}={value:.2f}")
        return ins_reag_creden_rec

    def smooth_credential_record_series(self, ins_reag_creden_series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over CredentialRecord eval_rating time series."""
        if not ins_reag_creden_series:
            return {"entity": "CredentialRecord", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        ins_reag_creden_ema = ins_reag_creden_series[0] * self.INS_CREDENTIAL_RECORD_FACTOR
        ins_reag_creden_prev = ins_reag_creden_ema
        for ins_reag_creden_pt in ins_reag_creden_series[1:]:
            ins_reag_creden_prev = ins_reag_creden_ema
            ins_reag_creden_adj = (ins_reag_creden_pt * self.INS_CREDENTIAL_RECORD_FACTOR) + 0.3
            ins_reag_creden_ema = (alpha * ins_reag_creden_adj) + ((1.0 - alpha) * ins_reag_creden_ema)
        return {
            "entity": "CredentialRecord",
            "metric": "eval_rating",
            "ema": round(ins_reag_creden_ema, 4),
            "slope": round(ins_reag_creden_ema - ins_reag_creden_prev, 4),
        }

    def filter_credential_record_above_reag(self, min_eval_rating: float = 26.5) -> List[InstructorsReportAggregatorCredentialRecordRecord]:
        """Return CredentialRecord records in report_aggregator where eval_rating_reag >= threshold."""
        return [r for r in self._ins_reag_creden_registry.values() if r.eval_rating_reag >= min_eval_rating]

    def export_credential_record_snapshot_reag(self) -> str:
        """Serialize CredentialRecord report_aggregator registry state as JSON snapshot."""
        ins_reag_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_reag_stage,
                "eval_rating": r.eval_rating_reag,
                "score": r.compute_credential_record_score_reag(),
            }
            for r in self._ins_reag_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "report_aggregator", "entity": "CredentialRecord", "rows": ins_reag_creden_rows}, indent=2)
