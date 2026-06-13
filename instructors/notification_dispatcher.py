"""Enterprise LMS Instructors: Alert & Notification Dispatcher.

Domain Code: INS | Module: instructors.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
INS_NOTIFICATION_DISPATCHER_SEED = 330
INS_NOTIFICATION_DISPATCHER_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_NOTIFICATION_DISPATCHER_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsNotificationDispatcherDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.55
    eval_rating: float = 1.0
    response_hrs: float = 70.0
    cohort_size: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_notification_dispatcher_330"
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

class InstructorsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Instructors (INS)."""

    def __init__(self, capacity: int = 430):
        self.capacity = capacity
        self._instructors_notification_dispatcher_items: Dict[str, InstructorsNotificationDispatcherDescriptor] = {}
        self._instructors_notification_dispatcher_events: List[str] = []

    def register_faculty_profile_ins(self, item: InstructorsNotificationDispatcherDescriptor) -> InstructorsNotificationDispatcherDescriptor:
        """Register FacultyProfile descriptor inside Instructors notification_dispatcher."""
        uid = item.instructors_uid
        self._instructors_notification_dispatcher_items[uid] = item
        self._instructors_notification_dispatcher_events.append(f"INS:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_workload_quota_ins(self) -> Dict[str, Any]:
        """Summarize teaching_load and eval_rating across registered WorkloadQuota records."""
        items = list(self._instructors_notification_dispatcher_items.values())
        if not items:
            return {"domain": "instructors", "archetype": "notification_dispatcher", "count": 0, "teaching_load_avg": 0.0}
        avg_m0 = sum(getattr(it, "teaching_load", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "eval_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "instructors",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "teaching_load_avg": round(avg_m0, 4),
            "eval_rating_avg": round(avg_m1, 4),
        }

@dataclass
class InstructorsNotificationDispatcherFacultyProfileRecord:
    """Alert & Notification Dispatcher record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_nodi_stage: str = "ONBOARDED"
    teaching_load_nodi: float = 6.3
    ins_nodi_facult_tags: List[str] = field(default_factory=lambda: ["INS", "nodi", "faculty_profile"])
    ins_nodi_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_nodi(self, weight: float = 1.75) -> float:
        """Evaluate nodi weighted teaching_load score for FacultyProfile."""
        ins_nodi_facult_raw = (self.teaching_load_nodi * weight) + 0.3
        ins_nodi_facult_clamped = max(6.0, min(80.0, ins_nodi_facult_raw))
        return round(ins_nodi_facult_clamped, 4)

    def validate_faculty_profile_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile notification_dispatcher invariants and teaching_load bounds [6.0, 80.0]."""
        ins_nodi_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_nodi_facult_issues.append("INS-nodi-01: missing faculty_profile_id")
        if self.teaching_load_nodi < 6.0 or self.teaching_load_nodi > 80.0:
            ins_nodi_facult_issues.append(f"INS-nodi-01: teaching_load={self.teaching_load_nodi} outside [6.0, 80.0]")
        if self.instructors_nodi_stage not in INS_NOTIFICATION_DISPATCHER_STATES:
            ins_nodi_facult_issues.append(f"INS-nodi-01: invalid stage {self.instructors_nodi_stage}")
        return len(ins_nodi_facult_issues) == 0, ins_nodi_facult_issues


class InstructorsNotificationDispatcherFacultyProfileProcessor:
    """Alert & Notification Dispatcher processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 80
    INS_FACULTY_PROFILE_FACTOR = 1.75

    def __init__(self):
        self._ins_nodi_facult_registry: Dict[str, InstructorsNotificationDispatcherFacultyProfileRecord] = {}
        self._ins_nodi_facult_audit: List[str] = []

    def upsert_faculty_profile_nodi(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsNotificationDispatcherFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in notification_dispatcher."""
        ins_nodi_facult_rec = InstructorsNotificationDispatcherFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_nodi_stage=stage,
            teaching_load_nodi=float(value),
        )
        self._ins_nodi_facult_registry[rec_id] = ins_nodi_facult_rec
        self._ins_nodi_facult_audit.append(f"INS:nodi:FacultyProfile:{rec_id}={value:.2f}")
        return ins_nodi_facult_rec

    def quantiles_faculty_profile_band(self, ins_nodi_facult_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FacultyProfile teaching_load."""
        if not ins_nodi_facult_values:
            return {"entity": "FacultyProfile", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_nodi_facult_sorted = sorted(round(v * self.INS_FACULTY_PROFILE_FACTOR + 0.3, 4) for v in ins_nodi_facult_values)
        ins_nodi_facult_k = len(ins_nodi_facult_sorted) - 1
        ins_nodi_facult_p25 = ins_nodi_facult_sorted[int(0.25 * ins_nodi_facult_k)]
        ins_nodi_facult_p50 = ins_nodi_facult_sorted[int(0.50 * ins_nodi_facult_k)]
        ins_nodi_facult_p90 = ins_nodi_facult_sorted[int(0.90 * ins_nodi_facult_k)]
        return {
            "entity": "FacultyProfile",
            "metric": "teaching_load",
            "p25": ins_nodi_facult_p25,
            "p50": ins_nodi_facult_p50,
            "p90": ins_nodi_facult_p90,
        }

    def filter_faculty_profile_above_nodi(self, min_teaching_load: float = 6.0) -> List[InstructorsNotificationDispatcherFacultyProfileRecord]:
        """Return FacultyProfile records in notification_dispatcher where teaching_load_nodi >= threshold."""
        return [r for r in self._ins_nodi_facult_registry.values() if r.teaching_load_nodi >= min_teaching_load]

    def export_faculty_profile_snapshot_nodi(self) -> str:
        """Serialize FacultyProfile notification_dispatcher registry state as JSON snapshot."""
        ins_nodi_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_nodi_stage,
                "teaching_load": r.teaching_load_nodi,
                "score": r.compute_faculty_profile_score_nodi(),
            }
            for r in self._ins_nodi_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "notification_dispatcher", "entity": "FacultyProfile", "rows": ins_nodi_facult_rows}, indent=2)

@dataclass
class InstructorsNotificationDispatcherWorkloadQuotaRecord:
    """Alert & Notification Dispatcher record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_nodi_stage: str = "ASSIGNED"
    eval_rating_nodi: float = 17.4
    ins_nodi_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "nodi", "workload_quota"])
    ins_nodi_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_nodi(self, weight: float = 1.07) -> float:
        """Evaluate nodi weighted eval_rating score for WorkloadQuota."""
        ins_nodi_worklo_raw = (self.eval_rating_nodi * weight) + 0.4
        ins_nodi_worklo_clamped = max(17.0, min(109.0, ins_nodi_worklo_raw))
        return round(ins_nodi_worklo_clamped, 4)

    def validate_workload_quota_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota notification_dispatcher invariants and eval_rating bounds [17.0, 109.0]."""
        ins_nodi_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_nodi_worklo_issues.append("INS-nodi-02: missing workload_quota_id")
        if self.eval_rating_nodi < 17.0 or self.eval_rating_nodi > 109.0:
            ins_nodi_worklo_issues.append(f"INS-nodi-02: eval_rating={self.eval_rating_nodi} outside [17.0, 109.0]")
        if self.instructors_nodi_stage not in INS_NOTIFICATION_DISPATCHER_STATES:
            ins_nodi_worklo_issues.append(f"INS-nodi-02: invalid stage {self.instructors_nodi_stage}")
        return len(ins_nodi_worklo_issues) == 0, ins_nodi_worklo_issues


class InstructorsNotificationDispatcherWorkloadQuotaProcessor:
    """Alert & Notification Dispatcher processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 109
    INS_WORKLOAD_QUOTA_FACTOR = 1.07

    def __init__(self):
        self._ins_nodi_worklo_registry: Dict[str, InstructorsNotificationDispatcherWorkloadQuotaRecord] = {}
        self._ins_nodi_worklo_audit: List[str] = []

    def upsert_workload_quota_nodi(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsNotificationDispatcherWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in notification_dispatcher."""
        ins_nodi_worklo_rec = InstructorsNotificationDispatcherWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_nodi_stage=stage,
            eval_rating_nodi=float(value),
        )
        self._ins_nodi_worklo_registry[rec_id] = ins_nodi_worklo_rec
        self._ins_nodi_worklo_audit.append(f"INS:nodi:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_nodi_worklo_rec

    def audit_workload_quota_drift(self, ins_nodi_worklo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WorkloadQuota threshold drift and integrity digest."""
        ins_nodi_worklo_breaches = [x for x in ins_nodi_worklo_obs if x < 17.0 or x > 109.0]
        ins_nodi_worklo_digest_src = f"INS:nodi:WorkloadQuota:{len(ins_nodi_worklo_obs)}:{len(ins_nodi_worklo_breaches)}"
        ins_nodi_worklo_digest = hashlib.sha256(ins_nodi_worklo_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_nodi_worklo_ratio = round(len(ins_nodi_worklo_breaches) / float(len(ins_nodi_worklo_obs)), 4) if ins_nodi_worklo_obs else 0.0
        return {
            "entity": "WorkloadQuota",
            "total": len(ins_nodi_worklo_obs),
            "breaches": len(ins_nodi_worklo_breaches),
            "breach_ratio": ins_nodi_worklo_ratio,
            "digest": ins_nodi_worklo_digest,
        }

    def filter_workload_quota_above_nodi(self, min_eval_rating: float = 20.5) -> List[InstructorsNotificationDispatcherWorkloadQuotaRecord]:
        """Return WorkloadQuota records in notification_dispatcher where eval_rating_nodi >= threshold."""
        return [r for r in self._ins_nodi_worklo_registry.values() if r.eval_rating_nodi >= min_eval_rating]

    def export_workload_quota_snapshot_nodi(self) -> str:
        """Serialize WorkloadQuota notification_dispatcher registry state as JSON snapshot."""
        ins_nodi_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_nodi_stage,
                "eval_rating": r.eval_rating_nodi,
                "score": r.compute_workload_quota_score_nodi(),
            }
            for r in self._ins_nodi_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "notification_dispatcher", "entity": "WorkloadQuota", "rows": ins_nodi_worklo_rows}, indent=2)

@dataclass
class InstructorsNotificationDispatcherOfficeSlotRecord:
    """Alert & Notification Dispatcher record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_nodi_stage: str = "ACTIVE"
    response_hrs_nodi: float = 3.5
    ins_nodi_office_tags: List[str] = field(default_factory=lambda: ["INS", "nodi", "office_slot"])
    ins_nodi_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_nodi(self, weight: float = 1.24) -> float:
        """Evaluate nodi weighted response_hrs score for OfficeSlot."""
        ins_nodi_office_raw = (self.response_hrs_nodi * weight) + 0.5
        ins_nodi_office_clamped = max(3.0, min(138.0, ins_nodi_office_raw))
        return round(ins_nodi_office_clamped, 4)

    def validate_office_slot_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot notification_dispatcher invariants and response_hrs bounds [3.0, 138.0]."""
        ins_nodi_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_nodi_office_issues.append("INS-nodi-03: missing office_slot_id")
        if self.response_hrs_nodi < 3.0 or self.response_hrs_nodi > 138.0:
            ins_nodi_office_issues.append(f"INS-nodi-03: response_hrs={self.response_hrs_nodi} outside [3.0, 138.0]")
        if self.instructors_nodi_stage not in INS_NOTIFICATION_DISPATCHER_STATES:
            ins_nodi_office_issues.append(f"INS-nodi-03: invalid stage {self.instructors_nodi_stage}")
        return len(ins_nodi_office_issues) == 0, ins_nodi_office_issues


class InstructorsNotificationDispatcherOfficeSlotProcessor:
    """Alert & Notification Dispatcher processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 138
    INS_OFFICE_SLOT_FACTOR = 1.24

    def __init__(self):
        self._ins_nodi_office_registry: Dict[str, InstructorsNotificationDispatcherOfficeSlotRecord] = {}
        self._ins_nodi_office_audit: List[str] = []

    def upsert_office_slot_nodi(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsNotificationDispatcherOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in notification_dispatcher."""
        ins_nodi_office_rec = InstructorsNotificationDispatcherOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_nodi_stage=stage,
            response_hrs_nodi=float(value),
        )
        self._ins_nodi_office_registry[rec_id] = ins_nodi_office_rec
        self._ins_nodi_office_audit.append(f"INS:nodi:OfficeSlot:{rec_id}={value:.2f}")
        return ins_nodi_office_rec

    def entropy_office_slot_buckets(self, ins_nodi_office_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for OfficeSlot."""
        if not ins_nodi_office_points:
            return {"entity": "OfficeSlot", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        ins_nodi_office_lo, ins_nodi_office_hi = min(ins_nodi_office_points), max(ins_nodi_office_points)
        ins_nodi_office_span = (ins_nodi_office_hi - ins_nodi_office_lo) or 1.0
        ins_nodi_office_hist = [0] * bins
        for ins_nodi_office_p in ins_nodi_office_points:
            ins_nodi_office_bi = min(bins - 1, int(((ins_nodi_office_p - ins_nodi_office_lo) / ins_nodi_office_span) * bins))
            ins_nodi_office_hist[ins_nodi_office_bi] += 1
        ins_nodi_office_tot = float(len(ins_nodi_office_points))
        ins_nodi_office_ent = -sum((c / ins_nodi_office_tot) * math.log2(c / ins_nodi_office_tot) for c in ins_nodi_office_hist if c > 0)
        return {
            "entity": "OfficeSlot",
            "bins": ins_nodi_office_hist,
            "entropy": round(ins_nodi_office_ent, 4),
        }

    def filter_office_slot_above_nodi(self, min_response_hrs: float = 10.0) -> List[InstructorsNotificationDispatcherOfficeSlotRecord]:
        """Return OfficeSlot records in notification_dispatcher where response_hrs_nodi >= threshold."""
        return [r for r in self._ins_nodi_office_registry.values() if r.response_hrs_nodi >= min_response_hrs]

    def export_office_slot_snapshot_nodi(self) -> str:
        """Serialize OfficeSlot notification_dispatcher registry state as JSON snapshot."""
        ins_nodi_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_nodi_stage,
                "response_hrs": r.response_hrs_nodi,
                "score": r.compute_office_slot_score_nodi(),
            }
            for r in self._ins_nodi_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "notification_dispatcher", "entity": "OfficeSlot", "rows": ins_nodi_office_rows}, indent=2)

@dataclass
class InstructorsNotificationDispatcherPeerEvalRecord:
    """Alert & Notification Dispatcher record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_nodi_stage: str = "SABBATICAL"
    cohort_size_nodi: float = 14.6
    ins_nodi_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "nodi", "peer_eval"])
    ins_nodi_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_nodi(self, weight: float = 1.41) -> float:
        """Evaluate nodi weighted cohort_size score for PeerEval."""
        ins_nodi_peer_e_raw = (self.cohort_size_nodi * weight) + 0.6
        ins_nodi_peer_e_clamped = max(14.0, min(167.0, ins_nodi_peer_e_raw))
        return round(ins_nodi_peer_e_clamped, 4)

    def validate_peer_eval_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval notification_dispatcher invariants and cohort_size bounds [14.0, 167.0]."""
        ins_nodi_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_nodi_peer_e_issues.append("INS-nodi-04: missing peer_eval_id")
        if self.cohort_size_nodi < 14.0 or self.cohort_size_nodi > 167.0:
            ins_nodi_peer_e_issues.append(f"INS-nodi-04: cohort_size={self.cohort_size_nodi} outside [14.0, 167.0]")
        if self.instructors_nodi_stage not in INS_NOTIFICATION_DISPATCHER_STATES:
            ins_nodi_peer_e_issues.append(f"INS-nodi-04: invalid stage {self.instructors_nodi_stage}")
        return len(ins_nodi_peer_e_issues) == 0, ins_nodi_peer_e_issues


class InstructorsNotificationDispatcherPeerEvalProcessor:
    """Alert & Notification Dispatcher processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 167
    INS_PEER_EVAL_FACTOR = 1.41

    def __init__(self):
        self._ins_nodi_peer_e_registry: Dict[str, InstructorsNotificationDispatcherPeerEvalRecord] = {}
        self._ins_nodi_peer_e_audit: List[str] = []

    def upsert_peer_eval_nodi(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsNotificationDispatcherPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in notification_dispatcher."""
        ins_nodi_peer_e_rec = InstructorsNotificationDispatcherPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_nodi_stage=stage,
            cohort_size_nodi=float(value),
        )
        self._ins_nodi_peer_e_registry[rec_id] = ins_nodi_peer_e_rec
        self._ins_nodi_peer_e_audit.append(f"INS:nodi:PeerEval:{rec_id}={value:.2f}")
        return ins_nodi_peer_e_rec

    def evaluate_peer_eval_cohort(self, ins_nodi_peer_e_samples: List[float]) -> Dict[str, Any]:
        """Compute PeerEval cohort dispersion and z-score outlier count."""
        if not ins_nodi_peer_e_samples:
            return {"entity": "PeerEval", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        ins_nodi_peer_e_scaled = [round((v * self.INS_PEER_EVAL_FACTOR) + 0.6, 4) for v in ins_nodi_peer_e_samples]
        ins_nodi_peer_e_n = len(ins_nodi_peer_e_scaled)
        ins_nodi_peer_e_mean = sum(ins_nodi_peer_e_scaled) / float(ins_nodi_peer_e_n)
        ins_nodi_peer_e_var = sum((x - ins_nodi_peer_e_mean) ** 2 for x in ins_nodi_peer_e_scaled) / float(ins_nodi_peer_e_n)
        ins_nodi_peer_e_std = math.sqrt(ins_nodi_peer_e_var) or 1e-6
        ins_nodi_peer_e_outliers = sum(1 for x in ins_nodi_peer_e_scaled if abs(x - ins_nodi_peer_e_mean) > 2.0 * ins_nodi_peer_e_std)
        return {
            "entity": "PeerEval",
            "metric": "cohort_size",
            "count": ins_nodi_peer_e_n,
            "mean": round(ins_nodi_peer_e_mean, 4),
            "std_dev": round(ins_nodi_peer_e_std, 4),
            "outliers": ins_nodi_peer_e_outliers,
        }

    def filter_peer_eval_above_nodi(self, min_cohort_size: float = 24.5) -> List[InstructorsNotificationDispatcherPeerEvalRecord]:
        """Return PeerEval records in notification_dispatcher where cohort_size_nodi >= threshold."""
        return [r for r in self._ins_nodi_peer_e_registry.values() if r.cohort_size_nodi >= min_cohort_size]

    def export_peer_eval_snapshot_nodi(self) -> str:
        """Serialize PeerEval notification_dispatcher registry state as JSON snapshot."""
        ins_nodi_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_nodi_stage,
                "cohort_size": r.cohort_size_nodi,
                "score": r.compute_peer_eval_score_nodi(),
            }
            for r in self._ins_nodi_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "notification_dispatcher", "entity": "PeerEval", "rows": ins_nodi_peer_e_rows}, indent=2)

@dataclass
class InstructorsNotificationDispatcherCourseLeadRecord:
    """Alert & Notification Dispatcher record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_nodi_stage: str = "ONBOARDED"
    teaching_load_nodi: float = 25.7
    ins_nodi_course_tags: List[str] = field(default_factory=lambda: ["INS", "nodi", "course_lead"])
    ins_nodi_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_nodi(self, weight: float = 1.58) -> float:
        """Evaluate nodi weighted teaching_load score for CourseLead."""
        ins_nodi_course_raw = (self.teaching_load_nodi * weight) + 0.7
        ins_nodi_course_clamped = max(25.0, min(196.0, ins_nodi_course_raw))
        return round(ins_nodi_course_clamped, 4)

    def validate_course_lead_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead notification_dispatcher invariants and teaching_load bounds [25.0, 196.0]."""
        ins_nodi_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_nodi_course_issues.append("INS-nodi-05: missing course_lead_id")
        if self.teaching_load_nodi < 25.0 or self.teaching_load_nodi > 196.0:
            ins_nodi_course_issues.append(f"INS-nodi-05: teaching_load={self.teaching_load_nodi} outside [25.0, 196.0]")
        if self.instructors_nodi_stage not in INS_NOTIFICATION_DISPATCHER_STATES:
            ins_nodi_course_issues.append(f"INS-nodi-05: invalid stage {self.instructors_nodi_stage}")
        return len(ins_nodi_course_issues) == 0, ins_nodi_course_issues


class InstructorsNotificationDispatcherCourseLeadProcessor:
    """Alert & Notification Dispatcher processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 196
    INS_COURSE_LEAD_FACTOR = 1.58

    def __init__(self):
        self._ins_nodi_course_registry: Dict[str, InstructorsNotificationDispatcherCourseLeadRecord] = {}
        self._ins_nodi_course_audit: List[str] = []

    def upsert_course_lead_nodi(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsNotificationDispatcherCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in notification_dispatcher."""
        ins_nodi_course_rec = InstructorsNotificationDispatcherCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_nodi_stage=stage,
            teaching_load_nodi=float(value),
        )
        self._ins_nodi_course_registry[rec_id] = ins_nodi_course_rec
        self._ins_nodi_course_audit.append(f"INS:nodi:CourseLead:{rec_id}={value:.2f}")
        return ins_nodi_course_rec

    def smooth_course_lead_series(self, ins_nodi_course_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over CourseLead teaching_load time series."""
        if not ins_nodi_course_series:
            return {"entity": "CourseLead", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        ins_nodi_course_ema = ins_nodi_course_series[0] * self.INS_COURSE_LEAD_FACTOR
        ins_nodi_course_prev = ins_nodi_course_ema
        for ins_nodi_course_pt in ins_nodi_course_series[1:]:
            ins_nodi_course_prev = ins_nodi_course_ema
            ins_nodi_course_adj = (ins_nodi_course_pt * self.INS_COURSE_LEAD_FACTOR) + 0.7
            ins_nodi_course_ema = (alpha * ins_nodi_course_adj) + ((1.0 - alpha) * ins_nodi_course_ema)
        return {
            "entity": "CourseLead",
            "metric": "teaching_load",
            "ema": round(ins_nodi_course_ema, 4),
            "slope": round(ins_nodi_course_ema - ins_nodi_course_prev, 4),
        }

    def filter_course_lead_above_nodi(self, min_teaching_load: float = 39.0) -> List[InstructorsNotificationDispatcherCourseLeadRecord]:
        """Return CourseLead records in notification_dispatcher where teaching_load_nodi >= threshold."""
        return [r for r in self._ins_nodi_course_registry.values() if r.teaching_load_nodi >= min_teaching_load]

    def export_course_lead_snapshot_nodi(self) -> str:
        """Serialize CourseLead notification_dispatcher registry state as JSON snapshot."""
        ins_nodi_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_nodi_stage,
                "teaching_load": r.teaching_load_nodi,
                "score": r.compute_course_lead_score_nodi(),
            }
            for r in self._ins_nodi_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "notification_dispatcher", "entity": "CourseLead", "rows": ins_nodi_course_rows}, indent=2)

@dataclass
class InstructorsNotificationDispatcherCredentialRecordRecord:
    """Alert & Notification Dispatcher record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_nodi_stage: str = "ASSIGNED"
    eval_rating_nodi: float = 11.8
    ins_nodi_creden_tags: List[str] = field(default_factory=lambda: ["INS", "nodi", "credential_record"])
    ins_nodi_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_nodi(self, weight: float = 1.75) -> float:
        """Evaluate nodi weighted eval_rating score for CredentialRecord."""
        ins_nodi_creden_raw = (self.eval_rating_nodi * weight) + 0.8
        ins_nodi_creden_clamped = max(11.0, min(75.0, ins_nodi_creden_raw))
        return round(ins_nodi_creden_clamped, 4)

    def validate_credential_record_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord notification_dispatcher invariants and eval_rating bounds [11.0, 75.0]."""
        ins_nodi_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_nodi_creden_issues.append("INS-nodi-06: missing credential_record_id")
        if self.eval_rating_nodi < 11.0 or self.eval_rating_nodi > 75.0:
            ins_nodi_creden_issues.append(f"INS-nodi-06: eval_rating={self.eval_rating_nodi} outside [11.0, 75.0]")
        if self.instructors_nodi_stage not in INS_NOTIFICATION_DISPATCHER_STATES:
            ins_nodi_creden_issues.append(f"INS-nodi-06: invalid stage {self.instructors_nodi_stage}")
        return len(ins_nodi_creden_issues) == 0, ins_nodi_creden_issues


class InstructorsNotificationDispatcherCredentialRecordProcessor:
    """Alert & Notification Dispatcher processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 75
    INS_CREDENTIAL_RECORD_FACTOR = 1.75

    def __init__(self):
        self._ins_nodi_creden_registry: Dict[str, InstructorsNotificationDispatcherCredentialRecordRecord] = {}
        self._ins_nodi_creden_audit: List[str] = []

    def upsert_credential_record_nodi(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsNotificationDispatcherCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in notification_dispatcher."""
        ins_nodi_creden_rec = InstructorsNotificationDispatcherCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_nodi_stage=stage,
            eval_rating_nodi=float(value),
        )
        self._ins_nodi_creden_registry[rec_id] = ins_nodi_creden_rec
        self._ins_nodi_creden_audit.append(f"INS:nodi:CredentialRecord:{rec_id}={value:.2f}")
        return ins_nodi_creden_rec

    def quantiles_credential_record_band(self, ins_nodi_creden_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CredentialRecord eval_rating."""
        if not ins_nodi_creden_values:
            return {"entity": "CredentialRecord", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_nodi_creden_sorted = sorted(round(v * self.INS_CREDENTIAL_RECORD_FACTOR + 0.8, 4) for v in ins_nodi_creden_values)
        ins_nodi_creden_k = len(ins_nodi_creden_sorted) - 1
        ins_nodi_creden_p25 = ins_nodi_creden_sorted[int(0.25 * ins_nodi_creden_k)]
        ins_nodi_creden_p50 = ins_nodi_creden_sorted[int(0.50 * ins_nodi_creden_k)]
        ins_nodi_creden_p90 = ins_nodi_creden_sorted[int(0.90 * ins_nodi_creden_k)]
        return {
            "entity": "CredentialRecord",
            "metric": "eval_rating",
            "p25": ins_nodi_creden_p25,
            "p50": ins_nodi_creden_p50,
            "p90": ins_nodi_creden_p90,
        }

    def filter_credential_record_above_nodi(self, min_eval_rating: float = 28.5) -> List[InstructorsNotificationDispatcherCredentialRecordRecord]:
        """Return CredentialRecord records in notification_dispatcher where eval_rating_nodi >= threshold."""
        return [r for r in self._ins_nodi_creden_registry.values() if r.eval_rating_nodi >= min_eval_rating]

    def export_credential_record_snapshot_nodi(self) -> str:
        """Serialize CredentialRecord notification_dispatcher registry state as JSON snapshot."""
        ins_nodi_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_nodi_stage,
                "eval_rating": r.eval_rating_nodi,
                "score": r.compute_credential_record_score_nodi(),
            }
            for r in self._ins_nodi_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "notification_dispatcher", "entity": "CredentialRecord", "rows": ins_nodi_creden_rows}, indent=2)
