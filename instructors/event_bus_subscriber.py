"""Enterprise LMS Instructors: Domain Event Bus Subscriber.

Domain Code: INS | Module: instructors.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.2"
INS_EVENT_BUS_SUBSCRIBER_SEED = 232
INS_EVENT_BUS_SUBSCRIBER_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_EVENT_BUS_SUBSCRIBER_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsEventBusSubscriberDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.57
    eval_rating: float = 2.1
    response_hrs: float = 62.0
    cohort_size: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_event_bus_subscriber_232"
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

class InstructorsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Instructors (INS)."""

    def __init__(self, capacity: int = 332):
        self.capacity = capacity
        self._instructors_event_bus_subscriber_items: Dict[str, InstructorsEventBusSubscriberDescriptor] = {}
        self._instructors_event_bus_subscriber_events: List[str] = []

    def register_faculty_profile_ins(self, item: InstructorsEventBusSubscriberDescriptor) -> InstructorsEventBusSubscriberDescriptor:
        """Register FacultyProfile descriptor inside Instructors event_bus_subscriber."""
        uid = item.instructors_uid
        self._instructors_event_bus_subscriber_items[uid] = item
        self._instructors_event_bus_subscriber_events.append(f"INS:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_workload_quota_ins(self) -> Dict[str, Any]:
        """Summarize teaching_load and eval_rating across registered WorkloadQuota records."""
        items = list(self._instructors_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "instructors", "archetype": "event_bus_subscriber", "count": 0, "teaching_load_avg": 0.0}
        avg_m0 = sum(getattr(it, "teaching_load", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "eval_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "instructors",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "teaching_load_avg": round(avg_m0, 4),
            "eval_rating_avg": round(avg_m1, 4),
        }

@dataclass
class InstructorsEventBusSubscriberFacultyProfileRecord:
    """Domain Event Bus Subscriber record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_evbusu_stage: str = "ONBOARDED"
    teaching_load_evbusu: float = 11.8
    ins_evbusu_facult_tags: List[str] = field(default_factory=lambda: ["INS", "evbusu", "faculty_profile"])
    ins_evbusu_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_evbusu(self, weight: float = 1.62) -> float:
        """Evaluate evbusu weighted teaching_load score for FacultyProfile."""
        ins_evbusu_facult_raw = (self.teaching_load_evbusu * weight) + 3.8
        ins_evbusu_facult_clamped = max(8.0, min(132.0, ins_evbusu_facult_raw))
        return round(ins_evbusu_facult_clamped, 4)

    def validate_faculty_profile_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile event_bus_subscriber invariants and teaching_load bounds [8.0, 132.0]."""
        ins_evbusu_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_evbusu_facult_issues.append("INS-evbusu-01: missing faculty_profile_id")
        if self.teaching_load_evbusu < 8.0 or self.teaching_load_evbusu > 132.0:
            ins_evbusu_facult_issues.append(f"INS-evbusu-01: teaching_load={self.teaching_load_evbusu} outside [8.0, 132.0]")
        if self.instructors_evbusu_stage not in INS_EVENT_BUS_SUBSCRIBER_STATES:
            ins_evbusu_facult_issues.append(f"INS-evbusu-01: invalid stage {self.instructors_evbusu_stage}")
        return len(ins_evbusu_facult_issues) == 0, ins_evbusu_facult_issues


class InstructorsEventBusSubscriberFacultyProfileProcessor:
    """Domain Event Bus Subscriber processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 132
    INS_FACULTY_PROFILE_FACTOR = 1.62

    def __init__(self):
        self._ins_evbusu_facult_registry: Dict[str, InstructorsEventBusSubscriberFacultyProfileRecord] = {}
        self._ins_evbusu_facult_audit: List[str] = []

    def upsert_faculty_profile_evbusu(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsEventBusSubscriberFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in event_bus_subscriber."""
        ins_evbusu_facult_rec = InstructorsEventBusSubscriberFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_evbusu_stage=stage,
            teaching_load_evbusu=float(value),
        )
        self._ins_evbusu_facult_registry[rec_id] = ins_evbusu_facult_rec
        self._ins_evbusu_facult_audit.append(f"INS:evbusu:FacultyProfile:{rec_id}={value:.2f}")
        return ins_evbusu_facult_rec

    def audit_faculty_profile_drift(self, ins_evbusu_facult_obs: List[float]) -> Dict[str, Any]:
        """Evaluate FacultyProfile threshold drift and integrity digest."""
        ins_evbusu_facult_breaches = [x for x in ins_evbusu_facult_obs if x < 8.0 or x > 132.0]
        ins_evbusu_facult_digest_src = f"INS:evbusu:FacultyProfile:{len(ins_evbusu_facult_obs)}:{len(ins_evbusu_facult_breaches)}"
        ins_evbusu_facult_digest = hashlib.sha256(ins_evbusu_facult_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_evbusu_facult_ratio = round(len(ins_evbusu_facult_breaches) / float(len(ins_evbusu_facult_obs)), 4) if ins_evbusu_facult_obs else 0.0
        return {
            "entity": "FacultyProfile",
            "total": len(ins_evbusu_facult_obs),
            "breaches": len(ins_evbusu_facult_breaches),
            "breach_ratio": ins_evbusu_facult_ratio,
            "digest": ins_evbusu_facult_digest,
        }

    def filter_faculty_profile_above_evbusu(self, min_teaching_load: float = 8.0) -> List[InstructorsEventBusSubscriberFacultyProfileRecord]:
        """Return FacultyProfile records in event_bus_subscriber where teaching_load_evbusu >= threshold."""
        return [r for r in self._ins_evbusu_facult_registry.values() if r.teaching_load_evbusu >= min_teaching_load]

    def export_faculty_profile_snapshot_evbusu(self) -> str:
        """Serialize FacultyProfile event_bus_subscriber registry state as JSON snapshot."""
        ins_evbusu_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_evbusu_stage,
                "teaching_load": r.teaching_load_evbusu,
                "score": r.compute_faculty_profile_score_evbusu(),
            }
            for r in self._ins_evbusu_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "event_bus_subscriber", "entity": "FacultyProfile", "rows": ins_evbusu_facult_rows}, indent=2)

@dataclass
class InstructorsEventBusSubscriberWorkloadQuotaRecord:
    """Domain Event Bus Subscriber record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_evbusu_stage: str = "ASSIGNED"
    eval_rating_evbusu: float = 22.5
    ins_evbusu_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "evbusu", "workload_quota"])
    ins_evbusu_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_evbusu(self, weight: float = 1.79) -> float:
        """Evaluate evbusu weighted eval_rating score for WorkloadQuota."""
        ins_evbusu_worklo_raw = (self.eval_rating_evbusu * weight) + 3.5
        ins_evbusu_worklo_clamped = max(19.0, min(161.0, ins_evbusu_worklo_raw))
        return round(ins_evbusu_worklo_clamped, 4)

    def validate_workload_quota_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota event_bus_subscriber invariants and eval_rating bounds [19.0, 161.0]."""
        ins_evbusu_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_evbusu_worklo_issues.append("INS-evbusu-02: missing workload_quota_id")
        if self.eval_rating_evbusu < 19.0 or self.eval_rating_evbusu > 161.0:
            ins_evbusu_worklo_issues.append(f"INS-evbusu-02: eval_rating={self.eval_rating_evbusu} outside [19.0, 161.0]")
        if self.instructors_evbusu_stage not in INS_EVENT_BUS_SUBSCRIBER_STATES:
            ins_evbusu_worklo_issues.append(f"INS-evbusu-02: invalid stage {self.instructors_evbusu_stage}")
        return len(ins_evbusu_worklo_issues) == 0, ins_evbusu_worklo_issues


class InstructorsEventBusSubscriberWorkloadQuotaProcessor:
    """Domain Event Bus Subscriber processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 161
    INS_WORKLOAD_QUOTA_FACTOR = 1.79

    def __init__(self):
        self._ins_evbusu_worklo_registry: Dict[str, InstructorsEventBusSubscriberWorkloadQuotaRecord] = {}
        self._ins_evbusu_worklo_audit: List[str] = []

    def upsert_workload_quota_evbusu(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsEventBusSubscriberWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in event_bus_subscriber."""
        ins_evbusu_worklo_rec = InstructorsEventBusSubscriberWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_evbusu_stage=stage,
            eval_rating_evbusu=float(value),
        )
        self._ins_evbusu_worklo_registry[rec_id] = ins_evbusu_worklo_rec
        self._ins_evbusu_worklo_audit.append(f"INS:evbusu:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_evbusu_worklo_rec

    def entropy_workload_quota_buckets(self, ins_evbusu_worklo_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for WorkloadQuota."""
        if not ins_evbusu_worklo_points:
            return {"entity": "WorkloadQuota", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        ins_evbusu_worklo_lo, ins_evbusu_worklo_hi = min(ins_evbusu_worklo_points), max(ins_evbusu_worklo_points)
        ins_evbusu_worklo_span = (ins_evbusu_worklo_hi - ins_evbusu_worklo_lo) or 1.0
        ins_evbusu_worklo_hist = [0] * bins
        for ins_evbusu_worklo_p in ins_evbusu_worklo_points:
            ins_evbusu_worklo_bi = min(bins - 1, int(((ins_evbusu_worklo_p - ins_evbusu_worklo_lo) / ins_evbusu_worklo_span) * bins))
            ins_evbusu_worklo_hist[ins_evbusu_worklo_bi] += 1
        ins_evbusu_worklo_tot = float(len(ins_evbusu_worklo_points))
        ins_evbusu_worklo_ent = -sum((c / ins_evbusu_worklo_tot) * math.log2(c / ins_evbusu_worklo_tot) for c in ins_evbusu_worklo_hist if c > 0)
        return {
            "entity": "WorkloadQuota",
            "bins": ins_evbusu_worklo_hist,
            "entropy": round(ins_evbusu_worklo_ent, 4),
        }

    def filter_workload_quota_above_evbusu(self, min_eval_rating: float = 22.5) -> List[InstructorsEventBusSubscriberWorkloadQuotaRecord]:
        """Return WorkloadQuota records in event_bus_subscriber where eval_rating_evbusu >= threshold."""
        return [r for r in self._ins_evbusu_worklo_registry.values() if r.eval_rating_evbusu >= min_eval_rating]

    def export_workload_quota_snapshot_evbusu(self) -> str:
        """Serialize WorkloadQuota event_bus_subscriber registry state as JSON snapshot."""
        ins_evbusu_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_evbusu_stage,
                "eval_rating": r.eval_rating_evbusu,
                "score": r.compute_workload_quota_score_evbusu(),
            }
            for r in self._ins_evbusu_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "event_bus_subscriber", "entity": "WorkloadQuota", "rows": ins_evbusu_worklo_rows}, indent=2)

@dataclass
class InstructorsEventBusSubscriberOfficeSlotRecord:
    """Domain Event Bus Subscriber record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_evbusu_stage: str = "ACTIVE"
    response_hrs_evbusu: float = 8.2
    ins_evbusu_office_tags: List[str] = field(default_factory=lambda: ["INS", "evbusu", "office_slot"])
    ins_evbusu_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_evbusu(self, weight: float = 1.11) -> float:
        """Evaluate evbusu weighted response_hrs score for OfficeSlot."""
        ins_evbusu_office_raw = (self.response_hrs_evbusu * weight) + 3.2
        ins_evbusu_office_clamped = max(5.0, min(190.0, ins_evbusu_office_raw))
        return round(ins_evbusu_office_clamped, 4)

    def validate_office_slot_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot event_bus_subscriber invariants and response_hrs bounds [5.0, 190.0]."""
        ins_evbusu_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_evbusu_office_issues.append("INS-evbusu-03: missing office_slot_id")
        if self.response_hrs_evbusu < 5.0 or self.response_hrs_evbusu > 190.0:
            ins_evbusu_office_issues.append(f"INS-evbusu-03: response_hrs={self.response_hrs_evbusu} outside [5.0, 190.0]")
        if self.instructors_evbusu_stage not in INS_EVENT_BUS_SUBSCRIBER_STATES:
            ins_evbusu_office_issues.append(f"INS-evbusu-03: invalid stage {self.instructors_evbusu_stage}")
        return len(ins_evbusu_office_issues) == 0, ins_evbusu_office_issues


class InstructorsEventBusSubscriberOfficeSlotProcessor:
    """Domain Event Bus Subscriber processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 190
    INS_OFFICE_SLOT_FACTOR = 1.11

    def __init__(self):
        self._ins_evbusu_office_registry: Dict[str, InstructorsEventBusSubscriberOfficeSlotRecord] = {}
        self._ins_evbusu_office_audit: List[str] = []

    def upsert_office_slot_evbusu(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsEventBusSubscriberOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in event_bus_subscriber."""
        ins_evbusu_office_rec = InstructorsEventBusSubscriberOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_evbusu_stage=stage,
            response_hrs_evbusu=float(value),
        )
        self._ins_evbusu_office_registry[rec_id] = ins_evbusu_office_rec
        self._ins_evbusu_office_audit.append(f"INS:evbusu:OfficeSlot:{rec_id}={value:.2f}")
        return ins_evbusu_office_rec

    def evaluate_office_slot_cohort(self, ins_evbusu_office_samples: List[float]) -> Dict[str, Any]:
        """Compute OfficeSlot cohort dispersion and z-score outlier count."""
        if not ins_evbusu_office_samples:
            return {"entity": "OfficeSlot", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        ins_evbusu_office_scaled = [round((v * self.INS_OFFICE_SLOT_FACTOR) + 3.2, 4) for v in ins_evbusu_office_samples]
        ins_evbusu_office_n = len(ins_evbusu_office_scaled)
        ins_evbusu_office_mean = sum(ins_evbusu_office_scaled) / float(ins_evbusu_office_n)
        ins_evbusu_office_var = sum((x - ins_evbusu_office_mean) ** 2 for x in ins_evbusu_office_scaled) / float(ins_evbusu_office_n)
        ins_evbusu_office_std = math.sqrt(ins_evbusu_office_var) or 1e-6
        ins_evbusu_office_outliers = sum(1 for x in ins_evbusu_office_scaled if abs(x - ins_evbusu_office_mean) > 2.0 * ins_evbusu_office_std)
        return {
            "entity": "OfficeSlot",
            "metric": "response_hrs",
            "count": ins_evbusu_office_n,
            "mean": round(ins_evbusu_office_mean, 4),
            "std_dev": round(ins_evbusu_office_std, 4),
            "outliers": ins_evbusu_office_outliers,
        }

    def filter_office_slot_above_evbusu(self, min_response_hrs: float = 12.0) -> List[InstructorsEventBusSubscriberOfficeSlotRecord]:
        """Return OfficeSlot records in event_bus_subscriber where response_hrs_evbusu >= threshold."""
        return [r for r in self._ins_evbusu_office_registry.values() if r.response_hrs_evbusu >= min_response_hrs]

    def export_office_slot_snapshot_evbusu(self) -> str:
        """Serialize OfficeSlot event_bus_subscriber registry state as JSON snapshot."""
        ins_evbusu_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_evbusu_stage,
                "response_hrs": r.response_hrs_evbusu,
                "score": r.compute_office_slot_score_evbusu(),
            }
            for r in self._ins_evbusu_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "event_bus_subscriber", "entity": "OfficeSlot", "rows": ins_evbusu_office_rows}, indent=2)

@dataclass
class InstructorsEventBusSubscriberPeerEvalRecord:
    """Domain Event Bus Subscriber record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_evbusu_stage: str = "SABBATICAL"
    cohort_size_evbusu: float = 18.9
    ins_evbusu_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "evbusu", "peer_eval"])
    ins_evbusu_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_evbusu(self, weight: float = 1.28) -> float:
        """Evaluate evbusu weighted cohort_size score for PeerEval."""
        ins_evbusu_peer_e_raw = (self.cohort_size_evbusu * weight) + 2.9
        ins_evbusu_peer_e_clamped = max(16.0, min(69.0, ins_evbusu_peer_e_raw))
        return round(ins_evbusu_peer_e_clamped, 4)

    def validate_peer_eval_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval event_bus_subscriber invariants and cohort_size bounds [16.0, 69.0]."""
        ins_evbusu_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_evbusu_peer_e_issues.append("INS-evbusu-04: missing peer_eval_id")
        if self.cohort_size_evbusu < 16.0 or self.cohort_size_evbusu > 69.0:
            ins_evbusu_peer_e_issues.append(f"INS-evbusu-04: cohort_size={self.cohort_size_evbusu} outside [16.0, 69.0]")
        if self.instructors_evbusu_stage not in INS_EVENT_BUS_SUBSCRIBER_STATES:
            ins_evbusu_peer_e_issues.append(f"INS-evbusu-04: invalid stage {self.instructors_evbusu_stage}")
        return len(ins_evbusu_peer_e_issues) == 0, ins_evbusu_peer_e_issues


class InstructorsEventBusSubscriberPeerEvalProcessor:
    """Domain Event Bus Subscriber processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 69
    INS_PEER_EVAL_FACTOR = 1.28

    def __init__(self):
        self._ins_evbusu_peer_e_registry: Dict[str, InstructorsEventBusSubscriberPeerEvalRecord] = {}
        self._ins_evbusu_peer_e_audit: List[str] = []

    def upsert_peer_eval_evbusu(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsEventBusSubscriberPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in event_bus_subscriber."""
        ins_evbusu_peer_e_rec = InstructorsEventBusSubscriberPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_evbusu_stage=stage,
            cohort_size_evbusu=float(value),
        )
        self._ins_evbusu_peer_e_registry[rec_id] = ins_evbusu_peer_e_rec
        self._ins_evbusu_peer_e_audit.append(f"INS:evbusu:PeerEval:{rec_id}={value:.2f}")
        return ins_evbusu_peer_e_rec

    def smooth_peer_eval_series(self, ins_evbusu_peer_e_series: List[float], alpha: float = 0.7) -> Dict[str, Any]:
        """Apply exponential smoothing over PeerEval cohort_size time series."""
        if not ins_evbusu_peer_e_series:
            return {"entity": "PeerEval", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        ins_evbusu_peer_e_ema = ins_evbusu_peer_e_series[0] * self.INS_PEER_EVAL_FACTOR
        ins_evbusu_peer_e_prev = ins_evbusu_peer_e_ema
        for ins_evbusu_peer_e_pt in ins_evbusu_peer_e_series[1:]:
            ins_evbusu_peer_e_prev = ins_evbusu_peer_e_ema
            ins_evbusu_peer_e_adj = (ins_evbusu_peer_e_pt * self.INS_PEER_EVAL_FACTOR) + 2.9
            ins_evbusu_peer_e_ema = (alpha * ins_evbusu_peer_e_adj) + ((1.0 - alpha) * ins_evbusu_peer_e_ema)
        return {
            "entity": "PeerEval",
            "metric": "cohort_size",
            "ema": round(ins_evbusu_peer_e_ema, 4),
            "slope": round(ins_evbusu_peer_e_ema - ins_evbusu_peer_e_prev, 4),
        }

    def filter_peer_eval_above_evbusu(self, min_cohort_size: float = 26.5) -> List[InstructorsEventBusSubscriberPeerEvalRecord]:
        """Return PeerEval records in event_bus_subscriber where cohort_size_evbusu >= threshold."""
        return [r for r in self._ins_evbusu_peer_e_registry.values() if r.cohort_size_evbusu >= min_cohort_size]

    def export_peer_eval_snapshot_evbusu(self) -> str:
        """Serialize PeerEval event_bus_subscriber registry state as JSON snapshot."""
        ins_evbusu_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_evbusu_stage,
                "cohort_size": r.cohort_size_evbusu,
                "score": r.compute_peer_eval_score_evbusu(),
            }
            for r in self._ins_evbusu_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "event_bus_subscriber", "entity": "PeerEval", "rows": ins_evbusu_peer_e_rows}, indent=2)

@dataclass
class InstructorsEventBusSubscriberCourseLeadRecord:
    """Domain Event Bus Subscriber record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_evbusu_stage: str = "ONBOARDED"
    teaching_load_evbusu: float = 4.6
    ins_evbusu_course_tags: List[str] = field(default_factory=lambda: ["INS", "evbusu", "course_lead"])
    ins_evbusu_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_evbusu(self, weight: float = 1.45) -> float:
        """Evaluate evbusu weighted teaching_load score for CourseLead."""
        ins_evbusu_course_raw = (self.teaching_load_evbusu * weight) + 2.6
        ins_evbusu_course_clamped = max(2.0, min(98.0, ins_evbusu_course_raw))
        return round(ins_evbusu_course_clamped, 4)

    def validate_course_lead_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead event_bus_subscriber invariants and teaching_load bounds [2.0, 98.0]."""
        ins_evbusu_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_evbusu_course_issues.append("INS-evbusu-05: missing course_lead_id")
        if self.teaching_load_evbusu < 2.0 or self.teaching_load_evbusu > 98.0:
            ins_evbusu_course_issues.append(f"INS-evbusu-05: teaching_load={self.teaching_load_evbusu} outside [2.0, 98.0]")
        if self.instructors_evbusu_stage not in INS_EVENT_BUS_SUBSCRIBER_STATES:
            ins_evbusu_course_issues.append(f"INS-evbusu-05: invalid stage {self.instructors_evbusu_stage}")
        return len(ins_evbusu_course_issues) == 0, ins_evbusu_course_issues


class InstructorsEventBusSubscriberCourseLeadProcessor:
    """Domain Event Bus Subscriber processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 98
    INS_COURSE_LEAD_FACTOR = 1.45

    def __init__(self):
        self._ins_evbusu_course_registry: Dict[str, InstructorsEventBusSubscriberCourseLeadRecord] = {}
        self._ins_evbusu_course_audit: List[str] = []

    def upsert_course_lead_evbusu(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsEventBusSubscriberCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in event_bus_subscriber."""
        ins_evbusu_course_rec = InstructorsEventBusSubscriberCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_evbusu_stage=stage,
            teaching_load_evbusu=float(value),
        )
        self._ins_evbusu_course_registry[rec_id] = ins_evbusu_course_rec
        self._ins_evbusu_course_audit.append(f"INS:evbusu:CourseLead:{rec_id}={value:.2f}")
        return ins_evbusu_course_rec

    def quantiles_course_lead_band(self, ins_evbusu_course_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CourseLead teaching_load."""
        if not ins_evbusu_course_values:
            return {"entity": "CourseLead", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_evbusu_course_sorted = sorted(round(v * self.INS_COURSE_LEAD_FACTOR + 2.6, 4) for v in ins_evbusu_course_values)
        ins_evbusu_course_k = len(ins_evbusu_course_sorted) - 1
        ins_evbusu_course_p25 = ins_evbusu_course_sorted[int(0.25 * ins_evbusu_course_k)]
        ins_evbusu_course_p50 = ins_evbusu_course_sorted[int(0.50 * ins_evbusu_course_k)]
        ins_evbusu_course_p90 = ins_evbusu_course_sorted[int(0.90 * ins_evbusu_course_k)]
        return {
            "entity": "CourseLead",
            "metric": "teaching_load",
            "p25": ins_evbusu_course_p25,
            "p50": ins_evbusu_course_p50,
            "p90": ins_evbusu_course_p90,
        }

    def filter_course_lead_above_evbusu(self, min_teaching_load: float = 16.0) -> List[InstructorsEventBusSubscriberCourseLeadRecord]:
        """Return CourseLead records in event_bus_subscriber where teaching_load_evbusu >= threshold."""
        return [r for r in self._ins_evbusu_course_registry.values() if r.teaching_load_evbusu >= min_teaching_load]

    def export_course_lead_snapshot_evbusu(self) -> str:
        """Serialize CourseLead event_bus_subscriber registry state as JSON snapshot."""
        ins_evbusu_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_evbusu_stage,
                "teaching_load": r.teaching_load_evbusu,
                "score": r.compute_course_lead_score_evbusu(),
            }
            for r in self._ins_evbusu_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "event_bus_subscriber", "entity": "CourseLead", "rows": ins_evbusu_course_rows}, indent=2)

@dataclass
class InstructorsEventBusSubscriberCredentialRecordRecord:
    """Domain Event Bus Subscriber record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_evbusu_stage: str = "ASSIGNED"
    eval_rating_evbusu: float = 15.3
    ins_evbusu_creden_tags: List[str] = field(default_factory=lambda: ["INS", "evbusu", "credential_record"])
    ins_evbusu_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_evbusu(self, weight: float = 1.62) -> float:
        """Evaluate evbusu weighted eval_rating score for CredentialRecord."""
        ins_evbusu_creden_raw = (self.eval_rating_evbusu * weight) + 2.3
        ins_evbusu_creden_clamped = max(13.0, min(127.0, ins_evbusu_creden_raw))
        return round(ins_evbusu_creden_clamped, 4)

    def validate_credential_record_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord event_bus_subscriber invariants and eval_rating bounds [13.0, 127.0]."""
        ins_evbusu_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_evbusu_creden_issues.append("INS-evbusu-06: missing credential_record_id")
        if self.eval_rating_evbusu < 13.0 or self.eval_rating_evbusu > 127.0:
            ins_evbusu_creden_issues.append(f"INS-evbusu-06: eval_rating={self.eval_rating_evbusu} outside [13.0, 127.0]")
        if self.instructors_evbusu_stage not in INS_EVENT_BUS_SUBSCRIBER_STATES:
            ins_evbusu_creden_issues.append(f"INS-evbusu-06: invalid stage {self.instructors_evbusu_stage}")
        return len(ins_evbusu_creden_issues) == 0, ins_evbusu_creden_issues


class InstructorsEventBusSubscriberCredentialRecordProcessor:
    """Domain Event Bus Subscriber processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 127
    INS_CREDENTIAL_RECORD_FACTOR = 1.62

    def __init__(self):
        self._ins_evbusu_creden_registry: Dict[str, InstructorsEventBusSubscriberCredentialRecordRecord] = {}
        self._ins_evbusu_creden_audit: List[str] = []

    def upsert_credential_record_evbusu(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsEventBusSubscriberCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in event_bus_subscriber."""
        ins_evbusu_creden_rec = InstructorsEventBusSubscriberCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_evbusu_stage=stage,
            eval_rating_evbusu=float(value),
        )
        self._ins_evbusu_creden_registry[rec_id] = ins_evbusu_creden_rec
        self._ins_evbusu_creden_audit.append(f"INS:evbusu:CredentialRecord:{rec_id}={value:.2f}")
        return ins_evbusu_creden_rec

    def audit_credential_record_drift(self, ins_evbusu_creden_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CredentialRecord threshold drift and integrity digest."""
        ins_evbusu_creden_breaches = [x for x in ins_evbusu_creden_obs if x < 13.0 or x > 127.0]
        ins_evbusu_creden_digest_src = f"INS:evbusu:CredentialRecord:{len(ins_evbusu_creden_obs)}:{len(ins_evbusu_creden_breaches)}"
        ins_evbusu_creden_digest = hashlib.sha256(ins_evbusu_creden_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_evbusu_creden_ratio = round(len(ins_evbusu_creden_breaches) / float(len(ins_evbusu_creden_obs)), 4) if ins_evbusu_creden_obs else 0.0
        return {
            "entity": "CredentialRecord",
            "total": len(ins_evbusu_creden_obs),
            "breaches": len(ins_evbusu_creden_breaches),
            "breach_ratio": ins_evbusu_creden_ratio,
            "digest": ins_evbusu_creden_digest,
        }

    def filter_credential_record_above_evbusu(self, min_eval_rating: float = 30.5) -> List[InstructorsEventBusSubscriberCredentialRecordRecord]:
        """Return CredentialRecord records in event_bus_subscriber where eval_rating_evbusu >= threshold."""
        return [r for r in self._ins_evbusu_creden_registry.values() if r.eval_rating_evbusu >= min_eval_rating]

    def export_credential_record_snapshot_evbusu(self) -> str:
        """Serialize CredentialRecord event_bus_subscriber registry state as JSON snapshot."""
        ins_evbusu_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_evbusu_stage,
                "eval_rating": r.eval_rating_evbusu,
                "score": r.compute_credential_record_score_evbusu(),
            }
            for r in self._ins_evbusu_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "event_bus_subscriber", "entity": "CredentialRecord", "rows": ins_evbusu_creden_rows}, indent=2)
