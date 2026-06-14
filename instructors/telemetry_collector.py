"""Enterprise LMS Instructors: Performance Telemetry Collector.

Domain Code: INS | Module: instructors.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_TELEMETRY_COLLECTOR_VERSION = "2.6.5"
INS_TELEMETRY_COLLECTOR_SEED = 295
INS_TELEMETRY_COLLECTOR_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_TELEMETRY_COLLECTOR_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsTelemetryCollectorDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.7
    eval_rating: float = 2.25
    response_hrs: float = 35.0
    cohort_size: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_telemetry_collector_295"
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

class InstructorsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Instructors (INS)."""

    def __init__(self, window_limit: int = 495):
        self.window_limit = window_limit
        self._instructors_samples: Dict[str, List[float]] = defaultdict(list)
        self._instructors_counters: Dict[str, int] = defaultdict(int)

    def record_faculty_profile_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._instructors_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._instructors_counters[operation] += 1

    def percentiles_workload_quota(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for WorkloadQuota."""
        vals = sorted(self._instructors_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class InstructorsTelemetryCollectorFacultyProfileRecord:
    """Performance Telemetry Collector record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_teco_stage: str = "ONBOARDED"
    teaching_load_teco: float = 24.9
    ins_teco_facult_tags: List[str] = field(default_factory=lambda: ["INS", "teco", "faculty_profile"])
    ins_teco_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_teco(self, weight: float = 1.4) -> float:
        """Evaluate teco weighted teaching_load score for FacultyProfile."""
        ins_teco_facult_raw = (self.teaching_load_teco * weight) + 3.9
        ins_teco_facult_clamped = max(21.0, min(195.0, ins_teco_facult_raw))
        return round(ins_teco_facult_clamped, 4)

    def validate_faculty_profile_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile telemetry_collector invariants and teaching_load bounds [21.0, 195.0]."""
        ins_teco_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_teco_facult_issues.append("INS-teco-01: missing faculty_profile_id")
        if self.teaching_load_teco < 21.0 or self.teaching_load_teco > 195.0:
            ins_teco_facult_issues.append(f"INS-teco-01: teaching_load={self.teaching_load_teco} outside [21.0, 195.0]")
        if self.instructors_teco_stage not in INS_TELEMETRY_COLLECTOR_STATES:
            ins_teco_facult_issues.append(f"INS-teco-01: invalid stage {self.instructors_teco_stage}")
        return len(ins_teco_facult_issues) == 0, ins_teco_facult_issues


class InstructorsTelemetryCollectorFacultyProfileProcessor:
    """Performance Telemetry Collector processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 195
    INS_FACULTY_PROFILE_FACTOR = 1.4

    def __init__(self):
        self._ins_teco_facult_registry: Dict[str, InstructorsTelemetryCollectorFacultyProfileRecord] = {}
        self._ins_teco_facult_audit: List[str] = []

    def upsert_faculty_profile_teco(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsTelemetryCollectorFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in telemetry_collector."""
        ins_teco_facult_rec = InstructorsTelemetryCollectorFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_teco_stage=stage,
            teaching_load_teco=float(value),
        )
        self._ins_teco_facult_registry[rec_id] = ins_teco_facult_rec
        self._ins_teco_facult_audit.append(f"INS:teco:FacultyProfile:{rec_id}={value:.2f}")
        return ins_teco_facult_rec

    def quantiles_faculty_profile_band(self, ins_teco_facult_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FacultyProfile teaching_load."""
        if not ins_teco_facult_values:
            return {"entity": "FacultyProfile", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_teco_facult_sorted = sorted(round(v * self.INS_FACULTY_PROFILE_FACTOR + 3.9, 4) for v in ins_teco_facult_values)
        ins_teco_facult_k = len(ins_teco_facult_sorted) - 1
        ins_teco_facult_p25 = ins_teco_facult_sorted[int(0.25 * ins_teco_facult_k)]
        ins_teco_facult_p50 = ins_teco_facult_sorted[int(0.50 * ins_teco_facult_k)]
        ins_teco_facult_p90 = ins_teco_facult_sorted[int(0.90 * ins_teco_facult_k)]
        return {
            "entity": "FacultyProfile",
            "metric": "teaching_load",
            "p25": ins_teco_facult_p25,
            "p50": ins_teco_facult_p50,
            "p90": ins_teco_facult_p90,
        }

    def filter_faculty_profile_above_teco(self, min_teaching_load: float = 21.0) -> List[InstructorsTelemetryCollectorFacultyProfileRecord]:
        """Return FacultyProfile records in telemetry_collector where teaching_load_teco >= threshold."""
        return [r for r in self._ins_teco_facult_registry.values() if r.teaching_load_teco >= min_teaching_load]

    def export_faculty_profile_snapshot_teco(self) -> str:
        """Serialize FacultyProfile telemetry_collector registry state as JSON snapshot."""
        ins_teco_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_teco_stage,
                "teaching_load": r.teaching_load_teco,
                "score": r.compute_faculty_profile_score_teco(),
            }
            for r in self._ins_teco_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "telemetry_collector", "entity": "FacultyProfile", "rows": ins_teco_facult_rows}, indent=2)

@dataclass
class InstructorsTelemetryCollectorWorkloadQuotaRecord:
    """Performance Telemetry Collector record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_teco_stage: str = "ASSIGNED"
    eval_rating_teco: float = 7.5
    ins_teco_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "teco", "workload_quota"])
    ins_teco_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_teco(self, weight: float = 1.57) -> float:
        """Evaluate teco weighted eval_rating score for WorkloadQuota."""
        ins_teco_worklo_raw = (self.eval_rating_teco * weight) + 0.5
        ins_teco_worklo_clamped = max(7.0, min(74.0, ins_teco_worklo_raw))
        return round(ins_teco_worklo_clamped, 4)

    def validate_workload_quota_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota telemetry_collector invariants and eval_rating bounds [7.0, 74.0]."""
        ins_teco_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_teco_worklo_issues.append("INS-teco-02: missing workload_quota_id")
        if self.eval_rating_teco < 7.0 or self.eval_rating_teco > 74.0:
            ins_teco_worklo_issues.append(f"INS-teco-02: eval_rating={self.eval_rating_teco} outside [7.0, 74.0]")
        if self.instructors_teco_stage not in INS_TELEMETRY_COLLECTOR_STATES:
            ins_teco_worklo_issues.append(f"INS-teco-02: invalid stage {self.instructors_teco_stage}")
        return len(ins_teco_worklo_issues) == 0, ins_teco_worklo_issues


class InstructorsTelemetryCollectorWorkloadQuotaProcessor:
    """Performance Telemetry Collector processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 74
    INS_WORKLOAD_QUOTA_FACTOR = 1.57

    def __init__(self):
        self._ins_teco_worklo_registry: Dict[str, InstructorsTelemetryCollectorWorkloadQuotaRecord] = {}
        self._ins_teco_worklo_audit: List[str] = []

    def upsert_workload_quota_teco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsTelemetryCollectorWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in telemetry_collector."""
        ins_teco_worklo_rec = InstructorsTelemetryCollectorWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_teco_stage=stage,
            eval_rating_teco=float(value),
        )
        self._ins_teco_worklo_registry[rec_id] = ins_teco_worklo_rec
        self._ins_teco_worklo_audit.append(f"INS:teco:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_teco_worklo_rec

    def audit_workload_quota_drift(self, ins_teco_worklo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WorkloadQuota threshold drift and integrity digest."""
        ins_teco_worklo_breaches = [x for x in ins_teco_worklo_obs if x < 7.0 or x > 74.0]
        ins_teco_worklo_digest_src = f"INS:teco:WorkloadQuota:{len(ins_teco_worklo_obs)}:{len(ins_teco_worklo_breaches)}"
        ins_teco_worklo_digest = hashlib.sha256(ins_teco_worklo_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_teco_worklo_ratio = round(len(ins_teco_worklo_breaches) / float(len(ins_teco_worklo_obs)), 4) if ins_teco_worklo_obs else 0.0
        return {
            "entity": "WorkloadQuota",
            "total": len(ins_teco_worklo_obs),
            "breaches": len(ins_teco_worklo_breaches),
            "breach_ratio": ins_teco_worklo_ratio,
            "digest": ins_teco_worklo_digest,
        }

    def filter_workload_quota_above_teco(self, min_eval_rating: float = 10.5) -> List[InstructorsTelemetryCollectorWorkloadQuotaRecord]:
        """Return WorkloadQuota records in telemetry_collector where eval_rating_teco >= threshold."""
        return [r for r in self._ins_teco_worklo_registry.values() if r.eval_rating_teco >= min_eval_rating]

    def export_workload_quota_snapshot_teco(self) -> str:
        """Serialize WorkloadQuota telemetry_collector registry state as JSON snapshot."""
        ins_teco_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_teco_stage,
                "eval_rating": r.eval_rating_teco,
                "score": r.compute_workload_quota_score_teco(),
            }
            for r in self._ins_teco_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "telemetry_collector", "entity": "WorkloadQuota", "rows": ins_teco_worklo_rows}, indent=2)

@dataclass
class InstructorsTelemetryCollectorOfficeSlotRecord:
    """Performance Telemetry Collector record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_teco_stage: str = "ACTIVE"
    response_hrs_teco: float = 19.8
    ins_teco_office_tags: List[str] = field(default_factory=lambda: ["INS", "teco", "office_slot"])
    ins_teco_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_teco(self, weight: float = 1.74) -> float:
        """Evaluate teco weighted response_hrs score for OfficeSlot."""
        ins_teco_office_raw = (self.response_hrs_teco * weight) + 1.8
        ins_teco_office_clamped = max(18.0, min(103.0, ins_teco_office_raw))
        return round(ins_teco_office_clamped, 4)

    def validate_office_slot_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot telemetry_collector invariants and response_hrs bounds [18.0, 103.0]."""
        ins_teco_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_teco_office_issues.append("INS-teco-03: missing office_slot_id")
        if self.response_hrs_teco < 18.0 or self.response_hrs_teco > 103.0:
            ins_teco_office_issues.append(f"INS-teco-03: response_hrs={self.response_hrs_teco} outside [18.0, 103.0]")
        if self.instructors_teco_stage not in INS_TELEMETRY_COLLECTOR_STATES:
            ins_teco_office_issues.append(f"INS-teco-03: invalid stage {self.instructors_teco_stage}")
        return len(ins_teco_office_issues) == 0, ins_teco_office_issues


class InstructorsTelemetryCollectorOfficeSlotProcessor:
    """Performance Telemetry Collector processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 103
    INS_OFFICE_SLOT_FACTOR = 1.74

    def __init__(self):
        self._ins_teco_office_registry: Dict[str, InstructorsTelemetryCollectorOfficeSlotRecord] = {}
        self._ins_teco_office_audit: List[str] = []

    def upsert_office_slot_teco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsTelemetryCollectorOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in telemetry_collector."""
        ins_teco_office_rec = InstructorsTelemetryCollectorOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_teco_stage=stage,
            response_hrs_teco=float(value),
        )
        self._ins_teco_office_registry[rec_id] = ins_teco_office_rec
        self._ins_teco_office_audit.append(f"INS:teco:OfficeSlot:{rec_id}={value:.2f}")
        return ins_teco_office_rec

    def entropy_office_slot_buckets(self, ins_teco_office_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for OfficeSlot."""
        if not ins_teco_office_points:
            return {"entity": "OfficeSlot", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        ins_teco_office_lo, ins_teco_office_hi = min(ins_teco_office_points), max(ins_teco_office_points)
        ins_teco_office_span = (ins_teco_office_hi - ins_teco_office_lo) or 1.0
        ins_teco_office_hist = [0] * bins
        for ins_teco_office_p in ins_teco_office_points:
            ins_teco_office_bi = min(bins - 1, int(((ins_teco_office_p - ins_teco_office_lo) / ins_teco_office_span) * bins))
            ins_teco_office_hist[ins_teco_office_bi] += 1
        ins_teco_office_tot = float(len(ins_teco_office_points))
        ins_teco_office_ent = -sum((c / ins_teco_office_tot) * math.log2(c / ins_teco_office_tot) for c in ins_teco_office_hist if c > 0)
        return {
            "entity": "OfficeSlot",
            "bins": ins_teco_office_hist,
            "entropy": round(ins_teco_office_ent, 4),
        }

    def filter_office_slot_above_teco(self, min_response_hrs: float = 25.0) -> List[InstructorsTelemetryCollectorOfficeSlotRecord]:
        """Return OfficeSlot records in telemetry_collector where response_hrs_teco >= threshold."""
        return [r for r in self._ins_teco_office_registry.values() if r.response_hrs_teco >= min_response_hrs]

    def export_office_slot_snapshot_teco(self) -> str:
        """Serialize OfficeSlot telemetry_collector registry state as JSON snapshot."""
        ins_teco_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_teco_stage,
                "response_hrs": r.response_hrs_teco,
                "score": r.compute_office_slot_score_teco(),
            }
            for r in self._ins_teco_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "telemetry_collector", "entity": "OfficeSlot", "rows": ins_teco_office_rows}, indent=2)

@dataclass
class InstructorsTelemetryCollectorPeerEvalRecord:
    """Performance Telemetry Collector record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_teco_stage: str = "SABBATICAL"
    cohort_size_teco: float = 7.1
    ins_teco_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "teco", "peer_eval"])
    ins_teco_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_teco(self, weight: float = 1.06) -> float:
        """Evaluate teco weighted cohort_size score for PeerEval."""
        ins_teco_peer_e_raw = (self.cohort_size_teco * weight) + 3.1
        ins_teco_peer_e_clamped = max(4.0, min(132.0, ins_teco_peer_e_raw))
        return round(ins_teco_peer_e_clamped, 4)

    def validate_peer_eval_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval telemetry_collector invariants and cohort_size bounds [4.0, 132.0]."""
        ins_teco_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_teco_peer_e_issues.append("INS-teco-04: missing peer_eval_id")
        if self.cohort_size_teco < 4.0 or self.cohort_size_teco > 132.0:
            ins_teco_peer_e_issues.append(f"INS-teco-04: cohort_size={self.cohort_size_teco} outside [4.0, 132.0]")
        if self.instructors_teco_stage not in INS_TELEMETRY_COLLECTOR_STATES:
            ins_teco_peer_e_issues.append(f"INS-teco-04: invalid stage {self.instructors_teco_stage}")
        return len(ins_teco_peer_e_issues) == 0, ins_teco_peer_e_issues


class InstructorsTelemetryCollectorPeerEvalProcessor:
    """Performance Telemetry Collector processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 132
    INS_PEER_EVAL_FACTOR = 1.06

    def __init__(self):
        self._ins_teco_peer_e_registry: Dict[str, InstructorsTelemetryCollectorPeerEvalRecord] = {}
        self._ins_teco_peer_e_audit: List[str] = []

    def upsert_peer_eval_teco(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsTelemetryCollectorPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in telemetry_collector."""
        ins_teco_peer_e_rec = InstructorsTelemetryCollectorPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_teco_stage=stage,
            cohort_size_teco=float(value),
        )
        self._ins_teco_peer_e_registry[rec_id] = ins_teco_peer_e_rec
        self._ins_teco_peer_e_audit.append(f"INS:teco:PeerEval:{rec_id}={value:.2f}")
        return ins_teco_peer_e_rec

    def evaluate_peer_eval_cohort(self, ins_teco_peer_e_samples: List[float]) -> Dict[str, Any]:
        """Compute PeerEval cohort dispersion and z-score outlier count."""
        if not ins_teco_peer_e_samples:
            return {"entity": "PeerEval", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        ins_teco_peer_e_scaled = [round((v * self.INS_PEER_EVAL_FACTOR) + 3.1, 4) for v in ins_teco_peer_e_samples]
        ins_teco_peer_e_n = len(ins_teco_peer_e_scaled)
        ins_teco_peer_e_mean = sum(ins_teco_peer_e_scaled) / float(ins_teco_peer_e_n)
        ins_teco_peer_e_var = sum((x - ins_teco_peer_e_mean) ** 2 for x in ins_teco_peer_e_scaled) / float(ins_teco_peer_e_n)
        ins_teco_peer_e_std = math.sqrt(ins_teco_peer_e_var) or 1e-6
        ins_teco_peer_e_outliers = sum(1 for x in ins_teco_peer_e_scaled if abs(x - ins_teco_peer_e_mean) > 2.0 * ins_teco_peer_e_std)
        return {
            "entity": "PeerEval",
            "metric": "cohort_size",
            "count": ins_teco_peer_e_n,
            "mean": round(ins_teco_peer_e_mean, 4),
            "std_dev": round(ins_teco_peer_e_std, 4),
            "outliers": ins_teco_peer_e_outliers,
        }

    def filter_peer_eval_above_teco(self, min_cohort_size: float = 14.5) -> List[InstructorsTelemetryCollectorPeerEvalRecord]:
        """Return PeerEval records in telemetry_collector where cohort_size_teco >= threshold."""
        return [r for r in self._ins_teco_peer_e_registry.values() if r.cohort_size_teco >= min_cohort_size]

    def export_peer_eval_snapshot_teco(self) -> str:
        """Serialize PeerEval telemetry_collector registry state as JSON snapshot."""
        ins_teco_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_teco_stage,
                "cohort_size": r.cohort_size_teco,
                "score": r.compute_peer_eval_score_teco(),
            }
            for r in self._ins_teco_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "telemetry_collector", "entity": "PeerEval", "rows": ins_teco_peer_e_rows}, indent=2)

@dataclass
class InstructorsTelemetryCollectorCourseLeadRecord:
    """Performance Telemetry Collector record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_teco_stage: str = "ONBOARDED"
    teaching_load_teco: float = 19.4
    ins_teco_course_tags: List[str] = field(default_factory=lambda: ["INS", "teco", "course_lead"])
    ins_teco_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_teco(self, weight: float = 1.23) -> float:
        """Evaluate teco weighted teaching_load score for CourseLead."""
        ins_teco_course_raw = (self.teaching_load_teco * weight) + 4.4
        ins_teco_course_clamped = max(15.0, min(161.0, ins_teco_course_raw))
        return round(ins_teco_course_clamped, 4)

    def validate_course_lead_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead telemetry_collector invariants and teaching_load bounds [15.0, 161.0]."""
        ins_teco_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_teco_course_issues.append("INS-teco-05: missing course_lead_id")
        if self.teaching_load_teco < 15.0 or self.teaching_load_teco > 161.0:
            ins_teco_course_issues.append(f"INS-teco-05: teaching_load={self.teaching_load_teco} outside [15.0, 161.0]")
        if self.instructors_teco_stage not in INS_TELEMETRY_COLLECTOR_STATES:
            ins_teco_course_issues.append(f"INS-teco-05: invalid stage {self.instructors_teco_stage}")
        return len(ins_teco_course_issues) == 0, ins_teco_course_issues


class InstructorsTelemetryCollectorCourseLeadProcessor:
    """Performance Telemetry Collector processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 161
    INS_COURSE_LEAD_FACTOR = 1.23

    def __init__(self):
        self._ins_teco_course_registry: Dict[str, InstructorsTelemetryCollectorCourseLeadRecord] = {}
        self._ins_teco_course_audit: List[str] = []

    def upsert_course_lead_teco(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsTelemetryCollectorCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in telemetry_collector."""
        ins_teco_course_rec = InstructorsTelemetryCollectorCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_teco_stage=stage,
            teaching_load_teco=float(value),
        )
        self._ins_teco_course_registry[rec_id] = ins_teco_course_rec
        self._ins_teco_course_audit.append(f"INS:teco:CourseLead:{rec_id}={value:.2f}")
        return ins_teco_course_rec

    def smooth_course_lead_series(self, ins_teco_course_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over CourseLead teaching_load time series."""
        if not ins_teco_course_series:
            return {"entity": "CourseLead", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        ins_teco_course_ema = ins_teco_course_series[0] * self.INS_COURSE_LEAD_FACTOR
        ins_teco_course_prev = ins_teco_course_ema
        for ins_teco_course_pt in ins_teco_course_series[1:]:
            ins_teco_course_prev = ins_teco_course_ema
            ins_teco_course_adj = (ins_teco_course_pt * self.INS_COURSE_LEAD_FACTOR) + 4.4
            ins_teco_course_ema = (alpha * ins_teco_course_adj) + ((1.0 - alpha) * ins_teco_course_ema)
        return {
            "entity": "CourseLead",
            "metric": "teaching_load",
            "ema": round(ins_teco_course_ema, 4),
            "slope": round(ins_teco_course_ema - ins_teco_course_prev, 4),
        }

    def filter_course_lead_above_teco(self, min_teaching_load: float = 29.0) -> List[InstructorsTelemetryCollectorCourseLeadRecord]:
        """Return CourseLead records in telemetry_collector where teaching_load_teco >= threshold."""
        return [r for r in self._ins_teco_course_registry.values() if r.teaching_load_teco >= min_teaching_load]

    def export_course_lead_snapshot_teco(self) -> str:
        """Serialize CourseLead telemetry_collector registry state as JSON snapshot."""
        ins_teco_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_teco_stage,
                "teaching_load": r.teaching_load_teco,
                "score": r.compute_course_lead_score_teco(),
            }
            for r in self._ins_teco_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "telemetry_collector", "entity": "CourseLead", "rows": ins_teco_course_rows}, indent=2)

@dataclass
class InstructorsTelemetryCollectorCredentialRecordRecord:
    """Performance Telemetry Collector record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_teco_stage: str = "ASSIGNED"
    eval_rating_teco: float = 2.0
    ins_teco_creden_tags: List[str] = field(default_factory=lambda: ["INS", "teco", "credential_record"])
    ins_teco_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_teco(self, weight: float = 1.4) -> float:
        """Evaluate teco weighted eval_rating score for CredentialRecord."""
        ins_teco_creden_raw = (self.eval_rating_teco * weight) + 1.0
        ins_teco_creden_clamped = max(1.0, min(190.0, ins_teco_creden_raw))
        return round(ins_teco_creden_clamped, 4)

    def validate_credential_record_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord telemetry_collector invariants and eval_rating bounds [1.0, 190.0]."""
        ins_teco_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_teco_creden_issues.append("INS-teco-06: missing credential_record_id")
        if self.eval_rating_teco < 1.0 or self.eval_rating_teco > 190.0:
            ins_teco_creden_issues.append(f"INS-teco-06: eval_rating={self.eval_rating_teco} outside [1.0, 190.0]")
        if self.instructors_teco_stage not in INS_TELEMETRY_COLLECTOR_STATES:
            ins_teco_creden_issues.append(f"INS-teco-06: invalid stage {self.instructors_teco_stage}")
        return len(ins_teco_creden_issues) == 0, ins_teco_creden_issues


class InstructorsTelemetryCollectorCredentialRecordProcessor:
    """Performance Telemetry Collector processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 190
    INS_CREDENTIAL_RECORD_FACTOR = 1.4

    def __init__(self):
        self._ins_teco_creden_registry: Dict[str, InstructorsTelemetryCollectorCredentialRecordRecord] = {}
        self._ins_teco_creden_audit: List[str] = []

    def upsert_credential_record_teco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsTelemetryCollectorCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in telemetry_collector."""
        ins_teco_creden_rec = InstructorsTelemetryCollectorCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_teco_stage=stage,
            eval_rating_teco=float(value),
        )
        self._ins_teco_creden_registry[rec_id] = ins_teco_creden_rec
        self._ins_teco_creden_audit.append(f"INS:teco:CredentialRecord:{rec_id}={value:.2f}")
        return ins_teco_creden_rec

    def quantiles_credential_record_band(self, ins_teco_creden_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CredentialRecord eval_rating."""
        if not ins_teco_creden_values:
            return {"entity": "CredentialRecord", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_teco_creden_sorted = sorted(round(v * self.INS_CREDENTIAL_RECORD_FACTOR + 1.0, 4) for v in ins_teco_creden_values)
        ins_teco_creden_k = len(ins_teco_creden_sorted) - 1
        ins_teco_creden_p25 = ins_teco_creden_sorted[int(0.25 * ins_teco_creden_k)]
        ins_teco_creden_p50 = ins_teco_creden_sorted[int(0.50 * ins_teco_creden_k)]
        ins_teco_creden_p90 = ins_teco_creden_sorted[int(0.90 * ins_teco_creden_k)]
        return {
            "entity": "CredentialRecord",
            "metric": "eval_rating",
            "p25": ins_teco_creden_p25,
            "p50": ins_teco_creden_p50,
            "p90": ins_teco_creden_p90,
        }

    def filter_credential_record_above_teco(self, min_eval_rating: float = 18.5) -> List[InstructorsTelemetryCollectorCredentialRecordRecord]:
        """Return CredentialRecord records in telemetry_collector where eval_rating_teco >= threshold."""
        return [r for r in self._ins_teco_creden_registry.values() if r.eval_rating_teco >= min_eval_rating]

    def export_credential_record_snapshot_teco(self) -> str:
        """Serialize CredentialRecord telemetry_collector registry state as JSON snapshot."""
        ins_teco_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_teco_stage,
                "eval_rating": r.eval_rating_teco,
                "score": r.compute_credential_record_score_teco(),
            }
            for r in self._ins_teco_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "telemetry_collector", "entity": "CredentialRecord", "rows": ins_teco_creden_rows}, indent=2)
