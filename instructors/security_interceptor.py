"""Enterprise LMS Instructors: Security Boundary Interceptor.

Domain Code: INS | Module: instructors.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
INS_SECURITY_INTERCEPTOR_SEED = 309
INS_SECURITY_INTERCEPTOR_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_SECURITY_INTERCEPTOR_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsSecurityInterceptorDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.34
    eval_rating: float = 1.45
    response_hrs: float = 49.0
    cohort_size: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_security_interceptor_309"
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

class InstructorsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Instructors (INS)."""

    def __init__(self, capacity: float = 49.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._instructors_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_faculty_profile_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for FacultyProfile actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._instructors_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._instructors_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._instructors_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_workload_quota_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from WorkloadQuota input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class InstructorsSecurityInterceptorFacultyProfileRecord:
    """Security Boundary Interceptor record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_sein_stage: str = "ONBOARDED"
    teaching_load_sein: float = 13.4
    ins_sein_facult_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "faculty_profile"])
    ins_sein_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_sein(self, weight: float = 1.54) -> float:
        """Evaluate sein weighted teaching_load score for FacultyProfile."""
        ins_sein_facult_raw = (self.teaching_load_sein * weight) + 3.4
        ins_sein_facult_clamped = max(10.0, min(59.0, ins_sein_facult_raw))
        return round(ins_sein_facult_clamped, 4)

    def validate_faculty_profile_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile security_interceptor invariants and teaching_load bounds [10.0, 59.0]."""
        ins_sein_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_sein_facult_issues.append("INS-sein-01: missing faculty_profile_id")
        if self.teaching_load_sein < 10.0 or self.teaching_load_sein > 59.0:
            ins_sein_facult_issues.append(f"INS-sein-01: teaching_load={self.teaching_load_sein} outside [10.0, 59.0]")
        if self.instructors_sein_stage not in INS_SECURITY_INTERCEPTOR_STATES:
            ins_sein_facult_issues.append(f"INS-sein-01: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_facult_issues) == 0, ins_sein_facult_issues


class InstructorsSecurityInterceptorFacultyProfileProcessor:
    """Security Boundary Interceptor processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 59
    INS_FACULTY_PROFILE_FACTOR = 1.54

    def __init__(self):
        self._ins_sein_facult_registry: Dict[str, InstructorsSecurityInterceptorFacultyProfileRecord] = {}
        self._ins_sein_facult_audit: List[str] = []

    def upsert_faculty_profile_sein(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsSecurityInterceptorFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in security_interceptor."""
        ins_sein_facult_rec = InstructorsSecurityInterceptorFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_sein_stage=stage,
            teaching_load_sein=float(value),
        )
        self._ins_sein_facult_registry[rec_id] = ins_sein_facult_rec
        self._ins_sein_facult_audit.append(f"INS:sein:FacultyProfile:{rec_id}={value:.2f}")
        return ins_sein_facult_rec

    def entropy_faculty_profile_buckets(self, ins_sein_facult_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for FacultyProfile."""
        if not ins_sein_facult_points:
            return {"entity": "FacultyProfile", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        ins_sein_facult_lo, ins_sein_facult_hi = min(ins_sein_facult_points), max(ins_sein_facult_points)
        ins_sein_facult_span = (ins_sein_facult_hi - ins_sein_facult_lo) or 1.0
        ins_sein_facult_hist = [0] * bins
        for ins_sein_facult_p in ins_sein_facult_points:
            ins_sein_facult_bi = min(bins - 1, int(((ins_sein_facult_p - ins_sein_facult_lo) / ins_sein_facult_span) * bins))
            ins_sein_facult_hist[ins_sein_facult_bi] += 1
        ins_sein_facult_tot = float(len(ins_sein_facult_points))
        ins_sein_facult_ent = -sum((c / ins_sein_facult_tot) * math.log2(c / ins_sein_facult_tot) for c in ins_sein_facult_hist if c > 0)
        return {
            "entity": "FacultyProfile",
            "bins": ins_sein_facult_hist,
            "entropy": round(ins_sein_facult_ent, 4),
        }

    def filter_faculty_profile_above_sein(self, min_teaching_load: float = 10.0) -> List[InstructorsSecurityInterceptorFacultyProfileRecord]:
        """Return FacultyProfile records in security_interceptor where teaching_load_sein >= threshold."""
        return [r for r in self._ins_sein_facult_registry.values() if r.teaching_load_sein >= min_teaching_load]

    def export_faculty_profile_snapshot_sein(self) -> str:
        """Serialize FacultyProfile security_interceptor registry state as JSON snapshot."""
        ins_sein_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_sein_stage,
                "teaching_load": r.teaching_load_sein,
                "score": r.compute_faculty_profile_score_sein(),
            }
            for r in self._ins_sein_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "security_interceptor", "entity": "FacultyProfile", "rows": ins_sein_facult_rows}, indent=2)

@dataclass
class InstructorsSecurityInterceptorWorkloadQuotaRecord:
    """Security Boundary Interceptor record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_sein_stage: str = "ASSIGNED"
    eval_rating_sein: float = 22.4
    ins_sein_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "workload_quota"])
    ins_sein_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_sein(self, weight: float = 1.71) -> float:
        """Evaluate sein weighted eval_rating score for WorkloadQuota."""
        ins_sein_worklo_raw = (self.eval_rating_sein * weight) + 1.4
        ins_sein_worklo_clamped = max(21.0, min(88.0, ins_sein_worklo_raw))
        return round(ins_sein_worklo_clamped, 4)

    def validate_workload_quota_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota security_interceptor invariants and eval_rating bounds [21.0, 88.0]."""
        ins_sein_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_sein_worklo_issues.append("INS-sein-02: missing workload_quota_id")
        if self.eval_rating_sein < 21.0 or self.eval_rating_sein > 88.0:
            ins_sein_worklo_issues.append(f"INS-sein-02: eval_rating={self.eval_rating_sein} outside [21.0, 88.0]")
        if self.instructors_sein_stage not in INS_SECURITY_INTERCEPTOR_STATES:
            ins_sein_worklo_issues.append(f"INS-sein-02: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_worklo_issues) == 0, ins_sein_worklo_issues


class InstructorsSecurityInterceptorWorkloadQuotaProcessor:
    """Security Boundary Interceptor processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 88
    INS_WORKLOAD_QUOTA_FACTOR = 1.71

    def __init__(self):
        self._ins_sein_worklo_registry: Dict[str, InstructorsSecurityInterceptorWorkloadQuotaRecord] = {}
        self._ins_sein_worklo_audit: List[str] = []

    def upsert_workload_quota_sein(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsSecurityInterceptorWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in security_interceptor."""
        ins_sein_worklo_rec = InstructorsSecurityInterceptorWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_sein_stage=stage,
            eval_rating_sein=float(value),
        )
        self._ins_sein_worklo_registry[rec_id] = ins_sein_worklo_rec
        self._ins_sein_worklo_audit.append(f"INS:sein:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_sein_worklo_rec

    def evaluate_workload_quota_cohort(self, ins_sein_worklo_samples: List[float]) -> Dict[str, Any]:
        """Compute WorkloadQuota cohort dispersion and z-score outlier count."""
        if not ins_sein_worklo_samples:
            return {"entity": "WorkloadQuota", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        ins_sein_worklo_scaled = [round((v * self.INS_WORKLOAD_QUOTA_FACTOR) + 1.4, 4) for v in ins_sein_worklo_samples]
        ins_sein_worklo_n = len(ins_sein_worklo_scaled)
        ins_sein_worklo_mean = sum(ins_sein_worklo_scaled) / float(ins_sein_worklo_n)
        ins_sein_worklo_var = sum((x - ins_sein_worklo_mean) ** 2 for x in ins_sein_worklo_scaled) / float(ins_sein_worklo_n)
        ins_sein_worklo_std = math.sqrt(ins_sein_worklo_var) or 1e-6
        ins_sein_worklo_outliers = sum(1 for x in ins_sein_worklo_scaled if abs(x - ins_sein_worklo_mean) > 2.0 * ins_sein_worklo_std)
        return {
            "entity": "WorkloadQuota",
            "metric": "eval_rating",
            "count": ins_sein_worklo_n,
            "mean": round(ins_sein_worklo_mean, 4),
            "std_dev": round(ins_sein_worklo_std, 4),
            "outliers": ins_sein_worklo_outliers,
        }

    def filter_workload_quota_above_sein(self, min_eval_rating: float = 24.5) -> List[InstructorsSecurityInterceptorWorkloadQuotaRecord]:
        """Return WorkloadQuota records in security_interceptor where eval_rating_sein >= threshold."""
        return [r for r in self._ins_sein_worklo_registry.values() if r.eval_rating_sein >= min_eval_rating]

    def export_workload_quota_snapshot_sein(self) -> str:
        """Serialize WorkloadQuota security_interceptor registry state as JSON snapshot."""
        ins_sein_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_sein_stage,
                "eval_rating": r.eval_rating_sein,
                "score": r.compute_workload_quota_score_sein(),
            }
            for r in self._ins_sein_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "security_interceptor", "entity": "WorkloadQuota", "rows": ins_sein_worklo_rows}, indent=2)

@dataclass
class InstructorsSecurityInterceptorOfficeSlotRecord:
    """Security Boundary Interceptor record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_sein_stage: str = "ACTIVE"
    response_hrs_sein: float = 11.1
    ins_sein_office_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "office_slot"])
    ins_sein_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_sein(self, weight: float = 1.03) -> float:
        """Evaluate sein weighted response_hrs score for OfficeSlot."""
        ins_sein_office_raw = (self.response_hrs_sein * weight) + 4.1
        ins_sein_office_clamped = max(7.0, min(117.0, ins_sein_office_raw))
        return round(ins_sein_office_clamped, 4)

    def validate_office_slot_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot security_interceptor invariants and response_hrs bounds [7.0, 117.0]."""
        ins_sein_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_sein_office_issues.append("INS-sein-03: missing office_slot_id")
        if self.response_hrs_sein < 7.0 or self.response_hrs_sein > 117.0:
            ins_sein_office_issues.append(f"INS-sein-03: response_hrs={self.response_hrs_sein} outside [7.0, 117.0]")
        if self.instructors_sein_stage not in INS_SECURITY_INTERCEPTOR_STATES:
            ins_sein_office_issues.append(f"INS-sein-03: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_office_issues) == 0, ins_sein_office_issues


class InstructorsSecurityInterceptorOfficeSlotProcessor:
    """Security Boundary Interceptor processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 117
    INS_OFFICE_SLOT_FACTOR = 1.03

    def __init__(self):
        self._ins_sein_office_registry: Dict[str, InstructorsSecurityInterceptorOfficeSlotRecord] = {}
        self._ins_sein_office_audit: List[str] = []

    def upsert_office_slot_sein(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsSecurityInterceptorOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in security_interceptor."""
        ins_sein_office_rec = InstructorsSecurityInterceptorOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_sein_stage=stage,
            response_hrs_sein=float(value),
        )
        self._ins_sein_office_registry[rec_id] = ins_sein_office_rec
        self._ins_sein_office_audit.append(f"INS:sein:OfficeSlot:{rec_id}={value:.2f}")
        return ins_sein_office_rec

    def smooth_office_slot_series(self, ins_sein_office_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over OfficeSlot response_hrs time series."""
        if not ins_sein_office_series:
            return {"entity": "OfficeSlot", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        ins_sein_office_ema = ins_sein_office_series[0] * self.INS_OFFICE_SLOT_FACTOR
        ins_sein_office_prev = ins_sein_office_ema
        for ins_sein_office_pt in ins_sein_office_series[1:]:
            ins_sein_office_prev = ins_sein_office_ema
            ins_sein_office_adj = (ins_sein_office_pt * self.INS_OFFICE_SLOT_FACTOR) + 4.1
            ins_sein_office_ema = (alpha * ins_sein_office_adj) + ((1.0 - alpha) * ins_sein_office_ema)
        return {
            "entity": "OfficeSlot",
            "metric": "response_hrs",
            "ema": round(ins_sein_office_ema, 4),
            "slope": round(ins_sein_office_ema - ins_sein_office_prev, 4),
        }

    def filter_office_slot_above_sein(self, min_response_hrs: float = 14.0) -> List[InstructorsSecurityInterceptorOfficeSlotRecord]:
        """Return OfficeSlot records in security_interceptor where response_hrs_sein >= threshold."""
        return [r for r in self._ins_sein_office_registry.values() if r.response_hrs_sein >= min_response_hrs]

    def export_office_slot_snapshot_sein(self) -> str:
        """Serialize OfficeSlot security_interceptor registry state as JSON snapshot."""
        ins_sein_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_sein_stage,
                "response_hrs": r.response_hrs_sein,
                "score": r.compute_office_slot_score_sein(),
            }
            for r in self._ins_sein_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "security_interceptor", "entity": "OfficeSlot", "rows": ins_sein_office_rows}, indent=2)

@dataclass
class InstructorsSecurityInterceptorPeerEvalRecord:
    """Security Boundary Interceptor record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_sein_stage: str = "SABBATICAL"
    cohort_size_sein: float = 20.1
    ins_sein_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "peer_eval"])
    ins_sein_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_sein(self, weight: float = 1.2) -> float:
        """Evaluate sein weighted cohort_size score for PeerEval."""
        ins_sein_peer_e_raw = (self.cohort_size_sein * weight) + 2.1
        ins_sein_peer_e_clamped = max(18.0, min(146.0, ins_sein_peer_e_raw))
        return round(ins_sein_peer_e_clamped, 4)

    def validate_peer_eval_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval security_interceptor invariants and cohort_size bounds [18.0, 146.0]."""
        ins_sein_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_sein_peer_e_issues.append("INS-sein-04: missing peer_eval_id")
        if self.cohort_size_sein < 18.0 or self.cohort_size_sein > 146.0:
            ins_sein_peer_e_issues.append(f"INS-sein-04: cohort_size={self.cohort_size_sein} outside [18.0, 146.0]")
        if self.instructors_sein_stage not in INS_SECURITY_INTERCEPTOR_STATES:
            ins_sein_peer_e_issues.append(f"INS-sein-04: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_peer_e_issues) == 0, ins_sein_peer_e_issues


class InstructorsSecurityInterceptorPeerEvalProcessor:
    """Security Boundary Interceptor processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 146
    INS_PEER_EVAL_FACTOR = 1.2

    def __init__(self):
        self._ins_sein_peer_e_registry: Dict[str, InstructorsSecurityInterceptorPeerEvalRecord] = {}
        self._ins_sein_peer_e_audit: List[str] = []

    def upsert_peer_eval_sein(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsSecurityInterceptorPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in security_interceptor."""
        ins_sein_peer_e_rec = InstructorsSecurityInterceptorPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_sein_stage=stage,
            cohort_size_sein=float(value),
        )
        self._ins_sein_peer_e_registry[rec_id] = ins_sein_peer_e_rec
        self._ins_sein_peer_e_audit.append(f"INS:sein:PeerEval:{rec_id}={value:.2f}")
        return ins_sein_peer_e_rec

    def quantiles_peer_eval_band(self, ins_sein_peer_e_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PeerEval cohort_size."""
        if not ins_sein_peer_e_values:
            return {"entity": "PeerEval", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_sein_peer_e_sorted = sorted(round(v * self.INS_PEER_EVAL_FACTOR + 2.1, 4) for v in ins_sein_peer_e_values)
        ins_sein_peer_e_k = len(ins_sein_peer_e_sorted) - 1
        ins_sein_peer_e_p25 = ins_sein_peer_e_sorted[int(0.25 * ins_sein_peer_e_k)]
        ins_sein_peer_e_p50 = ins_sein_peer_e_sorted[int(0.50 * ins_sein_peer_e_k)]
        ins_sein_peer_e_p90 = ins_sein_peer_e_sorted[int(0.90 * ins_sein_peer_e_k)]
        return {
            "entity": "PeerEval",
            "metric": "cohort_size",
            "p25": ins_sein_peer_e_p25,
            "p50": ins_sein_peer_e_p50,
            "p90": ins_sein_peer_e_p90,
        }

    def filter_peer_eval_above_sein(self, min_cohort_size: float = 28.5) -> List[InstructorsSecurityInterceptorPeerEvalRecord]:
        """Return PeerEval records in security_interceptor where cohort_size_sein >= threshold."""
        return [r for r in self._ins_sein_peer_e_registry.values() if r.cohort_size_sein >= min_cohort_size]

    def export_peer_eval_snapshot_sein(self) -> str:
        """Serialize PeerEval security_interceptor registry state as JSON snapshot."""
        ins_sein_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_sein_stage,
                "cohort_size": r.cohort_size_sein,
                "score": r.compute_peer_eval_score_sein(),
            }
            for r in self._ins_sein_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "security_interceptor", "entity": "PeerEval", "rows": ins_sein_peer_e_rows}, indent=2)

@dataclass
class InstructorsSecurityInterceptorCourseLeadRecord:
    """Security Boundary Interceptor record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_sein_stage: str = "ONBOARDED"
    teaching_load_sein: float = 4.1
    ins_sein_course_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "course_lead"])
    ins_sein_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_sein(self, weight: float = 1.37) -> float:
        """Evaluate sein weighted teaching_load score for CourseLead."""
        ins_sein_course_raw = (self.teaching_load_sein * weight) + 0.1
        ins_sein_course_clamped = max(4.0, min(175.0, ins_sein_course_raw))
        return round(ins_sein_course_clamped, 4)

    def validate_course_lead_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead security_interceptor invariants and teaching_load bounds [4.0, 175.0]."""
        ins_sein_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_sein_course_issues.append("INS-sein-05: missing course_lead_id")
        if self.teaching_load_sein < 4.0 or self.teaching_load_sein > 175.0:
            ins_sein_course_issues.append(f"INS-sein-05: teaching_load={self.teaching_load_sein} outside [4.0, 175.0]")
        if self.instructors_sein_stage not in INS_SECURITY_INTERCEPTOR_STATES:
            ins_sein_course_issues.append(f"INS-sein-05: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_course_issues) == 0, ins_sein_course_issues


class InstructorsSecurityInterceptorCourseLeadProcessor:
    """Security Boundary Interceptor processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 175
    INS_COURSE_LEAD_FACTOR = 1.37

    def __init__(self):
        self._ins_sein_course_registry: Dict[str, InstructorsSecurityInterceptorCourseLeadRecord] = {}
        self._ins_sein_course_audit: List[str] = []

    def upsert_course_lead_sein(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsSecurityInterceptorCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in security_interceptor."""
        ins_sein_course_rec = InstructorsSecurityInterceptorCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_sein_stage=stage,
            teaching_load_sein=float(value),
        )
        self._ins_sein_course_registry[rec_id] = ins_sein_course_rec
        self._ins_sein_course_audit.append(f"INS:sein:CourseLead:{rec_id}={value:.2f}")
        return ins_sein_course_rec

    def audit_course_lead_drift(self, ins_sein_course_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CourseLead threshold drift and integrity digest."""
        ins_sein_course_breaches = [x for x in ins_sein_course_obs if x < 4.0 or x > 175.0]
        ins_sein_course_digest_src = f"INS:sein:CourseLead:{len(ins_sein_course_obs)}:{len(ins_sein_course_breaches)}"
        ins_sein_course_digest = hashlib.sha256(ins_sein_course_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_sein_course_ratio = round(len(ins_sein_course_breaches) / float(len(ins_sein_course_obs)), 4) if ins_sein_course_obs else 0.0
        return {
            "entity": "CourseLead",
            "total": len(ins_sein_course_obs),
            "breaches": len(ins_sein_course_breaches),
            "breach_ratio": ins_sein_course_ratio,
            "digest": ins_sein_course_digest,
        }

    def filter_course_lead_above_sein(self, min_teaching_load: float = 18.0) -> List[InstructorsSecurityInterceptorCourseLeadRecord]:
        """Return CourseLead records in security_interceptor where teaching_load_sein >= threshold."""
        return [r for r in self._ins_sein_course_registry.values() if r.teaching_load_sein >= min_teaching_load]

    def export_course_lead_snapshot_sein(self) -> str:
        """Serialize CourseLead security_interceptor registry state as JSON snapshot."""
        ins_sein_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_sein_stage,
                "teaching_load": r.teaching_load_sein,
                "score": r.compute_course_lead_score_sein(),
            }
            for r in self._ins_sein_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "security_interceptor", "entity": "CourseLead", "rows": ins_sein_course_rows}, indent=2)

@dataclass
class InstructorsSecurityInterceptorCredentialRecordRecord:
    """Security Boundary Interceptor record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_sein_stage: str = "ASSIGNED"
    eval_rating_sein: float = 17.8
    ins_sein_creden_tags: List[str] = field(default_factory=lambda: ["INS", "sein", "credential_record"])
    ins_sein_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_sein(self, weight: float = 1.54) -> float:
        """Evaluate sein weighted eval_rating score for CredentialRecord."""
        ins_sein_creden_raw = (self.eval_rating_sein * weight) + 2.8
        ins_sein_creden_clamped = max(15.0, min(54.0, ins_sein_creden_raw))
        return round(ins_sein_creden_clamped, 4)

    def validate_credential_record_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord security_interceptor invariants and eval_rating bounds [15.0, 54.0]."""
        ins_sein_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_sein_creden_issues.append("INS-sein-06: missing credential_record_id")
        if self.eval_rating_sein < 15.0 or self.eval_rating_sein > 54.0:
            ins_sein_creden_issues.append(f"INS-sein-06: eval_rating={self.eval_rating_sein} outside [15.0, 54.0]")
        if self.instructors_sein_stage not in INS_SECURITY_INTERCEPTOR_STATES:
            ins_sein_creden_issues.append(f"INS-sein-06: invalid stage {self.instructors_sein_stage}")
        return len(ins_sein_creden_issues) == 0, ins_sein_creden_issues


class InstructorsSecurityInterceptorCredentialRecordProcessor:
    """Security Boundary Interceptor processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 54
    INS_CREDENTIAL_RECORD_FACTOR = 1.54

    def __init__(self):
        self._ins_sein_creden_registry: Dict[str, InstructorsSecurityInterceptorCredentialRecordRecord] = {}
        self._ins_sein_creden_audit: List[str] = []

    def upsert_credential_record_sein(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsSecurityInterceptorCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in security_interceptor."""
        ins_sein_creden_rec = InstructorsSecurityInterceptorCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_sein_stage=stage,
            eval_rating_sein=float(value),
        )
        self._ins_sein_creden_registry[rec_id] = ins_sein_creden_rec
        self._ins_sein_creden_audit.append(f"INS:sein:CredentialRecord:{rec_id}={value:.2f}")
        return ins_sein_creden_rec

    def entropy_credential_record_buckets(self, ins_sein_creden_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CredentialRecord."""
        if not ins_sein_creden_points:
            return {"entity": "CredentialRecord", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        ins_sein_creden_lo, ins_sein_creden_hi = min(ins_sein_creden_points), max(ins_sein_creden_points)
        ins_sein_creden_span = (ins_sein_creden_hi - ins_sein_creden_lo) or 1.0
        ins_sein_creden_hist = [0] * bins
        for ins_sein_creden_p in ins_sein_creden_points:
            ins_sein_creden_bi = min(bins - 1, int(((ins_sein_creden_p - ins_sein_creden_lo) / ins_sein_creden_span) * bins))
            ins_sein_creden_hist[ins_sein_creden_bi] += 1
        ins_sein_creden_tot = float(len(ins_sein_creden_points))
        ins_sein_creden_ent = -sum((c / ins_sein_creden_tot) * math.log2(c / ins_sein_creden_tot) for c in ins_sein_creden_hist if c > 0)
        return {
            "entity": "CredentialRecord",
            "bins": ins_sein_creden_hist,
            "entropy": round(ins_sein_creden_ent, 4),
        }

    def filter_credential_record_above_sein(self, min_eval_rating: float = 32.5) -> List[InstructorsSecurityInterceptorCredentialRecordRecord]:
        """Return CredentialRecord records in security_interceptor where eval_rating_sein >= threshold."""
        return [r for r in self._ins_sein_creden_registry.values() if r.eval_rating_sein >= min_eval_rating]

    def export_credential_record_snapshot_sein(self) -> str:
        """Serialize CredentialRecord security_interceptor registry state as JSON snapshot."""
        ins_sein_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_sein_stage,
                "eval_rating": r.eval_rating_sein,
                "score": r.compute_credential_record_score_sein(),
            }
            for r in self._ins_sein_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "security_interceptor", "entity": "CredentialRecord", "rows": ins_sein_creden_rows}, indent=2)
