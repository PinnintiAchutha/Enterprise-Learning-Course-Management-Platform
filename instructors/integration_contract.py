"""Enterprise LMS Instructors: API Integration Contract.

Domain Code: INS | Module: instructors.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_INTEGRATION_CONTRACT_VERSION = "2.6.4"
INS_INTEGRATION_CONTRACT_SEED = 344
INS_INTEGRATION_CONTRACT_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_INTEGRATION_CONTRACT_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsIntegrationContractDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.69
    eval_rating: float = 1.7
    response_hrs: float = 84.0
    cohort_size: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_integration_contract_344"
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

class InstructorsIntegrationContractService:
    """Specialized API Integration Contract controller for Instructors (INS)."""

    def __init__(self, capacity: int = 444):
        self.capacity = capacity
        self._instructors_integration_contract_items: Dict[str, InstructorsIntegrationContractDescriptor] = {}
        self._instructors_integration_contract_events: List[str] = []

    def register_faculty_profile_ins(self, item: InstructorsIntegrationContractDescriptor) -> InstructorsIntegrationContractDescriptor:
        """Register FacultyProfile descriptor inside Instructors integration_contract."""
        uid = item.instructors_uid
        self._instructors_integration_contract_items[uid] = item
        self._instructors_integration_contract_events.append(f"INS:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_workload_quota_ins(self) -> Dict[str, Any]:
        """Summarize teaching_load and eval_rating across registered WorkloadQuota records."""
        items = list(self._instructors_integration_contract_items.values())
        if not items:
            return {"domain": "instructors", "archetype": "integration_contract", "count": 0, "teaching_load_avg": 0.0}
        avg_m0 = sum(getattr(it, "teaching_load", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "eval_rating", 0.0) for it in items) / len(items)
        return {
            "domain": "instructors",
            "archetype": "integration_contract",
            "count": len(items),
            "teaching_load_avg": round(avg_m0, 4),
            "eval_rating_avg": round(avg_m1, 4),
        }

@dataclass
class InstructorsIntegrationContractFacultyProfileRecord:
    """API Integration Contract record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_inco_stage: str = "ONBOARDED"
    teaching_load_inco: float = 24.5
    ins_inco_facult_tags: List[str] = field(default_factory=lambda: ["INS", "inco", "faculty_profile"])
    ins_inco_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_inco(self, weight: float = 1.04) -> float:
        """Evaluate inco weighted teaching_load score for FacultyProfile."""
        ins_inco_facult_raw = (self.teaching_load_inco * weight) + 4.5
        ins_inco_facult_clamped = max(20.0, min(94.0, ins_inco_facult_raw))
        return round(ins_inco_facult_clamped, 4)

    def validate_faculty_profile_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile integration_contract invariants and teaching_load bounds [20.0, 94.0]."""
        ins_inco_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_inco_facult_issues.append("INS-inco-01: missing faculty_profile_id")
        if self.teaching_load_inco < 20.0 or self.teaching_load_inco > 94.0:
            ins_inco_facult_issues.append(f"INS-inco-01: teaching_load={self.teaching_load_inco} outside [20.0, 94.0]")
        if self.instructors_inco_stage not in INS_INTEGRATION_CONTRACT_STATES:
            ins_inco_facult_issues.append(f"INS-inco-01: invalid stage {self.instructors_inco_stage}")
        return len(ins_inco_facult_issues) == 0, ins_inco_facult_issues


class InstructorsIntegrationContractFacultyProfileProcessor:
    """API Integration Contract processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 94
    INS_FACULTY_PROFILE_FACTOR = 1.04

    def __init__(self):
        self._ins_inco_facult_registry: Dict[str, InstructorsIntegrationContractFacultyProfileRecord] = {}
        self._ins_inco_facult_audit: List[str] = []

    def upsert_faculty_profile_inco(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsIntegrationContractFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in integration_contract."""
        ins_inco_facult_rec = InstructorsIntegrationContractFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_inco_stage=stage,
            teaching_load_inco=float(value),
        )
        self._ins_inco_facult_registry[rec_id] = ins_inco_facult_rec
        self._ins_inco_facult_audit.append(f"INS:inco:FacultyProfile:{rec_id}={value:.2f}")
        return ins_inco_facult_rec

    def entropy_faculty_profile_buckets(self, ins_inco_facult_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for FacultyProfile."""
        if not ins_inco_facult_points:
            return {"entity": "FacultyProfile", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        ins_inco_facult_lo, ins_inco_facult_hi = min(ins_inco_facult_points), max(ins_inco_facult_points)
        ins_inco_facult_span = (ins_inco_facult_hi - ins_inco_facult_lo) or 1.0
        ins_inco_facult_hist = [0] * bins
        for ins_inco_facult_p in ins_inco_facult_points:
            ins_inco_facult_bi = min(bins - 1, int(((ins_inco_facult_p - ins_inco_facult_lo) / ins_inco_facult_span) * bins))
            ins_inco_facult_hist[ins_inco_facult_bi] += 1
        ins_inco_facult_tot = float(len(ins_inco_facult_points))
        ins_inco_facult_ent = -sum((c / ins_inco_facult_tot) * math.log2(c / ins_inco_facult_tot) for c in ins_inco_facult_hist if c > 0)
        return {
            "entity": "FacultyProfile",
            "bins": ins_inco_facult_hist,
            "entropy": round(ins_inco_facult_ent, 4),
        }

    def filter_faculty_profile_above_inco(self, min_teaching_load: float = 20.0) -> List[InstructorsIntegrationContractFacultyProfileRecord]:
        """Return FacultyProfile records in integration_contract where teaching_load_inco >= threshold."""
        return [r for r in self._ins_inco_facult_registry.values() if r.teaching_load_inco >= min_teaching_load]

    def export_faculty_profile_snapshot_inco(self) -> str:
        """Serialize FacultyProfile integration_contract registry state as JSON snapshot."""
        ins_inco_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_inco_stage,
                "teaching_load": r.teaching_load_inco,
                "score": r.compute_faculty_profile_score_inco(),
            }
            for r in self._ins_inco_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "integration_contract", "entity": "FacultyProfile", "rows": ins_inco_facult_rows}, indent=2)

@dataclass
class InstructorsIntegrationContractWorkloadQuotaRecord:
    """API Integration Contract record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_inco_stage: str = "ASSIGNED"
    eval_rating_inco: float = 7.3
    ins_inco_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "inco", "workload_quota"])
    ins_inco_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_inco(self, weight: float = 1.21) -> float:
        """Evaluate inco weighted eval_rating score for WorkloadQuota."""
        ins_inco_worklo_raw = (self.eval_rating_inco * weight) + 1.3
        ins_inco_worklo_clamped = max(6.0, min(123.0, ins_inco_worklo_raw))
        return round(ins_inco_worklo_clamped, 4)

    def validate_workload_quota_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota integration_contract invariants and eval_rating bounds [6.0, 123.0]."""
        ins_inco_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_inco_worklo_issues.append("INS-inco-02: missing workload_quota_id")
        if self.eval_rating_inco < 6.0 or self.eval_rating_inco > 123.0:
            ins_inco_worklo_issues.append(f"INS-inco-02: eval_rating={self.eval_rating_inco} outside [6.0, 123.0]")
        if self.instructors_inco_stage not in INS_INTEGRATION_CONTRACT_STATES:
            ins_inco_worklo_issues.append(f"INS-inco-02: invalid stage {self.instructors_inco_stage}")
        return len(ins_inco_worklo_issues) == 0, ins_inco_worklo_issues


class InstructorsIntegrationContractWorkloadQuotaProcessor:
    """API Integration Contract processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 123
    INS_WORKLOAD_QUOTA_FACTOR = 1.21

    def __init__(self):
        self._ins_inco_worklo_registry: Dict[str, InstructorsIntegrationContractWorkloadQuotaRecord] = {}
        self._ins_inco_worklo_audit: List[str] = []

    def upsert_workload_quota_inco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsIntegrationContractWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in integration_contract."""
        ins_inco_worklo_rec = InstructorsIntegrationContractWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_inco_stage=stage,
            eval_rating_inco=float(value),
        )
        self._ins_inco_worklo_registry[rec_id] = ins_inco_worklo_rec
        self._ins_inco_worklo_audit.append(f"INS:inco:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_inco_worklo_rec

    def evaluate_workload_quota_cohort(self, ins_inco_worklo_samples: List[float]) -> Dict[str, Any]:
        """Compute WorkloadQuota cohort dispersion and z-score outlier count."""
        if not ins_inco_worklo_samples:
            return {"entity": "WorkloadQuota", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        ins_inco_worklo_scaled = [round((v * self.INS_WORKLOAD_QUOTA_FACTOR) + 1.3, 4) for v in ins_inco_worklo_samples]
        ins_inco_worklo_n = len(ins_inco_worklo_scaled)
        ins_inco_worklo_mean = sum(ins_inco_worklo_scaled) / float(ins_inco_worklo_n)
        ins_inco_worklo_var = sum((x - ins_inco_worklo_mean) ** 2 for x in ins_inco_worklo_scaled) / float(ins_inco_worklo_n)
        ins_inco_worklo_std = math.sqrt(ins_inco_worklo_var) or 1e-6
        ins_inco_worklo_outliers = sum(1 for x in ins_inco_worklo_scaled if abs(x - ins_inco_worklo_mean) > 2.0 * ins_inco_worklo_std)
        return {
            "entity": "WorkloadQuota",
            "metric": "eval_rating",
            "count": ins_inco_worklo_n,
            "mean": round(ins_inco_worklo_mean, 4),
            "std_dev": round(ins_inco_worklo_std, 4),
            "outliers": ins_inco_worklo_outliers,
        }

    def filter_workload_quota_above_inco(self, min_eval_rating: float = 9.5) -> List[InstructorsIntegrationContractWorkloadQuotaRecord]:
        """Return WorkloadQuota records in integration_contract where eval_rating_inco >= threshold."""
        return [r for r in self._ins_inco_worklo_registry.values() if r.eval_rating_inco >= min_eval_rating]

    def export_workload_quota_snapshot_inco(self) -> str:
        """Serialize WorkloadQuota integration_contract registry state as JSON snapshot."""
        ins_inco_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_inco_stage,
                "eval_rating": r.eval_rating_inco,
                "score": r.compute_workload_quota_score_inco(),
            }
            for r in self._ins_inco_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "integration_contract", "entity": "WorkloadQuota", "rows": ins_inco_worklo_rows}, indent=2)

@dataclass
class InstructorsIntegrationContractOfficeSlotRecord:
    """API Integration Contract record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_inco_stage: str = "ACTIVE"
    response_hrs_inco: float = 19.8
    ins_inco_office_tags: List[str] = field(default_factory=lambda: ["INS", "inco", "office_slot"])
    ins_inco_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_inco(self, weight: float = 1.38) -> float:
        """Evaluate inco weighted response_hrs score for OfficeSlot."""
        ins_inco_office_raw = (self.response_hrs_inco * weight) + 2.8
        ins_inco_office_clamped = max(17.0, min(152.0, ins_inco_office_raw))
        return round(ins_inco_office_clamped, 4)

    def validate_office_slot_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot integration_contract invariants and response_hrs bounds [17.0, 152.0]."""
        ins_inco_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_inco_office_issues.append("INS-inco-03: missing office_slot_id")
        if self.response_hrs_inco < 17.0 or self.response_hrs_inco > 152.0:
            ins_inco_office_issues.append(f"INS-inco-03: response_hrs={self.response_hrs_inco} outside [17.0, 152.0]")
        if self.instructors_inco_stage not in INS_INTEGRATION_CONTRACT_STATES:
            ins_inco_office_issues.append(f"INS-inco-03: invalid stage {self.instructors_inco_stage}")
        return len(ins_inco_office_issues) == 0, ins_inco_office_issues


class InstructorsIntegrationContractOfficeSlotProcessor:
    """API Integration Contract processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 152
    INS_OFFICE_SLOT_FACTOR = 1.38

    def __init__(self):
        self._ins_inco_office_registry: Dict[str, InstructorsIntegrationContractOfficeSlotRecord] = {}
        self._ins_inco_office_audit: List[str] = []

    def upsert_office_slot_inco(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsIntegrationContractOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in integration_contract."""
        ins_inco_office_rec = InstructorsIntegrationContractOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_inco_stage=stage,
            response_hrs_inco=float(value),
        )
        self._ins_inco_office_registry[rec_id] = ins_inco_office_rec
        self._ins_inco_office_audit.append(f"INS:inco:OfficeSlot:{rec_id}={value:.2f}")
        return ins_inco_office_rec

    def smooth_office_slot_series(self, ins_inco_office_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over OfficeSlot response_hrs time series."""
        if not ins_inco_office_series:
            return {"entity": "OfficeSlot", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        ins_inco_office_ema = ins_inco_office_series[0] * self.INS_OFFICE_SLOT_FACTOR
        ins_inco_office_prev = ins_inco_office_ema
        for ins_inco_office_pt in ins_inco_office_series[1:]:
            ins_inco_office_prev = ins_inco_office_ema
            ins_inco_office_adj = (ins_inco_office_pt * self.INS_OFFICE_SLOT_FACTOR) + 2.8
            ins_inco_office_ema = (alpha * ins_inco_office_adj) + ((1.0 - alpha) * ins_inco_office_ema)
        return {
            "entity": "OfficeSlot",
            "metric": "response_hrs",
            "ema": round(ins_inco_office_ema, 4),
            "slope": round(ins_inco_office_ema - ins_inco_office_prev, 4),
        }

    def filter_office_slot_above_inco(self, min_response_hrs: float = 24.0) -> List[InstructorsIntegrationContractOfficeSlotRecord]:
        """Return OfficeSlot records in integration_contract where response_hrs_inco >= threshold."""
        return [r for r in self._ins_inco_office_registry.values() if r.response_hrs_inco >= min_response_hrs]

    def export_office_slot_snapshot_inco(self) -> str:
        """Serialize OfficeSlot integration_contract registry state as JSON snapshot."""
        ins_inco_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_inco_stage,
                "response_hrs": r.response_hrs_inco,
                "score": r.compute_office_slot_score_inco(),
            }
            for r in self._ins_inco_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "integration_contract", "entity": "OfficeSlot", "rows": ins_inco_office_rows}, indent=2)

@dataclass
class InstructorsIntegrationContractPeerEvalRecord:
    """API Integration Contract record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_inco_stage: str = "SABBATICAL"
    cohort_size_inco: float = 7.3
    ins_inco_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "inco", "peer_eval"])
    ins_inco_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_inco(self, weight: float = 1.55) -> float:
        """Evaluate inco weighted cohort_size score for PeerEval."""
        ins_inco_peer_e_raw = (self.cohort_size_inco * weight) + 4.3
        ins_inco_peer_e_clamped = max(3.0, min(181.0, ins_inco_peer_e_raw))
        return round(ins_inco_peer_e_clamped, 4)

    def validate_peer_eval_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval integration_contract invariants and cohort_size bounds [3.0, 181.0]."""
        ins_inco_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_inco_peer_e_issues.append("INS-inco-04: missing peer_eval_id")
        if self.cohort_size_inco < 3.0 or self.cohort_size_inco > 181.0:
            ins_inco_peer_e_issues.append(f"INS-inco-04: cohort_size={self.cohort_size_inco} outside [3.0, 181.0]")
        if self.instructors_inco_stage not in INS_INTEGRATION_CONTRACT_STATES:
            ins_inco_peer_e_issues.append(f"INS-inco-04: invalid stage {self.instructors_inco_stage}")
        return len(ins_inco_peer_e_issues) == 0, ins_inco_peer_e_issues


class InstructorsIntegrationContractPeerEvalProcessor:
    """API Integration Contract processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 181
    INS_PEER_EVAL_FACTOR = 1.55

    def __init__(self):
        self._ins_inco_peer_e_registry: Dict[str, InstructorsIntegrationContractPeerEvalRecord] = {}
        self._ins_inco_peer_e_audit: List[str] = []

    def upsert_peer_eval_inco(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsIntegrationContractPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in integration_contract."""
        ins_inco_peer_e_rec = InstructorsIntegrationContractPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_inco_stage=stage,
            cohort_size_inco=float(value),
        )
        self._ins_inco_peer_e_registry[rec_id] = ins_inco_peer_e_rec
        self._ins_inco_peer_e_audit.append(f"INS:inco:PeerEval:{rec_id}={value:.2f}")
        return ins_inco_peer_e_rec

    def quantiles_peer_eval_band(self, ins_inco_peer_e_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PeerEval cohort_size."""
        if not ins_inco_peer_e_values:
            return {"entity": "PeerEval", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_inco_peer_e_sorted = sorted(round(v * self.INS_PEER_EVAL_FACTOR + 4.3, 4) for v in ins_inco_peer_e_values)
        ins_inco_peer_e_k = len(ins_inco_peer_e_sorted) - 1
        ins_inco_peer_e_p25 = ins_inco_peer_e_sorted[int(0.25 * ins_inco_peer_e_k)]
        ins_inco_peer_e_p50 = ins_inco_peer_e_sorted[int(0.50 * ins_inco_peer_e_k)]
        ins_inco_peer_e_p90 = ins_inco_peer_e_sorted[int(0.90 * ins_inco_peer_e_k)]
        return {
            "entity": "PeerEval",
            "metric": "cohort_size",
            "p25": ins_inco_peer_e_p25,
            "p50": ins_inco_peer_e_p50,
            "p90": ins_inco_peer_e_p90,
        }

    def filter_peer_eval_above_inco(self, min_cohort_size: float = 13.5) -> List[InstructorsIntegrationContractPeerEvalRecord]:
        """Return PeerEval records in integration_contract where cohort_size_inco >= threshold."""
        return [r for r in self._ins_inco_peer_e_registry.values() if r.cohort_size_inco >= min_cohort_size]

    def export_peer_eval_snapshot_inco(self) -> str:
        """Serialize PeerEval integration_contract registry state as JSON snapshot."""
        ins_inco_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_inco_stage,
                "cohort_size": r.cohort_size_inco,
                "score": r.compute_peer_eval_score_inco(),
            }
            for r in self._ins_inco_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "integration_contract", "entity": "PeerEval", "rows": ins_inco_peer_e_rows}, indent=2)

@dataclass
class InstructorsIntegrationContractCourseLeadRecord:
    """API Integration Contract record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_inco_stage: str = "ONBOARDED"
    teaching_load_inco: float = 15.1
    ins_inco_course_tags: List[str] = field(default_factory=lambda: ["INS", "inco", "course_lead"])
    ins_inco_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_inco(self, weight: float = 1.72) -> float:
        """Evaluate inco weighted teaching_load score for CourseLead."""
        ins_inco_course_raw = (self.teaching_load_inco * weight) + 1.1
        ins_inco_course_clamped = max(14.0, min(60.0, ins_inco_course_raw))
        return round(ins_inco_course_clamped, 4)

    def validate_course_lead_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead integration_contract invariants and teaching_load bounds [14.0, 60.0]."""
        ins_inco_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_inco_course_issues.append("INS-inco-05: missing course_lead_id")
        if self.teaching_load_inco < 14.0 or self.teaching_load_inco > 60.0:
            ins_inco_course_issues.append(f"INS-inco-05: teaching_load={self.teaching_load_inco} outside [14.0, 60.0]")
        if self.instructors_inco_stage not in INS_INTEGRATION_CONTRACT_STATES:
            ins_inco_course_issues.append(f"INS-inco-05: invalid stage {self.instructors_inco_stage}")
        return len(ins_inco_course_issues) == 0, ins_inco_course_issues


class InstructorsIntegrationContractCourseLeadProcessor:
    """API Integration Contract processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 60
    INS_COURSE_LEAD_FACTOR = 1.72

    def __init__(self):
        self._ins_inco_course_registry: Dict[str, InstructorsIntegrationContractCourseLeadRecord] = {}
        self._ins_inco_course_audit: List[str] = []

    def upsert_course_lead_inco(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsIntegrationContractCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in integration_contract."""
        ins_inco_course_rec = InstructorsIntegrationContractCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_inco_stage=stage,
            teaching_load_inco=float(value),
        )
        self._ins_inco_course_registry[rec_id] = ins_inco_course_rec
        self._ins_inco_course_audit.append(f"INS:inco:CourseLead:{rec_id}={value:.2f}")
        return ins_inco_course_rec

    def audit_course_lead_drift(self, ins_inco_course_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CourseLead threshold drift and integrity digest."""
        ins_inco_course_breaches = [x for x in ins_inco_course_obs if x < 14.0 or x > 60.0]
        ins_inco_course_digest_src = f"INS:inco:CourseLead:{len(ins_inco_course_obs)}:{len(ins_inco_course_breaches)}"
        ins_inco_course_digest = hashlib.sha256(ins_inco_course_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_inco_course_ratio = round(len(ins_inco_course_breaches) / float(len(ins_inco_course_obs)), 4) if ins_inco_course_obs else 0.0
        return {
            "entity": "CourseLead",
            "total": len(ins_inco_course_obs),
            "breaches": len(ins_inco_course_breaches),
            "breach_ratio": ins_inco_course_ratio,
            "digest": ins_inco_course_digest,
        }

    def filter_course_lead_above_inco(self, min_teaching_load: float = 28.0) -> List[InstructorsIntegrationContractCourseLeadRecord]:
        """Return CourseLead records in integration_contract where teaching_load_inco >= threshold."""
        return [r for r in self._ins_inco_course_registry.values() if r.teaching_load_inco >= min_teaching_load]

    def export_course_lead_snapshot_inco(self) -> str:
        """Serialize CourseLead integration_contract registry state as JSON snapshot."""
        ins_inco_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_inco_stage,
                "teaching_load": r.teaching_load_inco,
                "score": r.compute_course_lead_score_inco(),
            }
            for r in self._ins_inco_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "integration_contract", "entity": "CourseLead", "rows": ins_inco_course_rows}, indent=2)

@dataclass
class InstructorsIntegrationContractCredentialRecordRecord:
    """API Integration Contract record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_inco_stage: str = "ASSIGNED"
    eval_rating_inco: float = 27.6
    ins_inco_creden_tags: List[str] = field(default_factory=lambda: ["INS", "inco", "credential_record"])
    ins_inco_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_inco(self, weight: float = 1.04) -> float:
        """Evaluate inco weighted eval_rating score for CredentialRecord."""
        ins_inco_creden_raw = (self.eval_rating_inco * weight) + 2.6
        ins_inco_creden_clamped = max(25.0, min(89.0, ins_inco_creden_raw))
        return round(ins_inco_creden_clamped, 4)

    def validate_credential_record_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord integration_contract invariants and eval_rating bounds [25.0, 89.0]."""
        ins_inco_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_inco_creden_issues.append("INS-inco-06: missing credential_record_id")
        if self.eval_rating_inco < 25.0 or self.eval_rating_inco > 89.0:
            ins_inco_creden_issues.append(f"INS-inco-06: eval_rating={self.eval_rating_inco} outside [25.0, 89.0]")
        if self.instructors_inco_stage not in INS_INTEGRATION_CONTRACT_STATES:
            ins_inco_creden_issues.append(f"INS-inco-06: invalid stage {self.instructors_inco_stage}")
        return len(ins_inco_creden_issues) == 0, ins_inco_creden_issues


class InstructorsIntegrationContractCredentialRecordProcessor:
    """API Integration Contract processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 89
    INS_CREDENTIAL_RECORD_FACTOR = 1.04

    def __init__(self):
        self._ins_inco_creden_registry: Dict[str, InstructorsIntegrationContractCredentialRecordRecord] = {}
        self._ins_inco_creden_audit: List[str] = []

    def upsert_credential_record_inco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsIntegrationContractCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in integration_contract."""
        ins_inco_creden_rec = InstructorsIntegrationContractCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_inco_stage=stage,
            eval_rating_inco=float(value),
        )
        self._ins_inco_creden_registry[rec_id] = ins_inco_creden_rec
        self._ins_inco_creden_audit.append(f"INS:inco:CredentialRecord:{rec_id}={value:.2f}")
        return ins_inco_creden_rec

    def entropy_credential_record_buckets(self, ins_inco_creden_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for CredentialRecord."""
        if not ins_inco_creden_points:
            return {"entity": "CredentialRecord", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        ins_inco_creden_lo, ins_inco_creden_hi = min(ins_inco_creden_points), max(ins_inco_creden_points)
        ins_inco_creden_span = (ins_inco_creden_hi - ins_inco_creden_lo) or 1.0
        ins_inco_creden_hist = [0] * bins
        for ins_inco_creden_p in ins_inco_creden_points:
            ins_inco_creden_bi = min(bins - 1, int(((ins_inco_creden_p - ins_inco_creden_lo) / ins_inco_creden_span) * bins))
            ins_inco_creden_hist[ins_inco_creden_bi] += 1
        ins_inco_creden_tot = float(len(ins_inco_creden_points))
        ins_inco_creden_ent = -sum((c / ins_inco_creden_tot) * math.log2(c / ins_inco_creden_tot) for c in ins_inco_creden_hist if c > 0)
        return {
            "entity": "CredentialRecord",
            "bins": ins_inco_creden_hist,
            "entropy": round(ins_inco_creden_ent, 4),
        }

    def filter_credential_record_above_inco(self, min_eval_rating: float = 42.5) -> List[InstructorsIntegrationContractCredentialRecordRecord]:
        """Return CredentialRecord records in integration_contract where eval_rating_inco >= threshold."""
        return [r for r in self._ins_inco_creden_registry.values() if r.eval_rating_inco >= min_eval_rating]

    def export_credential_record_snapshot_inco(self) -> str:
        """Serialize CredentialRecord integration_contract registry state as JSON snapshot."""
        ins_inco_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_inco_stage,
                "eval_rating": r.eval_rating_inco,
                "score": r.compute_credential_record_score_inco(),
            }
            for r in self._ins_inco_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "integration_contract", "entity": "CredentialRecord", "rows": ins_inco_creden_rows}, indent=2)
