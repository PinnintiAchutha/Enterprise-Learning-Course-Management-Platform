"""Enterprise LMS Instructors: Transaction & Rollback Manager.

Domain Code: INS | Module: instructors.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for FacultyProfile, WorkloadQuota, and OfficeSlot.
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

INS_TRANSACTION_MANAGER_VERSION = "2.6.5"
INS_TRANSACTION_MANAGER_SEED = 225
INS_TRANSACTION_MANAGER_STATES = ('ONBOARDED', 'ASSIGNED', 'ACTIVE', 'SABBATICAL')
INS_TRANSACTION_MANAGER_METRICS = ('teaching_load', 'eval_rating', 'response_hrs', 'cohort_size')


@dataclass
class InstructorsTransactionManagerDescriptor:
    """Typed descriptor for Instructors FacultyProfile (INS)."""
    instructors_uid: str = field(default_factory=lambda: f"INS-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "FacultyProfile"
    lifecycle_state: str = "ONBOARDED"
    teaching_load: float = 0.5
    eval_rating: float = 1.75
    response_hrs: float = 55.0
    cohort_size: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["instructors", "ins", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_ins(self) -> str:
        """Generate deterministic SHA-256 signature for FacultyProfile."""
        raw_str = f"{self.instructors_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.teaching_load:.4f}|ins_transaction_manager_225"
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

class InstructorsTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Instructors (INS)."""

    def __init__(self):
        self._instructors_locks: Dict[str, str] = {}
        self._instructors_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_faculty_profile_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on FacultyProfile resource_key for tx_id."""
        holder = self._instructors_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._instructors_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._instructors_journal)
        return True

    def record_workload_quota_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._instructors_journal.append((tx_id, key, dict(previous_state)))

    def rollback_workload_quota(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo WorkloadQuota mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._instructors_journal) > mark:
            j_tx, j_key, prev = self._instructors_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._instructors_locks.items() if v == tx_id]:
            del self._instructors_locks[rk]
        return reverted

@dataclass
class InstructorsTransactionManagerFacultyProfileRecord:
    """Transaction & Rollback Manager record for FacultyProfile in Instructors (INS)."""
    faculty_profile_id: str
    instructors_trma_stage: str = "ONBOARDED"
    teaching_load_trma: float = 2.7
    ins_trma_facult_tags: List[str] = field(default_factory=lambda: ["INS", "trma", "faculty_profile"])
    ins_trma_facult_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_faculty_profile_score_trma(self, weight: float = 1.55) -> float:
        """Evaluate trma weighted teaching_load score for FacultyProfile."""
        ins_trma_facult_raw = (self.teaching_load_trma * weight) + 1.7
        ins_trma_facult_clamped = max(1.0, min(125.0, ins_trma_facult_raw))
        return round(ins_trma_facult_clamped, 4)

    def validate_faculty_profile_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify FacultyProfile transaction_manager invariants and teaching_load bounds [1.0, 125.0]."""
        ins_trma_facult_issues: List[str] = []
        if not self.faculty_profile_id:
            ins_trma_facult_issues.append("INS-trma-01: missing faculty_profile_id")
        if self.teaching_load_trma < 1.0 or self.teaching_load_trma > 125.0:
            ins_trma_facult_issues.append(f"INS-trma-01: teaching_load={self.teaching_load_trma} outside [1.0, 125.0]")
        if self.instructors_trma_stage not in INS_TRANSACTION_MANAGER_STATES:
            ins_trma_facult_issues.append(f"INS-trma-01: invalid stage {self.instructors_trma_stage}")
        return len(ins_trma_facult_issues) == 0, ins_trma_facult_issues


class InstructorsTransactionManagerFacultyProfileProcessor:
    """Transaction & Rollback Manager processor for FacultyProfile within Instructors (INS)."""

    INS_FACULTY_PROFILE_LIMIT = 125
    INS_FACULTY_PROFILE_FACTOR = 1.55

    def __init__(self):
        self._ins_trma_facult_registry: Dict[str, InstructorsTransactionManagerFacultyProfileRecord] = {}
        self._ins_trma_facult_audit: List[str] = []

    def upsert_faculty_profile_trma(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsTransactionManagerFacultyProfileRecord:
        """Create or update FacultyProfile record with teaching_load in transaction_manager."""
        ins_trma_facult_rec = InstructorsTransactionManagerFacultyProfileRecord(
            faculty_profile_id=rec_id,
            instructors_trma_stage=stage,
            teaching_load_trma=float(value),
        )
        self._ins_trma_facult_registry[rec_id] = ins_trma_facult_rec
        self._ins_trma_facult_audit.append(f"INS:trma:FacultyProfile:{rec_id}={value:.2f}")
        return ins_trma_facult_rec

    def quantiles_faculty_profile_band(self, ins_trma_facult_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FacultyProfile teaching_load."""
        if not ins_trma_facult_values:
            return {"entity": "FacultyProfile", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_trma_facult_sorted = sorted(round(v * self.INS_FACULTY_PROFILE_FACTOR + 1.7, 4) for v in ins_trma_facult_values)
        ins_trma_facult_k = len(ins_trma_facult_sorted) - 1
        ins_trma_facult_p25 = ins_trma_facult_sorted[int(0.25 * ins_trma_facult_k)]
        ins_trma_facult_p50 = ins_trma_facult_sorted[int(0.50 * ins_trma_facult_k)]
        ins_trma_facult_p90 = ins_trma_facult_sorted[int(0.90 * ins_trma_facult_k)]
        return {
            "entity": "FacultyProfile",
            "metric": "teaching_load",
            "p25": ins_trma_facult_p25,
            "p50": ins_trma_facult_p50,
            "p90": ins_trma_facult_p90,
        }

    def filter_faculty_profile_above_trma(self, min_teaching_load: float = 1.0) -> List[InstructorsTransactionManagerFacultyProfileRecord]:
        """Return FacultyProfile records in transaction_manager where teaching_load_trma >= threshold."""
        return [r for r in self._ins_trma_facult_registry.values() if r.teaching_load_trma >= min_teaching_load]

    def export_faculty_profile_snapshot_trma(self) -> str:
        """Serialize FacultyProfile transaction_manager registry state as JSON snapshot."""
        ins_trma_facult_rows = [
            {
                "id": r.faculty_profile_id,
                "stage": r.instructors_trma_stage,
                "teaching_load": r.teaching_load_trma,
                "score": r.compute_faculty_profile_score_trma(),
            }
            for r in self._ins_trma_facult_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "transaction_manager", "entity": "FacultyProfile", "rows": ins_trma_facult_rows}, indent=2)

@dataclass
class InstructorsTransactionManagerWorkloadQuotaRecord:
    """Transaction & Rollback Manager record for WorkloadQuota in Instructors (INS)."""
    workload_quota_id: str
    instructors_trma_stage: str = "ASSIGNED"
    eval_rating_trma: float = 12.7
    ins_trma_worklo_tags: List[str] = field(default_factory=lambda: ["INS", "trma", "workload_quota"])
    ins_trma_worklo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_workload_quota_score_trma(self, weight: float = 1.72) -> float:
        """Evaluate trma weighted eval_rating score for WorkloadQuota."""
        ins_trma_worklo_raw = (self.eval_rating_trma * weight) + 0.7
        ins_trma_worklo_clamped = max(12.0, min(154.0, ins_trma_worklo_raw))
        return round(ins_trma_worklo_clamped, 4)

    def validate_workload_quota_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify WorkloadQuota transaction_manager invariants and eval_rating bounds [12.0, 154.0]."""
        ins_trma_worklo_issues: List[str] = []
        if not self.workload_quota_id:
            ins_trma_worklo_issues.append("INS-trma-02: missing workload_quota_id")
        if self.eval_rating_trma < 12.0 or self.eval_rating_trma > 154.0:
            ins_trma_worklo_issues.append(f"INS-trma-02: eval_rating={self.eval_rating_trma} outside [12.0, 154.0]")
        if self.instructors_trma_stage not in INS_TRANSACTION_MANAGER_STATES:
            ins_trma_worklo_issues.append(f"INS-trma-02: invalid stage {self.instructors_trma_stage}")
        return len(ins_trma_worklo_issues) == 0, ins_trma_worklo_issues


class InstructorsTransactionManagerWorkloadQuotaProcessor:
    """Transaction & Rollback Manager processor for WorkloadQuota within Instructors (INS)."""

    INS_WORKLOAD_QUOTA_LIMIT = 154
    INS_WORKLOAD_QUOTA_FACTOR = 1.72

    def __init__(self):
        self._ins_trma_worklo_registry: Dict[str, InstructorsTransactionManagerWorkloadQuotaRecord] = {}
        self._ins_trma_worklo_audit: List[str] = []

    def upsert_workload_quota_trma(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsTransactionManagerWorkloadQuotaRecord:
        """Create or update WorkloadQuota record with eval_rating in transaction_manager."""
        ins_trma_worklo_rec = InstructorsTransactionManagerWorkloadQuotaRecord(
            workload_quota_id=rec_id,
            instructors_trma_stage=stage,
            eval_rating_trma=float(value),
        )
        self._ins_trma_worklo_registry[rec_id] = ins_trma_worklo_rec
        self._ins_trma_worklo_audit.append(f"INS:trma:WorkloadQuota:{rec_id}={value:.2f}")
        return ins_trma_worklo_rec

    def audit_workload_quota_drift(self, ins_trma_worklo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WorkloadQuota threshold drift and integrity digest."""
        ins_trma_worklo_breaches = [x for x in ins_trma_worklo_obs if x < 12.0 or x > 154.0]
        ins_trma_worklo_digest_src = f"INS:trma:WorkloadQuota:{len(ins_trma_worklo_obs)}:{len(ins_trma_worklo_breaches)}"
        ins_trma_worklo_digest = hashlib.sha256(ins_trma_worklo_digest_src.encode("utf-8")).hexdigest()[:16]
        ins_trma_worklo_ratio = round(len(ins_trma_worklo_breaches) / float(len(ins_trma_worklo_obs)), 4) if ins_trma_worklo_obs else 0.0
        return {
            "entity": "WorkloadQuota",
            "total": len(ins_trma_worklo_obs),
            "breaches": len(ins_trma_worklo_breaches),
            "breach_ratio": ins_trma_worklo_ratio,
            "digest": ins_trma_worklo_digest,
        }

    def filter_workload_quota_above_trma(self, min_eval_rating: float = 15.5) -> List[InstructorsTransactionManagerWorkloadQuotaRecord]:
        """Return WorkloadQuota records in transaction_manager where eval_rating_trma >= threshold."""
        return [r for r in self._ins_trma_worklo_registry.values() if r.eval_rating_trma >= min_eval_rating]

    def export_workload_quota_snapshot_trma(self) -> str:
        """Serialize WorkloadQuota transaction_manager registry state as JSON snapshot."""
        ins_trma_worklo_rows = [
            {
                "id": r.workload_quota_id,
                "stage": r.instructors_trma_stage,
                "eval_rating": r.eval_rating_trma,
                "score": r.compute_workload_quota_score_trma(),
            }
            for r in self._ins_trma_worklo_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "transaction_manager", "entity": "WorkloadQuota", "rows": ins_trma_worklo_rows}, indent=2)

@dataclass
class InstructorsTransactionManagerOfficeSlotRecord:
    """Transaction & Rollback Manager record for OfficeSlot in Instructors (INS)."""
    office_slot_id: str
    instructors_trma_stage: str = "ACTIVE"
    response_hrs_trma: float = 27.4
    ins_trma_office_tags: List[str] = field(default_factory=lambda: ["INS", "trma", "office_slot"])
    ins_trma_office_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_office_slot_score_trma(self, weight: float = 1.04) -> float:
        """Evaluate trma weighted response_hrs score for OfficeSlot."""
        ins_trma_office_raw = (self.response_hrs_trma * weight) + 4.4
        ins_trma_office_clamped = max(23.0, min(183.0, ins_trma_office_raw))
        return round(ins_trma_office_clamped, 4)

    def validate_office_slot_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify OfficeSlot transaction_manager invariants and response_hrs bounds [23.0, 183.0]."""
        ins_trma_office_issues: List[str] = []
        if not self.office_slot_id:
            ins_trma_office_issues.append("INS-trma-03: missing office_slot_id")
        if self.response_hrs_trma < 23.0 or self.response_hrs_trma > 183.0:
            ins_trma_office_issues.append(f"INS-trma-03: response_hrs={self.response_hrs_trma} outside [23.0, 183.0]")
        if self.instructors_trma_stage not in INS_TRANSACTION_MANAGER_STATES:
            ins_trma_office_issues.append(f"INS-trma-03: invalid stage {self.instructors_trma_stage}")
        return len(ins_trma_office_issues) == 0, ins_trma_office_issues


class InstructorsTransactionManagerOfficeSlotProcessor:
    """Transaction & Rollback Manager processor for OfficeSlot within Instructors (INS)."""

    INS_OFFICE_SLOT_LIMIT = 183
    INS_OFFICE_SLOT_FACTOR = 1.04

    def __init__(self):
        self._ins_trma_office_registry: Dict[str, InstructorsTransactionManagerOfficeSlotRecord] = {}
        self._ins_trma_office_audit: List[str] = []

    def upsert_office_slot_trma(self, rec_id: str, value: float, stage: str = "ACTIVE") -> InstructorsTransactionManagerOfficeSlotRecord:
        """Create or update OfficeSlot record with response_hrs in transaction_manager."""
        ins_trma_office_rec = InstructorsTransactionManagerOfficeSlotRecord(
            office_slot_id=rec_id,
            instructors_trma_stage=stage,
            response_hrs_trma=float(value),
        )
        self._ins_trma_office_registry[rec_id] = ins_trma_office_rec
        self._ins_trma_office_audit.append(f"INS:trma:OfficeSlot:{rec_id}={value:.2f}")
        return ins_trma_office_rec

    def entropy_office_slot_buckets(self, ins_trma_office_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for OfficeSlot."""
        if not ins_trma_office_points:
            return {"entity": "OfficeSlot", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        ins_trma_office_lo, ins_trma_office_hi = min(ins_trma_office_points), max(ins_trma_office_points)
        ins_trma_office_span = (ins_trma_office_hi - ins_trma_office_lo) or 1.0
        ins_trma_office_hist = [0] * bins
        for ins_trma_office_p in ins_trma_office_points:
            ins_trma_office_bi = min(bins - 1, int(((ins_trma_office_p - ins_trma_office_lo) / ins_trma_office_span) * bins))
            ins_trma_office_hist[ins_trma_office_bi] += 1
        ins_trma_office_tot = float(len(ins_trma_office_points))
        ins_trma_office_ent = -sum((c / ins_trma_office_tot) * math.log2(c / ins_trma_office_tot) for c in ins_trma_office_hist if c > 0)
        return {
            "entity": "OfficeSlot",
            "bins": ins_trma_office_hist,
            "entropy": round(ins_trma_office_ent, 4),
        }

    def filter_office_slot_above_trma(self, min_response_hrs: float = 30.0) -> List[InstructorsTransactionManagerOfficeSlotRecord]:
        """Return OfficeSlot records in transaction_manager where response_hrs_trma >= threshold."""
        return [r for r in self._ins_trma_office_registry.values() if r.response_hrs_trma >= min_response_hrs]

    def export_office_slot_snapshot_trma(self) -> str:
        """Serialize OfficeSlot transaction_manager registry state as JSON snapshot."""
        ins_trma_office_rows = [
            {
                "id": r.office_slot_id,
                "stage": r.instructors_trma_stage,
                "response_hrs": r.response_hrs_trma,
                "score": r.compute_office_slot_score_trma(),
            }
            for r in self._ins_trma_office_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "transaction_manager", "entity": "OfficeSlot", "rows": ins_trma_office_rows}, indent=2)

@dataclass
class InstructorsTransactionManagerPeerEvalRecord:
    """Transaction & Rollback Manager record for PeerEval in Instructors (INS)."""
    peer_eval_id: str
    instructors_trma_stage: str = "SABBATICAL"
    cohort_size_trma: float = 12.4
    ins_trma_peer_e_tags: List[str] = field(default_factory=lambda: ["INS", "trma", "peer_eval"])
    ins_trma_peer_e_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_eval_score_trma(self, weight: float = 1.21) -> float:
        """Evaluate trma weighted cohort_size score for PeerEval."""
        ins_trma_peer_e_raw = (self.cohort_size_trma * weight) + 3.4
        ins_trma_peer_e_clamped = max(9.0, min(62.0, ins_trma_peer_e_raw))
        return round(ins_trma_peer_e_clamped, 4)

    def validate_peer_eval_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PeerEval transaction_manager invariants and cohort_size bounds [9.0, 62.0]."""
        ins_trma_peer_e_issues: List[str] = []
        if not self.peer_eval_id:
            ins_trma_peer_e_issues.append("INS-trma-04: missing peer_eval_id")
        if self.cohort_size_trma < 9.0 or self.cohort_size_trma > 62.0:
            ins_trma_peer_e_issues.append(f"INS-trma-04: cohort_size={self.cohort_size_trma} outside [9.0, 62.0]")
        if self.instructors_trma_stage not in INS_TRANSACTION_MANAGER_STATES:
            ins_trma_peer_e_issues.append(f"INS-trma-04: invalid stage {self.instructors_trma_stage}")
        return len(ins_trma_peer_e_issues) == 0, ins_trma_peer_e_issues


class InstructorsTransactionManagerPeerEvalProcessor:
    """Transaction & Rollback Manager processor for PeerEval within Instructors (INS)."""

    INS_PEER_EVAL_LIMIT = 62
    INS_PEER_EVAL_FACTOR = 1.21

    def __init__(self):
        self._ins_trma_peer_e_registry: Dict[str, InstructorsTransactionManagerPeerEvalRecord] = {}
        self._ins_trma_peer_e_audit: List[str] = []

    def upsert_peer_eval_trma(self, rec_id: str, value: float, stage: str = "SABBATICAL") -> InstructorsTransactionManagerPeerEvalRecord:
        """Create or update PeerEval record with cohort_size in transaction_manager."""
        ins_trma_peer_e_rec = InstructorsTransactionManagerPeerEvalRecord(
            peer_eval_id=rec_id,
            instructors_trma_stage=stage,
            cohort_size_trma=float(value),
        )
        self._ins_trma_peer_e_registry[rec_id] = ins_trma_peer_e_rec
        self._ins_trma_peer_e_audit.append(f"INS:trma:PeerEval:{rec_id}={value:.2f}")
        return ins_trma_peer_e_rec

    def evaluate_peer_eval_cohort(self, ins_trma_peer_e_samples: List[float]) -> Dict[str, Any]:
        """Compute PeerEval cohort dispersion and z-score outlier count."""
        if not ins_trma_peer_e_samples:
            return {"entity": "PeerEval", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        ins_trma_peer_e_scaled = [round((v * self.INS_PEER_EVAL_FACTOR) + 3.4, 4) for v in ins_trma_peer_e_samples]
        ins_trma_peer_e_n = len(ins_trma_peer_e_scaled)
        ins_trma_peer_e_mean = sum(ins_trma_peer_e_scaled) / float(ins_trma_peer_e_n)
        ins_trma_peer_e_var = sum((x - ins_trma_peer_e_mean) ** 2 for x in ins_trma_peer_e_scaled) / float(ins_trma_peer_e_n)
        ins_trma_peer_e_std = math.sqrt(ins_trma_peer_e_var) or 1e-6
        ins_trma_peer_e_outliers = sum(1 for x in ins_trma_peer_e_scaled if abs(x - ins_trma_peer_e_mean) > 2.0 * ins_trma_peer_e_std)
        return {
            "entity": "PeerEval",
            "metric": "cohort_size",
            "count": ins_trma_peer_e_n,
            "mean": round(ins_trma_peer_e_mean, 4),
            "std_dev": round(ins_trma_peer_e_std, 4),
            "outliers": ins_trma_peer_e_outliers,
        }

    def filter_peer_eval_above_trma(self, min_cohort_size: float = 19.5) -> List[InstructorsTransactionManagerPeerEvalRecord]:
        """Return PeerEval records in transaction_manager where cohort_size_trma >= threshold."""
        return [r for r in self._ins_trma_peer_e_registry.values() if r.cohort_size_trma >= min_cohort_size]

    def export_peer_eval_snapshot_trma(self) -> str:
        """Serialize PeerEval transaction_manager registry state as JSON snapshot."""
        ins_trma_peer_e_rows = [
            {
                "id": r.peer_eval_id,
                "stage": r.instructors_trma_stage,
                "cohort_size": r.cohort_size_trma,
                "score": r.compute_peer_eval_score_trma(),
            }
            for r in self._ins_trma_peer_e_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "transaction_manager", "entity": "PeerEval", "rows": ins_trma_peer_e_rows}, indent=2)

@dataclass
class InstructorsTransactionManagerCourseLeadRecord:
    """Transaction & Rollback Manager record for CourseLead in Instructors (INS)."""
    course_lead_id: str
    instructors_trma_stage: str = "ONBOARDED"
    teaching_load_trma: float = 22.4
    ins_trma_course_tags: List[str] = field(default_factory=lambda: ["INS", "trma", "course_lead"])
    ins_trma_course_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_course_lead_score_trma(self, weight: float = 1.38) -> float:
        """Evaluate trma weighted teaching_load score for CourseLead."""
        ins_trma_course_raw = (self.teaching_load_trma * weight) + 2.4
        ins_trma_course_clamped = max(20.0, min(91.0, ins_trma_course_raw))
        return round(ins_trma_course_clamped, 4)

    def validate_course_lead_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify CourseLead transaction_manager invariants and teaching_load bounds [20.0, 91.0]."""
        ins_trma_course_issues: List[str] = []
        if not self.course_lead_id:
            ins_trma_course_issues.append("INS-trma-05: missing course_lead_id")
        if self.teaching_load_trma < 20.0 or self.teaching_load_trma > 91.0:
            ins_trma_course_issues.append(f"INS-trma-05: teaching_load={self.teaching_load_trma} outside [20.0, 91.0]")
        if self.instructors_trma_stage not in INS_TRANSACTION_MANAGER_STATES:
            ins_trma_course_issues.append(f"INS-trma-05: invalid stage {self.instructors_trma_stage}")
        return len(ins_trma_course_issues) == 0, ins_trma_course_issues


class InstructorsTransactionManagerCourseLeadProcessor:
    """Transaction & Rollback Manager processor for CourseLead within Instructors (INS)."""

    INS_COURSE_LEAD_LIMIT = 91
    INS_COURSE_LEAD_FACTOR = 1.38

    def __init__(self):
        self._ins_trma_course_registry: Dict[str, InstructorsTransactionManagerCourseLeadRecord] = {}
        self._ins_trma_course_audit: List[str] = []

    def upsert_course_lead_trma(self, rec_id: str, value: float, stage: str = "ONBOARDED") -> InstructorsTransactionManagerCourseLeadRecord:
        """Create or update CourseLead record with teaching_load in transaction_manager."""
        ins_trma_course_rec = InstructorsTransactionManagerCourseLeadRecord(
            course_lead_id=rec_id,
            instructors_trma_stage=stage,
            teaching_load_trma=float(value),
        )
        self._ins_trma_course_registry[rec_id] = ins_trma_course_rec
        self._ins_trma_course_audit.append(f"INS:trma:CourseLead:{rec_id}={value:.2f}")
        return ins_trma_course_rec

    def smooth_course_lead_series(self, ins_trma_course_series: List[float], alpha: float = 0.64) -> Dict[str, Any]:
        """Apply exponential smoothing over CourseLead teaching_load time series."""
        if not ins_trma_course_series:
            return {"entity": "CourseLead", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        ins_trma_course_ema = ins_trma_course_series[0] * self.INS_COURSE_LEAD_FACTOR
        ins_trma_course_prev = ins_trma_course_ema
        for ins_trma_course_pt in ins_trma_course_series[1:]:
            ins_trma_course_prev = ins_trma_course_ema
            ins_trma_course_adj = (ins_trma_course_pt * self.INS_COURSE_LEAD_FACTOR) + 2.4
            ins_trma_course_ema = (alpha * ins_trma_course_adj) + ((1.0 - alpha) * ins_trma_course_ema)
        return {
            "entity": "CourseLead",
            "metric": "teaching_load",
            "ema": round(ins_trma_course_ema, 4),
            "slope": round(ins_trma_course_ema - ins_trma_course_prev, 4),
        }

    def filter_course_lead_above_trma(self, min_teaching_load: float = 34.0) -> List[InstructorsTransactionManagerCourseLeadRecord]:
        """Return CourseLead records in transaction_manager where teaching_load_trma >= threshold."""
        return [r for r in self._ins_trma_course_registry.values() if r.teaching_load_trma >= min_teaching_load]

    def export_course_lead_snapshot_trma(self) -> str:
        """Serialize CourseLead transaction_manager registry state as JSON snapshot."""
        ins_trma_course_rows = [
            {
                "id": r.course_lead_id,
                "stage": r.instructors_trma_stage,
                "teaching_load": r.teaching_load_trma,
                "score": r.compute_course_lead_score_trma(),
            }
            for r in self._ins_trma_course_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "transaction_manager", "entity": "CourseLead", "rows": ins_trma_course_rows}, indent=2)

@dataclass
class InstructorsTransactionManagerCredentialRecordRecord:
    """Transaction & Rollback Manager record for CredentialRecord in Instructors (INS)."""
    credential_record_id: str
    instructors_trma_stage: str = "ASSIGNED"
    eval_rating_trma: float = 7.4
    ins_trma_creden_tags: List[str] = field(default_factory=lambda: ["INS", "trma", "credential_record"])
    ins_trma_creden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_credential_record_score_trma(self, weight: float = 1.55) -> float:
        """Evaluate trma weighted eval_rating score for CredentialRecord."""
        ins_trma_creden_raw = (self.eval_rating_trma * weight) + 1.4
        ins_trma_creden_clamped = max(6.0, min(120.0, ins_trma_creden_raw))
        return round(ins_trma_creden_clamped, 4)

    def validate_credential_record_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify CredentialRecord transaction_manager invariants and eval_rating bounds [6.0, 120.0]."""
        ins_trma_creden_issues: List[str] = []
        if not self.credential_record_id:
            ins_trma_creden_issues.append("INS-trma-06: missing credential_record_id")
        if self.eval_rating_trma < 6.0 or self.eval_rating_trma > 120.0:
            ins_trma_creden_issues.append(f"INS-trma-06: eval_rating={self.eval_rating_trma} outside [6.0, 120.0]")
        if self.instructors_trma_stage not in INS_TRANSACTION_MANAGER_STATES:
            ins_trma_creden_issues.append(f"INS-trma-06: invalid stage {self.instructors_trma_stage}")
        return len(ins_trma_creden_issues) == 0, ins_trma_creden_issues


class InstructorsTransactionManagerCredentialRecordProcessor:
    """Transaction & Rollback Manager processor for CredentialRecord within Instructors (INS)."""

    INS_CREDENTIAL_RECORD_LIMIT = 120
    INS_CREDENTIAL_RECORD_FACTOR = 1.55

    def __init__(self):
        self._ins_trma_creden_registry: Dict[str, InstructorsTransactionManagerCredentialRecordRecord] = {}
        self._ins_trma_creden_audit: List[str] = []

    def upsert_credential_record_trma(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> InstructorsTransactionManagerCredentialRecordRecord:
        """Create or update CredentialRecord record with eval_rating in transaction_manager."""
        ins_trma_creden_rec = InstructorsTransactionManagerCredentialRecordRecord(
            credential_record_id=rec_id,
            instructors_trma_stage=stage,
            eval_rating_trma=float(value),
        )
        self._ins_trma_creden_registry[rec_id] = ins_trma_creden_rec
        self._ins_trma_creden_audit.append(f"INS:trma:CredentialRecord:{rec_id}={value:.2f}")
        return ins_trma_creden_rec

    def quantiles_credential_record_band(self, ins_trma_creden_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CredentialRecord eval_rating."""
        if not ins_trma_creden_values:
            return {"entity": "CredentialRecord", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        ins_trma_creden_sorted = sorted(round(v * self.INS_CREDENTIAL_RECORD_FACTOR + 1.4, 4) for v in ins_trma_creden_values)
        ins_trma_creden_k = len(ins_trma_creden_sorted) - 1
        ins_trma_creden_p25 = ins_trma_creden_sorted[int(0.25 * ins_trma_creden_k)]
        ins_trma_creden_p50 = ins_trma_creden_sorted[int(0.50 * ins_trma_creden_k)]
        ins_trma_creden_p90 = ins_trma_creden_sorted[int(0.90 * ins_trma_creden_k)]
        return {
            "entity": "CredentialRecord",
            "metric": "eval_rating",
            "p25": ins_trma_creden_p25,
            "p50": ins_trma_creden_p50,
            "p90": ins_trma_creden_p90,
        }

    def filter_credential_record_above_trma(self, min_eval_rating: float = 23.5) -> List[InstructorsTransactionManagerCredentialRecordRecord]:
        """Return CredentialRecord records in transaction_manager where eval_rating_trma >= threshold."""
        return [r for r in self._ins_trma_creden_registry.values() if r.eval_rating_trma >= min_eval_rating]

    def export_credential_record_snapshot_trma(self) -> str:
        """Serialize CredentialRecord transaction_manager registry state as JSON snapshot."""
        ins_trma_creden_rows = [
            {
                "id": r.credential_record_id,
                "stage": r.instructors_trma_stage,
                "eval_rating": r.eval_rating_trma,
                "score": r.compute_credential_record_score_trma(),
            }
            for r in self._ins_trma_creden_registry.values()
        ]
        return json.dumps({"domain": "instructors", "module": "transaction_manager", "entity": "CredentialRecord", "rows": ins_trma_creden_rows}, indent=2)
