"""Enterprise LMS Assignments: Transaction & Rollback Manager.

Domain Code: ASG | Module: assignments.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_TRANSACTION_MANAGER_VERSION = "2.6.1"
ASG_TRANSACTION_MANAGER_SEED = 121
ASG_TRANSACTION_MANAGER_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_TRANSACTION_MANAGER_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsTransactionManagerDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.46
    peer_variance: float = 1.05
    completion_ratio: float = 41.0
    rubric_score: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_transaction_manager_121"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_asg_map(self) -> Dict[str, Any]:
        """Convert HomeworkTask descriptor to canonical dictionary."""
        return {
            "assignments_uid": self.assignments_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "late_penalty": self.late_penalty,
            "peer_variance": self.peer_variance,
            "completion_ratio": self.completion_ratio,
            "rubric_score": self.rubric_score,
            "signature": self.signature_asg(),
        }

class AssignmentsTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Assignments (ASG)."""

    def __init__(self):
        self._assignments_locks: Dict[str, str] = {}
        self._assignments_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_homework_task_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on HomeworkTask resource_key for tx_id."""
        holder = self._assignments_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._assignments_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._assignments_journal)
        return True

    def record_rubric_mapping_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._assignments_journal.append((tx_id, key, dict(previous_state)))

    def rollback_rubric_mapping(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo RubricMapping mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._assignments_journal) > mark:
            j_tx, j_key, prev = self._assignments_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._assignments_locks.items() if v == tx_id]:
            del self._assignments_locks[rk]
        return reverted

@dataclass
class AssignmentsTransactionManagerHomeworkTaskRecord:
    """Transaction & Rollback Manager record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_trma_stage: str = "DRAFTED"
    late_penalty_trma: float = 25.4
    asg_trma_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "trma", "homework_task"])
    asg_trma_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_trma(self, weight: float = 1.36) -> float:
        """Evaluate trma weighted late_penalty score for HomeworkTask."""
        asg_trma_homewo_raw = (self.late_penalty_trma * weight) + 3.4
        asg_trma_homewo_clamped = max(22.0, min(171.0, asg_trma_homewo_raw))
        return round(asg_trma_homewo_clamped, 4)

    def validate_homework_task_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask transaction_manager invariants and late_penalty bounds [22.0, 171.0]."""
        asg_trma_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_trma_homewo_issues.append("ASG-trma-01: missing homework_task_id")
        if self.late_penalty_trma < 22.0 or self.late_penalty_trma > 171.0:
            asg_trma_homewo_issues.append(f"ASG-trma-01: late_penalty={self.late_penalty_trma} outside [22.0, 171.0]")
        if self.assignments_trma_stage not in ASG_TRANSACTION_MANAGER_STATES:
            asg_trma_homewo_issues.append(f"ASG-trma-01: invalid stage {self.assignments_trma_stage}")
        return len(asg_trma_homewo_issues) == 0, asg_trma_homewo_issues


class AssignmentsTransactionManagerHomeworkTaskProcessor:
    """Transaction & Rollback Manager processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 171
    ASG_HOMEWORK_TASK_FACTOR = 1.36

    def __init__(self):
        self._asg_trma_homewo_registry: Dict[str, AssignmentsTransactionManagerHomeworkTaskRecord] = {}
        self._asg_trma_homewo_audit: List[str] = []

    def upsert_homework_task_trma(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsTransactionManagerHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in transaction_manager."""
        asg_trma_homewo_rec = AssignmentsTransactionManagerHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_trma_stage=stage,
            late_penalty_trma=float(value),
        )
        self._asg_trma_homewo_registry[rec_id] = asg_trma_homewo_rec
        self._asg_trma_homewo_audit.append(f"ASG:trma:HomeworkTask:{rec_id}={value:.2f}")
        return asg_trma_homewo_rec

    def quantiles_homework_task_band(self, asg_trma_homewo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HomeworkTask late_penalty."""
        if not asg_trma_homewo_values:
            return {"entity": "HomeworkTask", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_trma_homewo_sorted = sorted(round(v * self.ASG_HOMEWORK_TASK_FACTOR + 3.4, 4) for v in asg_trma_homewo_values)
        asg_trma_homewo_k = len(asg_trma_homewo_sorted) - 1
        asg_trma_homewo_p25 = asg_trma_homewo_sorted[int(0.25 * asg_trma_homewo_k)]
        asg_trma_homewo_p50 = asg_trma_homewo_sorted[int(0.50 * asg_trma_homewo_k)]
        asg_trma_homewo_p90 = asg_trma_homewo_sorted[int(0.90 * asg_trma_homewo_k)]
        return {
            "entity": "HomeworkTask",
            "metric": "late_penalty",
            "p25": asg_trma_homewo_p25,
            "p50": asg_trma_homewo_p50,
            "p90": asg_trma_homewo_p90,
        }

    def filter_homework_task_above_trma(self, min_late_penalty: float = 22.0) -> List[AssignmentsTransactionManagerHomeworkTaskRecord]:
        """Return HomeworkTask records in transaction_manager where late_penalty_trma >= threshold."""
        return [r for r in self._asg_trma_homewo_registry.values() if r.late_penalty_trma >= min_late_penalty]

    def export_homework_task_snapshot_trma(self) -> str:
        """Serialize HomeworkTask transaction_manager registry state as JSON snapshot."""
        asg_trma_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_trma_stage,
                "late_penalty": r.late_penalty_trma,
                "score": r.compute_homework_task_score_trma(),
            }
            for r in self._asg_trma_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "transaction_manager", "entity": "HomeworkTask", "rows": asg_trma_homewo_rows}, indent=2)

@dataclass
class AssignmentsTransactionManagerRubricMappingRecord:
    """Transaction & Rollback Manager record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_trma_stage: str = "PUBLISHED"
    peer_variance_trma: float = 9.4
    asg_trma_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "trma", "rubric_mapping"])
    asg_trma_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_trma(self, weight: float = 1.53) -> float:
        """Evaluate trma weighted peer_variance score for RubricMapping."""
        asg_trma_rubric_raw = (self.peer_variance_trma * weight) + 1.4
        asg_trma_rubric_clamped = max(8.0, min(50.0, asg_trma_rubric_raw))
        return round(asg_trma_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping transaction_manager invariants and peer_variance bounds [8.0, 50.0]."""
        asg_trma_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_trma_rubric_issues.append("ASG-trma-02: missing rubric_mapping_id")
        if self.peer_variance_trma < 8.0 or self.peer_variance_trma > 50.0:
            asg_trma_rubric_issues.append(f"ASG-trma-02: peer_variance={self.peer_variance_trma} outside [8.0, 50.0]")
        if self.assignments_trma_stage not in ASG_TRANSACTION_MANAGER_STATES:
            asg_trma_rubric_issues.append(f"ASG-trma-02: invalid stage {self.assignments_trma_stage}")
        return len(asg_trma_rubric_issues) == 0, asg_trma_rubric_issues


class AssignmentsTransactionManagerRubricMappingProcessor:
    """Transaction & Rollback Manager processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 50
    ASG_RUBRIC_MAPPING_FACTOR = 1.53

    def __init__(self):
        self._asg_trma_rubric_registry: Dict[str, AssignmentsTransactionManagerRubricMappingRecord] = {}
        self._asg_trma_rubric_audit: List[str] = []

    def upsert_rubric_mapping_trma(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsTransactionManagerRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in transaction_manager."""
        asg_trma_rubric_rec = AssignmentsTransactionManagerRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_trma_stage=stage,
            peer_variance_trma=float(value),
        )
        self._asg_trma_rubric_registry[rec_id] = asg_trma_rubric_rec
        self._asg_trma_rubric_audit.append(f"ASG:trma:RubricMapping:{rec_id}={value:.2f}")
        return asg_trma_rubric_rec

    def audit_rubric_mapping_drift(self, asg_trma_rubric_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RubricMapping threshold drift and integrity digest."""
        asg_trma_rubric_breaches = [x for x in asg_trma_rubric_obs if x < 8.0 or x > 50.0]
        asg_trma_rubric_digest_src = f"ASG:trma:RubricMapping:{len(asg_trma_rubric_obs)}:{len(asg_trma_rubric_breaches)}"
        asg_trma_rubric_digest = hashlib.sha256(asg_trma_rubric_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_trma_rubric_ratio = round(len(asg_trma_rubric_breaches) / float(len(asg_trma_rubric_obs)), 4) if asg_trma_rubric_obs else 0.0
        return {
            "entity": "RubricMapping",
            "total": len(asg_trma_rubric_obs),
            "breaches": len(asg_trma_rubric_breaches),
            "breach_ratio": asg_trma_rubric_ratio,
            "digest": asg_trma_rubric_digest,
        }

    def filter_rubric_mapping_above_trma(self, min_peer_variance: float = 11.5) -> List[AssignmentsTransactionManagerRubricMappingRecord]:
        """Return RubricMapping records in transaction_manager where peer_variance_trma >= threshold."""
        return [r for r in self._asg_trma_rubric_registry.values() if r.peer_variance_trma >= min_peer_variance]

    def export_rubric_mapping_snapshot_trma(self) -> str:
        """Serialize RubricMapping transaction_manager registry state as JSON snapshot."""
        asg_trma_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_trma_stage,
                "peer_variance": r.peer_variance_trma,
                "score": r.compute_rubric_mapping_score_trma(),
            }
            for r in self._asg_trma_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "transaction_manager", "entity": "RubricMapping", "rows": asg_trma_rubric_rows}, indent=2)

@dataclass
class AssignmentsTransactionManagerPeerReviewSlotRecord:
    """Transaction & Rollback Manager record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_trma_stage: str = "REVIEWED"
    completion_ratio_trma: float = 23.1
    asg_trma_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "trma", "peer_review_slot"])
    asg_trma_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_trma(self, weight: float = 1.7) -> float:
        """Evaluate trma weighted completion_ratio score for PeerReviewSlot."""
        asg_trma_peer_r_raw = (self.completion_ratio_trma * weight) + 4.1
        asg_trma_peer_r_clamped = max(19.0, min(79.0, asg_trma_peer_r_raw))
        return round(asg_trma_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot transaction_manager invariants and completion_ratio bounds [19.0, 79.0]."""
        asg_trma_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_trma_peer_r_issues.append("ASG-trma-03: missing peer_review_slot_id")
        if self.completion_ratio_trma < 19.0 or self.completion_ratio_trma > 79.0:
            asg_trma_peer_r_issues.append(f"ASG-trma-03: completion_ratio={self.completion_ratio_trma} outside [19.0, 79.0]")
        if self.assignments_trma_stage not in ASG_TRANSACTION_MANAGER_STATES:
            asg_trma_peer_r_issues.append(f"ASG-trma-03: invalid stage {self.assignments_trma_stage}")
        return len(asg_trma_peer_r_issues) == 0, asg_trma_peer_r_issues


class AssignmentsTransactionManagerPeerReviewSlotProcessor:
    """Transaction & Rollback Manager processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 79
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.7

    def __init__(self):
        self._asg_trma_peer_r_registry: Dict[str, AssignmentsTransactionManagerPeerReviewSlotRecord] = {}
        self._asg_trma_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_trma(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsTransactionManagerPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in transaction_manager."""
        asg_trma_peer_r_rec = AssignmentsTransactionManagerPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_trma_stage=stage,
            completion_ratio_trma=float(value),
        )
        self._asg_trma_peer_r_registry[rec_id] = asg_trma_peer_r_rec
        self._asg_trma_peer_r_audit.append(f"ASG:trma:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_trma_peer_r_rec

    def entropy_peer_review_slot_buckets(self, asg_trma_peer_r_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for PeerReviewSlot."""
        if not asg_trma_peer_r_points:
            return {"entity": "PeerReviewSlot", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        asg_trma_peer_r_lo, asg_trma_peer_r_hi = min(asg_trma_peer_r_points), max(asg_trma_peer_r_points)
        asg_trma_peer_r_span = (asg_trma_peer_r_hi - asg_trma_peer_r_lo) or 1.0
        asg_trma_peer_r_hist = [0] * bins
        for asg_trma_peer_r_p in asg_trma_peer_r_points:
            asg_trma_peer_r_bi = min(bins - 1, int(((asg_trma_peer_r_p - asg_trma_peer_r_lo) / asg_trma_peer_r_span) * bins))
            asg_trma_peer_r_hist[asg_trma_peer_r_bi] += 1
        asg_trma_peer_r_tot = float(len(asg_trma_peer_r_points))
        asg_trma_peer_r_ent = -sum((c / asg_trma_peer_r_tot) * math.log2(c / asg_trma_peer_r_tot) for c in asg_trma_peer_r_hist if c > 0)
        return {
            "entity": "PeerReviewSlot",
            "bins": asg_trma_peer_r_hist,
            "entropy": round(asg_trma_peer_r_ent, 4),
        }

    def filter_peer_review_slot_above_trma(self, min_completion_ratio: float = 26.0) -> List[AssignmentsTransactionManagerPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in transaction_manager where completion_ratio_trma >= threshold."""
        return [r for r in self._asg_trma_peer_r_registry.values() if r.completion_ratio_trma >= min_completion_ratio]

    def export_peer_review_slot_snapshot_trma(self) -> str:
        """Serialize PeerReviewSlot transaction_manager registry state as JSON snapshot."""
        asg_trma_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_trma_stage,
                "completion_ratio": r.completion_ratio_trma,
                "score": r.compute_peer_review_slot_score_trma(),
            }
            for r in self._asg_trma_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "transaction_manager", "entity": "PeerReviewSlot", "rows": asg_trma_peer_r_rows}, indent=2)

@dataclass
class AssignmentsTransactionManagerPenaltyWindowRecord:
    """Transaction & Rollback Manager record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_trma_stage: str = "LOCKED"
    rubric_score_trma: float = 7.1
    asg_trma_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "trma", "penalty_window"])
    asg_trma_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_trma(self, weight: float = 1.02) -> float:
        """Evaluate trma weighted rubric_score score for PenaltyWindow."""
        asg_trma_penalt_raw = (self.rubric_score_trma * weight) + 2.1
        asg_trma_penalt_clamped = max(5.0, min(108.0, asg_trma_penalt_raw))
        return round(asg_trma_penalt_clamped, 4)

    def validate_penalty_window_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow transaction_manager invariants and rubric_score bounds [5.0, 108.0]."""
        asg_trma_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_trma_penalt_issues.append("ASG-trma-04: missing penalty_window_id")
        if self.rubric_score_trma < 5.0 or self.rubric_score_trma > 108.0:
            asg_trma_penalt_issues.append(f"ASG-trma-04: rubric_score={self.rubric_score_trma} outside [5.0, 108.0]")
        if self.assignments_trma_stage not in ASG_TRANSACTION_MANAGER_STATES:
            asg_trma_penalt_issues.append(f"ASG-trma-04: invalid stage {self.assignments_trma_stage}")
        return len(asg_trma_penalt_issues) == 0, asg_trma_penalt_issues


class AssignmentsTransactionManagerPenaltyWindowProcessor:
    """Transaction & Rollback Manager processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 108
    ASG_PENALTY_WINDOW_FACTOR = 1.02

    def __init__(self):
        self._asg_trma_penalt_registry: Dict[str, AssignmentsTransactionManagerPenaltyWindowRecord] = {}
        self._asg_trma_penalt_audit: List[str] = []

    def upsert_penalty_window_trma(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsTransactionManagerPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in transaction_manager."""
        asg_trma_penalt_rec = AssignmentsTransactionManagerPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_trma_stage=stage,
            rubric_score_trma=float(value),
        )
        self._asg_trma_penalt_registry[rec_id] = asg_trma_penalt_rec
        self._asg_trma_penalt_audit.append(f"ASG:trma:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_trma_penalt_rec

    def evaluate_penalty_window_cohort(self, asg_trma_penalt_samples: List[float]) -> Dict[str, Any]:
        """Compute PenaltyWindow cohort dispersion and z-score outlier count."""
        if not asg_trma_penalt_samples:
            return {"entity": "PenaltyWindow", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        asg_trma_penalt_scaled = [round((v * self.ASG_PENALTY_WINDOW_FACTOR) + 2.1, 4) for v in asg_trma_penalt_samples]
        asg_trma_penalt_n = len(asg_trma_penalt_scaled)
        asg_trma_penalt_mean = sum(asg_trma_penalt_scaled) / float(asg_trma_penalt_n)
        asg_trma_penalt_var = sum((x - asg_trma_penalt_mean) ** 2 for x in asg_trma_penalt_scaled) / float(asg_trma_penalt_n)
        asg_trma_penalt_std = math.sqrt(asg_trma_penalt_var) or 1e-6
        asg_trma_penalt_outliers = sum(1 for x in asg_trma_penalt_scaled if abs(x - asg_trma_penalt_mean) > 2.0 * asg_trma_penalt_std)
        return {
            "entity": "PenaltyWindow",
            "metric": "rubric_score",
            "count": asg_trma_penalt_n,
            "mean": round(asg_trma_penalt_mean, 4),
            "std_dev": round(asg_trma_penalt_std, 4),
            "outliers": asg_trma_penalt_outliers,
        }

    def filter_penalty_window_above_trma(self, min_rubric_score: float = 15.5) -> List[AssignmentsTransactionManagerPenaltyWindowRecord]:
        """Return PenaltyWindow records in transaction_manager where rubric_score_trma >= threshold."""
        return [r for r in self._asg_trma_penalt_registry.values() if r.rubric_score_trma >= min_rubric_score]

    def export_penalty_window_snapshot_trma(self) -> str:
        """Serialize PenaltyWindow transaction_manager registry state as JSON snapshot."""
        asg_trma_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_trma_stage,
                "rubric_score": r.rubric_score_trma,
                "score": r.compute_penalty_window_score_trma(),
            }
            for r in self._asg_trma_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "transaction_manager", "entity": "PenaltyWindow", "rows": asg_trma_penalt_rows}, indent=2)

@dataclass
class AssignmentsTransactionManagerSubmissionQuotaRecord:
    """Transaction & Rollback Manager record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_trma_stage: str = "DRAFTED"
    late_penalty_trma: float = 16.1
    asg_trma_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "trma", "submission_quota"])
    asg_trma_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_trma(self, weight: float = 1.19) -> float:
        """Evaluate trma weighted late_penalty score for SubmissionQuota."""
        asg_trma_submis_raw = (self.late_penalty_trma * weight) + 0.1
        asg_trma_submis_clamped = max(16.0, min(137.0, asg_trma_submis_raw))
        return round(asg_trma_submis_clamped, 4)

    def validate_submission_quota_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota transaction_manager invariants and late_penalty bounds [16.0, 137.0]."""
        asg_trma_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_trma_submis_issues.append("ASG-trma-05: missing submission_quota_id")
        if self.late_penalty_trma < 16.0 or self.late_penalty_trma > 137.0:
            asg_trma_submis_issues.append(f"ASG-trma-05: late_penalty={self.late_penalty_trma} outside [16.0, 137.0]")
        if self.assignments_trma_stage not in ASG_TRANSACTION_MANAGER_STATES:
            asg_trma_submis_issues.append(f"ASG-trma-05: invalid stage {self.assignments_trma_stage}")
        return len(asg_trma_submis_issues) == 0, asg_trma_submis_issues


class AssignmentsTransactionManagerSubmissionQuotaProcessor:
    """Transaction & Rollback Manager processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 137
    ASG_SUBMISSION_QUOTA_FACTOR = 1.19

    def __init__(self):
        self._asg_trma_submis_registry: Dict[str, AssignmentsTransactionManagerSubmissionQuotaRecord] = {}
        self._asg_trma_submis_audit: List[str] = []

    def upsert_submission_quota_trma(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsTransactionManagerSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in transaction_manager."""
        asg_trma_submis_rec = AssignmentsTransactionManagerSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_trma_stage=stage,
            late_penalty_trma=float(value),
        )
        self._asg_trma_submis_registry[rec_id] = asg_trma_submis_rec
        self._asg_trma_submis_audit.append(f"ASG:trma:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_trma_submis_rec

    def smooth_submission_quota_series(self, asg_trma_submis_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over SubmissionQuota late_penalty time series."""
        if not asg_trma_submis_series:
            return {"entity": "SubmissionQuota", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        asg_trma_submis_ema = asg_trma_submis_series[0] * self.ASG_SUBMISSION_QUOTA_FACTOR
        asg_trma_submis_prev = asg_trma_submis_ema
        for asg_trma_submis_pt in asg_trma_submis_series[1:]:
            asg_trma_submis_prev = asg_trma_submis_ema
            asg_trma_submis_adj = (asg_trma_submis_pt * self.ASG_SUBMISSION_QUOTA_FACTOR) + 0.1
            asg_trma_submis_ema = (alpha * asg_trma_submis_adj) + ((1.0 - alpha) * asg_trma_submis_ema)
        return {
            "entity": "SubmissionQuota",
            "metric": "late_penalty",
            "ema": round(asg_trma_submis_ema, 4),
            "slope": round(asg_trma_submis_ema - asg_trma_submis_prev, 4),
        }

    def filter_submission_quota_above_trma(self, min_late_penalty: float = 30.0) -> List[AssignmentsTransactionManagerSubmissionQuotaRecord]:
        """Return SubmissionQuota records in transaction_manager where late_penalty_trma >= threshold."""
        return [r for r in self._asg_trma_submis_registry.values() if r.late_penalty_trma >= min_late_penalty]

    def export_submission_quota_snapshot_trma(self) -> str:
        """Serialize SubmissionQuota transaction_manager registry state as JSON snapshot."""
        asg_trma_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_trma_stage,
                "late_penalty": r.late_penalty_trma,
                "score": r.compute_submission_quota_score_trma(),
            }
            for r in self._asg_trma_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "transaction_manager", "entity": "SubmissionQuota", "rows": asg_trma_submis_rows}, indent=2)

@dataclass
class AssignmentsTransactionManagerFeedbackNoteRecord:
    """Transaction & Rollback Manager record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_trma_stage: str = "PUBLISHED"
    peer_variance_trma: float = 4.8
    asg_trma_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "trma", "feedback_note"])
    asg_trma_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_trma(self, weight: float = 1.36) -> float:
        """Evaluate trma weighted peer_variance score for FeedbackNote."""
        asg_trma_feedba_raw = (self.peer_variance_trma * weight) + 2.8
        asg_trma_feedba_clamped = max(2.0, min(166.0, asg_trma_feedba_raw))
        return round(asg_trma_feedba_clamped, 4)

    def validate_feedback_note_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote transaction_manager invariants and peer_variance bounds [2.0, 166.0]."""
        asg_trma_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_trma_feedba_issues.append("ASG-trma-06: missing feedback_note_id")
        if self.peer_variance_trma < 2.0 or self.peer_variance_trma > 166.0:
            asg_trma_feedba_issues.append(f"ASG-trma-06: peer_variance={self.peer_variance_trma} outside [2.0, 166.0]")
        if self.assignments_trma_stage not in ASG_TRANSACTION_MANAGER_STATES:
            asg_trma_feedba_issues.append(f"ASG-trma-06: invalid stage {self.assignments_trma_stage}")
        return len(asg_trma_feedba_issues) == 0, asg_trma_feedba_issues


class AssignmentsTransactionManagerFeedbackNoteProcessor:
    """Transaction & Rollback Manager processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 166
    ASG_FEEDBACK_NOTE_FACTOR = 1.36

    def __init__(self):
        self._asg_trma_feedba_registry: Dict[str, AssignmentsTransactionManagerFeedbackNoteRecord] = {}
        self._asg_trma_feedba_audit: List[str] = []

    def upsert_feedback_note_trma(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsTransactionManagerFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in transaction_manager."""
        asg_trma_feedba_rec = AssignmentsTransactionManagerFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_trma_stage=stage,
            peer_variance_trma=float(value),
        )
        self._asg_trma_feedba_registry[rec_id] = asg_trma_feedba_rec
        self._asg_trma_feedba_audit.append(f"ASG:trma:FeedbackNote:{rec_id}={value:.2f}")
        return asg_trma_feedba_rec

    def quantiles_feedback_note_band(self, asg_trma_feedba_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FeedbackNote peer_variance."""
        if not asg_trma_feedba_values:
            return {"entity": "FeedbackNote", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_trma_feedba_sorted = sorted(round(v * self.ASG_FEEDBACK_NOTE_FACTOR + 2.8, 4) for v in asg_trma_feedba_values)
        asg_trma_feedba_k = len(asg_trma_feedba_sorted) - 1
        asg_trma_feedba_p25 = asg_trma_feedba_sorted[int(0.25 * asg_trma_feedba_k)]
        asg_trma_feedba_p50 = asg_trma_feedba_sorted[int(0.50 * asg_trma_feedba_k)]
        asg_trma_feedba_p90 = asg_trma_feedba_sorted[int(0.90 * asg_trma_feedba_k)]
        return {
            "entity": "FeedbackNote",
            "metric": "peer_variance",
            "p25": asg_trma_feedba_p25,
            "p50": asg_trma_feedba_p50,
            "p90": asg_trma_feedba_p90,
        }

    def filter_feedback_note_above_trma(self, min_peer_variance: float = 19.5) -> List[AssignmentsTransactionManagerFeedbackNoteRecord]:
        """Return FeedbackNote records in transaction_manager where peer_variance_trma >= threshold."""
        return [r for r in self._asg_trma_feedba_registry.values() if r.peer_variance_trma >= min_peer_variance]

    def export_feedback_note_snapshot_trma(self) -> str:
        """Serialize FeedbackNote transaction_manager registry state as JSON snapshot."""
        asg_trma_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_trma_stage,
                "peer_variance": r.peer_variance_trma,
                "score": r.compute_feedback_note_score_trma(),
            }
            for r in self._asg_trma_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "transaction_manager", "entity": "FeedbackNote", "rows": asg_trma_feedba_rows}, indent=2)
