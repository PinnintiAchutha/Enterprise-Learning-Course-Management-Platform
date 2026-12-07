"""Enterprise LMS Assignments: API Integration Contract.

Domain Code: ASG | Module: assignments.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_INTEGRATION_CONTRACT_VERSION = "2.6.0"
ASG_INTEGRATION_CONTRACT_SEED = 240
ASG_INTEGRATION_CONTRACT_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_INTEGRATION_CONTRACT_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsIntegrationContractDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.65
    peer_variance: float = 1.0
    completion_ratio: float = 70.0
    rubric_score: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_integration_contract_240"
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

class AssignmentsIntegrationContractService:
    """Specialized API Integration Contract controller for Assignments (ASG)."""

    def __init__(self, capacity: int = 340):
        self.capacity = capacity
        self._assignments_integration_contract_items: Dict[str, AssignmentsIntegrationContractDescriptor] = {}
        self._assignments_integration_contract_events: List[str] = []

    def register_homework_task_asg(self, item: AssignmentsIntegrationContractDescriptor) -> AssignmentsIntegrationContractDescriptor:
        """Register HomeworkTask descriptor inside Assignments integration_contract."""
        uid = item.assignments_uid
        self._assignments_integration_contract_items[uid] = item
        self._assignments_integration_contract_events.append(f"ASG:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_rubric_mapping_asg(self) -> Dict[str, Any]:
        """Summarize late_penalty and peer_variance across registered RubricMapping records."""
        items = list(self._assignments_integration_contract_items.values())
        if not items:
            return {"domain": "assignments", "archetype": "integration_contract", "count": 0, "late_penalty_avg": 0.0}
        avg_m0 = sum(getattr(it, "late_penalty", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peer_variance", 0.0) for it in items) / len(items)
        return {
            "domain": "assignments",
            "archetype": "integration_contract",
            "count": len(items),
            "late_penalty_avg": round(avg_m0, 4),
            "peer_variance_avg": round(avg_m1, 4),
        }

@dataclass
class AssignmentsIntegrationContractHomeworkTaskRecord:
    """API Integration Contract record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_inco_stage: str = "DRAFTED"
    late_penalty_inco: float = 17.5
    asg_inco_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "inco", "homework_task"])
    asg_inco_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_inco(self, weight: float = 1.7) -> float:
        """Evaluate inco weighted late_penalty score for HomeworkTask."""
        asg_inco_homewo_raw = (self.late_penalty_inco * weight) + 1.5
        asg_inco_homewo_clamped = max(16.0, min(140.0, asg_inco_homewo_raw))
        return round(asg_inco_homewo_clamped, 4)

    def validate_homework_task_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask integration_contract invariants and late_penalty bounds [16.0, 140.0]."""
        asg_inco_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_inco_homewo_issues.append("ASG-inco-01: missing homework_task_id")
        if self.late_penalty_inco < 16.0 or self.late_penalty_inco > 140.0:
            asg_inco_homewo_issues.append(f"ASG-inco-01: late_penalty={self.late_penalty_inco} outside [16.0, 140.0]")
        if self.assignments_inco_stage not in ASG_INTEGRATION_CONTRACT_STATES:
            asg_inco_homewo_issues.append(f"ASG-inco-01: invalid stage {self.assignments_inco_stage}")
        return len(asg_inco_homewo_issues) == 0, asg_inco_homewo_issues


class AssignmentsIntegrationContractHomeworkTaskProcessor:
    """API Integration Contract processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 140
    ASG_HOMEWORK_TASK_FACTOR = 1.7

    def __init__(self):
        self._asg_inco_homewo_registry: Dict[str, AssignmentsIntegrationContractHomeworkTaskRecord] = {}
        self._asg_inco_homewo_audit: List[str] = []

    def upsert_homework_task_inco(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsIntegrationContractHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in integration_contract."""
        asg_inco_homewo_rec = AssignmentsIntegrationContractHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_inco_stage=stage,
            late_penalty_inco=float(value),
        )
        self._asg_inco_homewo_registry[rec_id] = asg_inco_homewo_rec
        self._asg_inco_homewo_audit.append(f"ASG:inco:HomeworkTask:{rec_id}={value:.2f}")
        return asg_inco_homewo_rec

    def entropy_homework_task_buckets(self, asg_inco_homewo_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for HomeworkTask."""
        if not asg_inco_homewo_points:
            return {"entity": "HomeworkTask", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        asg_inco_homewo_lo, asg_inco_homewo_hi = min(asg_inco_homewo_points), max(asg_inco_homewo_points)
        asg_inco_homewo_span = (asg_inco_homewo_hi - asg_inco_homewo_lo) or 1.0
        asg_inco_homewo_hist = [0] * bins
        for asg_inco_homewo_p in asg_inco_homewo_points:
            asg_inco_homewo_bi = min(bins - 1, int(((asg_inco_homewo_p - asg_inco_homewo_lo) / asg_inco_homewo_span) * bins))
            asg_inco_homewo_hist[asg_inco_homewo_bi] += 1
        asg_inco_homewo_tot = float(len(asg_inco_homewo_points))
        asg_inco_homewo_ent = -sum((c / asg_inco_homewo_tot) * math.log2(c / asg_inco_homewo_tot) for c in asg_inco_homewo_hist if c > 0)
        return {
            "entity": "HomeworkTask",
            "bins": asg_inco_homewo_hist,
            "entropy": round(asg_inco_homewo_ent, 4),
        }

    def filter_homework_task_above_inco(self, min_late_penalty: float = 16.0) -> List[AssignmentsIntegrationContractHomeworkTaskRecord]:
        """Return HomeworkTask records in integration_contract where late_penalty_inco >= threshold."""
        return [r for r in self._asg_inco_homewo_registry.values() if r.late_penalty_inco >= min_late_penalty]

    def export_homework_task_snapshot_inco(self) -> str:
        """Serialize HomeworkTask integration_contract registry state as JSON snapshot."""
        asg_inco_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_inco_stage,
                "late_penalty": r.late_penalty_inco,
                "score": r.compute_homework_task_score_inco(),
            }
            for r in self._asg_inco_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "integration_contract", "entity": "HomeworkTask", "rows": asg_inco_homewo_rows}, indent=2)

@dataclass
class AssignmentsIntegrationContractRubricMappingRecord:
    """API Integration Contract record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_inco_stage: str = "PUBLISHED"
    peer_variance_inco: float = 4.0
    asg_inco_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "inco", "rubric_mapping"])
    asg_inco_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_inco(self, weight: float = 1.02) -> float:
        """Evaluate inco weighted peer_variance score for RubricMapping."""
        asg_inco_rubric_raw = (self.peer_variance_inco * weight) + 2.0
        asg_inco_rubric_clamped = max(2.0, min(169.0, asg_inco_rubric_raw))
        return round(asg_inco_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping integration_contract invariants and peer_variance bounds [2.0, 169.0]."""
        asg_inco_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_inco_rubric_issues.append("ASG-inco-02: missing rubric_mapping_id")
        if self.peer_variance_inco < 2.0 or self.peer_variance_inco > 169.0:
            asg_inco_rubric_issues.append(f"ASG-inco-02: peer_variance={self.peer_variance_inco} outside [2.0, 169.0]")
        if self.assignments_inco_stage not in ASG_INTEGRATION_CONTRACT_STATES:
            asg_inco_rubric_issues.append(f"ASG-inco-02: invalid stage {self.assignments_inco_stage}")
        return len(asg_inco_rubric_issues) == 0, asg_inco_rubric_issues


class AssignmentsIntegrationContractRubricMappingProcessor:
    """API Integration Contract processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 169
    ASG_RUBRIC_MAPPING_FACTOR = 1.02

    def __init__(self):
        self._asg_inco_rubric_registry: Dict[str, AssignmentsIntegrationContractRubricMappingRecord] = {}
        self._asg_inco_rubric_audit: List[str] = []

    def upsert_rubric_mapping_inco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsIntegrationContractRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in integration_contract."""
        asg_inco_rubric_rec = AssignmentsIntegrationContractRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_inco_stage=stage,
            peer_variance_inco=float(value),
        )
        self._asg_inco_rubric_registry[rec_id] = asg_inco_rubric_rec
        self._asg_inco_rubric_audit.append(f"ASG:inco:RubricMapping:{rec_id}={value:.2f}")
        return asg_inco_rubric_rec

    def evaluate_rubric_mapping_cohort(self, asg_inco_rubric_samples: List[float]) -> Dict[str, Any]:
        """Compute RubricMapping cohort dispersion and z-score outlier count."""
        if not asg_inco_rubric_samples:
            return {"entity": "RubricMapping", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        asg_inco_rubric_scaled = [round((v * self.ASG_RUBRIC_MAPPING_FACTOR) + 2.0, 4) for v in asg_inco_rubric_samples]
        asg_inco_rubric_n = len(asg_inco_rubric_scaled)
        asg_inco_rubric_mean = sum(asg_inco_rubric_scaled) / float(asg_inco_rubric_n)
        asg_inco_rubric_var = sum((x - asg_inco_rubric_mean) ** 2 for x in asg_inco_rubric_scaled) / float(asg_inco_rubric_n)
        asg_inco_rubric_std = math.sqrt(asg_inco_rubric_var) or 1e-6
        asg_inco_rubric_outliers = sum(1 for x in asg_inco_rubric_scaled if abs(x - asg_inco_rubric_mean) > 2.0 * asg_inco_rubric_std)
        return {
            "entity": "RubricMapping",
            "metric": "peer_variance",
            "count": asg_inco_rubric_n,
            "mean": round(asg_inco_rubric_mean, 4),
            "std_dev": round(asg_inco_rubric_std, 4),
            "outliers": asg_inco_rubric_outliers,
        }

    def filter_rubric_mapping_above_inco(self, min_peer_variance: float = 5.5) -> List[AssignmentsIntegrationContractRubricMappingRecord]:
        """Return RubricMapping records in integration_contract where peer_variance_inco >= threshold."""
        return [r for r in self._asg_inco_rubric_registry.values() if r.peer_variance_inco >= min_peer_variance]

    def export_rubric_mapping_snapshot_inco(self) -> str:
        """Serialize RubricMapping integration_contract registry state as JSON snapshot."""
        asg_inco_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_inco_stage,
                "peer_variance": r.peer_variance_inco,
                "score": r.compute_rubric_mapping_score_inco(),
            }
            for r in self._asg_inco_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "integration_contract", "entity": "RubricMapping", "rows": asg_inco_rubric_rows}, indent=2)

@dataclass
class AssignmentsIntegrationContractPeerReviewSlotRecord:
    """API Integration Contract record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_inco_stage: str = "REVIEWED"
    completion_ratio_inco: float = 15.5
    asg_inco_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "inco", "peer_review_slot"])
    asg_inco_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_inco(self, weight: float = 1.19) -> float:
        """Evaluate inco weighted completion_ratio score for PeerReviewSlot."""
        asg_inco_peer_r_raw = (self.completion_ratio_inco * weight) + 2.5
        asg_inco_peer_r_clamped = max(13.0, min(198.0, asg_inco_peer_r_raw))
        return round(asg_inco_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot integration_contract invariants and completion_ratio bounds [13.0, 198.0]."""
        asg_inco_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_inco_peer_r_issues.append("ASG-inco-03: missing peer_review_slot_id")
        if self.completion_ratio_inco < 13.0 or self.completion_ratio_inco > 198.0:
            asg_inco_peer_r_issues.append(f"ASG-inco-03: completion_ratio={self.completion_ratio_inco} outside [13.0, 198.0]")
        if self.assignments_inco_stage not in ASG_INTEGRATION_CONTRACT_STATES:
            asg_inco_peer_r_issues.append(f"ASG-inco-03: invalid stage {self.assignments_inco_stage}")
        return len(asg_inco_peer_r_issues) == 0, asg_inco_peer_r_issues


class AssignmentsIntegrationContractPeerReviewSlotProcessor:
    """API Integration Contract processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 198
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.19

    def __init__(self):
        self._asg_inco_peer_r_registry: Dict[str, AssignmentsIntegrationContractPeerReviewSlotRecord] = {}
        self._asg_inco_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_inco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsIntegrationContractPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in integration_contract."""
        asg_inco_peer_r_rec = AssignmentsIntegrationContractPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_inco_stage=stage,
            completion_ratio_inco=float(value),
        )
        self._asg_inco_peer_r_registry[rec_id] = asg_inco_peer_r_rec
        self._asg_inco_peer_r_audit.append(f"ASG:inco:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_inco_peer_r_rec

    def smooth_peer_review_slot_series(self, asg_inco_peer_r_series: List[float], alpha: float = 0.17) -> Dict[str, Any]:
        """Apply exponential smoothing over PeerReviewSlot completion_ratio time series."""
        if not asg_inco_peer_r_series:
            return {"entity": "PeerReviewSlot", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        asg_inco_peer_r_ema = asg_inco_peer_r_series[0] * self.ASG_PEER_REVIEW_SLOT_FACTOR
        asg_inco_peer_r_prev = asg_inco_peer_r_ema
        for asg_inco_peer_r_pt in asg_inco_peer_r_series[1:]:
            asg_inco_peer_r_prev = asg_inco_peer_r_ema
            asg_inco_peer_r_adj = (asg_inco_peer_r_pt * self.ASG_PEER_REVIEW_SLOT_FACTOR) + 2.5
            asg_inco_peer_r_ema = (alpha * asg_inco_peer_r_adj) + ((1.0 - alpha) * asg_inco_peer_r_ema)
        return {
            "entity": "PeerReviewSlot",
            "metric": "completion_ratio",
            "ema": round(asg_inco_peer_r_ema, 4),
            "slope": round(asg_inco_peer_r_ema - asg_inco_peer_r_prev, 4),
        }

    def filter_peer_review_slot_above_inco(self, min_completion_ratio: float = 20.0) -> List[AssignmentsIntegrationContractPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in integration_contract where completion_ratio_inco >= threshold."""
        return [r for r in self._asg_inco_peer_r_registry.values() if r.completion_ratio_inco >= min_completion_ratio]

    def export_peer_review_slot_snapshot_inco(self) -> str:
        """Serialize PeerReviewSlot integration_contract registry state as JSON snapshot."""
        asg_inco_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_inco_stage,
                "completion_ratio": r.completion_ratio_inco,
                "score": r.compute_peer_review_slot_score_inco(),
            }
            for r in self._asg_inco_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "integration_contract", "entity": "PeerReviewSlot", "rows": asg_inco_peer_r_rows}, indent=2)

@dataclass
class AssignmentsIntegrationContractPenaltyWindowRecord:
    """API Integration Contract record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_inco_stage: str = "LOCKED"
    rubric_score_inco: float = 27.0
    asg_inco_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "inco", "penalty_window"])
    asg_inco_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_inco(self, weight: float = 1.36) -> float:
        """Evaluate inco weighted rubric_score score for PenaltyWindow."""
        asg_inco_penalt_raw = (self.rubric_score_inco * weight) + 3.0
        asg_inco_penalt_clamped = max(24.0, min(77.0, asg_inco_penalt_raw))
        return round(asg_inco_penalt_clamped, 4)

    def validate_penalty_window_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow integration_contract invariants and rubric_score bounds [24.0, 77.0]."""
        asg_inco_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_inco_penalt_issues.append("ASG-inco-04: missing penalty_window_id")
        if self.rubric_score_inco < 24.0 or self.rubric_score_inco > 77.0:
            asg_inco_penalt_issues.append(f"ASG-inco-04: rubric_score={self.rubric_score_inco} outside [24.0, 77.0]")
        if self.assignments_inco_stage not in ASG_INTEGRATION_CONTRACT_STATES:
            asg_inco_penalt_issues.append(f"ASG-inco-04: invalid stage {self.assignments_inco_stage}")
        return len(asg_inco_penalt_issues) == 0, asg_inco_penalt_issues


class AssignmentsIntegrationContractPenaltyWindowProcessor:
    """API Integration Contract processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 77
    ASG_PENALTY_WINDOW_FACTOR = 1.36

    def __init__(self):
        self._asg_inco_penalt_registry: Dict[str, AssignmentsIntegrationContractPenaltyWindowRecord] = {}
        self._asg_inco_penalt_audit: List[str] = []

    def upsert_penalty_window_inco(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsIntegrationContractPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in integration_contract."""
        asg_inco_penalt_rec = AssignmentsIntegrationContractPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_inco_stage=stage,
            rubric_score_inco=float(value),
        )
        self._asg_inco_penalt_registry[rec_id] = asg_inco_penalt_rec
        self._asg_inco_penalt_audit.append(f"ASG:inco:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_inco_penalt_rec

    def quantiles_penalty_window_band(self, asg_inco_penalt_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PenaltyWindow rubric_score."""
        if not asg_inco_penalt_values:
            return {"entity": "PenaltyWindow", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_inco_penalt_sorted = sorted(round(v * self.ASG_PENALTY_WINDOW_FACTOR + 3.0, 4) for v in asg_inco_penalt_values)
        asg_inco_penalt_k = len(asg_inco_penalt_sorted) - 1
        asg_inco_penalt_p25 = asg_inco_penalt_sorted[int(0.25 * asg_inco_penalt_k)]
        asg_inco_penalt_p50 = asg_inco_penalt_sorted[int(0.50 * asg_inco_penalt_k)]
        asg_inco_penalt_p90 = asg_inco_penalt_sorted[int(0.90 * asg_inco_penalt_k)]
        return {
            "entity": "PenaltyWindow",
            "metric": "rubric_score",
            "p25": asg_inco_penalt_p25,
            "p50": asg_inco_penalt_p50,
            "p90": asg_inco_penalt_p90,
        }

    def filter_penalty_window_above_inco(self, min_rubric_score: float = 34.5) -> List[AssignmentsIntegrationContractPenaltyWindowRecord]:
        """Return PenaltyWindow records in integration_contract where rubric_score_inco >= threshold."""
        return [r for r in self._asg_inco_penalt_registry.values() if r.rubric_score_inco >= min_rubric_score]

    def export_penalty_window_snapshot_inco(self) -> str:
        """Serialize PenaltyWindow integration_contract registry state as JSON snapshot."""
        asg_inco_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_inco_stage,
                "rubric_score": r.rubric_score_inco,
                "score": r.compute_penalty_window_score_inco(),
            }
            for r in self._asg_inco_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "integration_contract", "entity": "PenaltyWindow", "rows": asg_inco_penalt_rows}, indent=2)

@dataclass
class AssignmentsIntegrationContractSubmissionQuotaRecord:
    """API Integration Contract record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_inco_stage: str = "DRAFTED"
    late_penalty_inco: float = 13.5
    asg_inco_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "inco", "submission_quota"])
    asg_inco_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_inco(self, weight: float = 1.53) -> float:
        """Evaluate inco weighted late_penalty score for SubmissionQuota."""
        asg_inco_submis_raw = (self.late_penalty_inco * weight) + 3.5
        asg_inco_submis_clamped = max(10.0, min(106.0, asg_inco_submis_raw))
        return round(asg_inco_submis_clamped, 4)

    def validate_submission_quota_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota integration_contract invariants and late_penalty bounds [10.0, 106.0]."""
        asg_inco_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_inco_submis_issues.append("ASG-inco-05: missing submission_quota_id")
        if self.late_penalty_inco < 10.0 or self.late_penalty_inco > 106.0:
            asg_inco_submis_issues.append(f"ASG-inco-05: late_penalty={self.late_penalty_inco} outside [10.0, 106.0]")
        if self.assignments_inco_stage not in ASG_INTEGRATION_CONTRACT_STATES:
            asg_inco_submis_issues.append(f"ASG-inco-05: invalid stage {self.assignments_inco_stage}")
        return len(asg_inco_submis_issues) == 0, asg_inco_submis_issues


class AssignmentsIntegrationContractSubmissionQuotaProcessor:
    """API Integration Contract processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 106
    ASG_SUBMISSION_QUOTA_FACTOR = 1.53

    def __init__(self):
        self._asg_inco_submis_registry: Dict[str, AssignmentsIntegrationContractSubmissionQuotaRecord] = {}
        self._asg_inco_submis_audit: List[str] = []

    def upsert_submission_quota_inco(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsIntegrationContractSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in integration_contract."""
        asg_inco_submis_rec = AssignmentsIntegrationContractSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_inco_stage=stage,
            late_penalty_inco=float(value),
        )
        self._asg_inco_submis_registry[rec_id] = asg_inco_submis_rec
        self._asg_inco_submis_audit.append(f"ASG:inco:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_inco_submis_rec

    def audit_submission_quota_drift(self, asg_inco_submis_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SubmissionQuota threshold drift and integrity digest."""
        asg_inco_submis_breaches = [x for x in asg_inco_submis_obs if x < 10.0 or x > 106.0]
        asg_inco_submis_digest_src = f"ASG:inco:SubmissionQuota:{len(asg_inco_submis_obs)}:{len(asg_inco_submis_breaches)}"
        asg_inco_submis_digest = hashlib.sha256(asg_inco_submis_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_inco_submis_ratio = round(len(asg_inco_submis_breaches) / float(len(asg_inco_submis_obs)), 4) if asg_inco_submis_obs else 0.0
        return {
            "entity": "SubmissionQuota",
            "total": len(asg_inco_submis_obs),
            "breaches": len(asg_inco_submis_breaches),
            "breach_ratio": asg_inco_submis_ratio,
            "digest": asg_inco_submis_digest,
        }

    def filter_submission_quota_above_inco(self, min_late_penalty: float = 24.0) -> List[AssignmentsIntegrationContractSubmissionQuotaRecord]:
        """Return SubmissionQuota records in integration_contract where late_penalty_inco >= threshold."""
        return [r for r in self._asg_inco_submis_registry.values() if r.late_penalty_inco >= min_late_penalty]

    def export_submission_quota_snapshot_inco(self) -> str:
        """Serialize SubmissionQuota integration_contract registry state as JSON snapshot."""
        asg_inco_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_inco_stage,
                "late_penalty": r.late_penalty_inco,
                "score": r.compute_submission_quota_score_inco(),
            }
            for r in self._asg_inco_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "integration_contract", "entity": "SubmissionQuota", "rows": asg_inco_submis_rows}, indent=2)

@dataclass
class AssignmentsIntegrationContractFeedbackNoteRecord:
    """API Integration Contract record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_inco_stage: str = "PUBLISHED"
    peer_variance_inco: float = 25.0
    asg_inco_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "inco", "feedback_note"])
    asg_inco_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_inco(self, weight: float = 1.7) -> float:
        """Evaluate inco weighted peer_variance score for FeedbackNote."""
        asg_inco_feedba_raw = (self.peer_variance_inco * weight) + 4.0
        asg_inco_feedba_clamped = max(21.0, min(135.0, asg_inco_feedba_raw))
        return round(asg_inco_feedba_clamped, 4)

    def validate_feedback_note_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote integration_contract invariants and peer_variance bounds [21.0, 135.0]."""
        asg_inco_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_inco_feedba_issues.append("ASG-inco-06: missing feedback_note_id")
        if self.peer_variance_inco < 21.0 or self.peer_variance_inco > 135.0:
            asg_inco_feedba_issues.append(f"ASG-inco-06: peer_variance={self.peer_variance_inco} outside [21.0, 135.0]")
        if self.assignments_inco_stage not in ASG_INTEGRATION_CONTRACT_STATES:
            asg_inco_feedba_issues.append(f"ASG-inco-06: invalid stage {self.assignments_inco_stage}")
        return len(asg_inco_feedba_issues) == 0, asg_inco_feedba_issues


class AssignmentsIntegrationContractFeedbackNoteProcessor:
    """API Integration Contract processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 135
    ASG_FEEDBACK_NOTE_FACTOR = 1.7

    def __init__(self):
        self._asg_inco_feedba_registry: Dict[str, AssignmentsIntegrationContractFeedbackNoteRecord] = {}
        self._asg_inco_feedba_audit: List[str] = []

    def upsert_feedback_note_inco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsIntegrationContractFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in integration_contract."""
        asg_inco_feedba_rec = AssignmentsIntegrationContractFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_inco_stage=stage,
            peer_variance_inco=float(value),
        )
        self._asg_inco_feedba_registry[rec_id] = asg_inco_feedba_rec
        self._asg_inco_feedba_audit.append(f"ASG:inco:FeedbackNote:{rec_id}={value:.2f}")
        return asg_inco_feedba_rec

    def entropy_feedback_note_buckets(self, asg_inco_feedba_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for FeedbackNote."""
        if not asg_inco_feedba_points:
            return {"entity": "FeedbackNote", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        asg_inco_feedba_lo, asg_inco_feedba_hi = min(asg_inco_feedba_points), max(asg_inco_feedba_points)
        asg_inco_feedba_span = (asg_inco_feedba_hi - asg_inco_feedba_lo) or 1.0
        asg_inco_feedba_hist = [0] * bins
        for asg_inco_feedba_p in asg_inco_feedba_points:
            asg_inco_feedba_bi = min(bins - 1, int(((asg_inco_feedba_p - asg_inco_feedba_lo) / asg_inco_feedba_span) * bins))
            asg_inco_feedba_hist[asg_inco_feedba_bi] += 1
        asg_inco_feedba_tot = float(len(asg_inco_feedba_points))
        asg_inco_feedba_ent = -sum((c / asg_inco_feedba_tot) * math.log2(c / asg_inco_feedba_tot) for c in asg_inco_feedba_hist if c > 0)
        return {
            "entity": "FeedbackNote",
            "bins": asg_inco_feedba_hist,
            "entropy": round(asg_inco_feedba_ent, 4),
        }

    def filter_feedback_note_above_inco(self, min_peer_variance: float = 38.5) -> List[AssignmentsIntegrationContractFeedbackNoteRecord]:
        """Return FeedbackNote records in integration_contract where peer_variance_inco >= threshold."""
        return [r for r in self._asg_inco_feedba_registry.values() if r.peer_variance_inco >= min_peer_variance]

    def export_feedback_note_snapshot_inco(self) -> str:
        """Serialize FeedbackNote integration_contract registry state as JSON snapshot."""
        asg_inco_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_inco_stage,
                "peer_variance": r.peer_variance_inco,
                "score": r.compute_feedback_note_score_inco(),
            }
            for r in self._asg_inco_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "integration_contract", "entity": "FeedbackNote", "rows": asg_inco_feedba_rows}, indent=2)
