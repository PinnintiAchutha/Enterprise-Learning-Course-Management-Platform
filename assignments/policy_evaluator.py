"""Enterprise LMS Assignments: Institutional Policy Evaluator.

Domain Code: ASG | Module: assignments.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_POLICY_EVALUATOR_VERSION = "2.6.4"
ASG_POLICY_EVALUATOR_SEED = 184
ASG_POLICY_EVALUATOR_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_POLICY_EVALUATOR_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsPolicyEvaluatorDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.59
    peer_variance: float = 1.2
    completion_ratio: float = 14.0
    rubric_score: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_policy_evaluator_184"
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

class AssignmentsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Assignments (ASG)."""

    def __init__(self, capacity: int = 284):
        self.capacity = capacity
        self._assignments_policy_evaluator_items: Dict[str, AssignmentsPolicyEvaluatorDescriptor] = {}
        self._assignments_policy_evaluator_events: List[str] = []

    def register_homework_task_asg(self, item: AssignmentsPolicyEvaluatorDescriptor) -> AssignmentsPolicyEvaluatorDescriptor:
        """Register HomeworkTask descriptor inside Assignments policy_evaluator."""
        uid = item.assignments_uid
        self._assignments_policy_evaluator_items[uid] = item
        self._assignments_policy_evaluator_events.append(f"ASG:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_rubric_mapping_asg(self) -> Dict[str, Any]:
        """Summarize late_penalty and peer_variance across registered RubricMapping records."""
        items = list(self._assignments_policy_evaluator_items.values())
        if not items:
            return {"domain": "assignments", "archetype": "policy_evaluator", "count": 0, "late_penalty_avg": 0.0}
        avg_m0 = sum(getattr(it, "late_penalty", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peer_variance", 0.0) for it in items) / len(items)
        return {
            "domain": "assignments",
            "archetype": "policy_evaluator",
            "count": len(items),
            "late_penalty_avg": round(avg_m0, 4),
            "peer_variance_avg": round(avg_m1, 4),
        }

@dataclass
class AssignmentsPolicyEvaluatorHomeworkTaskRecord:
    """Institutional Policy Evaluator record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_poev_stage: str = "DRAFTED"
    late_penalty_poev: float = 13.5
    asg_poev_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "poev", "homework_task"])
    asg_poev_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_poev(self, weight: float = 1.14) -> float:
        """Evaluate poev weighted late_penalty score for HomeworkTask."""
        asg_poev_homewo_raw = (self.late_penalty_poev * weight) + 3.5
        asg_poev_homewo_clamped = max(10.0, min(84.0, asg_poev_homewo_raw))
        return round(asg_poev_homewo_clamped, 4)

    def validate_homework_task_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask policy_evaluator invariants and late_penalty bounds [10.0, 84.0]."""
        asg_poev_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_poev_homewo_issues.append("ASG-poev-01: missing homework_task_id")
        if self.late_penalty_poev < 10.0 or self.late_penalty_poev > 84.0:
            asg_poev_homewo_issues.append(f"ASG-poev-01: late_penalty={self.late_penalty_poev} outside [10.0, 84.0]")
        if self.assignments_poev_stage not in ASG_POLICY_EVALUATOR_STATES:
            asg_poev_homewo_issues.append(f"ASG-poev-01: invalid stage {self.assignments_poev_stage}")
        return len(asg_poev_homewo_issues) == 0, asg_poev_homewo_issues


class AssignmentsPolicyEvaluatorHomeworkTaskProcessor:
    """Institutional Policy Evaluator processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 84
    ASG_HOMEWORK_TASK_FACTOR = 1.14

    def __init__(self):
        self._asg_poev_homewo_registry: Dict[str, AssignmentsPolicyEvaluatorHomeworkTaskRecord] = {}
        self._asg_poev_homewo_audit: List[str] = []

    def upsert_homework_task_poev(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsPolicyEvaluatorHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in policy_evaluator."""
        asg_poev_homewo_rec = AssignmentsPolicyEvaluatorHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_poev_stage=stage,
            late_penalty_poev=float(value),
        )
        self._asg_poev_homewo_registry[rec_id] = asg_poev_homewo_rec
        self._asg_poev_homewo_audit.append(f"ASG:poev:HomeworkTask:{rec_id}={value:.2f}")
        return asg_poev_homewo_rec

    def smooth_homework_task_series(self, asg_poev_homewo_series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over HomeworkTask late_penalty time series."""
        if not asg_poev_homewo_series:
            return {"entity": "HomeworkTask", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        asg_poev_homewo_ema = asg_poev_homewo_series[0] * self.ASG_HOMEWORK_TASK_FACTOR
        asg_poev_homewo_prev = asg_poev_homewo_ema
        for asg_poev_homewo_pt in asg_poev_homewo_series[1:]:
            asg_poev_homewo_prev = asg_poev_homewo_ema
            asg_poev_homewo_adj = (asg_poev_homewo_pt * self.ASG_HOMEWORK_TASK_FACTOR) + 3.5
            asg_poev_homewo_ema = (alpha * asg_poev_homewo_adj) + ((1.0 - alpha) * asg_poev_homewo_ema)
        return {
            "entity": "HomeworkTask",
            "metric": "late_penalty",
            "ema": round(asg_poev_homewo_ema, 4),
            "slope": round(asg_poev_homewo_ema - asg_poev_homewo_prev, 4),
        }

    def filter_homework_task_above_poev(self, min_late_penalty: float = 10.0) -> List[AssignmentsPolicyEvaluatorHomeworkTaskRecord]:
        """Return HomeworkTask records in policy_evaluator where late_penalty_poev >= threshold."""
        return [r for r in self._asg_poev_homewo_registry.values() if r.late_penalty_poev >= min_late_penalty]

    def export_homework_task_snapshot_poev(self) -> str:
        """Serialize HomeworkTask policy_evaluator registry state as JSON snapshot."""
        asg_poev_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_poev_stage,
                "late_penalty": r.late_penalty_poev,
                "score": r.compute_homework_task_score_poev(),
            }
            for r in self._asg_poev_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "policy_evaluator", "entity": "HomeworkTask", "rows": asg_poev_homewo_rows}, indent=2)

@dataclass
class AssignmentsPolicyEvaluatorRubricMappingRecord:
    """Institutional Policy Evaluator record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_poev_stage: str = "PUBLISHED"
    peer_variance_poev: float = 24.1
    asg_poev_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "poev", "rubric_mapping"])
    asg_poev_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_poev(self, weight: float = 1.31) -> float:
        """Evaluate poev weighted peer_variance score for RubricMapping."""
        asg_poev_rubric_raw = (self.peer_variance_poev * weight) + 3.1
        asg_poev_rubric_clamped = max(21.0, min(113.0, asg_poev_rubric_raw))
        return round(asg_poev_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping policy_evaluator invariants and peer_variance bounds [21.0, 113.0]."""
        asg_poev_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_poev_rubric_issues.append("ASG-poev-02: missing rubric_mapping_id")
        if self.peer_variance_poev < 21.0 or self.peer_variance_poev > 113.0:
            asg_poev_rubric_issues.append(f"ASG-poev-02: peer_variance={self.peer_variance_poev} outside [21.0, 113.0]")
        if self.assignments_poev_stage not in ASG_POLICY_EVALUATOR_STATES:
            asg_poev_rubric_issues.append(f"ASG-poev-02: invalid stage {self.assignments_poev_stage}")
        return len(asg_poev_rubric_issues) == 0, asg_poev_rubric_issues


class AssignmentsPolicyEvaluatorRubricMappingProcessor:
    """Institutional Policy Evaluator processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 113
    ASG_RUBRIC_MAPPING_FACTOR = 1.31

    def __init__(self):
        self._asg_poev_rubric_registry: Dict[str, AssignmentsPolicyEvaluatorRubricMappingRecord] = {}
        self._asg_poev_rubric_audit: List[str] = []

    def upsert_rubric_mapping_poev(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsPolicyEvaluatorRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in policy_evaluator."""
        asg_poev_rubric_rec = AssignmentsPolicyEvaluatorRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_poev_stage=stage,
            peer_variance_poev=float(value),
        )
        self._asg_poev_rubric_registry[rec_id] = asg_poev_rubric_rec
        self._asg_poev_rubric_audit.append(f"ASG:poev:RubricMapping:{rec_id}={value:.2f}")
        return asg_poev_rubric_rec

    def quantiles_rubric_mapping_band(self, asg_poev_rubric_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RubricMapping peer_variance."""
        if not asg_poev_rubric_values:
            return {"entity": "RubricMapping", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_poev_rubric_sorted = sorted(round(v * self.ASG_RUBRIC_MAPPING_FACTOR + 3.1, 4) for v in asg_poev_rubric_values)
        asg_poev_rubric_k = len(asg_poev_rubric_sorted) - 1
        asg_poev_rubric_p25 = asg_poev_rubric_sorted[int(0.25 * asg_poev_rubric_k)]
        asg_poev_rubric_p50 = asg_poev_rubric_sorted[int(0.50 * asg_poev_rubric_k)]
        asg_poev_rubric_p90 = asg_poev_rubric_sorted[int(0.90 * asg_poev_rubric_k)]
        return {
            "entity": "RubricMapping",
            "metric": "peer_variance",
            "p25": asg_poev_rubric_p25,
            "p50": asg_poev_rubric_p50,
            "p90": asg_poev_rubric_p90,
        }

    def filter_rubric_mapping_above_poev(self, min_peer_variance: float = 24.5) -> List[AssignmentsPolicyEvaluatorRubricMappingRecord]:
        """Return RubricMapping records in policy_evaluator where peer_variance_poev >= threshold."""
        return [r for r in self._asg_poev_rubric_registry.values() if r.peer_variance_poev >= min_peer_variance]

    def export_rubric_mapping_snapshot_poev(self) -> str:
        """Serialize RubricMapping policy_evaluator registry state as JSON snapshot."""
        asg_poev_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_poev_stage,
                "peer_variance": r.peer_variance_poev,
                "score": r.compute_rubric_mapping_score_poev(),
            }
            for r in self._asg_poev_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "policy_evaluator", "entity": "RubricMapping", "rows": asg_poev_rubric_rows}, indent=2)

@dataclass
class AssignmentsPolicyEvaluatorPeerReviewSlotRecord:
    """Institutional Policy Evaluator record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_poev_stage: str = "REVIEWED"
    completion_ratio_poev: float = 9.7
    asg_poev_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "poev", "peer_review_slot"])
    asg_poev_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_poev(self, weight: float = 1.48) -> float:
        """Evaluate poev weighted completion_ratio score for PeerReviewSlot."""
        asg_poev_peer_r_raw = (self.completion_ratio_poev * weight) + 2.7
        asg_poev_peer_r_clamped = max(7.0, min(142.0, asg_poev_peer_r_raw))
        return round(asg_poev_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot policy_evaluator invariants and completion_ratio bounds [7.0, 142.0]."""
        asg_poev_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_poev_peer_r_issues.append("ASG-poev-03: missing peer_review_slot_id")
        if self.completion_ratio_poev < 7.0 or self.completion_ratio_poev > 142.0:
            asg_poev_peer_r_issues.append(f"ASG-poev-03: completion_ratio={self.completion_ratio_poev} outside [7.0, 142.0]")
        if self.assignments_poev_stage not in ASG_POLICY_EVALUATOR_STATES:
            asg_poev_peer_r_issues.append(f"ASG-poev-03: invalid stage {self.assignments_poev_stage}")
        return len(asg_poev_peer_r_issues) == 0, asg_poev_peer_r_issues


class AssignmentsPolicyEvaluatorPeerReviewSlotProcessor:
    """Institutional Policy Evaluator processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 142
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.48

    def __init__(self):
        self._asg_poev_peer_r_registry: Dict[str, AssignmentsPolicyEvaluatorPeerReviewSlotRecord] = {}
        self._asg_poev_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_poev(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsPolicyEvaluatorPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in policy_evaluator."""
        asg_poev_peer_r_rec = AssignmentsPolicyEvaluatorPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_poev_stage=stage,
            completion_ratio_poev=float(value),
        )
        self._asg_poev_peer_r_registry[rec_id] = asg_poev_peer_r_rec
        self._asg_poev_peer_r_audit.append(f"ASG:poev:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_poev_peer_r_rec

    def audit_peer_review_slot_drift(self, asg_poev_peer_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PeerReviewSlot threshold drift and integrity digest."""
        asg_poev_peer_r_breaches = [x for x in asg_poev_peer_r_obs if x < 7.0 or x > 142.0]
        asg_poev_peer_r_digest_src = f"ASG:poev:PeerReviewSlot:{len(asg_poev_peer_r_obs)}:{len(asg_poev_peer_r_breaches)}"
        asg_poev_peer_r_digest = hashlib.sha256(asg_poev_peer_r_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_poev_peer_r_ratio = round(len(asg_poev_peer_r_breaches) / float(len(asg_poev_peer_r_obs)), 4) if asg_poev_peer_r_obs else 0.0
        return {
            "entity": "PeerReviewSlot",
            "total": len(asg_poev_peer_r_obs),
            "breaches": len(asg_poev_peer_r_breaches),
            "breach_ratio": asg_poev_peer_r_ratio,
            "digest": asg_poev_peer_r_digest,
        }

    def filter_peer_review_slot_above_poev(self, min_completion_ratio: float = 14.0) -> List[AssignmentsPolicyEvaluatorPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in policy_evaluator where completion_ratio_poev >= threshold."""
        return [r for r in self._asg_poev_peer_r_registry.values() if r.completion_ratio_poev >= min_completion_ratio]

    def export_peer_review_slot_snapshot_poev(self) -> str:
        """Serialize PeerReviewSlot policy_evaluator registry state as JSON snapshot."""
        asg_poev_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_poev_stage,
                "completion_ratio": r.completion_ratio_poev,
                "score": r.compute_peer_review_slot_score_poev(),
            }
            for r in self._asg_poev_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "policy_evaluator", "entity": "PeerReviewSlot", "rows": asg_poev_peer_r_rows}, indent=2)

@dataclass
class AssignmentsPolicyEvaluatorPenaltyWindowRecord:
    """Institutional Policy Evaluator record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_poev_stage: str = "LOCKED"
    rubric_score_poev: float = 20.3
    asg_poev_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "poev", "penalty_window"])
    asg_poev_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_poev(self, weight: float = 1.65) -> float:
        """Evaluate poev weighted rubric_score score for PenaltyWindow."""
        asg_poev_penalt_raw = (self.rubric_score_poev * weight) + 2.3
        asg_poev_penalt_clamped = max(18.0, min(171.0, asg_poev_penalt_raw))
        return round(asg_poev_penalt_clamped, 4)

    def validate_penalty_window_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow policy_evaluator invariants and rubric_score bounds [18.0, 171.0]."""
        asg_poev_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_poev_penalt_issues.append("ASG-poev-04: missing penalty_window_id")
        if self.rubric_score_poev < 18.0 or self.rubric_score_poev > 171.0:
            asg_poev_penalt_issues.append(f"ASG-poev-04: rubric_score={self.rubric_score_poev} outside [18.0, 171.0]")
        if self.assignments_poev_stage not in ASG_POLICY_EVALUATOR_STATES:
            asg_poev_penalt_issues.append(f"ASG-poev-04: invalid stage {self.assignments_poev_stage}")
        return len(asg_poev_penalt_issues) == 0, asg_poev_penalt_issues


class AssignmentsPolicyEvaluatorPenaltyWindowProcessor:
    """Institutional Policy Evaluator processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 171
    ASG_PENALTY_WINDOW_FACTOR = 1.65

    def __init__(self):
        self._asg_poev_penalt_registry: Dict[str, AssignmentsPolicyEvaluatorPenaltyWindowRecord] = {}
        self._asg_poev_penalt_audit: List[str] = []

    def upsert_penalty_window_poev(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsPolicyEvaluatorPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in policy_evaluator."""
        asg_poev_penalt_rec = AssignmentsPolicyEvaluatorPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_poev_stage=stage,
            rubric_score_poev=float(value),
        )
        self._asg_poev_penalt_registry[rec_id] = asg_poev_penalt_rec
        self._asg_poev_penalt_audit.append(f"ASG:poev:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_poev_penalt_rec

    def entropy_penalty_window_buckets(self, asg_poev_penalt_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PenaltyWindow."""
        if not asg_poev_penalt_points:
            return {"entity": "PenaltyWindow", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        asg_poev_penalt_lo, asg_poev_penalt_hi = min(asg_poev_penalt_points), max(asg_poev_penalt_points)
        asg_poev_penalt_span = (asg_poev_penalt_hi - asg_poev_penalt_lo) or 1.0
        asg_poev_penalt_hist = [0] * bins
        for asg_poev_penalt_p in asg_poev_penalt_points:
            asg_poev_penalt_bi = min(bins - 1, int(((asg_poev_penalt_p - asg_poev_penalt_lo) / asg_poev_penalt_span) * bins))
            asg_poev_penalt_hist[asg_poev_penalt_bi] += 1
        asg_poev_penalt_tot = float(len(asg_poev_penalt_points))
        asg_poev_penalt_ent = -sum((c / asg_poev_penalt_tot) * math.log2(c / asg_poev_penalt_tot) for c in asg_poev_penalt_hist if c > 0)
        return {
            "entity": "PenaltyWindow",
            "bins": asg_poev_penalt_hist,
            "entropy": round(asg_poev_penalt_ent, 4),
        }

    def filter_penalty_window_above_poev(self, min_rubric_score: float = 28.5) -> List[AssignmentsPolicyEvaluatorPenaltyWindowRecord]:
        """Return PenaltyWindow records in policy_evaluator where rubric_score_poev >= threshold."""
        return [r for r in self._asg_poev_penalt_registry.values() if r.rubric_score_poev >= min_rubric_score]

    def export_penalty_window_snapshot_poev(self) -> str:
        """Serialize PenaltyWindow policy_evaluator registry state as JSON snapshot."""
        asg_poev_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_poev_stage,
                "rubric_score": r.rubric_score_poev,
                "score": r.compute_penalty_window_score_poev(),
            }
            for r in self._asg_poev_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "policy_evaluator", "entity": "PenaltyWindow", "rows": asg_poev_penalt_rows}, indent=2)

@dataclass
class AssignmentsPolicyEvaluatorSubmissionQuotaRecord:
    """Institutional Policy Evaluator record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_poev_stage: str = "DRAFTED"
    late_penalty_poev: float = 5.9
    asg_poev_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "poev", "submission_quota"])
    asg_poev_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_poev(self, weight: float = 1.82) -> float:
        """Evaluate poev weighted late_penalty score for SubmissionQuota."""
        asg_poev_submis_raw = (self.late_penalty_poev * weight) + 1.9
        asg_poev_submis_clamped = max(4.0, min(50.0, asg_poev_submis_raw))
        return round(asg_poev_submis_clamped, 4)

    def validate_submission_quota_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota policy_evaluator invariants and late_penalty bounds [4.0, 50.0]."""
        asg_poev_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_poev_submis_issues.append("ASG-poev-05: missing submission_quota_id")
        if self.late_penalty_poev < 4.0 or self.late_penalty_poev > 50.0:
            asg_poev_submis_issues.append(f"ASG-poev-05: late_penalty={self.late_penalty_poev} outside [4.0, 50.0]")
        if self.assignments_poev_stage not in ASG_POLICY_EVALUATOR_STATES:
            asg_poev_submis_issues.append(f"ASG-poev-05: invalid stage {self.assignments_poev_stage}")
        return len(asg_poev_submis_issues) == 0, asg_poev_submis_issues


class AssignmentsPolicyEvaluatorSubmissionQuotaProcessor:
    """Institutional Policy Evaluator processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 50
    ASG_SUBMISSION_QUOTA_FACTOR = 1.82

    def __init__(self):
        self._asg_poev_submis_registry: Dict[str, AssignmentsPolicyEvaluatorSubmissionQuotaRecord] = {}
        self._asg_poev_submis_audit: List[str] = []

    def upsert_submission_quota_poev(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsPolicyEvaluatorSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in policy_evaluator."""
        asg_poev_submis_rec = AssignmentsPolicyEvaluatorSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_poev_stage=stage,
            late_penalty_poev=float(value),
        )
        self._asg_poev_submis_registry[rec_id] = asg_poev_submis_rec
        self._asg_poev_submis_audit.append(f"ASG:poev:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_poev_submis_rec

    def evaluate_submission_quota_cohort(self, asg_poev_submis_samples: List[float]) -> Dict[str, Any]:
        """Compute SubmissionQuota cohort dispersion and z-score outlier count."""
        if not asg_poev_submis_samples:
            return {"entity": "SubmissionQuota", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        asg_poev_submis_scaled = [round((v * self.ASG_SUBMISSION_QUOTA_FACTOR) + 1.9, 4) for v in asg_poev_submis_samples]
        asg_poev_submis_n = len(asg_poev_submis_scaled)
        asg_poev_submis_mean = sum(asg_poev_submis_scaled) / float(asg_poev_submis_n)
        asg_poev_submis_var = sum((x - asg_poev_submis_mean) ** 2 for x in asg_poev_submis_scaled) / float(asg_poev_submis_n)
        asg_poev_submis_std = math.sqrt(asg_poev_submis_var) or 1e-6
        asg_poev_submis_outliers = sum(1 for x in asg_poev_submis_scaled if abs(x - asg_poev_submis_mean) > 2.0 * asg_poev_submis_std)
        return {
            "entity": "SubmissionQuota",
            "metric": "late_penalty",
            "count": asg_poev_submis_n,
            "mean": round(asg_poev_submis_mean, 4),
            "std_dev": round(asg_poev_submis_std, 4),
            "outliers": asg_poev_submis_outliers,
        }

    def filter_submission_quota_above_poev(self, min_late_penalty: float = 18.0) -> List[AssignmentsPolicyEvaluatorSubmissionQuotaRecord]:
        """Return SubmissionQuota records in policy_evaluator where late_penalty_poev >= threshold."""
        return [r for r in self._asg_poev_submis_registry.values() if r.late_penalty_poev >= min_late_penalty]

    def export_submission_quota_snapshot_poev(self) -> str:
        """Serialize SubmissionQuota policy_evaluator registry state as JSON snapshot."""
        asg_poev_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_poev_stage,
                "late_penalty": r.late_penalty_poev,
                "score": r.compute_submission_quota_score_poev(),
            }
            for r in self._asg_poev_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "policy_evaluator", "entity": "SubmissionQuota", "rows": asg_poev_submis_rows}, indent=2)

@dataclass
class AssignmentsPolicyEvaluatorFeedbackNoteRecord:
    """Institutional Policy Evaluator record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_poev_stage: str = "PUBLISHED"
    peer_variance_poev: float = 16.5
    asg_poev_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "poev", "feedback_note"])
    asg_poev_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_poev(self, weight: float = 1.14) -> float:
        """Evaluate poev weighted peer_variance score for FeedbackNote."""
        asg_poev_feedba_raw = (self.peer_variance_poev * weight) + 1.5
        asg_poev_feedba_clamped = max(15.0, min(79.0, asg_poev_feedba_raw))
        return round(asg_poev_feedba_clamped, 4)

    def validate_feedback_note_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote policy_evaluator invariants and peer_variance bounds [15.0, 79.0]."""
        asg_poev_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_poev_feedba_issues.append("ASG-poev-06: missing feedback_note_id")
        if self.peer_variance_poev < 15.0 or self.peer_variance_poev > 79.0:
            asg_poev_feedba_issues.append(f"ASG-poev-06: peer_variance={self.peer_variance_poev} outside [15.0, 79.0]")
        if self.assignments_poev_stage not in ASG_POLICY_EVALUATOR_STATES:
            asg_poev_feedba_issues.append(f"ASG-poev-06: invalid stage {self.assignments_poev_stage}")
        return len(asg_poev_feedba_issues) == 0, asg_poev_feedba_issues


class AssignmentsPolicyEvaluatorFeedbackNoteProcessor:
    """Institutional Policy Evaluator processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 79
    ASG_FEEDBACK_NOTE_FACTOR = 1.14

    def __init__(self):
        self._asg_poev_feedba_registry: Dict[str, AssignmentsPolicyEvaluatorFeedbackNoteRecord] = {}
        self._asg_poev_feedba_audit: List[str] = []

    def upsert_feedback_note_poev(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsPolicyEvaluatorFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in policy_evaluator."""
        asg_poev_feedba_rec = AssignmentsPolicyEvaluatorFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_poev_stage=stage,
            peer_variance_poev=float(value),
        )
        self._asg_poev_feedba_registry[rec_id] = asg_poev_feedba_rec
        self._asg_poev_feedba_audit.append(f"ASG:poev:FeedbackNote:{rec_id}={value:.2f}")
        return asg_poev_feedba_rec

    def smooth_feedback_note_series(self, asg_poev_feedba_series: List[float], alpha: float = 0.24) -> Dict[str, Any]:
        """Apply exponential smoothing over FeedbackNote peer_variance time series."""
        if not asg_poev_feedba_series:
            return {"entity": "FeedbackNote", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        asg_poev_feedba_ema = asg_poev_feedba_series[0] * self.ASG_FEEDBACK_NOTE_FACTOR
        asg_poev_feedba_prev = asg_poev_feedba_ema
        for asg_poev_feedba_pt in asg_poev_feedba_series[1:]:
            asg_poev_feedba_prev = asg_poev_feedba_ema
            asg_poev_feedba_adj = (asg_poev_feedba_pt * self.ASG_FEEDBACK_NOTE_FACTOR) + 1.5
            asg_poev_feedba_ema = (alpha * asg_poev_feedba_adj) + ((1.0 - alpha) * asg_poev_feedba_ema)
        return {
            "entity": "FeedbackNote",
            "metric": "peer_variance",
            "ema": round(asg_poev_feedba_ema, 4),
            "slope": round(asg_poev_feedba_ema - asg_poev_feedba_prev, 4),
        }

    def filter_feedback_note_above_poev(self, min_peer_variance: float = 32.5) -> List[AssignmentsPolicyEvaluatorFeedbackNoteRecord]:
        """Return FeedbackNote records in policy_evaluator where peer_variance_poev >= threshold."""
        return [r for r in self._asg_poev_feedba_registry.values() if r.peer_variance_poev >= min_peer_variance]

    def export_feedback_note_snapshot_poev(self) -> str:
        """Serialize FeedbackNote policy_evaluator registry state as JSON snapshot."""
        asg_poev_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_poev_stage,
                "peer_variance": r.peer_variance_poev,
                "score": r.compute_feedback_note_score_poev(),
            }
            for r in self._asg_poev_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "policy_evaluator", "entity": "FeedbackNote", "rows": asg_poev_feedba_rows}, indent=2)
