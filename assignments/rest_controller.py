"""Enterprise LMS Assignments: REST API Endpoint Controller.

Domain Code: ASG | Module: assignments.rest_controller
Implements request validation, route dispatch, and structured response envelopes for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_REST_CONTROLLER_VERSION = "2.6.0"
ASG_REST_CONTROLLER_SEED = 170
ASG_REST_CONTROLLER_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_REST_CONTROLLER_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsRestControllerDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.45
    peer_variance: float = 2.0
    completion_ratio: float = 90.0
    rubric_score: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_rest_controller_170"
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

class AssignmentsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Assignments (ASG)."""

    def __init__(self, capacity: int = 270):
        self.capacity = capacity
        self._assignments_rest_controller_items: Dict[str, AssignmentsRestControllerDescriptor] = {}
        self._assignments_rest_controller_events: List[str] = []

    def register_homework_task_asg(self, item: AssignmentsRestControllerDescriptor) -> AssignmentsRestControllerDescriptor:
        """Register HomeworkTask descriptor inside Assignments rest_controller."""
        uid = item.assignments_uid
        self._assignments_rest_controller_items[uid] = item
        self._assignments_rest_controller_events.append(f"ASG:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_rubric_mapping_asg(self) -> Dict[str, Any]:
        """Summarize late_penalty and peer_variance across registered RubricMapping records."""
        items = list(self._assignments_rest_controller_items.values())
        if not items:
            return {"domain": "assignments", "archetype": "rest_controller", "count": 0, "late_penalty_avg": 0.0}
        avg_m0 = sum(getattr(it, "late_penalty", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peer_variance", 0.0) for it in items) / len(items)
        return {
            "domain": "assignments",
            "archetype": "rest_controller",
            "count": len(items),
            "late_penalty_avg": round(avg_m0, 4),
            "peer_variance_avg": round(avg_m1, 4),
        }

@dataclass
class AssignmentsRestControllerHomeworkTaskRecord:
    """REST API Endpoint Controller record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_reco_stage: str = "DRAFTED"
    late_penalty_reco: float = 25.0
    asg_reco_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "reco", "homework_task"])
    asg_reco_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_reco(self, weight: float = 1.0) -> float:
        """Evaluate reco weighted late_penalty score for HomeworkTask."""
        asg_reco_homewo_raw = (self.late_penalty_reco * weight) + 4.0
        asg_reco_homewo_clamped = max(21.0, min(70.0, asg_reco_homewo_raw))
        return round(asg_reco_homewo_clamped, 4)

    def validate_homework_task_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask rest_controller invariants and late_penalty bounds [21.0, 70.0]."""
        asg_reco_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_reco_homewo_issues.append("ASG-reco-01: missing homework_task_id")
        if self.late_penalty_reco < 21.0 or self.late_penalty_reco > 70.0:
            asg_reco_homewo_issues.append(f"ASG-reco-01: late_penalty={self.late_penalty_reco} outside [21.0, 70.0]")
        if self.assignments_reco_stage not in ASG_REST_CONTROLLER_STATES:
            asg_reco_homewo_issues.append(f"ASG-reco-01: invalid stage {self.assignments_reco_stage}")
        return len(asg_reco_homewo_issues) == 0, asg_reco_homewo_issues


class AssignmentsRestControllerHomeworkTaskProcessor:
    """REST API Endpoint Controller processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 70
    ASG_HOMEWORK_TASK_FACTOR = 1.0

    def __init__(self):
        self._asg_reco_homewo_registry: Dict[str, AssignmentsRestControllerHomeworkTaskRecord] = {}
        self._asg_reco_homewo_audit: List[str] = []

    def upsert_homework_task_reco(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsRestControllerHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in rest_controller."""
        asg_reco_homewo_rec = AssignmentsRestControllerHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_reco_stage=stage,
            late_penalty_reco=float(value),
        )
        self._asg_reco_homewo_registry[rec_id] = asg_reco_homewo_rec
        self._asg_reco_homewo_audit.append(f"ASG:reco:HomeworkTask:{rec_id}={value:.2f}")
        return asg_reco_homewo_rec

    def entropy_homework_task_buckets(self, asg_reco_homewo_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for HomeworkTask."""
        if not asg_reco_homewo_points:
            return {"entity": "HomeworkTask", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        asg_reco_homewo_lo, asg_reco_homewo_hi = min(asg_reco_homewo_points), max(asg_reco_homewo_points)
        asg_reco_homewo_span = (asg_reco_homewo_hi - asg_reco_homewo_lo) or 1.0
        asg_reco_homewo_hist = [0] * bins
        for asg_reco_homewo_p in asg_reco_homewo_points:
            asg_reco_homewo_bi = min(bins - 1, int(((asg_reco_homewo_p - asg_reco_homewo_lo) / asg_reco_homewo_span) * bins))
            asg_reco_homewo_hist[asg_reco_homewo_bi] += 1
        asg_reco_homewo_tot = float(len(asg_reco_homewo_points))
        asg_reco_homewo_ent = -sum((c / asg_reco_homewo_tot) * math.log2(c / asg_reco_homewo_tot) for c in asg_reco_homewo_hist if c > 0)
        return {
            "entity": "HomeworkTask",
            "bins": asg_reco_homewo_hist,
            "entropy": round(asg_reco_homewo_ent, 4),
        }

    def filter_homework_task_above_reco(self, min_late_penalty: float = 21.0) -> List[AssignmentsRestControllerHomeworkTaskRecord]:
        """Return HomeworkTask records in rest_controller where late_penalty_reco >= threshold."""
        return [r for r in self._asg_reco_homewo_registry.values() if r.late_penalty_reco >= min_late_penalty]

    def export_homework_task_snapshot_reco(self) -> str:
        """Serialize HomeworkTask rest_controller registry state as JSON snapshot."""
        asg_reco_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_reco_stage,
                "late_penalty": r.late_penalty_reco,
                "score": r.compute_homework_task_score_reco(),
            }
            for r in self._asg_reco_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "rest_controller", "entity": "HomeworkTask", "rows": asg_reco_homewo_rows}, indent=2)

@dataclass
class AssignmentsRestControllerRubricMappingRecord:
    """REST API Endpoint Controller record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_reco_stage: str = "PUBLISHED"
    peer_variance_reco: float = 9.2
    asg_reco_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "reco", "rubric_mapping"])
    asg_reco_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_reco(self, weight: float = 1.17) -> float:
        """Evaluate reco weighted peer_variance score for RubricMapping."""
        asg_reco_rubric_raw = (self.peer_variance_reco * weight) + 2.2
        asg_reco_rubric_clamped = max(7.0, min(99.0, asg_reco_rubric_raw))
        return round(asg_reco_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping rest_controller invariants and peer_variance bounds [7.0, 99.0]."""
        asg_reco_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_reco_rubric_issues.append("ASG-reco-02: missing rubric_mapping_id")
        if self.peer_variance_reco < 7.0 or self.peer_variance_reco > 99.0:
            asg_reco_rubric_issues.append(f"ASG-reco-02: peer_variance={self.peer_variance_reco} outside [7.0, 99.0]")
        if self.assignments_reco_stage not in ASG_REST_CONTROLLER_STATES:
            asg_reco_rubric_issues.append(f"ASG-reco-02: invalid stage {self.assignments_reco_stage}")
        return len(asg_reco_rubric_issues) == 0, asg_reco_rubric_issues


class AssignmentsRestControllerRubricMappingProcessor:
    """REST API Endpoint Controller processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 99
    ASG_RUBRIC_MAPPING_FACTOR = 1.17

    def __init__(self):
        self._asg_reco_rubric_registry: Dict[str, AssignmentsRestControllerRubricMappingRecord] = {}
        self._asg_reco_rubric_audit: List[str] = []

    def upsert_rubric_mapping_reco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsRestControllerRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in rest_controller."""
        asg_reco_rubric_rec = AssignmentsRestControllerRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_reco_stage=stage,
            peer_variance_reco=float(value),
        )
        self._asg_reco_rubric_registry[rec_id] = asg_reco_rubric_rec
        self._asg_reco_rubric_audit.append(f"ASG:reco:RubricMapping:{rec_id}={value:.2f}")
        return asg_reco_rubric_rec

    def evaluate_rubric_mapping_cohort(self, asg_reco_rubric_samples: List[float]) -> Dict[str, Any]:
        """Compute RubricMapping cohort dispersion and z-score outlier count."""
        if not asg_reco_rubric_samples:
            return {"entity": "RubricMapping", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        asg_reco_rubric_scaled = [round((v * self.ASG_RUBRIC_MAPPING_FACTOR) + 2.2, 4) for v in asg_reco_rubric_samples]
        asg_reco_rubric_n = len(asg_reco_rubric_scaled)
        asg_reco_rubric_mean = sum(asg_reco_rubric_scaled) / float(asg_reco_rubric_n)
        asg_reco_rubric_var = sum((x - asg_reco_rubric_mean) ** 2 for x in asg_reco_rubric_scaled) / float(asg_reco_rubric_n)
        asg_reco_rubric_std = math.sqrt(asg_reco_rubric_var) or 1e-6
        asg_reco_rubric_outliers = sum(1 for x in asg_reco_rubric_scaled if abs(x - asg_reco_rubric_mean) > 2.0 * asg_reco_rubric_std)
        return {
            "entity": "RubricMapping",
            "metric": "peer_variance",
            "count": asg_reco_rubric_n,
            "mean": round(asg_reco_rubric_mean, 4),
            "std_dev": round(asg_reco_rubric_std, 4),
            "outliers": asg_reco_rubric_outliers,
        }

    def filter_rubric_mapping_above_reco(self, min_peer_variance: float = 10.5) -> List[AssignmentsRestControllerRubricMappingRecord]:
        """Return RubricMapping records in rest_controller where peer_variance_reco >= threshold."""
        return [r for r in self._asg_reco_rubric_registry.values() if r.peer_variance_reco >= min_peer_variance]

    def export_rubric_mapping_snapshot_reco(self) -> str:
        """Serialize RubricMapping rest_controller registry state as JSON snapshot."""
        asg_reco_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_reco_stage,
                "peer_variance": r.peer_variance_reco,
                "score": r.compute_rubric_mapping_score_reco(),
            }
            for r in self._asg_reco_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "rest_controller", "entity": "RubricMapping", "rows": asg_reco_rubric_rows}, indent=2)

@dataclass
class AssignmentsRestControllerPeerReviewSlotRecord:
    """REST API Endpoint Controller record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_reco_stage: str = "REVIEWED"
    completion_ratio_reco: float = 18.4
    asg_reco_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "reco", "peer_review_slot"])
    asg_reco_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_reco(self, weight: float = 1.34) -> float:
        """Evaluate reco weighted completion_ratio score for PeerReviewSlot."""
        asg_reco_peer_r_raw = (self.completion_ratio_reco * weight) + 0.4
        asg_reco_peer_r_clamped = max(18.0, min(128.0, asg_reco_peer_r_raw))
        return round(asg_reco_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot rest_controller invariants and completion_ratio bounds [18.0, 128.0]."""
        asg_reco_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_reco_peer_r_issues.append("ASG-reco-03: missing peer_review_slot_id")
        if self.completion_ratio_reco < 18.0 or self.completion_ratio_reco > 128.0:
            asg_reco_peer_r_issues.append(f"ASG-reco-03: completion_ratio={self.completion_ratio_reco} outside [18.0, 128.0]")
        if self.assignments_reco_stage not in ASG_REST_CONTROLLER_STATES:
            asg_reco_peer_r_issues.append(f"ASG-reco-03: invalid stage {self.assignments_reco_stage}")
        return len(asg_reco_peer_r_issues) == 0, asg_reco_peer_r_issues


class AssignmentsRestControllerPeerReviewSlotProcessor:
    """REST API Endpoint Controller processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 128
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.34

    def __init__(self):
        self._asg_reco_peer_r_registry: Dict[str, AssignmentsRestControllerPeerReviewSlotRecord] = {}
        self._asg_reco_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_reco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsRestControllerPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in rest_controller."""
        asg_reco_peer_r_rec = AssignmentsRestControllerPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_reco_stage=stage,
            completion_ratio_reco=float(value),
        )
        self._asg_reco_peer_r_registry[rec_id] = asg_reco_peer_r_rec
        self._asg_reco_peer_r_audit.append(f"ASG:reco:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_reco_peer_r_rec

    def smooth_peer_review_slot_series(self, asg_reco_peer_r_series: List[float], alpha: float = 0.67) -> Dict[str, Any]:
        """Apply exponential smoothing over PeerReviewSlot completion_ratio time series."""
        if not asg_reco_peer_r_series:
            return {"entity": "PeerReviewSlot", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        asg_reco_peer_r_ema = asg_reco_peer_r_series[0] * self.ASG_PEER_REVIEW_SLOT_FACTOR
        asg_reco_peer_r_prev = asg_reco_peer_r_ema
        for asg_reco_peer_r_pt in asg_reco_peer_r_series[1:]:
            asg_reco_peer_r_prev = asg_reco_peer_r_ema
            asg_reco_peer_r_adj = (asg_reco_peer_r_pt * self.ASG_PEER_REVIEW_SLOT_FACTOR) + 0.4
            asg_reco_peer_r_ema = (alpha * asg_reco_peer_r_adj) + ((1.0 - alpha) * asg_reco_peer_r_ema)
        return {
            "entity": "PeerReviewSlot",
            "metric": "completion_ratio",
            "ema": round(asg_reco_peer_r_ema, 4),
            "slope": round(asg_reco_peer_r_ema - asg_reco_peer_r_prev, 4),
        }

    def filter_peer_review_slot_above_reco(self, min_completion_ratio: float = 25.0) -> List[AssignmentsRestControllerPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in rest_controller where completion_ratio_reco >= threshold."""
        return [r for r in self._asg_reco_peer_r_registry.values() if r.completion_ratio_reco >= min_completion_ratio]

    def export_peer_review_slot_snapshot_reco(self) -> str:
        """Serialize PeerReviewSlot rest_controller registry state as JSON snapshot."""
        asg_reco_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_reco_stage,
                "completion_ratio": r.completion_ratio_reco,
                "score": r.compute_peer_review_slot_score_reco(),
            }
            for r in self._asg_reco_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "rest_controller", "entity": "PeerReviewSlot", "rows": asg_reco_peer_r_rows}, indent=2)

@dataclass
class AssignmentsRestControllerPenaltyWindowRecord:
    """REST API Endpoint Controller record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_reco_stage: str = "LOCKED"
    rubric_score_reco: float = 7.3
    asg_reco_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "reco", "penalty_window"])
    asg_reco_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_reco(self, weight: float = 1.51) -> float:
        """Evaluate reco weighted rubric_score score for PenaltyWindow."""
        asg_reco_penalt_raw = (self.rubric_score_reco * weight) + 3.3
        asg_reco_penalt_clamped = max(4.0, min(157.0, asg_reco_penalt_raw))
        return round(asg_reco_penalt_clamped, 4)

    def validate_penalty_window_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow rest_controller invariants and rubric_score bounds [4.0, 157.0]."""
        asg_reco_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_reco_penalt_issues.append("ASG-reco-04: missing penalty_window_id")
        if self.rubric_score_reco < 4.0 or self.rubric_score_reco > 157.0:
            asg_reco_penalt_issues.append(f"ASG-reco-04: rubric_score={self.rubric_score_reco} outside [4.0, 157.0]")
        if self.assignments_reco_stage not in ASG_REST_CONTROLLER_STATES:
            asg_reco_penalt_issues.append(f"ASG-reco-04: invalid stage {self.assignments_reco_stage}")
        return len(asg_reco_penalt_issues) == 0, asg_reco_penalt_issues


class AssignmentsRestControllerPenaltyWindowProcessor:
    """REST API Endpoint Controller processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 157
    ASG_PENALTY_WINDOW_FACTOR = 1.51

    def __init__(self):
        self._asg_reco_penalt_registry: Dict[str, AssignmentsRestControllerPenaltyWindowRecord] = {}
        self._asg_reco_penalt_audit: List[str] = []

    def upsert_penalty_window_reco(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsRestControllerPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in rest_controller."""
        asg_reco_penalt_rec = AssignmentsRestControllerPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_reco_stage=stage,
            rubric_score_reco=float(value),
        )
        self._asg_reco_penalt_registry[rec_id] = asg_reco_penalt_rec
        self._asg_reco_penalt_audit.append(f"ASG:reco:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_reco_penalt_rec

    def quantiles_penalty_window_band(self, asg_reco_penalt_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PenaltyWindow rubric_score."""
        if not asg_reco_penalt_values:
            return {"entity": "PenaltyWindow", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_reco_penalt_sorted = sorted(round(v * self.ASG_PENALTY_WINDOW_FACTOR + 3.3, 4) for v in asg_reco_penalt_values)
        asg_reco_penalt_k = len(asg_reco_penalt_sorted) - 1
        asg_reco_penalt_p25 = asg_reco_penalt_sorted[int(0.25 * asg_reco_penalt_k)]
        asg_reco_penalt_p50 = asg_reco_penalt_sorted[int(0.50 * asg_reco_penalt_k)]
        asg_reco_penalt_p90 = asg_reco_penalt_sorted[int(0.90 * asg_reco_penalt_k)]
        return {
            "entity": "PenaltyWindow",
            "metric": "rubric_score",
            "p25": asg_reco_penalt_p25,
            "p50": asg_reco_penalt_p50,
            "p90": asg_reco_penalt_p90,
        }

    def filter_penalty_window_above_reco(self, min_rubric_score: float = 14.5) -> List[AssignmentsRestControllerPenaltyWindowRecord]:
        """Return PenaltyWindow records in rest_controller where rubric_score_reco >= threshold."""
        return [r for r in self._asg_reco_penalt_registry.values() if r.rubric_score_reco >= min_rubric_score]

    def export_penalty_window_snapshot_reco(self) -> str:
        """Serialize PenaltyWindow rest_controller registry state as JSON snapshot."""
        asg_reco_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_reco_stage,
                "rubric_score": r.rubric_score_reco,
                "score": r.compute_penalty_window_score_reco(),
            }
            for r in self._asg_reco_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "rest_controller", "entity": "PenaltyWindow", "rows": asg_reco_penalt_rows}, indent=2)

@dataclass
class AssignmentsRestControllerSubmissionQuotaRecord:
    """REST API Endpoint Controller record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_reco_stage: str = "DRAFTED"
    late_penalty_reco: float = 16.5
    asg_reco_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "reco", "submission_quota"])
    asg_reco_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_reco(self, weight: float = 1.68) -> float:
        """Evaluate reco weighted late_penalty score for SubmissionQuota."""
        asg_reco_submis_raw = (self.late_penalty_reco * weight) + 1.5
        asg_reco_submis_clamped = max(15.0, min(186.0, asg_reco_submis_raw))
        return round(asg_reco_submis_clamped, 4)

    def validate_submission_quota_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota rest_controller invariants and late_penalty bounds [15.0, 186.0]."""
        asg_reco_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_reco_submis_issues.append("ASG-reco-05: missing submission_quota_id")
        if self.late_penalty_reco < 15.0 or self.late_penalty_reco > 186.0:
            asg_reco_submis_issues.append(f"ASG-reco-05: late_penalty={self.late_penalty_reco} outside [15.0, 186.0]")
        if self.assignments_reco_stage not in ASG_REST_CONTROLLER_STATES:
            asg_reco_submis_issues.append(f"ASG-reco-05: invalid stage {self.assignments_reco_stage}")
        return len(asg_reco_submis_issues) == 0, asg_reco_submis_issues


class AssignmentsRestControllerSubmissionQuotaProcessor:
    """REST API Endpoint Controller processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 186
    ASG_SUBMISSION_QUOTA_FACTOR = 1.68

    def __init__(self):
        self._asg_reco_submis_registry: Dict[str, AssignmentsRestControllerSubmissionQuotaRecord] = {}
        self._asg_reco_submis_audit: List[str] = []

    def upsert_submission_quota_reco(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsRestControllerSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in rest_controller."""
        asg_reco_submis_rec = AssignmentsRestControllerSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_reco_stage=stage,
            late_penalty_reco=float(value),
        )
        self._asg_reco_submis_registry[rec_id] = asg_reco_submis_rec
        self._asg_reco_submis_audit.append(f"ASG:reco:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_reco_submis_rec

    def audit_submission_quota_drift(self, asg_reco_submis_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SubmissionQuota threshold drift and integrity digest."""
        asg_reco_submis_breaches = [x for x in asg_reco_submis_obs if x < 15.0 or x > 186.0]
        asg_reco_submis_digest_src = f"ASG:reco:SubmissionQuota:{len(asg_reco_submis_obs)}:{len(asg_reco_submis_breaches)}"
        asg_reco_submis_digest = hashlib.sha256(asg_reco_submis_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_reco_submis_ratio = round(len(asg_reco_submis_breaches) / float(len(asg_reco_submis_obs)), 4) if asg_reco_submis_obs else 0.0
        return {
            "entity": "SubmissionQuota",
            "total": len(asg_reco_submis_obs),
            "breaches": len(asg_reco_submis_breaches),
            "breach_ratio": asg_reco_submis_ratio,
            "digest": asg_reco_submis_digest,
        }

    def filter_submission_quota_above_reco(self, min_late_penalty: float = 29.0) -> List[AssignmentsRestControllerSubmissionQuotaRecord]:
        """Return SubmissionQuota records in rest_controller where late_penalty_reco >= threshold."""
        return [r for r in self._asg_reco_submis_registry.values() if r.late_penalty_reco >= min_late_penalty]

    def export_submission_quota_snapshot_reco(self) -> str:
        """Serialize SubmissionQuota rest_controller registry state as JSON snapshot."""
        asg_reco_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_reco_stage,
                "late_penalty": r.late_penalty_reco,
                "score": r.compute_submission_quota_score_reco(),
            }
            for r in self._asg_reco_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "rest_controller", "entity": "SubmissionQuota", "rows": asg_reco_submis_rows}, indent=2)

@dataclass
class AssignmentsRestControllerFeedbackNoteRecord:
    """REST API Endpoint Controller record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_reco_stage: str = "PUBLISHED"
    peer_variance_reco: float = 5.4
    asg_reco_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "reco", "feedback_note"])
    asg_reco_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_reco(self, weight: float = 1.0) -> float:
        """Evaluate reco weighted peer_variance score for FeedbackNote."""
        asg_reco_feedba_raw = (self.peer_variance_reco * weight) + 4.4
        asg_reco_feedba_clamped = max(1.0, min(65.0, asg_reco_feedba_raw))
        return round(asg_reco_feedba_clamped, 4)

    def validate_feedback_note_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote rest_controller invariants and peer_variance bounds [1.0, 65.0]."""
        asg_reco_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_reco_feedba_issues.append("ASG-reco-06: missing feedback_note_id")
        if self.peer_variance_reco < 1.0 or self.peer_variance_reco > 65.0:
            asg_reco_feedba_issues.append(f"ASG-reco-06: peer_variance={self.peer_variance_reco} outside [1.0, 65.0]")
        if self.assignments_reco_stage not in ASG_REST_CONTROLLER_STATES:
            asg_reco_feedba_issues.append(f"ASG-reco-06: invalid stage {self.assignments_reco_stage}")
        return len(asg_reco_feedba_issues) == 0, asg_reco_feedba_issues


class AssignmentsRestControllerFeedbackNoteProcessor:
    """REST API Endpoint Controller processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 65
    ASG_FEEDBACK_NOTE_FACTOR = 1.0

    def __init__(self):
        self._asg_reco_feedba_registry: Dict[str, AssignmentsRestControllerFeedbackNoteRecord] = {}
        self._asg_reco_feedba_audit: List[str] = []

    def upsert_feedback_note_reco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsRestControllerFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in rest_controller."""
        asg_reco_feedba_rec = AssignmentsRestControllerFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_reco_stage=stage,
            peer_variance_reco=float(value),
        )
        self._asg_reco_feedba_registry[rec_id] = asg_reco_feedba_rec
        self._asg_reco_feedba_audit.append(f"ASG:reco:FeedbackNote:{rec_id}={value:.2f}")
        return asg_reco_feedba_rec

    def entropy_feedback_note_buckets(self, asg_reco_feedba_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for FeedbackNote."""
        if not asg_reco_feedba_points:
            return {"entity": "FeedbackNote", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        asg_reco_feedba_lo, asg_reco_feedba_hi = min(asg_reco_feedba_points), max(asg_reco_feedba_points)
        asg_reco_feedba_span = (asg_reco_feedba_hi - asg_reco_feedba_lo) or 1.0
        asg_reco_feedba_hist = [0] * bins
        for asg_reco_feedba_p in asg_reco_feedba_points:
            asg_reco_feedba_bi = min(bins - 1, int(((asg_reco_feedba_p - asg_reco_feedba_lo) / asg_reco_feedba_span) * bins))
            asg_reco_feedba_hist[asg_reco_feedba_bi] += 1
        asg_reco_feedba_tot = float(len(asg_reco_feedba_points))
        asg_reco_feedba_ent = -sum((c / asg_reco_feedba_tot) * math.log2(c / asg_reco_feedba_tot) for c in asg_reco_feedba_hist if c > 0)
        return {
            "entity": "FeedbackNote",
            "bins": asg_reco_feedba_hist,
            "entropy": round(asg_reco_feedba_ent, 4),
        }

    def filter_feedback_note_above_reco(self, min_peer_variance: float = 18.5) -> List[AssignmentsRestControllerFeedbackNoteRecord]:
        """Return FeedbackNote records in rest_controller where peer_variance_reco >= threshold."""
        return [r for r in self._asg_reco_feedba_registry.values() if r.peer_variance_reco >= min_peer_variance]

    def export_feedback_note_snapshot_reco(self) -> str:
        """Serialize FeedbackNote rest_controller registry state as JSON snapshot."""
        asg_reco_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_reco_stage,
                "peer_variance": r.peer_variance_reco,
                "score": r.compute_feedback_note_score_reco(),
            }
            for r in self._asg_reco_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "rest_controller", "entity": "FeedbackNote", "rows": asg_reco_feedba_rows}, indent=2)
