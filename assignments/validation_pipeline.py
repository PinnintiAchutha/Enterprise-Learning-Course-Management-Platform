"""Enterprise LMS Assignments: Business Invariant Validator.

Domain Code: ASG | Module: assignments.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_VALIDATION_PIPELINE_VERSION = "2.6.5"
ASG_VALIDATION_PIPELINE_SEED = 135
ASG_VALIDATION_PIPELINE_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_VALIDATION_PIPELINE_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsValidationPipelineDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.6
    peer_variance: float = 1.75
    completion_ratio: float = 55.0
    rubric_score: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_validation_pipeline_135"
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

class AssignmentsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Assignments (ASG)."""

    def __init__(self, capacity: int = 235):
        self.capacity = capacity
        self._assignments_validation_pipeline_items: Dict[str, AssignmentsValidationPipelineDescriptor] = {}
        self._assignments_validation_pipeline_events: List[str] = []

    def register_homework_task_asg(self, item: AssignmentsValidationPipelineDescriptor) -> AssignmentsValidationPipelineDescriptor:
        """Register HomeworkTask descriptor inside Assignments validation_pipeline."""
        uid = item.assignments_uid
        self._assignments_validation_pipeline_items[uid] = item
        self._assignments_validation_pipeline_events.append(f"ASG:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_rubric_mapping_asg(self) -> Dict[str, Any]:
        """Summarize late_penalty and peer_variance across registered RubricMapping records."""
        items = list(self._assignments_validation_pipeline_items.values())
        if not items:
            return {"domain": "assignments", "archetype": "validation_pipeline", "count": 0, "late_penalty_avg": 0.0}
        avg_m0 = sum(getattr(it, "late_penalty", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peer_variance", 0.0) for it in items) / len(items)
        return {
            "domain": "assignments",
            "archetype": "validation_pipeline",
            "count": len(items),
            "late_penalty_avg": round(avg_m0, 4),
            "peer_variance_avg": round(avg_m1, 4),
        }

@dataclass
class AssignmentsValidationPipelineHomeworkTaskRecord:
    """Business Invariant Validator record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_vapi_stage: str = "DRAFTED"
    late_penalty_vapi: float = 13.9
    asg_vapi_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "vapi", "homework_task"])
    asg_vapi_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_vapi(self, weight: float = 1.5) -> float:
        """Evaluate vapi weighted late_penalty score for HomeworkTask."""
        asg_vapi_homewo_raw = (self.late_penalty_vapi * weight) + 2.9
        asg_vapi_homewo_clamped = max(11.0, min(185.0, asg_vapi_homewo_raw))
        return round(asg_vapi_homewo_clamped, 4)

    def validate_homework_task_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask validation_pipeline invariants and late_penalty bounds [11.0, 185.0]."""
        asg_vapi_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_vapi_homewo_issues.append("ASG-vapi-01: missing homework_task_id")
        if self.late_penalty_vapi < 11.0 or self.late_penalty_vapi > 185.0:
            asg_vapi_homewo_issues.append(f"ASG-vapi-01: late_penalty={self.late_penalty_vapi} outside [11.0, 185.0]")
        if self.assignments_vapi_stage not in ASG_VALIDATION_PIPELINE_STATES:
            asg_vapi_homewo_issues.append(f"ASG-vapi-01: invalid stage {self.assignments_vapi_stage}")
        return len(asg_vapi_homewo_issues) == 0, asg_vapi_homewo_issues


class AssignmentsValidationPipelineHomeworkTaskProcessor:
    """Business Invariant Validator processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 185
    ASG_HOMEWORK_TASK_FACTOR = 1.5

    def __init__(self):
        self._asg_vapi_homewo_registry: Dict[str, AssignmentsValidationPipelineHomeworkTaskRecord] = {}
        self._asg_vapi_homewo_audit: List[str] = []

    def upsert_homework_task_vapi(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsValidationPipelineHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in validation_pipeline."""
        asg_vapi_homewo_rec = AssignmentsValidationPipelineHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_vapi_stage=stage,
            late_penalty_vapi=float(value),
        )
        self._asg_vapi_homewo_registry[rec_id] = asg_vapi_homewo_rec
        self._asg_vapi_homewo_audit.append(f"ASG:vapi:HomeworkTask:{rec_id}={value:.2f}")
        return asg_vapi_homewo_rec

    def entropy_homework_task_buckets(self, asg_vapi_homewo_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for HomeworkTask."""
        if not asg_vapi_homewo_points:
            return {"entity": "HomeworkTask", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        asg_vapi_homewo_lo, asg_vapi_homewo_hi = min(asg_vapi_homewo_points), max(asg_vapi_homewo_points)
        asg_vapi_homewo_span = (asg_vapi_homewo_hi - asg_vapi_homewo_lo) or 1.0
        asg_vapi_homewo_hist = [0] * bins
        for asg_vapi_homewo_p in asg_vapi_homewo_points:
            asg_vapi_homewo_bi = min(bins - 1, int(((asg_vapi_homewo_p - asg_vapi_homewo_lo) / asg_vapi_homewo_span) * bins))
            asg_vapi_homewo_hist[asg_vapi_homewo_bi] += 1
        asg_vapi_homewo_tot = float(len(asg_vapi_homewo_points))
        asg_vapi_homewo_ent = -sum((c / asg_vapi_homewo_tot) * math.log2(c / asg_vapi_homewo_tot) for c in asg_vapi_homewo_hist if c > 0)
        return {
            "entity": "HomeworkTask",
            "bins": asg_vapi_homewo_hist,
            "entropy": round(asg_vapi_homewo_ent, 4),
        }

    def filter_homework_task_above_vapi(self, min_late_penalty: float = 11.0) -> List[AssignmentsValidationPipelineHomeworkTaskRecord]:
        """Return HomeworkTask records in validation_pipeline where late_penalty_vapi >= threshold."""
        return [r for r in self._asg_vapi_homewo_registry.values() if r.late_penalty_vapi >= min_late_penalty]

    def export_homework_task_snapshot_vapi(self) -> str:
        """Serialize HomeworkTask validation_pipeline registry state as JSON snapshot."""
        asg_vapi_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_vapi_stage,
                "late_penalty": r.late_penalty_vapi,
                "score": r.compute_homework_task_score_vapi(),
            }
            for r in self._asg_vapi_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "validation_pipeline", "entity": "HomeworkTask", "rows": asg_vapi_homewo_rows}, indent=2)

@dataclass
class AssignmentsValidationPipelineRubricMappingRecord:
    """Business Invariant Validator record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_vapi_stage: str = "PUBLISHED"
    peer_variance_vapi: float = 24.3
    asg_vapi_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "vapi", "rubric_mapping"])
    asg_vapi_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_vapi(self, weight: float = 1.67) -> float:
        """Evaluate vapi weighted peer_variance score for RubricMapping."""
        asg_vapi_rubric_raw = (self.peer_variance_vapi * weight) + 2.3
        asg_vapi_rubric_clamped = max(22.0, min(64.0, asg_vapi_rubric_raw))
        return round(asg_vapi_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping validation_pipeline invariants and peer_variance bounds [22.0, 64.0]."""
        asg_vapi_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_vapi_rubric_issues.append("ASG-vapi-02: missing rubric_mapping_id")
        if self.peer_variance_vapi < 22.0 or self.peer_variance_vapi > 64.0:
            asg_vapi_rubric_issues.append(f"ASG-vapi-02: peer_variance={self.peer_variance_vapi} outside [22.0, 64.0]")
        if self.assignments_vapi_stage not in ASG_VALIDATION_PIPELINE_STATES:
            asg_vapi_rubric_issues.append(f"ASG-vapi-02: invalid stage {self.assignments_vapi_stage}")
        return len(asg_vapi_rubric_issues) == 0, asg_vapi_rubric_issues


class AssignmentsValidationPipelineRubricMappingProcessor:
    """Business Invariant Validator processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 64
    ASG_RUBRIC_MAPPING_FACTOR = 1.67

    def __init__(self):
        self._asg_vapi_rubric_registry: Dict[str, AssignmentsValidationPipelineRubricMappingRecord] = {}
        self._asg_vapi_rubric_audit: List[str] = []

    def upsert_rubric_mapping_vapi(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsValidationPipelineRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in validation_pipeline."""
        asg_vapi_rubric_rec = AssignmentsValidationPipelineRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_vapi_stage=stage,
            peer_variance_vapi=float(value),
        )
        self._asg_vapi_rubric_registry[rec_id] = asg_vapi_rubric_rec
        self._asg_vapi_rubric_audit.append(f"ASG:vapi:RubricMapping:{rec_id}={value:.2f}")
        return asg_vapi_rubric_rec

    def evaluate_rubric_mapping_cohort(self, asg_vapi_rubric_samples: List[float]) -> Dict[str, Any]:
        """Compute RubricMapping cohort dispersion and z-score outlier count."""
        if not asg_vapi_rubric_samples:
            return {"entity": "RubricMapping", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        asg_vapi_rubric_scaled = [round((v * self.ASG_RUBRIC_MAPPING_FACTOR) + 2.3, 4) for v in asg_vapi_rubric_samples]
        asg_vapi_rubric_n = len(asg_vapi_rubric_scaled)
        asg_vapi_rubric_mean = sum(asg_vapi_rubric_scaled) / float(asg_vapi_rubric_n)
        asg_vapi_rubric_var = sum((x - asg_vapi_rubric_mean) ** 2 for x in asg_vapi_rubric_scaled) / float(asg_vapi_rubric_n)
        asg_vapi_rubric_std = math.sqrt(asg_vapi_rubric_var) or 1e-6
        asg_vapi_rubric_outliers = sum(1 for x in asg_vapi_rubric_scaled if abs(x - asg_vapi_rubric_mean) > 2.0 * asg_vapi_rubric_std)
        return {
            "entity": "RubricMapping",
            "metric": "peer_variance",
            "count": asg_vapi_rubric_n,
            "mean": round(asg_vapi_rubric_mean, 4),
            "std_dev": round(asg_vapi_rubric_std, 4),
            "outliers": asg_vapi_rubric_outliers,
        }

    def filter_rubric_mapping_above_vapi(self, min_peer_variance: float = 25.5) -> List[AssignmentsValidationPipelineRubricMappingRecord]:
        """Return RubricMapping records in validation_pipeline where peer_variance_vapi >= threshold."""
        return [r for r in self._asg_vapi_rubric_registry.values() if r.peer_variance_vapi >= min_peer_variance]

    def export_rubric_mapping_snapshot_vapi(self) -> str:
        """Serialize RubricMapping validation_pipeline registry state as JSON snapshot."""
        asg_vapi_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_vapi_stage,
                "peer_variance": r.peer_variance_vapi,
                "score": r.compute_rubric_mapping_score_vapi(),
            }
            for r in self._asg_vapi_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "validation_pipeline", "entity": "RubricMapping", "rows": asg_vapi_rubric_rows}, indent=2)

@dataclass
class AssignmentsValidationPipelinePeerReviewSlotRecord:
    """Business Invariant Validator record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_vapi_stage: str = "REVIEWED"
    completion_ratio_vapi: float = 9.7
    asg_vapi_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "vapi", "peer_review_slot"])
    asg_vapi_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_vapi(self, weight: float = 1.84) -> float:
        """Evaluate vapi weighted completion_ratio score for PeerReviewSlot."""
        asg_vapi_peer_r_raw = (self.completion_ratio_vapi * weight) + 1.7
        asg_vapi_peer_r_clamped = max(8.0, min(93.0, asg_vapi_peer_r_raw))
        return round(asg_vapi_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot validation_pipeline invariants and completion_ratio bounds [8.0, 93.0]."""
        asg_vapi_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_vapi_peer_r_issues.append("ASG-vapi-03: missing peer_review_slot_id")
        if self.completion_ratio_vapi < 8.0 or self.completion_ratio_vapi > 93.0:
            asg_vapi_peer_r_issues.append(f"ASG-vapi-03: completion_ratio={self.completion_ratio_vapi} outside [8.0, 93.0]")
        if self.assignments_vapi_stage not in ASG_VALIDATION_PIPELINE_STATES:
            asg_vapi_peer_r_issues.append(f"ASG-vapi-03: invalid stage {self.assignments_vapi_stage}")
        return len(asg_vapi_peer_r_issues) == 0, asg_vapi_peer_r_issues


class AssignmentsValidationPipelinePeerReviewSlotProcessor:
    """Business Invariant Validator processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 93
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.84

    def __init__(self):
        self._asg_vapi_peer_r_registry: Dict[str, AssignmentsValidationPipelinePeerReviewSlotRecord] = {}
        self._asg_vapi_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_vapi(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsValidationPipelinePeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in validation_pipeline."""
        asg_vapi_peer_r_rec = AssignmentsValidationPipelinePeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_vapi_stage=stage,
            completion_ratio_vapi=float(value),
        )
        self._asg_vapi_peer_r_registry[rec_id] = asg_vapi_peer_r_rec
        self._asg_vapi_peer_r_audit.append(f"ASG:vapi:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_vapi_peer_r_rec

    def smooth_peer_review_slot_series(self, asg_vapi_peer_r_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over PeerReviewSlot completion_ratio time series."""
        if not asg_vapi_peer_r_series:
            return {"entity": "PeerReviewSlot", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        asg_vapi_peer_r_ema = asg_vapi_peer_r_series[0] * self.ASG_PEER_REVIEW_SLOT_FACTOR
        asg_vapi_peer_r_prev = asg_vapi_peer_r_ema
        for asg_vapi_peer_r_pt in asg_vapi_peer_r_series[1:]:
            asg_vapi_peer_r_prev = asg_vapi_peer_r_ema
            asg_vapi_peer_r_adj = (asg_vapi_peer_r_pt * self.ASG_PEER_REVIEW_SLOT_FACTOR) + 1.7
            asg_vapi_peer_r_ema = (alpha * asg_vapi_peer_r_adj) + ((1.0 - alpha) * asg_vapi_peer_r_ema)
        return {
            "entity": "PeerReviewSlot",
            "metric": "completion_ratio",
            "ema": round(asg_vapi_peer_r_ema, 4),
            "slope": round(asg_vapi_peer_r_ema - asg_vapi_peer_r_prev, 4),
        }

    def filter_peer_review_slot_above_vapi(self, min_completion_ratio: float = 15.0) -> List[AssignmentsValidationPipelinePeerReviewSlotRecord]:
        """Return PeerReviewSlot records in validation_pipeline where completion_ratio_vapi >= threshold."""
        return [r for r in self._asg_vapi_peer_r_registry.values() if r.completion_ratio_vapi >= min_completion_ratio]

    def export_peer_review_slot_snapshot_vapi(self) -> str:
        """Serialize PeerReviewSlot validation_pipeline registry state as JSON snapshot."""
        asg_vapi_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_vapi_stage,
                "completion_ratio": r.completion_ratio_vapi,
                "score": r.compute_peer_review_slot_score_vapi(),
            }
            for r in self._asg_vapi_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "validation_pipeline", "entity": "PeerReviewSlot", "rows": asg_vapi_peer_r_rows}, indent=2)

@dataclass
class AssignmentsValidationPipelinePenaltyWindowRecord:
    """Business Invariant Validator record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_vapi_stage: str = "LOCKED"
    rubric_score_vapi: float = 20.1
    asg_vapi_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "vapi", "penalty_window"])
    asg_vapi_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_vapi(self, weight: float = 1.16) -> float:
        """Evaluate vapi weighted rubric_score score for PenaltyWindow."""
        asg_vapi_penalt_raw = (self.rubric_score_vapi * weight) + 1.1
        asg_vapi_penalt_clamped = max(19.0, min(122.0, asg_vapi_penalt_raw))
        return round(asg_vapi_penalt_clamped, 4)

    def validate_penalty_window_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow validation_pipeline invariants and rubric_score bounds [19.0, 122.0]."""
        asg_vapi_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_vapi_penalt_issues.append("ASG-vapi-04: missing penalty_window_id")
        if self.rubric_score_vapi < 19.0 or self.rubric_score_vapi > 122.0:
            asg_vapi_penalt_issues.append(f"ASG-vapi-04: rubric_score={self.rubric_score_vapi} outside [19.0, 122.0]")
        if self.assignments_vapi_stage not in ASG_VALIDATION_PIPELINE_STATES:
            asg_vapi_penalt_issues.append(f"ASG-vapi-04: invalid stage {self.assignments_vapi_stage}")
        return len(asg_vapi_penalt_issues) == 0, asg_vapi_penalt_issues


class AssignmentsValidationPipelinePenaltyWindowProcessor:
    """Business Invariant Validator processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 122
    ASG_PENALTY_WINDOW_FACTOR = 1.16

    def __init__(self):
        self._asg_vapi_penalt_registry: Dict[str, AssignmentsValidationPipelinePenaltyWindowRecord] = {}
        self._asg_vapi_penalt_audit: List[str] = []

    def upsert_penalty_window_vapi(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsValidationPipelinePenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in validation_pipeline."""
        asg_vapi_penalt_rec = AssignmentsValidationPipelinePenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_vapi_stage=stage,
            rubric_score_vapi=float(value),
        )
        self._asg_vapi_penalt_registry[rec_id] = asg_vapi_penalt_rec
        self._asg_vapi_penalt_audit.append(f"ASG:vapi:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_vapi_penalt_rec

    def quantiles_penalty_window_band(self, asg_vapi_penalt_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PenaltyWindow rubric_score."""
        if not asg_vapi_penalt_values:
            return {"entity": "PenaltyWindow", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_vapi_penalt_sorted = sorted(round(v * self.ASG_PENALTY_WINDOW_FACTOR + 1.1, 4) for v in asg_vapi_penalt_values)
        asg_vapi_penalt_k = len(asg_vapi_penalt_sorted) - 1
        asg_vapi_penalt_p25 = asg_vapi_penalt_sorted[int(0.25 * asg_vapi_penalt_k)]
        asg_vapi_penalt_p50 = asg_vapi_penalt_sorted[int(0.50 * asg_vapi_penalt_k)]
        asg_vapi_penalt_p90 = asg_vapi_penalt_sorted[int(0.90 * asg_vapi_penalt_k)]
        return {
            "entity": "PenaltyWindow",
            "metric": "rubric_score",
            "p25": asg_vapi_penalt_p25,
            "p50": asg_vapi_penalt_p50,
            "p90": asg_vapi_penalt_p90,
        }

    def filter_penalty_window_above_vapi(self, min_rubric_score: float = 29.5) -> List[AssignmentsValidationPipelinePenaltyWindowRecord]:
        """Return PenaltyWindow records in validation_pipeline where rubric_score_vapi >= threshold."""
        return [r for r in self._asg_vapi_penalt_registry.values() if r.rubric_score_vapi >= min_rubric_score]

    def export_penalty_window_snapshot_vapi(self) -> str:
        """Serialize PenaltyWindow validation_pipeline registry state as JSON snapshot."""
        asg_vapi_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_vapi_stage,
                "rubric_score": r.rubric_score_vapi,
                "score": r.compute_penalty_window_score_vapi(),
            }
            for r in self._asg_vapi_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "validation_pipeline", "entity": "PenaltyWindow", "rows": asg_vapi_penalt_rows}, indent=2)

@dataclass
class AssignmentsValidationPipelineSubmissionQuotaRecord:
    """Business Invariant Validator record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_vapi_stage: str = "DRAFTED"
    late_penalty_vapi: float = 5.5
    asg_vapi_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "vapi", "submission_quota"])
    asg_vapi_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_vapi(self, weight: float = 1.33) -> float:
        """Evaluate vapi weighted late_penalty score for SubmissionQuota."""
        asg_vapi_submis_raw = (self.late_penalty_vapi * weight) + 0.5
        asg_vapi_submis_clamped = max(5.0, min(151.0, asg_vapi_submis_raw))
        return round(asg_vapi_submis_clamped, 4)

    def validate_submission_quota_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota validation_pipeline invariants and late_penalty bounds [5.0, 151.0]."""
        asg_vapi_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_vapi_submis_issues.append("ASG-vapi-05: missing submission_quota_id")
        if self.late_penalty_vapi < 5.0 or self.late_penalty_vapi > 151.0:
            asg_vapi_submis_issues.append(f"ASG-vapi-05: late_penalty={self.late_penalty_vapi} outside [5.0, 151.0]")
        if self.assignments_vapi_stage not in ASG_VALIDATION_PIPELINE_STATES:
            asg_vapi_submis_issues.append(f"ASG-vapi-05: invalid stage {self.assignments_vapi_stage}")
        return len(asg_vapi_submis_issues) == 0, asg_vapi_submis_issues


class AssignmentsValidationPipelineSubmissionQuotaProcessor:
    """Business Invariant Validator processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 151
    ASG_SUBMISSION_QUOTA_FACTOR = 1.33

    def __init__(self):
        self._asg_vapi_submis_registry: Dict[str, AssignmentsValidationPipelineSubmissionQuotaRecord] = {}
        self._asg_vapi_submis_audit: List[str] = []

    def upsert_submission_quota_vapi(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsValidationPipelineSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in validation_pipeline."""
        asg_vapi_submis_rec = AssignmentsValidationPipelineSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_vapi_stage=stage,
            late_penalty_vapi=float(value),
        )
        self._asg_vapi_submis_registry[rec_id] = asg_vapi_submis_rec
        self._asg_vapi_submis_audit.append(f"ASG:vapi:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_vapi_submis_rec

    def audit_submission_quota_drift(self, asg_vapi_submis_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SubmissionQuota threshold drift and integrity digest."""
        asg_vapi_submis_breaches = [x for x in asg_vapi_submis_obs if x < 5.0 or x > 151.0]
        asg_vapi_submis_digest_src = f"ASG:vapi:SubmissionQuota:{len(asg_vapi_submis_obs)}:{len(asg_vapi_submis_breaches)}"
        asg_vapi_submis_digest = hashlib.sha256(asg_vapi_submis_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_vapi_submis_ratio = round(len(asg_vapi_submis_breaches) / float(len(asg_vapi_submis_obs)), 4) if asg_vapi_submis_obs else 0.0
        return {
            "entity": "SubmissionQuota",
            "total": len(asg_vapi_submis_obs),
            "breaches": len(asg_vapi_submis_breaches),
            "breach_ratio": asg_vapi_submis_ratio,
            "digest": asg_vapi_submis_digest,
        }

    def filter_submission_quota_above_vapi(self, min_late_penalty: float = 19.0) -> List[AssignmentsValidationPipelineSubmissionQuotaRecord]:
        """Return SubmissionQuota records in validation_pipeline where late_penalty_vapi >= threshold."""
        return [r for r in self._asg_vapi_submis_registry.values() if r.late_penalty_vapi >= min_late_penalty]

    def export_submission_quota_snapshot_vapi(self) -> str:
        """Serialize SubmissionQuota validation_pipeline registry state as JSON snapshot."""
        asg_vapi_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_vapi_stage,
                "late_penalty": r.late_penalty_vapi,
                "score": r.compute_submission_quota_score_vapi(),
            }
            for r in self._asg_vapi_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "validation_pipeline", "entity": "SubmissionQuota", "rows": asg_vapi_submis_rows}, indent=2)

@dataclass
class AssignmentsValidationPipelineFeedbackNoteRecord:
    """Business Invariant Validator record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_vapi_stage: str = "PUBLISHED"
    peer_variance_vapi: float = 20.6
    asg_vapi_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "vapi", "feedback_note"])
    asg_vapi_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_vapi(self, weight: float = 1.5) -> float:
        """Evaluate vapi weighted peer_variance score for FeedbackNote."""
        asg_vapi_feedba_raw = (self.peer_variance_vapi * weight) + 4.6
        asg_vapi_feedba_clamped = max(16.0, min(180.0, asg_vapi_feedba_raw))
        return round(asg_vapi_feedba_clamped, 4)

    def validate_feedback_note_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote validation_pipeline invariants and peer_variance bounds [16.0, 180.0]."""
        asg_vapi_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_vapi_feedba_issues.append("ASG-vapi-06: missing feedback_note_id")
        if self.peer_variance_vapi < 16.0 or self.peer_variance_vapi > 180.0:
            asg_vapi_feedba_issues.append(f"ASG-vapi-06: peer_variance={self.peer_variance_vapi} outside [16.0, 180.0]")
        if self.assignments_vapi_stage not in ASG_VALIDATION_PIPELINE_STATES:
            asg_vapi_feedba_issues.append(f"ASG-vapi-06: invalid stage {self.assignments_vapi_stage}")
        return len(asg_vapi_feedba_issues) == 0, asg_vapi_feedba_issues


class AssignmentsValidationPipelineFeedbackNoteProcessor:
    """Business Invariant Validator processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 180
    ASG_FEEDBACK_NOTE_FACTOR = 1.5

    def __init__(self):
        self._asg_vapi_feedba_registry: Dict[str, AssignmentsValidationPipelineFeedbackNoteRecord] = {}
        self._asg_vapi_feedba_audit: List[str] = []

    def upsert_feedback_note_vapi(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsValidationPipelineFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in validation_pipeline."""
        asg_vapi_feedba_rec = AssignmentsValidationPipelineFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_vapi_stage=stage,
            peer_variance_vapi=float(value),
        )
        self._asg_vapi_feedba_registry[rec_id] = asg_vapi_feedba_rec
        self._asg_vapi_feedba_audit.append(f"ASG:vapi:FeedbackNote:{rec_id}={value:.2f}")
        return asg_vapi_feedba_rec

    def entropy_feedback_note_buckets(self, asg_vapi_feedba_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for FeedbackNote."""
        if not asg_vapi_feedba_points:
            return {"entity": "FeedbackNote", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        asg_vapi_feedba_lo, asg_vapi_feedba_hi = min(asg_vapi_feedba_points), max(asg_vapi_feedba_points)
        asg_vapi_feedba_span = (asg_vapi_feedba_hi - asg_vapi_feedba_lo) or 1.0
        asg_vapi_feedba_hist = [0] * bins
        for asg_vapi_feedba_p in asg_vapi_feedba_points:
            asg_vapi_feedba_bi = min(bins - 1, int(((asg_vapi_feedba_p - asg_vapi_feedba_lo) / asg_vapi_feedba_span) * bins))
            asg_vapi_feedba_hist[asg_vapi_feedba_bi] += 1
        asg_vapi_feedba_tot = float(len(asg_vapi_feedba_points))
        asg_vapi_feedba_ent = -sum((c / asg_vapi_feedba_tot) * math.log2(c / asg_vapi_feedba_tot) for c in asg_vapi_feedba_hist if c > 0)
        return {
            "entity": "FeedbackNote",
            "bins": asg_vapi_feedba_hist,
            "entropy": round(asg_vapi_feedba_ent, 4),
        }

    def filter_feedback_note_above_vapi(self, min_peer_variance: float = 33.5) -> List[AssignmentsValidationPipelineFeedbackNoteRecord]:
        """Return FeedbackNote records in validation_pipeline where peer_variance_vapi >= threshold."""
        return [r for r in self._asg_vapi_feedba_registry.values() if r.peer_variance_vapi >= min_peer_variance]

    def export_feedback_note_snapshot_vapi(self) -> str:
        """Serialize FeedbackNote validation_pipeline registry state as JSON snapshot."""
        asg_vapi_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_vapi_stage,
                "peer_variance": r.peer_variance_vapi,
                "score": r.compute_feedback_note_score_vapi(),
            }
            for r in self._asg_vapi_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "validation_pipeline", "entity": "FeedbackNote", "rows": asg_vapi_feedba_rows}, indent=2)
