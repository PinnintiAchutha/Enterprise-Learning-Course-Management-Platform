"""Enterprise LMS Assignments: Analytical Report Aggregator.

Domain Code: ASG | Module: assignments.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_REPORT_AGGREGATOR_VERSION = "2.6.9"
ASG_REPORT_AGGREGATOR_SEED = 149
ASG_REPORT_AGGREGATOR_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_REPORT_AGGREGATOR_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsReportAggregatorDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.74
    peer_variance: float = 2.45
    completion_ratio: float = 69.0
    rubric_score: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_report_aggregator_149"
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

class AssignmentsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Assignments (ASG)."""

    def __init__(self, capacity: int = 249):
        self.capacity = capacity
        self._assignments_report_aggregator_items: Dict[str, AssignmentsReportAggregatorDescriptor] = {}
        self._assignments_report_aggregator_events: List[str] = []

    def register_homework_task_asg(self, item: AssignmentsReportAggregatorDescriptor) -> AssignmentsReportAggregatorDescriptor:
        """Register HomeworkTask descriptor inside Assignments report_aggregator."""
        uid = item.assignments_uid
        self._assignments_report_aggregator_items[uid] = item
        self._assignments_report_aggregator_events.append(f"ASG:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_rubric_mapping_asg(self) -> Dict[str, Any]:
        """Summarize late_penalty and peer_variance across registered RubricMapping records."""
        items = list(self._assignments_report_aggregator_items.values())
        if not items:
            return {"domain": "assignments", "archetype": "report_aggregator", "count": 0, "late_penalty_avg": 0.0}
        avg_m0 = sum(getattr(it, "late_penalty", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peer_variance", 0.0) for it in items) / len(items)
        return {
            "domain": "assignments",
            "archetype": "report_aggregator",
            "count": len(items),
            "late_penalty_avg": round(avg_m0, 4),
            "peer_variance_avg": round(avg_m1, 4),
        }

@dataclass
class AssignmentsReportAggregatorHomeworkTaskRecord:
    """Analytical Report Aggregator record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_reag_stage: str = "DRAFTED"
    late_penalty_reag: float = 27.4
    asg_reag_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "reag", "homework_task"])
    asg_reag_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_reag(self, weight: float = 1.64) -> float:
        """Evaluate reag weighted late_penalty score for HomeworkTask."""
        asg_reag_homewo_raw = (self.late_penalty_reag * weight) + 2.4
        asg_reag_homewo_clamped = max(25.0, min(199.0, asg_reag_homewo_raw))
        return round(asg_reag_homewo_clamped, 4)

    def validate_homework_task_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask report_aggregator invariants and late_penalty bounds [25.0, 199.0]."""
        asg_reag_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_reag_homewo_issues.append("ASG-reag-01: missing homework_task_id")
        if self.late_penalty_reag < 25.0 or self.late_penalty_reag > 199.0:
            asg_reag_homewo_issues.append(f"ASG-reag-01: late_penalty={self.late_penalty_reag} outside [25.0, 199.0]")
        if self.assignments_reag_stage not in ASG_REPORT_AGGREGATOR_STATES:
            asg_reag_homewo_issues.append(f"ASG-reag-01: invalid stage {self.assignments_reag_stage}")
        return len(asg_reag_homewo_issues) == 0, asg_reag_homewo_issues


class AssignmentsReportAggregatorHomeworkTaskProcessor:
    """Analytical Report Aggregator processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 199
    ASG_HOMEWORK_TASK_FACTOR = 1.64

    def __init__(self):
        self._asg_reag_homewo_registry: Dict[str, AssignmentsReportAggregatorHomeworkTaskRecord] = {}
        self._asg_reag_homewo_audit: List[str] = []

    def upsert_homework_task_reag(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsReportAggregatorHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in report_aggregator."""
        asg_reag_homewo_rec = AssignmentsReportAggregatorHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_reag_stage=stage,
            late_penalty_reag=float(value),
        )
        self._asg_reag_homewo_registry[rec_id] = asg_reag_homewo_rec
        self._asg_reag_homewo_audit.append(f"ASG:reag:HomeworkTask:{rec_id}={value:.2f}")
        return asg_reag_homewo_rec

    def smooth_homework_task_series(self, asg_reag_homewo_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over HomeworkTask late_penalty time series."""
        if not asg_reag_homewo_series:
            return {"entity": "HomeworkTask", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        asg_reag_homewo_ema = asg_reag_homewo_series[0] * self.ASG_HOMEWORK_TASK_FACTOR
        asg_reag_homewo_prev = asg_reag_homewo_ema
        for asg_reag_homewo_pt in asg_reag_homewo_series[1:]:
            asg_reag_homewo_prev = asg_reag_homewo_ema
            asg_reag_homewo_adj = (asg_reag_homewo_pt * self.ASG_HOMEWORK_TASK_FACTOR) + 2.4
            asg_reag_homewo_ema = (alpha * asg_reag_homewo_adj) + ((1.0 - alpha) * asg_reag_homewo_ema)
        return {
            "entity": "HomeworkTask",
            "metric": "late_penalty",
            "ema": round(asg_reag_homewo_ema, 4),
            "slope": round(asg_reag_homewo_ema - asg_reag_homewo_prev, 4),
        }

    def filter_homework_task_above_reag(self, min_late_penalty: float = 25.0) -> List[AssignmentsReportAggregatorHomeworkTaskRecord]:
        """Return HomeworkTask records in report_aggregator where late_penalty_reag >= threshold."""
        return [r for r in self._asg_reag_homewo_registry.values() if r.late_penalty_reag >= min_late_penalty]

    def export_homework_task_snapshot_reag(self) -> str:
        """Serialize HomeworkTask report_aggregator registry state as JSON snapshot."""
        asg_reag_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_reag_stage,
                "late_penalty": r.late_penalty_reag,
                "score": r.compute_homework_task_score_reag(),
            }
            for r in self._asg_reag_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "report_aggregator", "entity": "HomeworkTask", "rows": asg_reag_homewo_rows}, indent=2)

@dataclass
class AssignmentsReportAggregatorRubricMappingRecord:
    """Analytical Report Aggregator record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_reag_stage: str = "PUBLISHED"
    peer_variance_reag: float = 14.2
    asg_reag_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "reag", "rubric_mapping"])
    asg_reag_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_reag(self, weight: float = 1.81) -> float:
        """Evaluate reag weighted peer_variance score for RubricMapping."""
        asg_reag_rubric_raw = (self.peer_variance_reag * weight) + 3.2
        asg_reag_rubric_clamped = max(11.0, min(78.0, asg_reag_rubric_raw))
        return round(asg_reag_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping report_aggregator invariants and peer_variance bounds [11.0, 78.0]."""
        asg_reag_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_reag_rubric_issues.append("ASG-reag-02: missing rubric_mapping_id")
        if self.peer_variance_reag < 11.0 or self.peer_variance_reag > 78.0:
            asg_reag_rubric_issues.append(f"ASG-reag-02: peer_variance={self.peer_variance_reag} outside [11.0, 78.0]")
        if self.assignments_reag_stage not in ASG_REPORT_AGGREGATOR_STATES:
            asg_reag_rubric_issues.append(f"ASG-reag-02: invalid stage {self.assignments_reag_stage}")
        return len(asg_reag_rubric_issues) == 0, asg_reag_rubric_issues


class AssignmentsReportAggregatorRubricMappingProcessor:
    """Analytical Report Aggregator processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 78
    ASG_RUBRIC_MAPPING_FACTOR = 1.81

    def __init__(self):
        self._asg_reag_rubric_registry: Dict[str, AssignmentsReportAggregatorRubricMappingRecord] = {}
        self._asg_reag_rubric_audit: List[str] = []

    def upsert_rubric_mapping_reag(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsReportAggregatorRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in report_aggregator."""
        asg_reag_rubric_rec = AssignmentsReportAggregatorRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_reag_stage=stage,
            peer_variance_reag=float(value),
        )
        self._asg_reag_rubric_registry[rec_id] = asg_reag_rubric_rec
        self._asg_reag_rubric_audit.append(f"ASG:reag:RubricMapping:{rec_id}={value:.2f}")
        return asg_reag_rubric_rec

    def quantiles_rubric_mapping_band(self, asg_reag_rubric_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RubricMapping peer_variance."""
        if not asg_reag_rubric_values:
            return {"entity": "RubricMapping", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_reag_rubric_sorted = sorted(round(v * self.ASG_RUBRIC_MAPPING_FACTOR + 3.2, 4) for v in asg_reag_rubric_values)
        asg_reag_rubric_k = len(asg_reag_rubric_sorted) - 1
        asg_reag_rubric_p25 = asg_reag_rubric_sorted[int(0.25 * asg_reag_rubric_k)]
        asg_reag_rubric_p50 = asg_reag_rubric_sorted[int(0.50 * asg_reag_rubric_k)]
        asg_reag_rubric_p90 = asg_reag_rubric_sorted[int(0.90 * asg_reag_rubric_k)]
        return {
            "entity": "RubricMapping",
            "metric": "peer_variance",
            "p25": asg_reag_rubric_p25,
            "p50": asg_reag_rubric_p50,
            "p90": asg_reag_rubric_p90,
        }

    def filter_rubric_mapping_above_reag(self, min_peer_variance: float = 14.5) -> List[AssignmentsReportAggregatorRubricMappingRecord]:
        """Return RubricMapping records in report_aggregator where peer_variance_reag >= threshold."""
        return [r for r in self._asg_reag_rubric_registry.values() if r.peer_variance_reag >= min_peer_variance]

    def export_rubric_mapping_snapshot_reag(self) -> str:
        """Serialize RubricMapping report_aggregator registry state as JSON snapshot."""
        asg_reag_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_reag_stage,
                "peer_variance": r.peer_variance_reag,
                "score": r.compute_rubric_mapping_score_reag(),
            }
            for r in self._asg_reag_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "report_aggregator", "entity": "RubricMapping", "rows": asg_reag_rubric_rows}, indent=2)

@dataclass
class AssignmentsReportAggregatorPeerReviewSlotRecord:
    """Analytical Report Aggregator record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_reag_stage: str = "REVIEWED"
    completion_ratio_reag: float = 26.0
    asg_reag_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "reag", "peer_review_slot"])
    asg_reag_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_reag(self, weight: float = 1.13) -> float:
        """Evaluate reag weighted completion_ratio score for PeerReviewSlot."""
        asg_reag_peer_r_raw = (self.completion_ratio_reag * weight) + 4.0
        asg_reag_peer_r_clamped = max(22.0, min(107.0, asg_reag_peer_r_raw))
        return round(asg_reag_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot report_aggregator invariants and completion_ratio bounds [22.0, 107.0]."""
        asg_reag_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_reag_peer_r_issues.append("ASG-reag-03: missing peer_review_slot_id")
        if self.completion_ratio_reag < 22.0 or self.completion_ratio_reag > 107.0:
            asg_reag_peer_r_issues.append(f"ASG-reag-03: completion_ratio={self.completion_ratio_reag} outside [22.0, 107.0]")
        if self.assignments_reag_stage not in ASG_REPORT_AGGREGATOR_STATES:
            asg_reag_peer_r_issues.append(f"ASG-reag-03: invalid stage {self.assignments_reag_stage}")
        return len(asg_reag_peer_r_issues) == 0, asg_reag_peer_r_issues


class AssignmentsReportAggregatorPeerReviewSlotProcessor:
    """Analytical Report Aggregator processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 107
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.13

    def __init__(self):
        self._asg_reag_peer_r_registry: Dict[str, AssignmentsReportAggregatorPeerReviewSlotRecord] = {}
        self._asg_reag_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_reag(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsReportAggregatorPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in report_aggregator."""
        asg_reag_peer_r_rec = AssignmentsReportAggregatorPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_reag_stage=stage,
            completion_ratio_reag=float(value),
        )
        self._asg_reag_peer_r_registry[rec_id] = asg_reag_peer_r_rec
        self._asg_reag_peer_r_audit.append(f"ASG:reag:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_reag_peer_r_rec

    def audit_peer_review_slot_drift(self, asg_reag_peer_r_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PeerReviewSlot threshold drift and integrity digest."""
        asg_reag_peer_r_breaches = [x for x in asg_reag_peer_r_obs if x < 22.0 or x > 107.0]
        asg_reag_peer_r_digest_src = f"ASG:reag:PeerReviewSlot:{len(asg_reag_peer_r_obs)}:{len(asg_reag_peer_r_breaches)}"
        asg_reag_peer_r_digest = hashlib.sha256(asg_reag_peer_r_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_reag_peer_r_ratio = round(len(asg_reag_peer_r_breaches) / float(len(asg_reag_peer_r_obs)), 4) if asg_reag_peer_r_obs else 0.0
        return {
            "entity": "PeerReviewSlot",
            "total": len(asg_reag_peer_r_obs),
            "breaches": len(asg_reag_peer_r_breaches),
            "breach_ratio": asg_reag_peer_r_ratio,
            "digest": asg_reag_peer_r_digest,
        }

    def filter_peer_review_slot_above_reag(self, min_completion_ratio: float = 29.0) -> List[AssignmentsReportAggregatorPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in report_aggregator where completion_ratio_reag >= threshold."""
        return [r for r in self._asg_reag_peer_r_registry.values() if r.completion_ratio_reag >= min_completion_ratio]

    def export_peer_review_slot_snapshot_reag(self) -> str:
        """Serialize PeerReviewSlot report_aggregator registry state as JSON snapshot."""
        asg_reag_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_reag_stage,
                "completion_ratio": r.completion_ratio_reag,
                "score": r.compute_peer_review_slot_score_reag(),
            }
            for r in self._asg_reag_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "report_aggregator", "entity": "PeerReviewSlot", "rows": asg_reag_peer_r_rows}, indent=2)

@dataclass
class AssignmentsReportAggregatorPenaltyWindowRecord:
    """Analytical Report Aggregator record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_reag_stage: str = "LOCKED"
    rubric_score_reag: float = 8.1
    asg_reag_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "reag", "penalty_window"])
    asg_reag_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_reag(self, weight: float = 1.3) -> float:
        """Evaluate reag weighted rubric_score score for PenaltyWindow."""
        asg_reag_penalt_raw = (self.rubric_score_reag * weight) + 0.1
        asg_reag_penalt_clamped = max(8.0, min(136.0, asg_reag_penalt_raw))
        return round(asg_reag_penalt_clamped, 4)

    def validate_penalty_window_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow report_aggregator invariants and rubric_score bounds [8.0, 136.0]."""
        asg_reag_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_reag_penalt_issues.append("ASG-reag-04: missing penalty_window_id")
        if self.rubric_score_reag < 8.0 or self.rubric_score_reag > 136.0:
            asg_reag_penalt_issues.append(f"ASG-reag-04: rubric_score={self.rubric_score_reag} outside [8.0, 136.0]")
        if self.assignments_reag_stage not in ASG_REPORT_AGGREGATOR_STATES:
            asg_reag_penalt_issues.append(f"ASG-reag-04: invalid stage {self.assignments_reag_stage}")
        return len(asg_reag_penalt_issues) == 0, asg_reag_penalt_issues


class AssignmentsReportAggregatorPenaltyWindowProcessor:
    """Analytical Report Aggregator processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 136
    ASG_PENALTY_WINDOW_FACTOR = 1.3

    def __init__(self):
        self._asg_reag_penalt_registry: Dict[str, AssignmentsReportAggregatorPenaltyWindowRecord] = {}
        self._asg_reag_penalt_audit: List[str] = []

    def upsert_penalty_window_reag(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsReportAggregatorPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in report_aggregator."""
        asg_reag_penalt_rec = AssignmentsReportAggregatorPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_reag_stage=stage,
            rubric_score_reag=float(value),
        )
        self._asg_reag_penalt_registry[rec_id] = asg_reag_penalt_rec
        self._asg_reag_penalt_audit.append(f"ASG:reag:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_reag_penalt_rec

    def entropy_penalty_window_buckets(self, asg_reag_penalt_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PenaltyWindow."""
        if not asg_reag_penalt_points:
            return {"entity": "PenaltyWindow", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        asg_reag_penalt_lo, asg_reag_penalt_hi = min(asg_reag_penalt_points), max(asg_reag_penalt_points)
        asg_reag_penalt_span = (asg_reag_penalt_hi - asg_reag_penalt_lo) or 1.0
        asg_reag_penalt_hist = [0] * bins
        for asg_reag_penalt_p in asg_reag_penalt_points:
            asg_reag_penalt_bi = min(bins - 1, int(((asg_reag_penalt_p - asg_reag_penalt_lo) / asg_reag_penalt_span) * bins))
            asg_reag_penalt_hist[asg_reag_penalt_bi] += 1
        asg_reag_penalt_tot = float(len(asg_reag_penalt_points))
        asg_reag_penalt_ent = -sum((c / asg_reag_penalt_tot) * math.log2(c / asg_reag_penalt_tot) for c in asg_reag_penalt_hist if c > 0)
        return {
            "entity": "PenaltyWindow",
            "bins": asg_reag_penalt_hist,
            "entropy": round(asg_reag_penalt_ent, 4),
        }

    def filter_penalty_window_above_reag(self, min_rubric_score: float = 18.5) -> List[AssignmentsReportAggregatorPenaltyWindowRecord]:
        """Return PenaltyWindow records in report_aggregator where rubric_score_reag >= threshold."""
        return [r for r in self._asg_reag_penalt_registry.values() if r.rubric_score_reag >= min_rubric_score]

    def export_penalty_window_snapshot_reag(self) -> str:
        """Serialize PenaltyWindow report_aggregator registry state as JSON snapshot."""
        asg_reag_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_reag_stage,
                "rubric_score": r.rubric_score_reag,
                "score": r.compute_penalty_window_score_reag(),
            }
            for r in self._asg_reag_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "report_aggregator", "entity": "PenaltyWindow", "rows": asg_reag_penalt_rows}, indent=2)

@dataclass
class AssignmentsReportAggregatorSubmissionQuotaRecord:
    """Analytical Report Aggregator record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_reag_stage: str = "DRAFTED"
    late_penalty_reag: float = 19.9
    asg_reag_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "reag", "submission_quota"])
    asg_reag_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_reag(self, weight: float = 1.47) -> float:
        """Evaluate reag weighted late_penalty score for SubmissionQuota."""
        asg_reag_submis_raw = (self.late_penalty_reag * weight) + 0.9
        asg_reag_submis_clamped = max(19.0, min(165.0, asg_reag_submis_raw))
        return round(asg_reag_submis_clamped, 4)

    def validate_submission_quota_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota report_aggregator invariants and late_penalty bounds [19.0, 165.0]."""
        asg_reag_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_reag_submis_issues.append("ASG-reag-05: missing submission_quota_id")
        if self.late_penalty_reag < 19.0 or self.late_penalty_reag > 165.0:
            asg_reag_submis_issues.append(f"ASG-reag-05: late_penalty={self.late_penalty_reag} outside [19.0, 165.0]")
        if self.assignments_reag_stage not in ASG_REPORT_AGGREGATOR_STATES:
            asg_reag_submis_issues.append(f"ASG-reag-05: invalid stage {self.assignments_reag_stage}")
        return len(asg_reag_submis_issues) == 0, asg_reag_submis_issues


class AssignmentsReportAggregatorSubmissionQuotaProcessor:
    """Analytical Report Aggregator processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 165
    ASG_SUBMISSION_QUOTA_FACTOR = 1.47

    def __init__(self):
        self._asg_reag_submis_registry: Dict[str, AssignmentsReportAggregatorSubmissionQuotaRecord] = {}
        self._asg_reag_submis_audit: List[str] = []

    def upsert_submission_quota_reag(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsReportAggregatorSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in report_aggregator."""
        asg_reag_submis_rec = AssignmentsReportAggregatorSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_reag_stage=stage,
            late_penalty_reag=float(value),
        )
        self._asg_reag_submis_registry[rec_id] = asg_reag_submis_rec
        self._asg_reag_submis_audit.append(f"ASG:reag:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_reag_submis_rec

    def evaluate_submission_quota_cohort(self, asg_reag_submis_samples: List[float]) -> Dict[str, Any]:
        """Compute SubmissionQuota cohort dispersion and z-score outlier count."""
        if not asg_reag_submis_samples:
            return {"entity": "SubmissionQuota", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        asg_reag_submis_scaled = [round((v * self.ASG_SUBMISSION_QUOTA_FACTOR) + 0.9, 4) for v in asg_reag_submis_samples]
        asg_reag_submis_n = len(asg_reag_submis_scaled)
        asg_reag_submis_mean = sum(asg_reag_submis_scaled) / float(asg_reag_submis_n)
        asg_reag_submis_var = sum((x - asg_reag_submis_mean) ** 2 for x in asg_reag_submis_scaled) / float(asg_reag_submis_n)
        asg_reag_submis_std = math.sqrt(asg_reag_submis_var) or 1e-6
        asg_reag_submis_outliers = sum(1 for x in asg_reag_submis_scaled if abs(x - asg_reag_submis_mean) > 2.0 * asg_reag_submis_std)
        return {
            "entity": "SubmissionQuota",
            "metric": "late_penalty",
            "count": asg_reag_submis_n,
            "mean": round(asg_reag_submis_mean, 4),
            "std_dev": round(asg_reag_submis_std, 4),
            "outliers": asg_reag_submis_outliers,
        }

    def filter_submission_quota_above_reag(self, min_late_penalty: float = 33.0) -> List[AssignmentsReportAggregatorSubmissionQuotaRecord]:
        """Return SubmissionQuota records in report_aggregator where late_penalty_reag >= threshold."""
        return [r for r in self._asg_reag_submis_registry.values() if r.late_penalty_reag >= min_late_penalty]

    def export_submission_quota_snapshot_reag(self) -> str:
        """Serialize SubmissionQuota report_aggregator registry state as JSON snapshot."""
        asg_reag_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_reag_stage,
                "late_penalty": r.late_penalty_reag,
                "score": r.compute_submission_quota_score_reag(),
            }
            for r in self._asg_reag_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "report_aggregator", "entity": "SubmissionQuota", "rows": asg_reag_submis_rows}, indent=2)

@dataclass
class AssignmentsReportAggregatorFeedbackNoteRecord:
    """Analytical Report Aggregator record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_reag_stage: str = "PUBLISHED"
    peer_variance_reag: float = 6.7
    asg_reag_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "reag", "feedback_note"])
    asg_reag_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_reag(self, weight: float = 1.64) -> float:
        """Evaluate reag weighted peer_variance score for FeedbackNote."""
        asg_reag_feedba_raw = (self.peer_variance_reag * weight) + 1.7
        asg_reag_feedba_clamped = max(5.0, min(194.0, asg_reag_feedba_raw))
        return round(asg_reag_feedba_clamped, 4)

    def validate_feedback_note_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote report_aggregator invariants and peer_variance bounds [5.0, 194.0]."""
        asg_reag_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_reag_feedba_issues.append("ASG-reag-06: missing feedback_note_id")
        if self.peer_variance_reag < 5.0 or self.peer_variance_reag > 194.0:
            asg_reag_feedba_issues.append(f"ASG-reag-06: peer_variance={self.peer_variance_reag} outside [5.0, 194.0]")
        if self.assignments_reag_stage not in ASG_REPORT_AGGREGATOR_STATES:
            asg_reag_feedba_issues.append(f"ASG-reag-06: invalid stage {self.assignments_reag_stage}")
        return len(asg_reag_feedba_issues) == 0, asg_reag_feedba_issues


class AssignmentsReportAggregatorFeedbackNoteProcessor:
    """Analytical Report Aggregator processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 194
    ASG_FEEDBACK_NOTE_FACTOR = 1.64

    def __init__(self):
        self._asg_reag_feedba_registry: Dict[str, AssignmentsReportAggregatorFeedbackNoteRecord] = {}
        self._asg_reag_feedba_audit: List[str] = []

    def upsert_feedback_note_reag(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsReportAggregatorFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in report_aggregator."""
        asg_reag_feedba_rec = AssignmentsReportAggregatorFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_reag_stage=stage,
            peer_variance_reag=float(value),
        )
        self._asg_reag_feedba_registry[rec_id] = asg_reag_feedba_rec
        self._asg_reag_feedba_audit.append(f"ASG:reag:FeedbackNote:{rec_id}={value:.2f}")
        return asg_reag_feedba_rec

    def smooth_feedback_note_series(self, asg_reag_feedba_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over FeedbackNote peer_variance time series."""
        if not asg_reag_feedba_series:
            return {"entity": "FeedbackNote", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        asg_reag_feedba_ema = asg_reag_feedba_series[0] * self.ASG_FEEDBACK_NOTE_FACTOR
        asg_reag_feedba_prev = asg_reag_feedba_ema
        for asg_reag_feedba_pt in asg_reag_feedba_series[1:]:
            asg_reag_feedba_prev = asg_reag_feedba_ema
            asg_reag_feedba_adj = (asg_reag_feedba_pt * self.ASG_FEEDBACK_NOTE_FACTOR) + 1.7
            asg_reag_feedba_ema = (alpha * asg_reag_feedba_adj) + ((1.0 - alpha) * asg_reag_feedba_ema)
        return {
            "entity": "FeedbackNote",
            "metric": "peer_variance",
            "ema": round(asg_reag_feedba_ema, 4),
            "slope": round(asg_reag_feedba_ema - asg_reag_feedba_prev, 4),
        }

    def filter_feedback_note_above_reag(self, min_peer_variance: float = 22.5) -> List[AssignmentsReportAggregatorFeedbackNoteRecord]:
        """Return FeedbackNote records in report_aggregator where peer_variance_reag >= threshold."""
        return [r for r in self._asg_reag_feedba_registry.values() if r.peer_variance_reag >= min_peer_variance]

    def export_feedback_note_snapshot_reag(self) -> str:
        """Serialize FeedbackNote report_aggregator registry state as JSON snapshot."""
        asg_reag_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_reag_stage,
                "peer_variance": r.peer_variance_reag,
                "score": r.compute_feedback_note_score_reag(),
            }
            for r in self._asg_reag_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "report_aggregator", "entity": "FeedbackNote", "rows": asg_reag_feedba_rows}, indent=2)
