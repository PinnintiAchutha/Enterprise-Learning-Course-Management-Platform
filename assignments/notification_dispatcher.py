"""Enterprise LMS Assignments: Alert & Notification Dispatcher.

Domain Code: ASG | Module: assignments.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_NOTIFICATION_DISPATCHER_VERSION = "2.6.6"
ASG_NOTIFICATION_DISPATCHER_SEED = 226
ASG_NOTIFICATION_DISPATCHER_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_NOTIFICATION_DISPATCHER_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsNotificationDispatcherDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.51
    peer_variance: float = 1.8
    completion_ratio: float = 56.0
    rubric_score: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_notification_dispatcher_226"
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

class AssignmentsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Assignments (ASG)."""

    def __init__(self, capacity: int = 326):
        self.capacity = capacity
        self._assignments_notification_dispatcher_items: Dict[str, AssignmentsNotificationDispatcherDescriptor] = {}
        self._assignments_notification_dispatcher_events: List[str] = []

    def register_homework_task_asg(self, item: AssignmentsNotificationDispatcherDescriptor) -> AssignmentsNotificationDispatcherDescriptor:
        """Register HomeworkTask descriptor inside Assignments notification_dispatcher."""
        uid = item.assignments_uid
        self._assignments_notification_dispatcher_items[uid] = item
        self._assignments_notification_dispatcher_events.append(f"ASG:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_rubric_mapping_asg(self) -> Dict[str, Any]:
        """Summarize late_penalty and peer_variance across registered RubricMapping records."""
        items = list(self._assignments_notification_dispatcher_items.values())
        if not items:
            return {"domain": "assignments", "archetype": "notification_dispatcher", "count": 0, "late_penalty_avg": 0.0}
        avg_m0 = sum(getattr(it, "late_penalty", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peer_variance", 0.0) for it in items) / len(items)
        return {
            "domain": "assignments",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "late_penalty_avg": round(avg_m0, 4),
            "peer_variance_avg": round(avg_m1, 4),
        }

@dataclass
class AssignmentsNotificationDispatcherHomeworkTaskRecord:
    """Alert & Notification Dispatcher record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_nodi_stage: str = "DRAFTED"
    late_penalty_nodi: float = 4.0
    asg_nodi_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "nodi", "homework_task"])
    asg_nodi_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_nodi(self, weight: float = 1.56) -> float:
        """Evaluate nodi weighted late_penalty score for HomeworkTask."""
        asg_nodi_homewo_raw = (self.late_penalty_nodi * weight) + 2.0
        asg_nodi_homewo_clamped = max(2.0, min(126.0, asg_nodi_homewo_raw))
        return round(asg_nodi_homewo_clamped, 4)

    def validate_homework_task_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask notification_dispatcher invariants and late_penalty bounds [2.0, 126.0]."""
        asg_nodi_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_nodi_homewo_issues.append("ASG-nodi-01: missing homework_task_id")
        if self.late_penalty_nodi < 2.0 or self.late_penalty_nodi > 126.0:
            asg_nodi_homewo_issues.append(f"ASG-nodi-01: late_penalty={self.late_penalty_nodi} outside [2.0, 126.0]")
        if self.assignments_nodi_stage not in ASG_NOTIFICATION_DISPATCHER_STATES:
            asg_nodi_homewo_issues.append(f"ASG-nodi-01: invalid stage {self.assignments_nodi_stage}")
        return len(asg_nodi_homewo_issues) == 0, asg_nodi_homewo_issues


class AssignmentsNotificationDispatcherHomeworkTaskProcessor:
    """Alert & Notification Dispatcher processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 126
    ASG_HOMEWORK_TASK_FACTOR = 1.56

    def __init__(self):
        self._asg_nodi_homewo_registry: Dict[str, AssignmentsNotificationDispatcherHomeworkTaskRecord] = {}
        self._asg_nodi_homewo_audit: List[str] = []

    def upsert_homework_task_nodi(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsNotificationDispatcherHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in notification_dispatcher."""
        asg_nodi_homewo_rec = AssignmentsNotificationDispatcherHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_nodi_stage=stage,
            late_penalty_nodi=float(value),
        )
        self._asg_nodi_homewo_registry[rec_id] = asg_nodi_homewo_rec
        self._asg_nodi_homewo_audit.append(f"ASG:nodi:HomeworkTask:{rec_id}={value:.2f}")
        return asg_nodi_homewo_rec

    def quantiles_homework_task_band(self, asg_nodi_homewo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HomeworkTask late_penalty."""
        if not asg_nodi_homewo_values:
            return {"entity": "HomeworkTask", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_nodi_homewo_sorted = sorted(round(v * self.ASG_HOMEWORK_TASK_FACTOR + 2.0, 4) for v in asg_nodi_homewo_values)
        asg_nodi_homewo_k = len(asg_nodi_homewo_sorted) - 1
        asg_nodi_homewo_p25 = asg_nodi_homewo_sorted[int(0.25 * asg_nodi_homewo_k)]
        asg_nodi_homewo_p50 = asg_nodi_homewo_sorted[int(0.50 * asg_nodi_homewo_k)]
        asg_nodi_homewo_p90 = asg_nodi_homewo_sorted[int(0.90 * asg_nodi_homewo_k)]
        return {
            "entity": "HomeworkTask",
            "metric": "late_penalty",
            "p25": asg_nodi_homewo_p25,
            "p50": asg_nodi_homewo_p50,
            "p90": asg_nodi_homewo_p90,
        }

    def filter_homework_task_above_nodi(self, min_late_penalty: float = 2.0) -> List[AssignmentsNotificationDispatcherHomeworkTaskRecord]:
        """Return HomeworkTask records in notification_dispatcher where late_penalty_nodi >= threshold."""
        return [r for r in self._asg_nodi_homewo_registry.values() if r.late_penalty_nodi >= min_late_penalty]

    def export_homework_task_snapshot_nodi(self) -> str:
        """Serialize HomeworkTask notification_dispatcher registry state as JSON snapshot."""
        asg_nodi_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_nodi_stage,
                "late_penalty": r.late_penalty_nodi,
                "score": r.compute_homework_task_score_nodi(),
            }
            for r in self._asg_nodi_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "notification_dispatcher", "entity": "HomeworkTask", "rows": asg_nodi_homewo_rows}, indent=2)

@dataclass
class AssignmentsNotificationDispatcherRubricMappingRecord:
    """Alert & Notification Dispatcher record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_nodi_stage: str = "PUBLISHED"
    peer_variance_nodi: float = 14.1
    asg_nodi_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "nodi", "rubric_mapping"])
    asg_nodi_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_nodi(self, weight: float = 1.73) -> float:
        """Evaluate nodi weighted peer_variance score for RubricMapping."""
        asg_nodi_rubric_raw = (self.peer_variance_nodi * weight) + 1.1
        asg_nodi_rubric_clamped = max(13.0, min(155.0, asg_nodi_rubric_raw))
        return round(asg_nodi_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping notification_dispatcher invariants and peer_variance bounds [13.0, 155.0]."""
        asg_nodi_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_nodi_rubric_issues.append("ASG-nodi-02: missing rubric_mapping_id")
        if self.peer_variance_nodi < 13.0 or self.peer_variance_nodi > 155.0:
            asg_nodi_rubric_issues.append(f"ASG-nodi-02: peer_variance={self.peer_variance_nodi} outside [13.0, 155.0]")
        if self.assignments_nodi_stage not in ASG_NOTIFICATION_DISPATCHER_STATES:
            asg_nodi_rubric_issues.append(f"ASG-nodi-02: invalid stage {self.assignments_nodi_stage}")
        return len(asg_nodi_rubric_issues) == 0, asg_nodi_rubric_issues


class AssignmentsNotificationDispatcherRubricMappingProcessor:
    """Alert & Notification Dispatcher processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 155
    ASG_RUBRIC_MAPPING_FACTOR = 1.73

    def __init__(self):
        self._asg_nodi_rubric_registry: Dict[str, AssignmentsNotificationDispatcherRubricMappingRecord] = {}
        self._asg_nodi_rubric_audit: List[str] = []

    def upsert_rubric_mapping_nodi(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsNotificationDispatcherRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in notification_dispatcher."""
        asg_nodi_rubric_rec = AssignmentsNotificationDispatcherRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_nodi_stage=stage,
            peer_variance_nodi=float(value),
        )
        self._asg_nodi_rubric_registry[rec_id] = asg_nodi_rubric_rec
        self._asg_nodi_rubric_audit.append(f"ASG:nodi:RubricMapping:{rec_id}={value:.2f}")
        return asg_nodi_rubric_rec

    def audit_rubric_mapping_drift(self, asg_nodi_rubric_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RubricMapping threshold drift and integrity digest."""
        asg_nodi_rubric_breaches = [x for x in asg_nodi_rubric_obs if x < 13.0 or x > 155.0]
        asg_nodi_rubric_digest_src = f"ASG:nodi:RubricMapping:{len(asg_nodi_rubric_obs)}:{len(asg_nodi_rubric_breaches)}"
        asg_nodi_rubric_digest = hashlib.sha256(asg_nodi_rubric_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_nodi_rubric_ratio = round(len(asg_nodi_rubric_breaches) / float(len(asg_nodi_rubric_obs)), 4) if asg_nodi_rubric_obs else 0.0
        return {
            "entity": "RubricMapping",
            "total": len(asg_nodi_rubric_obs),
            "breaches": len(asg_nodi_rubric_breaches),
            "breach_ratio": asg_nodi_rubric_ratio,
            "digest": asg_nodi_rubric_digest,
        }

    def filter_rubric_mapping_above_nodi(self, min_peer_variance: float = 16.5) -> List[AssignmentsNotificationDispatcherRubricMappingRecord]:
        """Return RubricMapping records in notification_dispatcher where peer_variance_nodi >= threshold."""
        return [r for r in self._asg_nodi_rubric_registry.values() if r.peer_variance_nodi >= min_peer_variance]

    def export_rubric_mapping_snapshot_nodi(self) -> str:
        """Serialize RubricMapping notification_dispatcher registry state as JSON snapshot."""
        asg_nodi_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_nodi_stage,
                "peer_variance": r.peer_variance_nodi,
                "score": r.compute_rubric_mapping_score_nodi(),
            }
            for r in self._asg_nodi_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "notification_dispatcher", "entity": "RubricMapping", "rows": asg_nodi_rubric_rows}, indent=2)

@dataclass
class AssignmentsNotificationDispatcherPeerReviewSlotRecord:
    """Alert & Notification Dispatcher record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_nodi_stage: str = "REVIEWED"
    completion_ratio_nodi: float = 24.2
    asg_nodi_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "nodi", "peer_review_slot"])
    asg_nodi_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_nodi(self, weight: float = 1.05) -> float:
        """Evaluate nodi weighted completion_ratio score for PeerReviewSlot."""
        asg_nodi_peer_r_raw = (self.completion_ratio_nodi * weight) + 0.2
        asg_nodi_peer_r_clamped = max(24.0, min(184.0, asg_nodi_peer_r_raw))
        return round(asg_nodi_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot notification_dispatcher invariants and completion_ratio bounds [24.0, 184.0]."""
        asg_nodi_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_nodi_peer_r_issues.append("ASG-nodi-03: missing peer_review_slot_id")
        if self.completion_ratio_nodi < 24.0 or self.completion_ratio_nodi > 184.0:
            asg_nodi_peer_r_issues.append(f"ASG-nodi-03: completion_ratio={self.completion_ratio_nodi} outside [24.0, 184.0]")
        if self.assignments_nodi_stage not in ASG_NOTIFICATION_DISPATCHER_STATES:
            asg_nodi_peer_r_issues.append(f"ASG-nodi-03: invalid stage {self.assignments_nodi_stage}")
        return len(asg_nodi_peer_r_issues) == 0, asg_nodi_peer_r_issues


class AssignmentsNotificationDispatcherPeerReviewSlotProcessor:
    """Alert & Notification Dispatcher processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 184
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.05

    def __init__(self):
        self._asg_nodi_peer_r_registry: Dict[str, AssignmentsNotificationDispatcherPeerReviewSlotRecord] = {}
        self._asg_nodi_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_nodi(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsNotificationDispatcherPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in notification_dispatcher."""
        asg_nodi_peer_r_rec = AssignmentsNotificationDispatcherPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_nodi_stage=stage,
            completion_ratio_nodi=float(value),
        )
        self._asg_nodi_peer_r_registry[rec_id] = asg_nodi_peer_r_rec
        self._asg_nodi_peer_r_audit.append(f"ASG:nodi:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_nodi_peer_r_rec

    def entropy_peer_review_slot_buckets(self, asg_nodi_peer_r_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for PeerReviewSlot."""
        if not asg_nodi_peer_r_points:
            return {"entity": "PeerReviewSlot", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        asg_nodi_peer_r_lo, asg_nodi_peer_r_hi = min(asg_nodi_peer_r_points), max(asg_nodi_peer_r_points)
        asg_nodi_peer_r_span = (asg_nodi_peer_r_hi - asg_nodi_peer_r_lo) or 1.0
        asg_nodi_peer_r_hist = [0] * bins
        for asg_nodi_peer_r_p in asg_nodi_peer_r_points:
            asg_nodi_peer_r_bi = min(bins - 1, int(((asg_nodi_peer_r_p - asg_nodi_peer_r_lo) / asg_nodi_peer_r_span) * bins))
            asg_nodi_peer_r_hist[asg_nodi_peer_r_bi] += 1
        asg_nodi_peer_r_tot = float(len(asg_nodi_peer_r_points))
        asg_nodi_peer_r_ent = -sum((c / asg_nodi_peer_r_tot) * math.log2(c / asg_nodi_peer_r_tot) for c in asg_nodi_peer_r_hist if c > 0)
        return {
            "entity": "PeerReviewSlot",
            "bins": asg_nodi_peer_r_hist,
            "entropy": round(asg_nodi_peer_r_ent, 4),
        }

    def filter_peer_review_slot_above_nodi(self, min_completion_ratio: float = 31.0) -> List[AssignmentsNotificationDispatcherPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in notification_dispatcher where completion_ratio_nodi >= threshold."""
        return [r for r in self._asg_nodi_peer_r_registry.values() if r.completion_ratio_nodi >= min_completion_ratio]

    def export_peer_review_slot_snapshot_nodi(self) -> str:
        """Serialize PeerReviewSlot notification_dispatcher registry state as JSON snapshot."""
        asg_nodi_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_nodi_stage,
                "completion_ratio": r.completion_ratio_nodi,
                "score": r.compute_peer_review_slot_score_nodi(),
            }
            for r in self._asg_nodi_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "notification_dispatcher", "entity": "PeerReviewSlot", "rows": asg_nodi_peer_r_rows}, indent=2)

@dataclass
class AssignmentsNotificationDispatcherPenaltyWindowRecord:
    """Alert & Notification Dispatcher record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_nodi_stage: str = "LOCKED"
    rubric_score_nodi: float = 14.0
    asg_nodi_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "nodi", "penalty_window"])
    asg_nodi_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_nodi(self, weight: float = 1.22) -> float:
        """Evaluate nodi weighted rubric_score score for PenaltyWindow."""
        asg_nodi_penalt_raw = (self.rubric_score_nodi * weight) + 4.0
        asg_nodi_penalt_clamped = max(10.0, min(63.0, asg_nodi_penalt_raw))
        return round(asg_nodi_penalt_clamped, 4)

    def validate_penalty_window_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow notification_dispatcher invariants and rubric_score bounds [10.0, 63.0]."""
        asg_nodi_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_nodi_penalt_issues.append("ASG-nodi-04: missing penalty_window_id")
        if self.rubric_score_nodi < 10.0 or self.rubric_score_nodi > 63.0:
            asg_nodi_penalt_issues.append(f"ASG-nodi-04: rubric_score={self.rubric_score_nodi} outside [10.0, 63.0]")
        if self.assignments_nodi_stage not in ASG_NOTIFICATION_DISPATCHER_STATES:
            asg_nodi_penalt_issues.append(f"ASG-nodi-04: invalid stage {self.assignments_nodi_stage}")
        return len(asg_nodi_penalt_issues) == 0, asg_nodi_penalt_issues


class AssignmentsNotificationDispatcherPenaltyWindowProcessor:
    """Alert & Notification Dispatcher processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 63
    ASG_PENALTY_WINDOW_FACTOR = 1.22

    def __init__(self):
        self._asg_nodi_penalt_registry: Dict[str, AssignmentsNotificationDispatcherPenaltyWindowRecord] = {}
        self._asg_nodi_penalt_audit: List[str] = []

    def upsert_penalty_window_nodi(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsNotificationDispatcherPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in notification_dispatcher."""
        asg_nodi_penalt_rec = AssignmentsNotificationDispatcherPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_nodi_stage=stage,
            rubric_score_nodi=float(value),
        )
        self._asg_nodi_penalt_registry[rec_id] = asg_nodi_penalt_rec
        self._asg_nodi_penalt_audit.append(f"ASG:nodi:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_nodi_penalt_rec

    def evaluate_penalty_window_cohort(self, asg_nodi_penalt_samples: List[float]) -> Dict[str, Any]:
        """Compute PenaltyWindow cohort dispersion and z-score outlier count."""
        if not asg_nodi_penalt_samples:
            return {"entity": "PenaltyWindow", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        asg_nodi_penalt_scaled = [round((v * self.ASG_PENALTY_WINDOW_FACTOR) + 4.0, 4) for v in asg_nodi_penalt_samples]
        asg_nodi_penalt_n = len(asg_nodi_penalt_scaled)
        asg_nodi_penalt_mean = sum(asg_nodi_penalt_scaled) / float(asg_nodi_penalt_n)
        asg_nodi_penalt_var = sum((x - asg_nodi_penalt_mean) ** 2 for x in asg_nodi_penalt_scaled) / float(asg_nodi_penalt_n)
        asg_nodi_penalt_std = math.sqrt(asg_nodi_penalt_var) or 1e-6
        asg_nodi_penalt_outliers = sum(1 for x in asg_nodi_penalt_scaled if abs(x - asg_nodi_penalt_mean) > 2.0 * asg_nodi_penalt_std)
        return {
            "entity": "PenaltyWindow",
            "metric": "rubric_score",
            "count": asg_nodi_penalt_n,
            "mean": round(asg_nodi_penalt_mean, 4),
            "std_dev": round(asg_nodi_penalt_std, 4),
            "outliers": asg_nodi_penalt_outliers,
        }

    def filter_penalty_window_above_nodi(self, min_rubric_score: float = 20.5) -> List[AssignmentsNotificationDispatcherPenaltyWindowRecord]:
        """Return PenaltyWindow records in notification_dispatcher where rubric_score_nodi >= threshold."""
        return [r for r in self._asg_nodi_penalt_registry.values() if r.rubric_score_nodi >= min_rubric_score]

    def export_penalty_window_snapshot_nodi(self) -> str:
        """Serialize PenaltyWindow notification_dispatcher registry state as JSON snapshot."""
        asg_nodi_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_nodi_stage,
                "rubric_score": r.rubric_score_nodi,
                "score": r.compute_penalty_window_score_nodi(),
            }
            for r in self._asg_nodi_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "notification_dispatcher", "entity": "PenaltyWindow", "rows": asg_nodi_penalt_rows}, indent=2)

@dataclass
class AssignmentsNotificationDispatcherSubmissionQuotaRecord:
    """Alert & Notification Dispatcher record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_nodi_stage: str = "DRAFTED"
    late_penalty_nodi: float = 24.1
    asg_nodi_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "nodi", "submission_quota"])
    asg_nodi_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_nodi(self, weight: float = 1.39) -> float:
        """Evaluate nodi weighted late_penalty score for SubmissionQuota."""
        asg_nodi_submis_raw = (self.late_penalty_nodi * weight) + 3.1
        asg_nodi_submis_clamped = max(21.0, min(92.0, asg_nodi_submis_raw))
        return round(asg_nodi_submis_clamped, 4)

    def validate_submission_quota_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota notification_dispatcher invariants and late_penalty bounds [21.0, 92.0]."""
        asg_nodi_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_nodi_submis_issues.append("ASG-nodi-05: missing submission_quota_id")
        if self.late_penalty_nodi < 21.0 or self.late_penalty_nodi > 92.0:
            asg_nodi_submis_issues.append(f"ASG-nodi-05: late_penalty={self.late_penalty_nodi} outside [21.0, 92.0]")
        if self.assignments_nodi_stage not in ASG_NOTIFICATION_DISPATCHER_STATES:
            asg_nodi_submis_issues.append(f"ASG-nodi-05: invalid stage {self.assignments_nodi_stage}")
        return len(asg_nodi_submis_issues) == 0, asg_nodi_submis_issues


class AssignmentsNotificationDispatcherSubmissionQuotaProcessor:
    """Alert & Notification Dispatcher processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 92
    ASG_SUBMISSION_QUOTA_FACTOR = 1.39

    def __init__(self):
        self._asg_nodi_submis_registry: Dict[str, AssignmentsNotificationDispatcherSubmissionQuotaRecord] = {}
        self._asg_nodi_submis_audit: List[str] = []

    def upsert_submission_quota_nodi(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsNotificationDispatcherSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in notification_dispatcher."""
        asg_nodi_submis_rec = AssignmentsNotificationDispatcherSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_nodi_stage=stage,
            late_penalty_nodi=float(value),
        )
        self._asg_nodi_submis_registry[rec_id] = asg_nodi_submis_rec
        self._asg_nodi_submis_audit.append(f"ASG:nodi:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_nodi_submis_rec

    def smooth_submission_quota_series(self, asg_nodi_submis_series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over SubmissionQuota late_penalty time series."""
        if not asg_nodi_submis_series:
            return {"entity": "SubmissionQuota", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        asg_nodi_submis_ema = asg_nodi_submis_series[0] * self.ASG_SUBMISSION_QUOTA_FACTOR
        asg_nodi_submis_prev = asg_nodi_submis_ema
        for asg_nodi_submis_pt in asg_nodi_submis_series[1:]:
            asg_nodi_submis_prev = asg_nodi_submis_ema
            asg_nodi_submis_adj = (asg_nodi_submis_pt * self.ASG_SUBMISSION_QUOTA_FACTOR) + 3.1
            asg_nodi_submis_ema = (alpha * asg_nodi_submis_adj) + ((1.0 - alpha) * asg_nodi_submis_ema)
        return {
            "entity": "SubmissionQuota",
            "metric": "late_penalty",
            "ema": round(asg_nodi_submis_ema, 4),
            "slope": round(asg_nodi_submis_ema - asg_nodi_submis_prev, 4),
        }

    def filter_submission_quota_above_nodi(self, min_late_penalty: float = 35.0) -> List[AssignmentsNotificationDispatcherSubmissionQuotaRecord]:
        """Return SubmissionQuota records in notification_dispatcher where late_penalty_nodi >= threshold."""
        return [r for r in self._asg_nodi_submis_registry.values() if r.late_penalty_nodi >= min_late_penalty]

    def export_submission_quota_snapshot_nodi(self) -> str:
        """Serialize SubmissionQuota notification_dispatcher registry state as JSON snapshot."""
        asg_nodi_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_nodi_stage,
                "late_penalty": r.late_penalty_nodi,
                "score": r.compute_submission_quota_score_nodi(),
            }
            for r in self._asg_nodi_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "notification_dispatcher", "entity": "SubmissionQuota", "rows": asg_nodi_submis_rows}, indent=2)

@dataclass
class AssignmentsNotificationDispatcherFeedbackNoteRecord:
    """Alert & Notification Dispatcher record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_nodi_stage: str = "PUBLISHED"
    peer_variance_nodi: float = 9.2
    asg_nodi_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "nodi", "feedback_note"])
    asg_nodi_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_nodi(self, weight: float = 1.56) -> float:
        """Evaluate nodi weighted peer_variance score for FeedbackNote."""
        asg_nodi_feedba_raw = (self.peer_variance_nodi * weight) + 2.2
        asg_nodi_feedba_clamped = max(7.0, min(121.0, asg_nodi_feedba_raw))
        return round(asg_nodi_feedba_clamped, 4)

    def validate_feedback_note_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote notification_dispatcher invariants and peer_variance bounds [7.0, 121.0]."""
        asg_nodi_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_nodi_feedba_issues.append("ASG-nodi-06: missing feedback_note_id")
        if self.peer_variance_nodi < 7.0 or self.peer_variance_nodi > 121.0:
            asg_nodi_feedba_issues.append(f"ASG-nodi-06: peer_variance={self.peer_variance_nodi} outside [7.0, 121.0]")
        if self.assignments_nodi_stage not in ASG_NOTIFICATION_DISPATCHER_STATES:
            asg_nodi_feedba_issues.append(f"ASG-nodi-06: invalid stage {self.assignments_nodi_stage}")
        return len(asg_nodi_feedba_issues) == 0, asg_nodi_feedba_issues


class AssignmentsNotificationDispatcherFeedbackNoteProcessor:
    """Alert & Notification Dispatcher processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 121
    ASG_FEEDBACK_NOTE_FACTOR = 1.56

    def __init__(self):
        self._asg_nodi_feedba_registry: Dict[str, AssignmentsNotificationDispatcherFeedbackNoteRecord] = {}
        self._asg_nodi_feedba_audit: List[str] = []

    def upsert_feedback_note_nodi(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsNotificationDispatcherFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in notification_dispatcher."""
        asg_nodi_feedba_rec = AssignmentsNotificationDispatcherFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_nodi_stage=stage,
            peer_variance_nodi=float(value),
        )
        self._asg_nodi_feedba_registry[rec_id] = asg_nodi_feedba_rec
        self._asg_nodi_feedba_audit.append(f"ASG:nodi:FeedbackNote:{rec_id}={value:.2f}")
        return asg_nodi_feedba_rec

    def quantiles_feedback_note_band(self, asg_nodi_feedba_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FeedbackNote peer_variance."""
        if not asg_nodi_feedba_values:
            return {"entity": "FeedbackNote", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_nodi_feedba_sorted = sorted(round(v * self.ASG_FEEDBACK_NOTE_FACTOR + 2.2, 4) for v in asg_nodi_feedba_values)
        asg_nodi_feedba_k = len(asg_nodi_feedba_sorted) - 1
        asg_nodi_feedba_p25 = asg_nodi_feedba_sorted[int(0.25 * asg_nodi_feedba_k)]
        asg_nodi_feedba_p50 = asg_nodi_feedba_sorted[int(0.50 * asg_nodi_feedba_k)]
        asg_nodi_feedba_p90 = asg_nodi_feedba_sorted[int(0.90 * asg_nodi_feedba_k)]
        return {
            "entity": "FeedbackNote",
            "metric": "peer_variance",
            "p25": asg_nodi_feedba_p25,
            "p50": asg_nodi_feedba_p50,
            "p90": asg_nodi_feedba_p90,
        }

    def filter_feedback_note_above_nodi(self, min_peer_variance: float = 24.5) -> List[AssignmentsNotificationDispatcherFeedbackNoteRecord]:
        """Return FeedbackNote records in notification_dispatcher where peer_variance_nodi >= threshold."""
        return [r for r in self._asg_nodi_feedba_registry.values() if r.peer_variance_nodi >= min_peer_variance]

    def export_feedback_note_snapshot_nodi(self) -> str:
        """Serialize FeedbackNote notification_dispatcher registry state as JSON snapshot."""
        asg_nodi_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_nodi_stage,
                "peer_variance": r.peer_variance_nodi,
                "score": r.compute_feedback_note_score_nodi(),
            }
            for r in self._asg_nodi_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "notification_dispatcher", "entity": "FeedbackNote", "rows": asg_nodi_feedba_rows}, indent=2)
