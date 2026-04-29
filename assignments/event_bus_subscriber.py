"""Enterprise LMS Assignments: Domain Event Bus Subscriber.

Domain Code: ASG | Module: assignments.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.8"
ASG_EVENT_BUS_SUBSCRIBER_SEED = 128
ASG_EVENT_BUS_SUBSCRIBER_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_EVENT_BUS_SUBSCRIBER_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsEventBusSubscriberDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.53
    peer_variance: float = 1.4
    completion_ratio: float = 48.0
    rubric_score: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_event_bus_subscriber_128"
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

class AssignmentsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Assignments (ASG)."""

    def __init__(self, capacity: int = 228):
        self.capacity = capacity
        self._assignments_event_bus_subscriber_items: Dict[str, AssignmentsEventBusSubscriberDescriptor] = {}
        self._assignments_event_bus_subscriber_events: List[str] = []

    def register_homework_task_asg(self, item: AssignmentsEventBusSubscriberDescriptor) -> AssignmentsEventBusSubscriberDescriptor:
        """Register HomeworkTask descriptor inside Assignments event_bus_subscriber."""
        uid = item.assignments_uid
        self._assignments_event_bus_subscriber_items[uid] = item
        self._assignments_event_bus_subscriber_events.append(f"ASG:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_rubric_mapping_asg(self) -> Dict[str, Any]:
        """Summarize late_penalty and peer_variance across registered RubricMapping records."""
        items = list(self._assignments_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "assignments", "archetype": "event_bus_subscriber", "count": 0, "late_penalty_avg": 0.0}
        avg_m0 = sum(getattr(it, "late_penalty", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peer_variance", 0.0) for it in items) / len(items)
        return {
            "domain": "assignments",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "late_penalty_avg": round(avg_m0, 4),
            "peer_variance_avg": round(avg_m1, 4),
        }

@dataclass
class AssignmentsEventBusSubscriberHomeworkTaskRecord:
    """Domain Event Bus Subscriber record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_evbusu_stage: str = "DRAFTED"
    late_penalty_evbusu: float = 4.8
    asg_evbusu_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "evbusu", "homework_task"])
    asg_evbusu_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_evbusu(self, weight: float = 1.43) -> float:
        """Evaluate evbusu weighted late_penalty score for HomeworkTask."""
        asg_evbusu_homewo_raw = (self.late_penalty_evbusu * weight) + 0.8
        asg_evbusu_homewo_clamped = max(4.0, min(178.0, asg_evbusu_homewo_raw))
        return round(asg_evbusu_homewo_clamped, 4)

    def validate_homework_task_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask event_bus_subscriber invariants and late_penalty bounds [4.0, 178.0]."""
        asg_evbusu_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_evbusu_homewo_issues.append("ASG-evbusu-01: missing homework_task_id")
        if self.late_penalty_evbusu < 4.0 or self.late_penalty_evbusu > 178.0:
            asg_evbusu_homewo_issues.append(f"ASG-evbusu-01: late_penalty={self.late_penalty_evbusu} outside [4.0, 178.0]")
        if self.assignments_evbusu_stage not in ASG_EVENT_BUS_SUBSCRIBER_STATES:
            asg_evbusu_homewo_issues.append(f"ASG-evbusu-01: invalid stage {self.assignments_evbusu_stage}")
        return len(asg_evbusu_homewo_issues) == 0, asg_evbusu_homewo_issues


class AssignmentsEventBusSubscriberHomeworkTaskProcessor:
    """Domain Event Bus Subscriber processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 178
    ASG_HOMEWORK_TASK_FACTOR = 1.43

    def __init__(self):
        self._asg_evbusu_homewo_registry: Dict[str, AssignmentsEventBusSubscriberHomeworkTaskRecord] = {}
        self._asg_evbusu_homewo_audit: List[str] = []

    def upsert_homework_task_evbusu(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsEventBusSubscriberHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in event_bus_subscriber."""
        asg_evbusu_homewo_rec = AssignmentsEventBusSubscriberHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_evbusu_stage=stage,
            late_penalty_evbusu=float(value),
        )
        self._asg_evbusu_homewo_registry[rec_id] = asg_evbusu_homewo_rec
        self._asg_evbusu_homewo_audit.append(f"ASG:evbusu:HomeworkTask:{rec_id}={value:.2f}")
        return asg_evbusu_homewo_rec

    def audit_homework_task_drift(self, asg_evbusu_homewo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HomeworkTask threshold drift and integrity digest."""
        asg_evbusu_homewo_breaches = [x for x in asg_evbusu_homewo_obs if x < 4.0 or x > 178.0]
        asg_evbusu_homewo_digest_src = f"ASG:evbusu:HomeworkTask:{len(asg_evbusu_homewo_obs)}:{len(asg_evbusu_homewo_breaches)}"
        asg_evbusu_homewo_digest = hashlib.sha256(asg_evbusu_homewo_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_evbusu_homewo_ratio = round(len(asg_evbusu_homewo_breaches) / float(len(asg_evbusu_homewo_obs)), 4) if asg_evbusu_homewo_obs else 0.0
        return {
            "entity": "HomeworkTask",
            "total": len(asg_evbusu_homewo_obs),
            "breaches": len(asg_evbusu_homewo_breaches),
            "breach_ratio": asg_evbusu_homewo_ratio,
            "digest": asg_evbusu_homewo_digest,
        }

    def filter_homework_task_above_evbusu(self, min_late_penalty: float = 4.0) -> List[AssignmentsEventBusSubscriberHomeworkTaskRecord]:
        """Return HomeworkTask records in event_bus_subscriber where late_penalty_evbusu >= threshold."""
        return [r for r in self._asg_evbusu_homewo_registry.values() if r.late_penalty_evbusu >= min_late_penalty]

    def export_homework_task_snapshot_evbusu(self) -> str:
        """Serialize HomeworkTask event_bus_subscriber registry state as JSON snapshot."""
        asg_evbusu_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_evbusu_stage,
                "late_penalty": r.late_penalty_evbusu,
                "score": r.compute_homework_task_score_evbusu(),
            }
            for r in self._asg_evbusu_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "event_bus_subscriber", "entity": "HomeworkTask", "rows": asg_evbusu_homewo_rows}, indent=2)

@dataclass
class AssignmentsEventBusSubscriberRubricMappingRecord:
    """Domain Event Bus Subscriber record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_evbusu_stage: str = "PUBLISHED"
    peer_variance_evbusu: float = 19.2
    asg_evbusu_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "evbusu", "rubric_mapping"])
    asg_evbusu_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_evbusu(self, weight: float = 1.6) -> float:
        """Evaluate evbusu weighted peer_variance score for RubricMapping."""
        asg_evbusu_rubric_raw = (self.peer_variance_evbusu * weight) + 4.2
        asg_evbusu_rubric_clamped = max(15.0, min(57.0, asg_evbusu_rubric_raw))
        return round(asg_evbusu_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping event_bus_subscriber invariants and peer_variance bounds [15.0, 57.0]."""
        asg_evbusu_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_evbusu_rubric_issues.append("ASG-evbusu-02: missing rubric_mapping_id")
        if self.peer_variance_evbusu < 15.0 or self.peer_variance_evbusu > 57.0:
            asg_evbusu_rubric_issues.append(f"ASG-evbusu-02: peer_variance={self.peer_variance_evbusu} outside [15.0, 57.0]")
        if self.assignments_evbusu_stage not in ASG_EVENT_BUS_SUBSCRIBER_STATES:
            asg_evbusu_rubric_issues.append(f"ASG-evbusu-02: invalid stage {self.assignments_evbusu_stage}")
        return len(asg_evbusu_rubric_issues) == 0, asg_evbusu_rubric_issues


class AssignmentsEventBusSubscriberRubricMappingProcessor:
    """Domain Event Bus Subscriber processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 57
    ASG_RUBRIC_MAPPING_FACTOR = 1.6

    def __init__(self):
        self._asg_evbusu_rubric_registry: Dict[str, AssignmentsEventBusSubscriberRubricMappingRecord] = {}
        self._asg_evbusu_rubric_audit: List[str] = []

    def upsert_rubric_mapping_evbusu(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsEventBusSubscriberRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in event_bus_subscriber."""
        asg_evbusu_rubric_rec = AssignmentsEventBusSubscriberRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_evbusu_stage=stage,
            peer_variance_evbusu=float(value),
        )
        self._asg_evbusu_rubric_registry[rec_id] = asg_evbusu_rubric_rec
        self._asg_evbusu_rubric_audit.append(f"ASG:evbusu:RubricMapping:{rec_id}={value:.2f}")
        return asg_evbusu_rubric_rec

    def entropy_rubric_mapping_buckets(self, asg_evbusu_rubric_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RubricMapping."""
        if not asg_evbusu_rubric_points:
            return {"entity": "RubricMapping", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        asg_evbusu_rubric_lo, asg_evbusu_rubric_hi = min(asg_evbusu_rubric_points), max(asg_evbusu_rubric_points)
        asg_evbusu_rubric_span = (asg_evbusu_rubric_hi - asg_evbusu_rubric_lo) or 1.0
        asg_evbusu_rubric_hist = [0] * bins
        for asg_evbusu_rubric_p in asg_evbusu_rubric_points:
            asg_evbusu_rubric_bi = min(bins - 1, int(((asg_evbusu_rubric_p - asg_evbusu_rubric_lo) / asg_evbusu_rubric_span) * bins))
            asg_evbusu_rubric_hist[asg_evbusu_rubric_bi] += 1
        asg_evbusu_rubric_tot = float(len(asg_evbusu_rubric_points))
        asg_evbusu_rubric_ent = -sum((c / asg_evbusu_rubric_tot) * math.log2(c / asg_evbusu_rubric_tot) for c in asg_evbusu_rubric_hist if c > 0)
        return {
            "entity": "RubricMapping",
            "bins": asg_evbusu_rubric_hist,
            "entropy": round(asg_evbusu_rubric_ent, 4),
        }

    def filter_rubric_mapping_above_evbusu(self, min_peer_variance: float = 18.5) -> List[AssignmentsEventBusSubscriberRubricMappingRecord]:
        """Return RubricMapping records in event_bus_subscriber where peer_variance_evbusu >= threshold."""
        return [r for r in self._asg_evbusu_rubric_registry.values() if r.peer_variance_evbusu >= min_peer_variance]

    def export_rubric_mapping_snapshot_evbusu(self) -> str:
        """Serialize RubricMapping event_bus_subscriber registry state as JSON snapshot."""
        asg_evbusu_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_evbusu_stage,
                "peer_variance": r.peer_variance_evbusu,
                "score": r.compute_rubric_mapping_score_evbusu(),
            }
            for r in self._asg_evbusu_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "event_bus_subscriber", "entity": "RubricMapping", "rows": asg_evbusu_rubric_rows}, indent=2)

@dataclass
class AssignmentsEventBusSubscriberPeerReviewSlotRecord:
    """Domain Event Bus Subscriber record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_evbusu_stage: str = "REVIEWED"
    completion_ratio_evbusu: float = 3.9
    asg_evbusu_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "evbusu", "peer_review_slot"])
    asg_evbusu_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_evbusu(self, weight: float = 1.77) -> float:
        """Evaluate evbusu weighted completion_ratio score for PeerReviewSlot."""
        asg_evbusu_peer_r_raw = (self.completion_ratio_evbusu * weight) + 2.9
        asg_evbusu_peer_r_clamped = max(1.0, min(86.0, asg_evbusu_peer_r_raw))
        return round(asg_evbusu_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot event_bus_subscriber invariants and completion_ratio bounds [1.0, 86.0]."""
        asg_evbusu_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_evbusu_peer_r_issues.append("ASG-evbusu-03: missing peer_review_slot_id")
        if self.completion_ratio_evbusu < 1.0 or self.completion_ratio_evbusu > 86.0:
            asg_evbusu_peer_r_issues.append(f"ASG-evbusu-03: completion_ratio={self.completion_ratio_evbusu} outside [1.0, 86.0]")
        if self.assignments_evbusu_stage not in ASG_EVENT_BUS_SUBSCRIBER_STATES:
            asg_evbusu_peer_r_issues.append(f"ASG-evbusu-03: invalid stage {self.assignments_evbusu_stage}")
        return len(asg_evbusu_peer_r_issues) == 0, asg_evbusu_peer_r_issues


class AssignmentsEventBusSubscriberPeerReviewSlotProcessor:
    """Domain Event Bus Subscriber processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 86
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.77

    def __init__(self):
        self._asg_evbusu_peer_r_registry: Dict[str, AssignmentsEventBusSubscriberPeerReviewSlotRecord] = {}
        self._asg_evbusu_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_evbusu(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsEventBusSubscriberPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in event_bus_subscriber."""
        asg_evbusu_peer_r_rec = AssignmentsEventBusSubscriberPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_evbusu_stage=stage,
            completion_ratio_evbusu=float(value),
        )
        self._asg_evbusu_peer_r_registry[rec_id] = asg_evbusu_peer_r_rec
        self._asg_evbusu_peer_r_audit.append(f"ASG:evbusu:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_evbusu_peer_r_rec

    def evaluate_peer_review_slot_cohort(self, asg_evbusu_peer_r_samples: List[float]) -> Dict[str, Any]:
        """Compute PeerReviewSlot cohort dispersion and z-score outlier count."""
        if not asg_evbusu_peer_r_samples:
            return {"entity": "PeerReviewSlot", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        asg_evbusu_peer_r_scaled = [round((v * self.ASG_PEER_REVIEW_SLOT_FACTOR) + 2.9, 4) for v in asg_evbusu_peer_r_samples]
        asg_evbusu_peer_r_n = len(asg_evbusu_peer_r_scaled)
        asg_evbusu_peer_r_mean = sum(asg_evbusu_peer_r_scaled) / float(asg_evbusu_peer_r_n)
        asg_evbusu_peer_r_var = sum((x - asg_evbusu_peer_r_mean) ** 2 for x in asg_evbusu_peer_r_scaled) / float(asg_evbusu_peer_r_n)
        asg_evbusu_peer_r_std = math.sqrt(asg_evbusu_peer_r_var) or 1e-6
        asg_evbusu_peer_r_outliers = sum(1 for x in asg_evbusu_peer_r_scaled if abs(x - asg_evbusu_peer_r_mean) > 2.0 * asg_evbusu_peer_r_std)
        return {
            "entity": "PeerReviewSlot",
            "metric": "completion_ratio",
            "count": asg_evbusu_peer_r_n,
            "mean": round(asg_evbusu_peer_r_mean, 4),
            "std_dev": round(asg_evbusu_peer_r_std, 4),
            "outliers": asg_evbusu_peer_r_outliers,
        }

    def filter_peer_review_slot_above_evbusu(self, min_completion_ratio: float = 8.0) -> List[AssignmentsEventBusSubscriberPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in event_bus_subscriber where completion_ratio_evbusu >= threshold."""
        return [r for r in self._asg_evbusu_peer_r_registry.values() if r.completion_ratio_evbusu >= min_completion_ratio]

    def export_peer_review_slot_snapshot_evbusu(self) -> str:
        """Serialize PeerReviewSlot event_bus_subscriber registry state as JSON snapshot."""
        asg_evbusu_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_evbusu_stage,
                "completion_ratio": r.completion_ratio_evbusu,
                "score": r.compute_peer_review_slot_score_evbusu(),
            }
            for r in self._asg_evbusu_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "event_bus_subscriber", "entity": "PeerReviewSlot", "rows": asg_evbusu_peer_r_rows}, indent=2)

@dataclass
class AssignmentsEventBusSubscriberPenaltyWindowRecord:
    """Domain Event Bus Subscriber record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_evbusu_stage: str = "LOCKED"
    rubric_score_evbusu: float = 13.6
    asg_evbusu_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "evbusu", "penalty_window"])
    asg_evbusu_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_evbusu(self, weight: float = 1.09) -> float:
        """Evaluate evbusu weighted rubric_score score for PenaltyWindow."""
        asg_evbusu_penalt_raw = (self.rubric_score_evbusu * weight) + 1.6
        asg_evbusu_penalt_clamped = max(12.0, min(115.0, asg_evbusu_penalt_raw))
        return round(asg_evbusu_penalt_clamped, 4)

    def validate_penalty_window_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow event_bus_subscriber invariants and rubric_score bounds [12.0, 115.0]."""
        asg_evbusu_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_evbusu_penalt_issues.append("ASG-evbusu-04: missing penalty_window_id")
        if self.rubric_score_evbusu < 12.0 or self.rubric_score_evbusu > 115.0:
            asg_evbusu_penalt_issues.append(f"ASG-evbusu-04: rubric_score={self.rubric_score_evbusu} outside [12.0, 115.0]")
        if self.assignments_evbusu_stage not in ASG_EVENT_BUS_SUBSCRIBER_STATES:
            asg_evbusu_penalt_issues.append(f"ASG-evbusu-04: invalid stage {self.assignments_evbusu_stage}")
        return len(asg_evbusu_penalt_issues) == 0, asg_evbusu_penalt_issues


class AssignmentsEventBusSubscriberPenaltyWindowProcessor:
    """Domain Event Bus Subscriber processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 115
    ASG_PENALTY_WINDOW_FACTOR = 1.09

    def __init__(self):
        self._asg_evbusu_penalt_registry: Dict[str, AssignmentsEventBusSubscriberPenaltyWindowRecord] = {}
        self._asg_evbusu_penalt_audit: List[str] = []

    def upsert_penalty_window_evbusu(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsEventBusSubscriberPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in event_bus_subscriber."""
        asg_evbusu_penalt_rec = AssignmentsEventBusSubscriberPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_evbusu_stage=stage,
            rubric_score_evbusu=float(value),
        )
        self._asg_evbusu_penalt_registry[rec_id] = asg_evbusu_penalt_rec
        self._asg_evbusu_penalt_audit.append(f"ASG:evbusu:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_evbusu_penalt_rec

    def smooth_penalty_window_series(self, asg_evbusu_penalt_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over PenaltyWindow rubric_score time series."""
        if not asg_evbusu_penalt_series:
            return {"entity": "PenaltyWindow", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        asg_evbusu_penalt_ema = asg_evbusu_penalt_series[0] * self.ASG_PENALTY_WINDOW_FACTOR
        asg_evbusu_penalt_prev = asg_evbusu_penalt_ema
        for asg_evbusu_penalt_pt in asg_evbusu_penalt_series[1:]:
            asg_evbusu_penalt_prev = asg_evbusu_penalt_ema
            asg_evbusu_penalt_adj = (asg_evbusu_penalt_pt * self.ASG_PENALTY_WINDOW_FACTOR) + 1.6
            asg_evbusu_penalt_ema = (alpha * asg_evbusu_penalt_adj) + ((1.0 - alpha) * asg_evbusu_penalt_ema)
        return {
            "entity": "PenaltyWindow",
            "metric": "rubric_score",
            "ema": round(asg_evbusu_penalt_ema, 4),
            "slope": round(asg_evbusu_penalt_ema - asg_evbusu_penalt_prev, 4),
        }

    def filter_penalty_window_above_evbusu(self, min_rubric_score: float = 22.5) -> List[AssignmentsEventBusSubscriberPenaltyWindowRecord]:
        """Return PenaltyWindow records in event_bus_subscriber where rubric_score_evbusu >= threshold."""
        return [r for r in self._asg_evbusu_penalt_registry.values() if r.rubric_score_evbusu >= min_rubric_score]

    def export_penalty_window_snapshot_evbusu(self) -> str:
        """Serialize PenaltyWindow event_bus_subscriber registry state as JSON snapshot."""
        asg_evbusu_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_evbusu_stage,
                "rubric_score": r.rubric_score_evbusu,
                "score": r.compute_penalty_window_score_evbusu(),
            }
            for r in self._asg_evbusu_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "event_bus_subscriber", "entity": "PenaltyWindow", "rows": asg_evbusu_penalt_rows}, indent=2)

@dataclass
class AssignmentsEventBusSubscriberSubmissionQuotaRecord:
    """Domain Event Bus Subscriber record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_evbusu_stage: str = "DRAFTED"
    late_penalty_evbusu: float = 23.3
    asg_evbusu_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "evbusu", "submission_quota"])
    asg_evbusu_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_evbusu(self, weight: float = 1.26) -> float:
        """Evaluate evbusu weighted late_penalty score for SubmissionQuota."""
        asg_evbusu_submis_raw = (self.late_penalty_evbusu * weight) + 0.3
        asg_evbusu_submis_clamped = max(23.0, min(144.0, asg_evbusu_submis_raw))
        return round(asg_evbusu_submis_clamped, 4)

    def validate_submission_quota_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota event_bus_subscriber invariants and late_penalty bounds [23.0, 144.0]."""
        asg_evbusu_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_evbusu_submis_issues.append("ASG-evbusu-05: missing submission_quota_id")
        if self.late_penalty_evbusu < 23.0 or self.late_penalty_evbusu > 144.0:
            asg_evbusu_submis_issues.append(f"ASG-evbusu-05: late_penalty={self.late_penalty_evbusu} outside [23.0, 144.0]")
        if self.assignments_evbusu_stage not in ASG_EVENT_BUS_SUBSCRIBER_STATES:
            asg_evbusu_submis_issues.append(f"ASG-evbusu-05: invalid stage {self.assignments_evbusu_stage}")
        return len(asg_evbusu_submis_issues) == 0, asg_evbusu_submis_issues


class AssignmentsEventBusSubscriberSubmissionQuotaProcessor:
    """Domain Event Bus Subscriber processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 144
    ASG_SUBMISSION_QUOTA_FACTOR = 1.26

    def __init__(self):
        self._asg_evbusu_submis_registry: Dict[str, AssignmentsEventBusSubscriberSubmissionQuotaRecord] = {}
        self._asg_evbusu_submis_audit: List[str] = []

    def upsert_submission_quota_evbusu(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsEventBusSubscriberSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in event_bus_subscriber."""
        asg_evbusu_submis_rec = AssignmentsEventBusSubscriberSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_evbusu_stage=stage,
            late_penalty_evbusu=float(value),
        )
        self._asg_evbusu_submis_registry[rec_id] = asg_evbusu_submis_rec
        self._asg_evbusu_submis_audit.append(f"ASG:evbusu:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_evbusu_submis_rec

    def quantiles_submission_quota_band(self, asg_evbusu_submis_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SubmissionQuota late_penalty."""
        if not asg_evbusu_submis_values:
            return {"entity": "SubmissionQuota", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_evbusu_submis_sorted = sorted(round(v * self.ASG_SUBMISSION_QUOTA_FACTOR + 0.3, 4) for v in asg_evbusu_submis_values)
        asg_evbusu_submis_k = len(asg_evbusu_submis_sorted) - 1
        asg_evbusu_submis_p25 = asg_evbusu_submis_sorted[int(0.25 * asg_evbusu_submis_k)]
        asg_evbusu_submis_p50 = asg_evbusu_submis_sorted[int(0.50 * asg_evbusu_submis_k)]
        asg_evbusu_submis_p90 = asg_evbusu_submis_sorted[int(0.90 * asg_evbusu_submis_k)]
        return {
            "entity": "SubmissionQuota",
            "metric": "late_penalty",
            "p25": asg_evbusu_submis_p25,
            "p50": asg_evbusu_submis_p50,
            "p90": asg_evbusu_submis_p90,
        }

    def filter_submission_quota_above_evbusu(self, min_late_penalty: float = 37.0) -> List[AssignmentsEventBusSubscriberSubmissionQuotaRecord]:
        """Return SubmissionQuota records in event_bus_subscriber where late_penalty_evbusu >= threshold."""
        return [r for r in self._asg_evbusu_submis_registry.values() if r.late_penalty_evbusu >= min_late_penalty]

    def export_submission_quota_snapshot_evbusu(self) -> str:
        """Serialize SubmissionQuota event_bus_subscriber registry state as JSON snapshot."""
        asg_evbusu_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_evbusu_stage,
                "late_penalty": r.late_penalty_evbusu,
                "score": r.compute_submission_quota_score_evbusu(),
            }
            for r in self._asg_evbusu_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "event_bus_subscriber", "entity": "SubmissionQuota", "rows": asg_evbusu_submis_rows}, indent=2)

@dataclass
class AssignmentsEventBusSubscriberFeedbackNoteRecord:
    """Domain Event Bus Subscriber record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_evbusu_stage: str = "PUBLISHED"
    peer_variance_evbusu: float = 12.7
    asg_evbusu_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "evbusu", "feedback_note"])
    asg_evbusu_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_evbusu(self, weight: float = 1.43) -> float:
        """Evaluate evbusu weighted peer_variance score for FeedbackNote."""
        asg_evbusu_feedba_raw = (self.peer_variance_evbusu * weight) + 3.7
        asg_evbusu_feedba_clamped = max(9.0, min(173.0, asg_evbusu_feedba_raw))
        return round(asg_evbusu_feedba_clamped, 4)

    def validate_feedback_note_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote event_bus_subscriber invariants and peer_variance bounds [9.0, 173.0]."""
        asg_evbusu_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_evbusu_feedba_issues.append("ASG-evbusu-06: missing feedback_note_id")
        if self.peer_variance_evbusu < 9.0 or self.peer_variance_evbusu > 173.0:
            asg_evbusu_feedba_issues.append(f"ASG-evbusu-06: peer_variance={self.peer_variance_evbusu} outside [9.0, 173.0]")
        if self.assignments_evbusu_stage not in ASG_EVENT_BUS_SUBSCRIBER_STATES:
            asg_evbusu_feedba_issues.append(f"ASG-evbusu-06: invalid stage {self.assignments_evbusu_stage}")
        return len(asg_evbusu_feedba_issues) == 0, asg_evbusu_feedba_issues


class AssignmentsEventBusSubscriberFeedbackNoteProcessor:
    """Domain Event Bus Subscriber processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 173
    ASG_FEEDBACK_NOTE_FACTOR = 1.43

    def __init__(self):
        self._asg_evbusu_feedba_registry: Dict[str, AssignmentsEventBusSubscriberFeedbackNoteRecord] = {}
        self._asg_evbusu_feedba_audit: List[str] = []

    def upsert_feedback_note_evbusu(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsEventBusSubscriberFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in event_bus_subscriber."""
        asg_evbusu_feedba_rec = AssignmentsEventBusSubscriberFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_evbusu_stage=stage,
            peer_variance_evbusu=float(value),
        )
        self._asg_evbusu_feedba_registry[rec_id] = asg_evbusu_feedba_rec
        self._asg_evbusu_feedba_audit.append(f"ASG:evbusu:FeedbackNote:{rec_id}={value:.2f}")
        return asg_evbusu_feedba_rec

    def audit_feedback_note_drift(self, asg_evbusu_feedba_obs: List[float]) -> Dict[str, Any]:
        """Evaluate FeedbackNote threshold drift and integrity digest."""
        asg_evbusu_feedba_breaches = [x for x in asg_evbusu_feedba_obs if x < 9.0 or x > 173.0]
        asg_evbusu_feedba_digest_src = f"ASG:evbusu:FeedbackNote:{len(asg_evbusu_feedba_obs)}:{len(asg_evbusu_feedba_breaches)}"
        asg_evbusu_feedba_digest = hashlib.sha256(asg_evbusu_feedba_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_evbusu_feedba_ratio = round(len(asg_evbusu_feedba_breaches) / float(len(asg_evbusu_feedba_obs)), 4) if asg_evbusu_feedba_obs else 0.0
        return {
            "entity": "FeedbackNote",
            "total": len(asg_evbusu_feedba_obs),
            "breaches": len(asg_evbusu_feedba_breaches),
            "breach_ratio": asg_evbusu_feedba_ratio,
            "digest": asg_evbusu_feedba_digest,
        }

    def filter_feedback_note_above_evbusu(self, min_peer_variance: float = 26.5) -> List[AssignmentsEventBusSubscriberFeedbackNoteRecord]:
        """Return FeedbackNote records in event_bus_subscriber where peer_variance_evbusu >= threshold."""
        return [r for r in self._asg_evbusu_feedba_registry.values() if r.peer_variance_evbusu >= min_peer_variance]

    def export_feedback_note_snapshot_evbusu(self) -> str:
        """Serialize FeedbackNote event_bus_subscriber registry state as JSON snapshot."""
        asg_evbusu_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_evbusu_stage,
                "peer_variance": r.peer_variance_evbusu,
                "score": r.compute_feedback_note_score_evbusu(),
            }
            for r in self._asg_evbusu_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "event_bus_subscriber", "entity": "FeedbackNote", "rows": asg_evbusu_feedba_rows}, indent=2)
