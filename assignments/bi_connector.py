"""Enterprise LMS Assignments: Business Intelligence Data Connector.

Domain Code: ASG | Module: assignments.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_BI_CONNECTOR_VERSION = "2.6.3"
ASG_BI_CONNECTOR_SEED = 233
ASG_BI_CONNECTOR_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_BI_CONNECTOR_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsBiConnectorDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.58
    peer_variance: float = 2.15
    completion_ratio: float = 63.0
    rubric_score: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_bi_connector_233"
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

class AssignmentsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Assignments (ASG)."""

    def __init__(self, capacity: int = 333):
        self.capacity = capacity
        self._assignments_bi_connector_items: Dict[str, AssignmentsBiConnectorDescriptor] = {}
        self._assignments_bi_connector_events: List[str] = []

    def register_homework_task_asg(self, item: AssignmentsBiConnectorDescriptor) -> AssignmentsBiConnectorDescriptor:
        """Register HomeworkTask descriptor inside Assignments bi_connector."""
        uid = item.assignments_uid
        self._assignments_bi_connector_items[uid] = item
        self._assignments_bi_connector_events.append(f"ASG:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_rubric_mapping_asg(self) -> Dict[str, Any]:
        """Summarize late_penalty and peer_variance across registered RubricMapping records."""
        items = list(self._assignments_bi_connector_items.values())
        if not items:
            return {"domain": "assignments", "archetype": "bi_connector", "count": 0, "late_penalty_avg": 0.0}
        avg_m0 = sum(getattr(it, "late_penalty", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "peer_variance", 0.0) for it in items) / len(items)
        return {
            "domain": "assignments",
            "archetype": "bi_connector",
            "count": len(items),
            "late_penalty_avg": round(avg_m0, 4),
            "peer_variance_avg": round(avg_m1, 4),
        }

@dataclass
class AssignmentsBiConnectorHomeworkTaskRecord:
    """Business Intelligence Data Connector record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_bico_stage: str = "DRAFTED"
    late_penalty_bico: float = 13.1
    asg_bico_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "bico", "homework_task"])
    asg_bico_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_bico(self, weight: float = 1.63) -> float:
        """Evaluate bico weighted late_penalty score for HomeworkTask."""
        asg_bico_homewo_raw = (self.late_penalty_bico * weight) + 4.1
        asg_bico_homewo_clamped = max(9.0, min(133.0, asg_bico_homewo_raw))
        return round(asg_bico_homewo_clamped, 4)

    def validate_homework_task_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask bi_connector invariants and late_penalty bounds [9.0, 133.0]."""
        asg_bico_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_bico_homewo_issues.append("ASG-bico-01: missing homework_task_id")
        if self.late_penalty_bico < 9.0 or self.late_penalty_bico > 133.0:
            asg_bico_homewo_issues.append(f"ASG-bico-01: late_penalty={self.late_penalty_bico} outside [9.0, 133.0]")
        if self.assignments_bico_stage not in ASG_BI_CONNECTOR_STATES:
            asg_bico_homewo_issues.append(f"ASG-bico-01: invalid stage {self.assignments_bico_stage}")
        return len(asg_bico_homewo_issues) == 0, asg_bico_homewo_issues


class AssignmentsBiConnectorHomeworkTaskProcessor:
    """Business Intelligence Data Connector processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 133
    ASG_HOMEWORK_TASK_FACTOR = 1.63

    def __init__(self):
        self._asg_bico_homewo_registry: Dict[str, AssignmentsBiConnectorHomeworkTaskRecord] = {}
        self._asg_bico_homewo_audit: List[str] = []

    def upsert_homework_task_bico(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsBiConnectorHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in bi_connector."""
        asg_bico_homewo_rec = AssignmentsBiConnectorHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_bico_stage=stage,
            late_penalty_bico=float(value),
        )
        self._asg_bico_homewo_registry[rec_id] = asg_bico_homewo_rec
        self._asg_bico_homewo_audit.append(f"ASG:bico:HomeworkTask:{rec_id}={value:.2f}")
        return asg_bico_homewo_rec

    def audit_homework_task_drift(self, asg_bico_homewo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HomeworkTask threshold drift and integrity digest."""
        asg_bico_homewo_breaches = [x for x in asg_bico_homewo_obs if x < 9.0 or x > 133.0]
        asg_bico_homewo_digest_src = f"ASG:bico:HomeworkTask:{len(asg_bico_homewo_obs)}:{len(asg_bico_homewo_breaches)}"
        asg_bico_homewo_digest = hashlib.sha256(asg_bico_homewo_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_bico_homewo_ratio = round(len(asg_bico_homewo_breaches) / float(len(asg_bico_homewo_obs)), 4) if asg_bico_homewo_obs else 0.0
        return {
            "entity": "HomeworkTask",
            "total": len(asg_bico_homewo_obs),
            "breaches": len(asg_bico_homewo_breaches),
            "breach_ratio": asg_bico_homewo_ratio,
            "digest": asg_bico_homewo_digest,
        }

    def filter_homework_task_above_bico(self, min_late_penalty: float = 9.0) -> List[AssignmentsBiConnectorHomeworkTaskRecord]:
        """Return HomeworkTask records in bi_connector where late_penalty_bico >= threshold."""
        return [r for r in self._asg_bico_homewo_registry.values() if r.late_penalty_bico >= min_late_penalty]

    def export_homework_task_snapshot_bico(self) -> str:
        """Serialize HomeworkTask bi_connector registry state as JSON snapshot."""
        asg_bico_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_bico_stage,
                "late_penalty": r.late_penalty_bico,
                "score": r.compute_homework_task_score_bico(),
            }
            for r in self._asg_bico_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "bi_connector", "entity": "HomeworkTask", "rows": asg_bico_homewo_rows}, indent=2)

@dataclass
class AssignmentsBiConnectorRubricMappingRecord:
    """Business Intelligence Data Connector record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_bico_stage: str = "PUBLISHED"
    peer_variance_bico: float = 23.9
    asg_bico_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "bico", "rubric_mapping"])
    asg_bico_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_bico(self, weight: float = 1.8) -> float:
        """Evaluate bico weighted peer_variance score for RubricMapping."""
        asg_bico_rubric_raw = (self.peer_variance_bico * weight) + 3.9
        asg_bico_rubric_clamped = max(20.0, min(162.0, asg_bico_rubric_raw))
        return round(asg_bico_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping bi_connector invariants and peer_variance bounds [20.0, 162.0]."""
        asg_bico_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_bico_rubric_issues.append("ASG-bico-02: missing rubric_mapping_id")
        if self.peer_variance_bico < 20.0 or self.peer_variance_bico > 162.0:
            asg_bico_rubric_issues.append(f"ASG-bico-02: peer_variance={self.peer_variance_bico} outside [20.0, 162.0]")
        if self.assignments_bico_stage not in ASG_BI_CONNECTOR_STATES:
            asg_bico_rubric_issues.append(f"ASG-bico-02: invalid stage {self.assignments_bico_stage}")
        return len(asg_bico_rubric_issues) == 0, asg_bico_rubric_issues


class AssignmentsBiConnectorRubricMappingProcessor:
    """Business Intelligence Data Connector processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 162
    ASG_RUBRIC_MAPPING_FACTOR = 1.8

    def __init__(self):
        self._asg_bico_rubric_registry: Dict[str, AssignmentsBiConnectorRubricMappingRecord] = {}
        self._asg_bico_rubric_audit: List[str] = []

    def upsert_rubric_mapping_bico(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsBiConnectorRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in bi_connector."""
        asg_bico_rubric_rec = AssignmentsBiConnectorRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_bico_stage=stage,
            peer_variance_bico=float(value),
        )
        self._asg_bico_rubric_registry[rec_id] = asg_bico_rubric_rec
        self._asg_bico_rubric_audit.append(f"ASG:bico:RubricMapping:{rec_id}={value:.2f}")
        return asg_bico_rubric_rec

    def entropy_rubric_mapping_buckets(self, asg_bico_rubric_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RubricMapping."""
        if not asg_bico_rubric_points:
            return {"entity": "RubricMapping", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        asg_bico_rubric_lo, asg_bico_rubric_hi = min(asg_bico_rubric_points), max(asg_bico_rubric_points)
        asg_bico_rubric_span = (asg_bico_rubric_hi - asg_bico_rubric_lo) or 1.0
        asg_bico_rubric_hist = [0] * bins
        for asg_bico_rubric_p in asg_bico_rubric_points:
            asg_bico_rubric_bi = min(bins - 1, int(((asg_bico_rubric_p - asg_bico_rubric_lo) / asg_bico_rubric_span) * bins))
            asg_bico_rubric_hist[asg_bico_rubric_bi] += 1
        asg_bico_rubric_tot = float(len(asg_bico_rubric_points))
        asg_bico_rubric_ent = -sum((c / asg_bico_rubric_tot) * math.log2(c / asg_bico_rubric_tot) for c in asg_bico_rubric_hist if c > 0)
        return {
            "entity": "RubricMapping",
            "bins": asg_bico_rubric_hist,
            "entropy": round(asg_bico_rubric_ent, 4),
        }

    def filter_rubric_mapping_above_bico(self, min_peer_variance: float = 23.5) -> List[AssignmentsBiConnectorRubricMappingRecord]:
        """Return RubricMapping records in bi_connector where peer_variance_bico >= threshold."""
        return [r for r in self._asg_bico_rubric_registry.values() if r.peer_variance_bico >= min_peer_variance]

    def export_rubric_mapping_snapshot_bico(self) -> str:
        """Serialize RubricMapping bi_connector registry state as JSON snapshot."""
        asg_bico_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_bico_stage,
                "peer_variance": r.peer_variance_bico,
                "score": r.compute_rubric_mapping_score_bico(),
            }
            for r in self._asg_bico_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "bi_connector", "entity": "RubricMapping", "rows": asg_bico_rubric_rows}, indent=2)

@dataclass
class AssignmentsBiConnectorPeerReviewSlotRecord:
    """Business Intelligence Data Connector record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_bico_stage: str = "REVIEWED"
    completion_ratio_bico: float = 9.7
    asg_bico_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "bico", "peer_review_slot"])
    asg_bico_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_bico(self, weight: float = 1.12) -> float:
        """Evaluate bico weighted completion_ratio score for PeerReviewSlot."""
        asg_bico_peer_r_raw = (self.completion_ratio_bico * weight) + 3.7
        asg_bico_peer_r_clamped = max(6.0, min(191.0, asg_bico_peer_r_raw))
        return round(asg_bico_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot bi_connector invariants and completion_ratio bounds [6.0, 191.0]."""
        asg_bico_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_bico_peer_r_issues.append("ASG-bico-03: missing peer_review_slot_id")
        if self.completion_ratio_bico < 6.0 or self.completion_ratio_bico > 191.0:
            asg_bico_peer_r_issues.append(f"ASG-bico-03: completion_ratio={self.completion_ratio_bico} outside [6.0, 191.0]")
        if self.assignments_bico_stage not in ASG_BI_CONNECTOR_STATES:
            asg_bico_peer_r_issues.append(f"ASG-bico-03: invalid stage {self.assignments_bico_stage}")
        return len(asg_bico_peer_r_issues) == 0, asg_bico_peer_r_issues


class AssignmentsBiConnectorPeerReviewSlotProcessor:
    """Business Intelligence Data Connector processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 191
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.12

    def __init__(self):
        self._asg_bico_peer_r_registry: Dict[str, AssignmentsBiConnectorPeerReviewSlotRecord] = {}
        self._asg_bico_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_bico(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsBiConnectorPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in bi_connector."""
        asg_bico_peer_r_rec = AssignmentsBiConnectorPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_bico_stage=stage,
            completion_ratio_bico=float(value),
        )
        self._asg_bico_peer_r_registry[rec_id] = asg_bico_peer_r_rec
        self._asg_bico_peer_r_audit.append(f"ASG:bico:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_bico_peer_r_rec

    def evaluate_peer_review_slot_cohort(self, asg_bico_peer_r_samples: List[float]) -> Dict[str, Any]:
        """Compute PeerReviewSlot cohort dispersion and z-score outlier count."""
        if not asg_bico_peer_r_samples:
            return {"entity": "PeerReviewSlot", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        asg_bico_peer_r_scaled = [round((v * self.ASG_PEER_REVIEW_SLOT_FACTOR) + 3.7, 4) for v in asg_bico_peer_r_samples]
        asg_bico_peer_r_n = len(asg_bico_peer_r_scaled)
        asg_bico_peer_r_mean = sum(asg_bico_peer_r_scaled) / float(asg_bico_peer_r_n)
        asg_bico_peer_r_var = sum((x - asg_bico_peer_r_mean) ** 2 for x in asg_bico_peer_r_scaled) / float(asg_bico_peer_r_n)
        asg_bico_peer_r_std = math.sqrt(asg_bico_peer_r_var) or 1e-6
        asg_bico_peer_r_outliers = sum(1 for x in asg_bico_peer_r_scaled if abs(x - asg_bico_peer_r_mean) > 2.0 * asg_bico_peer_r_std)
        return {
            "entity": "PeerReviewSlot",
            "metric": "completion_ratio",
            "count": asg_bico_peer_r_n,
            "mean": round(asg_bico_peer_r_mean, 4),
            "std_dev": round(asg_bico_peer_r_std, 4),
            "outliers": asg_bico_peer_r_outliers,
        }

    def filter_peer_review_slot_above_bico(self, min_completion_ratio: float = 13.0) -> List[AssignmentsBiConnectorPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in bi_connector where completion_ratio_bico >= threshold."""
        return [r for r in self._asg_bico_peer_r_registry.values() if r.completion_ratio_bico >= min_completion_ratio]

    def export_peer_review_slot_snapshot_bico(self) -> str:
        """Serialize PeerReviewSlot bi_connector registry state as JSON snapshot."""
        asg_bico_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_bico_stage,
                "completion_ratio": r.completion_ratio_bico,
                "score": r.compute_peer_review_slot_score_bico(),
            }
            for r in self._asg_bico_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "bi_connector", "entity": "PeerReviewSlot", "rows": asg_bico_peer_r_rows}, indent=2)

@dataclass
class AssignmentsBiConnectorPenaltyWindowRecord:
    """Business Intelligence Data Connector record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_bico_stage: str = "LOCKED"
    rubric_score_bico: float = 20.5
    asg_bico_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "bico", "penalty_window"])
    asg_bico_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_bico(self, weight: float = 1.29) -> float:
        """Evaluate bico weighted rubric_score score for PenaltyWindow."""
        asg_bico_penalt_raw = (self.rubric_score_bico * weight) + 3.5
        asg_bico_penalt_clamped = max(17.0, min(70.0, asg_bico_penalt_raw))
        return round(asg_bico_penalt_clamped, 4)

    def validate_penalty_window_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow bi_connector invariants and rubric_score bounds [17.0, 70.0]."""
        asg_bico_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_bico_penalt_issues.append("ASG-bico-04: missing penalty_window_id")
        if self.rubric_score_bico < 17.0 or self.rubric_score_bico > 70.0:
            asg_bico_penalt_issues.append(f"ASG-bico-04: rubric_score={self.rubric_score_bico} outside [17.0, 70.0]")
        if self.assignments_bico_stage not in ASG_BI_CONNECTOR_STATES:
            asg_bico_penalt_issues.append(f"ASG-bico-04: invalid stage {self.assignments_bico_stage}")
        return len(asg_bico_penalt_issues) == 0, asg_bico_penalt_issues


class AssignmentsBiConnectorPenaltyWindowProcessor:
    """Business Intelligence Data Connector processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 70
    ASG_PENALTY_WINDOW_FACTOR = 1.29

    def __init__(self):
        self._asg_bico_penalt_registry: Dict[str, AssignmentsBiConnectorPenaltyWindowRecord] = {}
        self._asg_bico_penalt_audit: List[str] = []

    def upsert_penalty_window_bico(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsBiConnectorPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in bi_connector."""
        asg_bico_penalt_rec = AssignmentsBiConnectorPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_bico_stage=stage,
            rubric_score_bico=float(value),
        )
        self._asg_bico_penalt_registry[rec_id] = asg_bico_penalt_rec
        self._asg_bico_penalt_audit.append(f"ASG:bico:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_bico_penalt_rec

    def smooth_penalty_window_series(self, asg_bico_penalt_series: List[float], alpha: float = 0.71) -> Dict[str, Any]:
        """Apply exponential smoothing over PenaltyWindow rubric_score time series."""
        if not asg_bico_penalt_series:
            return {"entity": "PenaltyWindow", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        asg_bico_penalt_ema = asg_bico_penalt_series[0] * self.ASG_PENALTY_WINDOW_FACTOR
        asg_bico_penalt_prev = asg_bico_penalt_ema
        for asg_bico_penalt_pt in asg_bico_penalt_series[1:]:
            asg_bico_penalt_prev = asg_bico_penalt_ema
            asg_bico_penalt_adj = (asg_bico_penalt_pt * self.ASG_PENALTY_WINDOW_FACTOR) + 3.5
            asg_bico_penalt_ema = (alpha * asg_bico_penalt_adj) + ((1.0 - alpha) * asg_bico_penalt_ema)
        return {
            "entity": "PenaltyWindow",
            "metric": "rubric_score",
            "ema": round(asg_bico_penalt_ema, 4),
            "slope": round(asg_bico_penalt_ema - asg_bico_penalt_prev, 4),
        }

    def filter_penalty_window_above_bico(self, min_rubric_score: float = 27.5) -> List[AssignmentsBiConnectorPenaltyWindowRecord]:
        """Return PenaltyWindow records in bi_connector where rubric_score_bico >= threshold."""
        return [r for r in self._asg_bico_penalt_registry.values() if r.rubric_score_bico >= min_rubric_score]

    def export_penalty_window_snapshot_bico(self) -> str:
        """Serialize PenaltyWindow bi_connector registry state as JSON snapshot."""
        asg_bico_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_bico_stage,
                "rubric_score": r.rubric_score_bico,
                "score": r.compute_penalty_window_score_bico(),
            }
            for r in self._asg_bico_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "bi_connector", "entity": "PenaltyWindow", "rows": asg_bico_penalt_rows}, indent=2)

@dataclass
class AssignmentsBiConnectorSubmissionQuotaRecord:
    """Business Intelligence Data Connector record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_bico_stage: str = "DRAFTED"
    late_penalty_bico: float = 6.3
    asg_bico_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "bico", "submission_quota"])
    asg_bico_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_bico(self, weight: float = 1.46) -> float:
        """Evaluate bico weighted late_penalty score for SubmissionQuota."""
        asg_bico_submis_raw = (self.late_penalty_bico * weight) + 3.3
        asg_bico_submis_clamped = max(3.0, min(99.0, asg_bico_submis_raw))
        return round(asg_bico_submis_clamped, 4)

    def validate_submission_quota_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota bi_connector invariants and late_penalty bounds [3.0, 99.0]."""
        asg_bico_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_bico_submis_issues.append("ASG-bico-05: missing submission_quota_id")
        if self.late_penalty_bico < 3.0 or self.late_penalty_bico > 99.0:
            asg_bico_submis_issues.append(f"ASG-bico-05: late_penalty={self.late_penalty_bico} outside [3.0, 99.0]")
        if self.assignments_bico_stage not in ASG_BI_CONNECTOR_STATES:
            asg_bico_submis_issues.append(f"ASG-bico-05: invalid stage {self.assignments_bico_stage}")
        return len(asg_bico_submis_issues) == 0, asg_bico_submis_issues


class AssignmentsBiConnectorSubmissionQuotaProcessor:
    """Business Intelligence Data Connector processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 99
    ASG_SUBMISSION_QUOTA_FACTOR = 1.46

    def __init__(self):
        self._asg_bico_submis_registry: Dict[str, AssignmentsBiConnectorSubmissionQuotaRecord] = {}
        self._asg_bico_submis_audit: List[str] = []

    def upsert_submission_quota_bico(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsBiConnectorSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in bi_connector."""
        asg_bico_submis_rec = AssignmentsBiConnectorSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_bico_stage=stage,
            late_penalty_bico=float(value),
        )
        self._asg_bico_submis_registry[rec_id] = asg_bico_submis_rec
        self._asg_bico_submis_audit.append(f"ASG:bico:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_bico_submis_rec

    def quantiles_submission_quota_band(self, asg_bico_submis_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SubmissionQuota late_penalty."""
        if not asg_bico_submis_values:
            return {"entity": "SubmissionQuota", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_bico_submis_sorted = sorted(round(v * self.ASG_SUBMISSION_QUOTA_FACTOR + 3.3, 4) for v in asg_bico_submis_values)
        asg_bico_submis_k = len(asg_bico_submis_sorted) - 1
        asg_bico_submis_p25 = asg_bico_submis_sorted[int(0.25 * asg_bico_submis_k)]
        asg_bico_submis_p50 = asg_bico_submis_sorted[int(0.50 * asg_bico_submis_k)]
        asg_bico_submis_p90 = asg_bico_submis_sorted[int(0.90 * asg_bico_submis_k)]
        return {
            "entity": "SubmissionQuota",
            "metric": "late_penalty",
            "p25": asg_bico_submis_p25,
            "p50": asg_bico_submis_p50,
            "p90": asg_bico_submis_p90,
        }

    def filter_submission_quota_above_bico(self, min_late_penalty: float = 17.0) -> List[AssignmentsBiConnectorSubmissionQuotaRecord]:
        """Return SubmissionQuota records in bi_connector where late_penalty_bico >= threshold."""
        return [r for r in self._asg_bico_submis_registry.values() if r.late_penalty_bico >= min_late_penalty]

    def export_submission_quota_snapshot_bico(self) -> str:
        """Serialize SubmissionQuota bi_connector registry state as JSON snapshot."""
        asg_bico_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_bico_stage,
                "late_penalty": r.late_penalty_bico,
                "score": r.compute_submission_quota_score_bico(),
            }
            for r in self._asg_bico_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "bi_connector", "entity": "SubmissionQuota", "rows": asg_bico_submis_rows}, indent=2)

@dataclass
class AssignmentsBiConnectorFeedbackNoteRecord:
    """Business Intelligence Data Connector record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_bico_stage: str = "PUBLISHED"
    peer_variance_bico: float = 17.1
    asg_bico_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "bico", "feedback_note"])
    asg_bico_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_bico(self, weight: float = 1.63) -> float:
        """Evaluate bico weighted peer_variance score for FeedbackNote."""
        asg_bico_feedba_raw = (self.peer_variance_bico * weight) + 3.1
        asg_bico_feedba_clamped = max(14.0, min(128.0, asg_bico_feedba_raw))
        return round(asg_bico_feedba_clamped, 4)

    def validate_feedback_note_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote bi_connector invariants and peer_variance bounds [14.0, 128.0]."""
        asg_bico_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_bico_feedba_issues.append("ASG-bico-06: missing feedback_note_id")
        if self.peer_variance_bico < 14.0 or self.peer_variance_bico > 128.0:
            asg_bico_feedba_issues.append(f"ASG-bico-06: peer_variance={self.peer_variance_bico} outside [14.0, 128.0]")
        if self.assignments_bico_stage not in ASG_BI_CONNECTOR_STATES:
            asg_bico_feedba_issues.append(f"ASG-bico-06: invalid stage {self.assignments_bico_stage}")
        return len(asg_bico_feedba_issues) == 0, asg_bico_feedba_issues


class AssignmentsBiConnectorFeedbackNoteProcessor:
    """Business Intelligence Data Connector processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 128
    ASG_FEEDBACK_NOTE_FACTOR = 1.63

    def __init__(self):
        self._asg_bico_feedba_registry: Dict[str, AssignmentsBiConnectorFeedbackNoteRecord] = {}
        self._asg_bico_feedba_audit: List[str] = []

    def upsert_feedback_note_bico(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsBiConnectorFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in bi_connector."""
        asg_bico_feedba_rec = AssignmentsBiConnectorFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_bico_stage=stage,
            peer_variance_bico=float(value),
        )
        self._asg_bico_feedba_registry[rec_id] = asg_bico_feedba_rec
        self._asg_bico_feedba_audit.append(f"ASG:bico:FeedbackNote:{rec_id}={value:.2f}")
        return asg_bico_feedba_rec

    def audit_feedback_note_drift(self, asg_bico_feedba_obs: List[float]) -> Dict[str, Any]:
        """Evaluate FeedbackNote threshold drift and integrity digest."""
        asg_bico_feedba_breaches = [x for x in asg_bico_feedba_obs if x < 14.0 or x > 128.0]
        asg_bico_feedba_digest_src = f"ASG:bico:FeedbackNote:{len(asg_bico_feedba_obs)}:{len(asg_bico_feedba_breaches)}"
        asg_bico_feedba_digest = hashlib.sha256(asg_bico_feedba_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_bico_feedba_ratio = round(len(asg_bico_feedba_breaches) / float(len(asg_bico_feedba_obs)), 4) if asg_bico_feedba_obs else 0.0
        return {
            "entity": "FeedbackNote",
            "total": len(asg_bico_feedba_obs),
            "breaches": len(asg_bico_feedba_breaches),
            "breach_ratio": asg_bico_feedba_ratio,
            "digest": asg_bico_feedba_digest,
        }

    def filter_feedback_note_above_bico(self, min_peer_variance: float = 31.5) -> List[AssignmentsBiConnectorFeedbackNoteRecord]:
        """Return FeedbackNote records in bi_connector where peer_variance_bico >= threshold."""
        return [r for r in self._asg_bico_feedba_registry.values() if r.peer_variance_bico >= min_peer_variance]

    def export_feedback_note_snapshot_bico(self) -> str:
        """Serialize FeedbackNote bi_connector registry state as JSON snapshot."""
        asg_bico_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_bico_stage,
                "peer_variance": r.peer_variance_bico,
                "score": r.compute_feedback_note_score_bico(),
            }
            for r in self._asg_bico_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "bi_connector", "entity": "FeedbackNote", "rows": asg_bico_feedba_rows}, indent=2)
