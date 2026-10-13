"""Enterprise LMS Assignments: Performance Telemetry Collector.

Domain Code: ASG | Module: assignments.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_TELEMETRY_COLLECTOR_VERSION = "2.6.1"
ASG_TELEMETRY_COLLECTOR_SEED = 191
ASG_TELEMETRY_COLLECTOR_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_TELEMETRY_COLLECTOR_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsTelemetryCollectorDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.66
    peer_variance: float = 1.55
    completion_ratio: float = 21.0
    rubric_score: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_telemetry_collector_191"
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

class AssignmentsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Assignments (ASG)."""

    def __init__(self, window_limit: int = 391):
        self.window_limit = window_limit
        self._assignments_samples: Dict[str, List[float]] = defaultdict(list)
        self._assignments_counters: Dict[str, int] = defaultdict(int)

    def record_homework_task_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._assignments_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._assignments_counters[operation] += 1

    def percentiles_rubric_mapping(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for RubricMapping."""
        vals = sorted(self._assignments_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class AssignmentsTelemetryCollectorHomeworkTaskRecord:
    """Performance Telemetry Collector record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_teco_stage: str = "DRAFTED"
    late_penalty_teco: float = 17.9
    asg_teco_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "teco", "homework_task"])
    asg_teco_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_teco(self, weight: float = 1.21) -> float:
        """Evaluate teco weighted late_penalty score for HomeworkTask."""
        asg_teco_homewo_raw = (self.late_penalty_teco * weight) + 0.9
        asg_teco_homewo_clamped = max(17.0, min(91.0, asg_teco_homewo_raw))
        return round(asg_teco_homewo_clamped, 4)

    def validate_homework_task_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask telemetry_collector invariants and late_penalty bounds [17.0, 91.0]."""
        asg_teco_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_teco_homewo_issues.append("ASG-teco-01: missing homework_task_id")
        if self.late_penalty_teco < 17.0 or self.late_penalty_teco > 91.0:
            asg_teco_homewo_issues.append(f"ASG-teco-01: late_penalty={self.late_penalty_teco} outside [17.0, 91.0]")
        if self.assignments_teco_stage not in ASG_TELEMETRY_COLLECTOR_STATES:
            asg_teco_homewo_issues.append(f"ASG-teco-01: invalid stage {self.assignments_teco_stage}")
        return len(asg_teco_homewo_issues) == 0, asg_teco_homewo_issues


class AssignmentsTelemetryCollectorHomeworkTaskProcessor:
    """Performance Telemetry Collector processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 91
    ASG_HOMEWORK_TASK_FACTOR = 1.21

    def __init__(self):
        self._asg_teco_homewo_registry: Dict[str, AssignmentsTelemetryCollectorHomeworkTaskRecord] = {}
        self._asg_teco_homewo_audit: List[str] = []

    def upsert_homework_task_teco(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsTelemetryCollectorHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in telemetry_collector."""
        asg_teco_homewo_rec = AssignmentsTelemetryCollectorHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_teco_stage=stage,
            late_penalty_teco=float(value),
        )
        self._asg_teco_homewo_registry[rec_id] = asg_teco_homewo_rec
        self._asg_teco_homewo_audit.append(f"ASG:teco:HomeworkTask:{rec_id}={value:.2f}")
        return asg_teco_homewo_rec

    def quantiles_homework_task_band(self, asg_teco_homewo_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for HomeworkTask late_penalty."""
        if not asg_teco_homewo_values:
            return {"entity": "HomeworkTask", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_teco_homewo_sorted = sorted(round(v * self.ASG_HOMEWORK_TASK_FACTOR + 0.9, 4) for v in asg_teco_homewo_values)
        asg_teco_homewo_k = len(asg_teco_homewo_sorted) - 1
        asg_teco_homewo_p25 = asg_teco_homewo_sorted[int(0.25 * asg_teco_homewo_k)]
        asg_teco_homewo_p50 = asg_teco_homewo_sorted[int(0.50 * asg_teco_homewo_k)]
        asg_teco_homewo_p90 = asg_teco_homewo_sorted[int(0.90 * asg_teco_homewo_k)]
        return {
            "entity": "HomeworkTask",
            "metric": "late_penalty",
            "p25": asg_teco_homewo_p25,
            "p50": asg_teco_homewo_p50,
            "p90": asg_teco_homewo_p90,
        }

    def filter_homework_task_above_teco(self, min_late_penalty: float = 17.0) -> List[AssignmentsTelemetryCollectorHomeworkTaskRecord]:
        """Return HomeworkTask records in telemetry_collector where late_penalty_teco >= threshold."""
        return [r for r in self._asg_teco_homewo_registry.values() if r.late_penalty_teco >= min_late_penalty]

    def export_homework_task_snapshot_teco(self) -> str:
        """Serialize HomeworkTask telemetry_collector registry state as JSON snapshot."""
        asg_teco_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_teco_stage,
                "late_penalty": r.late_penalty_teco,
                "score": r.compute_homework_task_score_teco(),
            }
            for r in self._asg_teco_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "telemetry_collector", "entity": "HomeworkTask", "rows": asg_teco_homewo_rows}, indent=2)

@dataclass
class AssignmentsTelemetryCollectorRubricMappingRecord:
    """Performance Telemetry Collector record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_teco_stage: str = "PUBLISHED"
    peer_variance_teco: float = 4.2
    asg_teco_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "teco", "rubric_mapping"])
    asg_teco_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_teco(self, weight: float = 1.38) -> float:
        """Evaluate teco weighted peer_variance score for RubricMapping."""
        asg_teco_rubric_raw = (self.peer_variance_teco * weight) + 1.2
        asg_teco_rubric_clamped = max(3.0, min(120.0, asg_teco_rubric_raw))
        return round(asg_teco_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping telemetry_collector invariants and peer_variance bounds [3.0, 120.0]."""
        asg_teco_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_teco_rubric_issues.append("ASG-teco-02: missing rubric_mapping_id")
        if self.peer_variance_teco < 3.0 or self.peer_variance_teco > 120.0:
            asg_teco_rubric_issues.append(f"ASG-teco-02: peer_variance={self.peer_variance_teco} outside [3.0, 120.0]")
        if self.assignments_teco_stage not in ASG_TELEMETRY_COLLECTOR_STATES:
            asg_teco_rubric_issues.append(f"ASG-teco-02: invalid stage {self.assignments_teco_stage}")
        return len(asg_teco_rubric_issues) == 0, asg_teco_rubric_issues


class AssignmentsTelemetryCollectorRubricMappingProcessor:
    """Performance Telemetry Collector processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 120
    ASG_RUBRIC_MAPPING_FACTOR = 1.38

    def __init__(self):
        self._asg_teco_rubric_registry: Dict[str, AssignmentsTelemetryCollectorRubricMappingRecord] = {}
        self._asg_teco_rubric_audit: List[str] = []

    def upsert_rubric_mapping_teco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsTelemetryCollectorRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in telemetry_collector."""
        asg_teco_rubric_rec = AssignmentsTelemetryCollectorRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_teco_stage=stage,
            peer_variance_teco=float(value),
        )
        self._asg_teco_rubric_registry[rec_id] = asg_teco_rubric_rec
        self._asg_teco_rubric_audit.append(f"ASG:teco:RubricMapping:{rec_id}={value:.2f}")
        return asg_teco_rubric_rec

    def audit_rubric_mapping_drift(self, asg_teco_rubric_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RubricMapping threshold drift and integrity digest."""
        asg_teco_rubric_breaches = [x for x in asg_teco_rubric_obs if x < 3.0 or x > 120.0]
        asg_teco_rubric_digest_src = f"ASG:teco:RubricMapping:{len(asg_teco_rubric_obs)}:{len(asg_teco_rubric_breaches)}"
        asg_teco_rubric_digest = hashlib.sha256(asg_teco_rubric_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_teco_rubric_ratio = round(len(asg_teco_rubric_breaches) / float(len(asg_teco_rubric_obs)), 4) if asg_teco_rubric_obs else 0.0
        return {
            "entity": "RubricMapping",
            "total": len(asg_teco_rubric_obs),
            "breaches": len(asg_teco_rubric_breaches),
            "breach_ratio": asg_teco_rubric_ratio,
            "digest": asg_teco_rubric_digest,
        }

    def filter_rubric_mapping_above_teco(self, min_peer_variance: float = 6.5) -> List[AssignmentsTelemetryCollectorRubricMappingRecord]:
        """Return RubricMapping records in telemetry_collector where peer_variance_teco >= threshold."""
        return [r for r in self._asg_teco_rubric_registry.values() if r.peer_variance_teco >= min_peer_variance]

    def export_rubric_mapping_snapshot_teco(self) -> str:
        """Serialize RubricMapping telemetry_collector registry state as JSON snapshot."""
        asg_teco_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_teco_stage,
                "peer_variance": r.peer_variance_teco,
                "score": r.compute_rubric_mapping_score_teco(),
            }
            for r in self._asg_teco_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "telemetry_collector", "entity": "RubricMapping", "rows": asg_teco_rubric_rows}, indent=2)

@dataclass
class AssignmentsTelemetryCollectorPeerReviewSlotRecord:
    """Performance Telemetry Collector record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_teco_stage: str = "REVIEWED"
    completion_ratio_teco: float = 15.5
    asg_teco_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "teco", "peer_review_slot"])
    asg_teco_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_teco(self, weight: float = 1.55) -> float:
        """Evaluate teco weighted completion_ratio score for PeerReviewSlot."""
        asg_teco_peer_r_raw = (self.completion_ratio_teco * weight) + 1.5
        asg_teco_peer_r_clamped = max(14.0, min(149.0, asg_teco_peer_r_raw))
        return round(asg_teco_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot telemetry_collector invariants and completion_ratio bounds [14.0, 149.0]."""
        asg_teco_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_teco_peer_r_issues.append("ASG-teco-03: missing peer_review_slot_id")
        if self.completion_ratio_teco < 14.0 or self.completion_ratio_teco > 149.0:
            asg_teco_peer_r_issues.append(f"ASG-teco-03: completion_ratio={self.completion_ratio_teco} outside [14.0, 149.0]")
        if self.assignments_teco_stage not in ASG_TELEMETRY_COLLECTOR_STATES:
            asg_teco_peer_r_issues.append(f"ASG-teco-03: invalid stage {self.assignments_teco_stage}")
        return len(asg_teco_peer_r_issues) == 0, asg_teco_peer_r_issues


class AssignmentsTelemetryCollectorPeerReviewSlotProcessor:
    """Performance Telemetry Collector processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 149
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.55

    def __init__(self):
        self._asg_teco_peer_r_registry: Dict[str, AssignmentsTelemetryCollectorPeerReviewSlotRecord] = {}
        self._asg_teco_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_teco(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsTelemetryCollectorPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in telemetry_collector."""
        asg_teco_peer_r_rec = AssignmentsTelemetryCollectorPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_teco_stage=stage,
            completion_ratio_teco=float(value),
        )
        self._asg_teco_peer_r_registry[rec_id] = asg_teco_peer_r_rec
        self._asg_teco_peer_r_audit.append(f"ASG:teco:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_teco_peer_r_rec

    def entropy_peer_review_slot_buckets(self, asg_teco_peer_r_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for PeerReviewSlot."""
        if not asg_teco_peer_r_points:
            return {"entity": "PeerReviewSlot", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        asg_teco_peer_r_lo, asg_teco_peer_r_hi = min(asg_teco_peer_r_points), max(asg_teco_peer_r_points)
        asg_teco_peer_r_span = (asg_teco_peer_r_hi - asg_teco_peer_r_lo) or 1.0
        asg_teco_peer_r_hist = [0] * bins
        for asg_teco_peer_r_p in asg_teco_peer_r_points:
            asg_teco_peer_r_bi = min(bins - 1, int(((asg_teco_peer_r_p - asg_teco_peer_r_lo) / asg_teco_peer_r_span) * bins))
            asg_teco_peer_r_hist[asg_teco_peer_r_bi] += 1
        asg_teco_peer_r_tot = float(len(asg_teco_peer_r_points))
        asg_teco_peer_r_ent = -sum((c / asg_teco_peer_r_tot) * math.log2(c / asg_teco_peer_r_tot) for c in asg_teco_peer_r_hist if c > 0)
        return {
            "entity": "PeerReviewSlot",
            "bins": asg_teco_peer_r_hist,
            "entropy": round(asg_teco_peer_r_ent, 4),
        }

    def filter_peer_review_slot_above_teco(self, min_completion_ratio: float = 21.0) -> List[AssignmentsTelemetryCollectorPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in telemetry_collector where completion_ratio_teco >= threshold."""
        return [r for r in self._asg_teco_peer_r_registry.values() if r.completion_ratio_teco >= min_completion_ratio]

    def export_peer_review_slot_snapshot_teco(self) -> str:
        """Serialize PeerReviewSlot telemetry_collector registry state as JSON snapshot."""
        asg_teco_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_teco_stage,
                "completion_ratio": r.completion_ratio_teco,
                "score": r.compute_peer_review_slot_score_teco(),
            }
            for r in self._asg_teco_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "telemetry_collector", "entity": "PeerReviewSlot", "rows": asg_teco_peer_r_rows}, indent=2)

@dataclass
class AssignmentsTelemetryCollectorPenaltyWindowRecord:
    """Performance Telemetry Collector record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_teco_stage: str = "LOCKED"
    rubric_score_teco: float = 26.8
    asg_teco_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "teco", "penalty_window"])
    asg_teco_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_teco(self, weight: float = 1.72) -> float:
        """Evaluate teco weighted rubric_score score for PenaltyWindow."""
        asg_teco_penalt_raw = (self.rubric_score_teco * weight) + 1.8
        asg_teco_penalt_clamped = max(25.0, min(178.0, asg_teco_penalt_raw))
        return round(asg_teco_penalt_clamped, 4)

    def validate_penalty_window_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow telemetry_collector invariants and rubric_score bounds [25.0, 178.0]."""
        asg_teco_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_teco_penalt_issues.append("ASG-teco-04: missing penalty_window_id")
        if self.rubric_score_teco < 25.0 or self.rubric_score_teco > 178.0:
            asg_teco_penalt_issues.append(f"ASG-teco-04: rubric_score={self.rubric_score_teco} outside [25.0, 178.0]")
        if self.assignments_teco_stage not in ASG_TELEMETRY_COLLECTOR_STATES:
            asg_teco_penalt_issues.append(f"ASG-teco-04: invalid stage {self.assignments_teco_stage}")
        return len(asg_teco_penalt_issues) == 0, asg_teco_penalt_issues


class AssignmentsTelemetryCollectorPenaltyWindowProcessor:
    """Performance Telemetry Collector processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 178
    ASG_PENALTY_WINDOW_FACTOR = 1.72

    def __init__(self):
        self._asg_teco_penalt_registry: Dict[str, AssignmentsTelemetryCollectorPenaltyWindowRecord] = {}
        self._asg_teco_penalt_audit: List[str] = []

    def upsert_penalty_window_teco(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsTelemetryCollectorPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in telemetry_collector."""
        asg_teco_penalt_rec = AssignmentsTelemetryCollectorPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_teco_stage=stage,
            rubric_score_teco=float(value),
        )
        self._asg_teco_penalt_registry[rec_id] = asg_teco_penalt_rec
        self._asg_teco_penalt_audit.append(f"ASG:teco:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_teco_penalt_rec

    def evaluate_penalty_window_cohort(self, asg_teco_penalt_samples: List[float]) -> Dict[str, Any]:
        """Compute PenaltyWindow cohort dispersion and z-score outlier count."""
        if not asg_teco_penalt_samples:
            return {"entity": "PenaltyWindow", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        asg_teco_penalt_scaled = [round((v * self.ASG_PENALTY_WINDOW_FACTOR) + 1.8, 4) for v in asg_teco_penalt_samples]
        asg_teco_penalt_n = len(asg_teco_penalt_scaled)
        asg_teco_penalt_mean = sum(asg_teco_penalt_scaled) / float(asg_teco_penalt_n)
        asg_teco_penalt_var = sum((x - asg_teco_penalt_mean) ** 2 for x in asg_teco_penalt_scaled) / float(asg_teco_penalt_n)
        asg_teco_penalt_std = math.sqrt(asg_teco_penalt_var) or 1e-6
        asg_teco_penalt_outliers = sum(1 for x in asg_teco_penalt_scaled if abs(x - asg_teco_penalt_mean) > 2.0 * asg_teco_penalt_std)
        return {
            "entity": "PenaltyWindow",
            "metric": "rubric_score",
            "count": asg_teco_penalt_n,
            "mean": round(asg_teco_penalt_mean, 4),
            "std_dev": round(asg_teco_penalt_std, 4),
            "outliers": asg_teco_penalt_outliers,
        }

    def filter_penalty_window_above_teco(self, min_rubric_score: float = 35.5) -> List[AssignmentsTelemetryCollectorPenaltyWindowRecord]:
        """Return PenaltyWindow records in telemetry_collector where rubric_score_teco >= threshold."""
        return [r for r in self._asg_teco_penalt_registry.values() if r.rubric_score_teco >= min_rubric_score]

    def export_penalty_window_snapshot_teco(self) -> str:
        """Serialize PenaltyWindow telemetry_collector registry state as JSON snapshot."""
        asg_teco_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_teco_stage,
                "rubric_score": r.rubric_score_teco,
                "score": r.compute_penalty_window_score_teco(),
            }
            for r in self._asg_teco_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "telemetry_collector", "entity": "PenaltyWindow", "rows": asg_teco_penalt_rows}, indent=2)

@dataclass
class AssignmentsTelemetryCollectorSubmissionQuotaRecord:
    """Performance Telemetry Collector record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_teco_stage: str = "DRAFTED"
    late_penalty_teco: float = 13.1
    asg_teco_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "teco", "submission_quota"])
    asg_teco_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_teco(self, weight: float = 1.04) -> float:
        """Evaluate teco weighted late_penalty score for SubmissionQuota."""
        asg_teco_submis_raw = (self.late_penalty_teco * weight) + 2.1
        asg_teco_submis_clamped = max(11.0, min(57.0, asg_teco_submis_raw))
        return round(asg_teco_submis_clamped, 4)

    def validate_submission_quota_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota telemetry_collector invariants and late_penalty bounds [11.0, 57.0]."""
        asg_teco_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_teco_submis_issues.append("ASG-teco-05: missing submission_quota_id")
        if self.late_penalty_teco < 11.0 or self.late_penalty_teco > 57.0:
            asg_teco_submis_issues.append(f"ASG-teco-05: late_penalty={self.late_penalty_teco} outside [11.0, 57.0]")
        if self.assignments_teco_stage not in ASG_TELEMETRY_COLLECTOR_STATES:
            asg_teco_submis_issues.append(f"ASG-teco-05: invalid stage {self.assignments_teco_stage}")
        return len(asg_teco_submis_issues) == 0, asg_teco_submis_issues


class AssignmentsTelemetryCollectorSubmissionQuotaProcessor:
    """Performance Telemetry Collector processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 57
    ASG_SUBMISSION_QUOTA_FACTOR = 1.04

    def __init__(self):
        self._asg_teco_submis_registry: Dict[str, AssignmentsTelemetryCollectorSubmissionQuotaRecord] = {}
        self._asg_teco_submis_audit: List[str] = []

    def upsert_submission_quota_teco(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsTelemetryCollectorSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in telemetry_collector."""
        asg_teco_submis_rec = AssignmentsTelemetryCollectorSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_teco_stage=stage,
            late_penalty_teco=float(value),
        )
        self._asg_teco_submis_registry[rec_id] = asg_teco_submis_rec
        self._asg_teco_submis_audit.append(f"ASG:teco:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_teco_submis_rec

    def smooth_submission_quota_series(self, asg_teco_submis_series: List[float], alpha: float = 0.3) -> Dict[str, Any]:
        """Apply exponential smoothing over SubmissionQuota late_penalty time series."""
        if not asg_teco_submis_series:
            return {"entity": "SubmissionQuota", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        asg_teco_submis_ema = asg_teco_submis_series[0] * self.ASG_SUBMISSION_QUOTA_FACTOR
        asg_teco_submis_prev = asg_teco_submis_ema
        for asg_teco_submis_pt in asg_teco_submis_series[1:]:
            asg_teco_submis_prev = asg_teco_submis_ema
            asg_teco_submis_adj = (asg_teco_submis_pt * self.ASG_SUBMISSION_QUOTA_FACTOR) + 2.1
            asg_teco_submis_ema = (alpha * asg_teco_submis_adj) + ((1.0 - alpha) * asg_teco_submis_ema)
        return {
            "entity": "SubmissionQuota",
            "metric": "late_penalty",
            "ema": round(asg_teco_submis_ema, 4),
            "slope": round(asg_teco_submis_ema - asg_teco_submis_prev, 4),
        }

    def filter_submission_quota_above_teco(self, min_late_penalty: float = 25.0) -> List[AssignmentsTelemetryCollectorSubmissionQuotaRecord]:
        """Return SubmissionQuota records in telemetry_collector where late_penalty_teco >= threshold."""
        return [r for r in self._asg_teco_submis_registry.values() if r.late_penalty_teco >= min_late_penalty]

    def export_submission_quota_snapshot_teco(self) -> str:
        """Serialize SubmissionQuota telemetry_collector registry state as JSON snapshot."""
        asg_teco_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_teco_stage,
                "late_penalty": r.late_penalty_teco,
                "score": r.compute_submission_quota_score_teco(),
            }
            for r in self._asg_teco_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "telemetry_collector", "entity": "SubmissionQuota", "rows": asg_teco_submis_rows}, indent=2)

@dataclass
class AssignmentsTelemetryCollectorFeedbackNoteRecord:
    """Performance Telemetry Collector record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_teco_stage: str = "PUBLISHED"
    peer_variance_teco: float = 24.4
    asg_teco_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "teco", "feedback_note"])
    asg_teco_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_teco(self, weight: float = 1.21) -> float:
        """Evaluate teco weighted peer_variance score for FeedbackNote."""
        asg_teco_feedba_raw = (self.peer_variance_teco * weight) + 2.4
        asg_teco_feedba_clamped = max(22.0, min(86.0, asg_teco_feedba_raw))
        return round(asg_teco_feedba_clamped, 4)

    def validate_feedback_note_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote telemetry_collector invariants and peer_variance bounds [22.0, 86.0]."""
        asg_teco_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_teco_feedba_issues.append("ASG-teco-06: missing feedback_note_id")
        if self.peer_variance_teco < 22.0 or self.peer_variance_teco > 86.0:
            asg_teco_feedba_issues.append(f"ASG-teco-06: peer_variance={self.peer_variance_teco} outside [22.0, 86.0]")
        if self.assignments_teco_stage not in ASG_TELEMETRY_COLLECTOR_STATES:
            asg_teco_feedba_issues.append(f"ASG-teco-06: invalid stage {self.assignments_teco_stage}")
        return len(asg_teco_feedba_issues) == 0, asg_teco_feedba_issues


class AssignmentsTelemetryCollectorFeedbackNoteProcessor:
    """Performance Telemetry Collector processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 86
    ASG_FEEDBACK_NOTE_FACTOR = 1.21

    def __init__(self):
        self._asg_teco_feedba_registry: Dict[str, AssignmentsTelemetryCollectorFeedbackNoteRecord] = {}
        self._asg_teco_feedba_audit: List[str] = []

    def upsert_feedback_note_teco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsTelemetryCollectorFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in telemetry_collector."""
        asg_teco_feedba_rec = AssignmentsTelemetryCollectorFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_teco_stage=stage,
            peer_variance_teco=float(value),
        )
        self._asg_teco_feedba_registry[rec_id] = asg_teco_feedba_rec
        self._asg_teco_feedba_audit.append(f"ASG:teco:FeedbackNote:{rec_id}={value:.2f}")
        return asg_teco_feedba_rec

    def quantiles_feedback_note_band(self, asg_teco_feedba_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FeedbackNote peer_variance."""
        if not asg_teco_feedba_values:
            return {"entity": "FeedbackNote", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_teco_feedba_sorted = sorted(round(v * self.ASG_FEEDBACK_NOTE_FACTOR + 2.4, 4) for v in asg_teco_feedba_values)
        asg_teco_feedba_k = len(asg_teco_feedba_sorted) - 1
        asg_teco_feedba_p25 = asg_teco_feedba_sorted[int(0.25 * asg_teco_feedba_k)]
        asg_teco_feedba_p50 = asg_teco_feedba_sorted[int(0.50 * asg_teco_feedba_k)]
        asg_teco_feedba_p90 = asg_teco_feedba_sorted[int(0.90 * asg_teco_feedba_k)]
        return {
            "entity": "FeedbackNote",
            "metric": "peer_variance",
            "p25": asg_teco_feedba_p25,
            "p50": asg_teco_feedba_p50,
            "p90": asg_teco_feedba_p90,
        }

    def filter_feedback_note_above_teco(self, min_peer_variance: float = 39.5) -> List[AssignmentsTelemetryCollectorFeedbackNoteRecord]:
        """Return FeedbackNote records in telemetry_collector where peer_variance_teco >= threshold."""
        return [r for r in self._asg_teco_feedba_registry.values() if r.peer_variance_teco >= min_peer_variance]

    def export_feedback_note_snapshot_teco(self) -> str:
        """Serialize FeedbackNote telemetry_collector registry state as JSON snapshot."""
        asg_teco_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_teco_stage,
                "peer_variance": r.peer_variance_teco,
                "score": r.compute_feedback_note_score_teco(),
            }
            for r in self._asg_teco_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "telemetry_collector", "entity": "FeedbackNote", "rows": asg_teco_feedba_rows}, indent=2)
