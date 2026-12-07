"""Enterprise LMS Assignments: Security Boundary Interceptor.

Domain Code: ASG | Module: assignments.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_SECURITY_INTERCEPTOR_VERSION = "2.6.5"
ASG_SECURITY_INTERCEPTOR_SEED = 205
ASG_SECURITY_INTERCEPTOR_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_SECURITY_INTERCEPTOR_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsSecurityInterceptorDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.3
    peer_variance: float = 2.25
    completion_ratio: float = 35.0
    rubric_score: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_security_interceptor_205"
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

class AssignmentsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Assignments (ASG)."""

    def __init__(self, capacity: float = 25.0, refill_per_sec: float = 2.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._assignments_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_homework_task_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for HomeworkTask actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._assignments_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._assignments_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._assignments_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_rubric_mapping_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from RubricMapping input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class AssignmentsSecurityInterceptorHomeworkTaskRecord:
    """Security Boundary Interceptor record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_sein_stage: str = "DRAFTED"
    late_penalty_sein: float = 6.4
    asg_sein_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "homework_task"])
    asg_sein_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_sein(self, weight: float = 1.35) -> float:
        """Evaluate sein weighted late_penalty score for HomeworkTask."""
        asg_sein_homewo_raw = (self.late_penalty_sein * weight) + 0.4
        asg_sein_homewo_clamped = max(6.0, min(105.0, asg_sein_homewo_raw))
        return round(asg_sein_homewo_clamped, 4)

    def validate_homework_task_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask security_interceptor invariants and late_penalty bounds [6.0, 105.0]."""
        asg_sein_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_sein_homewo_issues.append("ASG-sein-01: missing homework_task_id")
        if self.late_penalty_sein < 6.0 or self.late_penalty_sein > 105.0:
            asg_sein_homewo_issues.append(f"ASG-sein-01: late_penalty={self.late_penalty_sein} outside [6.0, 105.0]")
        if self.assignments_sein_stage not in ASG_SECURITY_INTERCEPTOR_STATES:
            asg_sein_homewo_issues.append(f"ASG-sein-01: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_homewo_issues) == 0, asg_sein_homewo_issues


class AssignmentsSecurityInterceptorHomeworkTaskProcessor:
    """Security Boundary Interceptor processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 105
    ASG_HOMEWORK_TASK_FACTOR = 1.35

    def __init__(self):
        self._asg_sein_homewo_registry: Dict[str, AssignmentsSecurityInterceptorHomeworkTaskRecord] = {}
        self._asg_sein_homewo_audit: List[str] = []

    def upsert_homework_task_sein(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsSecurityInterceptorHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in security_interceptor."""
        asg_sein_homewo_rec = AssignmentsSecurityInterceptorHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_sein_stage=stage,
            late_penalty_sein=float(value),
        )
        self._asg_sein_homewo_registry[rec_id] = asg_sein_homewo_rec
        self._asg_sein_homewo_audit.append(f"ASG:sein:HomeworkTask:{rec_id}={value:.2f}")
        return asg_sein_homewo_rec

    def entropy_homework_task_buckets(self, asg_sein_homewo_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for HomeworkTask."""
        if not asg_sein_homewo_points:
            return {"entity": "HomeworkTask", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        asg_sein_homewo_lo, asg_sein_homewo_hi = min(asg_sein_homewo_points), max(asg_sein_homewo_points)
        asg_sein_homewo_span = (asg_sein_homewo_hi - asg_sein_homewo_lo) or 1.0
        asg_sein_homewo_hist = [0] * bins
        for asg_sein_homewo_p in asg_sein_homewo_points:
            asg_sein_homewo_bi = min(bins - 1, int(((asg_sein_homewo_p - asg_sein_homewo_lo) / asg_sein_homewo_span) * bins))
            asg_sein_homewo_hist[asg_sein_homewo_bi] += 1
        asg_sein_homewo_tot = float(len(asg_sein_homewo_points))
        asg_sein_homewo_ent = -sum((c / asg_sein_homewo_tot) * math.log2(c / asg_sein_homewo_tot) for c in asg_sein_homewo_hist if c > 0)
        return {
            "entity": "HomeworkTask",
            "bins": asg_sein_homewo_hist,
            "entropy": round(asg_sein_homewo_ent, 4),
        }

    def filter_homework_task_above_sein(self, min_late_penalty: float = 6.0) -> List[AssignmentsSecurityInterceptorHomeworkTaskRecord]:
        """Return HomeworkTask records in security_interceptor where late_penalty_sein >= threshold."""
        return [r for r in self._asg_sein_homewo_registry.values() if r.late_penalty_sein >= min_late_penalty]

    def export_homework_task_snapshot_sein(self) -> str:
        """Serialize HomeworkTask security_interceptor registry state as JSON snapshot."""
        asg_sein_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_sein_stage,
                "late_penalty": r.late_penalty_sein,
                "score": r.compute_homework_task_score_sein(),
            }
            for r in self._asg_sein_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "security_interceptor", "entity": "HomeworkTask", "rows": asg_sein_homewo_rows}, indent=2)

@dataclass
class AssignmentsSecurityInterceptorRubricMappingRecord:
    """Security Boundary Interceptor record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_sein_stage: str = "PUBLISHED"
    peer_variance_sein: float = 19.1
    asg_sein_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "rubric_mapping"])
    asg_sein_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_sein(self, weight: float = 1.52) -> float:
        """Evaluate sein weighted peer_variance score for RubricMapping."""
        asg_sein_rubric_raw = (self.peer_variance_sein * weight) + 2.1
        asg_sein_rubric_clamped = max(17.0, min(134.0, asg_sein_rubric_raw))
        return round(asg_sein_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping security_interceptor invariants and peer_variance bounds [17.0, 134.0]."""
        asg_sein_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_sein_rubric_issues.append("ASG-sein-02: missing rubric_mapping_id")
        if self.peer_variance_sein < 17.0 or self.peer_variance_sein > 134.0:
            asg_sein_rubric_issues.append(f"ASG-sein-02: peer_variance={self.peer_variance_sein} outside [17.0, 134.0]")
        if self.assignments_sein_stage not in ASG_SECURITY_INTERCEPTOR_STATES:
            asg_sein_rubric_issues.append(f"ASG-sein-02: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_rubric_issues) == 0, asg_sein_rubric_issues


class AssignmentsSecurityInterceptorRubricMappingProcessor:
    """Security Boundary Interceptor processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 134
    ASG_RUBRIC_MAPPING_FACTOR = 1.52

    def __init__(self):
        self._asg_sein_rubric_registry: Dict[str, AssignmentsSecurityInterceptorRubricMappingRecord] = {}
        self._asg_sein_rubric_audit: List[str] = []

    def upsert_rubric_mapping_sein(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsSecurityInterceptorRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in security_interceptor."""
        asg_sein_rubric_rec = AssignmentsSecurityInterceptorRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_sein_stage=stage,
            peer_variance_sein=float(value),
        )
        self._asg_sein_rubric_registry[rec_id] = asg_sein_rubric_rec
        self._asg_sein_rubric_audit.append(f"ASG:sein:RubricMapping:{rec_id}={value:.2f}")
        return asg_sein_rubric_rec

    def evaluate_rubric_mapping_cohort(self, asg_sein_rubric_samples: List[float]) -> Dict[str, Any]:
        """Compute RubricMapping cohort dispersion and z-score outlier count."""
        if not asg_sein_rubric_samples:
            return {"entity": "RubricMapping", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        asg_sein_rubric_scaled = [round((v * self.ASG_RUBRIC_MAPPING_FACTOR) + 2.1, 4) for v in asg_sein_rubric_samples]
        asg_sein_rubric_n = len(asg_sein_rubric_scaled)
        asg_sein_rubric_mean = sum(asg_sein_rubric_scaled) / float(asg_sein_rubric_n)
        asg_sein_rubric_var = sum((x - asg_sein_rubric_mean) ** 2 for x in asg_sein_rubric_scaled) / float(asg_sein_rubric_n)
        asg_sein_rubric_std = math.sqrt(asg_sein_rubric_var) or 1e-6
        asg_sein_rubric_outliers = sum(1 for x in asg_sein_rubric_scaled if abs(x - asg_sein_rubric_mean) > 2.0 * asg_sein_rubric_std)
        return {
            "entity": "RubricMapping",
            "metric": "peer_variance",
            "count": asg_sein_rubric_n,
            "mean": round(asg_sein_rubric_mean, 4),
            "std_dev": round(asg_sein_rubric_std, 4),
            "outliers": asg_sein_rubric_outliers,
        }

    def filter_rubric_mapping_above_sein(self, min_peer_variance: float = 20.5) -> List[AssignmentsSecurityInterceptorRubricMappingRecord]:
        """Return RubricMapping records in security_interceptor where peer_variance_sein >= threshold."""
        return [r for r in self._asg_sein_rubric_registry.values() if r.peer_variance_sein >= min_peer_variance]

    def export_rubric_mapping_snapshot_sein(self) -> str:
        """Serialize RubricMapping security_interceptor registry state as JSON snapshot."""
        asg_sein_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_sein_stage,
                "peer_variance": r.peer_variance_sein,
                "score": r.compute_rubric_mapping_score_sein(),
            }
            for r in self._asg_sein_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "security_interceptor", "entity": "RubricMapping", "rows": asg_sein_rubric_rows}, indent=2)

@dataclass
class AssignmentsSecurityInterceptorPeerReviewSlotRecord:
    """Security Boundary Interceptor record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_sein_stage: str = "REVIEWED"
    completion_ratio_sein: float = 6.8
    asg_sein_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "peer_review_slot"])
    asg_sein_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_sein(self, weight: float = 1.69) -> float:
        """Evaluate sein weighted completion_ratio score for PeerReviewSlot."""
        asg_sein_peer_r_raw = (self.completion_ratio_sein * weight) + 3.8
        asg_sein_peer_r_clamped = max(3.0, min(163.0, asg_sein_peer_r_raw))
        return round(asg_sein_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot security_interceptor invariants and completion_ratio bounds [3.0, 163.0]."""
        asg_sein_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_sein_peer_r_issues.append("ASG-sein-03: missing peer_review_slot_id")
        if self.completion_ratio_sein < 3.0 or self.completion_ratio_sein > 163.0:
            asg_sein_peer_r_issues.append(f"ASG-sein-03: completion_ratio={self.completion_ratio_sein} outside [3.0, 163.0]")
        if self.assignments_sein_stage not in ASG_SECURITY_INTERCEPTOR_STATES:
            asg_sein_peer_r_issues.append(f"ASG-sein-03: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_peer_r_issues) == 0, asg_sein_peer_r_issues


class AssignmentsSecurityInterceptorPeerReviewSlotProcessor:
    """Security Boundary Interceptor processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 163
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.69

    def __init__(self):
        self._asg_sein_peer_r_registry: Dict[str, AssignmentsSecurityInterceptorPeerReviewSlotRecord] = {}
        self._asg_sein_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_sein(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsSecurityInterceptorPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in security_interceptor."""
        asg_sein_peer_r_rec = AssignmentsSecurityInterceptorPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_sein_stage=stage,
            completion_ratio_sein=float(value),
        )
        self._asg_sein_peer_r_registry[rec_id] = asg_sein_peer_r_rec
        self._asg_sein_peer_r_audit.append(f"ASG:sein:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_sein_peer_r_rec

    def smooth_peer_review_slot_series(self, asg_sein_peer_r_series: List[float], alpha: float = 0.42) -> Dict[str, Any]:
        """Apply exponential smoothing over PeerReviewSlot completion_ratio time series."""
        if not asg_sein_peer_r_series:
            return {"entity": "PeerReviewSlot", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        asg_sein_peer_r_ema = asg_sein_peer_r_series[0] * self.ASG_PEER_REVIEW_SLOT_FACTOR
        asg_sein_peer_r_prev = asg_sein_peer_r_ema
        for asg_sein_peer_r_pt in asg_sein_peer_r_series[1:]:
            asg_sein_peer_r_prev = asg_sein_peer_r_ema
            asg_sein_peer_r_adj = (asg_sein_peer_r_pt * self.ASG_PEER_REVIEW_SLOT_FACTOR) + 3.8
            asg_sein_peer_r_ema = (alpha * asg_sein_peer_r_adj) + ((1.0 - alpha) * asg_sein_peer_r_ema)
        return {
            "entity": "PeerReviewSlot",
            "metric": "completion_ratio",
            "ema": round(asg_sein_peer_r_ema, 4),
            "slope": round(asg_sein_peer_r_ema - asg_sein_peer_r_prev, 4),
        }

    def filter_peer_review_slot_above_sein(self, min_completion_ratio: float = 10.0) -> List[AssignmentsSecurityInterceptorPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in security_interceptor where completion_ratio_sein >= threshold."""
        return [r for r in self._asg_sein_peer_r_registry.values() if r.completion_ratio_sein >= min_completion_ratio]

    def export_peer_review_slot_snapshot_sein(self) -> str:
        """Serialize PeerReviewSlot security_interceptor registry state as JSON snapshot."""
        asg_sein_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_sein_stage,
                "completion_ratio": r.completion_ratio_sein,
                "score": r.compute_peer_review_slot_score_sein(),
            }
            for r in self._asg_sein_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "security_interceptor", "entity": "PeerReviewSlot", "rows": asg_sein_peer_r_rows}, indent=2)

@dataclass
class AssignmentsSecurityInterceptorPenaltyWindowRecord:
    """Security Boundary Interceptor record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_sein_stage: str = "LOCKED"
    rubric_score_sein: float = 14.8
    asg_sein_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "penalty_window"])
    asg_sein_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_sein(self, weight: float = 1.01) -> float:
        """Evaluate sein weighted rubric_score score for PenaltyWindow."""
        asg_sein_penalt_raw = (self.rubric_score_sein * weight) + 0.8
        asg_sein_penalt_clamped = max(14.0, min(192.0, asg_sein_penalt_raw))
        return round(asg_sein_penalt_clamped, 4)

    def validate_penalty_window_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow security_interceptor invariants and rubric_score bounds [14.0, 192.0]."""
        asg_sein_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_sein_penalt_issues.append("ASG-sein-04: missing penalty_window_id")
        if self.rubric_score_sein < 14.0 or self.rubric_score_sein > 192.0:
            asg_sein_penalt_issues.append(f"ASG-sein-04: rubric_score={self.rubric_score_sein} outside [14.0, 192.0]")
        if self.assignments_sein_stage not in ASG_SECURITY_INTERCEPTOR_STATES:
            asg_sein_penalt_issues.append(f"ASG-sein-04: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_penalt_issues) == 0, asg_sein_penalt_issues


class AssignmentsSecurityInterceptorPenaltyWindowProcessor:
    """Security Boundary Interceptor processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 192
    ASG_PENALTY_WINDOW_FACTOR = 1.01

    def __init__(self):
        self._asg_sein_penalt_registry: Dict[str, AssignmentsSecurityInterceptorPenaltyWindowRecord] = {}
        self._asg_sein_penalt_audit: List[str] = []

    def upsert_penalty_window_sein(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsSecurityInterceptorPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in security_interceptor."""
        asg_sein_penalt_rec = AssignmentsSecurityInterceptorPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_sein_stage=stage,
            rubric_score_sein=float(value),
        )
        self._asg_sein_penalt_registry[rec_id] = asg_sein_penalt_rec
        self._asg_sein_penalt_audit.append(f"ASG:sein:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_sein_penalt_rec

    def quantiles_penalty_window_band(self, asg_sein_penalt_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PenaltyWindow rubric_score."""
        if not asg_sein_penalt_values:
            return {"entity": "PenaltyWindow", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_sein_penalt_sorted = sorted(round(v * self.ASG_PENALTY_WINDOW_FACTOR + 0.8, 4) for v in asg_sein_penalt_values)
        asg_sein_penalt_k = len(asg_sein_penalt_sorted) - 1
        asg_sein_penalt_p25 = asg_sein_penalt_sorted[int(0.25 * asg_sein_penalt_k)]
        asg_sein_penalt_p50 = asg_sein_penalt_sorted[int(0.50 * asg_sein_penalt_k)]
        asg_sein_penalt_p90 = asg_sein_penalt_sorted[int(0.90 * asg_sein_penalt_k)]
        return {
            "entity": "PenaltyWindow",
            "metric": "rubric_score",
            "p25": asg_sein_penalt_p25,
            "p50": asg_sein_penalt_p50,
            "p90": asg_sein_penalt_p90,
        }

    def filter_penalty_window_above_sein(self, min_rubric_score: float = 24.5) -> List[AssignmentsSecurityInterceptorPenaltyWindowRecord]:
        """Return PenaltyWindow records in security_interceptor where rubric_score_sein >= threshold."""
        return [r for r in self._asg_sein_penalt_registry.values() if r.rubric_score_sein >= min_rubric_score]

    def export_penalty_window_snapshot_sein(self) -> str:
        """Serialize PenaltyWindow security_interceptor registry state as JSON snapshot."""
        asg_sein_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_sein_stage,
                "rubric_score": r.rubric_score_sein,
                "score": r.compute_penalty_window_score_sein(),
            }
            for r in self._asg_sein_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "security_interceptor", "entity": "PenaltyWindow", "rows": asg_sein_penalt_rows}, indent=2)

@dataclass
class AssignmentsSecurityInterceptorSubmissionQuotaRecord:
    """Security Boundary Interceptor record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_sein_stage: str = "DRAFTED"
    late_penalty_sein: float = 27.5
    asg_sein_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "submission_quota"])
    asg_sein_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_sein(self, weight: float = 1.18) -> float:
        """Evaluate sein weighted late_penalty score for SubmissionQuota."""
        asg_sein_submis_raw = (self.late_penalty_sein * weight) + 2.5
        asg_sein_submis_clamped = max(25.0, min(71.0, asg_sein_submis_raw))
        return round(asg_sein_submis_clamped, 4)

    def validate_submission_quota_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota security_interceptor invariants and late_penalty bounds [25.0, 71.0]."""
        asg_sein_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_sein_submis_issues.append("ASG-sein-05: missing submission_quota_id")
        if self.late_penalty_sein < 25.0 or self.late_penalty_sein > 71.0:
            asg_sein_submis_issues.append(f"ASG-sein-05: late_penalty={self.late_penalty_sein} outside [25.0, 71.0]")
        if self.assignments_sein_stage not in ASG_SECURITY_INTERCEPTOR_STATES:
            asg_sein_submis_issues.append(f"ASG-sein-05: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_submis_issues) == 0, asg_sein_submis_issues


class AssignmentsSecurityInterceptorSubmissionQuotaProcessor:
    """Security Boundary Interceptor processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 71
    ASG_SUBMISSION_QUOTA_FACTOR = 1.18

    def __init__(self):
        self._asg_sein_submis_registry: Dict[str, AssignmentsSecurityInterceptorSubmissionQuotaRecord] = {}
        self._asg_sein_submis_audit: List[str] = []

    def upsert_submission_quota_sein(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsSecurityInterceptorSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in security_interceptor."""
        asg_sein_submis_rec = AssignmentsSecurityInterceptorSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_sein_stage=stage,
            late_penalty_sein=float(value),
        )
        self._asg_sein_submis_registry[rec_id] = asg_sein_submis_rec
        self._asg_sein_submis_audit.append(f"ASG:sein:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_sein_submis_rec

    def audit_submission_quota_drift(self, asg_sein_submis_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SubmissionQuota threshold drift and integrity digest."""
        asg_sein_submis_breaches = [x for x in asg_sein_submis_obs if x < 25.0 or x > 71.0]
        asg_sein_submis_digest_src = f"ASG:sein:SubmissionQuota:{len(asg_sein_submis_obs)}:{len(asg_sein_submis_breaches)}"
        asg_sein_submis_digest = hashlib.sha256(asg_sein_submis_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_sein_submis_ratio = round(len(asg_sein_submis_breaches) / float(len(asg_sein_submis_obs)), 4) if asg_sein_submis_obs else 0.0
        return {
            "entity": "SubmissionQuota",
            "total": len(asg_sein_submis_obs),
            "breaches": len(asg_sein_submis_breaches),
            "breach_ratio": asg_sein_submis_ratio,
            "digest": asg_sein_submis_digest,
        }

    def filter_submission_quota_above_sein(self, min_late_penalty: float = 39.0) -> List[AssignmentsSecurityInterceptorSubmissionQuotaRecord]:
        """Return SubmissionQuota records in security_interceptor where late_penalty_sein >= threshold."""
        return [r for r in self._asg_sein_submis_registry.values() if r.late_penalty_sein >= min_late_penalty]

    def export_submission_quota_snapshot_sein(self) -> str:
        """Serialize SubmissionQuota security_interceptor registry state as JSON snapshot."""
        asg_sein_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_sein_stage,
                "late_penalty": r.late_penalty_sein,
                "score": r.compute_submission_quota_score_sein(),
            }
            for r in self._asg_sein_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "security_interceptor", "entity": "SubmissionQuota", "rows": asg_sein_submis_rows}, indent=2)

@dataclass
class AssignmentsSecurityInterceptorFeedbackNoteRecord:
    """Security Boundary Interceptor record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_sein_stage: str = "PUBLISHED"
    peer_variance_sein: float = 15.2
    asg_sein_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "sein", "feedback_note"])
    asg_sein_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_sein(self, weight: float = 1.35) -> float:
        """Evaluate sein weighted peer_variance score for FeedbackNote."""
        asg_sein_feedba_raw = (self.peer_variance_sein * weight) + 4.2
        asg_sein_feedba_clamped = max(11.0, min(100.0, asg_sein_feedba_raw))
        return round(asg_sein_feedba_clamped, 4)

    def validate_feedback_note_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote security_interceptor invariants and peer_variance bounds [11.0, 100.0]."""
        asg_sein_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_sein_feedba_issues.append("ASG-sein-06: missing feedback_note_id")
        if self.peer_variance_sein < 11.0 or self.peer_variance_sein > 100.0:
            asg_sein_feedba_issues.append(f"ASG-sein-06: peer_variance={self.peer_variance_sein} outside [11.0, 100.0]")
        if self.assignments_sein_stage not in ASG_SECURITY_INTERCEPTOR_STATES:
            asg_sein_feedba_issues.append(f"ASG-sein-06: invalid stage {self.assignments_sein_stage}")
        return len(asg_sein_feedba_issues) == 0, asg_sein_feedba_issues


class AssignmentsSecurityInterceptorFeedbackNoteProcessor:
    """Security Boundary Interceptor processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 100
    ASG_FEEDBACK_NOTE_FACTOR = 1.35

    def __init__(self):
        self._asg_sein_feedba_registry: Dict[str, AssignmentsSecurityInterceptorFeedbackNoteRecord] = {}
        self._asg_sein_feedba_audit: List[str] = []

    def upsert_feedback_note_sein(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsSecurityInterceptorFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in security_interceptor."""
        asg_sein_feedba_rec = AssignmentsSecurityInterceptorFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_sein_stage=stage,
            peer_variance_sein=float(value),
        )
        self._asg_sein_feedba_registry[rec_id] = asg_sein_feedba_rec
        self._asg_sein_feedba_audit.append(f"ASG:sein:FeedbackNote:{rec_id}={value:.2f}")
        return asg_sein_feedba_rec

    def entropy_feedback_note_buckets(self, asg_sein_feedba_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for FeedbackNote."""
        if not asg_sein_feedba_points:
            return {"entity": "FeedbackNote", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        asg_sein_feedba_lo, asg_sein_feedba_hi = min(asg_sein_feedba_points), max(asg_sein_feedba_points)
        asg_sein_feedba_span = (asg_sein_feedba_hi - asg_sein_feedba_lo) or 1.0
        asg_sein_feedba_hist = [0] * bins
        for asg_sein_feedba_p in asg_sein_feedba_points:
            asg_sein_feedba_bi = min(bins - 1, int(((asg_sein_feedba_p - asg_sein_feedba_lo) / asg_sein_feedba_span) * bins))
            asg_sein_feedba_hist[asg_sein_feedba_bi] += 1
        asg_sein_feedba_tot = float(len(asg_sein_feedba_points))
        asg_sein_feedba_ent = -sum((c / asg_sein_feedba_tot) * math.log2(c / asg_sein_feedba_tot) for c in asg_sein_feedba_hist if c > 0)
        return {
            "entity": "FeedbackNote",
            "bins": asg_sein_feedba_hist,
            "entropy": round(asg_sein_feedba_ent, 4),
        }

    def filter_feedback_note_above_sein(self, min_peer_variance: float = 28.5) -> List[AssignmentsSecurityInterceptorFeedbackNoteRecord]:
        """Return FeedbackNote records in security_interceptor where peer_variance_sein >= threshold."""
        return [r for r in self._asg_sein_feedba_registry.values() if r.peer_variance_sein >= min_peer_variance]

    def export_feedback_note_snapshot_sein(self) -> str:
        """Serialize FeedbackNote security_interceptor registry state as JSON snapshot."""
        asg_sein_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_sein_stage,
                "peer_variance": r.peer_variance_sein,
                "score": r.compute_feedback_note_score_sein(),
            }
            for r in self._asg_sein_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "security_interceptor", "entity": "FeedbackNote", "rows": asg_sein_feedba_rows}, indent=2)
