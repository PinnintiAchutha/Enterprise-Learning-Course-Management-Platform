"""Enterprise LMS Assignments: Cryptographic Audit Recorder.

Domain Code: ASG | Module: assignments.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for HomeworkTask, RubricMapping, and PeerReviewSlot.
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

ASG_AUDIT_RECORDER_VERSION = "2.6.3"
ASG_AUDIT_RECORDER_SEED = 163
ASG_AUDIT_RECORDER_STATES = ('DRAFTED', 'PUBLISHED', 'REVIEWED', 'LOCKED')
ASG_AUDIT_RECORDER_METRICS = ('late_penalty', 'peer_variance', 'completion_ratio', 'rubric_score')


@dataclass
class AssignmentsAuditRecorderDescriptor:
    """Typed descriptor for Assignments HomeworkTask (ASG)."""
    assignments_uid: str = field(default_factory=lambda: f"ASG-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "HomeworkTask"
    lifecycle_state: str = "DRAFTED"
    late_penalty: float = 0.38
    peer_variance: float = 1.65
    completion_ratio: float = 83.0
    rubric_score: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["assignments", "asg", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_asg(self) -> str:
        """Generate deterministic SHA-256 signature for HomeworkTask."""
        raw_str = f"{self.assignments_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.late_penalty:.4f}|asg_audit_recorder_163"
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

class AssignmentsAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Assignments (ASG)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"asg_audit_recorder_163_genesis").hexdigest()
        self._assignments_blocks: List[Dict[str, Any]] = []

    def append_homework_task_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable HomeworkTask audit block linked to previous SHA-256 digest."""
        prev = self._assignments_blocks[-1]["block_hash"] if self._assignments_blocks else self._genesis
        seq = len(self._assignments_blocks) + 1
        body = {
            "seq": seq,
            "domain": "assignments",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._assignments_blocks.append(body)
        return body

    def verify_rubric_mapping_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full RubricMapping ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._assignments_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class AssignmentsAuditRecorderHomeworkTaskRecord:
    """Cryptographic Audit Recorder record for HomeworkTask in Assignments (ASG)."""
    homework_task_id: str
    assignments_aure_stage: str = "DRAFTED"
    late_penalty_aure: float = 15.9
    asg_aure_homewo_tags: List[str] = field(default_factory=lambda: ["ASG", "aure", "homework_task"])
    asg_aure_homewo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_homework_task_score_aure(self, weight: float = 1.78) -> float:
        """Evaluate aure weighted late_penalty score for HomeworkTask."""
        asg_aure_homewo_raw = (self.late_penalty_aure * weight) + 1.9
        asg_aure_homewo_clamped = max(14.0, min(63.0, asg_aure_homewo_raw))
        return round(asg_aure_homewo_clamped, 4)

    def validate_homework_task_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify HomeworkTask audit_recorder invariants and late_penalty bounds [14.0, 63.0]."""
        asg_aure_homewo_issues: List[str] = []
        if not self.homework_task_id:
            asg_aure_homewo_issues.append("ASG-aure-01: missing homework_task_id")
        if self.late_penalty_aure < 14.0 or self.late_penalty_aure > 63.0:
            asg_aure_homewo_issues.append(f"ASG-aure-01: late_penalty={self.late_penalty_aure} outside [14.0, 63.0]")
        if self.assignments_aure_stage not in ASG_AUDIT_RECORDER_STATES:
            asg_aure_homewo_issues.append(f"ASG-aure-01: invalid stage {self.assignments_aure_stage}")
        return len(asg_aure_homewo_issues) == 0, asg_aure_homewo_issues


class AssignmentsAuditRecorderHomeworkTaskProcessor:
    """Cryptographic Audit Recorder processor for HomeworkTask within Assignments (ASG)."""

    ASG_HOMEWORK_TASK_LIMIT = 63
    ASG_HOMEWORK_TASK_FACTOR = 1.78

    def __init__(self):
        self._asg_aure_homewo_registry: Dict[str, AssignmentsAuditRecorderHomeworkTaskRecord] = {}
        self._asg_aure_homewo_audit: List[str] = []

    def upsert_homework_task_aure(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsAuditRecorderHomeworkTaskRecord:
        """Create or update HomeworkTask record with late_penalty in audit_recorder."""
        asg_aure_homewo_rec = AssignmentsAuditRecorderHomeworkTaskRecord(
            homework_task_id=rec_id,
            assignments_aure_stage=stage,
            late_penalty_aure=float(value),
        )
        self._asg_aure_homewo_registry[rec_id] = asg_aure_homewo_rec
        self._asg_aure_homewo_audit.append(f"ASG:aure:HomeworkTask:{rec_id}={value:.2f}")
        return asg_aure_homewo_rec

    def audit_homework_task_drift(self, asg_aure_homewo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate HomeworkTask threshold drift and integrity digest."""
        asg_aure_homewo_breaches = [x for x in asg_aure_homewo_obs if x < 14.0 or x > 63.0]
        asg_aure_homewo_digest_src = f"ASG:aure:HomeworkTask:{len(asg_aure_homewo_obs)}:{len(asg_aure_homewo_breaches)}"
        asg_aure_homewo_digest = hashlib.sha256(asg_aure_homewo_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_aure_homewo_ratio = round(len(asg_aure_homewo_breaches) / float(len(asg_aure_homewo_obs)), 4) if asg_aure_homewo_obs else 0.0
        return {
            "entity": "HomeworkTask",
            "total": len(asg_aure_homewo_obs),
            "breaches": len(asg_aure_homewo_breaches),
            "breach_ratio": asg_aure_homewo_ratio,
            "digest": asg_aure_homewo_digest,
        }

    def filter_homework_task_above_aure(self, min_late_penalty: float = 14.0) -> List[AssignmentsAuditRecorderHomeworkTaskRecord]:
        """Return HomeworkTask records in audit_recorder where late_penalty_aure >= threshold."""
        return [r for r in self._asg_aure_homewo_registry.values() if r.late_penalty_aure >= min_late_penalty]

    def export_homework_task_snapshot_aure(self) -> str:
        """Serialize HomeworkTask audit_recorder registry state as JSON snapshot."""
        asg_aure_homewo_rows = [
            {
                "id": r.homework_task_id,
                "stage": r.assignments_aure_stage,
                "late_penalty": r.late_penalty_aure,
                "score": r.compute_homework_task_score_aure(),
            }
            for r in self._asg_aure_homewo_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "audit_recorder", "entity": "HomeworkTask", "rows": asg_aure_homewo_rows}, indent=2)

@dataclass
class AssignmentsAuditRecorderRubricMappingRecord:
    """Cryptographic Audit Recorder record for RubricMapping in Assignments (ASG)."""
    rubric_mapping_id: str
    assignments_aure_stage: str = "PUBLISHED"
    peer_variance_aure: float = 29.1
    asg_aure_rubric_tags: List[str] = field(default_factory=lambda: ["ASG", "aure", "rubric_mapping"])
    asg_aure_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_mapping_score_aure(self, weight: float = 1.1) -> float:
        """Evaluate aure weighted peer_variance score for RubricMapping."""
        asg_aure_rubric_raw = (self.peer_variance_aure * weight) + 4.1
        asg_aure_rubric_clamped = max(25.0, min(92.0, asg_aure_rubric_raw))
        return round(asg_aure_rubric_clamped, 4)

    def validate_rubric_mapping_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RubricMapping audit_recorder invariants and peer_variance bounds [25.0, 92.0]."""
        asg_aure_rubric_issues: List[str] = []
        if not self.rubric_mapping_id:
            asg_aure_rubric_issues.append("ASG-aure-02: missing rubric_mapping_id")
        if self.peer_variance_aure < 25.0 or self.peer_variance_aure > 92.0:
            asg_aure_rubric_issues.append(f"ASG-aure-02: peer_variance={self.peer_variance_aure} outside [25.0, 92.0]")
        if self.assignments_aure_stage not in ASG_AUDIT_RECORDER_STATES:
            asg_aure_rubric_issues.append(f"ASG-aure-02: invalid stage {self.assignments_aure_stage}")
        return len(asg_aure_rubric_issues) == 0, asg_aure_rubric_issues


class AssignmentsAuditRecorderRubricMappingProcessor:
    """Cryptographic Audit Recorder processor for RubricMapping within Assignments (ASG)."""

    ASG_RUBRIC_MAPPING_LIMIT = 92
    ASG_RUBRIC_MAPPING_FACTOR = 1.1

    def __init__(self):
        self._asg_aure_rubric_registry: Dict[str, AssignmentsAuditRecorderRubricMappingRecord] = {}
        self._asg_aure_rubric_audit: List[str] = []

    def upsert_rubric_mapping_aure(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsAuditRecorderRubricMappingRecord:
        """Create or update RubricMapping record with peer_variance in audit_recorder."""
        asg_aure_rubric_rec = AssignmentsAuditRecorderRubricMappingRecord(
            rubric_mapping_id=rec_id,
            assignments_aure_stage=stage,
            peer_variance_aure=float(value),
        )
        self._asg_aure_rubric_registry[rec_id] = asg_aure_rubric_rec
        self._asg_aure_rubric_audit.append(f"ASG:aure:RubricMapping:{rec_id}={value:.2f}")
        return asg_aure_rubric_rec

    def entropy_rubric_mapping_buckets(self, asg_aure_rubric_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RubricMapping."""
        if not asg_aure_rubric_points:
            return {"entity": "RubricMapping", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        asg_aure_rubric_lo, asg_aure_rubric_hi = min(asg_aure_rubric_points), max(asg_aure_rubric_points)
        asg_aure_rubric_span = (asg_aure_rubric_hi - asg_aure_rubric_lo) or 1.0
        asg_aure_rubric_hist = [0] * bins
        for asg_aure_rubric_p in asg_aure_rubric_points:
            asg_aure_rubric_bi = min(bins - 1, int(((asg_aure_rubric_p - asg_aure_rubric_lo) / asg_aure_rubric_span) * bins))
            asg_aure_rubric_hist[asg_aure_rubric_bi] += 1
        asg_aure_rubric_tot = float(len(asg_aure_rubric_points))
        asg_aure_rubric_ent = -sum((c / asg_aure_rubric_tot) * math.log2(c / asg_aure_rubric_tot) for c in asg_aure_rubric_hist if c > 0)
        return {
            "entity": "RubricMapping",
            "bins": asg_aure_rubric_hist,
            "entropy": round(asg_aure_rubric_ent, 4),
        }

    def filter_rubric_mapping_above_aure(self, min_peer_variance: float = 28.5) -> List[AssignmentsAuditRecorderRubricMappingRecord]:
        """Return RubricMapping records in audit_recorder where peer_variance_aure >= threshold."""
        return [r for r in self._asg_aure_rubric_registry.values() if r.peer_variance_aure >= min_peer_variance]

    def export_rubric_mapping_snapshot_aure(self) -> str:
        """Serialize RubricMapping audit_recorder registry state as JSON snapshot."""
        asg_aure_rubric_rows = [
            {
                "id": r.rubric_mapping_id,
                "stage": r.assignments_aure_stage,
                "peer_variance": r.peer_variance_aure,
                "score": r.compute_rubric_mapping_score_aure(),
            }
            for r in self._asg_aure_rubric_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "audit_recorder", "entity": "RubricMapping", "rows": asg_aure_rubric_rows}, indent=2)

@dataclass
class AssignmentsAuditRecorderPeerReviewSlotRecord:
    """Cryptographic Audit Recorder record for PeerReviewSlot in Assignments (ASG)."""
    peer_review_slot_id: str
    assignments_aure_stage: str = "REVIEWED"
    completion_ratio_aure: float = 12.6
    asg_aure_peer_r_tags: List[str] = field(default_factory=lambda: ["ASG", "aure", "peer_review_slot"])
    asg_aure_peer_r_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_peer_review_slot_score_aure(self, weight: float = 1.27) -> float:
        """Evaluate aure weighted completion_ratio score for PeerReviewSlot."""
        asg_aure_peer_r_raw = (self.completion_ratio_aure * weight) + 1.6
        asg_aure_peer_r_clamped = max(11.0, min(121.0, asg_aure_peer_r_raw))
        return round(asg_aure_peer_r_clamped, 4)

    def validate_peer_review_slot_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PeerReviewSlot audit_recorder invariants and completion_ratio bounds [11.0, 121.0]."""
        asg_aure_peer_r_issues: List[str] = []
        if not self.peer_review_slot_id:
            asg_aure_peer_r_issues.append("ASG-aure-03: missing peer_review_slot_id")
        if self.completion_ratio_aure < 11.0 or self.completion_ratio_aure > 121.0:
            asg_aure_peer_r_issues.append(f"ASG-aure-03: completion_ratio={self.completion_ratio_aure} outside [11.0, 121.0]")
        if self.assignments_aure_stage not in ASG_AUDIT_RECORDER_STATES:
            asg_aure_peer_r_issues.append(f"ASG-aure-03: invalid stage {self.assignments_aure_stage}")
        return len(asg_aure_peer_r_issues) == 0, asg_aure_peer_r_issues


class AssignmentsAuditRecorderPeerReviewSlotProcessor:
    """Cryptographic Audit Recorder processor for PeerReviewSlot within Assignments (ASG)."""

    ASG_PEER_REVIEW_SLOT_LIMIT = 121
    ASG_PEER_REVIEW_SLOT_FACTOR = 1.27

    def __init__(self):
        self._asg_aure_peer_r_registry: Dict[str, AssignmentsAuditRecorderPeerReviewSlotRecord] = {}
        self._asg_aure_peer_r_audit: List[str] = []

    def upsert_peer_review_slot_aure(self, rec_id: str, value: float, stage: str = "REVIEWED") -> AssignmentsAuditRecorderPeerReviewSlotRecord:
        """Create or update PeerReviewSlot record with completion_ratio in audit_recorder."""
        asg_aure_peer_r_rec = AssignmentsAuditRecorderPeerReviewSlotRecord(
            peer_review_slot_id=rec_id,
            assignments_aure_stage=stage,
            completion_ratio_aure=float(value),
        )
        self._asg_aure_peer_r_registry[rec_id] = asg_aure_peer_r_rec
        self._asg_aure_peer_r_audit.append(f"ASG:aure:PeerReviewSlot:{rec_id}={value:.2f}")
        return asg_aure_peer_r_rec

    def evaluate_peer_review_slot_cohort(self, asg_aure_peer_r_samples: List[float]) -> Dict[str, Any]:
        """Compute PeerReviewSlot cohort dispersion and z-score outlier count."""
        if not asg_aure_peer_r_samples:
            return {"entity": "PeerReviewSlot", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        asg_aure_peer_r_scaled = [round((v * self.ASG_PEER_REVIEW_SLOT_FACTOR) + 1.6, 4) for v in asg_aure_peer_r_samples]
        asg_aure_peer_r_n = len(asg_aure_peer_r_scaled)
        asg_aure_peer_r_mean = sum(asg_aure_peer_r_scaled) / float(asg_aure_peer_r_n)
        asg_aure_peer_r_var = sum((x - asg_aure_peer_r_mean) ** 2 for x in asg_aure_peer_r_scaled) / float(asg_aure_peer_r_n)
        asg_aure_peer_r_std = math.sqrt(asg_aure_peer_r_var) or 1e-6
        asg_aure_peer_r_outliers = sum(1 for x in asg_aure_peer_r_scaled if abs(x - asg_aure_peer_r_mean) > 2.0 * asg_aure_peer_r_std)
        return {
            "entity": "PeerReviewSlot",
            "metric": "completion_ratio",
            "count": asg_aure_peer_r_n,
            "mean": round(asg_aure_peer_r_mean, 4),
            "std_dev": round(asg_aure_peer_r_std, 4),
            "outliers": asg_aure_peer_r_outliers,
        }

    def filter_peer_review_slot_above_aure(self, min_completion_ratio: float = 18.0) -> List[AssignmentsAuditRecorderPeerReviewSlotRecord]:
        """Return PeerReviewSlot records in audit_recorder where completion_ratio_aure >= threshold."""
        return [r for r in self._asg_aure_peer_r_registry.values() if r.completion_ratio_aure >= min_completion_ratio]

    def export_peer_review_slot_snapshot_aure(self) -> str:
        """Serialize PeerReviewSlot audit_recorder registry state as JSON snapshot."""
        asg_aure_peer_r_rows = [
            {
                "id": r.peer_review_slot_id,
                "stage": r.assignments_aure_stage,
                "completion_ratio": r.completion_ratio_aure,
                "score": r.compute_peer_review_slot_score_aure(),
            }
            for r in self._asg_aure_peer_r_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "audit_recorder", "entity": "PeerReviewSlot", "rows": asg_aure_peer_r_rows}, indent=2)

@dataclass
class AssignmentsAuditRecorderPenaltyWindowRecord:
    """Cryptographic Audit Recorder record for PenaltyWindow in Assignments (ASG)."""
    penalty_window_id: str
    assignments_aure_stage: str = "LOCKED"
    rubric_score_aure: float = 25.8
    asg_aure_penalt_tags: List[str] = field(default_factory=lambda: ["ASG", "aure", "penalty_window"])
    asg_aure_penalt_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_penalty_window_score_aure(self, weight: float = 1.44) -> float:
        """Evaluate aure weighted rubric_score score for PenaltyWindow."""
        asg_aure_penalt_raw = (self.rubric_score_aure * weight) + 3.8
        asg_aure_penalt_clamped = max(22.0, min(150.0, asg_aure_penalt_raw))
        return round(asg_aure_penalt_clamped, 4)

    def validate_penalty_window_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PenaltyWindow audit_recorder invariants and rubric_score bounds [22.0, 150.0]."""
        asg_aure_penalt_issues: List[str] = []
        if not self.penalty_window_id:
            asg_aure_penalt_issues.append("ASG-aure-04: missing penalty_window_id")
        if self.rubric_score_aure < 22.0 or self.rubric_score_aure > 150.0:
            asg_aure_penalt_issues.append(f"ASG-aure-04: rubric_score={self.rubric_score_aure} outside [22.0, 150.0]")
        if self.assignments_aure_stage not in ASG_AUDIT_RECORDER_STATES:
            asg_aure_penalt_issues.append(f"ASG-aure-04: invalid stage {self.assignments_aure_stage}")
        return len(asg_aure_penalt_issues) == 0, asg_aure_penalt_issues


class AssignmentsAuditRecorderPenaltyWindowProcessor:
    """Cryptographic Audit Recorder processor for PenaltyWindow within Assignments (ASG)."""

    ASG_PENALTY_WINDOW_LIMIT = 150
    ASG_PENALTY_WINDOW_FACTOR = 1.44

    def __init__(self):
        self._asg_aure_penalt_registry: Dict[str, AssignmentsAuditRecorderPenaltyWindowRecord] = {}
        self._asg_aure_penalt_audit: List[str] = []

    def upsert_penalty_window_aure(self, rec_id: str, value: float, stage: str = "LOCKED") -> AssignmentsAuditRecorderPenaltyWindowRecord:
        """Create or update PenaltyWindow record with rubric_score in audit_recorder."""
        asg_aure_penalt_rec = AssignmentsAuditRecorderPenaltyWindowRecord(
            penalty_window_id=rec_id,
            assignments_aure_stage=stage,
            rubric_score_aure=float(value),
        )
        self._asg_aure_penalt_registry[rec_id] = asg_aure_penalt_rec
        self._asg_aure_penalt_audit.append(f"ASG:aure:PenaltyWindow:{rec_id}={value:.2f}")
        return asg_aure_penalt_rec

    def smooth_penalty_window_series(self, asg_aure_penalt_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over PenaltyWindow rubric_score time series."""
        if not asg_aure_penalt_series:
            return {"entity": "PenaltyWindow", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        asg_aure_penalt_ema = asg_aure_penalt_series[0] * self.ASG_PENALTY_WINDOW_FACTOR
        asg_aure_penalt_prev = asg_aure_penalt_ema
        for asg_aure_penalt_pt in asg_aure_penalt_series[1:]:
            asg_aure_penalt_prev = asg_aure_penalt_ema
            asg_aure_penalt_adj = (asg_aure_penalt_pt * self.ASG_PENALTY_WINDOW_FACTOR) + 3.8
            asg_aure_penalt_ema = (alpha * asg_aure_penalt_adj) + ((1.0 - alpha) * asg_aure_penalt_ema)
        return {
            "entity": "PenaltyWindow",
            "metric": "rubric_score",
            "ema": round(asg_aure_penalt_ema, 4),
            "slope": round(asg_aure_penalt_ema - asg_aure_penalt_prev, 4),
        }

    def filter_penalty_window_above_aure(self, min_rubric_score: float = 32.5) -> List[AssignmentsAuditRecorderPenaltyWindowRecord]:
        """Return PenaltyWindow records in audit_recorder where rubric_score_aure >= threshold."""
        return [r for r in self._asg_aure_penalt_registry.values() if r.rubric_score_aure >= min_rubric_score]

    def export_penalty_window_snapshot_aure(self) -> str:
        """Serialize PenaltyWindow audit_recorder registry state as JSON snapshot."""
        asg_aure_penalt_rows = [
            {
                "id": r.penalty_window_id,
                "stage": r.assignments_aure_stage,
                "rubric_score": r.rubric_score_aure,
                "score": r.compute_penalty_window_score_aure(),
            }
            for r in self._asg_aure_penalt_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "audit_recorder", "entity": "PenaltyWindow", "rows": asg_aure_penalt_rows}, indent=2)

@dataclass
class AssignmentsAuditRecorderSubmissionQuotaRecord:
    """Cryptographic Audit Recorder record for SubmissionQuota in Assignments (ASG)."""
    submission_quota_id: str
    assignments_aure_stage: str = "DRAFTED"
    late_penalty_aure: float = 9.3
    asg_aure_submis_tags: List[str] = field(default_factory=lambda: ["ASG", "aure", "submission_quota"])
    asg_aure_submis_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_submission_quota_score_aure(self, weight: float = 1.61) -> float:
        """Evaluate aure weighted late_penalty score for SubmissionQuota."""
        asg_aure_submis_raw = (self.late_penalty_aure * weight) + 1.3
        asg_aure_submis_clamped = max(8.0, min(179.0, asg_aure_submis_raw))
        return round(asg_aure_submis_clamped, 4)

    def validate_submission_quota_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SubmissionQuota audit_recorder invariants and late_penalty bounds [8.0, 179.0]."""
        asg_aure_submis_issues: List[str] = []
        if not self.submission_quota_id:
            asg_aure_submis_issues.append("ASG-aure-05: missing submission_quota_id")
        if self.late_penalty_aure < 8.0 or self.late_penalty_aure > 179.0:
            asg_aure_submis_issues.append(f"ASG-aure-05: late_penalty={self.late_penalty_aure} outside [8.0, 179.0]")
        if self.assignments_aure_stage not in ASG_AUDIT_RECORDER_STATES:
            asg_aure_submis_issues.append(f"ASG-aure-05: invalid stage {self.assignments_aure_stage}")
        return len(asg_aure_submis_issues) == 0, asg_aure_submis_issues


class AssignmentsAuditRecorderSubmissionQuotaProcessor:
    """Cryptographic Audit Recorder processor for SubmissionQuota within Assignments (ASG)."""

    ASG_SUBMISSION_QUOTA_LIMIT = 179
    ASG_SUBMISSION_QUOTA_FACTOR = 1.61

    def __init__(self):
        self._asg_aure_submis_registry: Dict[str, AssignmentsAuditRecorderSubmissionQuotaRecord] = {}
        self._asg_aure_submis_audit: List[str] = []

    def upsert_submission_quota_aure(self, rec_id: str, value: float, stage: str = "DRAFTED") -> AssignmentsAuditRecorderSubmissionQuotaRecord:
        """Create or update SubmissionQuota record with late_penalty in audit_recorder."""
        asg_aure_submis_rec = AssignmentsAuditRecorderSubmissionQuotaRecord(
            submission_quota_id=rec_id,
            assignments_aure_stage=stage,
            late_penalty_aure=float(value),
        )
        self._asg_aure_submis_registry[rec_id] = asg_aure_submis_rec
        self._asg_aure_submis_audit.append(f"ASG:aure:SubmissionQuota:{rec_id}={value:.2f}")
        return asg_aure_submis_rec

    def quantiles_submission_quota_band(self, asg_aure_submis_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SubmissionQuota late_penalty."""
        if not asg_aure_submis_values:
            return {"entity": "SubmissionQuota", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        asg_aure_submis_sorted = sorted(round(v * self.ASG_SUBMISSION_QUOTA_FACTOR + 1.3, 4) for v in asg_aure_submis_values)
        asg_aure_submis_k = len(asg_aure_submis_sorted) - 1
        asg_aure_submis_p25 = asg_aure_submis_sorted[int(0.25 * asg_aure_submis_k)]
        asg_aure_submis_p50 = asg_aure_submis_sorted[int(0.50 * asg_aure_submis_k)]
        asg_aure_submis_p90 = asg_aure_submis_sorted[int(0.90 * asg_aure_submis_k)]
        return {
            "entity": "SubmissionQuota",
            "metric": "late_penalty",
            "p25": asg_aure_submis_p25,
            "p50": asg_aure_submis_p50,
            "p90": asg_aure_submis_p90,
        }

    def filter_submission_quota_above_aure(self, min_late_penalty: float = 22.0) -> List[AssignmentsAuditRecorderSubmissionQuotaRecord]:
        """Return SubmissionQuota records in audit_recorder where late_penalty_aure >= threshold."""
        return [r for r in self._asg_aure_submis_registry.values() if r.late_penalty_aure >= min_late_penalty]

    def export_submission_quota_snapshot_aure(self) -> str:
        """Serialize SubmissionQuota audit_recorder registry state as JSON snapshot."""
        asg_aure_submis_rows = [
            {
                "id": r.submission_quota_id,
                "stage": r.assignments_aure_stage,
                "late_penalty": r.late_penalty_aure,
                "score": r.compute_submission_quota_score_aure(),
            }
            for r in self._asg_aure_submis_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "audit_recorder", "entity": "SubmissionQuota", "rows": asg_aure_submis_rows}, indent=2)

@dataclass
class AssignmentsAuditRecorderFeedbackNoteRecord:
    """Cryptographic Audit Recorder record for FeedbackNote in Assignments (ASG)."""
    feedback_note_id: str
    assignments_aure_stage: str = "PUBLISHED"
    peer_variance_aure: float = 22.5
    asg_aure_feedba_tags: List[str] = field(default_factory=lambda: ["ASG", "aure", "feedback_note"])
    asg_aure_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_note_score_aure(self, weight: float = 1.78) -> float:
        """Evaluate aure weighted peer_variance score for FeedbackNote."""
        asg_aure_feedba_raw = (self.peer_variance_aure * weight) + 3.5
        asg_aure_feedba_clamped = max(19.0, min(58.0, asg_aure_feedba_raw))
        return round(asg_aure_feedba_clamped, 4)

    def validate_feedback_note_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackNote audit_recorder invariants and peer_variance bounds [19.0, 58.0]."""
        asg_aure_feedba_issues: List[str] = []
        if not self.feedback_note_id:
            asg_aure_feedba_issues.append("ASG-aure-06: missing feedback_note_id")
        if self.peer_variance_aure < 19.0 or self.peer_variance_aure > 58.0:
            asg_aure_feedba_issues.append(f"ASG-aure-06: peer_variance={self.peer_variance_aure} outside [19.0, 58.0]")
        if self.assignments_aure_stage not in ASG_AUDIT_RECORDER_STATES:
            asg_aure_feedba_issues.append(f"ASG-aure-06: invalid stage {self.assignments_aure_stage}")
        return len(asg_aure_feedba_issues) == 0, asg_aure_feedba_issues


class AssignmentsAuditRecorderFeedbackNoteProcessor:
    """Cryptographic Audit Recorder processor for FeedbackNote within Assignments (ASG)."""

    ASG_FEEDBACK_NOTE_LIMIT = 58
    ASG_FEEDBACK_NOTE_FACTOR = 1.78

    def __init__(self):
        self._asg_aure_feedba_registry: Dict[str, AssignmentsAuditRecorderFeedbackNoteRecord] = {}
        self._asg_aure_feedba_audit: List[str] = []

    def upsert_feedback_note_aure(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> AssignmentsAuditRecorderFeedbackNoteRecord:
        """Create or update FeedbackNote record with peer_variance in audit_recorder."""
        asg_aure_feedba_rec = AssignmentsAuditRecorderFeedbackNoteRecord(
            feedback_note_id=rec_id,
            assignments_aure_stage=stage,
            peer_variance_aure=float(value),
        )
        self._asg_aure_feedba_registry[rec_id] = asg_aure_feedba_rec
        self._asg_aure_feedba_audit.append(f"ASG:aure:FeedbackNote:{rec_id}={value:.2f}")
        return asg_aure_feedba_rec

    def audit_feedback_note_drift(self, asg_aure_feedba_obs: List[float]) -> Dict[str, Any]:
        """Evaluate FeedbackNote threshold drift and integrity digest."""
        asg_aure_feedba_breaches = [x for x in asg_aure_feedba_obs if x < 19.0 or x > 58.0]
        asg_aure_feedba_digest_src = f"ASG:aure:FeedbackNote:{len(asg_aure_feedba_obs)}:{len(asg_aure_feedba_breaches)}"
        asg_aure_feedba_digest = hashlib.sha256(asg_aure_feedba_digest_src.encode("utf-8")).hexdigest()[:16]
        asg_aure_feedba_ratio = round(len(asg_aure_feedba_breaches) / float(len(asg_aure_feedba_obs)), 4) if asg_aure_feedba_obs else 0.0
        return {
            "entity": "FeedbackNote",
            "total": len(asg_aure_feedba_obs),
            "breaches": len(asg_aure_feedba_breaches),
            "breach_ratio": asg_aure_feedba_ratio,
            "digest": asg_aure_feedba_digest,
        }

    def filter_feedback_note_above_aure(self, min_peer_variance: float = 36.5) -> List[AssignmentsAuditRecorderFeedbackNoteRecord]:
        """Return FeedbackNote records in audit_recorder where peer_variance_aure >= threshold."""
        return [r for r in self._asg_aure_feedba_registry.values() if r.peer_variance_aure >= min_peer_variance]

    def export_feedback_note_snapshot_aure(self) -> str:
        """Serialize FeedbackNote audit_recorder registry state as JSON snapshot."""
        asg_aure_feedba_rows = [
            {
                "id": r.feedback_note_id,
                "stage": r.assignments_aure_stage,
                "peer_variance": r.peer_variance_aure,
                "score": r.compute_feedback_note_score_aure(),
            }
            for r in self._asg_aure_feedba_registry.values()
        ]
        return json.dumps({"domain": "assignments", "module": "audit_recorder", "entity": "FeedbackNote", "rows": asg_aure_feedba_rows}, indent=2)
