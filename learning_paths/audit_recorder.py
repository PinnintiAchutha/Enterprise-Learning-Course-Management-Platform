"""Enterprise LMS Learning Paths: Cryptographic Audit Recorder.

Domain Code: LRP | Module: learning_paths.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_AUDIT_RECORDER_VERSION = "2.6.9"
LRP_AUDIT_RECORDER_SEED = 279
LRP_AUDIT_RECORDER_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_AUDIT_RECORDER_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsAuditRecorderDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.54
    branch_cost: float = 1.45
    completion_eta: float = 19.0
    skill_gain: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_audit_recorder_279"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_lrp_map(self) -> Dict[str, Any]:
        """Convert AdaptiveNode descriptor to canonical dictionary."""
        return {
            "learning_paths_uid": self.learning_paths_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "path_progress": self.path_progress,
            "branch_cost": self.branch_cost,
            "completion_eta": self.completion_eta,
            "skill_gain": self.skill_gain,
            "signature": self.signature_lrp(),
        }

class LearningPathsAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Learning Paths (LRP)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"lrp_audit_recorder_279_genesis").hexdigest()
        self._learning_paths_blocks: List[Dict[str, Any]] = []

    def append_adaptive_node_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable AdaptiveNode audit block linked to previous SHA-256 digest."""
        prev = self._learning_paths_blocks[-1]["block_hash"] if self._learning_paths_blocks else self._genesis
        seq = len(self._learning_paths_blocks) + 1
        body = {
            "seq": seq,
            "domain": "learning_paths",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._learning_paths_blocks.append(body)
        return body

    def verify_milestone_gate_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full MilestoneGate ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._learning_paths_blocks):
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
class LearningPathsAuditRecorderAdaptiveNodeRecord:
    """Cryptographic Audit Recorder record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_aure_stage: str = "RECOMMENDED"
    path_progress_aure: float = 8.8
    lrp_aure_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "aure", "adaptive_node"])
    lrp_aure_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_aure(self, weight: float = 1.24) -> float:
        """Evaluate aure weighted path_progress score for AdaptiveNode."""
        lrp_aure_adapti_raw = (self.path_progress_aure * weight) + 3.8
        lrp_aure_adapti_clamped = max(5.0, min(179.0, lrp_aure_adapti_raw))
        return round(lrp_aure_adapti_clamped, 4)

    def validate_adaptive_node_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode audit_recorder invariants and path_progress bounds [5.0, 179.0]."""
        lrp_aure_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_aure_adapti_issues.append("LRP-aure-01: missing adaptive_node_id")
        if self.path_progress_aure < 5.0 or self.path_progress_aure > 179.0:
            lrp_aure_adapti_issues.append(f"LRP-aure-01: path_progress={self.path_progress_aure} outside [5.0, 179.0]")
        if self.learning_paths_aure_stage not in LRP_AUDIT_RECORDER_STATES:
            lrp_aure_adapti_issues.append(f"LRP-aure-01: invalid stage {self.learning_paths_aure_stage}")
        return len(lrp_aure_adapti_issues) == 0, lrp_aure_adapti_issues


class LearningPathsAuditRecorderAdaptiveNodeProcessor:
    """Cryptographic Audit Recorder processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 179
    LRP_ADAPTIVE_NODE_FACTOR = 1.24

    def __init__(self):
        self._lrp_aure_adapti_registry: Dict[str, LearningPathsAuditRecorderAdaptiveNodeRecord] = {}
        self._lrp_aure_adapti_audit: List[str] = []

    def upsert_adaptive_node_aure(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsAuditRecorderAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in audit_recorder."""
        lrp_aure_adapti_rec = LearningPathsAuditRecorderAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_aure_stage=stage,
            path_progress_aure=float(value),
        )
        self._lrp_aure_adapti_registry[rec_id] = lrp_aure_adapti_rec
        self._lrp_aure_adapti_audit.append(f"LRP:aure:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_aure_adapti_rec

    def audit_adaptive_node_drift(self, lrp_aure_adapti_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AdaptiveNode threshold drift and integrity digest."""
        lrp_aure_adapti_breaches = [x for x in lrp_aure_adapti_obs if x < 5.0 or x > 179.0]
        lrp_aure_adapti_digest_src = f"LRP:aure:AdaptiveNode:{len(lrp_aure_adapti_obs)}:{len(lrp_aure_adapti_breaches)}"
        lrp_aure_adapti_digest = hashlib.sha256(lrp_aure_adapti_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_aure_adapti_ratio = round(len(lrp_aure_adapti_breaches) / float(len(lrp_aure_adapti_obs)), 4) if lrp_aure_adapti_obs else 0.0
        return {
            "entity": "AdaptiveNode",
            "total": len(lrp_aure_adapti_obs),
            "breaches": len(lrp_aure_adapti_breaches),
            "breach_ratio": lrp_aure_adapti_ratio,
            "digest": lrp_aure_adapti_digest,
        }

    def filter_adaptive_node_above_aure(self, min_path_progress: float = 5.0) -> List[LearningPathsAuditRecorderAdaptiveNodeRecord]:
        """Return AdaptiveNode records in audit_recorder where path_progress_aure >= threshold."""
        return [r for r in self._lrp_aure_adapti_registry.values() if r.path_progress_aure >= min_path_progress]

    def export_adaptive_node_snapshot_aure(self) -> str:
        """Serialize AdaptiveNode audit_recorder registry state as JSON snapshot."""
        lrp_aure_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_aure_stage,
                "path_progress": r.path_progress_aure,
                "score": r.compute_adaptive_node_score_aure(),
            }
            for r in self._lrp_aure_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "audit_recorder", "entity": "AdaptiveNode", "rows": lrp_aure_adapti_rows}, indent=2)

@dataclass
class LearningPathsAuditRecorderMilestoneGateRecord:
    """Cryptographic Audit Recorder record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_aure_stage: str = "STARTED"
    branch_cost_aure: float = 19.5
    lrp_aure_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "aure", "milestone_gate"])
    lrp_aure_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_aure(self, weight: float = 1.41) -> float:
        """Evaluate aure weighted branch_cost score for MilestoneGate."""
        lrp_aure_milest_raw = (self.branch_cost_aure * weight) + 3.5
        lrp_aure_milest_clamped = max(16.0, min(58.0, lrp_aure_milest_raw))
        return round(lrp_aure_milest_clamped, 4)

    def validate_milestone_gate_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate audit_recorder invariants and branch_cost bounds [16.0, 58.0]."""
        lrp_aure_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_aure_milest_issues.append("LRP-aure-02: missing milestone_gate_id")
        if self.branch_cost_aure < 16.0 or self.branch_cost_aure > 58.0:
            lrp_aure_milest_issues.append(f"LRP-aure-02: branch_cost={self.branch_cost_aure} outside [16.0, 58.0]")
        if self.learning_paths_aure_stage not in LRP_AUDIT_RECORDER_STATES:
            lrp_aure_milest_issues.append(f"LRP-aure-02: invalid stage {self.learning_paths_aure_stage}")
        return len(lrp_aure_milest_issues) == 0, lrp_aure_milest_issues


class LearningPathsAuditRecorderMilestoneGateProcessor:
    """Cryptographic Audit Recorder processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 58
    LRP_MILESTONE_GATE_FACTOR = 1.41

    def __init__(self):
        self._lrp_aure_milest_registry: Dict[str, LearningPathsAuditRecorderMilestoneGateRecord] = {}
        self._lrp_aure_milest_audit: List[str] = []

    def upsert_milestone_gate_aure(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsAuditRecorderMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in audit_recorder."""
        lrp_aure_milest_rec = LearningPathsAuditRecorderMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_aure_stage=stage,
            branch_cost_aure=float(value),
        )
        self._lrp_aure_milest_registry[rec_id] = lrp_aure_milest_rec
        self._lrp_aure_milest_audit.append(f"LRP:aure:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_aure_milest_rec

    def entropy_milestone_gate_buckets(self, lrp_aure_milest_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MilestoneGate."""
        if not lrp_aure_milest_points:
            return {"entity": "MilestoneGate", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        lrp_aure_milest_lo, lrp_aure_milest_hi = min(lrp_aure_milest_points), max(lrp_aure_milest_points)
        lrp_aure_milest_span = (lrp_aure_milest_hi - lrp_aure_milest_lo) or 1.0
        lrp_aure_milest_hist = [0] * bins
        for lrp_aure_milest_p in lrp_aure_milest_points:
            lrp_aure_milest_bi = min(bins - 1, int(((lrp_aure_milest_p - lrp_aure_milest_lo) / lrp_aure_milest_span) * bins))
            lrp_aure_milest_hist[lrp_aure_milest_bi] += 1
        lrp_aure_milest_tot = float(len(lrp_aure_milest_points))
        lrp_aure_milest_ent = -sum((c / lrp_aure_milest_tot) * math.log2(c / lrp_aure_milest_tot) for c in lrp_aure_milest_hist if c > 0)
        return {
            "entity": "MilestoneGate",
            "bins": lrp_aure_milest_hist,
            "entropy": round(lrp_aure_milest_ent, 4),
        }

    def filter_milestone_gate_above_aure(self, min_branch_cost: float = 19.5) -> List[LearningPathsAuditRecorderMilestoneGateRecord]:
        """Return MilestoneGate records in audit_recorder where branch_cost_aure >= threshold."""
        return [r for r in self._lrp_aure_milest_registry.values() if r.branch_cost_aure >= min_branch_cost]

    def export_milestone_gate_snapshot_aure(self) -> str:
        """Serialize MilestoneGate audit_recorder registry state as JSON snapshot."""
        lrp_aure_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_aure_stage,
                "branch_cost": r.branch_cost_aure,
                "score": r.compute_milestone_gate_score_aure(),
            }
            for r in self._lrp_aure_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "audit_recorder", "entity": "MilestoneGate", "rows": lrp_aure_milest_rows}, indent=2)

@dataclass
class LearningPathsAuditRecorderStackableBadgeRecord:
    """Cryptographic Audit Recorder record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_aure_stage: str = "ADAPTED"
    completion_eta_aure: float = 5.2
    lrp_aure_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "aure", "stackable_badge"])
    lrp_aure_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_aure(self, weight: float = 1.58) -> float:
        """Evaluate aure weighted completion_eta score for StackableBadge."""
        lrp_aure_stacka_raw = (self.completion_eta_aure * weight) + 3.2
        lrp_aure_stacka_clamped = max(2.0, min(87.0, lrp_aure_stacka_raw))
        return round(lrp_aure_stacka_clamped, 4)

    def validate_stackable_badge_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge audit_recorder invariants and completion_eta bounds [2.0, 87.0]."""
        lrp_aure_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_aure_stacka_issues.append("LRP-aure-03: missing stackable_badge_id")
        if self.completion_eta_aure < 2.0 or self.completion_eta_aure > 87.0:
            lrp_aure_stacka_issues.append(f"LRP-aure-03: completion_eta={self.completion_eta_aure} outside [2.0, 87.0]")
        if self.learning_paths_aure_stage not in LRP_AUDIT_RECORDER_STATES:
            lrp_aure_stacka_issues.append(f"LRP-aure-03: invalid stage {self.learning_paths_aure_stage}")
        return len(lrp_aure_stacka_issues) == 0, lrp_aure_stacka_issues


class LearningPathsAuditRecorderStackableBadgeProcessor:
    """Cryptographic Audit Recorder processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 87
    LRP_STACKABLE_BADGE_FACTOR = 1.58

    def __init__(self):
        self._lrp_aure_stacka_registry: Dict[str, LearningPathsAuditRecorderStackableBadgeRecord] = {}
        self._lrp_aure_stacka_audit: List[str] = []

    def upsert_stackable_badge_aure(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsAuditRecorderStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in audit_recorder."""
        lrp_aure_stacka_rec = LearningPathsAuditRecorderStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_aure_stage=stage,
            completion_eta_aure=float(value),
        )
        self._lrp_aure_stacka_registry[rec_id] = lrp_aure_stacka_rec
        self._lrp_aure_stacka_audit.append(f"LRP:aure:StackableBadge:{rec_id}={value:.2f}")
        return lrp_aure_stacka_rec

    def evaluate_stackable_badge_cohort(self, lrp_aure_stacka_samples: List[float]) -> Dict[str, Any]:
        """Compute StackableBadge cohort dispersion and z-score outlier count."""
        if not lrp_aure_stacka_samples:
            return {"entity": "StackableBadge", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_aure_stacka_scaled = [round((v * self.LRP_STACKABLE_BADGE_FACTOR) + 3.2, 4) for v in lrp_aure_stacka_samples]
        lrp_aure_stacka_n = len(lrp_aure_stacka_scaled)
        lrp_aure_stacka_mean = sum(lrp_aure_stacka_scaled) / float(lrp_aure_stacka_n)
        lrp_aure_stacka_var = sum((x - lrp_aure_stacka_mean) ** 2 for x in lrp_aure_stacka_scaled) / float(lrp_aure_stacka_n)
        lrp_aure_stacka_std = math.sqrt(lrp_aure_stacka_var) or 1e-6
        lrp_aure_stacka_outliers = sum(1 for x in lrp_aure_stacka_scaled if abs(x - lrp_aure_stacka_mean) > 2.0 * lrp_aure_stacka_std)
        return {
            "entity": "StackableBadge",
            "metric": "completion_eta",
            "count": lrp_aure_stacka_n,
            "mean": round(lrp_aure_stacka_mean, 4),
            "std_dev": round(lrp_aure_stacka_std, 4),
            "outliers": lrp_aure_stacka_outliers,
        }

    def filter_stackable_badge_above_aure(self, min_completion_eta: float = 9.0) -> List[LearningPathsAuditRecorderStackableBadgeRecord]:
        """Return StackableBadge records in audit_recorder where completion_eta_aure >= threshold."""
        return [r for r in self._lrp_aure_stacka_registry.values() if r.completion_eta_aure >= min_completion_eta]

    def export_stackable_badge_snapshot_aure(self) -> str:
        """Serialize StackableBadge audit_recorder registry state as JSON snapshot."""
        lrp_aure_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_aure_stage,
                "completion_eta": r.completion_eta_aure,
                "score": r.compute_stackable_badge_score_aure(),
            }
            for r in self._lrp_aure_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "audit_recorder", "entity": "StackableBadge", "rows": lrp_aure_stacka_rows}, indent=2)

@dataclass
class LearningPathsAuditRecorderBranchRuleRecord:
    """Cryptographic Audit Recorder record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_aure_stage: str = "COMPLETED"
    skill_gain_aure: float = 15.9
    lrp_aure_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "aure", "branch_rule"])
    lrp_aure_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_aure(self, weight: float = 1.75) -> float:
        """Evaluate aure weighted skill_gain score for BranchRule."""
        lrp_aure_branch_raw = (self.skill_gain_aure * weight) + 2.9
        lrp_aure_branch_clamped = max(13.0, min(116.0, lrp_aure_branch_raw))
        return round(lrp_aure_branch_clamped, 4)

    def validate_branch_rule_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule audit_recorder invariants and skill_gain bounds [13.0, 116.0]."""
        lrp_aure_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_aure_branch_issues.append("LRP-aure-04: missing branch_rule_id")
        if self.skill_gain_aure < 13.0 or self.skill_gain_aure > 116.0:
            lrp_aure_branch_issues.append(f"LRP-aure-04: skill_gain={self.skill_gain_aure} outside [13.0, 116.0]")
        if self.learning_paths_aure_stage not in LRP_AUDIT_RECORDER_STATES:
            lrp_aure_branch_issues.append(f"LRP-aure-04: invalid stage {self.learning_paths_aure_stage}")
        return len(lrp_aure_branch_issues) == 0, lrp_aure_branch_issues


class LearningPathsAuditRecorderBranchRuleProcessor:
    """Cryptographic Audit Recorder processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 116
    LRP_BRANCH_RULE_FACTOR = 1.75

    def __init__(self):
        self._lrp_aure_branch_registry: Dict[str, LearningPathsAuditRecorderBranchRuleRecord] = {}
        self._lrp_aure_branch_audit: List[str] = []

    def upsert_branch_rule_aure(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsAuditRecorderBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in audit_recorder."""
        lrp_aure_branch_rec = LearningPathsAuditRecorderBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_aure_stage=stage,
            skill_gain_aure=float(value),
        )
        self._lrp_aure_branch_registry[rec_id] = lrp_aure_branch_rec
        self._lrp_aure_branch_audit.append(f"LRP:aure:BranchRule:{rec_id}={value:.2f}")
        return lrp_aure_branch_rec

    def smooth_branch_rule_series(self, lrp_aure_branch_series: List[float], alpha: float = 0.57) -> Dict[str, Any]:
        """Apply exponential smoothing over BranchRule skill_gain time series."""
        if not lrp_aure_branch_series:
            return {"entity": "BranchRule", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        lrp_aure_branch_ema = lrp_aure_branch_series[0] * self.LRP_BRANCH_RULE_FACTOR
        lrp_aure_branch_prev = lrp_aure_branch_ema
        for lrp_aure_branch_pt in lrp_aure_branch_series[1:]:
            lrp_aure_branch_prev = lrp_aure_branch_ema
            lrp_aure_branch_adj = (lrp_aure_branch_pt * self.LRP_BRANCH_RULE_FACTOR) + 2.9
            lrp_aure_branch_ema = (alpha * lrp_aure_branch_adj) + ((1.0 - alpha) * lrp_aure_branch_ema)
        return {
            "entity": "BranchRule",
            "metric": "skill_gain",
            "ema": round(lrp_aure_branch_ema, 4),
            "slope": round(lrp_aure_branch_ema - lrp_aure_branch_prev, 4),
        }

    def filter_branch_rule_above_aure(self, min_skill_gain: float = 23.5) -> List[LearningPathsAuditRecorderBranchRuleRecord]:
        """Return BranchRule records in audit_recorder where skill_gain_aure >= threshold."""
        return [r for r in self._lrp_aure_branch_registry.values() if r.skill_gain_aure >= min_skill_gain]

    def export_branch_rule_snapshot_aure(self) -> str:
        """Serialize BranchRule audit_recorder registry state as JSON snapshot."""
        lrp_aure_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_aure_stage,
                "skill_gain": r.skill_gain_aure,
                "score": r.compute_branch_rule_score_aure(),
            }
            for r in self._lrp_aure_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "audit_recorder", "entity": "BranchRule", "rows": lrp_aure_branch_rows}, indent=2)

@dataclass
class LearningPathsAuditRecorderPacingPlanRecord:
    """Cryptographic Audit Recorder record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_aure_stage: str = "RECOMMENDED"
    path_progress_aure: float = 26.6
    lrp_aure_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "aure", "pacing_plan"])
    lrp_aure_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_aure(self, weight: float = 1.07) -> float:
        """Evaluate aure weighted path_progress score for PacingPlan."""
        lrp_aure_pacing_raw = (self.path_progress_aure * weight) + 2.6
        lrp_aure_pacing_clamped = max(24.0, min(145.0, lrp_aure_pacing_raw))
        return round(lrp_aure_pacing_clamped, 4)

    def validate_pacing_plan_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan audit_recorder invariants and path_progress bounds [24.0, 145.0]."""
        lrp_aure_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_aure_pacing_issues.append("LRP-aure-05: missing pacing_plan_id")
        if self.path_progress_aure < 24.0 or self.path_progress_aure > 145.0:
            lrp_aure_pacing_issues.append(f"LRP-aure-05: path_progress={self.path_progress_aure} outside [24.0, 145.0]")
        if self.learning_paths_aure_stage not in LRP_AUDIT_RECORDER_STATES:
            lrp_aure_pacing_issues.append(f"LRP-aure-05: invalid stage {self.learning_paths_aure_stage}")
        return len(lrp_aure_pacing_issues) == 0, lrp_aure_pacing_issues


class LearningPathsAuditRecorderPacingPlanProcessor:
    """Cryptographic Audit Recorder processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 145
    LRP_PACING_PLAN_FACTOR = 1.07

    def __init__(self):
        self._lrp_aure_pacing_registry: Dict[str, LearningPathsAuditRecorderPacingPlanRecord] = {}
        self._lrp_aure_pacing_audit: List[str] = []

    def upsert_pacing_plan_aure(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsAuditRecorderPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in audit_recorder."""
        lrp_aure_pacing_rec = LearningPathsAuditRecorderPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_aure_stage=stage,
            path_progress_aure=float(value),
        )
        self._lrp_aure_pacing_registry[rec_id] = lrp_aure_pacing_rec
        self._lrp_aure_pacing_audit.append(f"LRP:aure:PacingPlan:{rec_id}={value:.2f}")
        return lrp_aure_pacing_rec

    def quantiles_pacing_plan_band(self, lrp_aure_pacing_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PacingPlan path_progress."""
        if not lrp_aure_pacing_values:
            return {"entity": "PacingPlan", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_aure_pacing_sorted = sorted(round(v * self.LRP_PACING_PLAN_FACTOR + 2.6, 4) for v in lrp_aure_pacing_values)
        lrp_aure_pacing_k = len(lrp_aure_pacing_sorted) - 1
        lrp_aure_pacing_p25 = lrp_aure_pacing_sorted[int(0.25 * lrp_aure_pacing_k)]
        lrp_aure_pacing_p50 = lrp_aure_pacing_sorted[int(0.50 * lrp_aure_pacing_k)]
        lrp_aure_pacing_p90 = lrp_aure_pacing_sorted[int(0.90 * lrp_aure_pacing_k)]
        return {
            "entity": "PacingPlan",
            "metric": "path_progress",
            "p25": lrp_aure_pacing_p25,
            "p50": lrp_aure_pacing_p50,
            "p90": lrp_aure_pacing_p90,
        }

    def filter_pacing_plan_above_aure(self, min_path_progress: float = 38.0) -> List[LearningPathsAuditRecorderPacingPlanRecord]:
        """Return PacingPlan records in audit_recorder where path_progress_aure >= threshold."""
        return [r for r in self._lrp_aure_pacing_registry.values() if r.path_progress_aure >= min_path_progress]

    def export_pacing_plan_snapshot_aure(self) -> str:
        """Serialize PacingPlan audit_recorder registry state as JSON snapshot."""
        lrp_aure_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_aure_stage,
                "path_progress": r.path_progress_aure,
                "score": r.compute_pacing_plan_score_aure(),
            }
            for r in self._lrp_aure_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "audit_recorder", "entity": "PacingPlan", "rows": lrp_aure_pacing_rows}, indent=2)

@dataclass
class LearningPathsAuditRecorderExitCredentialRecord:
    """Cryptographic Audit Recorder record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_aure_stage: str = "STARTED"
    branch_cost_aure: float = 12.3
    lrp_aure_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "aure", "exit_credential"])
    lrp_aure_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_aure(self, weight: float = 1.24) -> float:
        """Evaluate aure weighted branch_cost score for ExitCredential."""
        lrp_aure_exit_c_raw = (self.branch_cost_aure * weight) + 2.3
        lrp_aure_exit_c_clamped = max(10.0, min(174.0, lrp_aure_exit_c_raw))
        return round(lrp_aure_exit_c_clamped, 4)

    def validate_exit_credential_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential audit_recorder invariants and branch_cost bounds [10.0, 174.0]."""
        lrp_aure_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_aure_exit_c_issues.append("LRP-aure-06: missing exit_credential_id")
        if self.branch_cost_aure < 10.0 or self.branch_cost_aure > 174.0:
            lrp_aure_exit_c_issues.append(f"LRP-aure-06: branch_cost={self.branch_cost_aure} outside [10.0, 174.0]")
        if self.learning_paths_aure_stage not in LRP_AUDIT_RECORDER_STATES:
            lrp_aure_exit_c_issues.append(f"LRP-aure-06: invalid stage {self.learning_paths_aure_stage}")
        return len(lrp_aure_exit_c_issues) == 0, lrp_aure_exit_c_issues


class LearningPathsAuditRecorderExitCredentialProcessor:
    """Cryptographic Audit Recorder processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 174
    LRP_EXIT_CREDENTIAL_FACTOR = 1.24

    def __init__(self):
        self._lrp_aure_exit_c_registry: Dict[str, LearningPathsAuditRecorderExitCredentialRecord] = {}
        self._lrp_aure_exit_c_audit: List[str] = []

    def upsert_exit_credential_aure(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsAuditRecorderExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in audit_recorder."""
        lrp_aure_exit_c_rec = LearningPathsAuditRecorderExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_aure_stage=stage,
            branch_cost_aure=float(value),
        )
        self._lrp_aure_exit_c_registry[rec_id] = lrp_aure_exit_c_rec
        self._lrp_aure_exit_c_audit.append(f"LRP:aure:ExitCredential:{rec_id}={value:.2f}")
        return lrp_aure_exit_c_rec

    def audit_exit_credential_drift(self, lrp_aure_exit_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExitCredential threshold drift and integrity digest."""
        lrp_aure_exit_c_breaches = [x for x in lrp_aure_exit_c_obs if x < 10.0 or x > 174.0]
        lrp_aure_exit_c_digest_src = f"LRP:aure:ExitCredential:{len(lrp_aure_exit_c_obs)}:{len(lrp_aure_exit_c_breaches)}"
        lrp_aure_exit_c_digest = hashlib.sha256(lrp_aure_exit_c_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_aure_exit_c_ratio = round(len(lrp_aure_exit_c_breaches) / float(len(lrp_aure_exit_c_obs)), 4) if lrp_aure_exit_c_obs else 0.0
        return {
            "entity": "ExitCredential",
            "total": len(lrp_aure_exit_c_obs),
            "breaches": len(lrp_aure_exit_c_breaches),
            "breach_ratio": lrp_aure_exit_c_ratio,
            "digest": lrp_aure_exit_c_digest,
        }

    def filter_exit_credential_above_aure(self, min_branch_cost: float = 27.5) -> List[LearningPathsAuditRecorderExitCredentialRecord]:
        """Return ExitCredential records in audit_recorder where branch_cost_aure >= threshold."""
        return [r for r in self._lrp_aure_exit_c_registry.values() if r.branch_cost_aure >= min_branch_cost]

    def export_exit_credential_snapshot_aure(self) -> str:
        """Serialize ExitCredential audit_recorder registry state as JSON snapshot."""
        lrp_aure_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_aure_stage,
                "branch_cost": r.branch_cost_aure,
                "score": r.compute_exit_credential_score_aure(),
            }
            for r in self._lrp_aure_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "audit_recorder", "entity": "ExitCredential", "rows": lrp_aure_exit_c_rows}, indent=2)
