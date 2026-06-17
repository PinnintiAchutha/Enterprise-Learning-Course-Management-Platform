"""Enterprise LMS Learning Paths: Institutional Policy Evaluator.

Domain Code: LRP | Module: learning_paths.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_POLICY_EVALUATOR_VERSION = "2.6.0"
LRP_POLICY_EVALUATOR_SEED = 300
LRP_POLICY_EVALUATOR_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_POLICY_EVALUATOR_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsPolicyEvaluatorDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.25
    branch_cost: float = 1.0
    completion_eta: float = 40.0
    skill_gain: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_policy_evaluator_300"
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

class LearningPathsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Learning Paths (LRP)."""

    def __init__(self, capacity: int = 400):
        self.capacity = capacity
        self._learning_paths_policy_evaluator_items: Dict[str, LearningPathsPolicyEvaluatorDescriptor] = {}
        self._learning_paths_policy_evaluator_events: List[str] = []

    def register_adaptive_node_lrp(self, item: LearningPathsPolicyEvaluatorDescriptor) -> LearningPathsPolicyEvaluatorDescriptor:
        """Register AdaptiveNode descriptor inside Learning Paths policy_evaluator."""
        uid = item.learning_paths_uid
        self._learning_paths_policy_evaluator_items[uid] = item
        self._learning_paths_policy_evaluator_events.append(f"LRP:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_milestone_gate_lrp(self) -> Dict[str, Any]:
        """Summarize path_progress and branch_cost across registered MilestoneGate records."""
        items = list(self._learning_paths_policy_evaluator_items.values())
        if not items:
            return {"domain": "learning_paths", "archetype": "policy_evaluator", "count": 0, "path_progress_avg": 0.0}
        avg_m0 = sum(getattr(it, "path_progress", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "branch_cost", 0.0) for it in items) / len(items)
        return {
            "domain": "learning_paths",
            "archetype": "policy_evaluator",
            "count": len(items),
            "path_progress_avg": round(avg_m0, 4),
            "branch_cost_avg": round(avg_m1, 4),
        }

@dataclass
class LearningPathsPolicyEvaluatorAdaptiveNodeRecord:
    """Institutional Policy Evaluator record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_poev_stage: str = "RECOMMENDED"
    path_progress_poev: float = 1.7
    lrp_poev_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "poev", "adaptive_node"])
    lrp_poev_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_poev(self, weight: float = 1.45) -> float:
        """Evaluate poev weighted path_progress score for AdaptiveNode."""
        lrp_poev_adapti_raw = (self.path_progress_poev * weight) + 0.7
        lrp_poev_adapti_clamped = max(1.0, min(50.0, lrp_poev_adapti_raw))
        return round(lrp_poev_adapti_clamped, 4)

    def validate_adaptive_node_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode policy_evaluator invariants and path_progress bounds [1.0, 50.0]."""
        lrp_poev_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_poev_adapti_issues.append("LRP-poev-01: missing adaptive_node_id")
        if self.path_progress_poev < 1.0 or self.path_progress_poev > 50.0:
            lrp_poev_adapti_issues.append(f"LRP-poev-01: path_progress={self.path_progress_poev} outside [1.0, 50.0]")
        if self.learning_paths_poev_stage not in LRP_POLICY_EVALUATOR_STATES:
            lrp_poev_adapti_issues.append(f"LRP-poev-01: invalid stage {self.learning_paths_poev_stage}")
        return len(lrp_poev_adapti_issues) == 0, lrp_poev_adapti_issues


class LearningPathsPolicyEvaluatorAdaptiveNodeProcessor:
    """Institutional Policy Evaluator processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 50
    LRP_ADAPTIVE_NODE_FACTOR = 1.45

    def __init__(self):
        self._lrp_poev_adapti_registry: Dict[str, LearningPathsPolicyEvaluatorAdaptiveNodeRecord] = {}
        self._lrp_poev_adapti_audit: List[str] = []

    def upsert_adaptive_node_poev(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsPolicyEvaluatorAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in policy_evaluator."""
        lrp_poev_adapti_rec = LearningPathsPolicyEvaluatorAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_poev_stage=stage,
            path_progress_poev=float(value),
        )
        self._lrp_poev_adapti_registry[rec_id] = lrp_poev_adapti_rec
        self._lrp_poev_adapti_audit.append(f"LRP:poev:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_poev_adapti_rec

    def smooth_adaptive_node_series(self, lrp_poev_adapti_series: List[float], alpha: float = 0.15) -> Dict[str, Any]:
        """Apply exponential smoothing over AdaptiveNode path_progress time series."""
        if not lrp_poev_adapti_series:
            return {"entity": "AdaptiveNode", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        lrp_poev_adapti_ema = lrp_poev_adapti_series[0] * self.LRP_ADAPTIVE_NODE_FACTOR
        lrp_poev_adapti_prev = lrp_poev_adapti_ema
        for lrp_poev_adapti_pt in lrp_poev_adapti_series[1:]:
            lrp_poev_adapti_prev = lrp_poev_adapti_ema
            lrp_poev_adapti_adj = (lrp_poev_adapti_pt * self.LRP_ADAPTIVE_NODE_FACTOR) + 0.7
            lrp_poev_adapti_ema = (alpha * lrp_poev_adapti_adj) + ((1.0 - alpha) * lrp_poev_adapti_ema)
        return {
            "entity": "AdaptiveNode",
            "metric": "path_progress",
            "ema": round(lrp_poev_adapti_ema, 4),
            "slope": round(lrp_poev_adapti_ema - lrp_poev_adapti_prev, 4),
        }

    def filter_adaptive_node_above_poev(self, min_path_progress: float = 1.0) -> List[LearningPathsPolicyEvaluatorAdaptiveNodeRecord]:
        """Return AdaptiveNode records in policy_evaluator where path_progress_poev >= threshold."""
        return [r for r in self._lrp_poev_adapti_registry.values() if r.path_progress_poev >= min_path_progress]

    def export_adaptive_node_snapshot_poev(self) -> str:
        """Serialize AdaptiveNode policy_evaluator registry state as JSON snapshot."""
        lrp_poev_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_poev_stage,
                "path_progress": r.path_progress_poev,
                "score": r.compute_adaptive_node_score_poev(),
            }
            for r in self._lrp_poev_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "policy_evaluator", "entity": "AdaptiveNode", "rows": lrp_poev_adapti_rows}, indent=2)

@dataclass
class LearningPathsPolicyEvaluatorMilestoneGateRecord:
    """Institutional Policy Evaluator record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_poev_stage: str = "STARTED"
    branch_cost_poev: float = 14.5
    lrp_poev_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "poev", "milestone_gate"])
    lrp_poev_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_poev(self, weight: float = 1.62) -> float:
        """Evaluate poev weighted branch_cost score for MilestoneGate."""
        lrp_poev_milest_raw = (self.branch_cost_poev * weight) + 2.5
        lrp_poev_milest_clamped = max(12.0, min(79.0, lrp_poev_milest_raw))
        return round(lrp_poev_milest_clamped, 4)

    def validate_milestone_gate_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate policy_evaluator invariants and branch_cost bounds [12.0, 79.0]."""
        lrp_poev_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_poev_milest_issues.append("LRP-poev-02: missing milestone_gate_id")
        if self.branch_cost_poev < 12.0 or self.branch_cost_poev > 79.0:
            lrp_poev_milest_issues.append(f"LRP-poev-02: branch_cost={self.branch_cost_poev} outside [12.0, 79.0]")
        if self.learning_paths_poev_stage not in LRP_POLICY_EVALUATOR_STATES:
            lrp_poev_milest_issues.append(f"LRP-poev-02: invalid stage {self.learning_paths_poev_stage}")
        return len(lrp_poev_milest_issues) == 0, lrp_poev_milest_issues


class LearningPathsPolicyEvaluatorMilestoneGateProcessor:
    """Institutional Policy Evaluator processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 79
    LRP_MILESTONE_GATE_FACTOR = 1.62

    def __init__(self):
        self._lrp_poev_milest_registry: Dict[str, LearningPathsPolicyEvaluatorMilestoneGateRecord] = {}
        self._lrp_poev_milest_audit: List[str] = []

    def upsert_milestone_gate_poev(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsPolicyEvaluatorMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in policy_evaluator."""
        lrp_poev_milest_rec = LearningPathsPolicyEvaluatorMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_poev_stage=stage,
            branch_cost_poev=float(value),
        )
        self._lrp_poev_milest_registry[rec_id] = lrp_poev_milest_rec
        self._lrp_poev_milest_audit.append(f"LRP:poev:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_poev_milest_rec

    def quantiles_milestone_gate_band(self, lrp_poev_milest_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MilestoneGate branch_cost."""
        if not lrp_poev_milest_values:
            return {"entity": "MilestoneGate", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_poev_milest_sorted = sorted(round(v * self.LRP_MILESTONE_GATE_FACTOR + 2.5, 4) for v in lrp_poev_milest_values)
        lrp_poev_milest_k = len(lrp_poev_milest_sorted) - 1
        lrp_poev_milest_p25 = lrp_poev_milest_sorted[int(0.25 * lrp_poev_milest_k)]
        lrp_poev_milest_p50 = lrp_poev_milest_sorted[int(0.50 * lrp_poev_milest_k)]
        lrp_poev_milest_p90 = lrp_poev_milest_sorted[int(0.90 * lrp_poev_milest_k)]
        return {
            "entity": "MilestoneGate",
            "metric": "branch_cost",
            "p25": lrp_poev_milest_p25,
            "p50": lrp_poev_milest_p50,
            "p90": lrp_poev_milest_p90,
        }

    def filter_milestone_gate_above_poev(self, min_branch_cost: float = 15.5) -> List[LearningPathsPolicyEvaluatorMilestoneGateRecord]:
        """Return MilestoneGate records in policy_evaluator where branch_cost_poev >= threshold."""
        return [r for r in self._lrp_poev_milest_registry.values() if r.branch_cost_poev >= min_branch_cost]

    def export_milestone_gate_snapshot_poev(self) -> str:
        """Serialize MilestoneGate policy_evaluator registry state as JSON snapshot."""
        lrp_poev_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_poev_stage,
                "branch_cost": r.branch_cost_poev,
                "score": r.compute_milestone_gate_score_poev(),
            }
            for r in self._lrp_poev_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "policy_evaluator", "entity": "MilestoneGate", "rows": lrp_poev_milest_rows}, indent=2)

@dataclass
class LearningPathsPolicyEvaluatorStackableBadgeRecord:
    """Institutional Policy Evaluator record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_poev_stage: str = "ADAPTED"
    completion_eta_poev: float = 27.3
    lrp_poev_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "poev", "stackable_badge"])
    lrp_poev_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_poev(self, weight: float = 1.79) -> float:
        """Evaluate poev weighted completion_eta score for StackableBadge."""
        lrp_poev_stacka_raw = (self.completion_eta_poev * weight) + 4.3
        lrp_poev_stacka_clamped = max(23.0, min(108.0, lrp_poev_stacka_raw))
        return round(lrp_poev_stacka_clamped, 4)

    def validate_stackable_badge_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge policy_evaluator invariants and completion_eta bounds [23.0, 108.0]."""
        lrp_poev_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_poev_stacka_issues.append("LRP-poev-03: missing stackable_badge_id")
        if self.completion_eta_poev < 23.0 or self.completion_eta_poev > 108.0:
            lrp_poev_stacka_issues.append(f"LRP-poev-03: completion_eta={self.completion_eta_poev} outside [23.0, 108.0]")
        if self.learning_paths_poev_stage not in LRP_POLICY_EVALUATOR_STATES:
            lrp_poev_stacka_issues.append(f"LRP-poev-03: invalid stage {self.learning_paths_poev_stage}")
        return len(lrp_poev_stacka_issues) == 0, lrp_poev_stacka_issues


class LearningPathsPolicyEvaluatorStackableBadgeProcessor:
    """Institutional Policy Evaluator processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 108
    LRP_STACKABLE_BADGE_FACTOR = 1.79

    def __init__(self):
        self._lrp_poev_stacka_registry: Dict[str, LearningPathsPolicyEvaluatorStackableBadgeRecord] = {}
        self._lrp_poev_stacka_audit: List[str] = []

    def upsert_stackable_badge_poev(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsPolicyEvaluatorStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in policy_evaluator."""
        lrp_poev_stacka_rec = LearningPathsPolicyEvaluatorStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_poev_stage=stage,
            completion_eta_poev=float(value),
        )
        self._lrp_poev_stacka_registry[rec_id] = lrp_poev_stacka_rec
        self._lrp_poev_stacka_audit.append(f"LRP:poev:StackableBadge:{rec_id}={value:.2f}")
        return lrp_poev_stacka_rec

    def audit_stackable_badge_drift(self, lrp_poev_stacka_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StackableBadge threshold drift and integrity digest."""
        lrp_poev_stacka_breaches = [x for x in lrp_poev_stacka_obs if x < 23.0 or x > 108.0]
        lrp_poev_stacka_digest_src = f"LRP:poev:StackableBadge:{len(lrp_poev_stacka_obs)}:{len(lrp_poev_stacka_breaches)}"
        lrp_poev_stacka_digest = hashlib.sha256(lrp_poev_stacka_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_poev_stacka_ratio = round(len(lrp_poev_stacka_breaches) / float(len(lrp_poev_stacka_obs)), 4) if lrp_poev_stacka_obs else 0.0
        return {
            "entity": "StackableBadge",
            "total": len(lrp_poev_stacka_obs),
            "breaches": len(lrp_poev_stacka_breaches),
            "breach_ratio": lrp_poev_stacka_ratio,
            "digest": lrp_poev_stacka_digest,
        }

    def filter_stackable_badge_above_poev(self, min_completion_eta: float = 30.0) -> List[LearningPathsPolicyEvaluatorStackableBadgeRecord]:
        """Return StackableBadge records in policy_evaluator where completion_eta_poev >= threshold."""
        return [r for r in self._lrp_poev_stacka_registry.values() if r.completion_eta_poev >= min_completion_eta]

    def export_stackable_badge_snapshot_poev(self) -> str:
        """Serialize StackableBadge policy_evaluator registry state as JSON snapshot."""
        lrp_poev_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_poev_stage,
                "completion_eta": r.completion_eta_poev,
                "score": r.compute_stackable_badge_score_poev(),
            }
            for r in self._lrp_poev_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "policy_evaluator", "entity": "StackableBadge", "rows": lrp_poev_stacka_rows}, indent=2)

@dataclass
class LearningPathsPolicyEvaluatorBranchRuleRecord:
    """Institutional Policy Evaluator record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_poev_stage: str = "COMPLETED"
    skill_gain_poev: float = 10.4
    lrp_poev_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "poev", "branch_rule"])
    lrp_poev_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_poev(self, weight: float = 1.11) -> float:
        """Evaluate poev weighted skill_gain score for BranchRule."""
        lrp_poev_branch_raw = (self.skill_gain_poev * weight) + 1.4
        lrp_poev_branch_clamped = max(9.0, min(137.0, lrp_poev_branch_raw))
        return round(lrp_poev_branch_clamped, 4)

    def validate_branch_rule_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule policy_evaluator invariants and skill_gain bounds [9.0, 137.0]."""
        lrp_poev_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_poev_branch_issues.append("LRP-poev-04: missing branch_rule_id")
        if self.skill_gain_poev < 9.0 or self.skill_gain_poev > 137.0:
            lrp_poev_branch_issues.append(f"LRP-poev-04: skill_gain={self.skill_gain_poev} outside [9.0, 137.0]")
        if self.learning_paths_poev_stage not in LRP_POLICY_EVALUATOR_STATES:
            lrp_poev_branch_issues.append(f"LRP-poev-04: invalid stage {self.learning_paths_poev_stage}")
        return len(lrp_poev_branch_issues) == 0, lrp_poev_branch_issues


class LearningPathsPolicyEvaluatorBranchRuleProcessor:
    """Institutional Policy Evaluator processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 137
    LRP_BRANCH_RULE_FACTOR = 1.11

    def __init__(self):
        self._lrp_poev_branch_registry: Dict[str, LearningPathsPolicyEvaluatorBranchRuleRecord] = {}
        self._lrp_poev_branch_audit: List[str] = []

    def upsert_branch_rule_poev(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsPolicyEvaluatorBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in policy_evaluator."""
        lrp_poev_branch_rec = LearningPathsPolicyEvaluatorBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_poev_stage=stage,
            skill_gain_poev=float(value),
        )
        self._lrp_poev_branch_registry[rec_id] = lrp_poev_branch_rec
        self._lrp_poev_branch_audit.append(f"LRP:poev:BranchRule:{rec_id}={value:.2f}")
        return lrp_poev_branch_rec

    def entropy_branch_rule_buckets(self, lrp_poev_branch_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for BranchRule."""
        if not lrp_poev_branch_points:
            return {"entity": "BranchRule", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        lrp_poev_branch_lo, lrp_poev_branch_hi = min(lrp_poev_branch_points), max(lrp_poev_branch_points)
        lrp_poev_branch_span = (lrp_poev_branch_hi - lrp_poev_branch_lo) or 1.0
        lrp_poev_branch_hist = [0] * bins
        for lrp_poev_branch_p in lrp_poev_branch_points:
            lrp_poev_branch_bi = min(bins - 1, int(((lrp_poev_branch_p - lrp_poev_branch_lo) / lrp_poev_branch_span) * bins))
            lrp_poev_branch_hist[lrp_poev_branch_bi] += 1
        lrp_poev_branch_tot = float(len(lrp_poev_branch_points))
        lrp_poev_branch_ent = -sum((c / lrp_poev_branch_tot) * math.log2(c / lrp_poev_branch_tot) for c in lrp_poev_branch_hist if c > 0)
        return {
            "entity": "BranchRule",
            "bins": lrp_poev_branch_hist,
            "entropy": round(lrp_poev_branch_ent, 4),
        }

    def filter_branch_rule_above_poev(self, min_skill_gain: float = 19.5) -> List[LearningPathsPolicyEvaluatorBranchRuleRecord]:
        """Return BranchRule records in policy_evaluator where skill_gain_poev >= threshold."""
        return [r for r in self._lrp_poev_branch_registry.values() if r.skill_gain_poev >= min_skill_gain]

    def export_branch_rule_snapshot_poev(self) -> str:
        """Serialize BranchRule policy_evaluator registry state as JSON snapshot."""
        lrp_poev_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_poev_stage,
                "skill_gain": r.skill_gain_poev,
                "score": r.compute_branch_rule_score_poev(),
            }
            for r in self._lrp_poev_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "policy_evaluator", "entity": "BranchRule", "rows": lrp_poev_branch_rows}, indent=2)

@dataclass
class LearningPathsPolicyEvaluatorPacingPlanRecord:
    """Institutional Policy Evaluator record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_poev_stage: str = "RECOMMENDED"
    path_progress_poev: float = 23.2
    lrp_poev_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "poev", "pacing_plan"])
    lrp_poev_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_poev(self, weight: float = 1.28) -> float:
        """Evaluate poev weighted path_progress score for PacingPlan."""
        lrp_poev_pacing_raw = (self.path_progress_poev * weight) + 3.2
        lrp_poev_pacing_clamped = max(20.0, min(166.0, lrp_poev_pacing_raw))
        return round(lrp_poev_pacing_clamped, 4)

    def validate_pacing_plan_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan policy_evaluator invariants and path_progress bounds [20.0, 166.0]."""
        lrp_poev_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_poev_pacing_issues.append("LRP-poev-05: missing pacing_plan_id")
        if self.path_progress_poev < 20.0 or self.path_progress_poev > 166.0:
            lrp_poev_pacing_issues.append(f"LRP-poev-05: path_progress={self.path_progress_poev} outside [20.0, 166.0]")
        if self.learning_paths_poev_stage not in LRP_POLICY_EVALUATOR_STATES:
            lrp_poev_pacing_issues.append(f"LRP-poev-05: invalid stage {self.learning_paths_poev_stage}")
        return len(lrp_poev_pacing_issues) == 0, lrp_poev_pacing_issues


class LearningPathsPolicyEvaluatorPacingPlanProcessor:
    """Institutional Policy Evaluator processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 166
    LRP_PACING_PLAN_FACTOR = 1.28

    def __init__(self):
        self._lrp_poev_pacing_registry: Dict[str, LearningPathsPolicyEvaluatorPacingPlanRecord] = {}
        self._lrp_poev_pacing_audit: List[str] = []

    def upsert_pacing_plan_poev(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsPolicyEvaluatorPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in policy_evaluator."""
        lrp_poev_pacing_rec = LearningPathsPolicyEvaluatorPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_poev_stage=stage,
            path_progress_poev=float(value),
        )
        self._lrp_poev_pacing_registry[rec_id] = lrp_poev_pacing_rec
        self._lrp_poev_pacing_audit.append(f"LRP:poev:PacingPlan:{rec_id}={value:.2f}")
        return lrp_poev_pacing_rec

    def evaluate_pacing_plan_cohort(self, lrp_poev_pacing_samples: List[float]) -> Dict[str, Any]:
        """Compute PacingPlan cohort dispersion and z-score outlier count."""
        if not lrp_poev_pacing_samples:
            return {"entity": "PacingPlan", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_poev_pacing_scaled = [round((v * self.LRP_PACING_PLAN_FACTOR) + 3.2, 4) for v in lrp_poev_pacing_samples]
        lrp_poev_pacing_n = len(lrp_poev_pacing_scaled)
        lrp_poev_pacing_mean = sum(lrp_poev_pacing_scaled) / float(lrp_poev_pacing_n)
        lrp_poev_pacing_var = sum((x - lrp_poev_pacing_mean) ** 2 for x in lrp_poev_pacing_scaled) / float(lrp_poev_pacing_n)
        lrp_poev_pacing_std = math.sqrt(lrp_poev_pacing_var) or 1e-6
        lrp_poev_pacing_outliers = sum(1 for x in lrp_poev_pacing_scaled if abs(x - lrp_poev_pacing_mean) > 2.0 * lrp_poev_pacing_std)
        return {
            "entity": "PacingPlan",
            "metric": "path_progress",
            "count": lrp_poev_pacing_n,
            "mean": round(lrp_poev_pacing_mean, 4),
            "std_dev": round(lrp_poev_pacing_std, 4),
            "outliers": lrp_poev_pacing_outliers,
        }

    def filter_pacing_plan_above_poev(self, min_path_progress: float = 34.0) -> List[LearningPathsPolicyEvaluatorPacingPlanRecord]:
        """Return PacingPlan records in policy_evaluator where path_progress_poev >= threshold."""
        return [r for r in self._lrp_poev_pacing_registry.values() if r.path_progress_poev >= min_path_progress]

    def export_pacing_plan_snapshot_poev(self) -> str:
        """Serialize PacingPlan policy_evaluator registry state as JSON snapshot."""
        lrp_poev_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_poev_stage,
                "path_progress": r.path_progress_poev,
                "score": r.compute_pacing_plan_score_poev(),
            }
            for r in self._lrp_poev_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "policy_evaluator", "entity": "PacingPlan", "rows": lrp_poev_pacing_rows}, indent=2)

@dataclass
class LearningPathsPolicyEvaluatorExitCredentialRecord:
    """Institutional Policy Evaluator record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_poev_stage: str = "STARTED"
    branch_cost_poev: float = 6.3
    lrp_poev_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "poev", "exit_credential"])
    lrp_poev_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_poev(self, weight: float = 1.45) -> float:
        """Evaluate poev weighted branch_cost score for ExitCredential."""
        lrp_poev_exit_c_raw = (self.branch_cost_poev * weight) + 0.3
        lrp_poev_exit_c_clamped = max(6.0, min(195.0, lrp_poev_exit_c_raw))
        return round(lrp_poev_exit_c_clamped, 4)

    def validate_exit_credential_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential policy_evaluator invariants and branch_cost bounds [6.0, 195.0]."""
        lrp_poev_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_poev_exit_c_issues.append("LRP-poev-06: missing exit_credential_id")
        if self.branch_cost_poev < 6.0 or self.branch_cost_poev > 195.0:
            lrp_poev_exit_c_issues.append(f"LRP-poev-06: branch_cost={self.branch_cost_poev} outside [6.0, 195.0]")
        if self.learning_paths_poev_stage not in LRP_POLICY_EVALUATOR_STATES:
            lrp_poev_exit_c_issues.append(f"LRP-poev-06: invalid stage {self.learning_paths_poev_stage}")
        return len(lrp_poev_exit_c_issues) == 0, lrp_poev_exit_c_issues


class LearningPathsPolicyEvaluatorExitCredentialProcessor:
    """Institutional Policy Evaluator processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 195
    LRP_EXIT_CREDENTIAL_FACTOR = 1.45

    def __init__(self):
        self._lrp_poev_exit_c_registry: Dict[str, LearningPathsPolicyEvaluatorExitCredentialRecord] = {}
        self._lrp_poev_exit_c_audit: List[str] = []

    def upsert_exit_credential_poev(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsPolicyEvaluatorExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in policy_evaluator."""
        lrp_poev_exit_c_rec = LearningPathsPolicyEvaluatorExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_poev_stage=stage,
            branch_cost_poev=float(value),
        )
        self._lrp_poev_exit_c_registry[rec_id] = lrp_poev_exit_c_rec
        self._lrp_poev_exit_c_audit.append(f"LRP:poev:ExitCredential:{rec_id}={value:.2f}")
        return lrp_poev_exit_c_rec

    def smooth_exit_credential_series(self, lrp_poev_exit_c_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over ExitCredential branch_cost time series."""
        if not lrp_poev_exit_c_series:
            return {"entity": "ExitCredential", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        lrp_poev_exit_c_ema = lrp_poev_exit_c_series[0] * self.LRP_EXIT_CREDENTIAL_FACTOR
        lrp_poev_exit_c_prev = lrp_poev_exit_c_ema
        for lrp_poev_exit_c_pt in lrp_poev_exit_c_series[1:]:
            lrp_poev_exit_c_prev = lrp_poev_exit_c_ema
            lrp_poev_exit_c_adj = (lrp_poev_exit_c_pt * self.LRP_EXIT_CREDENTIAL_FACTOR) + 0.3
            lrp_poev_exit_c_ema = (alpha * lrp_poev_exit_c_adj) + ((1.0 - alpha) * lrp_poev_exit_c_ema)
        return {
            "entity": "ExitCredential",
            "metric": "branch_cost",
            "ema": round(lrp_poev_exit_c_ema, 4),
            "slope": round(lrp_poev_exit_c_ema - lrp_poev_exit_c_prev, 4),
        }

    def filter_exit_credential_above_poev(self, min_branch_cost: float = 23.5) -> List[LearningPathsPolicyEvaluatorExitCredentialRecord]:
        """Return ExitCredential records in policy_evaluator where branch_cost_poev >= threshold."""
        return [r for r in self._lrp_poev_exit_c_registry.values() if r.branch_cost_poev >= min_branch_cost]

    def export_exit_credential_snapshot_poev(self) -> str:
        """Serialize ExitCredential policy_evaluator registry state as JSON snapshot."""
        lrp_poev_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_poev_stage,
                "branch_cost": r.branch_cost_poev,
                "score": r.compute_exit_credential_score_poev(),
            }
            for r in self._lrp_poev_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "policy_evaluator", "entity": "ExitCredential", "rows": lrp_poev_exit_c_rows}, indent=2)
