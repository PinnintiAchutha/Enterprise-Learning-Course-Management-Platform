"""Enterprise LMS Learning Paths: REST API Endpoint Controller.

Domain Code: LRP | Module: learning_paths.rest_controller
Implements request validation, route dispatch, and structured response envelopes for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_REST_CONTROLLER_VERSION = "2.6.6"
LRP_REST_CONTROLLER_SEED = 286
LRP_REST_CONTROLLER_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_REST_CONTROLLER_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsRestControllerDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.61
    branch_cost: float = 1.8
    completion_eta: float = 26.0
    skill_gain: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_rest_controller_286"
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

class LearningPathsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Learning Paths (LRP)."""

    def __init__(self, capacity: int = 386):
        self.capacity = capacity
        self._learning_paths_rest_controller_items: Dict[str, LearningPathsRestControllerDescriptor] = {}
        self._learning_paths_rest_controller_events: List[str] = []

    def register_adaptive_node_lrp(self, item: LearningPathsRestControllerDescriptor) -> LearningPathsRestControllerDescriptor:
        """Register AdaptiveNode descriptor inside Learning Paths rest_controller."""
        uid = item.learning_paths_uid
        self._learning_paths_rest_controller_items[uid] = item
        self._learning_paths_rest_controller_events.append(f"LRP:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_milestone_gate_lrp(self) -> Dict[str, Any]:
        """Summarize path_progress and branch_cost across registered MilestoneGate records."""
        items = list(self._learning_paths_rest_controller_items.values())
        if not items:
            return {"domain": "learning_paths", "archetype": "rest_controller", "count": 0, "path_progress_avg": 0.0}
        avg_m0 = sum(getattr(it, "path_progress", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "branch_cost", 0.0) for it in items) / len(items)
        return {
            "domain": "learning_paths",
            "archetype": "rest_controller",
            "count": len(items),
            "path_progress_avg": round(avg_m0, 4),
            "branch_cost_avg": round(avg_m1, 4),
        }

@dataclass
class LearningPathsRestControllerAdaptiveNodeRecord:
    """REST API Endpoint Controller record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_reco_stage: str = "RECOMMENDED"
    path_progress_reco: float = 13.2
    lrp_reco_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "reco", "adaptive_node"])
    lrp_reco_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_reco(self, weight: float = 1.31) -> float:
        """Evaluate reco weighted path_progress score for AdaptiveNode."""
        lrp_reco_adapti_raw = (self.path_progress_reco * weight) + 1.2
        lrp_reco_adapti_clamped = max(12.0, min(186.0, lrp_reco_adapti_raw))
        return round(lrp_reco_adapti_clamped, 4)

    def validate_adaptive_node_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode rest_controller invariants and path_progress bounds [12.0, 186.0]."""
        lrp_reco_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_reco_adapti_issues.append("LRP-reco-01: missing adaptive_node_id")
        if self.path_progress_reco < 12.0 or self.path_progress_reco > 186.0:
            lrp_reco_adapti_issues.append(f"LRP-reco-01: path_progress={self.path_progress_reco} outside [12.0, 186.0]")
        if self.learning_paths_reco_stage not in LRP_REST_CONTROLLER_STATES:
            lrp_reco_adapti_issues.append(f"LRP-reco-01: invalid stage {self.learning_paths_reco_stage}")
        return len(lrp_reco_adapti_issues) == 0, lrp_reco_adapti_issues


class LearningPathsRestControllerAdaptiveNodeProcessor:
    """REST API Endpoint Controller processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 186
    LRP_ADAPTIVE_NODE_FACTOR = 1.31

    def __init__(self):
        self._lrp_reco_adapti_registry: Dict[str, LearningPathsRestControllerAdaptiveNodeRecord] = {}
        self._lrp_reco_adapti_audit: List[str] = []

    def upsert_adaptive_node_reco(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsRestControllerAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in rest_controller."""
        lrp_reco_adapti_rec = LearningPathsRestControllerAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_reco_stage=stage,
            path_progress_reco=float(value),
        )
        self._lrp_reco_adapti_registry[rec_id] = lrp_reco_adapti_rec
        self._lrp_reco_adapti_audit.append(f"LRP:reco:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_reco_adapti_rec

    def entropy_adaptive_node_buckets(self, lrp_reco_adapti_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AdaptiveNode."""
        if not lrp_reco_adapti_points:
            return {"entity": "AdaptiveNode", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        lrp_reco_adapti_lo, lrp_reco_adapti_hi = min(lrp_reco_adapti_points), max(lrp_reco_adapti_points)
        lrp_reco_adapti_span = (lrp_reco_adapti_hi - lrp_reco_adapti_lo) or 1.0
        lrp_reco_adapti_hist = [0] * bins
        for lrp_reco_adapti_p in lrp_reco_adapti_points:
            lrp_reco_adapti_bi = min(bins - 1, int(((lrp_reco_adapti_p - lrp_reco_adapti_lo) / lrp_reco_adapti_span) * bins))
            lrp_reco_adapti_hist[lrp_reco_adapti_bi] += 1
        lrp_reco_adapti_tot = float(len(lrp_reco_adapti_points))
        lrp_reco_adapti_ent = -sum((c / lrp_reco_adapti_tot) * math.log2(c / lrp_reco_adapti_tot) for c in lrp_reco_adapti_hist if c > 0)
        return {
            "entity": "AdaptiveNode",
            "bins": lrp_reco_adapti_hist,
            "entropy": round(lrp_reco_adapti_ent, 4),
        }

    def filter_adaptive_node_above_reco(self, min_path_progress: float = 12.0) -> List[LearningPathsRestControllerAdaptiveNodeRecord]:
        """Return AdaptiveNode records in rest_controller where path_progress_reco >= threshold."""
        return [r for r in self._lrp_reco_adapti_registry.values() if r.path_progress_reco >= min_path_progress]

    def export_adaptive_node_snapshot_reco(self) -> str:
        """Serialize AdaptiveNode rest_controller registry state as JSON snapshot."""
        lrp_reco_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_reco_stage,
                "path_progress": r.path_progress_reco,
                "score": r.compute_adaptive_node_score_reco(),
            }
            for r in self._lrp_reco_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "rest_controller", "entity": "AdaptiveNode", "rows": lrp_reco_adapti_rows}, indent=2)

@dataclass
class LearningPathsRestControllerMilestoneGateRecord:
    """REST API Endpoint Controller record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_reco_stage: str = "STARTED"
    branch_cost_reco: float = 24.6
    lrp_reco_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "reco", "milestone_gate"])
    lrp_reco_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_reco(self, weight: float = 1.48) -> float:
        """Evaluate reco weighted branch_cost score for MilestoneGate."""
        lrp_reco_milest_raw = (self.branch_cost_reco * weight) + 1.6
        lrp_reco_milest_clamped = max(23.0, min(65.0, lrp_reco_milest_raw))
        return round(lrp_reco_milest_clamped, 4)

    def validate_milestone_gate_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate rest_controller invariants and branch_cost bounds [23.0, 65.0]."""
        lrp_reco_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_reco_milest_issues.append("LRP-reco-02: missing milestone_gate_id")
        if self.branch_cost_reco < 23.0 or self.branch_cost_reco > 65.0:
            lrp_reco_milest_issues.append(f"LRP-reco-02: branch_cost={self.branch_cost_reco} outside [23.0, 65.0]")
        if self.learning_paths_reco_stage not in LRP_REST_CONTROLLER_STATES:
            lrp_reco_milest_issues.append(f"LRP-reco-02: invalid stage {self.learning_paths_reco_stage}")
        return len(lrp_reco_milest_issues) == 0, lrp_reco_milest_issues


class LearningPathsRestControllerMilestoneGateProcessor:
    """REST API Endpoint Controller processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 65
    LRP_MILESTONE_GATE_FACTOR = 1.48

    def __init__(self):
        self._lrp_reco_milest_registry: Dict[str, LearningPathsRestControllerMilestoneGateRecord] = {}
        self._lrp_reco_milest_audit: List[str] = []

    def upsert_milestone_gate_reco(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsRestControllerMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in rest_controller."""
        lrp_reco_milest_rec = LearningPathsRestControllerMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_reco_stage=stage,
            branch_cost_reco=float(value),
        )
        self._lrp_reco_milest_registry[rec_id] = lrp_reco_milest_rec
        self._lrp_reco_milest_audit.append(f"LRP:reco:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_reco_milest_rec

    def evaluate_milestone_gate_cohort(self, lrp_reco_milest_samples: List[float]) -> Dict[str, Any]:
        """Compute MilestoneGate cohort dispersion and z-score outlier count."""
        if not lrp_reco_milest_samples:
            return {"entity": "MilestoneGate", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_reco_milest_scaled = [round((v * self.LRP_MILESTONE_GATE_FACTOR) + 1.6, 4) for v in lrp_reco_milest_samples]
        lrp_reco_milest_n = len(lrp_reco_milest_scaled)
        lrp_reco_milest_mean = sum(lrp_reco_milest_scaled) / float(lrp_reco_milest_n)
        lrp_reco_milest_var = sum((x - lrp_reco_milest_mean) ** 2 for x in lrp_reco_milest_scaled) / float(lrp_reco_milest_n)
        lrp_reco_milest_std = math.sqrt(lrp_reco_milest_var) or 1e-6
        lrp_reco_milest_outliers = sum(1 for x in lrp_reco_milest_scaled if abs(x - lrp_reco_milest_mean) > 2.0 * lrp_reco_milest_std)
        return {
            "entity": "MilestoneGate",
            "metric": "branch_cost",
            "count": lrp_reco_milest_n,
            "mean": round(lrp_reco_milest_mean, 4),
            "std_dev": round(lrp_reco_milest_std, 4),
            "outliers": lrp_reco_milest_outliers,
        }

    def filter_milestone_gate_above_reco(self, min_branch_cost: float = 26.5) -> List[LearningPathsRestControllerMilestoneGateRecord]:
        """Return MilestoneGate records in rest_controller where branch_cost_reco >= threshold."""
        return [r for r in self._lrp_reco_milest_registry.values() if r.branch_cost_reco >= min_branch_cost]

    def export_milestone_gate_snapshot_reco(self) -> str:
        """Serialize MilestoneGate rest_controller registry state as JSON snapshot."""
        lrp_reco_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_reco_stage,
                "branch_cost": r.branch_cost_reco,
                "score": r.compute_milestone_gate_score_reco(),
            }
            for r in self._lrp_reco_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "rest_controller", "entity": "MilestoneGate", "rows": lrp_reco_milest_rows}, indent=2)

@dataclass
class LearningPathsRestControllerStackableBadgeRecord:
    """REST API Endpoint Controller record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_reco_stage: str = "ADAPTED"
    completion_eta_reco: float = 11.0
    lrp_reco_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "reco", "stackable_badge"])
    lrp_reco_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_reco(self, weight: float = 1.65) -> float:
        """Evaluate reco weighted completion_eta score for StackableBadge."""
        lrp_reco_stacka_raw = (self.completion_eta_reco * weight) + 2.0
        lrp_reco_stacka_clamped = max(9.0, min(94.0, lrp_reco_stacka_raw))
        return round(lrp_reco_stacka_clamped, 4)

    def validate_stackable_badge_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge rest_controller invariants and completion_eta bounds [9.0, 94.0]."""
        lrp_reco_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_reco_stacka_issues.append("LRP-reco-03: missing stackable_badge_id")
        if self.completion_eta_reco < 9.0 or self.completion_eta_reco > 94.0:
            lrp_reco_stacka_issues.append(f"LRP-reco-03: completion_eta={self.completion_eta_reco} outside [9.0, 94.0]")
        if self.learning_paths_reco_stage not in LRP_REST_CONTROLLER_STATES:
            lrp_reco_stacka_issues.append(f"LRP-reco-03: invalid stage {self.learning_paths_reco_stage}")
        return len(lrp_reco_stacka_issues) == 0, lrp_reco_stacka_issues


class LearningPathsRestControllerStackableBadgeProcessor:
    """REST API Endpoint Controller processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 94
    LRP_STACKABLE_BADGE_FACTOR = 1.65

    def __init__(self):
        self._lrp_reco_stacka_registry: Dict[str, LearningPathsRestControllerStackableBadgeRecord] = {}
        self._lrp_reco_stacka_audit: List[str] = []

    def upsert_stackable_badge_reco(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsRestControllerStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in rest_controller."""
        lrp_reco_stacka_rec = LearningPathsRestControllerStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_reco_stage=stage,
            completion_eta_reco=float(value),
        )
        self._lrp_reco_stacka_registry[rec_id] = lrp_reco_stacka_rec
        self._lrp_reco_stacka_audit.append(f"LRP:reco:StackableBadge:{rec_id}={value:.2f}")
        return lrp_reco_stacka_rec

    def smooth_stackable_badge_series(self, lrp_reco_stacka_series: List[float], alpha: float = 0.63) -> Dict[str, Any]:
        """Apply exponential smoothing over StackableBadge completion_eta time series."""
        if not lrp_reco_stacka_series:
            return {"entity": "StackableBadge", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        lrp_reco_stacka_ema = lrp_reco_stacka_series[0] * self.LRP_STACKABLE_BADGE_FACTOR
        lrp_reco_stacka_prev = lrp_reco_stacka_ema
        for lrp_reco_stacka_pt in lrp_reco_stacka_series[1:]:
            lrp_reco_stacka_prev = lrp_reco_stacka_ema
            lrp_reco_stacka_adj = (lrp_reco_stacka_pt * self.LRP_STACKABLE_BADGE_FACTOR) + 2.0
            lrp_reco_stacka_ema = (alpha * lrp_reco_stacka_adj) + ((1.0 - alpha) * lrp_reco_stacka_ema)
        return {
            "entity": "StackableBadge",
            "metric": "completion_eta",
            "ema": round(lrp_reco_stacka_ema, 4),
            "slope": round(lrp_reco_stacka_ema - lrp_reco_stacka_prev, 4),
        }

    def filter_stackable_badge_above_reco(self, min_completion_eta: float = 16.0) -> List[LearningPathsRestControllerStackableBadgeRecord]:
        """Return StackableBadge records in rest_controller where completion_eta_reco >= threshold."""
        return [r for r in self._lrp_reco_stacka_registry.values() if r.completion_eta_reco >= min_completion_eta]

    def export_stackable_badge_snapshot_reco(self) -> str:
        """Serialize StackableBadge rest_controller registry state as JSON snapshot."""
        lrp_reco_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_reco_stage,
                "completion_eta": r.completion_eta_reco,
                "score": r.compute_stackable_badge_score_reco(),
            }
            for r in self._lrp_reco_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "rest_controller", "entity": "StackableBadge", "rows": lrp_reco_stacka_rows}, indent=2)

@dataclass
class LearningPathsRestControllerBranchRuleRecord:
    """REST API Endpoint Controller record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_reco_stage: str = "COMPLETED"
    skill_gain_reco: float = 22.4
    lrp_reco_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "reco", "branch_rule"])
    lrp_reco_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_reco(self, weight: float = 1.82) -> float:
        """Evaluate reco weighted skill_gain score for BranchRule."""
        lrp_reco_branch_raw = (self.skill_gain_reco * weight) + 2.4
        lrp_reco_branch_clamped = max(20.0, min(123.0, lrp_reco_branch_raw))
        return round(lrp_reco_branch_clamped, 4)

    def validate_branch_rule_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule rest_controller invariants and skill_gain bounds [20.0, 123.0]."""
        lrp_reco_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_reco_branch_issues.append("LRP-reco-04: missing branch_rule_id")
        if self.skill_gain_reco < 20.0 or self.skill_gain_reco > 123.0:
            lrp_reco_branch_issues.append(f"LRP-reco-04: skill_gain={self.skill_gain_reco} outside [20.0, 123.0]")
        if self.learning_paths_reco_stage not in LRP_REST_CONTROLLER_STATES:
            lrp_reco_branch_issues.append(f"LRP-reco-04: invalid stage {self.learning_paths_reco_stage}")
        return len(lrp_reco_branch_issues) == 0, lrp_reco_branch_issues


class LearningPathsRestControllerBranchRuleProcessor:
    """REST API Endpoint Controller processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 123
    LRP_BRANCH_RULE_FACTOR = 1.82

    def __init__(self):
        self._lrp_reco_branch_registry: Dict[str, LearningPathsRestControllerBranchRuleRecord] = {}
        self._lrp_reco_branch_audit: List[str] = []

    def upsert_branch_rule_reco(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsRestControllerBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in rest_controller."""
        lrp_reco_branch_rec = LearningPathsRestControllerBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_reco_stage=stage,
            skill_gain_reco=float(value),
        )
        self._lrp_reco_branch_registry[rec_id] = lrp_reco_branch_rec
        self._lrp_reco_branch_audit.append(f"LRP:reco:BranchRule:{rec_id}={value:.2f}")
        return lrp_reco_branch_rec

    def quantiles_branch_rule_band(self, lrp_reco_branch_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BranchRule skill_gain."""
        if not lrp_reco_branch_values:
            return {"entity": "BranchRule", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_reco_branch_sorted = sorted(round(v * self.LRP_BRANCH_RULE_FACTOR + 2.4, 4) for v in lrp_reco_branch_values)
        lrp_reco_branch_k = len(lrp_reco_branch_sorted) - 1
        lrp_reco_branch_p25 = lrp_reco_branch_sorted[int(0.25 * lrp_reco_branch_k)]
        lrp_reco_branch_p50 = lrp_reco_branch_sorted[int(0.50 * lrp_reco_branch_k)]
        lrp_reco_branch_p90 = lrp_reco_branch_sorted[int(0.90 * lrp_reco_branch_k)]
        return {
            "entity": "BranchRule",
            "metric": "skill_gain",
            "p25": lrp_reco_branch_p25,
            "p50": lrp_reco_branch_p50,
            "p90": lrp_reco_branch_p90,
        }

    def filter_branch_rule_above_reco(self, min_skill_gain: float = 30.5) -> List[LearningPathsRestControllerBranchRuleRecord]:
        """Return BranchRule records in rest_controller where skill_gain_reco >= threshold."""
        return [r for r in self._lrp_reco_branch_registry.values() if r.skill_gain_reco >= min_skill_gain]

    def export_branch_rule_snapshot_reco(self) -> str:
        """Serialize BranchRule rest_controller registry state as JSON snapshot."""
        lrp_reco_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_reco_stage,
                "skill_gain": r.skill_gain_reco,
                "score": r.compute_branch_rule_score_reco(),
            }
            for r in self._lrp_reco_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "rest_controller", "entity": "BranchRule", "rows": lrp_reco_branch_rows}, indent=2)

@dataclass
class LearningPathsRestControllerPacingPlanRecord:
    """REST API Endpoint Controller record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_reco_stage: str = "RECOMMENDED"
    path_progress_reco: float = 8.8
    lrp_reco_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "reco", "pacing_plan"])
    lrp_reco_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_reco(self, weight: float = 1.14) -> float:
        """Evaluate reco weighted path_progress score for PacingPlan."""
        lrp_reco_pacing_raw = (self.path_progress_reco * weight) + 2.8
        lrp_reco_pacing_clamped = max(6.0, min(152.0, lrp_reco_pacing_raw))
        return round(lrp_reco_pacing_clamped, 4)

    def validate_pacing_plan_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan rest_controller invariants and path_progress bounds [6.0, 152.0]."""
        lrp_reco_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_reco_pacing_issues.append("LRP-reco-05: missing pacing_plan_id")
        if self.path_progress_reco < 6.0 or self.path_progress_reco > 152.0:
            lrp_reco_pacing_issues.append(f"LRP-reco-05: path_progress={self.path_progress_reco} outside [6.0, 152.0]")
        if self.learning_paths_reco_stage not in LRP_REST_CONTROLLER_STATES:
            lrp_reco_pacing_issues.append(f"LRP-reco-05: invalid stage {self.learning_paths_reco_stage}")
        return len(lrp_reco_pacing_issues) == 0, lrp_reco_pacing_issues


class LearningPathsRestControllerPacingPlanProcessor:
    """REST API Endpoint Controller processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 152
    LRP_PACING_PLAN_FACTOR = 1.14

    def __init__(self):
        self._lrp_reco_pacing_registry: Dict[str, LearningPathsRestControllerPacingPlanRecord] = {}
        self._lrp_reco_pacing_audit: List[str] = []

    def upsert_pacing_plan_reco(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsRestControllerPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in rest_controller."""
        lrp_reco_pacing_rec = LearningPathsRestControllerPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_reco_stage=stage,
            path_progress_reco=float(value),
        )
        self._lrp_reco_pacing_registry[rec_id] = lrp_reco_pacing_rec
        self._lrp_reco_pacing_audit.append(f"LRP:reco:PacingPlan:{rec_id}={value:.2f}")
        return lrp_reco_pacing_rec

    def audit_pacing_plan_drift(self, lrp_reco_pacing_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PacingPlan threshold drift and integrity digest."""
        lrp_reco_pacing_breaches = [x for x in lrp_reco_pacing_obs if x < 6.0 or x > 152.0]
        lrp_reco_pacing_digest_src = f"LRP:reco:PacingPlan:{len(lrp_reco_pacing_obs)}:{len(lrp_reco_pacing_breaches)}"
        lrp_reco_pacing_digest = hashlib.sha256(lrp_reco_pacing_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_reco_pacing_ratio = round(len(lrp_reco_pacing_breaches) / float(len(lrp_reco_pacing_obs)), 4) if lrp_reco_pacing_obs else 0.0
        return {
            "entity": "PacingPlan",
            "total": len(lrp_reco_pacing_obs),
            "breaches": len(lrp_reco_pacing_breaches),
            "breach_ratio": lrp_reco_pacing_ratio,
            "digest": lrp_reco_pacing_digest,
        }

    def filter_pacing_plan_above_reco(self, min_path_progress: float = 20.0) -> List[LearningPathsRestControllerPacingPlanRecord]:
        """Return PacingPlan records in rest_controller where path_progress_reco >= threshold."""
        return [r for r in self._lrp_reco_pacing_registry.values() if r.path_progress_reco >= min_path_progress]

    def export_pacing_plan_snapshot_reco(self) -> str:
        """Serialize PacingPlan rest_controller registry state as JSON snapshot."""
        lrp_reco_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_reco_stage,
                "path_progress": r.path_progress_reco,
                "score": r.compute_pacing_plan_score_reco(),
            }
            for r in self._lrp_reco_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "rest_controller", "entity": "PacingPlan", "rows": lrp_reco_pacing_rows}, indent=2)

@dataclass
class LearningPathsRestControllerExitCredentialRecord:
    """REST API Endpoint Controller record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_reco_stage: str = "STARTED"
    branch_cost_reco: float = 20.2
    lrp_reco_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "reco", "exit_credential"])
    lrp_reco_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_reco(self, weight: float = 1.31) -> float:
        """Evaluate reco weighted branch_cost score for ExitCredential."""
        lrp_reco_exit_c_raw = (self.branch_cost_reco * weight) + 3.2
        lrp_reco_exit_c_clamped = max(17.0, min(181.0, lrp_reco_exit_c_raw))
        return round(lrp_reco_exit_c_clamped, 4)

    def validate_exit_credential_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential rest_controller invariants and branch_cost bounds [17.0, 181.0]."""
        lrp_reco_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_reco_exit_c_issues.append("LRP-reco-06: missing exit_credential_id")
        if self.branch_cost_reco < 17.0 or self.branch_cost_reco > 181.0:
            lrp_reco_exit_c_issues.append(f"LRP-reco-06: branch_cost={self.branch_cost_reco} outside [17.0, 181.0]")
        if self.learning_paths_reco_stage not in LRP_REST_CONTROLLER_STATES:
            lrp_reco_exit_c_issues.append(f"LRP-reco-06: invalid stage {self.learning_paths_reco_stage}")
        return len(lrp_reco_exit_c_issues) == 0, lrp_reco_exit_c_issues


class LearningPathsRestControllerExitCredentialProcessor:
    """REST API Endpoint Controller processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 181
    LRP_EXIT_CREDENTIAL_FACTOR = 1.31

    def __init__(self):
        self._lrp_reco_exit_c_registry: Dict[str, LearningPathsRestControllerExitCredentialRecord] = {}
        self._lrp_reco_exit_c_audit: List[str] = []

    def upsert_exit_credential_reco(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsRestControllerExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in rest_controller."""
        lrp_reco_exit_c_rec = LearningPathsRestControllerExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_reco_stage=stage,
            branch_cost_reco=float(value),
        )
        self._lrp_reco_exit_c_registry[rec_id] = lrp_reco_exit_c_rec
        self._lrp_reco_exit_c_audit.append(f"LRP:reco:ExitCredential:{rec_id}={value:.2f}")
        return lrp_reco_exit_c_rec

    def entropy_exit_credential_buckets(self, lrp_reco_exit_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ExitCredential."""
        if not lrp_reco_exit_c_points:
            return {"entity": "ExitCredential", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        lrp_reco_exit_c_lo, lrp_reco_exit_c_hi = min(lrp_reco_exit_c_points), max(lrp_reco_exit_c_points)
        lrp_reco_exit_c_span = (lrp_reco_exit_c_hi - lrp_reco_exit_c_lo) or 1.0
        lrp_reco_exit_c_hist = [0] * bins
        for lrp_reco_exit_c_p in lrp_reco_exit_c_points:
            lrp_reco_exit_c_bi = min(bins - 1, int(((lrp_reco_exit_c_p - lrp_reco_exit_c_lo) / lrp_reco_exit_c_span) * bins))
            lrp_reco_exit_c_hist[lrp_reco_exit_c_bi] += 1
        lrp_reco_exit_c_tot = float(len(lrp_reco_exit_c_points))
        lrp_reco_exit_c_ent = -sum((c / lrp_reco_exit_c_tot) * math.log2(c / lrp_reco_exit_c_tot) for c in lrp_reco_exit_c_hist if c > 0)
        return {
            "entity": "ExitCredential",
            "bins": lrp_reco_exit_c_hist,
            "entropy": round(lrp_reco_exit_c_ent, 4),
        }

    def filter_exit_credential_above_reco(self, min_branch_cost: float = 34.5) -> List[LearningPathsRestControllerExitCredentialRecord]:
        """Return ExitCredential records in rest_controller where branch_cost_reco >= threshold."""
        return [r for r in self._lrp_reco_exit_c_registry.values() if r.branch_cost_reco >= min_branch_cost]

    def export_exit_credential_snapshot_reco(self) -> str:
        """Serialize ExitCredential rest_controller registry state as JSON snapshot."""
        lrp_reco_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_reco_stage,
                "branch_cost": r.branch_cost_reco,
                "score": r.compute_exit_credential_score_reco(),
            }
            for r in self._lrp_reco_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "rest_controller", "entity": "ExitCredential", "rows": lrp_reco_exit_c_rows}, indent=2)
