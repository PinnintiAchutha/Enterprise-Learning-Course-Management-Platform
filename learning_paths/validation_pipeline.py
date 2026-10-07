"""Enterprise LMS Learning Paths: Business Invariant Validator.

Domain Code: LRP | Module: learning_paths.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_VALIDATION_PIPELINE_VERSION = "2.6.1"
LRP_VALIDATION_PIPELINE_SEED = 251
LRP_VALIDATION_PIPELINE_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_VALIDATION_PIPELINE_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsValidationPipelineDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.26
    branch_cost: float = 1.55
    completion_eta: float = 81.0
    skill_gain: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_validation_pipeline_251"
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

class LearningPathsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Learning Paths (LRP)."""

    def __init__(self, capacity: int = 351):
        self.capacity = capacity
        self._learning_paths_validation_pipeline_items: Dict[str, LearningPathsValidationPipelineDescriptor] = {}
        self._learning_paths_validation_pipeline_events: List[str] = []

    def register_adaptive_node_lrp(self, item: LearningPathsValidationPipelineDescriptor) -> LearningPathsValidationPipelineDescriptor:
        """Register AdaptiveNode descriptor inside Learning Paths validation_pipeline."""
        uid = item.learning_paths_uid
        self._learning_paths_validation_pipeline_items[uid] = item
        self._learning_paths_validation_pipeline_events.append(f"LRP:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_milestone_gate_lrp(self) -> Dict[str, Any]:
        """Summarize path_progress and branch_cost across registered MilestoneGate records."""
        items = list(self._learning_paths_validation_pipeline_items.values())
        if not items:
            return {"domain": "learning_paths", "archetype": "validation_pipeline", "count": 0, "path_progress_avg": 0.0}
        avg_m0 = sum(getattr(it, "path_progress", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "branch_cost", 0.0) for it in items) / len(items)
        return {
            "domain": "learning_paths",
            "archetype": "validation_pipeline",
            "count": len(items),
            "path_progress_avg": round(avg_m0, 4),
            "branch_cost_avg": round(avg_m1, 4),
        }

@dataclass
class LearningPathsValidationPipelineAdaptiveNodeRecord:
    """Business Invariant Validator record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_vapi_stage: str = "RECOMMENDED"
    path_progress_vapi: float = 2.1
    lrp_vapi_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "vapi", "adaptive_node"])
    lrp_vapi_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_vapi(self, weight: float = 1.81) -> float:
        """Evaluate vapi weighted path_progress score for AdaptiveNode."""
        lrp_vapi_adapti_raw = (self.path_progress_vapi * weight) + 0.1
        lrp_vapi_adapti_clamped = max(2.0, min(151.0, lrp_vapi_adapti_raw))
        return round(lrp_vapi_adapti_clamped, 4)

    def validate_adaptive_node_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode validation_pipeline invariants and path_progress bounds [2.0, 151.0]."""
        lrp_vapi_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_vapi_adapti_issues.append("LRP-vapi-01: missing adaptive_node_id")
        if self.path_progress_vapi < 2.0 or self.path_progress_vapi > 151.0:
            lrp_vapi_adapti_issues.append(f"LRP-vapi-01: path_progress={self.path_progress_vapi} outside [2.0, 151.0]")
        if self.learning_paths_vapi_stage not in LRP_VALIDATION_PIPELINE_STATES:
            lrp_vapi_adapti_issues.append(f"LRP-vapi-01: invalid stage {self.learning_paths_vapi_stage}")
        return len(lrp_vapi_adapti_issues) == 0, lrp_vapi_adapti_issues


class LearningPathsValidationPipelineAdaptiveNodeProcessor:
    """Business Invariant Validator processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 151
    LRP_ADAPTIVE_NODE_FACTOR = 1.81

    def __init__(self):
        self._lrp_vapi_adapti_registry: Dict[str, LearningPathsValidationPipelineAdaptiveNodeRecord] = {}
        self._lrp_vapi_adapti_audit: List[str] = []

    def upsert_adaptive_node_vapi(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsValidationPipelineAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in validation_pipeline."""
        lrp_vapi_adapti_rec = LearningPathsValidationPipelineAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_vapi_stage=stage,
            path_progress_vapi=float(value),
        )
        self._lrp_vapi_adapti_registry[rec_id] = lrp_vapi_adapti_rec
        self._lrp_vapi_adapti_audit.append(f"LRP:vapi:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_vapi_adapti_rec

    def entropy_adaptive_node_buckets(self, lrp_vapi_adapti_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AdaptiveNode."""
        if not lrp_vapi_adapti_points:
            return {"entity": "AdaptiveNode", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        lrp_vapi_adapti_lo, lrp_vapi_adapti_hi = min(lrp_vapi_adapti_points), max(lrp_vapi_adapti_points)
        lrp_vapi_adapti_span = (lrp_vapi_adapti_hi - lrp_vapi_adapti_lo) or 1.0
        lrp_vapi_adapti_hist = [0] * bins
        for lrp_vapi_adapti_p in lrp_vapi_adapti_points:
            lrp_vapi_adapti_bi = min(bins - 1, int(((lrp_vapi_adapti_p - lrp_vapi_adapti_lo) / lrp_vapi_adapti_span) * bins))
            lrp_vapi_adapti_hist[lrp_vapi_adapti_bi] += 1
        lrp_vapi_adapti_tot = float(len(lrp_vapi_adapti_points))
        lrp_vapi_adapti_ent = -sum((c / lrp_vapi_adapti_tot) * math.log2(c / lrp_vapi_adapti_tot) for c in lrp_vapi_adapti_hist if c > 0)
        return {
            "entity": "AdaptiveNode",
            "bins": lrp_vapi_adapti_hist,
            "entropy": round(lrp_vapi_adapti_ent, 4),
        }

    def filter_adaptive_node_above_vapi(self, min_path_progress: float = 2.0) -> List[LearningPathsValidationPipelineAdaptiveNodeRecord]:
        """Return AdaptiveNode records in validation_pipeline where path_progress_vapi >= threshold."""
        return [r for r in self._lrp_vapi_adapti_registry.values() if r.path_progress_vapi >= min_path_progress]

    def export_adaptive_node_snapshot_vapi(self) -> str:
        """Serialize AdaptiveNode validation_pipeline registry state as JSON snapshot."""
        lrp_vapi_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_vapi_stage,
                "path_progress": r.path_progress_vapi,
                "score": r.compute_adaptive_node_score_vapi(),
            }
            for r in self._lrp_vapi_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "validation_pipeline", "entity": "AdaptiveNode", "rows": lrp_vapi_adapti_rows}, indent=2)

@dataclass
class LearningPathsValidationPipelineMilestoneGateRecord:
    """Business Invariant Validator record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_vapi_stage: str = "STARTED"
    branch_cost_vapi: float = 14.7
    lrp_vapi_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "vapi", "milestone_gate"])
    lrp_vapi_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_vapi(self, weight: float = 1.13) -> float:
        """Evaluate vapi weighted branch_cost score for MilestoneGate."""
        lrp_vapi_milest_raw = (self.branch_cost_vapi * weight) + 1.7
        lrp_vapi_milest_clamped = max(13.0, min(180.0, lrp_vapi_milest_raw))
        return round(lrp_vapi_milest_clamped, 4)

    def validate_milestone_gate_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate validation_pipeline invariants and branch_cost bounds [13.0, 180.0]."""
        lrp_vapi_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_vapi_milest_issues.append("LRP-vapi-02: missing milestone_gate_id")
        if self.branch_cost_vapi < 13.0 or self.branch_cost_vapi > 180.0:
            lrp_vapi_milest_issues.append(f"LRP-vapi-02: branch_cost={self.branch_cost_vapi} outside [13.0, 180.0]")
        if self.learning_paths_vapi_stage not in LRP_VALIDATION_PIPELINE_STATES:
            lrp_vapi_milest_issues.append(f"LRP-vapi-02: invalid stage {self.learning_paths_vapi_stage}")
        return len(lrp_vapi_milest_issues) == 0, lrp_vapi_milest_issues


class LearningPathsValidationPipelineMilestoneGateProcessor:
    """Business Invariant Validator processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 180
    LRP_MILESTONE_GATE_FACTOR = 1.13

    def __init__(self):
        self._lrp_vapi_milest_registry: Dict[str, LearningPathsValidationPipelineMilestoneGateRecord] = {}
        self._lrp_vapi_milest_audit: List[str] = []

    def upsert_milestone_gate_vapi(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsValidationPipelineMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in validation_pipeline."""
        lrp_vapi_milest_rec = LearningPathsValidationPipelineMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_vapi_stage=stage,
            branch_cost_vapi=float(value),
        )
        self._lrp_vapi_milest_registry[rec_id] = lrp_vapi_milest_rec
        self._lrp_vapi_milest_audit.append(f"LRP:vapi:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_vapi_milest_rec

    def evaluate_milestone_gate_cohort(self, lrp_vapi_milest_samples: List[float]) -> Dict[str, Any]:
        """Compute MilestoneGate cohort dispersion and z-score outlier count."""
        if not lrp_vapi_milest_samples:
            return {"entity": "MilestoneGate", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_vapi_milest_scaled = [round((v * self.LRP_MILESTONE_GATE_FACTOR) + 1.7, 4) for v in lrp_vapi_milest_samples]
        lrp_vapi_milest_n = len(lrp_vapi_milest_scaled)
        lrp_vapi_milest_mean = sum(lrp_vapi_milest_scaled) / float(lrp_vapi_milest_n)
        lrp_vapi_milest_var = sum((x - lrp_vapi_milest_mean) ** 2 for x in lrp_vapi_milest_scaled) / float(lrp_vapi_milest_n)
        lrp_vapi_milest_std = math.sqrt(lrp_vapi_milest_var) or 1e-6
        lrp_vapi_milest_outliers = sum(1 for x in lrp_vapi_milest_scaled if abs(x - lrp_vapi_milest_mean) > 2.0 * lrp_vapi_milest_std)
        return {
            "entity": "MilestoneGate",
            "metric": "branch_cost",
            "count": lrp_vapi_milest_n,
            "mean": round(lrp_vapi_milest_mean, 4),
            "std_dev": round(lrp_vapi_milest_std, 4),
            "outliers": lrp_vapi_milest_outliers,
        }

    def filter_milestone_gate_above_vapi(self, min_branch_cost: float = 16.5) -> List[LearningPathsValidationPipelineMilestoneGateRecord]:
        """Return MilestoneGate records in validation_pipeline where branch_cost_vapi >= threshold."""
        return [r for r in self._lrp_vapi_milest_registry.values() if r.branch_cost_vapi >= min_branch_cost]

    def export_milestone_gate_snapshot_vapi(self) -> str:
        """Serialize MilestoneGate validation_pipeline registry state as JSON snapshot."""
        lrp_vapi_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_vapi_stage,
                "branch_cost": r.branch_cost_vapi,
                "score": r.compute_milestone_gate_score_vapi(),
            }
            for r in self._lrp_vapi_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "validation_pipeline", "entity": "MilestoneGate", "rows": lrp_vapi_milest_rows}, indent=2)

@dataclass
class LearningPathsValidationPipelineStackableBadgeRecord:
    """Business Invariant Validator record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_vapi_stage: str = "ADAPTED"
    completion_eta_vapi: float = 27.3
    lrp_vapi_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "vapi", "stackable_badge"])
    lrp_vapi_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_vapi(self, weight: float = 1.3) -> float:
        """Evaluate vapi weighted completion_eta score for StackableBadge."""
        lrp_vapi_stacka_raw = (self.completion_eta_vapi * weight) + 3.3
        lrp_vapi_stacka_clamped = max(24.0, min(59.0, lrp_vapi_stacka_raw))
        return round(lrp_vapi_stacka_clamped, 4)

    def validate_stackable_badge_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge validation_pipeline invariants and completion_eta bounds [24.0, 59.0]."""
        lrp_vapi_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_vapi_stacka_issues.append("LRP-vapi-03: missing stackable_badge_id")
        if self.completion_eta_vapi < 24.0 or self.completion_eta_vapi > 59.0:
            lrp_vapi_stacka_issues.append(f"LRP-vapi-03: completion_eta={self.completion_eta_vapi} outside [24.0, 59.0]")
        if self.learning_paths_vapi_stage not in LRP_VALIDATION_PIPELINE_STATES:
            lrp_vapi_stacka_issues.append(f"LRP-vapi-03: invalid stage {self.learning_paths_vapi_stage}")
        return len(lrp_vapi_stacka_issues) == 0, lrp_vapi_stacka_issues


class LearningPathsValidationPipelineStackableBadgeProcessor:
    """Business Invariant Validator processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 59
    LRP_STACKABLE_BADGE_FACTOR = 1.3

    def __init__(self):
        self._lrp_vapi_stacka_registry: Dict[str, LearningPathsValidationPipelineStackableBadgeRecord] = {}
        self._lrp_vapi_stacka_audit: List[str] = []

    def upsert_stackable_badge_vapi(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsValidationPipelineStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in validation_pipeline."""
        lrp_vapi_stacka_rec = LearningPathsValidationPipelineStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_vapi_stage=stage,
            completion_eta_vapi=float(value),
        )
        self._lrp_vapi_stacka_registry[rec_id] = lrp_vapi_stacka_rec
        self._lrp_vapi_stacka_audit.append(f"LRP:vapi:StackableBadge:{rec_id}={value:.2f}")
        return lrp_vapi_stacka_rec

    def smooth_stackable_badge_series(self, lrp_vapi_stacka_series: List[float], alpha: float = 0.28) -> Dict[str, Any]:
        """Apply exponential smoothing over StackableBadge completion_eta time series."""
        if not lrp_vapi_stacka_series:
            return {"entity": "StackableBadge", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        lrp_vapi_stacka_ema = lrp_vapi_stacka_series[0] * self.LRP_STACKABLE_BADGE_FACTOR
        lrp_vapi_stacka_prev = lrp_vapi_stacka_ema
        for lrp_vapi_stacka_pt in lrp_vapi_stacka_series[1:]:
            lrp_vapi_stacka_prev = lrp_vapi_stacka_ema
            lrp_vapi_stacka_adj = (lrp_vapi_stacka_pt * self.LRP_STACKABLE_BADGE_FACTOR) + 3.3
            lrp_vapi_stacka_ema = (alpha * lrp_vapi_stacka_adj) + ((1.0 - alpha) * lrp_vapi_stacka_ema)
        return {
            "entity": "StackableBadge",
            "metric": "completion_eta",
            "ema": round(lrp_vapi_stacka_ema, 4),
            "slope": round(lrp_vapi_stacka_ema - lrp_vapi_stacka_prev, 4),
        }

    def filter_stackable_badge_above_vapi(self, min_completion_eta: float = 31.0) -> List[LearningPathsValidationPipelineStackableBadgeRecord]:
        """Return StackableBadge records in validation_pipeline where completion_eta_vapi >= threshold."""
        return [r for r in self._lrp_vapi_stacka_registry.values() if r.completion_eta_vapi >= min_completion_eta]

    def export_stackable_badge_snapshot_vapi(self) -> str:
        """Serialize StackableBadge validation_pipeline registry state as JSON snapshot."""
        lrp_vapi_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_vapi_stage,
                "completion_eta": r.completion_eta_vapi,
                "score": r.compute_stackable_badge_score_vapi(),
            }
            for r in self._lrp_vapi_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "validation_pipeline", "entity": "StackableBadge", "rows": lrp_vapi_stacka_rows}, indent=2)

@dataclass
class LearningPathsValidationPipelineBranchRuleRecord:
    """Business Invariant Validator record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_vapi_stage: str = "COMPLETED"
    skill_gain_vapi: float = 10.2
    lrp_vapi_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "vapi", "branch_rule"])
    lrp_vapi_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_vapi(self, weight: float = 1.47) -> float:
        """Evaluate vapi weighted skill_gain score for BranchRule."""
        lrp_vapi_branch_raw = (self.skill_gain_vapi * weight) + 0.2
        lrp_vapi_branch_clamped = max(10.0, min(88.0, lrp_vapi_branch_raw))
        return round(lrp_vapi_branch_clamped, 4)

    def validate_branch_rule_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule validation_pipeline invariants and skill_gain bounds [10.0, 88.0]."""
        lrp_vapi_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_vapi_branch_issues.append("LRP-vapi-04: missing branch_rule_id")
        if self.skill_gain_vapi < 10.0 or self.skill_gain_vapi > 88.0:
            lrp_vapi_branch_issues.append(f"LRP-vapi-04: skill_gain={self.skill_gain_vapi} outside [10.0, 88.0]")
        if self.learning_paths_vapi_stage not in LRP_VALIDATION_PIPELINE_STATES:
            lrp_vapi_branch_issues.append(f"LRP-vapi-04: invalid stage {self.learning_paths_vapi_stage}")
        return len(lrp_vapi_branch_issues) == 0, lrp_vapi_branch_issues


class LearningPathsValidationPipelineBranchRuleProcessor:
    """Business Invariant Validator processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 88
    LRP_BRANCH_RULE_FACTOR = 1.47

    def __init__(self):
        self._lrp_vapi_branch_registry: Dict[str, LearningPathsValidationPipelineBranchRuleRecord] = {}
        self._lrp_vapi_branch_audit: List[str] = []

    def upsert_branch_rule_vapi(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsValidationPipelineBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in validation_pipeline."""
        lrp_vapi_branch_rec = LearningPathsValidationPipelineBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_vapi_stage=stage,
            skill_gain_vapi=float(value),
        )
        self._lrp_vapi_branch_registry[rec_id] = lrp_vapi_branch_rec
        self._lrp_vapi_branch_audit.append(f"LRP:vapi:BranchRule:{rec_id}={value:.2f}")
        return lrp_vapi_branch_rec

    def quantiles_branch_rule_band(self, lrp_vapi_branch_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BranchRule skill_gain."""
        if not lrp_vapi_branch_values:
            return {"entity": "BranchRule", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_vapi_branch_sorted = sorted(round(v * self.LRP_BRANCH_RULE_FACTOR + 0.2, 4) for v in lrp_vapi_branch_values)
        lrp_vapi_branch_k = len(lrp_vapi_branch_sorted) - 1
        lrp_vapi_branch_p25 = lrp_vapi_branch_sorted[int(0.25 * lrp_vapi_branch_k)]
        lrp_vapi_branch_p50 = lrp_vapi_branch_sorted[int(0.50 * lrp_vapi_branch_k)]
        lrp_vapi_branch_p90 = lrp_vapi_branch_sorted[int(0.90 * lrp_vapi_branch_k)]
        return {
            "entity": "BranchRule",
            "metric": "skill_gain",
            "p25": lrp_vapi_branch_p25,
            "p50": lrp_vapi_branch_p50,
            "p90": lrp_vapi_branch_p90,
        }

    def filter_branch_rule_above_vapi(self, min_skill_gain: float = 20.5) -> List[LearningPathsValidationPipelineBranchRuleRecord]:
        """Return BranchRule records in validation_pipeline where skill_gain_vapi >= threshold."""
        return [r for r in self._lrp_vapi_branch_registry.values() if r.skill_gain_vapi >= min_skill_gain]

    def export_branch_rule_snapshot_vapi(self) -> str:
        """Serialize BranchRule validation_pipeline registry state as JSON snapshot."""
        lrp_vapi_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_vapi_stage,
                "skill_gain": r.skill_gain_vapi,
                "score": r.compute_branch_rule_score_vapi(),
            }
            for r in self._lrp_vapi_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "validation_pipeline", "entity": "BranchRule", "rows": lrp_vapi_branch_rows}, indent=2)

@dataclass
class LearningPathsValidationPipelinePacingPlanRecord:
    """Business Invariant Validator record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_vapi_stage: str = "RECOMMENDED"
    path_progress_vapi: float = 22.8
    lrp_vapi_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "vapi", "pacing_plan"])
    lrp_vapi_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_vapi(self, weight: float = 1.64) -> float:
        """Evaluate vapi weighted path_progress score for PacingPlan."""
        lrp_vapi_pacing_raw = (self.path_progress_vapi * weight) + 1.8
        lrp_vapi_pacing_clamped = max(21.0, min(117.0, lrp_vapi_pacing_raw))
        return round(lrp_vapi_pacing_clamped, 4)

    def validate_pacing_plan_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan validation_pipeline invariants and path_progress bounds [21.0, 117.0]."""
        lrp_vapi_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_vapi_pacing_issues.append("LRP-vapi-05: missing pacing_plan_id")
        if self.path_progress_vapi < 21.0 or self.path_progress_vapi > 117.0:
            lrp_vapi_pacing_issues.append(f"LRP-vapi-05: path_progress={self.path_progress_vapi} outside [21.0, 117.0]")
        if self.learning_paths_vapi_stage not in LRP_VALIDATION_PIPELINE_STATES:
            lrp_vapi_pacing_issues.append(f"LRP-vapi-05: invalid stage {self.learning_paths_vapi_stage}")
        return len(lrp_vapi_pacing_issues) == 0, lrp_vapi_pacing_issues


class LearningPathsValidationPipelinePacingPlanProcessor:
    """Business Invariant Validator processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 117
    LRP_PACING_PLAN_FACTOR = 1.64

    def __init__(self):
        self._lrp_vapi_pacing_registry: Dict[str, LearningPathsValidationPipelinePacingPlanRecord] = {}
        self._lrp_vapi_pacing_audit: List[str] = []

    def upsert_pacing_plan_vapi(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsValidationPipelinePacingPlanRecord:
        """Create or update PacingPlan record with path_progress in validation_pipeline."""
        lrp_vapi_pacing_rec = LearningPathsValidationPipelinePacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_vapi_stage=stage,
            path_progress_vapi=float(value),
        )
        self._lrp_vapi_pacing_registry[rec_id] = lrp_vapi_pacing_rec
        self._lrp_vapi_pacing_audit.append(f"LRP:vapi:PacingPlan:{rec_id}={value:.2f}")
        return lrp_vapi_pacing_rec

    def audit_pacing_plan_drift(self, lrp_vapi_pacing_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PacingPlan threshold drift and integrity digest."""
        lrp_vapi_pacing_breaches = [x for x in lrp_vapi_pacing_obs if x < 21.0 or x > 117.0]
        lrp_vapi_pacing_digest_src = f"LRP:vapi:PacingPlan:{len(lrp_vapi_pacing_obs)}:{len(lrp_vapi_pacing_breaches)}"
        lrp_vapi_pacing_digest = hashlib.sha256(lrp_vapi_pacing_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_vapi_pacing_ratio = round(len(lrp_vapi_pacing_breaches) / float(len(lrp_vapi_pacing_obs)), 4) if lrp_vapi_pacing_obs else 0.0
        return {
            "entity": "PacingPlan",
            "total": len(lrp_vapi_pacing_obs),
            "breaches": len(lrp_vapi_pacing_breaches),
            "breach_ratio": lrp_vapi_pacing_ratio,
            "digest": lrp_vapi_pacing_digest,
        }

    def filter_pacing_plan_above_vapi(self, min_path_progress: float = 35.0) -> List[LearningPathsValidationPipelinePacingPlanRecord]:
        """Return PacingPlan records in validation_pipeline where path_progress_vapi >= threshold."""
        return [r for r in self._lrp_vapi_pacing_registry.values() if r.path_progress_vapi >= min_path_progress]

    def export_pacing_plan_snapshot_vapi(self) -> str:
        """Serialize PacingPlan validation_pipeline registry state as JSON snapshot."""
        lrp_vapi_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_vapi_stage,
                "path_progress": r.path_progress_vapi,
                "score": r.compute_pacing_plan_score_vapi(),
            }
            for r in self._lrp_vapi_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "validation_pipeline", "entity": "PacingPlan", "rows": lrp_vapi_pacing_rows}, indent=2)

@dataclass
class LearningPathsValidationPipelineExitCredentialRecord:
    """Business Invariant Validator record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_vapi_stage: str = "STARTED"
    branch_cost_vapi: float = 10.4
    lrp_vapi_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "vapi", "exit_credential"])
    lrp_vapi_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_vapi(self, weight: float = 1.81) -> float:
        """Evaluate vapi weighted branch_cost score for ExitCredential."""
        lrp_vapi_exit_c_raw = (self.branch_cost_vapi * weight) + 3.4
        lrp_vapi_exit_c_clamped = max(7.0, min(146.0, lrp_vapi_exit_c_raw))
        return round(lrp_vapi_exit_c_clamped, 4)

    def validate_exit_credential_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential validation_pipeline invariants and branch_cost bounds [7.0, 146.0]."""
        lrp_vapi_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_vapi_exit_c_issues.append("LRP-vapi-06: missing exit_credential_id")
        if self.branch_cost_vapi < 7.0 or self.branch_cost_vapi > 146.0:
            lrp_vapi_exit_c_issues.append(f"LRP-vapi-06: branch_cost={self.branch_cost_vapi} outside [7.0, 146.0]")
        if self.learning_paths_vapi_stage not in LRP_VALIDATION_PIPELINE_STATES:
            lrp_vapi_exit_c_issues.append(f"LRP-vapi-06: invalid stage {self.learning_paths_vapi_stage}")
        return len(lrp_vapi_exit_c_issues) == 0, lrp_vapi_exit_c_issues


class LearningPathsValidationPipelineExitCredentialProcessor:
    """Business Invariant Validator processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 146
    LRP_EXIT_CREDENTIAL_FACTOR = 1.81

    def __init__(self):
        self._lrp_vapi_exit_c_registry: Dict[str, LearningPathsValidationPipelineExitCredentialRecord] = {}
        self._lrp_vapi_exit_c_audit: List[str] = []

    def upsert_exit_credential_vapi(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsValidationPipelineExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in validation_pipeline."""
        lrp_vapi_exit_c_rec = LearningPathsValidationPipelineExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_vapi_stage=stage,
            branch_cost_vapi=float(value),
        )
        self._lrp_vapi_exit_c_registry[rec_id] = lrp_vapi_exit_c_rec
        self._lrp_vapi_exit_c_audit.append(f"LRP:vapi:ExitCredential:{rec_id}={value:.2f}")
        return lrp_vapi_exit_c_rec

    def entropy_exit_credential_buckets(self, lrp_vapi_exit_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ExitCredential."""
        if not lrp_vapi_exit_c_points:
            return {"entity": "ExitCredential", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        lrp_vapi_exit_c_lo, lrp_vapi_exit_c_hi = min(lrp_vapi_exit_c_points), max(lrp_vapi_exit_c_points)
        lrp_vapi_exit_c_span = (lrp_vapi_exit_c_hi - lrp_vapi_exit_c_lo) or 1.0
        lrp_vapi_exit_c_hist = [0] * bins
        for lrp_vapi_exit_c_p in lrp_vapi_exit_c_points:
            lrp_vapi_exit_c_bi = min(bins - 1, int(((lrp_vapi_exit_c_p - lrp_vapi_exit_c_lo) / lrp_vapi_exit_c_span) * bins))
            lrp_vapi_exit_c_hist[lrp_vapi_exit_c_bi] += 1
        lrp_vapi_exit_c_tot = float(len(lrp_vapi_exit_c_points))
        lrp_vapi_exit_c_ent = -sum((c / lrp_vapi_exit_c_tot) * math.log2(c / lrp_vapi_exit_c_tot) for c in lrp_vapi_exit_c_hist if c > 0)
        return {
            "entity": "ExitCredential",
            "bins": lrp_vapi_exit_c_hist,
            "entropy": round(lrp_vapi_exit_c_ent, 4),
        }

    def filter_exit_credential_above_vapi(self, min_branch_cost: float = 24.5) -> List[LearningPathsValidationPipelineExitCredentialRecord]:
        """Return ExitCredential records in validation_pipeline where branch_cost_vapi >= threshold."""
        return [r for r in self._lrp_vapi_exit_c_registry.values() if r.branch_cost_vapi >= min_branch_cost]

    def export_exit_credential_snapshot_vapi(self) -> str:
        """Serialize ExitCredential validation_pipeline registry state as JSON snapshot."""
        lrp_vapi_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_vapi_stage,
                "branch_cost": r.branch_cost_vapi,
                "score": r.compute_exit_credential_score_vapi(),
            }
            for r in self._lrp_vapi_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "validation_pipeline", "entity": "ExitCredential", "rows": lrp_vapi_exit_c_rows}, indent=2)
