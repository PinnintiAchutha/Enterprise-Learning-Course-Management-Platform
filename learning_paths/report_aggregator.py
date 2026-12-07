"""Enterprise LMS Learning Paths: Analytical Report Aggregator.

Domain Code: LRP | Module: learning_paths.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_REPORT_AGGREGATOR_VERSION = "2.6.5"
LRP_REPORT_AGGREGATOR_SEED = 265
LRP_REPORT_AGGREGATOR_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_REPORT_AGGREGATOR_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsReportAggregatorDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.4
    branch_cost: float = 2.25
    completion_eta: float = 95.0
    skill_gain: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_report_aggregator_265"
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

class LearningPathsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Learning Paths (LRP)."""

    def __init__(self, capacity: int = 365):
        self.capacity = capacity
        self._learning_paths_report_aggregator_items: Dict[str, LearningPathsReportAggregatorDescriptor] = {}
        self._learning_paths_report_aggregator_events: List[str] = []

    def register_adaptive_node_lrp(self, item: LearningPathsReportAggregatorDescriptor) -> LearningPathsReportAggregatorDescriptor:
        """Register AdaptiveNode descriptor inside Learning Paths report_aggregator."""
        uid = item.learning_paths_uid
        self._learning_paths_report_aggregator_items[uid] = item
        self._learning_paths_report_aggregator_events.append(f"LRP:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_milestone_gate_lrp(self) -> Dict[str, Any]:
        """Summarize path_progress and branch_cost across registered MilestoneGate records."""
        items = list(self._learning_paths_report_aggregator_items.values())
        if not items:
            return {"domain": "learning_paths", "archetype": "report_aggregator", "count": 0, "path_progress_avg": 0.0}
        avg_m0 = sum(getattr(it, "path_progress", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "branch_cost", 0.0) for it in items) / len(items)
        return {
            "domain": "learning_paths",
            "archetype": "report_aggregator",
            "count": len(items),
            "path_progress_avg": round(avg_m0, 4),
            "branch_cost_avg": round(avg_m1, 4),
        }

@dataclass
class LearningPathsReportAggregatorAdaptiveNodeRecord:
    """Analytical Report Aggregator record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_reag_stage: str = "RECOMMENDED"
    path_progress_reag: float = 20.3
    lrp_reag_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "reag", "adaptive_node"])
    lrp_reag_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_reag(self, weight: float = 1.1) -> float:
        """Evaluate reag weighted path_progress score for AdaptiveNode."""
        lrp_reag_adapti_raw = (self.path_progress_reag * weight) + 4.3
        lrp_reag_adapti_clamped = max(16.0, min(165.0, lrp_reag_adapti_raw))
        return round(lrp_reag_adapti_clamped, 4)

    def validate_adaptive_node_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode report_aggregator invariants and path_progress bounds [16.0, 165.0]."""
        lrp_reag_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_reag_adapti_issues.append("LRP-reag-01: missing adaptive_node_id")
        if self.path_progress_reag < 16.0 or self.path_progress_reag > 165.0:
            lrp_reag_adapti_issues.append(f"LRP-reag-01: path_progress={self.path_progress_reag} outside [16.0, 165.0]")
        if self.learning_paths_reag_stage not in LRP_REPORT_AGGREGATOR_STATES:
            lrp_reag_adapti_issues.append(f"LRP-reag-01: invalid stage {self.learning_paths_reag_stage}")
        return len(lrp_reag_adapti_issues) == 0, lrp_reag_adapti_issues


class LearningPathsReportAggregatorAdaptiveNodeProcessor:
    """Analytical Report Aggregator processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 165
    LRP_ADAPTIVE_NODE_FACTOR = 1.1

    def __init__(self):
        self._lrp_reag_adapti_registry: Dict[str, LearningPathsReportAggregatorAdaptiveNodeRecord] = {}
        self._lrp_reag_adapti_audit: List[str] = []

    def upsert_adaptive_node_reag(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsReportAggregatorAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in report_aggregator."""
        lrp_reag_adapti_rec = LearningPathsReportAggregatorAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_reag_stage=stage,
            path_progress_reag=float(value),
        )
        self._lrp_reag_adapti_registry[rec_id] = lrp_reag_adapti_rec
        self._lrp_reag_adapti_audit.append(f"LRP:reag:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_reag_adapti_rec

    def smooth_adaptive_node_series(self, lrp_reag_adapti_series: List[float], alpha: float = 0.4) -> Dict[str, Any]:
        """Apply exponential smoothing over AdaptiveNode path_progress time series."""
        if not lrp_reag_adapti_series:
            return {"entity": "AdaptiveNode", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        lrp_reag_adapti_ema = lrp_reag_adapti_series[0] * self.LRP_ADAPTIVE_NODE_FACTOR
        lrp_reag_adapti_prev = lrp_reag_adapti_ema
        for lrp_reag_adapti_pt in lrp_reag_adapti_series[1:]:
            lrp_reag_adapti_prev = lrp_reag_adapti_ema
            lrp_reag_adapti_adj = (lrp_reag_adapti_pt * self.LRP_ADAPTIVE_NODE_FACTOR) + 4.3
            lrp_reag_adapti_ema = (alpha * lrp_reag_adapti_adj) + ((1.0 - alpha) * lrp_reag_adapti_ema)
        return {
            "entity": "AdaptiveNode",
            "metric": "path_progress",
            "ema": round(lrp_reag_adapti_ema, 4),
            "slope": round(lrp_reag_adapti_ema - lrp_reag_adapti_prev, 4),
        }

    def filter_adaptive_node_above_reag(self, min_path_progress: float = 16.0) -> List[LearningPathsReportAggregatorAdaptiveNodeRecord]:
        """Return AdaptiveNode records in report_aggregator where path_progress_reag >= threshold."""
        return [r for r in self._lrp_reag_adapti_registry.values() if r.path_progress_reag >= min_path_progress]

    def export_adaptive_node_snapshot_reag(self) -> str:
        """Serialize AdaptiveNode report_aggregator registry state as JSON snapshot."""
        lrp_reag_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_reag_stage,
                "path_progress": r.path_progress_reag,
                "score": r.compute_adaptive_node_score_reag(),
            }
            for r in self._lrp_reag_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "report_aggregator", "entity": "AdaptiveNode", "rows": lrp_reag_adapti_rows}, indent=2)

@dataclass
class LearningPathsReportAggregatorMilestoneGateRecord:
    """Analytical Report Aggregator record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_reag_stage: str = "STARTED"
    branch_cost_reag: float = 4.6
    lrp_reag_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "reag", "milestone_gate"])
    lrp_reag_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_reag(self, weight: float = 1.27) -> float:
        """Evaluate reag weighted branch_cost score for MilestoneGate."""
        lrp_reag_milest_raw = (self.branch_cost_reag * weight) + 2.6
        lrp_reag_milest_clamped = max(2.0, min(194.0, lrp_reag_milest_raw))
        return round(lrp_reag_milest_clamped, 4)

    def validate_milestone_gate_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate report_aggregator invariants and branch_cost bounds [2.0, 194.0]."""
        lrp_reag_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_reag_milest_issues.append("LRP-reag-02: missing milestone_gate_id")
        if self.branch_cost_reag < 2.0 or self.branch_cost_reag > 194.0:
            lrp_reag_milest_issues.append(f"LRP-reag-02: branch_cost={self.branch_cost_reag} outside [2.0, 194.0]")
        if self.learning_paths_reag_stage not in LRP_REPORT_AGGREGATOR_STATES:
            lrp_reag_milest_issues.append(f"LRP-reag-02: invalid stage {self.learning_paths_reag_stage}")
        return len(lrp_reag_milest_issues) == 0, lrp_reag_milest_issues


class LearningPathsReportAggregatorMilestoneGateProcessor:
    """Analytical Report Aggregator processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 194
    LRP_MILESTONE_GATE_FACTOR = 1.27

    def __init__(self):
        self._lrp_reag_milest_registry: Dict[str, LearningPathsReportAggregatorMilestoneGateRecord] = {}
        self._lrp_reag_milest_audit: List[str] = []

    def upsert_milestone_gate_reag(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsReportAggregatorMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in report_aggregator."""
        lrp_reag_milest_rec = LearningPathsReportAggregatorMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_reag_stage=stage,
            branch_cost_reag=float(value),
        )
        self._lrp_reag_milest_registry[rec_id] = lrp_reag_milest_rec
        self._lrp_reag_milest_audit.append(f"LRP:reag:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_reag_milest_rec

    def quantiles_milestone_gate_band(self, lrp_reag_milest_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MilestoneGate branch_cost."""
        if not lrp_reag_milest_values:
            return {"entity": "MilestoneGate", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_reag_milest_sorted = sorted(round(v * self.LRP_MILESTONE_GATE_FACTOR + 2.6, 4) for v in lrp_reag_milest_values)
        lrp_reag_milest_k = len(lrp_reag_milest_sorted) - 1
        lrp_reag_milest_p25 = lrp_reag_milest_sorted[int(0.25 * lrp_reag_milest_k)]
        lrp_reag_milest_p50 = lrp_reag_milest_sorted[int(0.50 * lrp_reag_milest_k)]
        lrp_reag_milest_p90 = lrp_reag_milest_sorted[int(0.90 * lrp_reag_milest_k)]
        return {
            "entity": "MilestoneGate",
            "metric": "branch_cost",
            "p25": lrp_reag_milest_p25,
            "p50": lrp_reag_milest_p50,
            "p90": lrp_reag_milest_p90,
        }

    def filter_milestone_gate_above_reag(self, min_branch_cost: float = 5.5) -> List[LearningPathsReportAggregatorMilestoneGateRecord]:
        """Return MilestoneGate records in report_aggregator where branch_cost_reag >= threshold."""
        return [r for r in self._lrp_reag_milest_registry.values() if r.branch_cost_reag >= min_branch_cost]

    def export_milestone_gate_snapshot_reag(self) -> str:
        """Serialize MilestoneGate report_aggregator registry state as JSON snapshot."""
        lrp_reag_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_reag_stage,
                "branch_cost": r.branch_cost_reag,
                "score": r.compute_milestone_gate_score_reag(),
            }
            for r in self._lrp_reag_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "report_aggregator", "entity": "MilestoneGate", "rows": lrp_reag_milest_rows}, indent=2)

@dataclass
class LearningPathsReportAggregatorStackableBadgeRecord:
    """Analytical Report Aggregator record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_reag_stage: str = "ADAPTED"
    completion_eta_reag: float = 13.9
    lrp_reag_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "reag", "stackable_badge"])
    lrp_reag_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_reag(self, weight: float = 1.44) -> float:
        """Evaluate reag weighted completion_eta score for StackableBadge."""
        lrp_reag_stacka_raw = (self.completion_eta_reag * weight) + 0.9
        lrp_reag_stacka_clamped = max(13.0, min(73.0, lrp_reag_stacka_raw))
        return round(lrp_reag_stacka_clamped, 4)

    def validate_stackable_badge_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge report_aggregator invariants and completion_eta bounds [13.0, 73.0]."""
        lrp_reag_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_reag_stacka_issues.append("LRP-reag-03: missing stackable_badge_id")
        if self.completion_eta_reag < 13.0 or self.completion_eta_reag > 73.0:
            lrp_reag_stacka_issues.append(f"LRP-reag-03: completion_eta={self.completion_eta_reag} outside [13.0, 73.0]")
        if self.learning_paths_reag_stage not in LRP_REPORT_AGGREGATOR_STATES:
            lrp_reag_stacka_issues.append(f"LRP-reag-03: invalid stage {self.learning_paths_reag_stage}")
        return len(lrp_reag_stacka_issues) == 0, lrp_reag_stacka_issues


class LearningPathsReportAggregatorStackableBadgeProcessor:
    """Analytical Report Aggregator processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 73
    LRP_STACKABLE_BADGE_FACTOR = 1.44

    def __init__(self):
        self._lrp_reag_stacka_registry: Dict[str, LearningPathsReportAggregatorStackableBadgeRecord] = {}
        self._lrp_reag_stacka_audit: List[str] = []

    def upsert_stackable_badge_reag(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsReportAggregatorStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in report_aggregator."""
        lrp_reag_stacka_rec = LearningPathsReportAggregatorStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_reag_stage=stage,
            completion_eta_reag=float(value),
        )
        self._lrp_reag_stacka_registry[rec_id] = lrp_reag_stacka_rec
        self._lrp_reag_stacka_audit.append(f"LRP:reag:StackableBadge:{rec_id}={value:.2f}")
        return lrp_reag_stacka_rec

    def audit_stackable_badge_drift(self, lrp_reag_stacka_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StackableBadge threshold drift and integrity digest."""
        lrp_reag_stacka_breaches = [x for x in lrp_reag_stacka_obs if x < 13.0 or x > 73.0]
        lrp_reag_stacka_digest_src = f"LRP:reag:StackableBadge:{len(lrp_reag_stacka_obs)}:{len(lrp_reag_stacka_breaches)}"
        lrp_reag_stacka_digest = hashlib.sha256(lrp_reag_stacka_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_reag_stacka_ratio = round(len(lrp_reag_stacka_breaches) / float(len(lrp_reag_stacka_obs)), 4) if lrp_reag_stacka_obs else 0.0
        return {
            "entity": "StackableBadge",
            "total": len(lrp_reag_stacka_obs),
            "breaches": len(lrp_reag_stacka_breaches),
            "breach_ratio": lrp_reag_stacka_ratio,
            "digest": lrp_reag_stacka_digest,
        }

    def filter_stackable_badge_above_reag(self, min_completion_eta: float = 20.0) -> List[LearningPathsReportAggregatorStackableBadgeRecord]:
        """Return StackableBadge records in report_aggregator where completion_eta_reag >= threshold."""
        return [r for r in self._lrp_reag_stacka_registry.values() if r.completion_eta_reag >= min_completion_eta]

    def export_stackable_badge_snapshot_reag(self) -> str:
        """Serialize StackableBadge report_aggregator registry state as JSON snapshot."""
        lrp_reag_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_reag_stage,
                "completion_eta": r.completion_eta_reag,
                "score": r.compute_stackable_badge_score_reag(),
            }
            for r in self._lrp_reag_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "report_aggregator", "entity": "StackableBadge", "rows": lrp_reag_stacka_rows}, indent=2)

@dataclass
class LearningPathsReportAggregatorBranchRuleRecord:
    """Analytical Report Aggregator record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_reag_stage: str = "COMPLETED"
    skill_gain_reag: float = 27.9
    lrp_reag_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "reag", "branch_rule"])
    lrp_reag_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_reag(self, weight: float = 1.61) -> float:
        """Evaluate reag weighted skill_gain score for BranchRule."""
        lrp_reag_branch_raw = (self.skill_gain_reag * weight) + 3.9
        lrp_reag_branch_clamped = max(24.0, min(102.0, lrp_reag_branch_raw))
        return round(lrp_reag_branch_clamped, 4)

    def validate_branch_rule_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule report_aggregator invariants and skill_gain bounds [24.0, 102.0]."""
        lrp_reag_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_reag_branch_issues.append("LRP-reag-04: missing branch_rule_id")
        if self.skill_gain_reag < 24.0 or self.skill_gain_reag > 102.0:
            lrp_reag_branch_issues.append(f"LRP-reag-04: skill_gain={self.skill_gain_reag} outside [24.0, 102.0]")
        if self.learning_paths_reag_stage not in LRP_REPORT_AGGREGATOR_STATES:
            lrp_reag_branch_issues.append(f"LRP-reag-04: invalid stage {self.learning_paths_reag_stage}")
        return len(lrp_reag_branch_issues) == 0, lrp_reag_branch_issues


class LearningPathsReportAggregatorBranchRuleProcessor:
    """Analytical Report Aggregator processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 102
    LRP_BRANCH_RULE_FACTOR = 1.61

    def __init__(self):
        self._lrp_reag_branch_registry: Dict[str, LearningPathsReportAggregatorBranchRuleRecord] = {}
        self._lrp_reag_branch_audit: List[str] = []

    def upsert_branch_rule_reag(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsReportAggregatorBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in report_aggregator."""
        lrp_reag_branch_rec = LearningPathsReportAggregatorBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_reag_stage=stage,
            skill_gain_reag=float(value),
        )
        self._lrp_reag_branch_registry[rec_id] = lrp_reag_branch_rec
        self._lrp_reag_branch_audit.append(f"LRP:reag:BranchRule:{rec_id}={value:.2f}")
        return lrp_reag_branch_rec

    def entropy_branch_rule_buckets(self, lrp_reag_branch_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for BranchRule."""
        if not lrp_reag_branch_points:
            return {"entity": "BranchRule", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        lrp_reag_branch_lo, lrp_reag_branch_hi = min(lrp_reag_branch_points), max(lrp_reag_branch_points)
        lrp_reag_branch_span = (lrp_reag_branch_hi - lrp_reag_branch_lo) or 1.0
        lrp_reag_branch_hist = [0] * bins
        for lrp_reag_branch_p in lrp_reag_branch_points:
            lrp_reag_branch_bi = min(bins - 1, int(((lrp_reag_branch_p - lrp_reag_branch_lo) / lrp_reag_branch_span) * bins))
            lrp_reag_branch_hist[lrp_reag_branch_bi] += 1
        lrp_reag_branch_tot = float(len(lrp_reag_branch_points))
        lrp_reag_branch_ent = -sum((c / lrp_reag_branch_tot) * math.log2(c / lrp_reag_branch_tot) for c in lrp_reag_branch_hist if c > 0)
        return {
            "entity": "BranchRule",
            "bins": lrp_reag_branch_hist,
            "entropy": round(lrp_reag_branch_ent, 4),
        }

    def filter_branch_rule_above_reag(self, min_skill_gain: float = 34.5) -> List[LearningPathsReportAggregatorBranchRuleRecord]:
        """Return BranchRule records in report_aggregator where skill_gain_reag >= threshold."""
        return [r for r in self._lrp_reag_branch_registry.values() if r.skill_gain_reag >= min_skill_gain]

    def export_branch_rule_snapshot_reag(self) -> str:
        """Serialize BranchRule report_aggregator registry state as JSON snapshot."""
        lrp_reag_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_reag_stage,
                "skill_gain": r.skill_gain_reag,
                "score": r.compute_branch_rule_score_reag(),
            }
            for r in self._lrp_reag_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "report_aggregator", "entity": "BranchRule", "rows": lrp_reag_branch_rows}, indent=2)

@dataclass
class LearningPathsReportAggregatorPacingPlanRecord:
    """Analytical Report Aggregator record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_reag_stage: str = "RECOMMENDED"
    path_progress_reag: float = 12.2
    lrp_reag_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "reag", "pacing_plan"])
    lrp_reag_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_reag(self, weight: float = 1.78) -> float:
        """Evaluate reag weighted path_progress score for PacingPlan."""
        lrp_reag_pacing_raw = (self.path_progress_reag * weight) + 2.2
        lrp_reag_pacing_clamped = max(10.0, min(131.0, lrp_reag_pacing_raw))
        return round(lrp_reag_pacing_clamped, 4)

    def validate_pacing_plan_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan report_aggregator invariants and path_progress bounds [10.0, 131.0]."""
        lrp_reag_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_reag_pacing_issues.append("LRP-reag-05: missing pacing_plan_id")
        if self.path_progress_reag < 10.0 or self.path_progress_reag > 131.0:
            lrp_reag_pacing_issues.append(f"LRP-reag-05: path_progress={self.path_progress_reag} outside [10.0, 131.0]")
        if self.learning_paths_reag_stage not in LRP_REPORT_AGGREGATOR_STATES:
            lrp_reag_pacing_issues.append(f"LRP-reag-05: invalid stage {self.learning_paths_reag_stage}")
        return len(lrp_reag_pacing_issues) == 0, lrp_reag_pacing_issues


class LearningPathsReportAggregatorPacingPlanProcessor:
    """Analytical Report Aggregator processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 131
    LRP_PACING_PLAN_FACTOR = 1.78

    def __init__(self):
        self._lrp_reag_pacing_registry: Dict[str, LearningPathsReportAggregatorPacingPlanRecord] = {}
        self._lrp_reag_pacing_audit: List[str] = []

    def upsert_pacing_plan_reag(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsReportAggregatorPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in report_aggregator."""
        lrp_reag_pacing_rec = LearningPathsReportAggregatorPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_reag_stage=stage,
            path_progress_reag=float(value),
        )
        self._lrp_reag_pacing_registry[rec_id] = lrp_reag_pacing_rec
        self._lrp_reag_pacing_audit.append(f"LRP:reag:PacingPlan:{rec_id}={value:.2f}")
        return lrp_reag_pacing_rec

    def evaluate_pacing_plan_cohort(self, lrp_reag_pacing_samples: List[float]) -> Dict[str, Any]:
        """Compute PacingPlan cohort dispersion and z-score outlier count."""
        if not lrp_reag_pacing_samples:
            return {"entity": "PacingPlan", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_reag_pacing_scaled = [round((v * self.LRP_PACING_PLAN_FACTOR) + 2.2, 4) for v in lrp_reag_pacing_samples]
        lrp_reag_pacing_n = len(lrp_reag_pacing_scaled)
        lrp_reag_pacing_mean = sum(lrp_reag_pacing_scaled) / float(lrp_reag_pacing_n)
        lrp_reag_pacing_var = sum((x - lrp_reag_pacing_mean) ** 2 for x in lrp_reag_pacing_scaled) / float(lrp_reag_pacing_n)
        lrp_reag_pacing_std = math.sqrt(lrp_reag_pacing_var) or 1e-6
        lrp_reag_pacing_outliers = sum(1 for x in lrp_reag_pacing_scaled if abs(x - lrp_reag_pacing_mean) > 2.0 * lrp_reag_pacing_std)
        return {
            "entity": "PacingPlan",
            "metric": "path_progress",
            "count": lrp_reag_pacing_n,
            "mean": round(lrp_reag_pacing_mean, 4),
            "std_dev": round(lrp_reag_pacing_std, 4),
            "outliers": lrp_reag_pacing_outliers,
        }

    def filter_pacing_plan_above_reag(self, min_path_progress: float = 24.0) -> List[LearningPathsReportAggregatorPacingPlanRecord]:
        """Return PacingPlan records in report_aggregator where path_progress_reag >= threshold."""
        return [r for r in self._lrp_reag_pacing_registry.values() if r.path_progress_reag >= min_path_progress]

    def export_pacing_plan_snapshot_reag(self) -> str:
        """Serialize PacingPlan report_aggregator registry state as JSON snapshot."""
        lrp_reag_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_reag_stage,
                "path_progress": r.path_progress_reag,
                "score": r.compute_pacing_plan_score_reag(),
            }
            for r in self._lrp_reag_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "report_aggregator", "entity": "PacingPlan", "rows": lrp_reag_pacing_rows}, indent=2)

@dataclass
class LearningPathsReportAggregatorExitCredentialRecord:
    """Analytical Report Aggregator record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_reag_stage: str = "STARTED"
    branch_cost_reag: float = 21.5
    lrp_reag_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "reag", "exit_credential"])
    lrp_reag_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_reag(self, weight: float = 1.1) -> float:
        """Evaluate reag weighted branch_cost score for ExitCredential."""
        lrp_reag_exit_c_raw = (self.branch_cost_reag * weight) + 0.5
        lrp_reag_exit_c_clamped = max(21.0, min(160.0, lrp_reag_exit_c_raw))
        return round(lrp_reag_exit_c_clamped, 4)

    def validate_exit_credential_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential report_aggregator invariants and branch_cost bounds [21.0, 160.0]."""
        lrp_reag_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_reag_exit_c_issues.append("LRP-reag-06: missing exit_credential_id")
        if self.branch_cost_reag < 21.0 or self.branch_cost_reag > 160.0:
            lrp_reag_exit_c_issues.append(f"LRP-reag-06: branch_cost={self.branch_cost_reag} outside [21.0, 160.0]")
        if self.learning_paths_reag_stage not in LRP_REPORT_AGGREGATOR_STATES:
            lrp_reag_exit_c_issues.append(f"LRP-reag-06: invalid stage {self.learning_paths_reag_stage}")
        return len(lrp_reag_exit_c_issues) == 0, lrp_reag_exit_c_issues


class LearningPathsReportAggregatorExitCredentialProcessor:
    """Analytical Report Aggregator processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 160
    LRP_EXIT_CREDENTIAL_FACTOR = 1.1

    def __init__(self):
        self._lrp_reag_exit_c_registry: Dict[str, LearningPathsReportAggregatorExitCredentialRecord] = {}
        self._lrp_reag_exit_c_audit: List[str] = []

    def upsert_exit_credential_reag(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsReportAggregatorExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in report_aggregator."""
        lrp_reag_exit_c_rec = LearningPathsReportAggregatorExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_reag_stage=stage,
            branch_cost_reag=float(value),
        )
        self._lrp_reag_exit_c_registry[rec_id] = lrp_reag_exit_c_rec
        self._lrp_reag_exit_c_audit.append(f"LRP:reag:ExitCredential:{rec_id}={value:.2f}")
        return lrp_reag_exit_c_rec

    def smooth_exit_credential_series(self, lrp_reag_exit_c_series: List[float], alpha: float = 0.45) -> Dict[str, Any]:
        """Apply exponential smoothing over ExitCredential branch_cost time series."""
        if not lrp_reag_exit_c_series:
            return {"entity": "ExitCredential", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        lrp_reag_exit_c_ema = lrp_reag_exit_c_series[0] * self.LRP_EXIT_CREDENTIAL_FACTOR
        lrp_reag_exit_c_prev = lrp_reag_exit_c_ema
        for lrp_reag_exit_c_pt in lrp_reag_exit_c_series[1:]:
            lrp_reag_exit_c_prev = lrp_reag_exit_c_ema
            lrp_reag_exit_c_adj = (lrp_reag_exit_c_pt * self.LRP_EXIT_CREDENTIAL_FACTOR) + 0.5
            lrp_reag_exit_c_ema = (alpha * lrp_reag_exit_c_adj) + ((1.0 - alpha) * lrp_reag_exit_c_ema)
        return {
            "entity": "ExitCredential",
            "metric": "branch_cost",
            "ema": round(lrp_reag_exit_c_ema, 4),
            "slope": round(lrp_reag_exit_c_ema - lrp_reag_exit_c_prev, 4),
        }

    def filter_exit_credential_above_reag(self, min_branch_cost: float = 38.5) -> List[LearningPathsReportAggregatorExitCredentialRecord]:
        """Return ExitCredential records in report_aggregator where branch_cost_reag >= threshold."""
        return [r for r in self._lrp_reag_exit_c_registry.values() if r.branch_cost_reag >= min_branch_cost]

    def export_exit_credential_snapshot_reag(self) -> str:
        """Serialize ExitCredential report_aggregator registry state as JSON snapshot."""
        lrp_reag_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_reag_stage,
                "branch_cost": r.branch_cost_reag,
                "score": r.compute_exit_credential_score_reag(),
            }
            for r in self._lrp_reag_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "report_aggregator", "entity": "ExitCredential", "rows": lrp_reag_exit_c_rows}, indent=2)
