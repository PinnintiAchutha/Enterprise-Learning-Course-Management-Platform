"""Enterprise LMS Learning Paths: Business Intelligence Data Connector.

Domain Code: LRP | Module: learning_paths.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_BI_CONNECTOR_VERSION = "2.6.9"
LRP_BI_CONNECTOR_SEED = 349
LRP_BI_CONNECTOR_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_BI_CONNECTOR_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsBiConnectorDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.74
    branch_cost: float = 1.95
    completion_eta: float = 89.0
    skill_gain: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_bi_connector_349"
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

class LearningPathsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Learning Paths (LRP)."""

    def __init__(self, capacity: int = 449):
        self.capacity = capacity
        self._learning_paths_bi_connector_items: Dict[str, LearningPathsBiConnectorDescriptor] = {}
        self._learning_paths_bi_connector_events: List[str] = []

    def register_adaptive_node_lrp(self, item: LearningPathsBiConnectorDescriptor) -> LearningPathsBiConnectorDescriptor:
        """Register AdaptiveNode descriptor inside Learning Paths bi_connector."""
        uid = item.learning_paths_uid
        self._learning_paths_bi_connector_items[uid] = item
        self._learning_paths_bi_connector_events.append(f"LRP:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_milestone_gate_lrp(self) -> Dict[str, Any]:
        """Summarize path_progress and branch_cost across registered MilestoneGate records."""
        items = list(self._learning_paths_bi_connector_items.values())
        if not items:
            return {"domain": "learning_paths", "archetype": "bi_connector", "count": 0, "path_progress_avg": 0.0}
        avg_m0 = sum(getattr(it, "path_progress", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "branch_cost", 0.0) for it in items) / len(items)
        return {
            "domain": "learning_paths",
            "archetype": "bi_connector",
            "count": len(items),
            "path_progress_avg": round(avg_m0, 4),
            "branch_cost_avg": round(avg_m1, 4),
        }

@dataclass
class LearningPathsBiConnectorAdaptiveNodeRecord:
    """Business Intelligence Data Connector record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_bico_stage: str = "RECOMMENDED"
    path_progress_bico: float = 26.3
    lrp_bico_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "bico", "adaptive_node"])
    lrp_bico_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_bico(self, weight: float = 1.09) -> float:
        """Evaluate bico weighted path_progress score for AdaptiveNode."""
        lrp_bico_adapti_raw = (self.path_progress_bico * weight) + 1.3
        lrp_bico_adapti_clamped = max(25.0, min(99.0, lrp_bico_adapti_raw))
        return round(lrp_bico_adapti_clamped, 4)

    def validate_adaptive_node_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode bi_connector invariants and path_progress bounds [25.0, 99.0]."""
        lrp_bico_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_bico_adapti_issues.append("LRP-bico-01: missing adaptive_node_id")
        if self.path_progress_bico < 25.0 or self.path_progress_bico > 99.0:
            lrp_bico_adapti_issues.append(f"LRP-bico-01: path_progress={self.path_progress_bico} outside [25.0, 99.0]")
        if self.learning_paths_bico_stage not in LRP_BI_CONNECTOR_STATES:
            lrp_bico_adapti_issues.append(f"LRP-bico-01: invalid stage {self.learning_paths_bico_stage}")
        return len(lrp_bico_adapti_issues) == 0, lrp_bico_adapti_issues


class LearningPathsBiConnectorAdaptiveNodeProcessor:
    """Business Intelligence Data Connector processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 99
    LRP_ADAPTIVE_NODE_FACTOR = 1.09

    def __init__(self):
        self._lrp_bico_adapti_registry: Dict[str, LearningPathsBiConnectorAdaptiveNodeRecord] = {}
        self._lrp_bico_adapti_audit: List[str] = []

    def upsert_adaptive_node_bico(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsBiConnectorAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in bi_connector."""
        lrp_bico_adapti_rec = LearningPathsBiConnectorAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_bico_stage=stage,
            path_progress_bico=float(value),
        )
        self._lrp_bico_adapti_registry[rec_id] = lrp_bico_adapti_rec
        self._lrp_bico_adapti_audit.append(f"LRP:bico:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_bico_adapti_rec

    def audit_adaptive_node_drift(self, lrp_bico_adapti_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AdaptiveNode threshold drift and integrity digest."""
        lrp_bico_adapti_breaches = [x for x in lrp_bico_adapti_obs if x < 25.0 or x > 99.0]
        lrp_bico_adapti_digest_src = f"LRP:bico:AdaptiveNode:{len(lrp_bico_adapti_obs)}:{len(lrp_bico_adapti_breaches)}"
        lrp_bico_adapti_digest = hashlib.sha256(lrp_bico_adapti_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_bico_adapti_ratio = round(len(lrp_bico_adapti_breaches) / float(len(lrp_bico_adapti_obs)), 4) if lrp_bico_adapti_obs else 0.0
        return {
            "entity": "AdaptiveNode",
            "total": len(lrp_bico_adapti_obs),
            "breaches": len(lrp_bico_adapti_breaches),
            "breach_ratio": lrp_bico_adapti_ratio,
            "digest": lrp_bico_adapti_digest,
        }

    def filter_adaptive_node_above_bico(self, min_path_progress: float = 25.0) -> List[LearningPathsBiConnectorAdaptiveNodeRecord]:
        """Return AdaptiveNode records in bi_connector where path_progress_bico >= threshold."""
        return [r for r in self._lrp_bico_adapti_registry.values() if r.path_progress_bico >= min_path_progress]

    def export_adaptive_node_snapshot_bico(self) -> str:
        """Serialize AdaptiveNode bi_connector registry state as JSON snapshot."""
        lrp_bico_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_bico_stage,
                "path_progress": r.path_progress_bico,
                "score": r.compute_adaptive_node_score_bico(),
            }
            for r in self._lrp_bico_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "bi_connector", "entity": "AdaptiveNode", "rows": lrp_bico_adapti_rows}, indent=2)

@dataclass
class LearningPathsBiConnectorMilestoneGateRecord:
    """Business Intelligence Data Connector record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_bico_stage: str = "STARTED"
    branch_cost_bico: float = 14.3
    lrp_bico_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "bico", "milestone_gate"])
    lrp_bico_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_bico(self, weight: float = 1.26) -> float:
        """Evaluate bico weighted branch_cost score for MilestoneGate."""
        lrp_bico_milest_raw = (self.branch_cost_bico * weight) + 3.3
        lrp_bico_milest_clamped = max(11.0, min(128.0, lrp_bico_milest_raw))
        return round(lrp_bico_milest_clamped, 4)

    def validate_milestone_gate_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate bi_connector invariants and branch_cost bounds [11.0, 128.0]."""
        lrp_bico_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_bico_milest_issues.append("LRP-bico-02: missing milestone_gate_id")
        if self.branch_cost_bico < 11.0 or self.branch_cost_bico > 128.0:
            lrp_bico_milest_issues.append(f"LRP-bico-02: branch_cost={self.branch_cost_bico} outside [11.0, 128.0]")
        if self.learning_paths_bico_stage not in LRP_BI_CONNECTOR_STATES:
            lrp_bico_milest_issues.append(f"LRP-bico-02: invalid stage {self.learning_paths_bico_stage}")
        return len(lrp_bico_milest_issues) == 0, lrp_bico_milest_issues


class LearningPathsBiConnectorMilestoneGateProcessor:
    """Business Intelligence Data Connector processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 128
    LRP_MILESTONE_GATE_FACTOR = 1.26

    def __init__(self):
        self._lrp_bico_milest_registry: Dict[str, LearningPathsBiConnectorMilestoneGateRecord] = {}
        self._lrp_bico_milest_audit: List[str] = []

    def upsert_milestone_gate_bico(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsBiConnectorMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in bi_connector."""
        lrp_bico_milest_rec = LearningPathsBiConnectorMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_bico_stage=stage,
            branch_cost_bico=float(value),
        )
        self._lrp_bico_milest_registry[rec_id] = lrp_bico_milest_rec
        self._lrp_bico_milest_audit.append(f"LRP:bico:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_bico_milest_rec

    def entropy_milestone_gate_buckets(self, lrp_bico_milest_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MilestoneGate."""
        if not lrp_bico_milest_points:
            return {"entity": "MilestoneGate", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        lrp_bico_milest_lo, lrp_bico_milest_hi = min(lrp_bico_milest_points), max(lrp_bico_milest_points)
        lrp_bico_milest_span = (lrp_bico_milest_hi - lrp_bico_milest_lo) or 1.0
        lrp_bico_milest_hist = [0] * bins
        for lrp_bico_milest_p in lrp_bico_milest_points:
            lrp_bico_milest_bi = min(bins - 1, int(((lrp_bico_milest_p - lrp_bico_milest_lo) / lrp_bico_milest_span) * bins))
            lrp_bico_milest_hist[lrp_bico_milest_bi] += 1
        lrp_bico_milest_tot = float(len(lrp_bico_milest_points))
        lrp_bico_milest_ent = -sum((c / lrp_bico_milest_tot) * math.log2(c / lrp_bico_milest_tot) for c in lrp_bico_milest_hist if c > 0)
        return {
            "entity": "MilestoneGate",
            "bins": lrp_bico_milest_hist,
            "entropy": round(lrp_bico_milest_ent, 4),
        }

    def filter_milestone_gate_above_bico(self, min_branch_cost: float = 14.5) -> List[LearningPathsBiConnectorMilestoneGateRecord]:
        """Return MilestoneGate records in bi_connector where branch_cost_bico >= threshold."""
        return [r for r in self._lrp_bico_milest_registry.values() if r.branch_cost_bico >= min_branch_cost]

    def export_milestone_gate_snapshot_bico(self) -> str:
        """Serialize MilestoneGate bi_connector registry state as JSON snapshot."""
        lrp_bico_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_bico_stage,
                "branch_cost": r.branch_cost_bico,
                "score": r.compute_milestone_gate_score_bico(),
            }
            for r in self._lrp_bico_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "bi_connector", "entity": "MilestoneGate", "rows": lrp_bico_milest_rows}, indent=2)

@dataclass
class LearningPathsBiConnectorStackableBadgeRecord:
    """Business Intelligence Data Connector record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_bico_stage: str = "ADAPTED"
    completion_eta_bico: float = 22.6
    lrp_bico_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "bico", "stackable_badge"])
    lrp_bico_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_bico(self, weight: float = 1.43) -> float:
        """Evaluate bico weighted completion_eta score for StackableBadge."""
        lrp_bico_stacka_raw = (self.completion_eta_bico * weight) + 0.6
        lrp_bico_stacka_clamped = max(22.0, min(157.0, lrp_bico_stacka_raw))
        return round(lrp_bico_stacka_clamped, 4)

    def validate_stackable_badge_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge bi_connector invariants and completion_eta bounds [22.0, 157.0]."""
        lrp_bico_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_bico_stacka_issues.append("LRP-bico-03: missing stackable_badge_id")
        if self.completion_eta_bico < 22.0 or self.completion_eta_bico > 157.0:
            lrp_bico_stacka_issues.append(f"LRP-bico-03: completion_eta={self.completion_eta_bico} outside [22.0, 157.0]")
        if self.learning_paths_bico_stage not in LRP_BI_CONNECTOR_STATES:
            lrp_bico_stacka_issues.append(f"LRP-bico-03: invalid stage {self.learning_paths_bico_stage}")
        return len(lrp_bico_stacka_issues) == 0, lrp_bico_stacka_issues


class LearningPathsBiConnectorStackableBadgeProcessor:
    """Business Intelligence Data Connector processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 157
    LRP_STACKABLE_BADGE_FACTOR = 1.43

    def __init__(self):
        self._lrp_bico_stacka_registry: Dict[str, LearningPathsBiConnectorStackableBadgeRecord] = {}
        self._lrp_bico_stacka_audit: List[str] = []

    def upsert_stackable_badge_bico(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsBiConnectorStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in bi_connector."""
        lrp_bico_stacka_rec = LearningPathsBiConnectorStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_bico_stage=stage,
            completion_eta_bico=float(value),
        )
        self._lrp_bico_stacka_registry[rec_id] = lrp_bico_stacka_rec
        self._lrp_bico_stacka_audit.append(f"LRP:bico:StackableBadge:{rec_id}={value:.2f}")
        return lrp_bico_stacka_rec

    def evaluate_stackable_badge_cohort(self, lrp_bico_stacka_samples: List[float]) -> Dict[str, Any]:
        """Compute StackableBadge cohort dispersion and z-score outlier count."""
        if not lrp_bico_stacka_samples:
            return {"entity": "StackableBadge", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_bico_stacka_scaled = [round((v * self.LRP_STACKABLE_BADGE_FACTOR) + 0.6, 4) for v in lrp_bico_stacka_samples]
        lrp_bico_stacka_n = len(lrp_bico_stacka_scaled)
        lrp_bico_stacka_mean = sum(lrp_bico_stacka_scaled) / float(lrp_bico_stacka_n)
        lrp_bico_stacka_var = sum((x - lrp_bico_stacka_mean) ** 2 for x in lrp_bico_stacka_scaled) / float(lrp_bico_stacka_n)
        lrp_bico_stacka_std = math.sqrt(lrp_bico_stacka_var) or 1e-6
        lrp_bico_stacka_outliers = sum(1 for x in lrp_bico_stacka_scaled if abs(x - lrp_bico_stacka_mean) > 2.0 * lrp_bico_stacka_std)
        return {
            "entity": "StackableBadge",
            "metric": "completion_eta",
            "count": lrp_bico_stacka_n,
            "mean": round(lrp_bico_stacka_mean, 4),
            "std_dev": round(lrp_bico_stacka_std, 4),
            "outliers": lrp_bico_stacka_outliers,
        }

    def filter_stackable_badge_above_bico(self, min_completion_eta: float = 29.0) -> List[LearningPathsBiConnectorStackableBadgeRecord]:
        """Return StackableBadge records in bi_connector where completion_eta_bico >= threshold."""
        return [r for r in self._lrp_bico_stacka_registry.values() if r.completion_eta_bico >= min_completion_eta]

    def export_stackable_badge_snapshot_bico(self) -> str:
        """Serialize StackableBadge bi_connector registry state as JSON snapshot."""
        lrp_bico_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_bico_stage,
                "completion_eta": r.completion_eta_bico,
                "score": r.compute_stackable_badge_score_bico(),
            }
            for r in self._lrp_bico_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "bi_connector", "entity": "StackableBadge", "rows": lrp_bico_stacka_rows}, indent=2)

@dataclass
class LearningPathsBiConnectorBranchRuleRecord:
    """Business Intelligence Data Connector record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_bico_stage: str = "COMPLETED"
    skill_gain_bico: float = 10.6
    lrp_bico_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "bico", "branch_rule"])
    lrp_bico_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_bico(self, weight: float = 1.6) -> float:
        """Evaluate bico weighted skill_gain score for BranchRule."""
        lrp_bico_branch_raw = (self.skill_gain_bico * weight) + 2.6
        lrp_bico_branch_clamped = max(8.0, min(186.0, lrp_bico_branch_raw))
        return round(lrp_bico_branch_clamped, 4)

    def validate_branch_rule_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule bi_connector invariants and skill_gain bounds [8.0, 186.0]."""
        lrp_bico_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_bico_branch_issues.append("LRP-bico-04: missing branch_rule_id")
        if self.skill_gain_bico < 8.0 or self.skill_gain_bico > 186.0:
            lrp_bico_branch_issues.append(f"LRP-bico-04: skill_gain={self.skill_gain_bico} outside [8.0, 186.0]")
        if self.learning_paths_bico_stage not in LRP_BI_CONNECTOR_STATES:
            lrp_bico_branch_issues.append(f"LRP-bico-04: invalid stage {self.learning_paths_bico_stage}")
        return len(lrp_bico_branch_issues) == 0, lrp_bico_branch_issues


class LearningPathsBiConnectorBranchRuleProcessor:
    """Business Intelligence Data Connector processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 186
    LRP_BRANCH_RULE_FACTOR = 1.6

    def __init__(self):
        self._lrp_bico_branch_registry: Dict[str, LearningPathsBiConnectorBranchRuleRecord] = {}
        self._lrp_bico_branch_audit: List[str] = []

    def upsert_branch_rule_bico(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsBiConnectorBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in bi_connector."""
        lrp_bico_branch_rec = LearningPathsBiConnectorBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_bico_stage=stage,
            skill_gain_bico=float(value),
        )
        self._lrp_bico_branch_registry[rec_id] = lrp_bico_branch_rec
        self._lrp_bico_branch_audit.append(f"LRP:bico:BranchRule:{rec_id}={value:.2f}")
        return lrp_bico_branch_rec

    def smooth_branch_rule_series(self, lrp_bico_branch_series: List[float], alpha: float = 0.67) -> Dict[str, Any]:
        """Apply exponential smoothing over BranchRule skill_gain time series."""
        if not lrp_bico_branch_series:
            return {"entity": "BranchRule", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        lrp_bico_branch_ema = lrp_bico_branch_series[0] * self.LRP_BRANCH_RULE_FACTOR
        lrp_bico_branch_prev = lrp_bico_branch_ema
        for lrp_bico_branch_pt in lrp_bico_branch_series[1:]:
            lrp_bico_branch_prev = lrp_bico_branch_ema
            lrp_bico_branch_adj = (lrp_bico_branch_pt * self.LRP_BRANCH_RULE_FACTOR) + 2.6
            lrp_bico_branch_ema = (alpha * lrp_bico_branch_adj) + ((1.0 - alpha) * lrp_bico_branch_ema)
        return {
            "entity": "BranchRule",
            "metric": "skill_gain",
            "ema": round(lrp_bico_branch_ema, 4),
            "slope": round(lrp_bico_branch_ema - lrp_bico_branch_prev, 4),
        }

    def filter_branch_rule_above_bico(self, min_skill_gain: float = 18.5) -> List[LearningPathsBiConnectorBranchRuleRecord]:
        """Return BranchRule records in bi_connector where skill_gain_bico >= threshold."""
        return [r for r in self._lrp_bico_branch_registry.values() if r.skill_gain_bico >= min_skill_gain]

    def export_branch_rule_snapshot_bico(self) -> str:
        """Serialize BranchRule bi_connector registry state as JSON snapshot."""
        lrp_bico_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_bico_stage,
                "skill_gain": r.skill_gain_bico,
                "score": r.compute_branch_rule_score_bico(),
            }
            for r in self._lrp_bico_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "bi_connector", "entity": "BranchRule", "rows": lrp_bico_branch_rows}, indent=2)

@dataclass
class LearningPathsBiConnectorPacingPlanRecord:
    """Business Intelligence Data Connector record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_bico_stage: str = "RECOMMENDED"
    path_progress_bico: float = 23.6
    lrp_bico_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "bico", "pacing_plan"])
    lrp_bico_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_bico(self, weight: float = 1.77) -> float:
        """Evaluate bico weighted path_progress score for PacingPlan."""
        lrp_bico_pacing_raw = (self.path_progress_bico * weight) + 4.6
        lrp_bico_pacing_clamped = max(19.0, min(65.0, lrp_bico_pacing_raw))
        return round(lrp_bico_pacing_clamped, 4)

    def validate_pacing_plan_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan bi_connector invariants and path_progress bounds [19.0, 65.0]."""
        lrp_bico_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_bico_pacing_issues.append("LRP-bico-05: missing pacing_plan_id")
        if self.path_progress_bico < 19.0 or self.path_progress_bico > 65.0:
            lrp_bico_pacing_issues.append(f"LRP-bico-05: path_progress={self.path_progress_bico} outside [19.0, 65.0]")
        if self.learning_paths_bico_stage not in LRP_BI_CONNECTOR_STATES:
            lrp_bico_pacing_issues.append(f"LRP-bico-05: invalid stage {self.learning_paths_bico_stage}")
        return len(lrp_bico_pacing_issues) == 0, lrp_bico_pacing_issues


class LearningPathsBiConnectorPacingPlanProcessor:
    """Business Intelligence Data Connector processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 65
    LRP_PACING_PLAN_FACTOR = 1.77

    def __init__(self):
        self._lrp_bico_pacing_registry: Dict[str, LearningPathsBiConnectorPacingPlanRecord] = {}
        self._lrp_bico_pacing_audit: List[str] = []

    def upsert_pacing_plan_bico(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsBiConnectorPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in bi_connector."""
        lrp_bico_pacing_rec = LearningPathsBiConnectorPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_bico_stage=stage,
            path_progress_bico=float(value),
        )
        self._lrp_bico_pacing_registry[rec_id] = lrp_bico_pacing_rec
        self._lrp_bico_pacing_audit.append(f"LRP:bico:PacingPlan:{rec_id}={value:.2f}")
        return lrp_bico_pacing_rec

    def quantiles_pacing_plan_band(self, lrp_bico_pacing_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PacingPlan path_progress."""
        if not lrp_bico_pacing_values:
            return {"entity": "PacingPlan", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_bico_pacing_sorted = sorted(round(v * self.LRP_PACING_PLAN_FACTOR + 4.6, 4) for v in lrp_bico_pacing_values)
        lrp_bico_pacing_k = len(lrp_bico_pacing_sorted) - 1
        lrp_bico_pacing_p25 = lrp_bico_pacing_sorted[int(0.25 * lrp_bico_pacing_k)]
        lrp_bico_pacing_p50 = lrp_bico_pacing_sorted[int(0.50 * lrp_bico_pacing_k)]
        lrp_bico_pacing_p90 = lrp_bico_pacing_sorted[int(0.90 * lrp_bico_pacing_k)]
        return {
            "entity": "PacingPlan",
            "metric": "path_progress",
            "p25": lrp_bico_pacing_p25,
            "p50": lrp_bico_pacing_p50,
            "p90": lrp_bico_pacing_p90,
        }

    def filter_pacing_plan_above_bico(self, min_path_progress: float = 33.0) -> List[LearningPathsBiConnectorPacingPlanRecord]:
        """Return PacingPlan records in bi_connector where path_progress_bico >= threshold."""
        return [r for r in self._lrp_bico_pacing_registry.values() if r.path_progress_bico >= min_path_progress]

    def export_pacing_plan_snapshot_bico(self) -> str:
        """Serialize PacingPlan bi_connector registry state as JSON snapshot."""
        lrp_bico_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_bico_stage,
                "path_progress": r.path_progress_bico,
                "score": r.compute_pacing_plan_score_bico(),
            }
            for r in self._lrp_bico_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "bi_connector", "entity": "PacingPlan", "rows": lrp_bico_pacing_rows}, indent=2)

@dataclass
class LearningPathsBiConnectorExitCredentialRecord:
    """Business Intelligence Data Connector record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_bico_stage: str = "STARTED"
    branch_cost_bico: float = 6.9
    lrp_bico_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "bico", "exit_credential"])
    lrp_bico_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_bico(self, weight: float = 1.09) -> float:
        """Evaluate bico weighted branch_cost score for ExitCredential."""
        lrp_bico_exit_c_raw = (self.branch_cost_bico * weight) + 1.9
        lrp_bico_exit_c_clamped = max(5.0, min(94.0, lrp_bico_exit_c_raw))
        return round(lrp_bico_exit_c_clamped, 4)

    def validate_exit_credential_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential bi_connector invariants and branch_cost bounds [5.0, 94.0]."""
        lrp_bico_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_bico_exit_c_issues.append("LRP-bico-06: missing exit_credential_id")
        if self.branch_cost_bico < 5.0 or self.branch_cost_bico > 94.0:
            lrp_bico_exit_c_issues.append(f"LRP-bico-06: branch_cost={self.branch_cost_bico} outside [5.0, 94.0]")
        if self.learning_paths_bico_stage not in LRP_BI_CONNECTOR_STATES:
            lrp_bico_exit_c_issues.append(f"LRP-bico-06: invalid stage {self.learning_paths_bico_stage}")
        return len(lrp_bico_exit_c_issues) == 0, lrp_bico_exit_c_issues


class LearningPathsBiConnectorExitCredentialProcessor:
    """Business Intelligence Data Connector processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 94
    LRP_EXIT_CREDENTIAL_FACTOR = 1.09

    def __init__(self):
        self._lrp_bico_exit_c_registry: Dict[str, LearningPathsBiConnectorExitCredentialRecord] = {}
        self._lrp_bico_exit_c_audit: List[str] = []

    def upsert_exit_credential_bico(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsBiConnectorExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in bi_connector."""
        lrp_bico_exit_c_rec = LearningPathsBiConnectorExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_bico_stage=stage,
            branch_cost_bico=float(value),
        )
        self._lrp_bico_exit_c_registry[rec_id] = lrp_bico_exit_c_rec
        self._lrp_bico_exit_c_audit.append(f"LRP:bico:ExitCredential:{rec_id}={value:.2f}")
        return lrp_bico_exit_c_rec

    def audit_exit_credential_drift(self, lrp_bico_exit_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExitCredential threshold drift and integrity digest."""
        lrp_bico_exit_c_breaches = [x for x in lrp_bico_exit_c_obs if x < 5.0 or x > 94.0]
        lrp_bico_exit_c_digest_src = f"LRP:bico:ExitCredential:{len(lrp_bico_exit_c_obs)}:{len(lrp_bico_exit_c_breaches)}"
        lrp_bico_exit_c_digest = hashlib.sha256(lrp_bico_exit_c_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_bico_exit_c_ratio = round(len(lrp_bico_exit_c_breaches) / float(len(lrp_bico_exit_c_obs)), 4) if lrp_bico_exit_c_obs else 0.0
        return {
            "entity": "ExitCredential",
            "total": len(lrp_bico_exit_c_obs),
            "breaches": len(lrp_bico_exit_c_breaches),
            "breach_ratio": lrp_bico_exit_c_ratio,
            "digest": lrp_bico_exit_c_digest,
        }

    def filter_exit_credential_above_bico(self, min_branch_cost: float = 22.5) -> List[LearningPathsBiConnectorExitCredentialRecord]:
        """Return ExitCredential records in bi_connector where branch_cost_bico >= threshold."""
        return [r for r in self._lrp_bico_exit_c_registry.values() if r.branch_cost_bico >= min_branch_cost]

    def export_exit_credential_snapshot_bico(self) -> str:
        """Serialize ExitCredential bi_connector registry state as JSON snapshot."""
        lrp_bico_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_bico_stage,
                "branch_cost": r.branch_cost_bico,
                "score": r.compute_exit_credential_score_bico(),
            }
            for r in self._lrp_bico_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "bi_connector", "entity": "ExitCredential", "rows": lrp_bico_exit_c_rows}, indent=2)
