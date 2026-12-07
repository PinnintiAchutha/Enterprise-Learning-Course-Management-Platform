"""Enterprise LMS Learning Paths: Alert & Notification Dispatcher.

Domain Code: LRP | Module: learning_paths.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
LRP_NOTIFICATION_DISPATCHER_SEED = 342
LRP_NOTIFICATION_DISPATCHER_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_NOTIFICATION_DISPATCHER_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsNotificationDispatcherDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.67
    branch_cost: float = 1.6
    completion_eta: float = 82.0
    skill_gain: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_notification_dispatcher_342"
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

class LearningPathsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Learning Paths (LRP)."""

    def __init__(self, capacity: int = 442):
        self.capacity = capacity
        self._learning_paths_notification_dispatcher_items: Dict[str, LearningPathsNotificationDispatcherDescriptor] = {}
        self._learning_paths_notification_dispatcher_events: List[str] = []

    def register_adaptive_node_lrp(self, item: LearningPathsNotificationDispatcherDescriptor) -> LearningPathsNotificationDispatcherDescriptor:
        """Register AdaptiveNode descriptor inside Learning Paths notification_dispatcher."""
        uid = item.learning_paths_uid
        self._learning_paths_notification_dispatcher_items[uid] = item
        self._learning_paths_notification_dispatcher_events.append(f"LRP:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_milestone_gate_lrp(self) -> Dict[str, Any]:
        """Summarize path_progress and branch_cost across registered MilestoneGate records."""
        items = list(self._learning_paths_notification_dispatcher_items.values())
        if not items:
            return {"domain": "learning_paths", "archetype": "notification_dispatcher", "count": 0, "path_progress_avg": 0.0}
        avg_m0 = sum(getattr(it, "path_progress", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "branch_cost", 0.0) for it in items) / len(items)
        return {
            "domain": "learning_paths",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "path_progress_avg": round(avg_m0, 4),
            "branch_cost_avg": round(avg_m1, 4),
        }

@dataclass
class LearningPathsNotificationDispatcherAdaptiveNodeRecord:
    """Alert & Notification Dispatcher record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_nodi_stage: str = "RECOMMENDED"
    path_progress_nodi: float = 21.9
    lrp_nodi_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "nodi", "adaptive_node"])
    lrp_nodi_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_nodi(self, weight: float = 1.02) -> float:
        """Evaluate nodi weighted path_progress score for AdaptiveNode."""
        lrp_nodi_adapti_raw = (self.path_progress_nodi * weight) + 3.9
        lrp_nodi_adapti_clamped = max(18.0, min(92.0, lrp_nodi_adapti_raw))
        return round(lrp_nodi_adapti_clamped, 4)

    def validate_adaptive_node_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode notification_dispatcher invariants and path_progress bounds [18.0, 92.0]."""
        lrp_nodi_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_nodi_adapti_issues.append("LRP-nodi-01: missing adaptive_node_id")
        if self.path_progress_nodi < 18.0 or self.path_progress_nodi > 92.0:
            lrp_nodi_adapti_issues.append(f"LRP-nodi-01: path_progress={self.path_progress_nodi} outside [18.0, 92.0]")
        if self.learning_paths_nodi_stage not in LRP_NOTIFICATION_DISPATCHER_STATES:
            lrp_nodi_adapti_issues.append(f"LRP-nodi-01: invalid stage {self.learning_paths_nodi_stage}")
        return len(lrp_nodi_adapti_issues) == 0, lrp_nodi_adapti_issues


class LearningPathsNotificationDispatcherAdaptiveNodeProcessor:
    """Alert & Notification Dispatcher processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 92
    LRP_ADAPTIVE_NODE_FACTOR = 1.02

    def __init__(self):
        self._lrp_nodi_adapti_registry: Dict[str, LearningPathsNotificationDispatcherAdaptiveNodeRecord] = {}
        self._lrp_nodi_adapti_audit: List[str] = []

    def upsert_adaptive_node_nodi(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsNotificationDispatcherAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in notification_dispatcher."""
        lrp_nodi_adapti_rec = LearningPathsNotificationDispatcherAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_nodi_stage=stage,
            path_progress_nodi=float(value),
        )
        self._lrp_nodi_adapti_registry[rec_id] = lrp_nodi_adapti_rec
        self._lrp_nodi_adapti_audit.append(f"LRP:nodi:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_nodi_adapti_rec

    def quantiles_adaptive_node_band(self, lrp_nodi_adapti_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AdaptiveNode path_progress."""
        if not lrp_nodi_adapti_values:
            return {"entity": "AdaptiveNode", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_nodi_adapti_sorted = sorted(round(v * self.LRP_ADAPTIVE_NODE_FACTOR + 3.9, 4) for v in lrp_nodi_adapti_values)
        lrp_nodi_adapti_k = len(lrp_nodi_adapti_sorted) - 1
        lrp_nodi_adapti_p25 = lrp_nodi_adapti_sorted[int(0.25 * lrp_nodi_adapti_k)]
        lrp_nodi_adapti_p50 = lrp_nodi_adapti_sorted[int(0.50 * lrp_nodi_adapti_k)]
        lrp_nodi_adapti_p90 = lrp_nodi_adapti_sorted[int(0.90 * lrp_nodi_adapti_k)]
        return {
            "entity": "AdaptiveNode",
            "metric": "path_progress",
            "p25": lrp_nodi_adapti_p25,
            "p50": lrp_nodi_adapti_p50,
            "p90": lrp_nodi_adapti_p90,
        }

    def filter_adaptive_node_above_nodi(self, min_path_progress: float = 18.0) -> List[LearningPathsNotificationDispatcherAdaptiveNodeRecord]:
        """Return AdaptiveNode records in notification_dispatcher where path_progress_nodi >= threshold."""
        return [r for r in self._lrp_nodi_adapti_registry.values() if r.path_progress_nodi >= min_path_progress]

    def export_adaptive_node_snapshot_nodi(self) -> str:
        """Serialize AdaptiveNode notification_dispatcher registry state as JSON snapshot."""
        lrp_nodi_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_nodi_stage,
                "path_progress": r.path_progress_nodi,
                "score": r.compute_adaptive_node_score_nodi(),
            }
            for r in self._lrp_nodi_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "notification_dispatcher", "entity": "AdaptiveNode", "rows": lrp_nodi_adapti_rows}, indent=2)

@dataclass
class LearningPathsNotificationDispatcherMilestoneGateRecord:
    """Alert & Notification Dispatcher record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_nodi_stage: str = "STARTED"
    branch_cost_nodi: float = 4.5
    lrp_nodi_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "nodi", "milestone_gate"])
    lrp_nodi_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_nodi(self, weight: float = 1.19) -> float:
        """Evaluate nodi weighted branch_cost score for MilestoneGate."""
        lrp_nodi_milest_raw = (self.branch_cost_nodi * weight) + 0.5
        lrp_nodi_milest_clamped = max(4.0, min(121.0, lrp_nodi_milest_raw))
        return round(lrp_nodi_milest_clamped, 4)

    def validate_milestone_gate_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate notification_dispatcher invariants and branch_cost bounds [4.0, 121.0]."""
        lrp_nodi_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_nodi_milest_issues.append("LRP-nodi-02: missing milestone_gate_id")
        if self.branch_cost_nodi < 4.0 or self.branch_cost_nodi > 121.0:
            lrp_nodi_milest_issues.append(f"LRP-nodi-02: branch_cost={self.branch_cost_nodi} outside [4.0, 121.0]")
        if self.learning_paths_nodi_stage not in LRP_NOTIFICATION_DISPATCHER_STATES:
            lrp_nodi_milest_issues.append(f"LRP-nodi-02: invalid stage {self.learning_paths_nodi_stage}")
        return len(lrp_nodi_milest_issues) == 0, lrp_nodi_milest_issues


class LearningPathsNotificationDispatcherMilestoneGateProcessor:
    """Alert & Notification Dispatcher processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 121
    LRP_MILESTONE_GATE_FACTOR = 1.19

    def __init__(self):
        self._lrp_nodi_milest_registry: Dict[str, LearningPathsNotificationDispatcherMilestoneGateRecord] = {}
        self._lrp_nodi_milest_audit: List[str] = []

    def upsert_milestone_gate_nodi(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsNotificationDispatcherMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in notification_dispatcher."""
        lrp_nodi_milest_rec = LearningPathsNotificationDispatcherMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_nodi_stage=stage,
            branch_cost_nodi=float(value),
        )
        self._lrp_nodi_milest_registry[rec_id] = lrp_nodi_milest_rec
        self._lrp_nodi_milest_audit.append(f"LRP:nodi:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_nodi_milest_rec

    def audit_milestone_gate_drift(self, lrp_nodi_milest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MilestoneGate threshold drift and integrity digest."""
        lrp_nodi_milest_breaches = [x for x in lrp_nodi_milest_obs if x < 4.0 or x > 121.0]
        lrp_nodi_milest_digest_src = f"LRP:nodi:MilestoneGate:{len(lrp_nodi_milest_obs)}:{len(lrp_nodi_milest_breaches)}"
        lrp_nodi_milest_digest = hashlib.sha256(lrp_nodi_milest_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_nodi_milest_ratio = round(len(lrp_nodi_milest_breaches) / float(len(lrp_nodi_milest_obs)), 4) if lrp_nodi_milest_obs else 0.0
        return {
            "entity": "MilestoneGate",
            "total": len(lrp_nodi_milest_obs),
            "breaches": len(lrp_nodi_milest_breaches),
            "breach_ratio": lrp_nodi_milest_ratio,
            "digest": lrp_nodi_milest_digest,
        }

    def filter_milestone_gate_above_nodi(self, min_branch_cost: float = 7.5) -> List[LearningPathsNotificationDispatcherMilestoneGateRecord]:
        """Return MilestoneGate records in notification_dispatcher where branch_cost_nodi >= threshold."""
        return [r for r in self._lrp_nodi_milest_registry.values() if r.branch_cost_nodi >= min_branch_cost]

    def export_milestone_gate_snapshot_nodi(self) -> str:
        """Serialize MilestoneGate notification_dispatcher registry state as JSON snapshot."""
        lrp_nodi_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_nodi_stage,
                "branch_cost": r.branch_cost_nodi,
                "score": r.compute_milestone_gate_score_nodi(),
            }
            for r in self._lrp_nodi_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "notification_dispatcher", "entity": "MilestoneGate", "rows": lrp_nodi_milest_rows}, indent=2)

@dataclass
class LearningPathsNotificationDispatcherStackableBadgeRecord:
    """Alert & Notification Dispatcher record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_nodi_stage: str = "ADAPTED"
    completion_eta_nodi: float = 16.8
    lrp_nodi_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "nodi", "stackable_badge"])
    lrp_nodi_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_nodi(self, weight: float = 1.36) -> float:
        """Evaluate nodi weighted completion_eta score for StackableBadge."""
        lrp_nodi_stacka_raw = (self.completion_eta_nodi * weight) + 1.8
        lrp_nodi_stacka_clamped = max(15.0, min(150.0, lrp_nodi_stacka_raw))
        return round(lrp_nodi_stacka_clamped, 4)

    def validate_stackable_badge_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge notification_dispatcher invariants and completion_eta bounds [15.0, 150.0]."""
        lrp_nodi_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_nodi_stacka_issues.append("LRP-nodi-03: missing stackable_badge_id")
        if self.completion_eta_nodi < 15.0 or self.completion_eta_nodi > 150.0:
            lrp_nodi_stacka_issues.append(f"LRP-nodi-03: completion_eta={self.completion_eta_nodi} outside [15.0, 150.0]")
        if self.learning_paths_nodi_stage not in LRP_NOTIFICATION_DISPATCHER_STATES:
            lrp_nodi_stacka_issues.append(f"LRP-nodi-03: invalid stage {self.learning_paths_nodi_stage}")
        return len(lrp_nodi_stacka_issues) == 0, lrp_nodi_stacka_issues


class LearningPathsNotificationDispatcherStackableBadgeProcessor:
    """Alert & Notification Dispatcher processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 150
    LRP_STACKABLE_BADGE_FACTOR = 1.36

    def __init__(self):
        self._lrp_nodi_stacka_registry: Dict[str, LearningPathsNotificationDispatcherStackableBadgeRecord] = {}
        self._lrp_nodi_stacka_audit: List[str] = []

    def upsert_stackable_badge_nodi(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsNotificationDispatcherStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in notification_dispatcher."""
        lrp_nodi_stacka_rec = LearningPathsNotificationDispatcherStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_nodi_stage=stage,
            completion_eta_nodi=float(value),
        )
        self._lrp_nodi_stacka_registry[rec_id] = lrp_nodi_stacka_rec
        self._lrp_nodi_stacka_audit.append(f"LRP:nodi:StackableBadge:{rec_id}={value:.2f}")
        return lrp_nodi_stacka_rec

    def entropy_stackable_badge_buckets(self, lrp_nodi_stacka_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for StackableBadge."""
        if not lrp_nodi_stacka_points:
            return {"entity": "StackableBadge", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        lrp_nodi_stacka_lo, lrp_nodi_stacka_hi = min(lrp_nodi_stacka_points), max(lrp_nodi_stacka_points)
        lrp_nodi_stacka_span = (lrp_nodi_stacka_hi - lrp_nodi_stacka_lo) or 1.0
        lrp_nodi_stacka_hist = [0] * bins
        for lrp_nodi_stacka_p in lrp_nodi_stacka_points:
            lrp_nodi_stacka_bi = min(bins - 1, int(((lrp_nodi_stacka_p - lrp_nodi_stacka_lo) / lrp_nodi_stacka_span) * bins))
            lrp_nodi_stacka_hist[lrp_nodi_stacka_bi] += 1
        lrp_nodi_stacka_tot = float(len(lrp_nodi_stacka_points))
        lrp_nodi_stacka_ent = -sum((c / lrp_nodi_stacka_tot) * math.log2(c / lrp_nodi_stacka_tot) for c in lrp_nodi_stacka_hist if c > 0)
        return {
            "entity": "StackableBadge",
            "bins": lrp_nodi_stacka_hist,
            "entropy": round(lrp_nodi_stacka_ent, 4),
        }

    def filter_stackable_badge_above_nodi(self, min_completion_eta: float = 22.0) -> List[LearningPathsNotificationDispatcherStackableBadgeRecord]:
        """Return StackableBadge records in notification_dispatcher where completion_eta_nodi >= threshold."""
        return [r for r in self._lrp_nodi_stacka_registry.values() if r.completion_eta_nodi >= min_completion_eta]

    def export_stackable_badge_snapshot_nodi(self) -> str:
        """Serialize StackableBadge notification_dispatcher registry state as JSON snapshot."""
        lrp_nodi_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_nodi_stage,
                "completion_eta": r.completion_eta_nodi,
                "score": r.compute_stackable_badge_score_nodi(),
            }
            for r in self._lrp_nodi_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "notification_dispatcher", "entity": "StackableBadge", "rows": lrp_nodi_stacka_rows}, indent=2)

@dataclass
class LearningPathsNotificationDispatcherBranchRuleRecord:
    """Alert & Notification Dispatcher record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_nodi_stage: str = "COMPLETED"
    skill_gain_nodi: float = 4.1
    lrp_nodi_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "nodi", "branch_rule"])
    lrp_nodi_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_nodi(self, weight: float = 1.53) -> float:
        """Evaluate nodi weighted skill_gain score for BranchRule."""
        lrp_nodi_branch_raw = (self.skill_gain_nodi * weight) + 3.1
        lrp_nodi_branch_clamped = max(1.0, min(179.0, lrp_nodi_branch_raw))
        return round(lrp_nodi_branch_clamped, 4)

    def validate_branch_rule_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule notification_dispatcher invariants and skill_gain bounds [1.0, 179.0]."""
        lrp_nodi_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_nodi_branch_issues.append("LRP-nodi-04: missing branch_rule_id")
        if self.skill_gain_nodi < 1.0 or self.skill_gain_nodi > 179.0:
            lrp_nodi_branch_issues.append(f"LRP-nodi-04: skill_gain={self.skill_gain_nodi} outside [1.0, 179.0]")
        if self.learning_paths_nodi_stage not in LRP_NOTIFICATION_DISPATCHER_STATES:
            lrp_nodi_branch_issues.append(f"LRP-nodi-04: invalid stage {self.learning_paths_nodi_stage}")
        return len(lrp_nodi_branch_issues) == 0, lrp_nodi_branch_issues


class LearningPathsNotificationDispatcherBranchRuleProcessor:
    """Alert & Notification Dispatcher processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 179
    LRP_BRANCH_RULE_FACTOR = 1.53

    def __init__(self):
        self._lrp_nodi_branch_registry: Dict[str, LearningPathsNotificationDispatcherBranchRuleRecord] = {}
        self._lrp_nodi_branch_audit: List[str] = []

    def upsert_branch_rule_nodi(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsNotificationDispatcherBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in notification_dispatcher."""
        lrp_nodi_branch_rec = LearningPathsNotificationDispatcherBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_nodi_stage=stage,
            skill_gain_nodi=float(value),
        )
        self._lrp_nodi_branch_registry[rec_id] = lrp_nodi_branch_rec
        self._lrp_nodi_branch_audit.append(f"LRP:nodi:BranchRule:{rec_id}={value:.2f}")
        return lrp_nodi_branch_rec

    def evaluate_branch_rule_cohort(self, lrp_nodi_branch_samples: List[float]) -> Dict[str, Any]:
        """Compute BranchRule cohort dispersion and z-score outlier count."""
        if not lrp_nodi_branch_samples:
            return {"entity": "BranchRule", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_nodi_branch_scaled = [round((v * self.LRP_BRANCH_RULE_FACTOR) + 3.1, 4) for v in lrp_nodi_branch_samples]
        lrp_nodi_branch_n = len(lrp_nodi_branch_scaled)
        lrp_nodi_branch_mean = sum(lrp_nodi_branch_scaled) / float(lrp_nodi_branch_n)
        lrp_nodi_branch_var = sum((x - lrp_nodi_branch_mean) ** 2 for x in lrp_nodi_branch_scaled) / float(lrp_nodi_branch_n)
        lrp_nodi_branch_std = math.sqrt(lrp_nodi_branch_var) or 1e-6
        lrp_nodi_branch_outliers = sum(1 for x in lrp_nodi_branch_scaled if abs(x - lrp_nodi_branch_mean) > 2.0 * lrp_nodi_branch_std)
        return {
            "entity": "BranchRule",
            "metric": "skill_gain",
            "count": lrp_nodi_branch_n,
            "mean": round(lrp_nodi_branch_mean, 4),
            "std_dev": round(lrp_nodi_branch_std, 4),
            "outliers": lrp_nodi_branch_outliers,
        }

    def filter_branch_rule_above_nodi(self, min_skill_gain: float = 11.5) -> List[LearningPathsNotificationDispatcherBranchRuleRecord]:
        """Return BranchRule records in notification_dispatcher where skill_gain_nodi >= threshold."""
        return [r for r in self._lrp_nodi_branch_registry.values() if r.skill_gain_nodi >= min_skill_gain]

    def export_branch_rule_snapshot_nodi(self) -> str:
        """Serialize BranchRule notification_dispatcher registry state as JSON snapshot."""
        lrp_nodi_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_nodi_stage,
                "skill_gain": r.skill_gain_nodi,
                "score": r.compute_branch_rule_score_nodi(),
            }
            for r in self._lrp_nodi_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "notification_dispatcher", "entity": "BranchRule", "rows": lrp_nodi_branch_rows}, indent=2)

@dataclass
class LearningPathsNotificationDispatcherPacingPlanRecord:
    """Alert & Notification Dispatcher record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_nodi_stage: str = "RECOMMENDED"
    path_progress_nodi: float = 16.4
    lrp_nodi_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "nodi", "pacing_plan"])
    lrp_nodi_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_nodi(self, weight: float = 1.7) -> float:
        """Evaluate nodi weighted path_progress score for PacingPlan."""
        lrp_nodi_pacing_raw = (self.path_progress_nodi * weight) + 4.4
        lrp_nodi_pacing_clamped = max(12.0, min(58.0, lrp_nodi_pacing_raw))
        return round(lrp_nodi_pacing_clamped, 4)

    def validate_pacing_plan_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan notification_dispatcher invariants and path_progress bounds [12.0, 58.0]."""
        lrp_nodi_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_nodi_pacing_issues.append("LRP-nodi-05: missing pacing_plan_id")
        if self.path_progress_nodi < 12.0 or self.path_progress_nodi > 58.0:
            lrp_nodi_pacing_issues.append(f"LRP-nodi-05: path_progress={self.path_progress_nodi} outside [12.0, 58.0]")
        if self.learning_paths_nodi_stage not in LRP_NOTIFICATION_DISPATCHER_STATES:
            lrp_nodi_pacing_issues.append(f"LRP-nodi-05: invalid stage {self.learning_paths_nodi_stage}")
        return len(lrp_nodi_pacing_issues) == 0, lrp_nodi_pacing_issues


class LearningPathsNotificationDispatcherPacingPlanProcessor:
    """Alert & Notification Dispatcher processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 58
    LRP_PACING_PLAN_FACTOR = 1.7

    def __init__(self):
        self._lrp_nodi_pacing_registry: Dict[str, LearningPathsNotificationDispatcherPacingPlanRecord] = {}
        self._lrp_nodi_pacing_audit: List[str] = []

    def upsert_pacing_plan_nodi(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsNotificationDispatcherPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in notification_dispatcher."""
        lrp_nodi_pacing_rec = LearningPathsNotificationDispatcherPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_nodi_stage=stage,
            path_progress_nodi=float(value),
        )
        self._lrp_nodi_pacing_registry[rec_id] = lrp_nodi_pacing_rec
        self._lrp_nodi_pacing_audit.append(f"LRP:nodi:PacingPlan:{rec_id}={value:.2f}")
        return lrp_nodi_pacing_rec

    def smooth_pacing_plan_series(self, lrp_nodi_pacing_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over PacingPlan path_progress time series."""
        if not lrp_nodi_pacing_series:
            return {"entity": "PacingPlan", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        lrp_nodi_pacing_ema = lrp_nodi_pacing_series[0] * self.LRP_PACING_PLAN_FACTOR
        lrp_nodi_pacing_prev = lrp_nodi_pacing_ema
        for lrp_nodi_pacing_pt in lrp_nodi_pacing_series[1:]:
            lrp_nodi_pacing_prev = lrp_nodi_pacing_ema
            lrp_nodi_pacing_adj = (lrp_nodi_pacing_pt * self.LRP_PACING_PLAN_FACTOR) + 4.4
            lrp_nodi_pacing_ema = (alpha * lrp_nodi_pacing_adj) + ((1.0 - alpha) * lrp_nodi_pacing_ema)
        return {
            "entity": "PacingPlan",
            "metric": "path_progress",
            "ema": round(lrp_nodi_pacing_ema, 4),
            "slope": round(lrp_nodi_pacing_ema - lrp_nodi_pacing_prev, 4),
        }

    def filter_pacing_plan_above_nodi(self, min_path_progress: float = 26.0) -> List[LearningPathsNotificationDispatcherPacingPlanRecord]:
        """Return PacingPlan records in notification_dispatcher where path_progress_nodi >= threshold."""
        return [r for r in self._lrp_nodi_pacing_registry.values() if r.path_progress_nodi >= min_path_progress]

    def export_pacing_plan_snapshot_nodi(self) -> str:
        """Serialize PacingPlan notification_dispatcher registry state as JSON snapshot."""
        lrp_nodi_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_nodi_stage,
                "path_progress": r.path_progress_nodi,
                "score": r.compute_pacing_plan_score_nodi(),
            }
            for r in self._lrp_nodi_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "notification_dispatcher", "entity": "PacingPlan", "rows": lrp_nodi_pacing_rows}, indent=2)

@dataclass
class LearningPathsNotificationDispatcherExitCredentialRecord:
    """Alert & Notification Dispatcher record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_nodi_stage: str = "STARTED"
    branch_cost_nodi: float = 24.0
    lrp_nodi_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "nodi", "exit_credential"])
    lrp_nodi_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_nodi(self, weight: float = 1.02) -> float:
        """Evaluate nodi weighted branch_cost score for ExitCredential."""
        lrp_nodi_exit_c_raw = (self.branch_cost_nodi * weight) + 1.0
        lrp_nodi_exit_c_clamped = max(23.0, min(87.0, lrp_nodi_exit_c_raw))
        return round(lrp_nodi_exit_c_clamped, 4)

    def validate_exit_credential_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential notification_dispatcher invariants and branch_cost bounds [23.0, 87.0]."""
        lrp_nodi_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_nodi_exit_c_issues.append("LRP-nodi-06: missing exit_credential_id")
        if self.branch_cost_nodi < 23.0 or self.branch_cost_nodi > 87.0:
            lrp_nodi_exit_c_issues.append(f"LRP-nodi-06: branch_cost={self.branch_cost_nodi} outside [23.0, 87.0]")
        if self.learning_paths_nodi_stage not in LRP_NOTIFICATION_DISPATCHER_STATES:
            lrp_nodi_exit_c_issues.append(f"LRP-nodi-06: invalid stage {self.learning_paths_nodi_stage}")
        return len(lrp_nodi_exit_c_issues) == 0, lrp_nodi_exit_c_issues


class LearningPathsNotificationDispatcherExitCredentialProcessor:
    """Alert & Notification Dispatcher processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 87
    LRP_EXIT_CREDENTIAL_FACTOR = 1.02

    def __init__(self):
        self._lrp_nodi_exit_c_registry: Dict[str, LearningPathsNotificationDispatcherExitCredentialRecord] = {}
        self._lrp_nodi_exit_c_audit: List[str] = []

    def upsert_exit_credential_nodi(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsNotificationDispatcherExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in notification_dispatcher."""
        lrp_nodi_exit_c_rec = LearningPathsNotificationDispatcherExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_nodi_stage=stage,
            branch_cost_nodi=float(value),
        )
        self._lrp_nodi_exit_c_registry[rec_id] = lrp_nodi_exit_c_rec
        self._lrp_nodi_exit_c_audit.append(f"LRP:nodi:ExitCredential:{rec_id}={value:.2f}")
        return lrp_nodi_exit_c_rec

    def quantiles_exit_credential_band(self, lrp_nodi_exit_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExitCredential branch_cost."""
        if not lrp_nodi_exit_c_values:
            return {"entity": "ExitCredential", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_nodi_exit_c_sorted = sorted(round(v * self.LRP_EXIT_CREDENTIAL_FACTOR + 1.0, 4) for v in lrp_nodi_exit_c_values)
        lrp_nodi_exit_c_k = len(lrp_nodi_exit_c_sorted) - 1
        lrp_nodi_exit_c_p25 = lrp_nodi_exit_c_sorted[int(0.25 * lrp_nodi_exit_c_k)]
        lrp_nodi_exit_c_p50 = lrp_nodi_exit_c_sorted[int(0.50 * lrp_nodi_exit_c_k)]
        lrp_nodi_exit_c_p90 = lrp_nodi_exit_c_sorted[int(0.90 * lrp_nodi_exit_c_k)]
        return {
            "entity": "ExitCredential",
            "metric": "branch_cost",
            "p25": lrp_nodi_exit_c_p25,
            "p50": lrp_nodi_exit_c_p50,
            "p90": lrp_nodi_exit_c_p90,
        }

    def filter_exit_credential_above_nodi(self, min_branch_cost: float = 40.5) -> List[LearningPathsNotificationDispatcherExitCredentialRecord]:
        """Return ExitCredential records in notification_dispatcher where branch_cost_nodi >= threshold."""
        return [r for r in self._lrp_nodi_exit_c_registry.values() if r.branch_cost_nodi >= min_branch_cost]

    def export_exit_credential_snapshot_nodi(self) -> str:
        """Serialize ExitCredential notification_dispatcher registry state as JSON snapshot."""
        lrp_nodi_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_nodi_stage,
                "branch_cost": r.branch_cost_nodi,
                "score": r.compute_exit_credential_score_nodi(),
            }
            for r in self._lrp_nodi_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "notification_dispatcher", "entity": "ExitCredential", "rows": lrp_nodi_exit_c_rows}, indent=2)
