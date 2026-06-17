"""Enterprise LMS Learning Paths: Domain Event Bus Subscriber.

Domain Code: LRP | Module: learning_paths.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.4"
LRP_EVENT_BUS_SUBSCRIBER_SEED = 244
LRP_EVENT_BUS_SUBSCRIBER_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_EVENT_BUS_SUBSCRIBER_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsEventBusSubscriberDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.69
    branch_cost: float = 1.2
    completion_eta: float = 74.0
    skill_gain: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_event_bus_subscriber_244"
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

class LearningPathsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Learning Paths (LRP)."""

    def __init__(self, capacity: int = 344):
        self.capacity = capacity
        self._learning_paths_event_bus_subscriber_items: Dict[str, LearningPathsEventBusSubscriberDescriptor] = {}
        self._learning_paths_event_bus_subscriber_events: List[str] = []

    def register_adaptive_node_lrp(self, item: LearningPathsEventBusSubscriberDescriptor) -> LearningPathsEventBusSubscriberDescriptor:
        """Register AdaptiveNode descriptor inside Learning Paths event_bus_subscriber."""
        uid = item.learning_paths_uid
        self._learning_paths_event_bus_subscriber_items[uid] = item
        self._learning_paths_event_bus_subscriber_events.append(f"LRP:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_milestone_gate_lrp(self) -> Dict[str, Any]:
        """Summarize path_progress and branch_cost across registered MilestoneGate records."""
        items = list(self._learning_paths_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "learning_paths", "archetype": "event_bus_subscriber", "count": 0, "path_progress_avg": 0.0}
        avg_m0 = sum(getattr(it, "path_progress", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "branch_cost", 0.0) for it in items) / len(items)
        return {
            "domain": "learning_paths",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "path_progress_avg": round(avg_m0, 4),
            "branch_cost_avg": round(avg_m1, 4),
        }

@dataclass
class LearningPathsEventBusSubscriberAdaptiveNodeRecord:
    """Domain Event Bus Subscriber record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_evbusu_stage: str = "RECOMMENDED"
    path_progress_evbusu: float = 22.7
    lrp_evbusu_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "evbusu", "adaptive_node"])
    lrp_evbusu_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_evbusu(self, weight: float = 1.74) -> float:
        """Evaluate evbusu weighted path_progress score for AdaptiveNode."""
        lrp_evbusu_adapti_raw = (self.path_progress_evbusu * weight) + 2.7
        lrp_evbusu_adapti_clamped = max(20.0, min(144.0, lrp_evbusu_adapti_raw))
        return round(lrp_evbusu_adapti_clamped, 4)

    def validate_adaptive_node_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode event_bus_subscriber invariants and path_progress bounds [20.0, 144.0]."""
        lrp_evbusu_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_evbusu_adapti_issues.append("LRP-evbusu-01: missing adaptive_node_id")
        if self.path_progress_evbusu < 20.0 or self.path_progress_evbusu > 144.0:
            lrp_evbusu_adapti_issues.append(f"LRP-evbusu-01: path_progress={self.path_progress_evbusu} outside [20.0, 144.0]")
        if self.learning_paths_evbusu_stage not in LRP_EVENT_BUS_SUBSCRIBER_STATES:
            lrp_evbusu_adapti_issues.append(f"LRP-evbusu-01: invalid stage {self.learning_paths_evbusu_stage}")
        return len(lrp_evbusu_adapti_issues) == 0, lrp_evbusu_adapti_issues


class LearningPathsEventBusSubscriberAdaptiveNodeProcessor:
    """Domain Event Bus Subscriber processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 144
    LRP_ADAPTIVE_NODE_FACTOR = 1.74

    def __init__(self):
        self._lrp_evbusu_adapti_registry: Dict[str, LearningPathsEventBusSubscriberAdaptiveNodeRecord] = {}
        self._lrp_evbusu_adapti_audit: List[str] = []

    def upsert_adaptive_node_evbusu(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsEventBusSubscriberAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in event_bus_subscriber."""
        lrp_evbusu_adapti_rec = LearningPathsEventBusSubscriberAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_evbusu_stage=stage,
            path_progress_evbusu=float(value),
        )
        self._lrp_evbusu_adapti_registry[rec_id] = lrp_evbusu_adapti_rec
        self._lrp_evbusu_adapti_audit.append(f"LRP:evbusu:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_evbusu_adapti_rec

    def audit_adaptive_node_drift(self, lrp_evbusu_adapti_obs: List[float]) -> Dict[str, Any]:
        """Evaluate AdaptiveNode threshold drift and integrity digest."""
        lrp_evbusu_adapti_breaches = [x for x in lrp_evbusu_adapti_obs if x < 20.0 or x > 144.0]
        lrp_evbusu_adapti_digest_src = f"LRP:evbusu:AdaptiveNode:{len(lrp_evbusu_adapti_obs)}:{len(lrp_evbusu_adapti_breaches)}"
        lrp_evbusu_adapti_digest = hashlib.sha256(lrp_evbusu_adapti_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_evbusu_adapti_ratio = round(len(lrp_evbusu_adapti_breaches) / float(len(lrp_evbusu_adapti_obs)), 4) if lrp_evbusu_adapti_obs else 0.0
        return {
            "entity": "AdaptiveNode",
            "total": len(lrp_evbusu_adapti_obs),
            "breaches": len(lrp_evbusu_adapti_breaches),
            "breach_ratio": lrp_evbusu_adapti_ratio,
            "digest": lrp_evbusu_adapti_digest,
        }

    def filter_adaptive_node_above_evbusu(self, min_path_progress: float = 20.0) -> List[LearningPathsEventBusSubscriberAdaptiveNodeRecord]:
        """Return AdaptiveNode records in event_bus_subscriber where path_progress_evbusu >= threshold."""
        return [r for r in self._lrp_evbusu_adapti_registry.values() if r.path_progress_evbusu >= min_path_progress]

    def export_adaptive_node_snapshot_evbusu(self) -> str:
        """Serialize AdaptiveNode event_bus_subscriber registry state as JSON snapshot."""
        lrp_evbusu_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_evbusu_stage,
                "path_progress": r.path_progress_evbusu,
                "score": r.compute_adaptive_node_score_evbusu(),
            }
            for r in self._lrp_evbusu_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "event_bus_subscriber", "entity": "AdaptiveNode", "rows": lrp_evbusu_adapti_rows}, indent=2)

@dataclass
class LearningPathsEventBusSubscriberMilestoneGateRecord:
    """Domain Event Bus Subscriber record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_evbusu_stage: str = "STARTED"
    branch_cost_evbusu: float = 9.6
    lrp_evbusu_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "evbusu", "milestone_gate"])
    lrp_evbusu_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_evbusu(self, weight: float = 1.06) -> float:
        """Evaluate evbusu weighted branch_cost score for MilestoneGate."""
        lrp_evbusu_milest_raw = (self.branch_cost_evbusu * weight) + 3.6
        lrp_evbusu_milest_clamped = max(6.0, min(173.0, lrp_evbusu_milest_raw))
        return round(lrp_evbusu_milest_clamped, 4)

    def validate_milestone_gate_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate event_bus_subscriber invariants and branch_cost bounds [6.0, 173.0]."""
        lrp_evbusu_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_evbusu_milest_issues.append("LRP-evbusu-02: missing milestone_gate_id")
        if self.branch_cost_evbusu < 6.0 or self.branch_cost_evbusu > 173.0:
            lrp_evbusu_milest_issues.append(f"LRP-evbusu-02: branch_cost={self.branch_cost_evbusu} outside [6.0, 173.0]")
        if self.learning_paths_evbusu_stage not in LRP_EVENT_BUS_SUBSCRIBER_STATES:
            lrp_evbusu_milest_issues.append(f"LRP-evbusu-02: invalid stage {self.learning_paths_evbusu_stage}")
        return len(lrp_evbusu_milest_issues) == 0, lrp_evbusu_milest_issues


class LearningPathsEventBusSubscriberMilestoneGateProcessor:
    """Domain Event Bus Subscriber processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 173
    LRP_MILESTONE_GATE_FACTOR = 1.06

    def __init__(self):
        self._lrp_evbusu_milest_registry: Dict[str, LearningPathsEventBusSubscriberMilestoneGateRecord] = {}
        self._lrp_evbusu_milest_audit: List[str] = []

    def upsert_milestone_gate_evbusu(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsEventBusSubscriberMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in event_bus_subscriber."""
        lrp_evbusu_milest_rec = LearningPathsEventBusSubscriberMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_evbusu_stage=stage,
            branch_cost_evbusu=float(value),
        )
        self._lrp_evbusu_milest_registry[rec_id] = lrp_evbusu_milest_rec
        self._lrp_evbusu_milest_audit.append(f"LRP:evbusu:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_evbusu_milest_rec

    def entropy_milestone_gate_buckets(self, lrp_evbusu_milest_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for MilestoneGate."""
        if not lrp_evbusu_milest_points:
            return {"entity": "MilestoneGate", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        lrp_evbusu_milest_lo, lrp_evbusu_milest_hi = min(lrp_evbusu_milest_points), max(lrp_evbusu_milest_points)
        lrp_evbusu_milest_span = (lrp_evbusu_milest_hi - lrp_evbusu_milest_lo) or 1.0
        lrp_evbusu_milest_hist = [0] * bins
        for lrp_evbusu_milest_p in lrp_evbusu_milest_points:
            lrp_evbusu_milest_bi = min(bins - 1, int(((lrp_evbusu_milest_p - lrp_evbusu_milest_lo) / lrp_evbusu_milest_span) * bins))
            lrp_evbusu_milest_hist[lrp_evbusu_milest_bi] += 1
        lrp_evbusu_milest_tot = float(len(lrp_evbusu_milest_points))
        lrp_evbusu_milest_ent = -sum((c / lrp_evbusu_milest_tot) * math.log2(c / lrp_evbusu_milest_tot) for c in lrp_evbusu_milest_hist if c > 0)
        return {
            "entity": "MilestoneGate",
            "bins": lrp_evbusu_milest_hist,
            "entropy": round(lrp_evbusu_milest_ent, 4),
        }

    def filter_milestone_gate_above_evbusu(self, min_branch_cost: float = 9.5) -> List[LearningPathsEventBusSubscriberMilestoneGateRecord]:
        """Return MilestoneGate records in event_bus_subscriber where branch_cost_evbusu >= threshold."""
        return [r for r in self._lrp_evbusu_milest_registry.values() if r.branch_cost_evbusu >= min_branch_cost]

    def export_milestone_gate_snapshot_evbusu(self) -> str:
        """Serialize MilestoneGate event_bus_subscriber registry state as JSON snapshot."""
        lrp_evbusu_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_evbusu_stage,
                "branch_cost": r.branch_cost_evbusu,
                "score": r.compute_milestone_gate_score_evbusu(),
            }
            for r in self._lrp_evbusu_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "event_bus_subscriber", "entity": "MilestoneGate", "rows": lrp_evbusu_milest_rows}, indent=2)

@dataclass
class LearningPathsEventBusSubscriberStackableBadgeRecord:
    """Domain Event Bus Subscriber record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_evbusu_stage: str = "ADAPTED"
    completion_eta_evbusu: float = 21.5
    lrp_evbusu_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "evbusu", "stackable_badge"])
    lrp_evbusu_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_evbusu(self, weight: float = 1.23) -> float:
        """Evaluate evbusu weighted completion_eta score for StackableBadge."""
        lrp_evbusu_stacka_raw = (self.completion_eta_evbusu * weight) + 4.5
        lrp_evbusu_stacka_clamped = max(17.0, min(52.0, lrp_evbusu_stacka_raw))
        return round(lrp_evbusu_stacka_clamped, 4)

    def validate_stackable_badge_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge event_bus_subscriber invariants and completion_eta bounds [17.0, 52.0]."""
        lrp_evbusu_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_evbusu_stacka_issues.append("LRP-evbusu-03: missing stackable_badge_id")
        if self.completion_eta_evbusu < 17.0 or self.completion_eta_evbusu > 52.0:
            lrp_evbusu_stacka_issues.append(f"LRP-evbusu-03: completion_eta={self.completion_eta_evbusu} outside [17.0, 52.0]")
        if self.learning_paths_evbusu_stage not in LRP_EVENT_BUS_SUBSCRIBER_STATES:
            lrp_evbusu_stacka_issues.append(f"LRP-evbusu-03: invalid stage {self.learning_paths_evbusu_stage}")
        return len(lrp_evbusu_stacka_issues) == 0, lrp_evbusu_stacka_issues


class LearningPathsEventBusSubscriberStackableBadgeProcessor:
    """Domain Event Bus Subscriber processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 52
    LRP_STACKABLE_BADGE_FACTOR = 1.23

    def __init__(self):
        self._lrp_evbusu_stacka_registry: Dict[str, LearningPathsEventBusSubscriberStackableBadgeRecord] = {}
        self._lrp_evbusu_stacka_audit: List[str] = []

    def upsert_stackable_badge_evbusu(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsEventBusSubscriberStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in event_bus_subscriber."""
        lrp_evbusu_stacka_rec = LearningPathsEventBusSubscriberStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_evbusu_stage=stage,
            completion_eta_evbusu=float(value),
        )
        self._lrp_evbusu_stacka_registry[rec_id] = lrp_evbusu_stacka_rec
        self._lrp_evbusu_stacka_audit.append(f"LRP:evbusu:StackableBadge:{rec_id}={value:.2f}")
        return lrp_evbusu_stacka_rec

    def evaluate_stackable_badge_cohort(self, lrp_evbusu_stacka_samples: List[float]) -> Dict[str, Any]:
        """Compute StackableBadge cohort dispersion and z-score outlier count."""
        if not lrp_evbusu_stacka_samples:
            return {"entity": "StackableBadge", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_evbusu_stacka_scaled = [round((v * self.LRP_STACKABLE_BADGE_FACTOR) + 4.5, 4) for v in lrp_evbusu_stacka_samples]
        lrp_evbusu_stacka_n = len(lrp_evbusu_stacka_scaled)
        lrp_evbusu_stacka_mean = sum(lrp_evbusu_stacka_scaled) / float(lrp_evbusu_stacka_n)
        lrp_evbusu_stacka_var = sum((x - lrp_evbusu_stacka_mean) ** 2 for x in lrp_evbusu_stacka_scaled) / float(lrp_evbusu_stacka_n)
        lrp_evbusu_stacka_std = math.sqrt(lrp_evbusu_stacka_var) or 1e-6
        lrp_evbusu_stacka_outliers = sum(1 for x in lrp_evbusu_stacka_scaled if abs(x - lrp_evbusu_stacka_mean) > 2.0 * lrp_evbusu_stacka_std)
        return {
            "entity": "StackableBadge",
            "metric": "completion_eta",
            "count": lrp_evbusu_stacka_n,
            "mean": round(lrp_evbusu_stacka_mean, 4),
            "std_dev": round(lrp_evbusu_stacka_std, 4),
            "outliers": lrp_evbusu_stacka_outliers,
        }

    def filter_stackable_badge_above_evbusu(self, min_completion_eta: float = 24.0) -> List[LearningPathsEventBusSubscriberStackableBadgeRecord]:
        """Return StackableBadge records in event_bus_subscriber where completion_eta_evbusu >= threshold."""
        return [r for r in self._lrp_evbusu_stacka_registry.values() if r.completion_eta_evbusu >= min_completion_eta]

    def export_stackable_badge_snapshot_evbusu(self) -> str:
        """Serialize StackableBadge event_bus_subscriber registry state as JSON snapshot."""
        lrp_evbusu_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_evbusu_stage,
                "completion_eta": r.completion_eta_evbusu,
                "score": r.compute_stackable_badge_score_evbusu(),
            }
            for r in self._lrp_evbusu_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "event_bus_subscriber", "entity": "StackableBadge", "rows": lrp_evbusu_stacka_rows}, indent=2)

@dataclass
class LearningPathsEventBusSubscriberBranchRuleRecord:
    """Domain Event Bus Subscriber record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_evbusu_stage: str = "COMPLETED"
    skill_gain_evbusu: float = 3.7
    lrp_evbusu_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "evbusu", "branch_rule"])
    lrp_evbusu_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_evbusu(self, weight: float = 1.4) -> float:
        """Evaluate evbusu weighted skill_gain score for BranchRule."""
        lrp_evbusu_branch_raw = (self.skill_gain_evbusu * weight) + 0.7
        lrp_evbusu_branch_clamped = max(3.0, min(81.0, lrp_evbusu_branch_raw))
        return round(lrp_evbusu_branch_clamped, 4)

    def validate_branch_rule_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule event_bus_subscriber invariants and skill_gain bounds [3.0, 81.0]."""
        lrp_evbusu_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_evbusu_branch_issues.append("LRP-evbusu-04: missing branch_rule_id")
        if self.skill_gain_evbusu < 3.0 or self.skill_gain_evbusu > 81.0:
            lrp_evbusu_branch_issues.append(f"LRP-evbusu-04: skill_gain={self.skill_gain_evbusu} outside [3.0, 81.0]")
        if self.learning_paths_evbusu_stage not in LRP_EVENT_BUS_SUBSCRIBER_STATES:
            lrp_evbusu_branch_issues.append(f"LRP-evbusu-04: invalid stage {self.learning_paths_evbusu_stage}")
        return len(lrp_evbusu_branch_issues) == 0, lrp_evbusu_branch_issues


class LearningPathsEventBusSubscriberBranchRuleProcessor:
    """Domain Event Bus Subscriber processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 81
    LRP_BRANCH_RULE_FACTOR = 1.4

    def __init__(self):
        self._lrp_evbusu_branch_registry: Dict[str, LearningPathsEventBusSubscriberBranchRuleRecord] = {}
        self._lrp_evbusu_branch_audit: List[str] = []

    def upsert_branch_rule_evbusu(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsEventBusSubscriberBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in event_bus_subscriber."""
        lrp_evbusu_branch_rec = LearningPathsEventBusSubscriberBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_evbusu_stage=stage,
            skill_gain_evbusu=float(value),
        )
        self._lrp_evbusu_branch_registry[rec_id] = lrp_evbusu_branch_rec
        self._lrp_evbusu_branch_audit.append(f"LRP:evbusu:BranchRule:{rec_id}={value:.2f}")
        return lrp_evbusu_branch_rec

    def smooth_branch_rule_series(self, lrp_evbusu_branch_series: List[float], alpha: float = 0.22) -> Dict[str, Any]:
        """Apply exponential smoothing over BranchRule skill_gain time series."""
        if not lrp_evbusu_branch_series:
            return {"entity": "BranchRule", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        lrp_evbusu_branch_ema = lrp_evbusu_branch_series[0] * self.LRP_BRANCH_RULE_FACTOR
        lrp_evbusu_branch_prev = lrp_evbusu_branch_ema
        for lrp_evbusu_branch_pt in lrp_evbusu_branch_series[1:]:
            lrp_evbusu_branch_prev = lrp_evbusu_branch_ema
            lrp_evbusu_branch_adj = (lrp_evbusu_branch_pt * self.LRP_BRANCH_RULE_FACTOR) + 0.7
            lrp_evbusu_branch_ema = (alpha * lrp_evbusu_branch_adj) + ((1.0 - alpha) * lrp_evbusu_branch_ema)
        return {
            "entity": "BranchRule",
            "metric": "skill_gain",
            "ema": round(lrp_evbusu_branch_ema, 4),
            "slope": round(lrp_evbusu_branch_ema - lrp_evbusu_branch_prev, 4),
        }

    def filter_branch_rule_above_evbusu(self, min_skill_gain: float = 13.5) -> List[LearningPathsEventBusSubscriberBranchRuleRecord]:
        """Return BranchRule records in event_bus_subscriber where skill_gain_evbusu >= threshold."""
        return [r for r in self._lrp_evbusu_branch_registry.values() if r.skill_gain_evbusu >= min_skill_gain]

    def export_branch_rule_snapshot_evbusu(self) -> str:
        """Serialize BranchRule event_bus_subscriber registry state as JSON snapshot."""
        lrp_evbusu_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_evbusu_stage,
                "skill_gain": r.skill_gain_evbusu,
                "score": r.compute_branch_rule_score_evbusu(),
            }
            for r in self._lrp_evbusu_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "event_bus_subscriber", "entity": "BranchRule", "rows": lrp_evbusu_branch_rows}, indent=2)

@dataclass
class LearningPathsEventBusSubscriberPacingPlanRecord:
    """Domain Event Bus Subscriber record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_evbusu_stage: str = "RECOMMENDED"
    path_progress_evbusu: float = 15.6
    lrp_evbusu_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "evbusu", "pacing_plan"])
    lrp_evbusu_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_evbusu(self, weight: float = 1.57) -> float:
        """Evaluate evbusu weighted path_progress score for PacingPlan."""
        lrp_evbusu_pacing_raw = (self.path_progress_evbusu * weight) + 1.6
        lrp_evbusu_pacing_clamped = max(14.0, min(110.0, lrp_evbusu_pacing_raw))
        return round(lrp_evbusu_pacing_clamped, 4)

    def validate_pacing_plan_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan event_bus_subscriber invariants and path_progress bounds [14.0, 110.0]."""
        lrp_evbusu_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_evbusu_pacing_issues.append("LRP-evbusu-05: missing pacing_plan_id")
        if self.path_progress_evbusu < 14.0 or self.path_progress_evbusu > 110.0:
            lrp_evbusu_pacing_issues.append(f"LRP-evbusu-05: path_progress={self.path_progress_evbusu} outside [14.0, 110.0]")
        if self.learning_paths_evbusu_stage not in LRP_EVENT_BUS_SUBSCRIBER_STATES:
            lrp_evbusu_pacing_issues.append(f"LRP-evbusu-05: invalid stage {self.learning_paths_evbusu_stage}")
        return len(lrp_evbusu_pacing_issues) == 0, lrp_evbusu_pacing_issues


class LearningPathsEventBusSubscriberPacingPlanProcessor:
    """Domain Event Bus Subscriber processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 110
    LRP_PACING_PLAN_FACTOR = 1.57

    def __init__(self):
        self._lrp_evbusu_pacing_registry: Dict[str, LearningPathsEventBusSubscriberPacingPlanRecord] = {}
        self._lrp_evbusu_pacing_audit: List[str] = []

    def upsert_pacing_plan_evbusu(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsEventBusSubscriberPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in event_bus_subscriber."""
        lrp_evbusu_pacing_rec = LearningPathsEventBusSubscriberPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_evbusu_stage=stage,
            path_progress_evbusu=float(value),
        )
        self._lrp_evbusu_pacing_registry[rec_id] = lrp_evbusu_pacing_rec
        self._lrp_evbusu_pacing_audit.append(f"LRP:evbusu:PacingPlan:{rec_id}={value:.2f}")
        return lrp_evbusu_pacing_rec

    def quantiles_pacing_plan_band(self, lrp_evbusu_pacing_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PacingPlan path_progress."""
        if not lrp_evbusu_pacing_values:
            return {"entity": "PacingPlan", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_evbusu_pacing_sorted = sorted(round(v * self.LRP_PACING_PLAN_FACTOR + 1.6, 4) for v in lrp_evbusu_pacing_values)
        lrp_evbusu_pacing_k = len(lrp_evbusu_pacing_sorted) - 1
        lrp_evbusu_pacing_p25 = lrp_evbusu_pacing_sorted[int(0.25 * lrp_evbusu_pacing_k)]
        lrp_evbusu_pacing_p50 = lrp_evbusu_pacing_sorted[int(0.50 * lrp_evbusu_pacing_k)]
        lrp_evbusu_pacing_p90 = lrp_evbusu_pacing_sorted[int(0.90 * lrp_evbusu_pacing_k)]
        return {
            "entity": "PacingPlan",
            "metric": "path_progress",
            "p25": lrp_evbusu_pacing_p25,
            "p50": lrp_evbusu_pacing_p50,
            "p90": lrp_evbusu_pacing_p90,
        }

    def filter_pacing_plan_above_evbusu(self, min_path_progress: float = 28.0) -> List[LearningPathsEventBusSubscriberPacingPlanRecord]:
        """Return PacingPlan records in event_bus_subscriber where path_progress_evbusu >= threshold."""
        return [r for r in self._lrp_evbusu_pacing_registry.values() if r.path_progress_evbusu >= min_path_progress]

    def export_pacing_plan_snapshot_evbusu(self) -> str:
        """Serialize PacingPlan event_bus_subscriber registry state as JSON snapshot."""
        lrp_evbusu_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_evbusu_stage,
                "path_progress": r.path_progress_evbusu,
                "score": r.compute_pacing_plan_score_evbusu(),
            }
            for r in self._lrp_evbusu_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "event_bus_subscriber", "entity": "PacingPlan", "rows": lrp_evbusu_pacing_rows}, indent=2)

@dataclass
class LearningPathsEventBusSubscriberExitCredentialRecord:
    """Domain Event Bus Subscriber record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_evbusu_stage: str = "STARTED"
    branch_cost_evbusu: float = 27.5
    lrp_evbusu_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "evbusu", "exit_credential"])
    lrp_evbusu_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_evbusu(self, weight: float = 1.74) -> float:
        """Evaluate evbusu weighted branch_cost score for ExitCredential."""
        lrp_evbusu_exit_c_raw = (self.branch_cost_evbusu * weight) + 2.5
        lrp_evbusu_exit_c_clamped = max(25.0, min(139.0, lrp_evbusu_exit_c_raw))
        return round(lrp_evbusu_exit_c_clamped, 4)

    def validate_exit_credential_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential event_bus_subscriber invariants and branch_cost bounds [25.0, 139.0]."""
        lrp_evbusu_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_evbusu_exit_c_issues.append("LRP-evbusu-06: missing exit_credential_id")
        if self.branch_cost_evbusu < 25.0 or self.branch_cost_evbusu > 139.0:
            lrp_evbusu_exit_c_issues.append(f"LRP-evbusu-06: branch_cost={self.branch_cost_evbusu} outside [25.0, 139.0]")
        if self.learning_paths_evbusu_stage not in LRP_EVENT_BUS_SUBSCRIBER_STATES:
            lrp_evbusu_exit_c_issues.append(f"LRP-evbusu-06: invalid stage {self.learning_paths_evbusu_stage}")
        return len(lrp_evbusu_exit_c_issues) == 0, lrp_evbusu_exit_c_issues


class LearningPathsEventBusSubscriberExitCredentialProcessor:
    """Domain Event Bus Subscriber processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 139
    LRP_EXIT_CREDENTIAL_FACTOR = 1.74

    def __init__(self):
        self._lrp_evbusu_exit_c_registry: Dict[str, LearningPathsEventBusSubscriberExitCredentialRecord] = {}
        self._lrp_evbusu_exit_c_audit: List[str] = []

    def upsert_exit_credential_evbusu(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsEventBusSubscriberExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in event_bus_subscriber."""
        lrp_evbusu_exit_c_rec = LearningPathsEventBusSubscriberExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_evbusu_stage=stage,
            branch_cost_evbusu=float(value),
        )
        self._lrp_evbusu_exit_c_registry[rec_id] = lrp_evbusu_exit_c_rec
        self._lrp_evbusu_exit_c_audit.append(f"LRP:evbusu:ExitCredential:{rec_id}={value:.2f}")
        return lrp_evbusu_exit_c_rec

    def audit_exit_credential_drift(self, lrp_evbusu_exit_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExitCredential threshold drift and integrity digest."""
        lrp_evbusu_exit_c_breaches = [x for x in lrp_evbusu_exit_c_obs if x < 25.0 or x > 139.0]
        lrp_evbusu_exit_c_digest_src = f"LRP:evbusu:ExitCredential:{len(lrp_evbusu_exit_c_obs)}:{len(lrp_evbusu_exit_c_breaches)}"
        lrp_evbusu_exit_c_digest = hashlib.sha256(lrp_evbusu_exit_c_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_evbusu_exit_c_ratio = round(len(lrp_evbusu_exit_c_breaches) / float(len(lrp_evbusu_exit_c_obs)), 4) if lrp_evbusu_exit_c_obs else 0.0
        return {
            "entity": "ExitCredential",
            "total": len(lrp_evbusu_exit_c_obs),
            "breaches": len(lrp_evbusu_exit_c_breaches),
            "breach_ratio": lrp_evbusu_exit_c_ratio,
            "digest": lrp_evbusu_exit_c_digest,
        }

    def filter_exit_credential_above_evbusu(self, min_branch_cost: float = 42.5) -> List[LearningPathsEventBusSubscriberExitCredentialRecord]:
        """Return ExitCredential records in event_bus_subscriber where branch_cost_evbusu >= threshold."""
        return [r for r in self._lrp_evbusu_exit_c_registry.values() if r.branch_cost_evbusu >= min_branch_cost]

    def export_exit_credential_snapshot_evbusu(self) -> str:
        """Serialize ExitCredential event_bus_subscriber registry state as JSON snapshot."""
        lrp_evbusu_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_evbusu_stage,
                "branch_cost": r.branch_cost_evbusu,
                "score": r.compute_exit_credential_score_evbusu(),
            }
            for r in self._lrp_evbusu_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "event_bus_subscriber", "entity": "ExitCredential", "rows": lrp_evbusu_exit_c_rows}, indent=2)
