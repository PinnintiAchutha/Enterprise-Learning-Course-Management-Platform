"""Enterprise LMS Learning Paths: Finite State Machine Engine.

Domain Code: LRP | Module: learning_paths.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_WORKFLOW_STATE_MACHINE_VERSION = "2.6.5"
LRP_WORKFLOW_STATE_MACHINE_SEED = 335
LRP_WORKFLOW_STATE_MACHINE_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_WORKFLOW_STATE_MACHINE_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsWorkflowStateMachineDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.6
    branch_cost: float = 1.25
    completion_eta: float = 75.0
    skill_gain: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_workflow_state_machine_335"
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

class LearningPathsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Learning Paths (LRP)."""

    TRANSITIONS_LRP: Dict[str, Set[str]] = {
        "RECOMMENDED": {"STARTED", "COMPLETED"},
        "STARTED": {"ADAPTED", "COMPLETED"},
        "ADAPTED": {"COMPLETED", "STARTED"},
        "COMPLETED": set(),
    }

    def __init__(self):
        self._learning_paths_states: Dict[str, str] = {}
        self._learning_paths_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_adaptive_node_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_milestone_gate(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for MilestoneGate to target_state."""
        current = self._learning_paths_states.get(entity_id, "RECOMMENDED")
        allowed = self.TRANSITIONS_LRP.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed learning_paths transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked learning_paths transition {current} -> {target_state}"
        self._learning_paths_states[entity_id] = target_state
        self._learning_paths_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class LearningPathsWorkflowStateMachineAdaptiveNodeRecord:
    """Finite State Machine Engine record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_wostma_stage: str = "RECOMMENDED"
    path_progress_wostma: float = 12.8
    lrp_wostma_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "wostma", "adaptive_node"])
    lrp_wostma_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_wostma(self, weight: float = 1.8) -> float:
        """Evaluate wostma weighted path_progress score for AdaptiveNode."""
        lrp_wostma_adapti_raw = (self.path_progress_wostma * weight) + 1.8
        lrp_wostma_adapti_clamped = max(11.0, min(85.0, lrp_wostma_adapti_raw))
        return round(lrp_wostma_adapti_clamped, 4)

    def validate_adaptive_node_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode workflow_state_machine invariants and path_progress bounds [11.0, 85.0]."""
        lrp_wostma_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_wostma_adapti_issues.append("LRP-wostma-01: missing adaptive_node_id")
        if self.path_progress_wostma < 11.0 or self.path_progress_wostma > 85.0:
            lrp_wostma_adapti_issues.append(f"LRP-wostma-01: path_progress={self.path_progress_wostma} outside [11.0, 85.0]")
        if self.learning_paths_wostma_stage not in LRP_WORKFLOW_STATE_MACHINE_STATES:
            lrp_wostma_adapti_issues.append(f"LRP-wostma-01: invalid stage {self.learning_paths_wostma_stage}")
        return len(lrp_wostma_adapti_issues) == 0, lrp_wostma_adapti_issues


class LearningPathsWorkflowStateMachineAdaptiveNodeProcessor:
    """Finite State Machine Engine processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 85
    LRP_ADAPTIVE_NODE_FACTOR = 1.8

    def __init__(self):
        self._lrp_wostma_adapti_registry: Dict[str, LearningPathsWorkflowStateMachineAdaptiveNodeRecord] = {}
        self._lrp_wostma_adapti_audit: List[str] = []

    def upsert_adaptive_node_wostma(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsWorkflowStateMachineAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in workflow_state_machine."""
        lrp_wostma_adapti_rec = LearningPathsWorkflowStateMachineAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_wostma_stage=stage,
            path_progress_wostma=float(value),
        )
        self._lrp_wostma_adapti_registry[rec_id] = lrp_wostma_adapti_rec
        self._lrp_wostma_adapti_audit.append(f"LRP:wostma:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_wostma_adapti_rec

    def smooth_adaptive_node_series(self, lrp_wostma_adapti_series: List[float], alpha: float = 0.5) -> Dict[str, Any]:
        """Apply exponential smoothing over AdaptiveNode path_progress time series."""
        if not lrp_wostma_adapti_series:
            return {"entity": "AdaptiveNode", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        lrp_wostma_adapti_ema = lrp_wostma_adapti_series[0] * self.LRP_ADAPTIVE_NODE_FACTOR
        lrp_wostma_adapti_prev = lrp_wostma_adapti_ema
        for lrp_wostma_adapti_pt in lrp_wostma_adapti_series[1:]:
            lrp_wostma_adapti_prev = lrp_wostma_adapti_ema
            lrp_wostma_adapti_adj = (lrp_wostma_adapti_pt * self.LRP_ADAPTIVE_NODE_FACTOR) + 1.8
            lrp_wostma_adapti_ema = (alpha * lrp_wostma_adapti_adj) + ((1.0 - alpha) * lrp_wostma_adapti_ema)
        return {
            "entity": "AdaptiveNode",
            "metric": "path_progress",
            "ema": round(lrp_wostma_adapti_ema, 4),
            "slope": round(lrp_wostma_adapti_ema - lrp_wostma_adapti_prev, 4),
        }

    def filter_adaptive_node_above_wostma(self, min_path_progress: float = 11.0) -> List[LearningPathsWorkflowStateMachineAdaptiveNodeRecord]:
        """Return AdaptiveNode records in workflow_state_machine where path_progress_wostma >= threshold."""
        return [r for r in self._lrp_wostma_adapti_registry.values() if r.path_progress_wostma >= min_path_progress]

    def export_adaptive_node_snapshot_wostma(self) -> str:
        """Serialize AdaptiveNode workflow_state_machine registry state as JSON snapshot."""
        lrp_wostma_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_wostma_stage,
                "path_progress": r.path_progress_wostma,
                "score": r.compute_adaptive_node_score_wostma(),
            }
            for r in self._lrp_wostma_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "workflow_state_machine", "entity": "AdaptiveNode", "rows": lrp_wostma_adapti_rows}, indent=2)

@dataclass
class LearningPathsWorkflowStateMachineMilestoneGateRecord:
    """Finite State Machine Engine record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_wostma_stage: str = "STARTED"
    branch_cost_wostma: float = 24.4
    lrp_wostma_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "wostma", "milestone_gate"])
    lrp_wostma_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_wostma(self, weight: float = 1.12) -> float:
        """Evaluate wostma weighted branch_cost score for MilestoneGate."""
        lrp_wostma_milest_raw = (self.branch_cost_wostma * weight) + 2.4
        lrp_wostma_milest_clamped = max(22.0, min(114.0, lrp_wostma_milest_raw))
        return round(lrp_wostma_milest_clamped, 4)

    def validate_milestone_gate_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate workflow_state_machine invariants and branch_cost bounds [22.0, 114.0]."""
        lrp_wostma_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_wostma_milest_issues.append("LRP-wostma-02: missing milestone_gate_id")
        if self.branch_cost_wostma < 22.0 or self.branch_cost_wostma > 114.0:
            lrp_wostma_milest_issues.append(f"LRP-wostma-02: branch_cost={self.branch_cost_wostma} outside [22.0, 114.0]")
        if self.learning_paths_wostma_stage not in LRP_WORKFLOW_STATE_MACHINE_STATES:
            lrp_wostma_milest_issues.append(f"LRP-wostma-02: invalid stage {self.learning_paths_wostma_stage}")
        return len(lrp_wostma_milest_issues) == 0, lrp_wostma_milest_issues


class LearningPathsWorkflowStateMachineMilestoneGateProcessor:
    """Finite State Machine Engine processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 114
    LRP_MILESTONE_GATE_FACTOR = 1.12

    def __init__(self):
        self._lrp_wostma_milest_registry: Dict[str, LearningPathsWorkflowStateMachineMilestoneGateRecord] = {}
        self._lrp_wostma_milest_audit: List[str] = []

    def upsert_milestone_gate_wostma(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsWorkflowStateMachineMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in workflow_state_machine."""
        lrp_wostma_milest_rec = LearningPathsWorkflowStateMachineMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_wostma_stage=stage,
            branch_cost_wostma=float(value),
        )
        self._lrp_wostma_milest_registry[rec_id] = lrp_wostma_milest_rec
        self._lrp_wostma_milest_audit.append(f"LRP:wostma:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_wostma_milest_rec

    def quantiles_milestone_gate_band(self, lrp_wostma_milest_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MilestoneGate branch_cost."""
        if not lrp_wostma_milest_values:
            return {"entity": "MilestoneGate", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_wostma_milest_sorted = sorted(round(v * self.LRP_MILESTONE_GATE_FACTOR + 2.4, 4) for v in lrp_wostma_milest_values)
        lrp_wostma_milest_k = len(lrp_wostma_milest_sorted) - 1
        lrp_wostma_milest_p25 = lrp_wostma_milest_sorted[int(0.25 * lrp_wostma_milest_k)]
        lrp_wostma_milest_p50 = lrp_wostma_milest_sorted[int(0.50 * lrp_wostma_milest_k)]
        lrp_wostma_milest_p90 = lrp_wostma_milest_sorted[int(0.90 * lrp_wostma_milest_k)]
        return {
            "entity": "MilestoneGate",
            "metric": "branch_cost",
            "p25": lrp_wostma_milest_p25,
            "p50": lrp_wostma_milest_p50,
            "p90": lrp_wostma_milest_p90,
        }

    def filter_milestone_gate_above_wostma(self, min_branch_cost: float = 25.5) -> List[LearningPathsWorkflowStateMachineMilestoneGateRecord]:
        """Return MilestoneGate records in workflow_state_machine where branch_cost_wostma >= threshold."""
        return [r for r in self._lrp_wostma_milest_registry.values() if r.branch_cost_wostma >= min_branch_cost]

    def export_milestone_gate_snapshot_wostma(self) -> str:
        """Serialize MilestoneGate workflow_state_machine registry state as JSON snapshot."""
        lrp_wostma_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_wostma_stage,
                "branch_cost": r.branch_cost_wostma,
                "score": r.compute_milestone_gate_score_wostma(),
            }
            for r in self._lrp_wostma_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "workflow_state_machine", "entity": "MilestoneGate", "rows": lrp_wostma_milest_rows}, indent=2)

@dataclass
class LearningPathsWorkflowStateMachineStackableBadgeRecord:
    """Finite State Machine Engine record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_wostma_stage: str = "ADAPTED"
    completion_eta_wostma: float = 11.0
    lrp_wostma_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "wostma", "stackable_badge"])
    lrp_wostma_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_wostma(self, weight: float = 1.29) -> float:
        """Evaluate wostma weighted completion_eta score for StackableBadge."""
        lrp_wostma_stacka_raw = (self.completion_eta_wostma * weight) + 3.0
        lrp_wostma_stacka_clamped = max(8.0, min(143.0, lrp_wostma_stacka_raw))
        return round(lrp_wostma_stacka_clamped, 4)

    def validate_stackable_badge_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge workflow_state_machine invariants and completion_eta bounds [8.0, 143.0]."""
        lrp_wostma_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_wostma_stacka_issues.append("LRP-wostma-03: missing stackable_badge_id")
        if self.completion_eta_wostma < 8.0 or self.completion_eta_wostma > 143.0:
            lrp_wostma_stacka_issues.append(f"LRP-wostma-03: completion_eta={self.completion_eta_wostma} outside [8.0, 143.0]")
        if self.learning_paths_wostma_stage not in LRP_WORKFLOW_STATE_MACHINE_STATES:
            lrp_wostma_stacka_issues.append(f"LRP-wostma-03: invalid stage {self.learning_paths_wostma_stage}")
        return len(lrp_wostma_stacka_issues) == 0, lrp_wostma_stacka_issues


class LearningPathsWorkflowStateMachineStackableBadgeProcessor:
    """Finite State Machine Engine processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 143
    LRP_STACKABLE_BADGE_FACTOR = 1.29

    def __init__(self):
        self._lrp_wostma_stacka_registry: Dict[str, LearningPathsWorkflowStateMachineStackableBadgeRecord] = {}
        self._lrp_wostma_stacka_audit: List[str] = []

    def upsert_stackable_badge_wostma(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsWorkflowStateMachineStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in workflow_state_machine."""
        lrp_wostma_stacka_rec = LearningPathsWorkflowStateMachineStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_wostma_stage=stage,
            completion_eta_wostma=float(value),
        )
        self._lrp_wostma_stacka_registry[rec_id] = lrp_wostma_stacka_rec
        self._lrp_wostma_stacka_audit.append(f"LRP:wostma:StackableBadge:{rec_id}={value:.2f}")
        return lrp_wostma_stacka_rec

    def audit_stackable_badge_drift(self, lrp_wostma_stacka_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StackableBadge threshold drift and integrity digest."""
        lrp_wostma_stacka_breaches = [x for x in lrp_wostma_stacka_obs if x < 8.0 or x > 143.0]
        lrp_wostma_stacka_digest_src = f"LRP:wostma:StackableBadge:{len(lrp_wostma_stacka_obs)}:{len(lrp_wostma_stacka_breaches)}"
        lrp_wostma_stacka_digest = hashlib.sha256(lrp_wostma_stacka_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_wostma_stacka_ratio = round(len(lrp_wostma_stacka_breaches) / float(len(lrp_wostma_stacka_obs)), 4) if lrp_wostma_stacka_obs else 0.0
        return {
            "entity": "StackableBadge",
            "total": len(lrp_wostma_stacka_obs),
            "breaches": len(lrp_wostma_stacka_breaches),
            "breach_ratio": lrp_wostma_stacka_ratio,
            "digest": lrp_wostma_stacka_digest,
        }

    def filter_stackable_badge_above_wostma(self, min_completion_eta: float = 15.0) -> List[LearningPathsWorkflowStateMachineStackableBadgeRecord]:
        """Return StackableBadge records in workflow_state_machine where completion_eta_wostma >= threshold."""
        return [r for r in self._lrp_wostma_stacka_registry.values() if r.completion_eta_wostma >= min_completion_eta]

    def export_stackable_badge_snapshot_wostma(self) -> str:
        """Serialize StackableBadge workflow_state_machine registry state as JSON snapshot."""
        lrp_wostma_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_wostma_stage,
                "completion_eta": r.completion_eta_wostma,
                "score": r.compute_stackable_badge_score_wostma(),
            }
            for r in self._lrp_wostma_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "workflow_state_machine", "entity": "StackableBadge", "rows": lrp_wostma_stacka_rows}, indent=2)

@dataclass
class LearningPathsWorkflowStateMachineBranchRuleRecord:
    """Finite State Machine Engine record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_wostma_stage: str = "COMPLETED"
    skill_gain_wostma: float = 22.6
    lrp_wostma_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "wostma", "branch_rule"])
    lrp_wostma_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_wostma(self, weight: float = 1.46) -> float:
        """Evaluate wostma weighted skill_gain score for BranchRule."""
        lrp_wostma_branch_raw = (self.skill_gain_wostma * weight) + 3.6
        lrp_wostma_branch_clamped = max(19.0, min(172.0, lrp_wostma_branch_raw))
        return round(lrp_wostma_branch_clamped, 4)

    def validate_branch_rule_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule workflow_state_machine invariants and skill_gain bounds [19.0, 172.0]."""
        lrp_wostma_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_wostma_branch_issues.append("LRP-wostma-04: missing branch_rule_id")
        if self.skill_gain_wostma < 19.0 or self.skill_gain_wostma > 172.0:
            lrp_wostma_branch_issues.append(f"LRP-wostma-04: skill_gain={self.skill_gain_wostma} outside [19.0, 172.0]")
        if self.learning_paths_wostma_stage not in LRP_WORKFLOW_STATE_MACHINE_STATES:
            lrp_wostma_branch_issues.append(f"LRP-wostma-04: invalid stage {self.learning_paths_wostma_stage}")
        return len(lrp_wostma_branch_issues) == 0, lrp_wostma_branch_issues


class LearningPathsWorkflowStateMachineBranchRuleProcessor:
    """Finite State Machine Engine processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 172
    LRP_BRANCH_RULE_FACTOR = 1.46

    def __init__(self):
        self._lrp_wostma_branch_registry: Dict[str, LearningPathsWorkflowStateMachineBranchRuleRecord] = {}
        self._lrp_wostma_branch_audit: List[str] = []

    def upsert_branch_rule_wostma(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsWorkflowStateMachineBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in workflow_state_machine."""
        lrp_wostma_branch_rec = LearningPathsWorkflowStateMachineBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_wostma_stage=stage,
            skill_gain_wostma=float(value),
        )
        self._lrp_wostma_branch_registry[rec_id] = lrp_wostma_branch_rec
        self._lrp_wostma_branch_audit.append(f"LRP:wostma:BranchRule:{rec_id}={value:.2f}")
        return lrp_wostma_branch_rec

    def entropy_branch_rule_buckets(self, lrp_wostma_branch_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for BranchRule."""
        if not lrp_wostma_branch_points:
            return {"entity": "BranchRule", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        lrp_wostma_branch_lo, lrp_wostma_branch_hi = min(lrp_wostma_branch_points), max(lrp_wostma_branch_points)
        lrp_wostma_branch_span = (lrp_wostma_branch_hi - lrp_wostma_branch_lo) or 1.0
        lrp_wostma_branch_hist = [0] * bins
        for lrp_wostma_branch_p in lrp_wostma_branch_points:
            lrp_wostma_branch_bi = min(bins - 1, int(((lrp_wostma_branch_p - lrp_wostma_branch_lo) / lrp_wostma_branch_span) * bins))
            lrp_wostma_branch_hist[lrp_wostma_branch_bi] += 1
        lrp_wostma_branch_tot = float(len(lrp_wostma_branch_points))
        lrp_wostma_branch_ent = -sum((c / lrp_wostma_branch_tot) * math.log2(c / lrp_wostma_branch_tot) for c in lrp_wostma_branch_hist if c > 0)
        return {
            "entity": "BranchRule",
            "bins": lrp_wostma_branch_hist,
            "entropy": round(lrp_wostma_branch_ent, 4),
        }

    def filter_branch_rule_above_wostma(self, min_skill_gain: float = 29.5) -> List[LearningPathsWorkflowStateMachineBranchRuleRecord]:
        """Return BranchRule records in workflow_state_machine where skill_gain_wostma >= threshold."""
        return [r for r in self._lrp_wostma_branch_registry.values() if r.skill_gain_wostma >= min_skill_gain]

    def export_branch_rule_snapshot_wostma(self) -> str:
        """Serialize BranchRule workflow_state_machine registry state as JSON snapshot."""
        lrp_wostma_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_wostma_stage,
                "skill_gain": r.skill_gain_wostma,
                "score": r.compute_branch_rule_score_wostma(),
            }
            for r in self._lrp_wostma_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "workflow_state_machine", "entity": "BranchRule", "rows": lrp_wostma_branch_rows}, indent=2)

@dataclass
class LearningPathsWorkflowStateMachinePacingPlanRecord:
    """Finite State Machine Engine record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_wostma_stage: str = "RECOMMENDED"
    path_progress_wostma: float = 9.2
    lrp_wostma_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "wostma", "pacing_plan"])
    lrp_wostma_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_wostma(self, weight: float = 1.63) -> float:
        """Evaluate wostma weighted path_progress score for PacingPlan."""
        lrp_wostma_pacing_raw = (self.path_progress_wostma * weight) + 4.2
        lrp_wostma_pacing_clamped = max(5.0, min(51.0, lrp_wostma_pacing_raw))
        return round(lrp_wostma_pacing_clamped, 4)

    def validate_pacing_plan_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan workflow_state_machine invariants and path_progress bounds [5.0, 51.0]."""
        lrp_wostma_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_wostma_pacing_issues.append("LRP-wostma-05: missing pacing_plan_id")
        if self.path_progress_wostma < 5.0 or self.path_progress_wostma > 51.0:
            lrp_wostma_pacing_issues.append(f"LRP-wostma-05: path_progress={self.path_progress_wostma} outside [5.0, 51.0]")
        if self.learning_paths_wostma_stage not in LRP_WORKFLOW_STATE_MACHINE_STATES:
            lrp_wostma_pacing_issues.append(f"LRP-wostma-05: invalid stage {self.learning_paths_wostma_stage}")
        return len(lrp_wostma_pacing_issues) == 0, lrp_wostma_pacing_issues


class LearningPathsWorkflowStateMachinePacingPlanProcessor:
    """Finite State Machine Engine processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 51
    LRP_PACING_PLAN_FACTOR = 1.63

    def __init__(self):
        self._lrp_wostma_pacing_registry: Dict[str, LearningPathsWorkflowStateMachinePacingPlanRecord] = {}
        self._lrp_wostma_pacing_audit: List[str] = []

    def upsert_pacing_plan_wostma(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsWorkflowStateMachinePacingPlanRecord:
        """Create or update PacingPlan record with path_progress in workflow_state_machine."""
        lrp_wostma_pacing_rec = LearningPathsWorkflowStateMachinePacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_wostma_stage=stage,
            path_progress_wostma=float(value),
        )
        self._lrp_wostma_pacing_registry[rec_id] = lrp_wostma_pacing_rec
        self._lrp_wostma_pacing_audit.append(f"LRP:wostma:PacingPlan:{rec_id}={value:.2f}")
        return lrp_wostma_pacing_rec

    def evaluate_pacing_plan_cohort(self, lrp_wostma_pacing_samples: List[float]) -> Dict[str, Any]:
        """Compute PacingPlan cohort dispersion and z-score outlier count."""
        if not lrp_wostma_pacing_samples:
            return {"entity": "PacingPlan", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_wostma_pacing_scaled = [round((v * self.LRP_PACING_PLAN_FACTOR) + 4.2, 4) for v in lrp_wostma_pacing_samples]
        lrp_wostma_pacing_n = len(lrp_wostma_pacing_scaled)
        lrp_wostma_pacing_mean = sum(lrp_wostma_pacing_scaled) / float(lrp_wostma_pacing_n)
        lrp_wostma_pacing_var = sum((x - lrp_wostma_pacing_mean) ** 2 for x in lrp_wostma_pacing_scaled) / float(lrp_wostma_pacing_n)
        lrp_wostma_pacing_std = math.sqrt(lrp_wostma_pacing_var) or 1e-6
        lrp_wostma_pacing_outliers = sum(1 for x in lrp_wostma_pacing_scaled if abs(x - lrp_wostma_pacing_mean) > 2.0 * lrp_wostma_pacing_std)
        return {
            "entity": "PacingPlan",
            "metric": "path_progress",
            "count": lrp_wostma_pacing_n,
            "mean": round(lrp_wostma_pacing_mean, 4),
            "std_dev": round(lrp_wostma_pacing_std, 4),
            "outliers": lrp_wostma_pacing_outliers,
        }

    def filter_pacing_plan_above_wostma(self, min_path_progress: float = 19.0) -> List[LearningPathsWorkflowStateMachinePacingPlanRecord]:
        """Return PacingPlan records in workflow_state_machine where path_progress_wostma >= threshold."""
        return [r for r in self._lrp_wostma_pacing_registry.values() if r.path_progress_wostma >= min_path_progress]

    def export_pacing_plan_snapshot_wostma(self) -> str:
        """Serialize PacingPlan workflow_state_machine registry state as JSON snapshot."""
        lrp_wostma_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_wostma_stage,
                "path_progress": r.path_progress_wostma,
                "score": r.compute_pacing_plan_score_wostma(),
            }
            for r in self._lrp_wostma_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "workflow_state_machine", "entity": "PacingPlan", "rows": lrp_wostma_pacing_rows}, indent=2)

@dataclass
class LearningPathsWorkflowStateMachineExitCredentialRecord:
    """Finite State Machine Engine record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_wostma_stage: str = "STARTED"
    branch_cost_wostma: float = 16.1
    lrp_wostma_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "wostma", "exit_credential"])
    lrp_wostma_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_wostma(self, weight: float = 1.8) -> float:
        """Evaluate wostma weighted branch_cost score for ExitCredential."""
        lrp_wostma_exit_c_raw = (self.branch_cost_wostma * weight) + 0.1
        lrp_wostma_exit_c_clamped = max(16.0, min(80.0, lrp_wostma_exit_c_raw))
        return round(lrp_wostma_exit_c_clamped, 4)

    def validate_exit_credential_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential workflow_state_machine invariants and branch_cost bounds [16.0, 80.0]."""
        lrp_wostma_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_wostma_exit_c_issues.append("LRP-wostma-06: missing exit_credential_id")
        if self.branch_cost_wostma < 16.0 or self.branch_cost_wostma > 80.0:
            lrp_wostma_exit_c_issues.append(f"LRP-wostma-06: branch_cost={self.branch_cost_wostma} outside [16.0, 80.0]")
        if self.learning_paths_wostma_stage not in LRP_WORKFLOW_STATE_MACHINE_STATES:
            lrp_wostma_exit_c_issues.append(f"LRP-wostma-06: invalid stage {self.learning_paths_wostma_stage}")
        return len(lrp_wostma_exit_c_issues) == 0, lrp_wostma_exit_c_issues


class LearningPathsWorkflowStateMachineExitCredentialProcessor:
    """Finite State Machine Engine processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 80
    LRP_EXIT_CREDENTIAL_FACTOR = 1.8

    def __init__(self):
        self._lrp_wostma_exit_c_registry: Dict[str, LearningPathsWorkflowStateMachineExitCredentialRecord] = {}
        self._lrp_wostma_exit_c_audit: List[str] = []

    def upsert_exit_credential_wostma(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsWorkflowStateMachineExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in workflow_state_machine."""
        lrp_wostma_exit_c_rec = LearningPathsWorkflowStateMachineExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_wostma_stage=stage,
            branch_cost_wostma=float(value),
        )
        self._lrp_wostma_exit_c_registry[rec_id] = lrp_wostma_exit_c_rec
        self._lrp_wostma_exit_c_audit.append(f"LRP:wostma:ExitCredential:{rec_id}={value:.2f}")
        return lrp_wostma_exit_c_rec

    def smooth_exit_credential_series(self, lrp_wostma_exit_c_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over ExitCredential branch_cost time series."""
        if not lrp_wostma_exit_c_series:
            return {"entity": "ExitCredential", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        lrp_wostma_exit_c_ema = lrp_wostma_exit_c_series[0] * self.LRP_EXIT_CREDENTIAL_FACTOR
        lrp_wostma_exit_c_prev = lrp_wostma_exit_c_ema
        for lrp_wostma_exit_c_pt in lrp_wostma_exit_c_series[1:]:
            lrp_wostma_exit_c_prev = lrp_wostma_exit_c_ema
            lrp_wostma_exit_c_adj = (lrp_wostma_exit_c_pt * self.LRP_EXIT_CREDENTIAL_FACTOR) + 0.1
            lrp_wostma_exit_c_ema = (alpha * lrp_wostma_exit_c_adj) + ((1.0 - alpha) * lrp_wostma_exit_c_ema)
        return {
            "entity": "ExitCredential",
            "metric": "branch_cost",
            "ema": round(lrp_wostma_exit_c_ema, 4),
            "slope": round(lrp_wostma_exit_c_ema - lrp_wostma_exit_c_prev, 4),
        }

    def filter_exit_credential_above_wostma(self, min_branch_cost: float = 33.5) -> List[LearningPathsWorkflowStateMachineExitCredentialRecord]:
        """Return ExitCredential records in workflow_state_machine where branch_cost_wostma >= threshold."""
        return [r for r in self._lrp_wostma_exit_c_registry.values() if r.branch_cost_wostma >= min_branch_cost]

    def export_exit_credential_snapshot_wostma(self) -> str:
        """Serialize ExitCredential workflow_state_machine registry state as JSON snapshot."""
        lrp_wostma_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_wostma_stage,
                "branch_cost": r.branch_cost_wostma,
                "score": r.compute_exit_credential_score_wostma(),
            }
            for r in self._lrp_wostma_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "workflow_state_machine", "entity": "ExitCredential", "rows": lrp_wostma_exit_c_rows}, indent=2)
