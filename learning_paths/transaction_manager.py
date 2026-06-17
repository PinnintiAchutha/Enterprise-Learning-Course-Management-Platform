"""Enterprise LMS Learning Paths: Transaction & Rollback Manager.

Domain Code: LRP | Module: learning_paths.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_TRANSACTION_MANAGER_VERSION = "2.6.7"
LRP_TRANSACTION_MANAGER_SEED = 237
LRP_TRANSACTION_MANAGER_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_TRANSACTION_MANAGER_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsTransactionManagerDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.62
    branch_cost: float = 2.35
    completion_eta: float = 67.0
    skill_gain: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_transaction_manager_237"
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

class LearningPathsTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Learning Paths (LRP)."""

    def __init__(self):
        self._learning_paths_locks: Dict[str, str] = {}
        self._learning_paths_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_adaptive_node_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on AdaptiveNode resource_key for tx_id."""
        holder = self._learning_paths_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._learning_paths_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._learning_paths_journal)
        return True

    def record_milestone_gate_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._learning_paths_journal.append((tx_id, key, dict(previous_state)))

    def rollback_milestone_gate(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo MilestoneGate mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._learning_paths_journal) > mark:
            j_tx, j_key, prev = self._learning_paths_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._learning_paths_locks.items() if v == tx_id]:
            del self._learning_paths_locks[rk]
        return reverted

@dataclass
class LearningPathsTransactionManagerAdaptiveNodeRecord:
    """Transaction & Rollback Manager record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_trma_stage: str = "RECOMMENDED"
    path_progress_trma: float = 13.6
    lrp_trma_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "trma", "adaptive_node"])
    lrp_trma_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_trma(self, weight: float = 1.67) -> float:
        """Evaluate trma weighted path_progress score for AdaptiveNode."""
        lrp_trma_adapti_raw = (self.path_progress_trma * weight) + 0.6
        lrp_trma_adapti_clamped = max(13.0, min(137.0, lrp_trma_adapti_raw))
        return round(lrp_trma_adapti_clamped, 4)

    def validate_adaptive_node_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode transaction_manager invariants and path_progress bounds [13.0, 137.0]."""
        lrp_trma_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_trma_adapti_issues.append("LRP-trma-01: missing adaptive_node_id")
        if self.path_progress_trma < 13.0 or self.path_progress_trma > 137.0:
            lrp_trma_adapti_issues.append(f"LRP-trma-01: path_progress={self.path_progress_trma} outside [13.0, 137.0]")
        if self.learning_paths_trma_stage not in LRP_TRANSACTION_MANAGER_STATES:
            lrp_trma_adapti_issues.append(f"LRP-trma-01: invalid stage {self.learning_paths_trma_stage}")
        return len(lrp_trma_adapti_issues) == 0, lrp_trma_adapti_issues


class LearningPathsTransactionManagerAdaptiveNodeProcessor:
    """Transaction & Rollback Manager processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 137
    LRP_ADAPTIVE_NODE_FACTOR = 1.67

    def __init__(self):
        self._lrp_trma_adapti_registry: Dict[str, LearningPathsTransactionManagerAdaptiveNodeRecord] = {}
        self._lrp_trma_adapti_audit: List[str] = []

    def upsert_adaptive_node_trma(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsTransactionManagerAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in transaction_manager."""
        lrp_trma_adapti_rec = LearningPathsTransactionManagerAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_trma_stage=stage,
            path_progress_trma=float(value),
        )
        self._lrp_trma_adapti_registry[rec_id] = lrp_trma_adapti_rec
        self._lrp_trma_adapti_audit.append(f"LRP:trma:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_trma_adapti_rec

    def quantiles_adaptive_node_band(self, lrp_trma_adapti_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AdaptiveNode path_progress."""
        if not lrp_trma_adapti_values:
            return {"entity": "AdaptiveNode", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_trma_adapti_sorted = sorted(round(v * self.LRP_ADAPTIVE_NODE_FACTOR + 0.6, 4) for v in lrp_trma_adapti_values)
        lrp_trma_adapti_k = len(lrp_trma_adapti_sorted) - 1
        lrp_trma_adapti_p25 = lrp_trma_adapti_sorted[int(0.25 * lrp_trma_adapti_k)]
        lrp_trma_adapti_p50 = lrp_trma_adapti_sorted[int(0.50 * lrp_trma_adapti_k)]
        lrp_trma_adapti_p90 = lrp_trma_adapti_sorted[int(0.90 * lrp_trma_adapti_k)]
        return {
            "entity": "AdaptiveNode",
            "metric": "path_progress",
            "p25": lrp_trma_adapti_p25,
            "p50": lrp_trma_adapti_p50,
            "p90": lrp_trma_adapti_p90,
        }

    def filter_adaptive_node_above_trma(self, min_path_progress: float = 13.0) -> List[LearningPathsTransactionManagerAdaptiveNodeRecord]:
        """Return AdaptiveNode records in transaction_manager where path_progress_trma >= threshold."""
        return [r for r in self._lrp_trma_adapti_registry.values() if r.path_progress_trma >= min_path_progress]

    def export_adaptive_node_snapshot_trma(self) -> str:
        """Serialize AdaptiveNode transaction_manager registry state as JSON snapshot."""
        lrp_trma_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_trma_stage,
                "path_progress": r.path_progress_trma,
                "score": r.compute_adaptive_node_score_trma(),
            }
            for r in self._lrp_trma_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "transaction_manager", "entity": "AdaptiveNode", "rows": lrp_trma_adapti_rows}, indent=2)

@dataclass
class LearningPathsTransactionManagerMilestoneGateRecord:
    """Transaction & Rollback Manager record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_trma_stage: str = "STARTED"
    branch_cost_trma: float = 24.8
    lrp_trma_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "trma", "milestone_gate"])
    lrp_trma_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_trma(self, weight: float = 1.84) -> float:
        """Evaluate trma weighted branch_cost score for MilestoneGate."""
        lrp_trma_milest_raw = (self.branch_cost_trma * weight) + 0.8
        lrp_trma_milest_clamped = max(24.0, min(166.0, lrp_trma_milest_raw))
        return round(lrp_trma_milest_clamped, 4)

    def validate_milestone_gate_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate transaction_manager invariants and branch_cost bounds [24.0, 166.0]."""
        lrp_trma_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_trma_milest_issues.append("LRP-trma-02: missing milestone_gate_id")
        if self.branch_cost_trma < 24.0 or self.branch_cost_trma > 166.0:
            lrp_trma_milest_issues.append(f"LRP-trma-02: branch_cost={self.branch_cost_trma} outside [24.0, 166.0]")
        if self.learning_paths_trma_stage not in LRP_TRANSACTION_MANAGER_STATES:
            lrp_trma_milest_issues.append(f"LRP-trma-02: invalid stage {self.learning_paths_trma_stage}")
        return len(lrp_trma_milest_issues) == 0, lrp_trma_milest_issues


class LearningPathsTransactionManagerMilestoneGateProcessor:
    """Transaction & Rollback Manager processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 166
    LRP_MILESTONE_GATE_FACTOR = 1.84

    def __init__(self):
        self._lrp_trma_milest_registry: Dict[str, LearningPathsTransactionManagerMilestoneGateRecord] = {}
        self._lrp_trma_milest_audit: List[str] = []

    def upsert_milestone_gate_trma(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsTransactionManagerMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in transaction_manager."""
        lrp_trma_milest_rec = LearningPathsTransactionManagerMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_trma_stage=stage,
            branch_cost_trma=float(value),
        )
        self._lrp_trma_milest_registry[rec_id] = lrp_trma_milest_rec
        self._lrp_trma_milest_audit.append(f"LRP:trma:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_trma_milest_rec

    def audit_milestone_gate_drift(self, lrp_trma_milest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MilestoneGate threshold drift and integrity digest."""
        lrp_trma_milest_breaches = [x for x in lrp_trma_milest_obs if x < 24.0 or x > 166.0]
        lrp_trma_milest_digest_src = f"LRP:trma:MilestoneGate:{len(lrp_trma_milest_obs)}:{len(lrp_trma_milest_breaches)}"
        lrp_trma_milest_digest = hashlib.sha256(lrp_trma_milest_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_trma_milest_ratio = round(len(lrp_trma_milest_breaches) / float(len(lrp_trma_milest_obs)), 4) if lrp_trma_milest_obs else 0.0
        return {
            "entity": "MilestoneGate",
            "total": len(lrp_trma_milest_obs),
            "breaches": len(lrp_trma_milest_breaches),
            "breach_ratio": lrp_trma_milest_ratio,
            "digest": lrp_trma_milest_digest,
        }

    def filter_milestone_gate_above_trma(self, min_branch_cost: float = 27.5) -> List[LearningPathsTransactionManagerMilestoneGateRecord]:
        """Return MilestoneGate records in transaction_manager where branch_cost_trma >= threshold."""
        return [r for r in self._lrp_trma_milest_registry.values() if r.branch_cost_trma >= min_branch_cost]

    def export_milestone_gate_snapshot_trma(self) -> str:
        """Serialize MilestoneGate transaction_manager registry state as JSON snapshot."""
        lrp_trma_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_trma_stage,
                "branch_cost": r.branch_cost_trma,
                "score": r.compute_milestone_gate_score_trma(),
            }
            for r in self._lrp_trma_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "transaction_manager", "entity": "MilestoneGate", "rows": lrp_trma_milest_rows}, indent=2)

@dataclass
class LearningPathsTransactionManagerStackableBadgeRecord:
    """Transaction & Rollback Manager record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_trma_stage: str = "ADAPTED"
    completion_eta_trma: float = 11.0
    lrp_trma_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "trma", "stackable_badge"])
    lrp_trma_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_trma(self, weight: float = 1.16) -> float:
        """Evaluate trma weighted completion_eta score for StackableBadge."""
        lrp_trma_stacka_raw = (self.completion_eta_trma * weight) + 1.0
        lrp_trma_stacka_clamped = max(10.0, min(195.0, lrp_trma_stacka_raw))
        return round(lrp_trma_stacka_clamped, 4)

    def validate_stackable_badge_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge transaction_manager invariants and completion_eta bounds [10.0, 195.0]."""
        lrp_trma_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_trma_stacka_issues.append("LRP-trma-03: missing stackable_badge_id")
        if self.completion_eta_trma < 10.0 or self.completion_eta_trma > 195.0:
            lrp_trma_stacka_issues.append(f"LRP-trma-03: completion_eta={self.completion_eta_trma} outside [10.0, 195.0]")
        if self.learning_paths_trma_stage not in LRP_TRANSACTION_MANAGER_STATES:
            lrp_trma_stacka_issues.append(f"LRP-trma-03: invalid stage {self.learning_paths_trma_stage}")
        return len(lrp_trma_stacka_issues) == 0, lrp_trma_stacka_issues


class LearningPathsTransactionManagerStackableBadgeProcessor:
    """Transaction & Rollback Manager processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 195
    LRP_STACKABLE_BADGE_FACTOR = 1.16

    def __init__(self):
        self._lrp_trma_stacka_registry: Dict[str, LearningPathsTransactionManagerStackableBadgeRecord] = {}
        self._lrp_trma_stacka_audit: List[str] = []

    def upsert_stackable_badge_trma(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsTransactionManagerStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in transaction_manager."""
        lrp_trma_stacka_rec = LearningPathsTransactionManagerStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_trma_stage=stage,
            completion_eta_trma=float(value),
        )
        self._lrp_trma_stacka_registry[rec_id] = lrp_trma_stacka_rec
        self._lrp_trma_stacka_audit.append(f"LRP:trma:StackableBadge:{rec_id}={value:.2f}")
        return lrp_trma_stacka_rec

    def entropy_stackable_badge_buckets(self, lrp_trma_stacka_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for StackableBadge."""
        if not lrp_trma_stacka_points:
            return {"entity": "StackableBadge", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        lrp_trma_stacka_lo, lrp_trma_stacka_hi = min(lrp_trma_stacka_points), max(lrp_trma_stacka_points)
        lrp_trma_stacka_span = (lrp_trma_stacka_hi - lrp_trma_stacka_lo) or 1.0
        lrp_trma_stacka_hist = [0] * bins
        for lrp_trma_stacka_p in lrp_trma_stacka_points:
            lrp_trma_stacka_bi = min(bins - 1, int(((lrp_trma_stacka_p - lrp_trma_stacka_lo) / lrp_trma_stacka_span) * bins))
            lrp_trma_stacka_hist[lrp_trma_stacka_bi] += 1
        lrp_trma_stacka_tot = float(len(lrp_trma_stacka_points))
        lrp_trma_stacka_ent = -sum((c / lrp_trma_stacka_tot) * math.log2(c / lrp_trma_stacka_tot) for c in lrp_trma_stacka_hist if c > 0)
        return {
            "entity": "StackableBadge",
            "bins": lrp_trma_stacka_hist,
            "entropy": round(lrp_trma_stacka_ent, 4),
        }

    def filter_stackable_badge_above_trma(self, min_completion_eta: float = 17.0) -> List[LearningPathsTransactionManagerStackableBadgeRecord]:
        """Return StackableBadge records in transaction_manager where completion_eta_trma >= threshold."""
        return [r for r in self._lrp_trma_stacka_registry.values() if r.completion_eta_trma >= min_completion_eta]

    def export_stackable_badge_snapshot_trma(self) -> str:
        """Serialize StackableBadge transaction_manager registry state as JSON snapshot."""
        lrp_trma_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_trma_stage,
                "completion_eta": r.completion_eta_trma,
                "score": r.compute_stackable_badge_score_trma(),
            }
            for r in self._lrp_trma_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "transaction_manager", "entity": "StackableBadge", "rows": lrp_trma_stacka_rows}, indent=2)

@dataclass
class LearningPathsTransactionManagerBranchRuleRecord:
    """Transaction & Rollback Manager record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_trma_stage: str = "COMPLETED"
    skill_gain_trma: float = 22.2
    lrp_trma_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "trma", "branch_rule"])
    lrp_trma_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_trma(self, weight: float = 1.33) -> float:
        """Evaluate trma weighted skill_gain score for BranchRule."""
        lrp_trma_branch_raw = (self.skill_gain_trma * weight) + 1.2
        lrp_trma_branch_clamped = max(21.0, min(74.0, lrp_trma_branch_raw))
        return round(lrp_trma_branch_clamped, 4)

    def validate_branch_rule_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule transaction_manager invariants and skill_gain bounds [21.0, 74.0]."""
        lrp_trma_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_trma_branch_issues.append("LRP-trma-04: missing branch_rule_id")
        if self.skill_gain_trma < 21.0 or self.skill_gain_trma > 74.0:
            lrp_trma_branch_issues.append(f"LRP-trma-04: skill_gain={self.skill_gain_trma} outside [21.0, 74.0]")
        if self.learning_paths_trma_stage not in LRP_TRANSACTION_MANAGER_STATES:
            lrp_trma_branch_issues.append(f"LRP-trma-04: invalid stage {self.learning_paths_trma_stage}")
        return len(lrp_trma_branch_issues) == 0, lrp_trma_branch_issues


class LearningPathsTransactionManagerBranchRuleProcessor:
    """Transaction & Rollback Manager processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 74
    LRP_BRANCH_RULE_FACTOR = 1.33

    def __init__(self):
        self._lrp_trma_branch_registry: Dict[str, LearningPathsTransactionManagerBranchRuleRecord] = {}
        self._lrp_trma_branch_audit: List[str] = []

    def upsert_branch_rule_trma(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsTransactionManagerBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in transaction_manager."""
        lrp_trma_branch_rec = LearningPathsTransactionManagerBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_trma_stage=stage,
            skill_gain_trma=float(value),
        )
        self._lrp_trma_branch_registry[rec_id] = lrp_trma_branch_rec
        self._lrp_trma_branch_audit.append(f"LRP:trma:BranchRule:{rec_id}={value:.2f}")
        return lrp_trma_branch_rec

    def evaluate_branch_rule_cohort(self, lrp_trma_branch_samples: List[float]) -> Dict[str, Any]:
        """Compute BranchRule cohort dispersion and z-score outlier count."""
        if not lrp_trma_branch_samples:
            return {"entity": "BranchRule", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_trma_branch_scaled = [round((v * self.LRP_BRANCH_RULE_FACTOR) + 1.2, 4) for v in lrp_trma_branch_samples]
        lrp_trma_branch_n = len(lrp_trma_branch_scaled)
        lrp_trma_branch_mean = sum(lrp_trma_branch_scaled) / float(lrp_trma_branch_n)
        lrp_trma_branch_var = sum((x - lrp_trma_branch_mean) ** 2 for x in lrp_trma_branch_scaled) / float(lrp_trma_branch_n)
        lrp_trma_branch_std = math.sqrt(lrp_trma_branch_var) or 1e-6
        lrp_trma_branch_outliers = sum(1 for x in lrp_trma_branch_scaled if abs(x - lrp_trma_branch_mean) > 2.0 * lrp_trma_branch_std)
        return {
            "entity": "BranchRule",
            "metric": "skill_gain",
            "count": lrp_trma_branch_n,
            "mean": round(lrp_trma_branch_mean, 4),
            "std_dev": round(lrp_trma_branch_std, 4),
            "outliers": lrp_trma_branch_outliers,
        }

    def filter_branch_rule_above_trma(self, min_skill_gain: float = 31.5) -> List[LearningPathsTransactionManagerBranchRuleRecord]:
        """Return BranchRule records in transaction_manager where skill_gain_trma >= threshold."""
        return [r for r in self._lrp_trma_branch_registry.values() if r.skill_gain_trma >= min_skill_gain]

    def export_branch_rule_snapshot_trma(self) -> str:
        """Serialize BranchRule transaction_manager registry state as JSON snapshot."""
        lrp_trma_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_trma_stage,
                "skill_gain": r.skill_gain_trma,
                "score": r.compute_branch_rule_score_trma(),
            }
            for r in self._lrp_trma_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "transaction_manager", "entity": "BranchRule", "rows": lrp_trma_branch_rows}, indent=2)

@dataclass
class LearningPathsTransactionManagerPacingPlanRecord:
    """Transaction & Rollback Manager record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_trma_stage: str = "RECOMMENDED"
    path_progress_trma: float = 8.4
    lrp_trma_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "trma", "pacing_plan"])
    lrp_trma_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_trma(self, weight: float = 1.5) -> float:
        """Evaluate trma weighted path_progress score for PacingPlan."""
        lrp_trma_pacing_raw = (self.path_progress_trma * weight) + 1.4
        lrp_trma_pacing_clamped = max(7.0, min(103.0, lrp_trma_pacing_raw))
        return round(lrp_trma_pacing_clamped, 4)

    def validate_pacing_plan_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan transaction_manager invariants and path_progress bounds [7.0, 103.0]."""
        lrp_trma_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_trma_pacing_issues.append("LRP-trma-05: missing pacing_plan_id")
        if self.path_progress_trma < 7.0 or self.path_progress_trma > 103.0:
            lrp_trma_pacing_issues.append(f"LRP-trma-05: path_progress={self.path_progress_trma} outside [7.0, 103.0]")
        if self.learning_paths_trma_stage not in LRP_TRANSACTION_MANAGER_STATES:
            lrp_trma_pacing_issues.append(f"LRP-trma-05: invalid stage {self.learning_paths_trma_stage}")
        return len(lrp_trma_pacing_issues) == 0, lrp_trma_pacing_issues


class LearningPathsTransactionManagerPacingPlanProcessor:
    """Transaction & Rollback Manager processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 103
    LRP_PACING_PLAN_FACTOR = 1.5

    def __init__(self):
        self._lrp_trma_pacing_registry: Dict[str, LearningPathsTransactionManagerPacingPlanRecord] = {}
        self._lrp_trma_pacing_audit: List[str] = []

    def upsert_pacing_plan_trma(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsTransactionManagerPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in transaction_manager."""
        lrp_trma_pacing_rec = LearningPathsTransactionManagerPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_trma_stage=stage,
            path_progress_trma=float(value),
        )
        self._lrp_trma_pacing_registry[rec_id] = lrp_trma_pacing_rec
        self._lrp_trma_pacing_audit.append(f"LRP:trma:PacingPlan:{rec_id}={value:.2f}")
        return lrp_trma_pacing_rec

    def smooth_pacing_plan_series(self, lrp_trma_pacing_series: List[float], alpha: float = 0.16) -> Dict[str, Any]:
        """Apply exponential smoothing over PacingPlan path_progress time series."""
        if not lrp_trma_pacing_series:
            return {"entity": "PacingPlan", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        lrp_trma_pacing_ema = lrp_trma_pacing_series[0] * self.LRP_PACING_PLAN_FACTOR
        lrp_trma_pacing_prev = lrp_trma_pacing_ema
        for lrp_trma_pacing_pt in lrp_trma_pacing_series[1:]:
            lrp_trma_pacing_prev = lrp_trma_pacing_ema
            lrp_trma_pacing_adj = (lrp_trma_pacing_pt * self.LRP_PACING_PLAN_FACTOR) + 1.4
            lrp_trma_pacing_ema = (alpha * lrp_trma_pacing_adj) + ((1.0 - alpha) * lrp_trma_pacing_ema)
        return {
            "entity": "PacingPlan",
            "metric": "path_progress",
            "ema": round(lrp_trma_pacing_ema, 4),
            "slope": round(lrp_trma_pacing_ema - lrp_trma_pacing_prev, 4),
        }

    def filter_pacing_plan_above_trma(self, min_path_progress: float = 21.0) -> List[LearningPathsTransactionManagerPacingPlanRecord]:
        """Return PacingPlan records in transaction_manager where path_progress_trma >= threshold."""
        return [r for r in self._lrp_trma_pacing_registry.values() if r.path_progress_trma >= min_path_progress]

    def export_pacing_plan_snapshot_trma(self) -> str:
        """Serialize PacingPlan transaction_manager registry state as JSON snapshot."""
        lrp_trma_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_trma_stage,
                "path_progress": r.path_progress_trma,
                "score": r.compute_pacing_plan_score_trma(),
            }
            for r in self._lrp_trma_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "transaction_manager", "entity": "PacingPlan", "rows": lrp_trma_pacing_rows}, indent=2)

@dataclass
class LearningPathsTransactionManagerExitCredentialRecord:
    """Transaction & Rollback Manager record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_trma_stage: str = "STARTED"
    branch_cost_trma: float = 19.6
    lrp_trma_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "trma", "exit_credential"])
    lrp_trma_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_trma(self, weight: float = 1.67) -> float:
        """Evaluate trma weighted branch_cost score for ExitCredential."""
        lrp_trma_exit_c_raw = (self.branch_cost_trma * weight) + 1.6
        lrp_trma_exit_c_clamped = max(18.0, min(132.0, lrp_trma_exit_c_raw))
        return round(lrp_trma_exit_c_clamped, 4)

    def validate_exit_credential_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential transaction_manager invariants and branch_cost bounds [18.0, 132.0]."""
        lrp_trma_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_trma_exit_c_issues.append("LRP-trma-06: missing exit_credential_id")
        if self.branch_cost_trma < 18.0 or self.branch_cost_trma > 132.0:
            lrp_trma_exit_c_issues.append(f"LRP-trma-06: branch_cost={self.branch_cost_trma} outside [18.0, 132.0]")
        if self.learning_paths_trma_stage not in LRP_TRANSACTION_MANAGER_STATES:
            lrp_trma_exit_c_issues.append(f"LRP-trma-06: invalid stage {self.learning_paths_trma_stage}")
        return len(lrp_trma_exit_c_issues) == 0, lrp_trma_exit_c_issues


class LearningPathsTransactionManagerExitCredentialProcessor:
    """Transaction & Rollback Manager processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 132
    LRP_EXIT_CREDENTIAL_FACTOR = 1.67

    def __init__(self):
        self._lrp_trma_exit_c_registry: Dict[str, LearningPathsTransactionManagerExitCredentialRecord] = {}
        self._lrp_trma_exit_c_audit: List[str] = []

    def upsert_exit_credential_trma(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsTransactionManagerExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in transaction_manager."""
        lrp_trma_exit_c_rec = LearningPathsTransactionManagerExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_trma_stage=stage,
            branch_cost_trma=float(value),
        )
        self._lrp_trma_exit_c_registry[rec_id] = lrp_trma_exit_c_rec
        self._lrp_trma_exit_c_audit.append(f"LRP:trma:ExitCredential:{rec_id}={value:.2f}")
        return lrp_trma_exit_c_rec

    def quantiles_exit_credential_band(self, lrp_trma_exit_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExitCredential branch_cost."""
        if not lrp_trma_exit_c_values:
            return {"entity": "ExitCredential", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_trma_exit_c_sorted = sorted(round(v * self.LRP_EXIT_CREDENTIAL_FACTOR + 1.6, 4) for v in lrp_trma_exit_c_values)
        lrp_trma_exit_c_k = len(lrp_trma_exit_c_sorted) - 1
        lrp_trma_exit_c_p25 = lrp_trma_exit_c_sorted[int(0.25 * lrp_trma_exit_c_k)]
        lrp_trma_exit_c_p50 = lrp_trma_exit_c_sorted[int(0.50 * lrp_trma_exit_c_k)]
        lrp_trma_exit_c_p90 = lrp_trma_exit_c_sorted[int(0.90 * lrp_trma_exit_c_k)]
        return {
            "entity": "ExitCredential",
            "metric": "branch_cost",
            "p25": lrp_trma_exit_c_p25,
            "p50": lrp_trma_exit_c_p50,
            "p90": lrp_trma_exit_c_p90,
        }

    def filter_exit_credential_above_trma(self, min_branch_cost: float = 35.5) -> List[LearningPathsTransactionManagerExitCredentialRecord]:
        """Return ExitCredential records in transaction_manager where branch_cost_trma >= threshold."""
        return [r for r in self._lrp_trma_exit_c_registry.values() if r.branch_cost_trma >= min_branch_cost]

    def export_exit_credential_snapshot_trma(self) -> str:
        """Serialize ExitCredential transaction_manager registry state as JSON snapshot."""
        lrp_trma_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_trma_stage,
                "branch_cost": r.branch_cost_trma,
                "score": r.compute_exit_credential_score_trma(),
            }
            for r in self._lrp_trma_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "transaction_manager", "entity": "ExitCredential", "rows": lrp_trma_exit_c_rows}, indent=2)
