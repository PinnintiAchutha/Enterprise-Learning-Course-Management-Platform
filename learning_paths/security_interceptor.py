"""Enterprise LMS Learning Paths: Security Boundary Interceptor.

Domain Code: LRP | Module: learning_paths.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_SECURITY_INTERCEPTOR_VERSION = "2.6.1"
LRP_SECURITY_INTERCEPTOR_SEED = 321
LRP_SECURITY_INTERCEPTOR_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_SECURITY_INTERCEPTOR_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsSecurityInterceptorDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.46
    branch_cost: float = 2.05
    completion_eta: float = 61.0
    skill_gain: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_security_interceptor_321"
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

class LearningPathsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Learning Paths (LRP)."""

    def __init__(self, capacity: float = 21.0, refill_per_sec: float = 3.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._learning_paths_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_adaptive_node_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for AdaptiveNode actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._learning_paths_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._learning_paths_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._learning_paths_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_milestone_gate_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from MilestoneGate input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class LearningPathsSecurityInterceptorAdaptiveNodeRecord:
    """Security Boundary Interceptor record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_sein_stage: str = "RECOMMENDED"
    path_progress_sein: float = 24.3
    lrp_sein_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "adaptive_node"])
    lrp_sein_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_sein(self, weight: float = 1.66) -> float:
        """Evaluate sein weighted path_progress score for AdaptiveNode."""
        lrp_sein_adapti_raw = (self.path_progress_sein * weight) + 2.3
        lrp_sein_adapti_clamped = max(22.0, min(71.0, lrp_sein_adapti_raw))
        return round(lrp_sein_adapti_clamped, 4)

    def validate_adaptive_node_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode security_interceptor invariants and path_progress bounds [22.0, 71.0]."""
        lrp_sein_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_sein_adapti_issues.append("LRP-sein-01: missing adaptive_node_id")
        if self.path_progress_sein < 22.0 or self.path_progress_sein > 71.0:
            lrp_sein_adapti_issues.append(f"LRP-sein-01: path_progress={self.path_progress_sein} outside [22.0, 71.0]")
        if self.learning_paths_sein_stage not in LRP_SECURITY_INTERCEPTOR_STATES:
            lrp_sein_adapti_issues.append(f"LRP-sein-01: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_adapti_issues) == 0, lrp_sein_adapti_issues


class LearningPathsSecurityInterceptorAdaptiveNodeProcessor:
    """Security Boundary Interceptor processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 71
    LRP_ADAPTIVE_NODE_FACTOR = 1.66

    def __init__(self):
        self._lrp_sein_adapti_registry: Dict[str, LearningPathsSecurityInterceptorAdaptiveNodeRecord] = {}
        self._lrp_sein_adapti_audit: List[str] = []

    def upsert_adaptive_node_sein(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsSecurityInterceptorAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in security_interceptor."""
        lrp_sein_adapti_rec = LearningPathsSecurityInterceptorAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_sein_stage=stage,
            path_progress_sein=float(value),
        )
        self._lrp_sein_adapti_registry[rec_id] = lrp_sein_adapti_rec
        self._lrp_sein_adapti_audit.append(f"LRP:sein:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_sein_adapti_rec

    def entropy_adaptive_node_buckets(self, lrp_sein_adapti_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for AdaptiveNode."""
        if not lrp_sein_adapti_points:
            return {"entity": "AdaptiveNode", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        lrp_sein_adapti_lo, lrp_sein_adapti_hi = min(lrp_sein_adapti_points), max(lrp_sein_adapti_points)
        lrp_sein_adapti_span = (lrp_sein_adapti_hi - lrp_sein_adapti_lo) or 1.0
        lrp_sein_adapti_hist = [0] * bins
        for lrp_sein_adapti_p in lrp_sein_adapti_points:
            lrp_sein_adapti_bi = min(bins - 1, int(((lrp_sein_adapti_p - lrp_sein_adapti_lo) / lrp_sein_adapti_span) * bins))
            lrp_sein_adapti_hist[lrp_sein_adapti_bi] += 1
        lrp_sein_adapti_tot = float(len(lrp_sein_adapti_points))
        lrp_sein_adapti_ent = -sum((c / lrp_sein_adapti_tot) * math.log2(c / lrp_sein_adapti_tot) for c in lrp_sein_adapti_hist if c > 0)
        return {
            "entity": "AdaptiveNode",
            "bins": lrp_sein_adapti_hist,
            "entropy": round(lrp_sein_adapti_ent, 4),
        }

    def filter_adaptive_node_above_sein(self, min_path_progress: float = 22.0) -> List[LearningPathsSecurityInterceptorAdaptiveNodeRecord]:
        """Return AdaptiveNode records in security_interceptor where path_progress_sein >= threshold."""
        return [r for r in self._lrp_sein_adapti_registry.values() if r.path_progress_sein >= min_path_progress]

    def export_adaptive_node_snapshot_sein(self) -> str:
        """Serialize AdaptiveNode security_interceptor registry state as JSON snapshot."""
        lrp_sein_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_sein_stage,
                "path_progress": r.path_progress_sein,
                "score": r.compute_adaptive_node_score_sein(),
            }
            for r in self._lrp_sein_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "security_interceptor", "entity": "AdaptiveNode", "rows": lrp_sein_adapti_rows}, indent=2)

@dataclass
class LearningPathsSecurityInterceptorMilestoneGateRecord:
    """Security Boundary Interceptor record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_sein_stage: str = "STARTED"
    branch_cost_sein: float = 9.5
    lrp_sein_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "milestone_gate"])
    lrp_sein_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_sein(self, weight: float = 1.83) -> float:
        """Evaluate sein weighted branch_cost score for MilestoneGate."""
        lrp_sein_milest_raw = (self.branch_cost_sein * weight) + 1.5
        lrp_sein_milest_clamped = max(8.0, min(100.0, lrp_sein_milest_raw))
        return round(lrp_sein_milest_clamped, 4)

    def validate_milestone_gate_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate security_interceptor invariants and branch_cost bounds [8.0, 100.0]."""
        lrp_sein_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_sein_milest_issues.append("LRP-sein-02: missing milestone_gate_id")
        if self.branch_cost_sein < 8.0 or self.branch_cost_sein > 100.0:
            lrp_sein_milest_issues.append(f"LRP-sein-02: branch_cost={self.branch_cost_sein} outside [8.0, 100.0]")
        if self.learning_paths_sein_stage not in LRP_SECURITY_INTERCEPTOR_STATES:
            lrp_sein_milest_issues.append(f"LRP-sein-02: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_milest_issues) == 0, lrp_sein_milest_issues


class LearningPathsSecurityInterceptorMilestoneGateProcessor:
    """Security Boundary Interceptor processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 100
    LRP_MILESTONE_GATE_FACTOR = 1.83

    def __init__(self):
        self._lrp_sein_milest_registry: Dict[str, LearningPathsSecurityInterceptorMilestoneGateRecord] = {}
        self._lrp_sein_milest_audit: List[str] = []

    def upsert_milestone_gate_sein(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsSecurityInterceptorMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in security_interceptor."""
        lrp_sein_milest_rec = LearningPathsSecurityInterceptorMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_sein_stage=stage,
            branch_cost_sein=float(value),
        )
        self._lrp_sein_milest_registry[rec_id] = lrp_sein_milest_rec
        self._lrp_sein_milest_audit.append(f"LRP:sein:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_sein_milest_rec

    def evaluate_milestone_gate_cohort(self, lrp_sein_milest_samples: List[float]) -> Dict[str, Any]:
        """Compute MilestoneGate cohort dispersion and z-score outlier count."""
        if not lrp_sein_milest_samples:
            return {"entity": "MilestoneGate", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_sein_milest_scaled = [round((v * self.LRP_MILESTONE_GATE_FACTOR) + 1.5, 4) for v in lrp_sein_milest_samples]
        lrp_sein_milest_n = len(lrp_sein_milest_scaled)
        lrp_sein_milest_mean = sum(lrp_sein_milest_scaled) / float(lrp_sein_milest_n)
        lrp_sein_milest_var = sum((x - lrp_sein_milest_mean) ** 2 for x in lrp_sein_milest_scaled) / float(lrp_sein_milest_n)
        lrp_sein_milest_std = math.sqrt(lrp_sein_milest_var) or 1e-6
        lrp_sein_milest_outliers = sum(1 for x in lrp_sein_milest_scaled if abs(x - lrp_sein_milest_mean) > 2.0 * lrp_sein_milest_std)
        return {
            "entity": "MilestoneGate",
            "metric": "branch_cost",
            "count": lrp_sein_milest_n,
            "mean": round(lrp_sein_milest_mean, 4),
            "std_dev": round(lrp_sein_milest_std, 4),
            "outliers": lrp_sein_milest_outliers,
        }

    def filter_milestone_gate_above_sein(self, min_branch_cost: float = 11.5) -> List[LearningPathsSecurityInterceptorMilestoneGateRecord]:
        """Return MilestoneGate records in security_interceptor where branch_cost_sein >= threshold."""
        return [r for r in self._lrp_sein_milest_registry.values() if r.branch_cost_sein >= min_branch_cost]

    def export_milestone_gate_snapshot_sein(self) -> str:
        """Serialize MilestoneGate security_interceptor registry state as JSON snapshot."""
        lrp_sein_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_sein_stage,
                "branch_cost": r.branch_cost_sein,
                "score": r.compute_milestone_gate_score_sein(),
            }
            for r in self._lrp_sein_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "security_interceptor", "entity": "MilestoneGate", "rows": lrp_sein_milest_rows}, indent=2)

@dataclass
class LearningPathsSecurityInterceptorStackableBadgeRecord:
    """Security Boundary Interceptor record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_sein_stage: str = "ADAPTED"
    completion_eta_sein: float = 19.7
    lrp_sein_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "stackable_badge"])
    lrp_sein_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_sein(self, weight: float = 1.15) -> float:
        """Evaluate sein weighted completion_eta score for StackableBadge."""
        lrp_sein_stacka_raw = (self.completion_eta_sein * weight) + 0.7
        lrp_sein_stacka_clamped = max(19.0, min(129.0, lrp_sein_stacka_raw))
        return round(lrp_sein_stacka_clamped, 4)

    def validate_stackable_badge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge security_interceptor invariants and completion_eta bounds [19.0, 129.0]."""
        lrp_sein_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_sein_stacka_issues.append("LRP-sein-03: missing stackable_badge_id")
        if self.completion_eta_sein < 19.0 or self.completion_eta_sein > 129.0:
            lrp_sein_stacka_issues.append(f"LRP-sein-03: completion_eta={self.completion_eta_sein} outside [19.0, 129.0]")
        if self.learning_paths_sein_stage not in LRP_SECURITY_INTERCEPTOR_STATES:
            lrp_sein_stacka_issues.append(f"LRP-sein-03: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_stacka_issues) == 0, lrp_sein_stacka_issues


class LearningPathsSecurityInterceptorStackableBadgeProcessor:
    """Security Boundary Interceptor processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 129
    LRP_STACKABLE_BADGE_FACTOR = 1.15

    def __init__(self):
        self._lrp_sein_stacka_registry: Dict[str, LearningPathsSecurityInterceptorStackableBadgeRecord] = {}
        self._lrp_sein_stacka_audit: List[str] = []

    def upsert_stackable_badge_sein(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsSecurityInterceptorStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in security_interceptor."""
        lrp_sein_stacka_rec = LearningPathsSecurityInterceptorStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_sein_stage=stage,
            completion_eta_sein=float(value),
        )
        self._lrp_sein_stacka_registry[rec_id] = lrp_sein_stacka_rec
        self._lrp_sein_stacka_audit.append(f"LRP:sein:StackableBadge:{rec_id}={value:.2f}")
        return lrp_sein_stacka_rec

    def smooth_stackable_badge_series(self, lrp_sein_stacka_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over StackableBadge completion_eta time series."""
        if not lrp_sein_stacka_series:
            return {"entity": "StackableBadge", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        lrp_sein_stacka_ema = lrp_sein_stacka_series[0] * self.LRP_STACKABLE_BADGE_FACTOR
        lrp_sein_stacka_prev = lrp_sein_stacka_ema
        for lrp_sein_stacka_pt in lrp_sein_stacka_series[1:]:
            lrp_sein_stacka_prev = lrp_sein_stacka_ema
            lrp_sein_stacka_adj = (lrp_sein_stacka_pt * self.LRP_STACKABLE_BADGE_FACTOR) + 0.7
            lrp_sein_stacka_ema = (alpha * lrp_sein_stacka_adj) + ((1.0 - alpha) * lrp_sein_stacka_ema)
        return {
            "entity": "StackableBadge",
            "metric": "completion_eta",
            "ema": round(lrp_sein_stacka_ema, 4),
            "slope": round(lrp_sein_stacka_ema - lrp_sein_stacka_prev, 4),
        }

    def filter_stackable_badge_above_sein(self, min_completion_eta: float = 26.0) -> List[LearningPathsSecurityInterceptorStackableBadgeRecord]:
        """Return StackableBadge records in security_interceptor where completion_eta_sein >= threshold."""
        return [r for r in self._lrp_sein_stacka_registry.values() if r.completion_eta_sein >= min_completion_eta]

    def export_stackable_badge_snapshot_sein(self) -> str:
        """Serialize StackableBadge security_interceptor registry state as JSON snapshot."""
        lrp_sein_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_sein_stage,
                "completion_eta": r.completion_eta_sein,
                "score": r.compute_stackable_badge_score_sein(),
            }
            for r in self._lrp_sein_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "security_interceptor", "entity": "StackableBadge", "rows": lrp_sein_stacka_rows}, indent=2)

@dataclass
class LearningPathsSecurityInterceptorBranchRuleRecord:
    """Security Boundary Interceptor record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_sein_stage: str = "COMPLETED"
    skill_gain_sein: float = 9.6
    lrp_sein_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "branch_rule"])
    lrp_sein_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_sein(self, weight: float = 1.32) -> float:
        """Evaluate sein weighted skill_gain score for BranchRule."""
        lrp_sein_branch_raw = (self.skill_gain_sein * weight) + 4.6
        lrp_sein_branch_clamped = max(5.0, min(158.0, lrp_sein_branch_raw))
        return round(lrp_sein_branch_clamped, 4)

    def validate_branch_rule_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule security_interceptor invariants and skill_gain bounds [5.0, 158.0]."""
        lrp_sein_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_sein_branch_issues.append("LRP-sein-04: missing branch_rule_id")
        if self.skill_gain_sein < 5.0 or self.skill_gain_sein > 158.0:
            lrp_sein_branch_issues.append(f"LRP-sein-04: skill_gain={self.skill_gain_sein} outside [5.0, 158.0]")
        if self.learning_paths_sein_stage not in LRP_SECURITY_INTERCEPTOR_STATES:
            lrp_sein_branch_issues.append(f"LRP-sein-04: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_branch_issues) == 0, lrp_sein_branch_issues


class LearningPathsSecurityInterceptorBranchRuleProcessor:
    """Security Boundary Interceptor processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 158
    LRP_BRANCH_RULE_FACTOR = 1.32

    def __init__(self):
        self._lrp_sein_branch_registry: Dict[str, LearningPathsSecurityInterceptorBranchRuleRecord] = {}
        self._lrp_sein_branch_audit: List[str] = []

    def upsert_branch_rule_sein(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsSecurityInterceptorBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in security_interceptor."""
        lrp_sein_branch_rec = LearningPathsSecurityInterceptorBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_sein_stage=stage,
            skill_gain_sein=float(value),
        )
        self._lrp_sein_branch_registry[rec_id] = lrp_sein_branch_rec
        self._lrp_sein_branch_audit.append(f"LRP:sein:BranchRule:{rec_id}={value:.2f}")
        return lrp_sein_branch_rec

    def quantiles_branch_rule_band(self, lrp_sein_branch_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for BranchRule skill_gain."""
        if not lrp_sein_branch_values:
            return {"entity": "BranchRule", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_sein_branch_sorted = sorted(round(v * self.LRP_BRANCH_RULE_FACTOR + 4.6, 4) for v in lrp_sein_branch_values)
        lrp_sein_branch_k = len(lrp_sein_branch_sorted) - 1
        lrp_sein_branch_p25 = lrp_sein_branch_sorted[int(0.25 * lrp_sein_branch_k)]
        lrp_sein_branch_p50 = lrp_sein_branch_sorted[int(0.50 * lrp_sein_branch_k)]
        lrp_sein_branch_p90 = lrp_sein_branch_sorted[int(0.90 * lrp_sein_branch_k)]
        return {
            "entity": "BranchRule",
            "metric": "skill_gain",
            "p25": lrp_sein_branch_p25,
            "p50": lrp_sein_branch_p50,
            "p90": lrp_sein_branch_p90,
        }

    def filter_branch_rule_above_sein(self, min_skill_gain: float = 15.5) -> List[LearningPathsSecurityInterceptorBranchRuleRecord]:
        """Return BranchRule records in security_interceptor where skill_gain_sein >= threshold."""
        return [r for r in self._lrp_sein_branch_registry.values() if r.skill_gain_sein >= min_skill_gain]

    def export_branch_rule_snapshot_sein(self) -> str:
        """Serialize BranchRule security_interceptor registry state as JSON snapshot."""
        lrp_sein_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_sein_stage,
                "skill_gain": r.skill_gain_sein,
                "score": r.compute_branch_rule_score_sein(),
            }
            for r in self._lrp_sein_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "security_interceptor", "entity": "BranchRule", "rows": lrp_sein_branch_rows}, indent=2)

@dataclass
class LearningPathsSecurityInterceptorPacingPlanRecord:
    """Security Boundary Interceptor record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_sein_stage: str = "RECOMMENDED"
    path_progress_sein: float = 19.8
    lrp_sein_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "pacing_plan"])
    lrp_sein_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_sein(self, weight: float = 1.49) -> float:
        """Evaluate sein weighted path_progress score for PacingPlan."""
        lrp_sein_pacing_raw = (self.path_progress_sein * weight) + 3.8
        lrp_sein_pacing_clamped = max(16.0, min(187.0, lrp_sein_pacing_raw))
        return round(lrp_sein_pacing_clamped, 4)

    def validate_pacing_plan_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan security_interceptor invariants and path_progress bounds [16.0, 187.0]."""
        lrp_sein_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_sein_pacing_issues.append("LRP-sein-05: missing pacing_plan_id")
        if self.path_progress_sein < 16.0 or self.path_progress_sein > 187.0:
            lrp_sein_pacing_issues.append(f"LRP-sein-05: path_progress={self.path_progress_sein} outside [16.0, 187.0]")
        if self.learning_paths_sein_stage not in LRP_SECURITY_INTERCEPTOR_STATES:
            lrp_sein_pacing_issues.append(f"LRP-sein-05: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_pacing_issues) == 0, lrp_sein_pacing_issues


class LearningPathsSecurityInterceptorPacingPlanProcessor:
    """Security Boundary Interceptor processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 187
    LRP_PACING_PLAN_FACTOR = 1.49

    def __init__(self):
        self._lrp_sein_pacing_registry: Dict[str, LearningPathsSecurityInterceptorPacingPlanRecord] = {}
        self._lrp_sein_pacing_audit: List[str] = []

    def upsert_pacing_plan_sein(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsSecurityInterceptorPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in security_interceptor."""
        lrp_sein_pacing_rec = LearningPathsSecurityInterceptorPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_sein_stage=stage,
            path_progress_sein=float(value),
        )
        self._lrp_sein_pacing_registry[rec_id] = lrp_sein_pacing_rec
        self._lrp_sein_pacing_audit.append(f"LRP:sein:PacingPlan:{rec_id}={value:.2f}")
        return lrp_sein_pacing_rec

    def audit_pacing_plan_drift(self, lrp_sein_pacing_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PacingPlan threshold drift and integrity digest."""
        lrp_sein_pacing_breaches = [x for x in lrp_sein_pacing_obs if x < 16.0 or x > 187.0]
        lrp_sein_pacing_digest_src = f"LRP:sein:PacingPlan:{len(lrp_sein_pacing_obs)}:{len(lrp_sein_pacing_breaches)}"
        lrp_sein_pacing_digest = hashlib.sha256(lrp_sein_pacing_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_sein_pacing_ratio = round(len(lrp_sein_pacing_breaches) / float(len(lrp_sein_pacing_obs)), 4) if lrp_sein_pacing_obs else 0.0
        return {
            "entity": "PacingPlan",
            "total": len(lrp_sein_pacing_obs),
            "breaches": len(lrp_sein_pacing_breaches),
            "breach_ratio": lrp_sein_pacing_ratio,
            "digest": lrp_sein_pacing_digest,
        }

    def filter_pacing_plan_above_sein(self, min_path_progress: float = 30.0) -> List[LearningPathsSecurityInterceptorPacingPlanRecord]:
        """Return PacingPlan records in security_interceptor where path_progress_sein >= threshold."""
        return [r for r in self._lrp_sein_pacing_registry.values() if r.path_progress_sein >= min_path_progress]

    def export_pacing_plan_snapshot_sein(self) -> str:
        """Serialize PacingPlan security_interceptor registry state as JSON snapshot."""
        lrp_sein_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_sein_stage,
                "path_progress": r.path_progress_sein,
                "score": r.compute_pacing_plan_score_sein(),
            }
            for r in self._lrp_sein_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "security_interceptor", "entity": "PacingPlan", "rows": lrp_sein_pacing_rows}, indent=2)

@dataclass
class LearningPathsSecurityInterceptorExitCredentialRecord:
    """Security Boundary Interceptor record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_sein_stage: str = "STARTED"
    branch_cost_sein: float = 5.0
    lrp_sein_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "exit_credential"])
    lrp_sein_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_sein(self, weight: float = 1.66) -> float:
        """Evaluate sein weighted branch_cost score for ExitCredential."""
        lrp_sein_exit_c_raw = (self.branch_cost_sein * weight) + 3.0
        lrp_sein_exit_c_clamped = max(2.0, min(66.0, lrp_sein_exit_c_raw))
        return round(lrp_sein_exit_c_clamped, 4)

    def validate_exit_credential_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential security_interceptor invariants and branch_cost bounds [2.0, 66.0]."""
        lrp_sein_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_sein_exit_c_issues.append("LRP-sein-06: missing exit_credential_id")
        if self.branch_cost_sein < 2.0 or self.branch_cost_sein > 66.0:
            lrp_sein_exit_c_issues.append(f"LRP-sein-06: branch_cost={self.branch_cost_sein} outside [2.0, 66.0]")
        if self.learning_paths_sein_stage not in LRP_SECURITY_INTERCEPTOR_STATES:
            lrp_sein_exit_c_issues.append(f"LRP-sein-06: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_exit_c_issues) == 0, lrp_sein_exit_c_issues


class LearningPathsSecurityInterceptorExitCredentialProcessor:
    """Security Boundary Interceptor processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 66
    LRP_EXIT_CREDENTIAL_FACTOR = 1.66

    def __init__(self):
        self._lrp_sein_exit_c_registry: Dict[str, LearningPathsSecurityInterceptorExitCredentialRecord] = {}
        self._lrp_sein_exit_c_audit: List[str] = []

    def upsert_exit_credential_sein(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsSecurityInterceptorExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in security_interceptor."""
        lrp_sein_exit_c_rec = LearningPathsSecurityInterceptorExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_sein_stage=stage,
            branch_cost_sein=float(value),
        )
        self._lrp_sein_exit_c_registry[rec_id] = lrp_sein_exit_c_rec
        self._lrp_sein_exit_c_audit.append(f"LRP:sein:ExitCredential:{rec_id}={value:.2f}")
        return lrp_sein_exit_c_rec

    def entropy_exit_credential_buckets(self, lrp_sein_exit_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ExitCredential."""
        if not lrp_sein_exit_c_points:
            return {"entity": "ExitCredential", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        lrp_sein_exit_c_lo, lrp_sein_exit_c_hi = min(lrp_sein_exit_c_points), max(lrp_sein_exit_c_points)
        lrp_sein_exit_c_span = (lrp_sein_exit_c_hi - lrp_sein_exit_c_lo) or 1.0
        lrp_sein_exit_c_hist = [0] * bins
        for lrp_sein_exit_c_p in lrp_sein_exit_c_points:
            lrp_sein_exit_c_bi = min(bins - 1, int(((lrp_sein_exit_c_p - lrp_sein_exit_c_lo) / lrp_sein_exit_c_span) * bins))
            lrp_sein_exit_c_hist[lrp_sein_exit_c_bi] += 1
        lrp_sein_exit_c_tot = float(len(lrp_sein_exit_c_points))
        lrp_sein_exit_c_ent = -sum((c / lrp_sein_exit_c_tot) * math.log2(c / lrp_sein_exit_c_tot) for c in lrp_sein_exit_c_hist if c > 0)
        return {
            "entity": "ExitCredential",
            "bins": lrp_sein_exit_c_hist,
            "entropy": round(lrp_sein_exit_c_ent, 4),
        }

    def filter_exit_credential_above_sein(self, min_branch_cost: float = 19.5) -> List[LearningPathsSecurityInterceptorExitCredentialRecord]:
        """Return ExitCredential records in security_interceptor where branch_cost_sein >= threshold."""
        return [r for r in self._lrp_sein_exit_c_registry.values() if r.branch_cost_sein >= min_branch_cost]

    def export_exit_credential_snapshot_sein(self) -> str:
        """Serialize ExitCredential security_interceptor registry state as JSON snapshot."""
        lrp_sein_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_sein_stage,
                "branch_cost": r.branch_cost_sein,
                "score": r.compute_exit_credential_score_sein(),
            }
            for r in self._lrp_sein_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "security_interceptor", "entity": "ExitCredential", "rows": lrp_sein_exit_c_rows}, indent=2)
