"""Enterprise LMS Learning Paths: Performance Telemetry Collector.

Domain Code: LRP | Module: learning_paths.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_TELEMETRY_COLLECTOR_VERSION = "2.6.7"
LRP_TELEMETRY_COLLECTOR_SEED = 307
LRP_TELEMETRY_COLLECTOR_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_TELEMETRY_COLLECTOR_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsTelemetryCollectorDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.32
    branch_cost: float = 1.35
    completion_eta: float = 47.0
    skill_gain: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_telemetry_collector_307"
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

class LearningPathsTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Learning Paths (LRP)."""

    def __init__(self, window_limit: int = 207):
        self.window_limit = window_limit
        self._learning_paths_samples: Dict[str, List[float]] = defaultdict(list)
        self._learning_paths_counters: Dict[str, int] = defaultdict(int)

    def record_adaptive_node_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._learning_paths_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._learning_paths_counters[operation] += 1

    def percentiles_milestone_gate(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for MilestoneGate."""
        vals = sorted(self._learning_paths_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class LearningPathsTelemetryCollectorAdaptiveNodeRecord:
    """Performance Telemetry Collector record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_teco_stage: str = "RECOMMENDED"
    path_progress_teco: float = 10.8
    lrp_teco_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "teco", "adaptive_node"])
    lrp_teco_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_teco(self, weight: float = 1.52) -> float:
        """Evaluate teco weighted path_progress score for AdaptiveNode."""
        lrp_teco_adapti_raw = (self.path_progress_teco * weight) + 2.8
        lrp_teco_adapti_clamped = max(8.0, min(57.0, lrp_teco_adapti_raw))
        return round(lrp_teco_adapti_clamped, 4)

    def validate_adaptive_node_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode telemetry_collector invariants and path_progress bounds [8.0, 57.0]."""
        lrp_teco_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_teco_adapti_issues.append("LRP-teco-01: missing adaptive_node_id")
        if self.path_progress_teco < 8.0 or self.path_progress_teco > 57.0:
            lrp_teco_adapti_issues.append(f"LRP-teco-01: path_progress={self.path_progress_teco} outside [8.0, 57.0]")
        if self.learning_paths_teco_stage not in LRP_TELEMETRY_COLLECTOR_STATES:
            lrp_teco_adapti_issues.append(f"LRP-teco-01: invalid stage {self.learning_paths_teco_stage}")
        return len(lrp_teco_adapti_issues) == 0, lrp_teco_adapti_issues


class LearningPathsTelemetryCollectorAdaptiveNodeProcessor:
    """Performance Telemetry Collector processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 57
    LRP_ADAPTIVE_NODE_FACTOR = 1.52

    def __init__(self):
        self._lrp_teco_adapti_registry: Dict[str, LearningPathsTelemetryCollectorAdaptiveNodeRecord] = {}
        self._lrp_teco_adapti_audit: List[str] = []

    def upsert_adaptive_node_teco(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsTelemetryCollectorAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in telemetry_collector."""
        lrp_teco_adapti_rec = LearningPathsTelemetryCollectorAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_teco_stage=stage,
            path_progress_teco=float(value),
        )
        self._lrp_teco_adapti_registry[rec_id] = lrp_teco_adapti_rec
        self._lrp_teco_adapti_audit.append(f"LRP:teco:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_teco_adapti_rec

    def quantiles_adaptive_node_band(self, lrp_teco_adapti_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AdaptiveNode path_progress."""
        if not lrp_teco_adapti_values:
            return {"entity": "AdaptiveNode", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_teco_adapti_sorted = sorted(round(v * self.LRP_ADAPTIVE_NODE_FACTOR + 2.8, 4) for v in lrp_teco_adapti_values)
        lrp_teco_adapti_k = len(lrp_teco_adapti_sorted) - 1
        lrp_teco_adapti_p25 = lrp_teco_adapti_sorted[int(0.25 * lrp_teco_adapti_k)]
        lrp_teco_adapti_p50 = lrp_teco_adapti_sorted[int(0.50 * lrp_teco_adapti_k)]
        lrp_teco_adapti_p90 = lrp_teco_adapti_sorted[int(0.90 * lrp_teco_adapti_k)]
        return {
            "entity": "AdaptiveNode",
            "metric": "path_progress",
            "p25": lrp_teco_adapti_p25,
            "p50": lrp_teco_adapti_p50,
            "p90": lrp_teco_adapti_p90,
        }

    def filter_adaptive_node_above_teco(self, min_path_progress: float = 8.0) -> List[LearningPathsTelemetryCollectorAdaptiveNodeRecord]:
        """Return AdaptiveNode records in telemetry_collector where path_progress_teco >= threshold."""
        return [r for r in self._lrp_teco_adapti_registry.values() if r.path_progress_teco >= min_path_progress]

    def export_adaptive_node_snapshot_teco(self) -> str:
        """Serialize AdaptiveNode telemetry_collector registry state as JSON snapshot."""
        lrp_teco_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_teco_stage,
                "path_progress": r.path_progress_teco,
                "score": r.compute_adaptive_node_score_teco(),
            }
            for r in self._lrp_teco_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "telemetry_collector", "entity": "AdaptiveNode", "rows": lrp_teco_adapti_rows}, indent=2)

@dataclass
class LearningPathsTelemetryCollectorMilestoneGateRecord:
    """Performance Telemetry Collector record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_teco_stage: str = "STARTED"
    branch_cost_teco: float = 19.6
    lrp_teco_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "teco", "milestone_gate"])
    lrp_teco_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_teco(self, weight: float = 1.69) -> float:
        """Evaluate teco weighted branch_cost score for MilestoneGate."""
        lrp_teco_milest_raw = (self.branch_cost_teco * weight) + 0.6
        lrp_teco_milest_clamped = max(19.0, min(86.0, lrp_teco_milest_raw))
        return round(lrp_teco_milest_clamped, 4)

    def validate_milestone_gate_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate telemetry_collector invariants and branch_cost bounds [19.0, 86.0]."""
        lrp_teco_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_teco_milest_issues.append("LRP-teco-02: missing milestone_gate_id")
        if self.branch_cost_teco < 19.0 or self.branch_cost_teco > 86.0:
            lrp_teco_milest_issues.append(f"LRP-teco-02: branch_cost={self.branch_cost_teco} outside [19.0, 86.0]")
        if self.learning_paths_teco_stage not in LRP_TELEMETRY_COLLECTOR_STATES:
            lrp_teco_milest_issues.append(f"LRP-teco-02: invalid stage {self.learning_paths_teco_stage}")
        return len(lrp_teco_milest_issues) == 0, lrp_teco_milest_issues


class LearningPathsTelemetryCollectorMilestoneGateProcessor:
    """Performance Telemetry Collector processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 86
    LRP_MILESTONE_GATE_FACTOR = 1.69

    def __init__(self):
        self._lrp_teco_milest_registry: Dict[str, LearningPathsTelemetryCollectorMilestoneGateRecord] = {}
        self._lrp_teco_milest_audit: List[str] = []

    def upsert_milestone_gate_teco(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsTelemetryCollectorMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in telemetry_collector."""
        lrp_teco_milest_rec = LearningPathsTelemetryCollectorMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_teco_stage=stage,
            branch_cost_teco=float(value),
        )
        self._lrp_teco_milest_registry[rec_id] = lrp_teco_milest_rec
        self._lrp_teco_milest_audit.append(f"LRP:teco:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_teco_milest_rec

    def audit_milestone_gate_drift(self, lrp_teco_milest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MilestoneGate threshold drift and integrity digest."""
        lrp_teco_milest_breaches = [x for x in lrp_teco_milest_obs if x < 19.0 or x > 86.0]
        lrp_teco_milest_digest_src = f"LRP:teco:MilestoneGate:{len(lrp_teco_milest_obs)}:{len(lrp_teco_milest_breaches)}"
        lrp_teco_milest_digest = hashlib.sha256(lrp_teco_milest_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_teco_milest_ratio = round(len(lrp_teco_milest_breaches) / float(len(lrp_teco_milest_obs)), 4) if lrp_teco_milest_obs else 0.0
        return {
            "entity": "MilestoneGate",
            "total": len(lrp_teco_milest_obs),
            "breaches": len(lrp_teco_milest_breaches),
            "breach_ratio": lrp_teco_milest_ratio,
            "digest": lrp_teco_milest_digest,
        }

    def filter_milestone_gate_above_teco(self, min_branch_cost: float = 22.5) -> List[LearningPathsTelemetryCollectorMilestoneGateRecord]:
        """Return MilestoneGate records in telemetry_collector where branch_cost_teco >= threshold."""
        return [r for r in self._lrp_teco_milest_registry.values() if r.branch_cost_teco >= min_branch_cost]

    def export_milestone_gate_snapshot_teco(self) -> str:
        """Serialize MilestoneGate telemetry_collector registry state as JSON snapshot."""
        lrp_teco_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_teco_stage,
                "branch_cost": r.branch_cost_teco,
                "score": r.compute_milestone_gate_score_teco(),
            }
            for r in self._lrp_teco_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "telemetry_collector", "entity": "MilestoneGate", "rows": lrp_teco_milest_rows}, indent=2)

@dataclass
class LearningPathsTelemetryCollectorStackableBadgeRecord:
    """Performance Telemetry Collector record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_teco_stage: str = "ADAPTED"
    completion_eta_teco: float = 8.1
    lrp_teco_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "teco", "stackable_badge"])
    lrp_teco_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_teco(self, weight: float = 1.01) -> float:
        """Evaluate teco weighted completion_eta score for StackableBadge."""
        lrp_teco_stacka_raw = (self.completion_eta_teco * weight) + 3.1
        lrp_teco_stacka_clamped = max(5.0, min(115.0, lrp_teco_stacka_raw))
        return round(lrp_teco_stacka_clamped, 4)

    def validate_stackable_badge_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge telemetry_collector invariants and completion_eta bounds [5.0, 115.0]."""
        lrp_teco_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_teco_stacka_issues.append("LRP-teco-03: missing stackable_badge_id")
        if self.completion_eta_teco < 5.0 or self.completion_eta_teco > 115.0:
            lrp_teco_stacka_issues.append(f"LRP-teco-03: completion_eta={self.completion_eta_teco} outside [5.0, 115.0]")
        if self.learning_paths_teco_stage not in LRP_TELEMETRY_COLLECTOR_STATES:
            lrp_teco_stacka_issues.append(f"LRP-teco-03: invalid stage {self.learning_paths_teco_stage}")
        return len(lrp_teco_stacka_issues) == 0, lrp_teco_stacka_issues


class LearningPathsTelemetryCollectorStackableBadgeProcessor:
    """Performance Telemetry Collector processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 115
    LRP_STACKABLE_BADGE_FACTOR = 1.01

    def __init__(self):
        self._lrp_teco_stacka_registry: Dict[str, LearningPathsTelemetryCollectorStackableBadgeRecord] = {}
        self._lrp_teco_stacka_audit: List[str] = []

    def upsert_stackable_badge_teco(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsTelemetryCollectorStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in telemetry_collector."""
        lrp_teco_stacka_rec = LearningPathsTelemetryCollectorStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_teco_stage=stage,
            completion_eta_teco=float(value),
        )
        self._lrp_teco_stacka_registry[rec_id] = lrp_teco_stacka_rec
        self._lrp_teco_stacka_audit.append(f"LRP:teco:StackableBadge:{rec_id}={value:.2f}")
        return lrp_teco_stacka_rec

    def entropy_stackable_badge_buckets(self, lrp_teco_stacka_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for StackableBadge."""
        if not lrp_teco_stacka_points:
            return {"entity": "StackableBadge", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        lrp_teco_stacka_lo, lrp_teco_stacka_hi = min(lrp_teco_stacka_points), max(lrp_teco_stacka_points)
        lrp_teco_stacka_span = (lrp_teco_stacka_hi - lrp_teco_stacka_lo) or 1.0
        lrp_teco_stacka_hist = [0] * bins
        for lrp_teco_stacka_p in lrp_teco_stacka_points:
            lrp_teco_stacka_bi = min(bins - 1, int(((lrp_teco_stacka_p - lrp_teco_stacka_lo) / lrp_teco_stacka_span) * bins))
            lrp_teco_stacka_hist[lrp_teco_stacka_bi] += 1
        lrp_teco_stacka_tot = float(len(lrp_teco_stacka_points))
        lrp_teco_stacka_ent = -sum((c / lrp_teco_stacka_tot) * math.log2(c / lrp_teco_stacka_tot) for c in lrp_teco_stacka_hist if c > 0)
        return {
            "entity": "StackableBadge",
            "bins": lrp_teco_stacka_hist,
            "entropy": round(lrp_teco_stacka_ent, 4),
        }

    def filter_stackable_badge_above_teco(self, min_completion_eta: float = 12.0) -> List[LearningPathsTelemetryCollectorStackableBadgeRecord]:
        """Return StackableBadge records in telemetry_collector where completion_eta_teco >= threshold."""
        return [r for r in self._lrp_teco_stacka_registry.values() if r.completion_eta_teco >= min_completion_eta]

    def export_stackable_badge_snapshot_teco(self) -> str:
        """Serialize StackableBadge telemetry_collector registry state as JSON snapshot."""
        lrp_teco_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_teco_stage,
                "completion_eta": r.completion_eta_teco,
                "score": r.compute_stackable_badge_score_teco(),
            }
            for r in self._lrp_teco_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "telemetry_collector", "entity": "StackableBadge", "rows": lrp_teco_stacka_rows}, indent=2)

@dataclass
class LearningPathsTelemetryCollectorBranchRuleRecord:
    """Performance Telemetry Collector record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_teco_stage: str = "COMPLETED"
    skill_gain_teco: float = 16.9
    lrp_teco_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "teco", "branch_rule"])
    lrp_teco_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_teco(self, weight: float = 1.18) -> float:
        """Evaluate teco weighted skill_gain score for BranchRule."""
        lrp_teco_branch_raw = (self.skill_gain_teco * weight) + 0.9
        lrp_teco_branch_clamped = max(16.0, min(144.0, lrp_teco_branch_raw))
        return round(lrp_teco_branch_clamped, 4)

    def validate_branch_rule_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule telemetry_collector invariants and skill_gain bounds [16.0, 144.0]."""
        lrp_teco_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_teco_branch_issues.append("LRP-teco-04: missing branch_rule_id")
        if self.skill_gain_teco < 16.0 or self.skill_gain_teco > 144.0:
            lrp_teco_branch_issues.append(f"LRP-teco-04: skill_gain={self.skill_gain_teco} outside [16.0, 144.0]")
        if self.learning_paths_teco_stage not in LRP_TELEMETRY_COLLECTOR_STATES:
            lrp_teco_branch_issues.append(f"LRP-teco-04: invalid stage {self.learning_paths_teco_stage}")
        return len(lrp_teco_branch_issues) == 0, lrp_teco_branch_issues


class LearningPathsTelemetryCollectorBranchRuleProcessor:
    """Performance Telemetry Collector processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 144
    LRP_BRANCH_RULE_FACTOR = 1.18

    def __init__(self):
        self._lrp_teco_branch_registry: Dict[str, LearningPathsTelemetryCollectorBranchRuleRecord] = {}
        self._lrp_teco_branch_audit: List[str] = []

    def upsert_branch_rule_teco(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsTelemetryCollectorBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in telemetry_collector."""
        lrp_teco_branch_rec = LearningPathsTelemetryCollectorBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_teco_stage=stage,
            skill_gain_teco=float(value),
        )
        self._lrp_teco_branch_registry[rec_id] = lrp_teco_branch_rec
        self._lrp_teco_branch_audit.append(f"LRP:teco:BranchRule:{rec_id}={value:.2f}")
        return lrp_teco_branch_rec

    def evaluate_branch_rule_cohort(self, lrp_teco_branch_samples: List[float]) -> Dict[str, Any]:
        """Compute BranchRule cohort dispersion and z-score outlier count."""
        if not lrp_teco_branch_samples:
            return {"entity": "BranchRule", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_teco_branch_scaled = [round((v * self.LRP_BRANCH_RULE_FACTOR) + 0.9, 4) for v in lrp_teco_branch_samples]
        lrp_teco_branch_n = len(lrp_teco_branch_scaled)
        lrp_teco_branch_mean = sum(lrp_teco_branch_scaled) / float(lrp_teco_branch_n)
        lrp_teco_branch_var = sum((x - lrp_teco_branch_mean) ** 2 for x in lrp_teco_branch_scaled) / float(lrp_teco_branch_n)
        lrp_teco_branch_std = math.sqrt(lrp_teco_branch_var) or 1e-6
        lrp_teco_branch_outliers = sum(1 for x in lrp_teco_branch_scaled if abs(x - lrp_teco_branch_mean) > 2.0 * lrp_teco_branch_std)
        return {
            "entity": "BranchRule",
            "metric": "skill_gain",
            "count": lrp_teco_branch_n,
            "mean": round(lrp_teco_branch_mean, 4),
            "std_dev": round(lrp_teco_branch_std, 4),
            "outliers": lrp_teco_branch_outliers,
        }

    def filter_branch_rule_above_teco(self, min_skill_gain: float = 26.5) -> List[LearningPathsTelemetryCollectorBranchRuleRecord]:
        """Return BranchRule records in telemetry_collector where skill_gain_teco >= threshold."""
        return [r for r in self._lrp_teco_branch_registry.values() if r.skill_gain_teco >= min_skill_gain]

    def export_branch_rule_snapshot_teco(self) -> str:
        """Serialize BranchRule telemetry_collector registry state as JSON snapshot."""
        lrp_teco_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_teco_stage,
                "skill_gain": r.skill_gain_teco,
                "score": r.compute_branch_rule_score_teco(),
            }
            for r in self._lrp_teco_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "telemetry_collector", "entity": "BranchRule", "rows": lrp_teco_branch_rows}, indent=2)

@dataclass
class LearningPathsTelemetryCollectorPacingPlanRecord:
    """Performance Telemetry Collector record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_teco_stage: str = "RECOMMENDED"
    path_progress_teco: float = 5.4
    lrp_teco_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "teco", "pacing_plan"])
    lrp_teco_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_teco(self, weight: float = 1.35) -> float:
        """Evaluate teco weighted path_progress score for PacingPlan."""
        lrp_teco_pacing_raw = (self.path_progress_teco * weight) + 3.4
        lrp_teco_pacing_clamped = max(2.0, min(173.0, lrp_teco_pacing_raw))
        return round(lrp_teco_pacing_clamped, 4)

    def validate_pacing_plan_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan telemetry_collector invariants and path_progress bounds [2.0, 173.0]."""
        lrp_teco_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_teco_pacing_issues.append("LRP-teco-05: missing pacing_plan_id")
        if self.path_progress_teco < 2.0 or self.path_progress_teco > 173.0:
            lrp_teco_pacing_issues.append(f"LRP-teco-05: path_progress={self.path_progress_teco} outside [2.0, 173.0]")
        if self.learning_paths_teco_stage not in LRP_TELEMETRY_COLLECTOR_STATES:
            lrp_teco_pacing_issues.append(f"LRP-teco-05: invalid stage {self.learning_paths_teco_stage}")
        return len(lrp_teco_pacing_issues) == 0, lrp_teco_pacing_issues


class LearningPathsTelemetryCollectorPacingPlanProcessor:
    """Performance Telemetry Collector processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 173
    LRP_PACING_PLAN_FACTOR = 1.35

    def __init__(self):
        self._lrp_teco_pacing_registry: Dict[str, LearningPathsTelemetryCollectorPacingPlanRecord] = {}
        self._lrp_teco_pacing_audit: List[str] = []

    def upsert_pacing_plan_teco(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsTelemetryCollectorPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in telemetry_collector."""
        lrp_teco_pacing_rec = LearningPathsTelemetryCollectorPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_teco_stage=stage,
            path_progress_teco=float(value),
        )
        self._lrp_teco_pacing_registry[rec_id] = lrp_teco_pacing_rec
        self._lrp_teco_pacing_audit.append(f"LRP:teco:PacingPlan:{rec_id}={value:.2f}")
        return lrp_teco_pacing_rec

    def smooth_pacing_plan_series(self, lrp_teco_pacing_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over PacingPlan path_progress time series."""
        if not lrp_teco_pacing_series:
            return {"entity": "PacingPlan", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        lrp_teco_pacing_ema = lrp_teco_pacing_series[0] * self.LRP_PACING_PLAN_FACTOR
        lrp_teco_pacing_prev = lrp_teco_pacing_ema
        for lrp_teco_pacing_pt in lrp_teco_pacing_series[1:]:
            lrp_teco_pacing_prev = lrp_teco_pacing_ema
            lrp_teco_pacing_adj = (lrp_teco_pacing_pt * self.LRP_PACING_PLAN_FACTOR) + 3.4
            lrp_teco_pacing_ema = (alpha * lrp_teco_pacing_adj) + ((1.0 - alpha) * lrp_teco_pacing_ema)
        return {
            "entity": "PacingPlan",
            "metric": "path_progress",
            "ema": round(lrp_teco_pacing_ema, 4),
            "slope": round(lrp_teco_pacing_ema - lrp_teco_pacing_prev, 4),
        }

    def filter_pacing_plan_above_teco(self, min_path_progress: float = 16.0) -> List[LearningPathsTelemetryCollectorPacingPlanRecord]:
        """Return PacingPlan records in telemetry_collector where path_progress_teco >= threshold."""
        return [r for r in self._lrp_teco_pacing_registry.values() if r.path_progress_teco >= min_path_progress]

    def export_pacing_plan_snapshot_teco(self) -> str:
        """Serialize PacingPlan telemetry_collector registry state as JSON snapshot."""
        lrp_teco_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_teco_stage,
                "path_progress": r.path_progress_teco,
                "score": r.compute_pacing_plan_score_teco(),
            }
            for r in self._lrp_teco_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "telemetry_collector", "entity": "PacingPlan", "rows": lrp_teco_pacing_rows}, indent=2)

@dataclass
class LearningPathsTelemetryCollectorExitCredentialRecord:
    """Performance Telemetry Collector record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_teco_stage: str = "STARTED"
    branch_cost_teco: float = 14.2
    lrp_teco_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "teco", "exit_credential"])
    lrp_teco_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_teco(self, weight: float = 1.52) -> float:
        """Evaluate teco weighted branch_cost score for ExitCredential."""
        lrp_teco_exit_c_raw = (self.branch_cost_teco * weight) + 1.2
        lrp_teco_exit_c_clamped = max(13.0, min(52.0, lrp_teco_exit_c_raw))
        return round(lrp_teco_exit_c_clamped, 4)

    def validate_exit_credential_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential telemetry_collector invariants and branch_cost bounds [13.0, 52.0]."""
        lrp_teco_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_teco_exit_c_issues.append("LRP-teco-06: missing exit_credential_id")
        if self.branch_cost_teco < 13.0 or self.branch_cost_teco > 52.0:
            lrp_teco_exit_c_issues.append(f"LRP-teco-06: branch_cost={self.branch_cost_teco} outside [13.0, 52.0]")
        if self.learning_paths_teco_stage not in LRP_TELEMETRY_COLLECTOR_STATES:
            lrp_teco_exit_c_issues.append(f"LRP-teco-06: invalid stage {self.learning_paths_teco_stage}")
        return len(lrp_teco_exit_c_issues) == 0, lrp_teco_exit_c_issues


class LearningPathsTelemetryCollectorExitCredentialProcessor:
    """Performance Telemetry Collector processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 52
    LRP_EXIT_CREDENTIAL_FACTOR = 1.52

    def __init__(self):
        self._lrp_teco_exit_c_registry: Dict[str, LearningPathsTelemetryCollectorExitCredentialRecord] = {}
        self._lrp_teco_exit_c_audit: List[str] = []

    def upsert_exit_credential_teco(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsTelemetryCollectorExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in telemetry_collector."""
        lrp_teco_exit_c_rec = LearningPathsTelemetryCollectorExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_teco_stage=stage,
            branch_cost_teco=float(value),
        )
        self._lrp_teco_exit_c_registry[rec_id] = lrp_teco_exit_c_rec
        self._lrp_teco_exit_c_audit.append(f"LRP:teco:ExitCredential:{rec_id}={value:.2f}")
        return lrp_teco_exit_c_rec

    def quantiles_exit_credential_band(self, lrp_teco_exit_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExitCredential branch_cost."""
        if not lrp_teco_exit_c_values:
            return {"entity": "ExitCredential", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_teco_exit_c_sorted = sorted(round(v * self.LRP_EXIT_CREDENTIAL_FACTOR + 1.2, 4) for v in lrp_teco_exit_c_values)
        lrp_teco_exit_c_k = len(lrp_teco_exit_c_sorted) - 1
        lrp_teco_exit_c_p25 = lrp_teco_exit_c_sorted[int(0.25 * lrp_teco_exit_c_k)]
        lrp_teco_exit_c_p50 = lrp_teco_exit_c_sorted[int(0.50 * lrp_teco_exit_c_k)]
        lrp_teco_exit_c_p90 = lrp_teco_exit_c_sorted[int(0.90 * lrp_teco_exit_c_k)]
        return {
            "entity": "ExitCredential",
            "metric": "branch_cost",
            "p25": lrp_teco_exit_c_p25,
            "p50": lrp_teco_exit_c_p50,
            "p90": lrp_teco_exit_c_p90,
        }

    def filter_exit_credential_above_teco(self, min_branch_cost: float = 30.5) -> List[LearningPathsTelemetryCollectorExitCredentialRecord]:
        """Return ExitCredential records in telemetry_collector where branch_cost_teco >= threshold."""
        return [r for r in self._lrp_teco_exit_c_registry.values() if r.branch_cost_teco >= min_branch_cost]

    def export_exit_credential_snapshot_teco(self) -> str:
        """Serialize ExitCredential telemetry_collector registry state as JSON snapshot."""
        lrp_teco_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_teco_stage,
                "branch_cost": r.branch_cost_teco,
                "score": r.compute_exit_credential_score_teco(),
            }
            for r in self._lrp_teco_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "telemetry_collector", "entity": "ExitCredential", "rows": lrp_teco_exit_c_rows}, indent=2)
