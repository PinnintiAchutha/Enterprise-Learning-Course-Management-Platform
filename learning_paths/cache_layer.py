"""Enterprise LMS Learning Paths: Distributed Cache Adapter.

Domain Code: LRP | Module: learning_paths.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_CACHE_LAYER_VERSION = "2.6.2"
LRP_CACHE_LAYER_SEED = 272
LRP_CACHE_LAYER_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_CACHE_LAYER_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsCacheLayerDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.47
    branch_cost: float = 1.1
    completion_eta: float = 12.0
    skill_gain: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_cache_layer_272"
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

class LearningPathsCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Learning Paths (LRP)."""

    def __init__(self, max_entries: int = 528, default_ttl: float = 212.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._learning_paths_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_adaptive_node(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store AdaptiveNode payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._learning_paths_store:
            self._learning_paths_store.move_to_end(key)
        self._learning_paths_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._learning_paths_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._learning_paths_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_adaptive_node(self, key: str, default: Any = None) -> Any:
        """Fetch cached AdaptiveNode entry if present and unexpired."""
        entry = self._learning_paths_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._learning_paths_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._learning_paths_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_milestone_gate_tag(self, tag: str) -> int:
        """Invalidate all MilestoneGate keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._learning_paths_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_lrp(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "learning_paths",
            "entries": len(self._learning_paths_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class LearningPathsCacheLayerAdaptiveNodeRecord:
    """Distributed Cache Adapter record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_cala_stage: str = "RECOMMENDED"
    path_progress_cala: float = 24.7
    lrp_cala_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "cala", "adaptive_node"])
    lrp_cala_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_cala(self, weight: float = 1.17) -> float:
        """Evaluate cala weighted path_progress score for AdaptiveNode."""
        lrp_cala_adapti_raw = (self.path_progress_cala * weight) + 1.7
        lrp_cala_adapti_clamped = max(23.0, min(172.0, lrp_cala_adapti_raw))
        return round(lrp_cala_adapti_clamped, 4)

    def validate_adaptive_node_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode cache_layer invariants and path_progress bounds [23.0, 172.0]."""
        lrp_cala_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_cala_adapti_issues.append("LRP-cala-01: missing adaptive_node_id")
        if self.path_progress_cala < 23.0 or self.path_progress_cala > 172.0:
            lrp_cala_adapti_issues.append(f"LRP-cala-01: path_progress={self.path_progress_cala} outside [23.0, 172.0]")
        if self.learning_paths_cala_stage not in LRP_CACHE_LAYER_STATES:
            lrp_cala_adapti_issues.append(f"LRP-cala-01: invalid stage {self.learning_paths_cala_stage}")
        return len(lrp_cala_adapti_issues) == 0, lrp_cala_adapti_issues


class LearningPathsCacheLayerAdaptiveNodeProcessor:
    """Distributed Cache Adapter processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 172
    LRP_ADAPTIVE_NODE_FACTOR = 1.17

    def __init__(self):
        self._lrp_cala_adapti_registry: Dict[str, LearningPathsCacheLayerAdaptiveNodeRecord] = {}
        self._lrp_cala_adapti_audit: List[str] = []

    def upsert_adaptive_node_cala(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsCacheLayerAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in cache_layer."""
        lrp_cala_adapti_rec = LearningPathsCacheLayerAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_cala_stage=stage,
            path_progress_cala=float(value),
        )
        self._lrp_cala_adapti_registry[rec_id] = lrp_cala_adapti_rec
        self._lrp_cala_adapti_audit.append(f"LRP:cala:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_cala_adapti_rec

    def quantiles_adaptive_node_band(self, lrp_cala_adapti_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for AdaptiveNode path_progress."""
        if not lrp_cala_adapti_values:
            return {"entity": "AdaptiveNode", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_cala_adapti_sorted = sorted(round(v * self.LRP_ADAPTIVE_NODE_FACTOR + 1.7, 4) for v in lrp_cala_adapti_values)
        lrp_cala_adapti_k = len(lrp_cala_adapti_sorted) - 1
        lrp_cala_adapti_p25 = lrp_cala_adapti_sorted[int(0.25 * lrp_cala_adapti_k)]
        lrp_cala_adapti_p50 = lrp_cala_adapti_sorted[int(0.50 * lrp_cala_adapti_k)]
        lrp_cala_adapti_p90 = lrp_cala_adapti_sorted[int(0.90 * lrp_cala_adapti_k)]
        return {
            "entity": "AdaptiveNode",
            "metric": "path_progress",
            "p25": lrp_cala_adapti_p25,
            "p50": lrp_cala_adapti_p50,
            "p90": lrp_cala_adapti_p90,
        }

    def filter_adaptive_node_above_cala(self, min_path_progress: float = 23.0) -> List[LearningPathsCacheLayerAdaptiveNodeRecord]:
        """Return AdaptiveNode records in cache_layer where path_progress_cala >= threshold."""
        return [r for r in self._lrp_cala_adapti_registry.values() if r.path_progress_cala >= min_path_progress]

    def export_adaptive_node_snapshot_cala(self) -> str:
        """Serialize AdaptiveNode cache_layer registry state as JSON snapshot."""
        lrp_cala_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_cala_stage,
                "path_progress": r.path_progress_cala,
                "score": r.compute_adaptive_node_score_cala(),
            }
            for r in self._lrp_cala_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "cache_layer", "entity": "AdaptiveNode", "rows": lrp_cala_adapti_rows}, indent=2)

@dataclass
class LearningPathsCacheLayerMilestoneGateRecord:
    """Distributed Cache Adapter record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_cala_stage: str = "STARTED"
    branch_cost_cala: float = 9.7
    lrp_cala_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "cala", "milestone_gate"])
    lrp_cala_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_cala(self, weight: float = 1.34) -> float:
        """Evaluate cala weighted branch_cost score for MilestoneGate."""
        lrp_cala_milest_raw = (self.branch_cost_cala * weight) + 0.7
        lrp_cala_milest_clamped = max(9.0, min(51.0, lrp_cala_milest_raw))
        return round(lrp_cala_milest_clamped, 4)

    def validate_milestone_gate_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate cache_layer invariants and branch_cost bounds [9.0, 51.0]."""
        lrp_cala_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_cala_milest_issues.append("LRP-cala-02: missing milestone_gate_id")
        if self.branch_cost_cala < 9.0 or self.branch_cost_cala > 51.0:
            lrp_cala_milest_issues.append(f"LRP-cala-02: branch_cost={self.branch_cost_cala} outside [9.0, 51.0]")
        if self.learning_paths_cala_stage not in LRP_CACHE_LAYER_STATES:
            lrp_cala_milest_issues.append(f"LRP-cala-02: invalid stage {self.learning_paths_cala_stage}")
        return len(lrp_cala_milest_issues) == 0, lrp_cala_milest_issues


class LearningPathsCacheLayerMilestoneGateProcessor:
    """Distributed Cache Adapter processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 51
    LRP_MILESTONE_GATE_FACTOR = 1.34

    def __init__(self):
        self._lrp_cala_milest_registry: Dict[str, LearningPathsCacheLayerMilestoneGateRecord] = {}
        self._lrp_cala_milest_audit: List[str] = []

    def upsert_milestone_gate_cala(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsCacheLayerMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in cache_layer."""
        lrp_cala_milest_rec = LearningPathsCacheLayerMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_cala_stage=stage,
            branch_cost_cala=float(value),
        )
        self._lrp_cala_milest_registry[rec_id] = lrp_cala_milest_rec
        self._lrp_cala_milest_audit.append(f"LRP:cala:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_cala_milest_rec

    def audit_milestone_gate_drift(self, lrp_cala_milest_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MilestoneGate threshold drift and integrity digest."""
        lrp_cala_milest_breaches = [x for x in lrp_cala_milest_obs if x < 9.0 or x > 51.0]
        lrp_cala_milest_digest_src = f"LRP:cala:MilestoneGate:{len(lrp_cala_milest_obs)}:{len(lrp_cala_milest_breaches)}"
        lrp_cala_milest_digest = hashlib.sha256(lrp_cala_milest_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_cala_milest_ratio = round(len(lrp_cala_milest_breaches) / float(len(lrp_cala_milest_obs)), 4) if lrp_cala_milest_obs else 0.0
        return {
            "entity": "MilestoneGate",
            "total": len(lrp_cala_milest_obs),
            "breaches": len(lrp_cala_milest_breaches),
            "breach_ratio": lrp_cala_milest_ratio,
            "digest": lrp_cala_milest_digest,
        }

    def filter_milestone_gate_above_cala(self, min_branch_cost: float = 12.5) -> List[LearningPathsCacheLayerMilestoneGateRecord]:
        """Return MilestoneGate records in cache_layer where branch_cost_cala >= threshold."""
        return [r for r in self._lrp_cala_milest_registry.values() if r.branch_cost_cala >= min_branch_cost]

    def export_milestone_gate_snapshot_cala(self) -> str:
        """Serialize MilestoneGate cache_layer registry state as JSON snapshot."""
        lrp_cala_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_cala_stage,
                "branch_cost": r.branch_cost_cala,
                "score": r.compute_milestone_gate_score_cala(),
            }
            for r in self._lrp_cala_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "cache_layer", "entity": "MilestoneGate", "rows": lrp_cala_milest_rows}, indent=2)

@dataclass
class LearningPathsCacheLayerStackableBadgeRecord:
    """Distributed Cache Adapter record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_cala_stage: str = "ADAPTED"
    completion_eta_cala: float = 24.4
    lrp_cala_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "cala", "stackable_badge"])
    lrp_cala_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_cala(self, weight: float = 1.51) -> float:
        """Evaluate cala weighted completion_eta score for StackableBadge."""
        lrp_cala_stacka_raw = (self.completion_eta_cala * weight) + 4.4
        lrp_cala_stacka_clamped = max(20.0, min(80.0, lrp_cala_stacka_raw))
        return round(lrp_cala_stacka_clamped, 4)

    def validate_stackable_badge_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge cache_layer invariants and completion_eta bounds [20.0, 80.0]."""
        lrp_cala_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_cala_stacka_issues.append("LRP-cala-03: missing stackable_badge_id")
        if self.completion_eta_cala < 20.0 or self.completion_eta_cala > 80.0:
            lrp_cala_stacka_issues.append(f"LRP-cala-03: completion_eta={self.completion_eta_cala} outside [20.0, 80.0]")
        if self.learning_paths_cala_stage not in LRP_CACHE_LAYER_STATES:
            lrp_cala_stacka_issues.append(f"LRP-cala-03: invalid stage {self.learning_paths_cala_stage}")
        return len(lrp_cala_stacka_issues) == 0, lrp_cala_stacka_issues


class LearningPathsCacheLayerStackableBadgeProcessor:
    """Distributed Cache Adapter processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 80
    LRP_STACKABLE_BADGE_FACTOR = 1.51

    def __init__(self):
        self._lrp_cala_stacka_registry: Dict[str, LearningPathsCacheLayerStackableBadgeRecord] = {}
        self._lrp_cala_stacka_audit: List[str] = []

    def upsert_stackable_badge_cala(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsCacheLayerStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in cache_layer."""
        lrp_cala_stacka_rec = LearningPathsCacheLayerStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_cala_stage=stage,
            completion_eta_cala=float(value),
        )
        self._lrp_cala_stacka_registry[rec_id] = lrp_cala_stacka_rec
        self._lrp_cala_stacka_audit.append(f"LRP:cala:StackableBadge:{rec_id}={value:.2f}")
        return lrp_cala_stacka_rec

    def entropy_stackable_badge_buckets(self, lrp_cala_stacka_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for StackableBadge."""
        if not lrp_cala_stacka_points:
            return {"entity": "StackableBadge", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        lrp_cala_stacka_lo, lrp_cala_stacka_hi = min(lrp_cala_stacka_points), max(lrp_cala_stacka_points)
        lrp_cala_stacka_span = (lrp_cala_stacka_hi - lrp_cala_stacka_lo) or 1.0
        lrp_cala_stacka_hist = [0] * bins
        for lrp_cala_stacka_p in lrp_cala_stacka_points:
            lrp_cala_stacka_bi = min(bins - 1, int(((lrp_cala_stacka_p - lrp_cala_stacka_lo) / lrp_cala_stacka_span) * bins))
            lrp_cala_stacka_hist[lrp_cala_stacka_bi] += 1
        lrp_cala_stacka_tot = float(len(lrp_cala_stacka_points))
        lrp_cala_stacka_ent = -sum((c / lrp_cala_stacka_tot) * math.log2(c / lrp_cala_stacka_tot) for c in lrp_cala_stacka_hist if c > 0)
        return {
            "entity": "StackableBadge",
            "bins": lrp_cala_stacka_hist,
            "entropy": round(lrp_cala_stacka_ent, 4),
        }

    def filter_stackable_badge_above_cala(self, min_completion_eta: float = 27.0) -> List[LearningPathsCacheLayerStackableBadgeRecord]:
        """Return StackableBadge records in cache_layer where completion_eta_cala >= threshold."""
        return [r for r in self._lrp_cala_stacka_registry.values() if r.completion_eta_cala >= min_completion_eta]

    def export_stackable_badge_snapshot_cala(self) -> str:
        """Serialize StackableBadge cache_layer registry state as JSON snapshot."""
        lrp_cala_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_cala_stage,
                "completion_eta": r.completion_eta_cala,
                "score": r.compute_stackable_badge_score_cala(),
            }
            for r in self._lrp_cala_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "cache_layer", "entity": "StackableBadge", "rows": lrp_cala_stacka_rows}, indent=2)

@dataclass
class LearningPathsCacheLayerBranchRuleRecord:
    """Distributed Cache Adapter record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_cala_stage: str = "COMPLETED"
    skill_gain_cala: float = 9.4
    lrp_cala_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "cala", "branch_rule"])
    lrp_cala_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_cala(self, weight: float = 1.68) -> float:
        """Evaluate cala weighted skill_gain score for BranchRule."""
        lrp_cala_branch_raw = (self.skill_gain_cala * weight) + 3.4
        lrp_cala_branch_clamped = max(6.0, min(109.0, lrp_cala_branch_raw))
        return round(lrp_cala_branch_clamped, 4)

    def validate_branch_rule_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule cache_layer invariants and skill_gain bounds [6.0, 109.0]."""
        lrp_cala_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_cala_branch_issues.append("LRP-cala-04: missing branch_rule_id")
        if self.skill_gain_cala < 6.0 or self.skill_gain_cala > 109.0:
            lrp_cala_branch_issues.append(f"LRP-cala-04: skill_gain={self.skill_gain_cala} outside [6.0, 109.0]")
        if self.learning_paths_cala_stage not in LRP_CACHE_LAYER_STATES:
            lrp_cala_branch_issues.append(f"LRP-cala-04: invalid stage {self.learning_paths_cala_stage}")
        return len(lrp_cala_branch_issues) == 0, lrp_cala_branch_issues


class LearningPathsCacheLayerBranchRuleProcessor:
    """Distributed Cache Adapter processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 109
    LRP_BRANCH_RULE_FACTOR = 1.68

    def __init__(self):
        self._lrp_cala_branch_registry: Dict[str, LearningPathsCacheLayerBranchRuleRecord] = {}
        self._lrp_cala_branch_audit: List[str] = []

    def upsert_branch_rule_cala(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsCacheLayerBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in cache_layer."""
        lrp_cala_branch_rec = LearningPathsCacheLayerBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_cala_stage=stage,
            skill_gain_cala=float(value),
        )
        self._lrp_cala_branch_registry[rec_id] = lrp_cala_branch_rec
        self._lrp_cala_branch_audit.append(f"LRP:cala:BranchRule:{rec_id}={value:.2f}")
        return lrp_cala_branch_rec

    def evaluate_branch_rule_cohort(self, lrp_cala_branch_samples: List[float]) -> Dict[str, Any]:
        """Compute BranchRule cohort dispersion and z-score outlier count."""
        if not lrp_cala_branch_samples:
            return {"entity": "BranchRule", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_cala_branch_scaled = [round((v * self.LRP_BRANCH_RULE_FACTOR) + 3.4, 4) for v in lrp_cala_branch_samples]
        lrp_cala_branch_n = len(lrp_cala_branch_scaled)
        lrp_cala_branch_mean = sum(lrp_cala_branch_scaled) / float(lrp_cala_branch_n)
        lrp_cala_branch_var = sum((x - lrp_cala_branch_mean) ** 2 for x in lrp_cala_branch_scaled) / float(lrp_cala_branch_n)
        lrp_cala_branch_std = math.sqrt(lrp_cala_branch_var) or 1e-6
        lrp_cala_branch_outliers = sum(1 for x in lrp_cala_branch_scaled if abs(x - lrp_cala_branch_mean) > 2.0 * lrp_cala_branch_std)
        return {
            "entity": "BranchRule",
            "metric": "skill_gain",
            "count": lrp_cala_branch_n,
            "mean": round(lrp_cala_branch_mean, 4),
            "std_dev": round(lrp_cala_branch_std, 4),
            "outliers": lrp_cala_branch_outliers,
        }

    def filter_branch_rule_above_cala(self, min_skill_gain: float = 16.5) -> List[LearningPathsCacheLayerBranchRuleRecord]:
        """Return BranchRule records in cache_layer where skill_gain_cala >= threshold."""
        return [r for r in self._lrp_cala_branch_registry.values() if r.skill_gain_cala >= min_skill_gain]

    def export_branch_rule_snapshot_cala(self) -> str:
        """Serialize BranchRule cache_layer registry state as JSON snapshot."""
        lrp_cala_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_cala_stage,
                "skill_gain": r.skill_gain_cala,
                "score": r.compute_branch_rule_score_cala(),
            }
            for r in self._lrp_cala_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "cache_layer", "entity": "BranchRule", "rows": lrp_cala_branch_rows}, indent=2)

@dataclass
class LearningPathsCacheLayerPacingPlanRecord:
    """Distributed Cache Adapter record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_cala_stage: str = "RECOMMENDED"
    path_progress_cala: float = 19.4
    lrp_cala_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "cala", "pacing_plan"])
    lrp_cala_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_cala(self, weight: float = 1.0) -> float:
        """Evaluate cala weighted path_progress score for PacingPlan."""
        lrp_cala_pacing_raw = (self.path_progress_cala * weight) + 2.4
        lrp_cala_pacing_clamped = max(17.0, min(138.0, lrp_cala_pacing_raw))
        return round(lrp_cala_pacing_clamped, 4)

    def validate_pacing_plan_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan cache_layer invariants and path_progress bounds [17.0, 138.0]."""
        lrp_cala_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_cala_pacing_issues.append("LRP-cala-05: missing pacing_plan_id")
        if self.path_progress_cala < 17.0 or self.path_progress_cala > 138.0:
            lrp_cala_pacing_issues.append(f"LRP-cala-05: path_progress={self.path_progress_cala} outside [17.0, 138.0]")
        if self.learning_paths_cala_stage not in LRP_CACHE_LAYER_STATES:
            lrp_cala_pacing_issues.append(f"LRP-cala-05: invalid stage {self.learning_paths_cala_stage}")
        return len(lrp_cala_pacing_issues) == 0, lrp_cala_pacing_issues


class LearningPathsCacheLayerPacingPlanProcessor:
    """Distributed Cache Adapter processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 138
    LRP_PACING_PLAN_FACTOR = 1.0

    def __init__(self):
        self._lrp_cala_pacing_registry: Dict[str, LearningPathsCacheLayerPacingPlanRecord] = {}
        self._lrp_cala_pacing_audit: List[str] = []

    def upsert_pacing_plan_cala(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsCacheLayerPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in cache_layer."""
        lrp_cala_pacing_rec = LearningPathsCacheLayerPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_cala_stage=stage,
            path_progress_cala=float(value),
        )
        self._lrp_cala_pacing_registry[rec_id] = lrp_cala_pacing_rec
        self._lrp_cala_pacing_audit.append(f"LRP:cala:PacingPlan:{rec_id}={value:.2f}")
        return lrp_cala_pacing_rec

    def smooth_pacing_plan_series(self, lrp_cala_pacing_series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over PacingPlan path_progress time series."""
        if not lrp_cala_pacing_series:
            return {"entity": "PacingPlan", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        lrp_cala_pacing_ema = lrp_cala_pacing_series[0] * self.LRP_PACING_PLAN_FACTOR
        lrp_cala_pacing_prev = lrp_cala_pacing_ema
        for lrp_cala_pacing_pt in lrp_cala_pacing_series[1:]:
            lrp_cala_pacing_prev = lrp_cala_pacing_ema
            lrp_cala_pacing_adj = (lrp_cala_pacing_pt * self.LRP_PACING_PLAN_FACTOR) + 2.4
            lrp_cala_pacing_ema = (alpha * lrp_cala_pacing_adj) + ((1.0 - alpha) * lrp_cala_pacing_ema)
        return {
            "entity": "PacingPlan",
            "metric": "path_progress",
            "ema": round(lrp_cala_pacing_ema, 4),
            "slope": round(lrp_cala_pacing_ema - lrp_cala_pacing_prev, 4),
        }

    def filter_pacing_plan_above_cala(self, min_path_progress: float = 31.0) -> List[LearningPathsCacheLayerPacingPlanRecord]:
        """Return PacingPlan records in cache_layer where path_progress_cala >= threshold."""
        return [r for r in self._lrp_cala_pacing_registry.values() if r.path_progress_cala >= min_path_progress]

    def export_pacing_plan_snapshot_cala(self) -> str:
        """Serialize PacingPlan cache_layer registry state as JSON snapshot."""
        lrp_cala_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_cala_stage,
                "path_progress": r.path_progress_cala,
                "score": r.compute_pacing_plan_score_cala(),
            }
            for r in self._lrp_cala_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "cache_layer", "entity": "PacingPlan", "rows": lrp_cala_pacing_rows}, indent=2)

@dataclass
class LearningPathsCacheLayerExitCredentialRecord:
    """Distributed Cache Adapter record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_cala_stage: str = "STARTED"
    branch_cost_cala: float = 4.4
    lrp_cala_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "cala", "exit_credential"])
    lrp_cala_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_cala(self, weight: float = 1.17) -> float:
        """Evaluate cala weighted branch_cost score for ExitCredential."""
        lrp_cala_exit_c_raw = (self.branch_cost_cala * weight) + 1.4
        lrp_cala_exit_c_clamped = max(3.0, min(167.0, lrp_cala_exit_c_raw))
        return round(lrp_cala_exit_c_clamped, 4)

    def validate_exit_credential_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential cache_layer invariants and branch_cost bounds [3.0, 167.0]."""
        lrp_cala_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_cala_exit_c_issues.append("LRP-cala-06: missing exit_credential_id")
        if self.branch_cost_cala < 3.0 or self.branch_cost_cala > 167.0:
            lrp_cala_exit_c_issues.append(f"LRP-cala-06: branch_cost={self.branch_cost_cala} outside [3.0, 167.0]")
        if self.learning_paths_cala_stage not in LRP_CACHE_LAYER_STATES:
            lrp_cala_exit_c_issues.append(f"LRP-cala-06: invalid stage {self.learning_paths_cala_stage}")
        return len(lrp_cala_exit_c_issues) == 0, lrp_cala_exit_c_issues


class LearningPathsCacheLayerExitCredentialProcessor:
    """Distributed Cache Adapter processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 167
    LRP_EXIT_CREDENTIAL_FACTOR = 1.17

    def __init__(self):
        self._lrp_cala_exit_c_registry: Dict[str, LearningPathsCacheLayerExitCredentialRecord] = {}
        self._lrp_cala_exit_c_audit: List[str] = []

    def upsert_exit_credential_cala(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsCacheLayerExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in cache_layer."""
        lrp_cala_exit_c_rec = LearningPathsCacheLayerExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_cala_stage=stage,
            branch_cost_cala=float(value),
        )
        self._lrp_cala_exit_c_registry[rec_id] = lrp_cala_exit_c_rec
        self._lrp_cala_exit_c_audit.append(f"LRP:cala:ExitCredential:{rec_id}={value:.2f}")
        return lrp_cala_exit_c_rec

    def quantiles_exit_credential_band(self, lrp_cala_exit_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExitCredential branch_cost."""
        if not lrp_cala_exit_c_values:
            return {"entity": "ExitCredential", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_cala_exit_c_sorted = sorted(round(v * self.LRP_EXIT_CREDENTIAL_FACTOR + 1.4, 4) for v in lrp_cala_exit_c_values)
        lrp_cala_exit_c_k = len(lrp_cala_exit_c_sorted) - 1
        lrp_cala_exit_c_p25 = lrp_cala_exit_c_sorted[int(0.25 * lrp_cala_exit_c_k)]
        lrp_cala_exit_c_p50 = lrp_cala_exit_c_sorted[int(0.50 * lrp_cala_exit_c_k)]
        lrp_cala_exit_c_p90 = lrp_cala_exit_c_sorted[int(0.90 * lrp_cala_exit_c_k)]
        return {
            "entity": "ExitCredential",
            "metric": "branch_cost",
            "p25": lrp_cala_exit_c_p25,
            "p50": lrp_cala_exit_c_p50,
            "p90": lrp_cala_exit_c_p90,
        }

    def filter_exit_credential_above_cala(self, min_branch_cost: float = 20.5) -> List[LearningPathsCacheLayerExitCredentialRecord]:
        """Return ExitCredential records in cache_layer where branch_cost_cala >= threshold."""
        return [r for r in self._lrp_cala_exit_c_registry.values() if r.branch_cost_cala >= min_branch_cost]

    def export_exit_credential_snapshot_cala(self) -> str:
        """Serialize ExitCredential cache_layer registry state as JSON snapshot."""
        lrp_cala_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_cala_stage,
                "branch_cost": r.branch_cost_cala,
                "score": r.compute_exit_credential_score_cala(),
            }
            for r in self._lrp_cala_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "cache_layer", "entity": "ExitCredential", "rows": lrp_cala_exit_c_rows}, indent=2)
