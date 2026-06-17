"""Enterprise LMS Learning Paths: Full-Text Search Indexer.

Domain Code: LRP | Module: learning_paths.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for AdaptiveNode, MilestoneGate, and StackableBadge.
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

LRP_SEARCH_INDEXER_VERSION = "2.6.8"
LRP_SEARCH_INDEXER_SEED = 328
LRP_SEARCH_INDEXER_STATES = ('RECOMMENDED', 'STARTED', 'ADAPTED', 'COMPLETED')
LRP_SEARCH_INDEXER_METRICS = ('path_progress', 'branch_cost', 'completion_eta', 'skill_gain')


@dataclass
class LearningPathsSearchIndexerDescriptor:
    """Typed descriptor for Learning Paths AdaptiveNode (LRP)."""
    learning_paths_uid: str = field(default_factory=lambda: f"LRP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "AdaptiveNode"
    lifecycle_state: str = "RECOMMENDED"
    path_progress: float = 0.53
    branch_cost: float = 2.4
    completion_eta: float = 68.0
    skill_gain: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["learning_paths", "lrp", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_lrp(self) -> str:
        """Generate deterministic SHA-256 signature for AdaptiveNode."""
        raw_str = f"{self.learning_paths_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.path_progress:.4f}|lrp_search_indexer_328"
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

class LearningPathsSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Learning Paths (LRP)."""

    def __init__(self):
        self._learning_paths_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_lrp(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_adaptive_node(self, doc_id: str, text: str) -> int:
        """Index AdaptiveNode document text into inverted postings."""
        tokens = self._tokenize_lrp(text)
        self._learning_paths_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_milestone_gate(self, query: str, limit: int = 23) -> List[Tuple[str, float]]:
        """Rank matching MilestoneGate documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_lrp(query)
        n_docs = len(self._learning_paths_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class LearningPathsSearchIndexerAdaptiveNodeRecord:
    """Full-Text Search Indexer record for AdaptiveNode in Learning Paths (LRP)."""
    adaptive_node_id: str
    learning_paths_sein_stage: str = "RECOMMENDED"
    path_progress_sein: float = 8.4
    lrp_sein_adapti_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "adaptive_node"])
    lrp_sein_adapti_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_adaptive_node_score_sein(self, weight: float = 1.73) -> float:
        """Evaluate sein weighted path_progress score for AdaptiveNode."""
        lrp_sein_adapti_raw = (self.path_progress_sein * weight) + 4.4
        lrp_sein_adapti_clamped = max(4.0, min(78.0, lrp_sein_adapti_raw))
        return round(lrp_sein_adapti_clamped, 4)

    def validate_adaptive_node_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify AdaptiveNode search_indexer invariants and path_progress bounds [4.0, 78.0]."""
        lrp_sein_adapti_issues: List[str] = []
        if not self.adaptive_node_id:
            lrp_sein_adapti_issues.append("LRP-sein-01: missing adaptive_node_id")
        if self.path_progress_sein < 4.0 or self.path_progress_sein > 78.0:
            lrp_sein_adapti_issues.append(f"LRP-sein-01: path_progress={self.path_progress_sein} outside [4.0, 78.0]")
        if self.learning_paths_sein_stage not in LRP_SEARCH_INDEXER_STATES:
            lrp_sein_adapti_issues.append(f"LRP-sein-01: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_adapti_issues) == 0, lrp_sein_adapti_issues


class LearningPathsSearchIndexerAdaptiveNodeProcessor:
    """Full-Text Search Indexer processor for AdaptiveNode within Learning Paths (LRP)."""

    LRP_ADAPTIVE_NODE_LIMIT = 78
    LRP_ADAPTIVE_NODE_FACTOR = 1.73

    def __init__(self):
        self._lrp_sein_adapti_registry: Dict[str, LearningPathsSearchIndexerAdaptiveNodeRecord] = {}
        self._lrp_sein_adapti_audit: List[str] = []

    def upsert_adaptive_node_sein(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsSearchIndexerAdaptiveNodeRecord:
        """Create or update AdaptiveNode record with path_progress in search_indexer."""
        lrp_sein_adapti_rec = LearningPathsSearchIndexerAdaptiveNodeRecord(
            adaptive_node_id=rec_id,
            learning_paths_sein_stage=stage,
            path_progress_sein=float(value),
        )
        self._lrp_sein_adapti_registry[rec_id] = lrp_sein_adapti_rec
        self._lrp_sein_adapti_audit.append(f"LRP:sein:AdaptiveNode:{rec_id}={value:.2f}")
        return lrp_sein_adapti_rec

    def evaluate_adaptive_node_cohort(self, lrp_sein_adapti_samples: List[float]) -> Dict[str, Any]:
        """Compute AdaptiveNode cohort dispersion and z-score outlier count."""
        if not lrp_sein_adapti_samples:
            return {"entity": "AdaptiveNode", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_sein_adapti_scaled = [round((v * self.LRP_ADAPTIVE_NODE_FACTOR) + 4.4, 4) for v in lrp_sein_adapti_samples]
        lrp_sein_adapti_n = len(lrp_sein_adapti_scaled)
        lrp_sein_adapti_mean = sum(lrp_sein_adapti_scaled) / float(lrp_sein_adapti_n)
        lrp_sein_adapti_var = sum((x - lrp_sein_adapti_mean) ** 2 for x in lrp_sein_adapti_scaled) / float(lrp_sein_adapti_n)
        lrp_sein_adapti_std = math.sqrt(lrp_sein_adapti_var) or 1e-6
        lrp_sein_adapti_outliers = sum(1 for x in lrp_sein_adapti_scaled if abs(x - lrp_sein_adapti_mean) > 2.0 * lrp_sein_adapti_std)
        return {
            "entity": "AdaptiveNode",
            "metric": "path_progress",
            "count": lrp_sein_adapti_n,
            "mean": round(lrp_sein_adapti_mean, 4),
            "std_dev": round(lrp_sein_adapti_std, 4),
            "outliers": lrp_sein_adapti_outliers,
        }

    def filter_adaptive_node_above_sein(self, min_path_progress: float = 4.0) -> List[LearningPathsSearchIndexerAdaptiveNodeRecord]:
        """Return AdaptiveNode records in search_indexer where path_progress_sein >= threshold."""
        return [r for r in self._lrp_sein_adapti_registry.values() if r.path_progress_sein >= min_path_progress]

    def export_adaptive_node_snapshot_sein(self) -> str:
        """Serialize AdaptiveNode search_indexer registry state as JSON snapshot."""
        lrp_sein_adapti_rows = [
            {
                "id": r.adaptive_node_id,
                "stage": r.learning_paths_sein_stage,
                "path_progress": r.path_progress_sein,
                "score": r.compute_adaptive_node_score_sein(),
            }
            for r in self._lrp_sein_adapti_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "search_indexer", "entity": "AdaptiveNode", "rows": lrp_sein_adapti_rows}, indent=2)

@dataclass
class LearningPathsSearchIndexerMilestoneGateRecord:
    """Full-Text Search Indexer record for MilestoneGate in Learning Paths (LRP)."""
    milestone_gate_id: str
    learning_paths_sein_stage: str = "STARTED"
    branch_cost_sein: float = 19.3
    lrp_sein_milest_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "milestone_gate"])
    lrp_sein_milest_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_milestone_gate_score_sein(self, weight: float = 1.05) -> float:
        """Evaluate sein weighted branch_cost score for MilestoneGate."""
        lrp_sein_milest_raw = (self.branch_cost_sein * weight) + 4.3
        lrp_sein_milest_clamped = max(15.0, min(107.0, lrp_sein_milest_raw))
        return round(lrp_sein_milest_clamped, 4)

    def validate_milestone_gate_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify MilestoneGate search_indexer invariants and branch_cost bounds [15.0, 107.0]."""
        lrp_sein_milest_issues: List[str] = []
        if not self.milestone_gate_id:
            lrp_sein_milest_issues.append("LRP-sein-02: missing milestone_gate_id")
        if self.branch_cost_sein < 15.0 or self.branch_cost_sein > 107.0:
            lrp_sein_milest_issues.append(f"LRP-sein-02: branch_cost={self.branch_cost_sein} outside [15.0, 107.0]")
        if self.learning_paths_sein_stage not in LRP_SEARCH_INDEXER_STATES:
            lrp_sein_milest_issues.append(f"LRP-sein-02: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_milest_issues) == 0, lrp_sein_milest_issues


class LearningPathsSearchIndexerMilestoneGateProcessor:
    """Full-Text Search Indexer processor for MilestoneGate within Learning Paths (LRP)."""

    LRP_MILESTONE_GATE_LIMIT = 107
    LRP_MILESTONE_GATE_FACTOR = 1.05

    def __init__(self):
        self._lrp_sein_milest_registry: Dict[str, LearningPathsSearchIndexerMilestoneGateRecord] = {}
        self._lrp_sein_milest_audit: List[str] = []

    def upsert_milestone_gate_sein(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsSearchIndexerMilestoneGateRecord:
        """Create or update MilestoneGate record with branch_cost in search_indexer."""
        lrp_sein_milest_rec = LearningPathsSearchIndexerMilestoneGateRecord(
            milestone_gate_id=rec_id,
            learning_paths_sein_stage=stage,
            branch_cost_sein=float(value),
        )
        self._lrp_sein_milest_registry[rec_id] = lrp_sein_milest_rec
        self._lrp_sein_milest_audit.append(f"LRP:sein:MilestoneGate:{rec_id}={value:.2f}")
        return lrp_sein_milest_rec

    def smooth_milestone_gate_series(self, lrp_sein_milest_series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over MilestoneGate branch_cost time series."""
        if not lrp_sein_milest_series:
            return {"entity": "MilestoneGate", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        lrp_sein_milest_ema = lrp_sein_milest_series[0] * self.LRP_MILESTONE_GATE_FACTOR
        lrp_sein_milest_prev = lrp_sein_milest_ema
        for lrp_sein_milest_pt in lrp_sein_milest_series[1:]:
            lrp_sein_milest_prev = lrp_sein_milest_ema
            lrp_sein_milest_adj = (lrp_sein_milest_pt * self.LRP_MILESTONE_GATE_FACTOR) + 4.3
            lrp_sein_milest_ema = (alpha * lrp_sein_milest_adj) + ((1.0 - alpha) * lrp_sein_milest_ema)
        return {
            "entity": "MilestoneGate",
            "metric": "branch_cost",
            "ema": round(lrp_sein_milest_ema, 4),
            "slope": round(lrp_sein_milest_ema - lrp_sein_milest_prev, 4),
        }

    def filter_milestone_gate_above_sein(self, min_branch_cost: float = 18.5) -> List[LearningPathsSearchIndexerMilestoneGateRecord]:
        """Return MilestoneGate records in search_indexer where branch_cost_sein >= threshold."""
        return [r for r in self._lrp_sein_milest_registry.values() if r.branch_cost_sein >= min_branch_cost]

    def export_milestone_gate_snapshot_sein(self) -> str:
        """Serialize MilestoneGate search_indexer registry state as JSON snapshot."""
        lrp_sein_milest_rows = [
            {
                "id": r.milestone_gate_id,
                "stage": r.learning_paths_sein_stage,
                "branch_cost": r.branch_cost_sein,
                "score": r.compute_milestone_gate_score_sein(),
            }
            for r in self._lrp_sein_milest_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "search_indexer", "entity": "MilestoneGate", "rows": lrp_sein_milest_rows}, indent=2)

@dataclass
class LearningPathsSearchIndexerStackableBadgeRecord:
    """Full-Text Search Indexer record for StackableBadge in Learning Paths (LRP)."""
    stackable_badge_id: str
    learning_paths_sein_stage: str = "ADAPTED"
    completion_eta_sein: float = 5.2
    lrp_sein_stacka_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "stackable_badge"])
    lrp_sein_stacka_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stackable_badge_score_sein(self, weight: float = 1.22) -> float:
        """Evaluate sein weighted completion_eta score for StackableBadge."""
        lrp_sein_stacka_raw = (self.completion_eta_sein * weight) + 4.2
        lrp_sein_stacka_clamped = max(1.0, min(136.0, lrp_sein_stacka_raw))
        return round(lrp_sein_stacka_clamped, 4)

    def validate_stackable_badge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StackableBadge search_indexer invariants and completion_eta bounds [1.0, 136.0]."""
        lrp_sein_stacka_issues: List[str] = []
        if not self.stackable_badge_id:
            lrp_sein_stacka_issues.append("LRP-sein-03: missing stackable_badge_id")
        if self.completion_eta_sein < 1.0 or self.completion_eta_sein > 136.0:
            lrp_sein_stacka_issues.append(f"LRP-sein-03: completion_eta={self.completion_eta_sein} outside [1.0, 136.0]")
        if self.learning_paths_sein_stage not in LRP_SEARCH_INDEXER_STATES:
            lrp_sein_stacka_issues.append(f"LRP-sein-03: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_stacka_issues) == 0, lrp_sein_stacka_issues


class LearningPathsSearchIndexerStackableBadgeProcessor:
    """Full-Text Search Indexer processor for StackableBadge within Learning Paths (LRP)."""

    LRP_STACKABLE_BADGE_LIMIT = 136
    LRP_STACKABLE_BADGE_FACTOR = 1.22

    def __init__(self):
        self._lrp_sein_stacka_registry: Dict[str, LearningPathsSearchIndexerStackableBadgeRecord] = {}
        self._lrp_sein_stacka_audit: List[str] = []

    def upsert_stackable_badge_sein(self, rec_id: str, value: float, stage: str = "ADAPTED") -> LearningPathsSearchIndexerStackableBadgeRecord:
        """Create or update StackableBadge record with completion_eta in search_indexer."""
        lrp_sein_stacka_rec = LearningPathsSearchIndexerStackableBadgeRecord(
            stackable_badge_id=rec_id,
            learning_paths_sein_stage=stage,
            completion_eta_sein=float(value),
        )
        self._lrp_sein_stacka_registry[rec_id] = lrp_sein_stacka_rec
        self._lrp_sein_stacka_audit.append(f"LRP:sein:StackableBadge:{rec_id}={value:.2f}")
        return lrp_sein_stacka_rec

    def quantiles_stackable_badge_band(self, lrp_sein_stacka_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StackableBadge completion_eta."""
        if not lrp_sein_stacka_values:
            return {"entity": "StackableBadge", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        lrp_sein_stacka_sorted = sorted(round(v * self.LRP_STACKABLE_BADGE_FACTOR + 4.2, 4) for v in lrp_sein_stacka_values)
        lrp_sein_stacka_k = len(lrp_sein_stacka_sorted) - 1
        lrp_sein_stacka_p25 = lrp_sein_stacka_sorted[int(0.25 * lrp_sein_stacka_k)]
        lrp_sein_stacka_p50 = lrp_sein_stacka_sorted[int(0.50 * lrp_sein_stacka_k)]
        lrp_sein_stacka_p90 = lrp_sein_stacka_sorted[int(0.90 * lrp_sein_stacka_k)]
        return {
            "entity": "StackableBadge",
            "metric": "completion_eta",
            "p25": lrp_sein_stacka_p25,
            "p50": lrp_sein_stacka_p50,
            "p90": lrp_sein_stacka_p90,
        }

    def filter_stackable_badge_above_sein(self, min_completion_eta: float = 8.0) -> List[LearningPathsSearchIndexerStackableBadgeRecord]:
        """Return StackableBadge records in search_indexer where completion_eta_sein >= threshold."""
        return [r for r in self._lrp_sein_stacka_registry.values() if r.completion_eta_sein >= min_completion_eta]

    def export_stackable_badge_snapshot_sein(self) -> str:
        """Serialize StackableBadge search_indexer registry state as JSON snapshot."""
        lrp_sein_stacka_rows = [
            {
                "id": r.stackable_badge_id,
                "stage": r.learning_paths_sein_stage,
                "completion_eta": r.completion_eta_sein,
                "score": r.compute_stackable_badge_score_sein(),
            }
            for r in self._lrp_sein_stacka_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "search_indexer", "entity": "StackableBadge", "rows": lrp_sein_stacka_rows}, indent=2)

@dataclass
class LearningPathsSearchIndexerBranchRuleRecord:
    """Full-Text Search Indexer record for BranchRule in Learning Paths (LRP)."""
    branch_rule_id: str
    learning_paths_sein_stage: str = "COMPLETED"
    skill_gain_sein: float = 16.1
    lrp_sein_branch_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "branch_rule"])
    lrp_sein_branch_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_branch_rule_score_sein(self, weight: float = 1.39) -> float:
        """Evaluate sein weighted skill_gain score for BranchRule."""
        lrp_sein_branch_raw = (self.skill_gain_sein * weight) + 4.1
        lrp_sein_branch_clamped = max(12.0, min(165.0, lrp_sein_branch_raw))
        return round(lrp_sein_branch_clamped, 4)

    def validate_branch_rule_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify BranchRule search_indexer invariants and skill_gain bounds [12.0, 165.0]."""
        lrp_sein_branch_issues: List[str] = []
        if not self.branch_rule_id:
            lrp_sein_branch_issues.append("LRP-sein-04: missing branch_rule_id")
        if self.skill_gain_sein < 12.0 or self.skill_gain_sein > 165.0:
            lrp_sein_branch_issues.append(f"LRP-sein-04: skill_gain={self.skill_gain_sein} outside [12.0, 165.0]")
        if self.learning_paths_sein_stage not in LRP_SEARCH_INDEXER_STATES:
            lrp_sein_branch_issues.append(f"LRP-sein-04: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_branch_issues) == 0, lrp_sein_branch_issues


class LearningPathsSearchIndexerBranchRuleProcessor:
    """Full-Text Search Indexer processor for BranchRule within Learning Paths (LRP)."""

    LRP_BRANCH_RULE_LIMIT = 165
    LRP_BRANCH_RULE_FACTOR = 1.39

    def __init__(self):
        self._lrp_sein_branch_registry: Dict[str, LearningPathsSearchIndexerBranchRuleRecord] = {}
        self._lrp_sein_branch_audit: List[str] = []

    def upsert_branch_rule_sein(self, rec_id: str, value: float, stage: str = "COMPLETED") -> LearningPathsSearchIndexerBranchRuleRecord:
        """Create or update BranchRule record with skill_gain in search_indexer."""
        lrp_sein_branch_rec = LearningPathsSearchIndexerBranchRuleRecord(
            branch_rule_id=rec_id,
            learning_paths_sein_stage=stage,
            skill_gain_sein=float(value),
        )
        self._lrp_sein_branch_registry[rec_id] = lrp_sein_branch_rec
        self._lrp_sein_branch_audit.append(f"LRP:sein:BranchRule:{rec_id}={value:.2f}")
        return lrp_sein_branch_rec

    def audit_branch_rule_drift(self, lrp_sein_branch_obs: List[float]) -> Dict[str, Any]:
        """Evaluate BranchRule threshold drift and integrity digest."""
        lrp_sein_branch_breaches = [x for x in lrp_sein_branch_obs if x < 12.0 or x > 165.0]
        lrp_sein_branch_digest_src = f"LRP:sein:BranchRule:{len(lrp_sein_branch_obs)}:{len(lrp_sein_branch_breaches)}"
        lrp_sein_branch_digest = hashlib.sha256(lrp_sein_branch_digest_src.encode("utf-8")).hexdigest()[:16]
        lrp_sein_branch_ratio = round(len(lrp_sein_branch_breaches) / float(len(lrp_sein_branch_obs)), 4) if lrp_sein_branch_obs else 0.0
        return {
            "entity": "BranchRule",
            "total": len(lrp_sein_branch_obs),
            "breaches": len(lrp_sein_branch_breaches),
            "breach_ratio": lrp_sein_branch_ratio,
            "digest": lrp_sein_branch_digest,
        }

    def filter_branch_rule_above_sein(self, min_skill_gain: float = 22.5) -> List[LearningPathsSearchIndexerBranchRuleRecord]:
        """Return BranchRule records in search_indexer where skill_gain_sein >= threshold."""
        return [r for r in self._lrp_sein_branch_registry.values() if r.skill_gain_sein >= min_skill_gain]

    def export_branch_rule_snapshot_sein(self) -> str:
        """Serialize BranchRule search_indexer registry state as JSON snapshot."""
        lrp_sein_branch_rows = [
            {
                "id": r.branch_rule_id,
                "stage": r.learning_paths_sein_stage,
                "skill_gain": r.skill_gain_sein,
                "score": r.compute_branch_rule_score_sein(),
            }
            for r in self._lrp_sein_branch_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "search_indexer", "entity": "BranchRule", "rows": lrp_sein_branch_rows}, indent=2)

@dataclass
class LearningPathsSearchIndexerPacingPlanRecord:
    """Full-Text Search Indexer record for PacingPlan in Learning Paths (LRP)."""
    pacing_plan_id: str
    learning_paths_sein_stage: str = "RECOMMENDED"
    path_progress_sein: float = 27.0
    lrp_sein_pacing_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "pacing_plan"])
    lrp_sein_pacing_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pacing_plan_score_sein(self, weight: float = 1.56) -> float:
        """Evaluate sein weighted path_progress score for PacingPlan."""
        lrp_sein_pacing_raw = (self.path_progress_sein * weight) + 4.0
        lrp_sein_pacing_clamped = max(23.0, min(194.0, lrp_sein_pacing_raw))
        return round(lrp_sein_pacing_clamped, 4)

    def validate_pacing_plan_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PacingPlan search_indexer invariants and path_progress bounds [23.0, 194.0]."""
        lrp_sein_pacing_issues: List[str] = []
        if not self.pacing_plan_id:
            lrp_sein_pacing_issues.append("LRP-sein-05: missing pacing_plan_id")
        if self.path_progress_sein < 23.0 or self.path_progress_sein > 194.0:
            lrp_sein_pacing_issues.append(f"LRP-sein-05: path_progress={self.path_progress_sein} outside [23.0, 194.0]")
        if self.learning_paths_sein_stage not in LRP_SEARCH_INDEXER_STATES:
            lrp_sein_pacing_issues.append(f"LRP-sein-05: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_pacing_issues) == 0, lrp_sein_pacing_issues


class LearningPathsSearchIndexerPacingPlanProcessor:
    """Full-Text Search Indexer processor for PacingPlan within Learning Paths (LRP)."""

    LRP_PACING_PLAN_LIMIT = 194
    LRP_PACING_PLAN_FACTOR = 1.56

    def __init__(self):
        self._lrp_sein_pacing_registry: Dict[str, LearningPathsSearchIndexerPacingPlanRecord] = {}
        self._lrp_sein_pacing_audit: List[str] = []

    def upsert_pacing_plan_sein(self, rec_id: str, value: float, stage: str = "RECOMMENDED") -> LearningPathsSearchIndexerPacingPlanRecord:
        """Create or update PacingPlan record with path_progress in search_indexer."""
        lrp_sein_pacing_rec = LearningPathsSearchIndexerPacingPlanRecord(
            pacing_plan_id=rec_id,
            learning_paths_sein_stage=stage,
            path_progress_sein=float(value),
        )
        self._lrp_sein_pacing_registry[rec_id] = lrp_sein_pacing_rec
        self._lrp_sein_pacing_audit.append(f"LRP:sein:PacingPlan:{rec_id}={value:.2f}")
        return lrp_sein_pacing_rec

    def entropy_pacing_plan_buckets(self, lrp_sein_pacing_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for PacingPlan."""
        if not lrp_sein_pacing_points:
            return {"entity": "PacingPlan", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        lrp_sein_pacing_lo, lrp_sein_pacing_hi = min(lrp_sein_pacing_points), max(lrp_sein_pacing_points)
        lrp_sein_pacing_span = (lrp_sein_pacing_hi - lrp_sein_pacing_lo) or 1.0
        lrp_sein_pacing_hist = [0] * bins
        for lrp_sein_pacing_p in lrp_sein_pacing_points:
            lrp_sein_pacing_bi = min(bins - 1, int(((lrp_sein_pacing_p - lrp_sein_pacing_lo) / lrp_sein_pacing_span) * bins))
            lrp_sein_pacing_hist[lrp_sein_pacing_bi] += 1
        lrp_sein_pacing_tot = float(len(lrp_sein_pacing_points))
        lrp_sein_pacing_ent = -sum((c / lrp_sein_pacing_tot) * math.log2(c / lrp_sein_pacing_tot) for c in lrp_sein_pacing_hist if c > 0)
        return {
            "entity": "PacingPlan",
            "bins": lrp_sein_pacing_hist,
            "entropy": round(lrp_sein_pacing_ent, 4),
        }

    def filter_pacing_plan_above_sein(self, min_path_progress: float = 37.0) -> List[LearningPathsSearchIndexerPacingPlanRecord]:
        """Return PacingPlan records in search_indexer where path_progress_sein >= threshold."""
        return [r for r in self._lrp_sein_pacing_registry.values() if r.path_progress_sein >= min_path_progress]

    def export_pacing_plan_snapshot_sein(self) -> str:
        """Serialize PacingPlan search_indexer registry state as JSON snapshot."""
        lrp_sein_pacing_rows = [
            {
                "id": r.pacing_plan_id,
                "stage": r.learning_paths_sein_stage,
                "path_progress": r.path_progress_sein,
                "score": r.compute_pacing_plan_score_sein(),
            }
            for r in self._lrp_sein_pacing_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "search_indexer", "entity": "PacingPlan", "rows": lrp_sein_pacing_rows}, indent=2)

@dataclass
class LearningPathsSearchIndexerExitCredentialRecord:
    """Full-Text Search Indexer record for ExitCredential in Learning Paths (LRP)."""
    exit_credential_id: str
    learning_paths_sein_stage: str = "STARTED"
    branch_cost_sein: float = 12.9
    lrp_sein_exit_c_tags: List[str] = field(default_factory=lambda: ["LRP", "sein", "exit_credential"])
    lrp_sein_exit_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exit_credential_score_sein(self, weight: float = 1.73) -> float:
        """Evaluate sein weighted branch_cost score for ExitCredential."""
        lrp_sein_exit_c_raw = (self.branch_cost_sein * weight) + 3.9
        lrp_sein_exit_c_clamped = max(9.0, min(73.0, lrp_sein_exit_c_raw))
        return round(lrp_sein_exit_c_clamped, 4)

    def validate_exit_credential_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExitCredential search_indexer invariants and branch_cost bounds [9.0, 73.0]."""
        lrp_sein_exit_c_issues: List[str] = []
        if not self.exit_credential_id:
            lrp_sein_exit_c_issues.append("LRP-sein-06: missing exit_credential_id")
        if self.branch_cost_sein < 9.0 or self.branch_cost_sein > 73.0:
            lrp_sein_exit_c_issues.append(f"LRP-sein-06: branch_cost={self.branch_cost_sein} outside [9.0, 73.0]")
        if self.learning_paths_sein_stage not in LRP_SEARCH_INDEXER_STATES:
            lrp_sein_exit_c_issues.append(f"LRP-sein-06: invalid stage {self.learning_paths_sein_stage}")
        return len(lrp_sein_exit_c_issues) == 0, lrp_sein_exit_c_issues


class LearningPathsSearchIndexerExitCredentialProcessor:
    """Full-Text Search Indexer processor for ExitCredential within Learning Paths (LRP)."""

    LRP_EXIT_CREDENTIAL_LIMIT = 73
    LRP_EXIT_CREDENTIAL_FACTOR = 1.73

    def __init__(self):
        self._lrp_sein_exit_c_registry: Dict[str, LearningPathsSearchIndexerExitCredentialRecord] = {}
        self._lrp_sein_exit_c_audit: List[str] = []

    def upsert_exit_credential_sein(self, rec_id: str, value: float, stage: str = "STARTED") -> LearningPathsSearchIndexerExitCredentialRecord:
        """Create or update ExitCredential record with branch_cost in search_indexer."""
        lrp_sein_exit_c_rec = LearningPathsSearchIndexerExitCredentialRecord(
            exit_credential_id=rec_id,
            learning_paths_sein_stage=stage,
            branch_cost_sein=float(value),
        )
        self._lrp_sein_exit_c_registry[rec_id] = lrp_sein_exit_c_rec
        self._lrp_sein_exit_c_audit.append(f"LRP:sein:ExitCredential:{rec_id}={value:.2f}")
        return lrp_sein_exit_c_rec

    def evaluate_exit_credential_cohort(self, lrp_sein_exit_c_samples: List[float]) -> Dict[str, Any]:
        """Compute ExitCredential cohort dispersion and z-score outlier count."""
        if not lrp_sein_exit_c_samples:
            return {"entity": "ExitCredential", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        lrp_sein_exit_c_scaled = [round((v * self.LRP_EXIT_CREDENTIAL_FACTOR) + 3.9, 4) for v in lrp_sein_exit_c_samples]
        lrp_sein_exit_c_n = len(lrp_sein_exit_c_scaled)
        lrp_sein_exit_c_mean = sum(lrp_sein_exit_c_scaled) / float(lrp_sein_exit_c_n)
        lrp_sein_exit_c_var = sum((x - lrp_sein_exit_c_mean) ** 2 for x in lrp_sein_exit_c_scaled) / float(lrp_sein_exit_c_n)
        lrp_sein_exit_c_std = math.sqrt(lrp_sein_exit_c_var) or 1e-6
        lrp_sein_exit_c_outliers = sum(1 for x in lrp_sein_exit_c_scaled if abs(x - lrp_sein_exit_c_mean) > 2.0 * lrp_sein_exit_c_std)
        return {
            "entity": "ExitCredential",
            "metric": "branch_cost",
            "count": lrp_sein_exit_c_n,
            "mean": round(lrp_sein_exit_c_mean, 4),
            "std_dev": round(lrp_sein_exit_c_std, 4),
            "outliers": lrp_sein_exit_c_outliers,
        }

    def filter_exit_credential_above_sein(self, min_branch_cost: float = 26.5) -> List[LearningPathsSearchIndexerExitCredentialRecord]:
        """Return ExitCredential records in search_indexer where branch_cost_sein >= threshold."""
        return [r for r in self._lrp_sein_exit_c_registry.values() if r.branch_cost_sein >= min_branch_cost]

    def export_exit_credential_snapshot_sein(self) -> str:
        """Serialize ExitCredential search_indexer registry state as JSON snapshot."""
        lrp_sein_exit_c_rows = [
            {
                "id": r.exit_credential_id,
                "stage": r.learning_paths_sein_stage,
                "branch_cost": r.branch_cost_sein,
                "score": r.compute_exit_credential_score_sein(),
            }
            for r in self._lrp_sein_exit_c_registry.values()
        ]
        return json.dumps({"domain": "learning_paths", "module": "search_indexer", "entity": "ExitCredential", "rows": lrp_sein_exit_c_rows}, indent=2)
