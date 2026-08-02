"""Enterprise LMS Skills: Institutional Policy Evaluator.

Domain Code: SKL | Module: skills.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for OntologyNode, TagWeight, and PortfolioClaim.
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

SKL_POLICY_EVALUATOR_VERSION = "2.6.8"
SKL_POLICY_EVALUATOR_SEED = 408
SKL_POLICY_EVALUATOR_STATES = ('TAGGED', 'VERIFIED', 'ENDORSED', 'CERTIFIED')
SKL_POLICY_EVALUATOR_METRICS = ('proficiency', 'decay_rate', 'endorse_cnt', 'coverage_pct')


@dataclass
class SkillsPolicyEvaluatorDescriptor:
    """Typed descriptor for Skills OntologyNode (SKL)."""
    skills_uid: str = field(default_factory=lambda: f"SKL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "OntologyNode"
    lifecycle_state: str = "TAGGED"
    proficiency: float = 0.33
    decay_rate: float = 1.9
    endorse_cnt: float = 58.0
    coverage_pct: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["skills", "skl", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_skl(self) -> str:
        """Generate deterministic SHA-256 signature for OntologyNode."""
        raw_str = f"{self.skills_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.proficiency:.4f}|skl_policy_evaluator_408"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_skl_map(self) -> Dict[str, Any]:
        """Convert OntologyNode descriptor to canonical dictionary."""
        return {
            "skills_uid": self.skills_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "proficiency": self.proficiency,
            "decay_rate": self.decay_rate,
            "endorse_cnt": self.endorse_cnt,
            "coverage_pct": self.coverage_pct,
            "signature": self.signature_skl(),
        }

class SkillsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Skills (SKL)."""

    def __init__(self, capacity: int = 108):
        self.capacity = capacity
        self._skills_policy_evaluator_items: Dict[str, SkillsPolicyEvaluatorDescriptor] = {}
        self._skills_policy_evaluator_events: List[str] = []

    def register_ontology_node_skl(self, item: SkillsPolicyEvaluatorDescriptor) -> SkillsPolicyEvaluatorDescriptor:
        """Register OntologyNode descriptor inside Skills policy_evaluator."""
        uid = item.skills_uid
        self._skills_policy_evaluator_items[uid] = item
        self._skills_policy_evaluator_events.append(f"SKL:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_tag_weight_skl(self) -> Dict[str, Any]:
        """Summarize proficiency and decay_rate across registered TagWeight records."""
        items = list(self._skills_policy_evaluator_items.values())
        if not items:
            return {"domain": "skills", "archetype": "policy_evaluator", "count": 0, "proficiency_avg": 0.0}
        avg_m0 = sum(getattr(it, "proficiency", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "decay_rate", 0.0) for it in items) / len(items)
        return {
            "domain": "skills",
            "archetype": "policy_evaluator",
            "count": len(items),
            "proficiency_avg": round(avg_m0, 4),
            "decay_rate_avg": round(avg_m1, 4),
        }

@dataclass
class SkillsPolicyEvaluatorOntologyNodeRecord:
    """Institutional Policy Evaluator record for OntologyNode in Skills (SKL)."""
    ontology_node_id: str
    skills_poev_stage: str = "TAGGED"
    proficiency_poev: float = 9.2
    skl_poev_ontolo_tags: List[str] = field(default_factory=lambda: ["SKL", "poev", "ontology_node"])
    skl_poev_ontolo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ontology_node_score_poev(self, weight: float = 1.68) -> float:
        """Evaluate poev weighted proficiency score for OntologyNode."""
        skl_poev_ontolo_raw = (self.proficiency_poev * weight) + 0.2
        skl_poev_ontolo_clamped = max(9.0, min(158.0, skl_poev_ontolo_raw))
        return round(skl_poev_ontolo_clamped, 4)

    def validate_ontology_node_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify OntologyNode policy_evaluator invariants and proficiency bounds [9.0, 158.0]."""
        skl_poev_ontolo_issues: List[str] = []
        if not self.ontology_node_id:
            skl_poev_ontolo_issues.append("SKL-poev-01: missing ontology_node_id")
        if self.proficiency_poev < 9.0 or self.proficiency_poev > 158.0:
            skl_poev_ontolo_issues.append(f"SKL-poev-01: proficiency={self.proficiency_poev} outside [9.0, 158.0]")
        if self.skills_poev_stage not in SKL_POLICY_EVALUATOR_STATES:
            skl_poev_ontolo_issues.append(f"SKL-poev-01: invalid stage {self.skills_poev_stage}")
        return len(skl_poev_ontolo_issues) == 0, skl_poev_ontolo_issues


class SkillsPolicyEvaluatorOntologyNodeProcessor:
    """Institutional Policy Evaluator processor for OntologyNode within Skills (SKL)."""

    SKL_ONTOLOGY_NODE_LIMIT = 158
    SKL_ONTOLOGY_NODE_FACTOR = 1.68

    def __init__(self):
        self._skl_poev_ontolo_registry: Dict[str, SkillsPolicyEvaluatorOntologyNodeRecord] = {}
        self._skl_poev_ontolo_audit: List[str] = []

    def upsert_ontology_node_poev(self, rec_id: str, value: float, stage: str = "TAGGED") -> SkillsPolicyEvaluatorOntologyNodeRecord:
        """Create or update OntologyNode record with proficiency in policy_evaluator."""
        skl_poev_ontolo_rec = SkillsPolicyEvaluatorOntologyNodeRecord(
            ontology_node_id=rec_id,
            skills_poev_stage=stage,
            proficiency_poev=float(value),
        )
        self._skl_poev_ontolo_registry[rec_id] = skl_poev_ontolo_rec
        self._skl_poev_ontolo_audit.append(f"SKL:poev:OntologyNode:{rec_id}={value:.2f}")
        return skl_poev_ontolo_rec

    def smooth_ontology_node_series(self, skl_poev_ontolo_series: List[float], alpha: float = 0.63) -> Dict[str, Any]:
        """Apply exponential smoothing over OntologyNode proficiency time series."""
        if not skl_poev_ontolo_series:
            return {"entity": "OntologyNode", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        skl_poev_ontolo_ema = skl_poev_ontolo_series[0] * self.SKL_ONTOLOGY_NODE_FACTOR
        skl_poev_ontolo_prev = skl_poev_ontolo_ema
        for skl_poev_ontolo_pt in skl_poev_ontolo_series[1:]:
            skl_poev_ontolo_prev = skl_poev_ontolo_ema
            skl_poev_ontolo_adj = (skl_poev_ontolo_pt * self.SKL_ONTOLOGY_NODE_FACTOR) + 0.2
            skl_poev_ontolo_ema = (alpha * skl_poev_ontolo_adj) + ((1.0 - alpha) * skl_poev_ontolo_ema)
        return {
            "entity": "OntologyNode",
            "metric": "proficiency",
            "ema": round(skl_poev_ontolo_ema, 4),
            "slope": round(skl_poev_ontolo_ema - skl_poev_ontolo_prev, 4),
        }

    def filter_ontology_node_above_poev(self, min_proficiency: float = 9.0) -> List[SkillsPolicyEvaluatorOntologyNodeRecord]:
        """Return OntologyNode records in policy_evaluator where proficiency_poev >= threshold."""
        return [r for r in self._skl_poev_ontolo_registry.values() if r.proficiency_poev >= min_proficiency]

    def export_ontology_node_snapshot_poev(self) -> str:
        """Serialize OntologyNode policy_evaluator registry state as JSON snapshot."""
        skl_poev_ontolo_rows = [
            {
                "id": r.ontology_node_id,
                "stage": r.skills_poev_stage,
                "proficiency": r.proficiency_poev,
                "score": r.compute_ontology_node_score_poev(),
            }
            for r in self._skl_poev_ontolo_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "policy_evaluator", "entity": "OntologyNode", "rows": skl_poev_ontolo_rows}, indent=2)

@dataclass
class SkillsPolicyEvaluatorTagWeightRecord:
    """Institutional Policy Evaluator record for TagWeight in Skills (SKL)."""
    tag_weight_id: str
    skills_poev_stage: str = "VERIFIED"
    decay_rate_poev: float = 23.4
    skl_poev_tag_we_tags: List[str] = field(default_factory=lambda: ["SKL", "poev", "tag_weight"])
    skl_poev_tag_we_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tag_weight_score_poev(self, weight: float = 1.0) -> float:
        """Evaluate poev weighted decay_rate score for TagWeight."""
        skl_poev_tag_we_raw = (self.decay_rate_poev * weight) + 3.4
        skl_poev_tag_we_clamped = max(20.0, min(187.0, skl_poev_tag_we_raw))
        return round(skl_poev_tag_we_clamped, 4)

    def validate_tag_weight_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify TagWeight policy_evaluator invariants and decay_rate bounds [20.0, 187.0]."""
        skl_poev_tag_we_issues: List[str] = []
        if not self.tag_weight_id:
            skl_poev_tag_we_issues.append("SKL-poev-02: missing tag_weight_id")
        if self.decay_rate_poev < 20.0 or self.decay_rate_poev > 187.0:
            skl_poev_tag_we_issues.append(f"SKL-poev-02: decay_rate={self.decay_rate_poev} outside [20.0, 187.0]")
        if self.skills_poev_stage not in SKL_POLICY_EVALUATOR_STATES:
            skl_poev_tag_we_issues.append(f"SKL-poev-02: invalid stage {self.skills_poev_stage}")
        return len(skl_poev_tag_we_issues) == 0, skl_poev_tag_we_issues


class SkillsPolicyEvaluatorTagWeightProcessor:
    """Institutional Policy Evaluator processor for TagWeight within Skills (SKL)."""

    SKL_TAG_WEIGHT_LIMIT = 187
    SKL_TAG_WEIGHT_FACTOR = 1.0

    def __init__(self):
        self._skl_poev_tag_we_registry: Dict[str, SkillsPolicyEvaluatorTagWeightRecord] = {}
        self._skl_poev_tag_we_audit: List[str] = []

    def upsert_tag_weight_poev(self, rec_id: str, value: float, stage: str = "VERIFIED") -> SkillsPolicyEvaluatorTagWeightRecord:
        """Create or update TagWeight record with decay_rate in policy_evaluator."""
        skl_poev_tag_we_rec = SkillsPolicyEvaluatorTagWeightRecord(
            tag_weight_id=rec_id,
            skills_poev_stage=stage,
            decay_rate_poev=float(value),
        )
        self._skl_poev_tag_we_registry[rec_id] = skl_poev_tag_we_rec
        self._skl_poev_tag_we_audit.append(f"SKL:poev:TagWeight:{rec_id}={value:.2f}")
        return skl_poev_tag_we_rec

    def quantiles_tag_weight_band(self, skl_poev_tag_we_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TagWeight decay_rate."""
        if not skl_poev_tag_we_values:
            return {"entity": "TagWeight", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        skl_poev_tag_we_sorted = sorted(round(v * self.SKL_TAG_WEIGHT_FACTOR + 3.4, 4) for v in skl_poev_tag_we_values)
        skl_poev_tag_we_k = len(skl_poev_tag_we_sorted) - 1
        skl_poev_tag_we_p25 = skl_poev_tag_we_sorted[int(0.25 * skl_poev_tag_we_k)]
        skl_poev_tag_we_p50 = skl_poev_tag_we_sorted[int(0.50 * skl_poev_tag_we_k)]
        skl_poev_tag_we_p90 = skl_poev_tag_we_sorted[int(0.90 * skl_poev_tag_we_k)]
        return {
            "entity": "TagWeight",
            "metric": "decay_rate",
            "p25": skl_poev_tag_we_p25,
            "p50": skl_poev_tag_we_p50,
            "p90": skl_poev_tag_we_p90,
        }

    def filter_tag_weight_above_poev(self, min_decay_rate: float = 23.5) -> List[SkillsPolicyEvaluatorTagWeightRecord]:
        """Return TagWeight records in policy_evaluator where decay_rate_poev >= threshold."""
        return [r for r in self._skl_poev_tag_we_registry.values() if r.decay_rate_poev >= min_decay_rate]

    def export_tag_weight_snapshot_poev(self) -> str:
        """Serialize TagWeight policy_evaluator registry state as JSON snapshot."""
        skl_poev_tag_we_rows = [
            {
                "id": r.tag_weight_id,
                "stage": r.skills_poev_stage,
                "decay_rate": r.decay_rate_poev,
                "score": r.compute_tag_weight_score_poev(),
            }
            for r in self._skl_poev_tag_we_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "policy_evaluator", "entity": "TagWeight", "rows": skl_poev_tag_we_rows}, indent=2)

@dataclass
class SkillsPolicyEvaluatorPortfolioClaimRecord:
    """Institutional Policy Evaluator record for PortfolioClaim in Skills (SKL)."""
    portfolio_claim_id: str
    skills_poev_stage: str = "ENDORSED"
    endorse_cnt_poev: float = 7.9
    skl_poev_portfo_tags: List[str] = field(default_factory=lambda: ["SKL", "poev", "portfolio_claim"])
    skl_poev_portfo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portfolio_claim_score_poev(self, weight: float = 1.17) -> float:
        """Evaluate poev weighted endorse_cnt score for PortfolioClaim."""
        skl_poev_portfo_raw = (self.endorse_cnt_poev * weight) + 1.9
        skl_poev_portfo_clamped = max(6.0, min(66.0, skl_poev_portfo_raw))
        return round(skl_poev_portfo_clamped, 4)

    def validate_portfolio_claim_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PortfolioClaim policy_evaluator invariants and endorse_cnt bounds [6.0, 66.0]."""
        skl_poev_portfo_issues: List[str] = []
        if not self.portfolio_claim_id:
            skl_poev_portfo_issues.append("SKL-poev-03: missing portfolio_claim_id")
        if self.endorse_cnt_poev < 6.0 or self.endorse_cnt_poev > 66.0:
            skl_poev_portfo_issues.append(f"SKL-poev-03: endorse_cnt={self.endorse_cnt_poev} outside [6.0, 66.0]")
        if self.skills_poev_stage not in SKL_POLICY_EVALUATOR_STATES:
            skl_poev_portfo_issues.append(f"SKL-poev-03: invalid stage {self.skills_poev_stage}")
        return len(skl_poev_portfo_issues) == 0, skl_poev_portfo_issues


class SkillsPolicyEvaluatorPortfolioClaimProcessor:
    """Institutional Policy Evaluator processor for PortfolioClaim within Skills (SKL)."""

    SKL_PORTFOLIO_CLAIM_LIMIT = 66
    SKL_PORTFOLIO_CLAIM_FACTOR = 1.17

    def __init__(self):
        self._skl_poev_portfo_registry: Dict[str, SkillsPolicyEvaluatorPortfolioClaimRecord] = {}
        self._skl_poev_portfo_audit: List[str] = []

    def upsert_portfolio_claim_poev(self, rec_id: str, value: float, stage: str = "ENDORSED") -> SkillsPolicyEvaluatorPortfolioClaimRecord:
        """Create or update PortfolioClaim record with endorse_cnt in policy_evaluator."""
        skl_poev_portfo_rec = SkillsPolicyEvaluatorPortfolioClaimRecord(
            portfolio_claim_id=rec_id,
            skills_poev_stage=stage,
            endorse_cnt_poev=float(value),
        )
        self._skl_poev_portfo_registry[rec_id] = skl_poev_portfo_rec
        self._skl_poev_portfo_audit.append(f"SKL:poev:PortfolioClaim:{rec_id}={value:.2f}")
        return skl_poev_portfo_rec

    def audit_portfolio_claim_drift(self, skl_poev_portfo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PortfolioClaim threshold drift and integrity digest."""
        skl_poev_portfo_breaches = [x for x in skl_poev_portfo_obs if x < 6.0 or x > 66.0]
        skl_poev_portfo_digest_src = f"SKL:poev:PortfolioClaim:{len(skl_poev_portfo_obs)}:{len(skl_poev_portfo_breaches)}"
        skl_poev_portfo_digest = hashlib.sha256(skl_poev_portfo_digest_src.encode("utf-8")).hexdigest()[:16]
        skl_poev_portfo_ratio = round(len(skl_poev_portfo_breaches) / float(len(skl_poev_portfo_obs)), 4) if skl_poev_portfo_obs else 0.0
        return {
            "entity": "PortfolioClaim",
            "total": len(skl_poev_portfo_obs),
            "breaches": len(skl_poev_portfo_breaches),
            "breach_ratio": skl_poev_portfo_ratio,
            "digest": skl_poev_portfo_digest,
        }

    def filter_portfolio_claim_above_poev(self, min_endorse_cnt: float = 13.0) -> List[SkillsPolicyEvaluatorPortfolioClaimRecord]:
        """Return PortfolioClaim records in policy_evaluator where endorse_cnt_poev >= threshold."""
        return [r for r in self._skl_poev_portfo_registry.values() if r.endorse_cnt_poev >= min_endorse_cnt]

    def export_portfolio_claim_snapshot_poev(self) -> str:
        """Serialize PortfolioClaim policy_evaluator registry state as JSON snapshot."""
        skl_poev_portfo_rows = [
            {
                "id": r.portfolio_claim_id,
                "stage": r.skills_poev_stage,
                "endorse_cnt": r.endorse_cnt_poev,
                "score": r.compute_portfolio_claim_score_poev(),
            }
            for r in self._skl_poev_portfo_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "policy_evaluator", "entity": "PortfolioClaim", "rows": skl_poev_portfo_rows}, indent=2)

@dataclass
class SkillsPolicyEvaluatorGapVectorRecord:
    """Institutional Policy Evaluator record for GapVector in Skills (SKL)."""
    gap_vector_id: str
    skills_poev_stage: str = "CERTIFIED"
    coverage_pct_poev: float = 17.4
    skl_poev_gap_ve_tags: List[str] = field(default_factory=lambda: ["SKL", "poev", "gap_vector"])
    skl_poev_gap_ve_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gap_vector_score_poev(self, weight: float = 1.34) -> float:
        """Evaluate poev weighted coverage_pct score for GapVector."""
        skl_poev_gap_ve_raw = (self.coverage_pct_poev * weight) + 0.4
        skl_poev_gap_ve_clamped = max(17.0, min(95.0, skl_poev_gap_ve_raw))
        return round(skl_poev_gap_ve_clamped, 4)

    def validate_gap_vector_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify GapVector policy_evaluator invariants and coverage_pct bounds [17.0, 95.0]."""
        skl_poev_gap_ve_issues: List[str] = []
        if not self.gap_vector_id:
            skl_poev_gap_ve_issues.append("SKL-poev-04: missing gap_vector_id")
        if self.coverage_pct_poev < 17.0 or self.coverage_pct_poev > 95.0:
            skl_poev_gap_ve_issues.append(f"SKL-poev-04: coverage_pct={self.coverage_pct_poev} outside [17.0, 95.0]")
        if self.skills_poev_stage not in SKL_POLICY_EVALUATOR_STATES:
            skl_poev_gap_ve_issues.append(f"SKL-poev-04: invalid stage {self.skills_poev_stage}")
        return len(skl_poev_gap_ve_issues) == 0, skl_poev_gap_ve_issues


class SkillsPolicyEvaluatorGapVectorProcessor:
    """Institutional Policy Evaluator processor for GapVector within Skills (SKL)."""

    SKL_GAP_VECTOR_LIMIT = 95
    SKL_GAP_VECTOR_FACTOR = 1.34

    def __init__(self):
        self._skl_poev_gap_ve_registry: Dict[str, SkillsPolicyEvaluatorGapVectorRecord] = {}
        self._skl_poev_gap_ve_audit: List[str] = []

    def upsert_gap_vector_poev(self, rec_id: str, value: float, stage: str = "CERTIFIED") -> SkillsPolicyEvaluatorGapVectorRecord:
        """Create or update GapVector record with coverage_pct in policy_evaluator."""
        skl_poev_gap_ve_rec = SkillsPolicyEvaluatorGapVectorRecord(
            gap_vector_id=rec_id,
            skills_poev_stage=stage,
            coverage_pct_poev=float(value),
        )
        self._skl_poev_gap_ve_registry[rec_id] = skl_poev_gap_ve_rec
        self._skl_poev_gap_ve_audit.append(f"SKL:poev:GapVector:{rec_id}={value:.2f}")
        return skl_poev_gap_ve_rec

    def entropy_gap_vector_buckets(self, skl_poev_gap_ve_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for GapVector."""
        if not skl_poev_gap_ve_points:
            return {"entity": "GapVector", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        skl_poev_gap_ve_lo, skl_poev_gap_ve_hi = min(skl_poev_gap_ve_points), max(skl_poev_gap_ve_points)
        skl_poev_gap_ve_span = (skl_poev_gap_ve_hi - skl_poev_gap_ve_lo) or 1.0
        skl_poev_gap_ve_hist = [0] * bins
        for skl_poev_gap_ve_p in skl_poev_gap_ve_points:
            skl_poev_gap_ve_bi = min(bins - 1, int(((skl_poev_gap_ve_p - skl_poev_gap_ve_lo) / skl_poev_gap_ve_span) * bins))
            skl_poev_gap_ve_hist[skl_poev_gap_ve_bi] += 1
        skl_poev_gap_ve_tot = float(len(skl_poev_gap_ve_points))
        skl_poev_gap_ve_ent = -sum((c / skl_poev_gap_ve_tot) * math.log2(c / skl_poev_gap_ve_tot) for c in skl_poev_gap_ve_hist if c > 0)
        return {
            "entity": "GapVector",
            "bins": skl_poev_gap_ve_hist,
            "entropy": round(skl_poev_gap_ve_ent, 4),
        }

    def filter_gap_vector_above_poev(self, min_coverage_pct: float = 27.5) -> List[SkillsPolicyEvaluatorGapVectorRecord]:
        """Return GapVector records in policy_evaluator where coverage_pct_poev >= threshold."""
        return [r for r in self._skl_poev_gap_ve_registry.values() if r.coverage_pct_poev >= min_coverage_pct]

    def export_gap_vector_snapshot_poev(self) -> str:
        """Serialize GapVector policy_evaluator registry state as JSON snapshot."""
        skl_poev_gap_ve_rows = [
            {
                "id": r.gap_vector_id,
                "stage": r.skills_poev_stage,
                "coverage_pct": r.coverage_pct_poev,
                "score": r.compute_gap_vector_score_poev(),
            }
            for r in self._skl_poev_gap_ve_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "policy_evaluator", "entity": "GapVector", "rows": skl_poev_gap_ve_rows}, indent=2)

@dataclass
class SkillsPolicyEvaluatorEndorseStampRecord:
    """Institutional Policy Evaluator record for EndorseStamp in Skills (SKL)."""
    endorse_stamp_id: str
    skills_poev_stage: str = "TAGGED"
    proficiency_poev: float = 6.6
    skl_poev_endors_tags: List[str] = field(default_factory=lambda: ["SKL", "poev", "endorse_stamp"])
    skl_poev_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_stamp_score_poev(self, weight: float = 1.51) -> float:
        """Evaluate poev weighted proficiency score for EndorseStamp."""
        skl_poev_endors_raw = (self.proficiency_poev * weight) + 3.6
        skl_poev_endors_clamped = max(3.0, min(124.0, skl_poev_endors_raw))
        return round(skl_poev_endors_clamped, 4)

    def validate_endorse_stamp_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify EndorseStamp policy_evaluator invariants and proficiency bounds [3.0, 124.0]."""
        skl_poev_endors_issues: List[str] = []
        if not self.endorse_stamp_id:
            skl_poev_endors_issues.append("SKL-poev-05: missing endorse_stamp_id")
        if self.proficiency_poev < 3.0 or self.proficiency_poev > 124.0:
            skl_poev_endors_issues.append(f"SKL-poev-05: proficiency={self.proficiency_poev} outside [3.0, 124.0]")
        if self.skills_poev_stage not in SKL_POLICY_EVALUATOR_STATES:
            skl_poev_endors_issues.append(f"SKL-poev-05: invalid stage {self.skills_poev_stage}")
        return len(skl_poev_endors_issues) == 0, skl_poev_endors_issues


class SkillsPolicyEvaluatorEndorseStampProcessor:
    """Institutional Policy Evaluator processor for EndorseStamp within Skills (SKL)."""

    SKL_ENDORSE_STAMP_LIMIT = 124
    SKL_ENDORSE_STAMP_FACTOR = 1.51

    def __init__(self):
        self._skl_poev_endors_registry: Dict[str, SkillsPolicyEvaluatorEndorseStampRecord] = {}
        self._skl_poev_endors_audit: List[str] = []

    def upsert_endorse_stamp_poev(self, rec_id: str, value: float, stage: str = "TAGGED") -> SkillsPolicyEvaluatorEndorseStampRecord:
        """Create or update EndorseStamp record with proficiency in policy_evaluator."""
        skl_poev_endors_rec = SkillsPolicyEvaluatorEndorseStampRecord(
            endorse_stamp_id=rec_id,
            skills_poev_stage=stage,
            proficiency_poev=float(value),
        )
        self._skl_poev_endors_registry[rec_id] = skl_poev_endors_rec
        self._skl_poev_endors_audit.append(f"SKL:poev:EndorseStamp:{rec_id}={value:.2f}")
        return skl_poev_endors_rec

    def evaluate_endorse_stamp_cohort(self, skl_poev_endors_samples: List[float]) -> Dict[str, Any]:
        """Compute EndorseStamp cohort dispersion and z-score outlier count."""
        if not skl_poev_endors_samples:
            return {"entity": "EndorseStamp", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        skl_poev_endors_scaled = [round((v * self.SKL_ENDORSE_STAMP_FACTOR) + 3.6, 4) for v in skl_poev_endors_samples]
        skl_poev_endors_n = len(skl_poev_endors_scaled)
        skl_poev_endors_mean = sum(skl_poev_endors_scaled) / float(skl_poev_endors_n)
        skl_poev_endors_var = sum((x - skl_poev_endors_mean) ** 2 for x in skl_poev_endors_scaled) / float(skl_poev_endors_n)
        skl_poev_endors_std = math.sqrt(skl_poev_endors_var) or 1e-6
        skl_poev_endors_outliers = sum(1 for x in skl_poev_endors_scaled if abs(x - skl_poev_endors_mean) > 2.0 * skl_poev_endors_std)
        return {
            "entity": "EndorseStamp",
            "metric": "proficiency",
            "count": skl_poev_endors_n,
            "mean": round(skl_poev_endors_mean, 4),
            "std_dev": round(skl_poev_endors_std, 4),
            "outliers": skl_poev_endors_outliers,
        }

    def filter_endorse_stamp_above_poev(self, min_proficiency: float = 17.0) -> List[SkillsPolicyEvaluatorEndorseStampRecord]:
        """Return EndorseStamp records in policy_evaluator where proficiency_poev >= threshold."""
        return [r for r in self._skl_poev_endors_registry.values() if r.proficiency_poev >= min_proficiency]

    def export_endorse_stamp_snapshot_poev(self) -> str:
        """Serialize EndorseStamp policy_evaluator registry state as JSON snapshot."""
        skl_poev_endors_rows = [
            {
                "id": r.endorse_stamp_id,
                "stage": r.skills_poev_stage,
                "proficiency": r.proficiency_poev,
                "score": r.compute_endorse_stamp_score_poev(),
            }
            for r in self._skl_poev_endors_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "policy_evaluator", "entity": "EndorseStamp", "rows": skl_poev_endors_rows}, indent=2)

@dataclass
class SkillsPolicyEvaluatorLevelScaleRecord:
    """Institutional Policy Evaluator record for LevelScale in Skills (SKL)."""
    level_scale_id: str
    skills_poev_stage: str = "VERIFIED"
    decay_rate_poev: float = 16.1
    skl_poev_level__tags: List[str] = field(default_factory=lambda: ["SKL", "poev", "level_scale"])
    skl_poev_level__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_level_scale_score_poev(self, weight: float = 1.68) -> float:
        """Evaluate poev weighted decay_rate score for LevelScale."""
        skl_poev_level__raw = (self.decay_rate_poev * weight) + 2.1
        skl_poev_level__clamped = max(14.0, min(153.0, skl_poev_level__raw))
        return round(skl_poev_level__clamped, 4)

    def validate_level_scale_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify LevelScale policy_evaluator invariants and decay_rate bounds [14.0, 153.0]."""
        skl_poev_level__issues: List[str] = []
        if not self.level_scale_id:
            skl_poev_level__issues.append("SKL-poev-06: missing level_scale_id")
        if self.decay_rate_poev < 14.0 or self.decay_rate_poev > 153.0:
            skl_poev_level__issues.append(f"SKL-poev-06: decay_rate={self.decay_rate_poev} outside [14.0, 153.0]")
        if self.skills_poev_stage not in SKL_POLICY_EVALUATOR_STATES:
            skl_poev_level__issues.append(f"SKL-poev-06: invalid stage {self.skills_poev_stage}")
        return len(skl_poev_level__issues) == 0, skl_poev_level__issues


class SkillsPolicyEvaluatorLevelScaleProcessor:
    """Institutional Policy Evaluator processor for LevelScale within Skills (SKL)."""

    SKL_LEVEL_SCALE_LIMIT = 153
    SKL_LEVEL_SCALE_FACTOR = 1.68

    def __init__(self):
        self._skl_poev_level__registry: Dict[str, SkillsPolicyEvaluatorLevelScaleRecord] = {}
        self._skl_poev_level__audit: List[str] = []

    def upsert_level_scale_poev(self, rec_id: str, value: float, stage: str = "VERIFIED") -> SkillsPolicyEvaluatorLevelScaleRecord:
        """Create or update LevelScale record with decay_rate in policy_evaluator."""
        skl_poev_level__rec = SkillsPolicyEvaluatorLevelScaleRecord(
            level_scale_id=rec_id,
            skills_poev_stage=stage,
            decay_rate_poev=float(value),
        )
        self._skl_poev_level__registry[rec_id] = skl_poev_level__rec
        self._skl_poev_level__audit.append(f"SKL:poev:LevelScale:{rec_id}={value:.2f}")
        return skl_poev_level__rec

    def smooth_level_scale_series(self, skl_poev_level__series: List[float], alpha: float = 0.68) -> Dict[str, Any]:
        """Apply exponential smoothing over LevelScale decay_rate time series."""
        if not skl_poev_level__series:
            return {"entity": "LevelScale", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        skl_poev_level__ema = skl_poev_level__series[0] * self.SKL_LEVEL_SCALE_FACTOR
        skl_poev_level__prev = skl_poev_level__ema
        for skl_poev_level__pt in skl_poev_level__series[1:]:
            skl_poev_level__prev = skl_poev_level__ema
            skl_poev_level__adj = (skl_poev_level__pt * self.SKL_LEVEL_SCALE_FACTOR) + 2.1
            skl_poev_level__ema = (alpha * skl_poev_level__adj) + ((1.0 - alpha) * skl_poev_level__ema)
        return {
            "entity": "LevelScale",
            "metric": "decay_rate",
            "ema": round(skl_poev_level__ema, 4),
            "slope": round(skl_poev_level__ema - skl_poev_level__prev, 4),
        }

    def filter_level_scale_above_poev(self, min_decay_rate: float = 31.5) -> List[SkillsPolicyEvaluatorLevelScaleRecord]:
        """Return LevelScale records in policy_evaluator where decay_rate_poev >= threshold."""
        return [r for r in self._skl_poev_level__registry.values() if r.decay_rate_poev >= min_decay_rate]

    def export_level_scale_snapshot_poev(self) -> str:
        """Serialize LevelScale policy_evaluator registry state as JSON snapshot."""
        skl_poev_level__rows = [
            {
                "id": r.level_scale_id,
                "stage": r.skills_poev_stage,
                "decay_rate": r.decay_rate_poev,
                "score": r.compute_level_scale_score_poev(),
            }
            for r in self._skl_poev_level__registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "policy_evaluator", "entity": "LevelScale", "rows": skl_poev_level__rows}, indent=2)
