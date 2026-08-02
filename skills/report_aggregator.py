"""Enterprise LMS Skills: Analytical Report Aggregator.

Domain Code: SKL | Module: skills.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for OntologyNode, TagWeight, and PortfolioClaim.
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

SKL_REPORT_AGGREGATOR_VERSION = "2.6.3"
SKL_REPORT_AGGREGATOR_SEED = 373
SKL_REPORT_AGGREGATOR_STATES = ('TAGGED', 'VERIFIED', 'ENDORSED', 'CERTIFIED')
SKL_REPORT_AGGREGATOR_METRICS = ('proficiency', 'decay_rate', 'endorse_cnt', 'coverage_pct')


@dataclass
class SkillsReportAggregatorDescriptor:
    """Typed descriptor for Skills OntologyNode (SKL)."""
    skills_uid: str = field(default_factory=lambda: f"SKL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "OntologyNode"
    lifecycle_state: str = "TAGGED"
    proficiency: float = 0.48
    decay_rate: float = 1.65
    endorse_cnt: float = 23.0
    coverage_pct: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["skills", "skl", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_skl(self) -> str:
        """Generate deterministic SHA-256 signature for OntologyNode."""
        raw_str = f"{self.skills_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.proficiency:.4f}|skl_report_aggregator_373"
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

class SkillsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Skills (SKL)."""

    def __init__(self, capacity: int = 473):
        self.capacity = capacity
        self._skills_report_aggregator_items: Dict[str, SkillsReportAggregatorDescriptor] = {}
        self._skills_report_aggregator_events: List[str] = []

    def register_ontology_node_skl(self, item: SkillsReportAggregatorDescriptor) -> SkillsReportAggregatorDescriptor:
        """Register OntologyNode descriptor inside Skills report_aggregator."""
        uid = item.skills_uid
        self._skills_report_aggregator_items[uid] = item
        self._skills_report_aggregator_events.append(f"SKL:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_tag_weight_skl(self) -> Dict[str, Any]:
        """Summarize proficiency and decay_rate across registered TagWeight records."""
        items = list(self._skills_report_aggregator_items.values())
        if not items:
            return {"domain": "skills", "archetype": "report_aggregator", "count": 0, "proficiency_avg": 0.0}
        avg_m0 = sum(getattr(it, "proficiency", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "decay_rate", 0.0) for it in items) / len(items)
        return {
            "domain": "skills",
            "archetype": "report_aggregator",
            "count": len(items),
            "proficiency_avg": round(avg_m0, 4),
            "decay_rate_avg": round(avg_m1, 4),
        }

@dataclass
class SkillsReportAggregatorOntologyNodeRecord:
    """Analytical Report Aggregator record for OntologyNode in Skills (SKL)."""
    ontology_node_id: str
    skills_reag_stage: str = "TAGGED"
    proficiency_reag: float = 27.8
    skl_reag_ontolo_tags: List[str] = field(default_factory=lambda: ["SKL", "reag", "ontology_node"])
    skl_reag_ontolo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ontology_node_score_reag(self, weight: float = 1.33) -> float:
        """Evaluate reag weighted proficiency score for OntologyNode."""
        skl_reag_ontolo_raw = (self.proficiency_reag * weight) + 3.8
        skl_reag_ontolo_clamped = max(24.0, min(123.0, skl_reag_ontolo_raw))
        return round(skl_reag_ontolo_clamped, 4)

    def validate_ontology_node_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify OntologyNode report_aggregator invariants and proficiency bounds [24.0, 123.0]."""
        skl_reag_ontolo_issues: List[str] = []
        if not self.ontology_node_id:
            skl_reag_ontolo_issues.append("SKL-reag-01: missing ontology_node_id")
        if self.proficiency_reag < 24.0 or self.proficiency_reag > 123.0:
            skl_reag_ontolo_issues.append(f"SKL-reag-01: proficiency={self.proficiency_reag} outside [24.0, 123.0]")
        if self.skills_reag_stage not in SKL_REPORT_AGGREGATOR_STATES:
            skl_reag_ontolo_issues.append(f"SKL-reag-01: invalid stage {self.skills_reag_stage}")
        return len(skl_reag_ontolo_issues) == 0, skl_reag_ontolo_issues


class SkillsReportAggregatorOntologyNodeProcessor:
    """Analytical Report Aggregator processor for OntologyNode within Skills (SKL)."""

    SKL_ONTOLOGY_NODE_LIMIT = 123
    SKL_ONTOLOGY_NODE_FACTOR = 1.33

    def __init__(self):
        self._skl_reag_ontolo_registry: Dict[str, SkillsReportAggregatorOntologyNodeRecord] = {}
        self._skl_reag_ontolo_audit: List[str] = []

    def upsert_ontology_node_reag(self, rec_id: str, value: float, stage: str = "TAGGED") -> SkillsReportAggregatorOntologyNodeRecord:
        """Create or update OntologyNode record with proficiency in report_aggregator."""
        skl_reag_ontolo_rec = SkillsReportAggregatorOntologyNodeRecord(
            ontology_node_id=rec_id,
            skills_reag_stage=stage,
            proficiency_reag=float(value),
        )
        self._skl_reag_ontolo_registry[rec_id] = skl_reag_ontolo_rec
        self._skl_reag_ontolo_audit.append(f"SKL:reag:OntologyNode:{rec_id}={value:.2f}")
        return skl_reag_ontolo_rec

    def smooth_ontology_node_series(self, skl_reag_ontolo_series: List[float], alpha: float = 0.28) -> Dict[str, Any]:
        """Apply exponential smoothing over OntologyNode proficiency time series."""
        if not skl_reag_ontolo_series:
            return {"entity": "OntologyNode", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        skl_reag_ontolo_ema = skl_reag_ontolo_series[0] * self.SKL_ONTOLOGY_NODE_FACTOR
        skl_reag_ontolo_prev = skl_reag_ontolo_ema
        for skl_reag_ontolo_pt in skl_reag_ontolo_series[1:]:
            skl_reag_ontolo_prev = skl_reag_ontolo_ema
            skl_reag_ontolo_adj = (skl_reag_ontolo_pt * self.SKL_ONTOLOGY_NODE_FACTOR) + 3.8
            skl_reag_ontolo_ema = (alpha * skl_reag_ontolo_adj) + ((1.0 - alpha) * skl_reag_ontolo_ema)
        return {
            "entity": "OntologyNode",
            "metric": "proficiency",
            "ema": round(skl_reag_ontolo_ema, 4),
            "slope": round(skl_reag_ontolo_ema - skl_reag_ontolo_prev, 4),
        }

    def filter_ontology_node_above_reag(self, min_proficiency: float = 24.0) -> List[SkillsReportAggregatorOntologyNodeRecord]:
        """Return OntologyNode records in report_aggregator where proficiency_reag >= threshold."""
        return [r for r in self._skl_reag_ontolo_registry.values() if r.proficiency_reag >= min_proficiency]

    def export_ontology_node_snapshot_reag(self) -> str:
        """Serialize OntologyNode report_aggregator registry state as JSON snapshot."""
        skl_reag_ontolo_rows = [
            {
                "id": r.ontology_node_id,
                "stage": r.skills_reag_stage,
                "proficiency": r.proficiency_reag,
                "score": r.compute_ontology_node_score_reag(),
            }
            for r in self._skl_reag_ontolo_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "report_aggregator", "entity": "OntologyNode", "rows": skl_reag_ontolo_rows}, indent=2)

@dataclass
class SkillsReportAggregatorTagWeightRecord:
    """Analytical Report Aggregator record for TagWeight in Skills (SKL)."""
    tag_weight_id: str
    skills_reag_stage: str = "VERIFIED"
    decay_rate_reag: float = 13.5
    skl_reag_tag_we_tags: List[str] = field(default_factory=lambda: ["SKL", "reag", "tag_weight"])
    skl_reag_tag_we_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tag_weight_score_reag(self, weight: float = 1.5) -> float:
        """Evaluate reag weighted decay_rate score for TagWeight."""
        skl_reag_tag_we_raw = (self.decay_rate_reag * weight) + 3.5
        skl_reag_tag_we_clamped = max(10.0, min(152.0, skl_reag_tag_we_raw))
        return round(skl_reag_tag_we_clamped, 4)

    def validate_tag_weight_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TagWeight report_aggregator invariants and decay_rate bounds [10.0, 152.0]."""
        skl_reag_tag_we_issues: List[str] = []
        if not self.tag_weight_id:
            skl_reag_tag_we_issues.append("SKL-reag-02: missing tag_weight_id")
        if self.decay_rate_reag < 10.0 or self.decay_rate_reag > 152.0:
            skl_reag_tag_we_issues.append(f"SKL-reag-02: decay_rate={self.decay_rate_reag} outside [10.0, 152.0]")
        if self.skills_reag_stage not in SKL_REPORT_AGGREGATOR_STATES:
            skl_reag_tag_we_issues.append(f"SKL-reag-02: invalid stage {self.skills_reag_stage}")
        return len(skl_reag_tag_we_issues) == 0, skl_reag_tag_we_issues


class SkillsReportAggregatorTagWeightProcessor:
    """Analytical Report Aggregator processor for TagWeight within Skills (SKL)."""

    SKL_TAG_WEIGHT_LIMIT = 152
    SKL_TAG_WEIGHT_FACTOR = 1.5

    def __init__(self):
        self._skl_reag_tag_we_registry: Dict[str, SkillsReportAggregatorTagWeightRecord] = {}
        self._skl_reag_tag_we_audit: List[str] = []

    def upsert_tag_weight_reag(self, rec_id: str, value: float, stage: str = "VERIFIED") -> SkillsReportAggregatorTagWeightRecord:
        """Create or update TagWeight record with decay_rate in report_aggregator."""
        skl_reag_tag_we_rec = SkillsReportAggregatorTagWeightRecord(
            tag_weight_id=rec_id,
            skills_reag_stage=stage,
            decay_rate_reag=float(value),
        )
        self._skl_reag_tag_we_registry[rec_id] = skl_reag_tag_we_rec
        self._skl_reag_tag_we_audit.append(f"SKL:reag:TagWeight:{rec_id}={value:.2f}")
        return skl_reag_tag_we_rec

    def quantiles_tag_weight_band(self, skl_reag_tag_we_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TagWeight decay_rate."""
        if not skl_reag_tag_we_values:
            return {"entity": "TagWeight", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        skl_reag_tag_we_sorted = sorted(round(v * self.SKL_TAG_WEIGHT_FACTOR + 3.5, 4) for v in skl_reag_tag_we_values)
        skl_reag_tag_we_k = len(skl_reag_tag_we_sorted) - 1
        skl_reag_tag_we_p25 = skl_reag_tag_we_sorted[int(0.25 * skl_reag_tag_we_k)]
        skl_reag_tag_we_p50 = skl_reag_tag_we_sorted[int(0.50 * skl_reag_tag_we_k)]
        skl_reag_tag_we_p90 = skl_reag_tag_we_sorted[int(0.90 * skl_reag_tag_we_k)]
        return {
            "entity": "TagWeight",
            "metric": "decay_rate",
            "p25": skl_reag_tag_we_p25,
            "p50": skl_reag_tag_we_p50,
            "p90": skl_reag_tag_we_p90,
        }

    def filter_tag_weight_above_reag(self, min_decay_rate: float = 13.5) -> List[SkillsReportAggregatorTagWeightRecord]:
        """Return TagWeight records in report_aggregator where decay_rate_reag >= threshold."""
        return [r for r in self._skl_reag_tag_we_registry.values() if r.decay_rate_reag >= min_decay_rate]

    def export_tag_weight_snapshot_reag(self) -> str:
        """Serialize TagWeight report_aggregator registry state as JSON snapshot."""
        skl_reag_tag_we_rows = [
            {
                "id": r.tag_weight_id,
                "stage": r.skills_reag_stage,
                "decay_rate": r.decay_rate_reag,
                "score": r.compute_tag_weight_score_reag(),
            }
            for r in self._skl_reag_tag_we_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "report_aggregator", "entity": "TagWeight", "rows": skl_reag_tag_we_rows}, indent=2)

@dataclass
class SkillsReportAggregatorPortfolioClaimRecord:
    """Analytical Report Aggregator record for PortfolioClaim in Skills (SKL)."""
    portfolio_claim_id: str
    skills_reag_stage: str = "ENDORSED"
    endorse_cnt_reag: float = 24.2
    skl_reag_portfo_tags: List[str] = field(default_factory=lambda: ["SKL", "reag", "portfolio_claim"])
    skl_reag_portfo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portfolio_claim_score_reag(self, weight: float = 1.67) -> float:
        """Evaluate reag weighted endorse_cnt score for PortfolioClaim."""
        skl_reag_portfo_raw = (self.endorse_cnt_reag * weight) + 3.2
        skl_reag_portfo_clamped = max(21.0, min(181.0, skl_reag_portfo_raw))
        return round(skl_reag_portfo_clamped, 4)

    def validate_portfolio_claim_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PortfolioClaim report_aggregator invariants and endorse_cnt bounds [21.0, 181.0]."""
        skl_reag_portfo_issues: List[str] = []
        if not self.portfolio_claim_id:
            skl_reag_portfo_issues.append("SKL-reag-03: missing portfolio_claim_id")
        if self.endorse_cnt_reag < 21.0 or self.endorse_cnt_reag > 181.0:
            skl_reag_portfo_issues.append(f"SKL-reag-03: endorse_cnt={self.endorse_cnt_reag} outside [21.0, 181.0]")
        if self.skills_reag_stage not in SKL_REPORT_AGGREGATOR_STATES:
            skl_reag_portfo_issues.append(f"SKL-reag-03: invalid stage {self.skills_reag_stage}")
        return len(skl_reag_portfo_issues) == 0, skl_reag_portfo_issues


class SkillsReportAggregatorPortfolioClaimProcessor:
    """Analytical Report Aggregator processor for PortfolioClaim within Skills (SKL)."""

    SKL_PORTFOLIO_CLAIM_LIMIT = 181
    SKL_PORTFOLIO_CLAIM_FACTOR = 1.67

    def __init__(self):
        self._skl_reag_portfo_registry: Dict[str, SkillsReportAggregatorPortfolioClaimRecord] = {}
        self._skl_reag_portfo_audit: List[str] = []

    def upsert_portfolio_claim_reag(self, rec_id: str, value: float, stage: str = "ENDORSED") -> SkillsReportAggregatorPortfolioClaimRecord:
        """Create or update PortfolioClaim record with endorse_cnt in report_aggregator."""
        skl_reag_portfo_rec = SkillsReportAggregatorPortfolioClaimRecord(
            portfolio_claim_id=rec_id,
            skills_reag_stage=stage,
            endorse_cnt_reag=float(value),
        )
        self._skl_reag_portfo_registry[rec_id] = skl_reag_portfo_rec
        self._skl_reag_portfo_audit.append(f"SKL:reag:PortfolioClaim:{rec_id}={value:.2f}")
        return skl_reag_portfo_rec

    def audit_portfolio_claim_drift(self, skl_reag_portfo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PortfolioClaim threshold drift and integrity digest."""
        skl_reag_portfo_breaches = [x for x in skl_reag_portfo_obs if x < 21.0 or x > 181.0]
        skl_reag_portfo_digest_src = f"SKL:reag:PortfolioClaim:{len(skl_reag_portfo_obs)}:{len(skl_reag_portfo_breaches)}"
        skl_reag_portfo_digest = hashlib.sha256(skl_reag_portfo_digest_src.encode("utf-8")).hexdigest()[:16]
        skl_reag_portfo_ratio = round(len(skl_reag_portfo_breaches) / float(len(skl_reag_portfo_obs)), 4) if skl_reag_portfo_obs else 0.0
        return {
            "entity": "PortfolioClaim",
            "total": len(skl_reag_portfo_obs),
            "breaches": len(skl_reag_portfo_breaches),
            "breach_ratio": skl_reag_portfo_ratio,
            "digest": skl_reag_portfo_digest,
        }

    def filter_portfolio_claim_above_reag(self, min_endorse_cnt: float = 28.0) -> List[SkillsReportAggregatorPortfolioClaimRecord]:
        """Return PortfolioClaim records in report_aggregator where endorse_cnt_reag >= threshold."""
        return [r for r in self._skl_reag_portfo_registry.values() if r.endorse_cnt_reag >= min_endorse_cnt]

    def export_portfolio_claim_snapshot_reag(self) -> str:
        """Serialize PortfolioClaim report_aggregator registry state as JSON snapshot."""
        skl_reag_portfo_rows = [
            {
                "id": r.portfolio_claim_id,
                "stage": r.skills_reag_stage,
                "endorse_cnt": r.endorse_cnt_reag,
                "score": r.compute_portfolio_claim_score_reag(),
            }
            for r in self._skl_reag_portfo_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "report_aggregator", "entity": "PortfolioClaim", "rows": skl_reag_portfo_rows}, indent=2)

@dataclass
class SkillsReportAggregatorGapVectorRecord:
    """Analytical Report Aggregator record for GapVector in Skills (SKL)."""
    gap_vector_id: str
    skills_reag_stage: str = "CERTIFIED"
    coverage_pct_reag: float = 9.9
    skl_reag_gap_ve_tags: List[str] = field(default_factory=lambda: ["SKL", "reag", "gap_vector"])
    skl_reag_gap_ve_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gap_vector_score_reag(self, weight: float = 1.84) -> float:
        """Evaluate reag weighted coverage_pct score for GapVector."""
        skl_reag_gap_ve_raw = (self.coverage_pct_reag * weight) + 2.9
        skl_reag_gap_ve_clamped = max(7.0, min(60.0, skl_reag_gap_ve_raw))
        return round(skl_reag_gap_ve_clamped, 4)

    def validate_gap_vector_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify GapVector report_aggregator invariants and coverage_pct bounds [7.0, 60.0]."""
        skl_reag_gap_ve_issues: List[str] = []
        if not self.gap_vector_id:
            skl_reag_gap_ve_issues.append("SKL-reag-04: missing gap_vector_id")
        if self.coverage_pct_reag < 7.0 or self.coverage_pct_reag > 60.0:
            skl_reag_gap_ve_issues.append(f"SKL-reag-04: coverage_pct={self.coverage_pct_reag} outside [7.0, 60.0]")
        if self.skills_reag_stage not in SKL_REPORT_AGGREGATOR_STATES:
            skl_reag_gap_ve_issues.append(f"SKL-reag-04: invalid stage {self.skills_reag_stage}")
        return len(skl_reag_gap_ve_issues) == 0, skl_reag_gap_ve_issues


class SkillsReportAggregatorGapVectorProcessor:
    """Analytical Report Aggregator processor for GapVector within Skills (SKL)."""

    SKL_GAP_VECTOR_LIMIT = 60
    SKL_GAP_VECTOR_FACTOR = 1.84

    def __init__(self):
        self._skl_reag_gap_ve_registry: Dict[str, SkillsReportAggregatorGapVectorRecord] = {}
        self._skl_reag_gap_ve_audit: List[str] = []

    def upsert_gap_vector_reag(self, rec_id: str, value: float, stage: str = "CERTIFIED") -> SkillsReportAggregatorGapVectorRecord:
        """Create or update GapVector record with coverage_pct in report_aggregator."""
        skl_reag_gap_ve_rec = SkillsReportAggregatorGapVectorRecord(
            gap_vector_id=rec_id,
            skills_reag_stage=stage,
            coverage_pct_reag=float(value),
        )
        self._skl_reag_gap_ve_registry[rec_id] = skl_reag_gap_ve_rec
        self._skl_reag_gap_ve_audit.append(f"SKL:reag:GapVector:{rec_id}={value:.2f}")
        return skl_reag_gap_ve_rec

    def entropy_gap_vector_buckets(self, skl_reag_gap_ve_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for GapVector."""
        if not skl_reag_gap_ve_points:
            return {"entity": "GapVector", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        skl_reag_gap_ve_lo, skl_reag_gap_ve_hi = min(skl_reag_gap_ve_points), max(skl_reag_gap_ve_points)
        skl_reag_gap_ve_span = (skl_reag_gap_ve_hi - skl_reag_gap_ve_lo) or 1.0
        skl_reag_gap_ve_hist = [0] * bins
        for skl_reag_gap_ve_p in skl_reag_gap_ve_points:
            skl_reag_gap_ve_bi = min(bins - 1, int(((skl_reag_gap_ve_p - skl_reag_gap_ve_lo) / skl_reag_gap_ve_span) * bins))
            skl_reag_gap_ve_hist[skl_reag_gap_ve_bi] += 1
        skl_reag_gap_ve_tot = float(len(skl_reag_gap_ve_points))
        skl_reag_gap_ve_ent = -sum((c / skl_reag_gap_ve_tot) * math.log2(c / skl_reag_gap_ve_tot) for c in skl_reag_gap_ve_hist if c > 0)
        return {
            "entity": "GapVector",
            "bins": skl_reag_gap_ve_hist,
            "entropy": round(skl_reag_gap_ve_ent, 4),
        }

    def filter_gap_vector_above_reag(self, min_coverage_pct: float = 17.5) -> List[SkillsReportAggregatorGapVectorRecord]:
        """Return GapVector records in report_aggregator where coverage_pct_reag >= threshold."""
        return [r for r in self._skl_reag_gap_ve_registry.values() if r.coverage_pct_reag >= min_coverage_pct]

    def export_gap_vector_snapshot_reag(self) -> str:
        """Serialize GapVector report_aggregator registry state as JSON snapshot."""
        skl_reag_gap_ve_rows = [
            {
                "id": r.gap_vector_id,
                "stage": r.skills_reag_stage,
                "coverage_pct": r.coverage_pct_reag,
                "score": r.compute_gap_vector_score_reag(),
            }
            for r in self._skl_reag_gap_ve_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "report_aggregator", "entity": "GapVector", "rows": skl_reag_gap_ve_rows}, indent=2)

@dataclass
class SkillsReportAggregatorEndorseStampRecord:
    """Analytical Report Aggregator record for EndorseStamp in Skills (SKL)."""
    endorse_stamp_id: str
    skills_reag_stage: str = "TAGGED"
    proficiency_reag: float = 20.6
    skl_reag_endors_tags: List[str] = field(default_factory=lambda: ["SKL", "reag", "endorse_stamp"])
    skl_reag_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_stamp_score_reag(self, weight: float = 1.16) -> float:
        """Evaluate reag weighted proficiency score for EndorseStamp."""
        skl_reag_endors_raw = (self.proficiency_reag * weight) + 2.6
        skl_reag_endors_clamped = max(18.0, min(89.0, skl_reag_endors_raw))
        return round(skl_reag_endors_clamped, 4)

    def validate_endorse_stamp_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify EndorseStamp report_aggregator invariants and proficiency bounds [18.0, 89.0]."""
        skl_reag_endors_issues: List[str] = []
        if not self.endorse_stamp_id:
            skl_reag_endors_issues.append("SKL-reag-05: missing endorse_stamp_id")
        if self.proficiency_reag < 18.0 or self.proficiency_reag > 89.0:
            skl_reag_endors_issues.append(f"SKL-reag-05: proficiency={self.proficiency_reag} outside [18.0, 89.0]")
        if self.skills_reag_stage not in SKL_REPORT_AGGREGATOR_STATES:
            skl_reag_endors_issues.append(f"SKL-reag-05: invalid stage {self.skills_reag_stage}")
        return len(skl_reag_endors_issues) == 0, skl_reag_endors_issues


class SkillsReportAggregatorEndorseStampProcessor:
    """Analytical Report Aggregator processor for EndorseStamp within Skills (SKL)."""

    SKL_ENDORSE_STAMP_LIMIT = 89
    SKL_ENDORSE_STAMP_FACTOR = 1.16

    def __init__(self):
        self._skl_reag_endors_registry: Dict[str, SkillsReportAggregatorEndorseStampRecord] = {}
        self._skl_reag_endors_audit: List[str] = []

    def upsert_endorse_stamp_reag(self, rec_id: str, value: float, stage: str = "TAGGED") -> SkillsReportAggregatorEndorseStampRecord:
        """Create or update EndorseStamp record with proficiency in report_aggregator."""
        skl_reag_endors_rec = SkillsReportAggregatorEndorseStampRecord(
            endorse_stamp_id=rec_id,
            skills_reag_stage=stage,
            proficiency_reag=float(value),
        )
        self._skl_reag_endors_registry[rec_id] = skl_reag_endors_rec
        self._skl_reag_endors_audit.append(f"SKL:reag:EndorseStamp:{rec_id}={value:.2f}")
        return skl_reag_endors_rec

    def evaluate_endorse_stamp_cohort(self, skl_reag_endors_samples: List[float]) -> Dict[str, Any]:
        """Compute EndorseStamp cohort dispersion and z-score outlier count."""
        if not skl_reag_endors_samples:
            return {"entity": "EndorseStamp", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        skl_reag_endors_scaled = [round((v * self.SKL_ENDORSE_STAMP_FACTOR) + 2.6, 4) for v in skl_reag_endors_samples]
        skl_reag_endors_n = len(skl_reag_endors_scaled)
        skl_reag_endors_mean = sum(skl_reag_endors_scaled) / float(skl_reag_endors_n)
        skl_reag_endors_var = sum((x - skl_reag_endors_mean) ** 2 for x in skl_reag_endors_scaled) / float(skl_reag_endors_n)
        skl_reag_endors_std = math.sqrt(skl_reag_endors_var) or 1e-6
        skl_reag_endors_outliers = sum(1 for x in skl_reag_endors_scaled if abs(x - skl_reag_endors_mean) > 2.0 * skl_reag_endors_std)
        return {
            "entity": "EndorseStamp",
            "metric": "proficiency",
            "count": skl_reag_endors_n,
            "mean": round(skl_reag_endors_mean, 4),
            "std_dev": round(skl_reag_endors_std, 4),
            "outliers": skl_reag_endors_outliers,
        }

    def filter_endorse_stamp_above_reag(self, min_proficiency: float = 32.0) -> List[SkillsReportAggregatorEndorseStampRecord]:
        """Return EndorseStamp records in report_aggregator where proficiency_reag >= threshold."""
        return [r for r in self._skl_reag_endors_registry.values() if r.proficiency_reag >= min_proficiency]

    def export_endorse_stamp_snapshot_reag(self) -> str:
        """Serialize EndorseStamp report_aggregator registry state as JSON snapshot."""
        skl_reag_endors_rows = [
            {
                "id": r.endorse_stamp_id,
                "stage": r.skills_reag_stage,
                "proficiency": r.proficiency_reag,
                "score": r.compute_endorse_stamp_score_reag(),
            }
            for r in self._skl_reag_endors_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "report_aggregator", "entity": "EndorseStamp", "rows": skl_reag_endors_rows}, indent=2)

@dataclass
class SkillsReportAggregatorLevelScaleRecord:
    """Analytical Report Aggregator record for LevelScale in Skills (SKL)."""
    level_scale_id: str
    skills_reag_stage: str = "VERIFIED"
    decay_rate_reag: float = 6.3
    skl_reag_level__tags: List[str] = field(default_factory=lambda: ["SKL", "reag", "level_scale"])
    skl_reag_level__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_level_scale_score_reag(self, weight: float = 1.33) -> float:
        """Evaluate reag weighted decay_rate score for LevelScale."""
        skl_reag_level__raw = (self.decay_rate_reag * weight) + 2.3
        skl_reag_level__clamped = max(4.0, min(118.0, skl_reag_level__raw))
        return round(skl_reag_level__clamped, 4)

    def validate_level_scale_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify LevelScale report_aggregator invariants and decay_rate bounds [4.0, 118.0]."""
        skl_reag_level__issues: List[str] = []
        if not self.level_scale_id:
            skl_reag_level__issues.append("SKL-reag-06: missing level_scale_id")
        if self.decay_rate_reag < 4.0 or self.decay_rate_reag > 118.0:
            skl_reag_level__issues.append(f"SKL-reag-06: decay_rate={self.decay_rate_reag} outside [4.0, 118.0]")
        if self.skills_reag_stage not in SKL_REPORT_AGGREGATOR_STATES:
            skl_reag_level__issues.append(f"SKL-reag-06: invalid stage {self.skills_reag_stage}")
        return len(skl_reag_level__issues) == 0, skl_reag_level__issues


class SkillsReportAggregatorLevelScaleProcessor:
    """Analytical Report Aggregator processor for LevelScale within Skills (SKL)."""

    SKL_LEVEL_SCALE_LIMIT = 118
    SKL_LEVEL_SCALE_FACTOR = 1.33

    def __init__(self):
        self._skl_reag_level__registry: Dict[str, SkillsReportAggregatorLevelScaleRecord] = {}
        self._skl_reag_level__audit: List[str] = []

    def upsert_level_scale_reag(self, rec_id: str, value: float, stage: str = "VERIFIED") -> SkillsReportAggregatorLevelScaleRecord:
        """Create or update LevelScale record with decay_rate in report_aggregator."""
        skl_reag_level__rec = SkillsReportAggregatorLevelScaleRecord(
            level_scale_id=rec_id,
            skills_reag_stage=stage,
            decay_rate_reag=float(value),
        )
        self._skl_reag_level__registry[rec_id] = skl_reag_level__rec
        self._skl_reag_level__audit.append(f"SKL:reag:LevelScale:{rec_id}={value:.2f}")
        return skl_reag_level__rec

    def smooth_level_scale_series(self, skl_reag_level__series: List[float], alpha: float = 0.33) -> Dict[str, Any]:
        """Apply exponential smoothing over LevelScale decay_rate time series."""
        if not skl_reag_level__series:
            return {"entity": "LevelScale", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        skl_reag_level__ema = skl_reag_level__series[0] * self.SKL_LEVEL_SCALE_FACTOR
        skl_reag_level__prev = skl_reag_level__ema
        for skl_reag_level__pt in skl_reag_level__series[1:]:
            skl_reag_level__prev = skl_reag_level__ema
            skl_reag_level__adj = (skl_reag_level__pt * self.SKL_LEVEL_SCALE_FACTOR) + 2.3
            skl_reag_level__ema = (alpha * skl_reag_level__adj) + ((1.0 - alpha) * skl_reag_level__ema)
        return {
            "entity": "LevelScale",
            "metric": "decay_rate",
            "ema": round(skl_reag_level__ema, 4),
            "slope": round(skl_reag_level__ema - skl_reag_level__prev, 4),
        }

    def filter_level_scale_above_reag(self, min_decay_rate: float = 21.5) -> List[SkillsReportAggregatorLevelScaleRecord]:
        """Return LevelScale records in report_aggregator where decay_rate_reag >= threshold."""
        return [r for r in self._skl_reag_level__registry.values() if r.decay_rate_reag >= min_decay_rate]

    def export_level_scale_snapshot_reag(self) -> str:
        """Serialize LevelScale report_aggregator registry state as JSON snapshot."""
        skl_reag_level__rows = [
            {
                "id": r.level_scale_id,
                "stage": r.skills_reag_stage,
                "decay_rate": r.decay_rate_reag,
                "score": r.compute_level_scale_score_reag(),
            }
            for r in self._skl_reag_level__registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "report_aggregator", "entity": "LevelScale", "rows": skl_reag_level__rows}, indent=2)
