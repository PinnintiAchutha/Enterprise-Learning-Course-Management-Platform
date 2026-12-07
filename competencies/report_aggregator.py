"""Enterprise LMS Competencies: Analytical Report Aggregator.

Domain Code: CMP | Module: competencies.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_REPORT_AGGREGATOR_VERSION = "2.6.9"
CMP_REPORT_AGGREGATOR_SEED = 199
CMP_REPORT_AGGREGATOR_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_REPORT_AGGREGATOR_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesReportAggregatorDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.74
    bloom_depth: float = 1.95
    evidence_weight: float = 29.0
    decay_factor: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_report_aggregator_199"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_cmp_map(self) -> Dict[str, Any]:
        """Convert BloomNode descriptor to canonical dictionary."""
        return {
            "competencies_uid": self.competencies_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "mastery_level": self.mastery_level,
            "bloom_depth": self.bloom_depth,
            "evidence_weight": self.evidence_weight,
            "decay_factor": self.decay_factor,
            "signature": self.signature_cmp(),
        }

class CompetenciesReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Competencies (CMP)."""

    def __init__(self, capacity: int = 299):
        self.capacity = capacity
        self._competencies_report_aggregator_items: Dict[str, CompetenciesReportAggregatorDescriptor] = {}
        self._competencies_report_aggregator_events: List[str] = []

    def register_bloom_node_cmp(self, item: CompetenciesReportAggregatorDescriptor) -> CompetenciesReportAggregatorDescriptor:
        """Register BloomNode descriptor inside Competencies report_aggregator."""
        uid = item.competencies_uid
        self._competencies_report_aggregator_items[uid] = item
        self._competencies_report_aggregator_events.append(f"CMP:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_mastery_gate_cmp(self) -> Dict[str, Any]:
        """Summarize mastery_level and bloom_depth across registered MasteryGate records."""
        items = list(self._competencies_report_aggregator_items.values())
        if not items:
            return {"domain": "competencies", "archetype": "report_aggregator", "count": 0, "mastery_level_avg": 0.0}
        avg_m0 = sum(getattr(it, "mastery_level", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "bloom_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "competencies",
            "archetype": "report_aggregator",
            "count": len(items),
            "mastery_level_avg": round(avg_m0, 4),
            "bloom_depth_avg": round(avg_m1, 4),
        }

@dataclass
class CompetenciesReportAggregatorBloomNodeRecord:
    """Analytical Report Aggregator record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_reag_stage: str = "INTRODUCED"
    mastery_level_reag: float = 28.3
    cmp_reag_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "reag", "bloom_node"])
    cmp_reag_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_reag(self, weight: float = 1.29) -> float:
        """Evaluate reag weighted mastery_level score for BloomNode."""
        cmp_reag_bloom__raw = (self.mastery_level_reag * weight) + 3.3
        cmp_reag_bloom__clamped = max(25.0, min(99.0, cmp_reag_bloom__raw))
        return round(cmp_reag_bloom__clamped, 4)

    def validate_bloom_node_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode report_aggregator invariants and mastery_level bounds [25.0, 99.0]."""
        cmp_reag_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_reag_bloom__issues.append("CMP-reag-01: missing bloom_node_id")
        if self.mastery_level_reag < 25.0 or self.mastery_level_reag > 99.0:
            cmp_reag_bloom__issues.append(f"CMP-reag-01: mastery_level={self.mastery_level_reag} outside [25.0, 99.0]")
        if self.competencies_reag_stage not in CMP_REPORT_AGGREGATOR_STATES:
            cmp_reag_bloom__issues.append(f"CMP-reag-01: invalid stage {self.competencies_reag_stage}")
        return len(cmp_reag_bloom__issues) == 0, cmp_reag_bloom__issues


class CompetenciesReportAggregatorBloomNodeProcessor:
    """Analytical Report Aggregator processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 99
    CMP_BLOOM_NODE_FACTOR = 1.29

    def __init__(self):
        self._cmp_reag_bloom__registry: Dict[str, CompetenciesReportAggregatorBloomNodeRecord] = {}
        self._cmp_reag_bloom__audit: List[str] = []

    def upsert_bloom_node_reag(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesReportAggregatorBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in report_aggregator."""
        cmp_reag_bloom__rec = CompetenciesReportAggregatorBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_reag_stage=stage,
            mastery_level_reag=float(value),
        )
        self._cmp_reag_bloom__registry[rec_id] = cmp_reag_bloom__rec
        self._cmp_reag_bloom__audit.append(f"CMP:reag:BloomNode:{rec_id}={value:.2f}")
        return cmp_reag_bloom__rec

    def smooth_bloom_node_series(self, cmp_reag_bloom__series: List[float], alpha: float = 0.34) -> Dict[str, Any]:
        """Apply exponential smoothing over BloomNode mastery_level time series."""
        if not cmp_reag_bloom__series:
            return {"entity": "BloomNode", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cmp_reag_bloom__ema = cmp_reag_bloom__series[0] * self.CMP_BLOOM_NODE_FACTOR
        cmp_reag_bloom__prev = cmp_reag_bloom__ema
        for cmp_reag_bloom__pt in cmp_reag_bloom__series[1:]:
            cmp_reag_bloom__prev = cmp_reag_bloom__ema
            cmp_reag_bloom__adj = (cmp_reag_bloom__pt * self.CMP_BLOOM_NODE_FACTOR) + 3.3
            cmp_reag_bloom__ema = (alpha * cmp_reag_bloom__adj) + ((1.0 - alpha) * cmp_reag_bloom__ema)
        return {
            "entity": "BloomNode",
            "metric": "mastery_level",
            "ema": round(cmp_reag_bloom__ema, 4),
            "slope": round(cmp_reag_bloom__ema - cmp_reag_bloom__prev, 4),
        }

    def filter_bloom_node_above_reag(self, min_mastery_level: float = 25.0) -> List[CompetenciesReportAggregatorBloomNodeRecord]:
        """Return BloomNode records in report_aggregator where mastery_level_reag >= threshold."""
        return [r for r in self._cmp_reag_bloom__registry.values() if r.mastery_level_reag >= min_mastery_level]

    def export_bloom_node_snapshot_reag(self) -> str:
        """Serialize BloomNode report_aggregator registry state as JSON snapshot."""
        cmp_reag_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_reag_stage,
                "mastery_level": r.mastery_level_reag,
                "score": r.compute_bloom_node_score_reag(),
            }
            for r in self._cmp_reag_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "report_aggregator", "entity": "BloomNode", "rows": cmp_reag_bloom__rows}, indent=2)

@dataclass
class CompetenciesReportAggregatorMasteryGateRecord:
    """Analytical Report Aggregator record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_reag_stage: str = "PRACTICED"
    bloom_depth_reag: float = 15.4
    cmp_reag_master_tags: List[str] = field(default_factory=lambda: ["CMP", "reag", "mastery_gate"])
    cmp_reag_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_reag(self, weight: float = 1.46) -> float:
        """Evaluate reag weighted bloom_depth score for MasteryGate."""
        cmp_reag_master_raw = (self.bloom_depth_reag * weight) + 4.4
        cmp_reag_master_clamped = max(11.0, min(128.0, cmp_reag_master_raw))
        return round(cmp_reag_master_clamped, 4)

    def validate_mastery_gate_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate report_aggregator invariants and bloom_depth bounds [11.0, 128.0]."""
        cmp_reag_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_reag_master_issues.append("CMP-reag-02: missing mastery_gate_id")
        if self.bloom_depth_reag < 11.0 or self.bloom_depth_reag > 128.0:
            cmp_reag_master_issues.append(f"CMP-reag-02: bloom_depth={self.bloom_depth_reag} outside [11.0, 128.0]")
        if self.competencies_reag_stage not in CMP_REPORT_AGGREGATOR_STATES:
            cmp_reag_master_issues.append(f"CMP-reag-02: invalid stage {self.competencies_reag_stage}")
        return len(cmp_reag_master_issues) == 0, cmp_reag_master_issues


class CompetenciesReportAggregatorMasteryGateProcessor:
    """Analytical Report Aggregator processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 128
    CMP_MASTERY_GATE_FACTOR = 1.46

    def __init__(self):
        self._cmp_reag_master_registry: Dict[str, CompetenciesReportAggregatorMasteryGateRecord] = {}
        self._cmp_reag_master_audit: List[str] = []

    def upsert_mastery_gate_reag(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesReportAggregatorMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in report_aggregator."""
        cmp_reag_master_rec = CompetenciesReportAggregatorMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_reag_stage=stage,
            bloom_depth_reag=float(value),
        )
        self._cmp_reag_master_registry[rec_id] = cmp_reag_master_rec
        self._cmp_reag_master_audit.append(f"CMP:reag:MasteryGate:{rec_id}={value:.2f}")
        return cmp_reag_master_rec

    def quantiles_mastery_gate_band(self, cmp_reag_master_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MasteryGate bloom_depth."""
        if not cmp_reag_master_values:
            return {"entity": "MasteryGate", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_reag_master_sorted = sorted(round(v * self.CMP_MASTERY_GATE_FACTOR + 4.4, 4) for v in cmp_reag_master_values)
        cmp_reag_master_k = len(cmp_reag_master_sorted) - 1
        cmp_reag_master_p25 = cmp_reag_master_sorted[int(0.25 * cmp_reag_master_k)]
        cmp_reag_master_p50 = cmp_reag_master_sorted[int(0.50 * cmp_reag_master_k)]
        cmp_reag_master_p90 = cmp_reag_master_sorted[int(0.90 * cmp_reag_master_k)]
        return {
            "entity": "MasteryGate",
            "metric": "bloom_depth",
            "p25": cmp_reag_master_p25,
            "p50": cmp_reag_master_p50,
            "p90": cmp_reag_master_p90,
        }

    def filter_mastery_gate_above_reag(self, min_bloom_depth: float = 14.5) -> List[CompetenciesReportAggregatorMasteryGateRecord]:
        """Return MasteryGate records in report_aggregator where bloom_depth_reag >= threshold."""
        return [r for r in self._cmp_reag_master_registry.values() if r.bloom_depth_reag >= min_bloom_depth]

    def export_mastery_gate_snapshot_reag(self) -> str:
        """Serialize MasteryGate report_aggregator registry state as JSON snapshot."""
        cmp_reag_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_reag_stage,
                "bloom_depth": r.bloom_depth_reag,
                "score": r.compute_mastery_gate_score_reag(),
            }
            for r in self._cmp_reag_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "report_aggregator", "entity": "MasteryGate", "rows": cmp_reag_master_rows}, indent=2)

@dataclass
class CompetenciesReportAggregatorOutcomeMatrixRecord:
    """Analytical Report Aggregator record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_reag_stage: str = "DEMONSTRATED"
    evidence_weight_reag: float = 22.8
    cmp_reag_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "reag", "outcome_matrix"])
    cmp_reag_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_reag(self, weight: float = 1.63) -> float:
        """Evaluate reag weighted evidence_weight score for OutcomeMatrix."""
        cmp_reag_outcom_raw = (self.evidence_weight_reag * weight) + 0.8
        cmp_reag_outcom_clamped = max(22.0, min(157.0, cmp_reag_outcom_raw))
        return round(cmp_reag_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix report_aggregator invariants and evidence_weight bounds [22.0, 157.0]."""
        cmp_reag_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_reag_outcom_issues.append("CMP-reag-03: missing outcome_matrix_id")
        if self.evidence_weight_reag < 22.0 or self.evidence_weight_reag > 157.0:
            cmp_reag_outcom_issues.append(f"CMP-reag-03: evidence_weight={self.evidence_weight_reag} outside [22.0, 157.0]")
        if self.competencies_reag_stage not in CMP_REPORT_AGGREGATOR_STATES:
            cmp_reag_outcom_issues.append(f"CMP-reag-03: invalid stage {self.competencies_reag_stage}")
        return len(cmp_reag_outcom_issues) == 0, cmp_reag_outcom_issues


class CompetenciesReportAggregatorOutcomeMatrixProcessor:
    """Analytical Report Aggregator processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 157
    CMP_OUTCOME_MATRIX_FACTOR = 1.63

    def __init__(self):
        self._cmp_reag_outcom_registry: Dict[str, CompetenciesReportAggregatorOutcomeMatrixRecord] = {}
        self._cmp_reag_outcom_audit: List[str] = []

    def upsert_outcome_matrix_reag(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesReportAggregatorOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in report_aggregator."""
        cmp_reag_outcom_rec = CompetenciesReportAggregatorOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_reag_stage=stage,
            evidence_weight_reag=float(value),
        )
        self._cmp_reag_outcom_registry[rec_id] = cmp_reag_outcom_rec
        self._cmp_reag_outcom_audit.append(f"CMP:reag:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_reag_outcom_rec

    def audit_outcome_matrix_drift(self, cmp_reag_outcom_obs: List[float]) -> Dict[str, Any]:
        """Evaluate OutcomeMatrix threshold drift and integrity digest."""
        cmp_reag_outcom_breaches = [x for x in cmp_reag_outcom_obs if x < 22.0 or x > 157.0]
        cmp_reag_outcom_digest_src = f"CMP:reag:OutcomeMatrix:{len(cmp_reag_outcom_obs)}:{len(cmp_reag_outcom_breaches)}"
        cmp_reag_outcom_digest = hashlib.sha256(cmp_reag_outcom_digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_reag_outcom_ratio = round(len(cmp_reag_outcom_breaches) / float(len(cmp_reag_outcom_obs)), 4) if cmp_reag_outcom_obs else 0.0
        return {
            "entity": "OutcomeMatrix",
            "total": len(cmp_reag_outcom_obs),
            "breaches": len(cmp_reag_outcom_breaches),
            "breach_ratio": cmp_reag_outcom_ratio,
            "digest": cmp_reag_outcom_digest,
        }

    def filter_outcome_matrix_above_reag(self, min_evidence_weight: float = 29.0) -> List[CompetenciesReportAggregatorOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in report_aggregator where evidence_weight_reag >= threshold."""
        return [r for r in self._cmp_reag_outcom_registry.values() if r.evidence_weight_reag >= min_evidence_weight]

    def export_outcome_matrix_snapshot_reag(self) -> str:
        """Serialize OutcomeMatrix report_aggregator registry state as JSON snapshot."""
        cmp_reag_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_reag_stage,
                "evidence_weight": r.evidence_weight_reag,
                "score": r.compute_outcome_matrix_score_reag(),
            }
            for r in self._cmp_reag_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "report_aggregator", "entity": "OutcomeMatrix", "rows": cmp_reag_outcom_rows}, indent=2)

@dataclass
class CompetenciesReportAggregatorSkillAnchorRecord:
    """Analytical Report Aggregator record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_reag_stage: str = "MASTERED"
    decay_factor_reag: float = 9.9
    cmp_reag_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "reag", "skill_anchor"])
    cmp_reag_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_reag(self, weight: float = 1.8) -> float:
        """Evaluate reag weighted decay_factor score for SkillAnchor."""
        cmp_reag_skill__raw = (self.decay_factor_reag * weight) + 1.9
        cmp_reag_skill__clamped = max(8.0, min(186.0, cmp_reag_skill__raw))
        return round(cmp_reag_skill__clamped, 4)

    def validate_skill_anchor_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor report_aggregator invariants and decay_factor bounds [8.0, 186.0]."""
        cmp_reag_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_reag_skill__issues.append("CMP-reag-04: missing skill_anchor_id")
        if self.decay_factor_reag < 8.0 or self.decay_factor_reag > 186.0:
            cmp_reag_skill__issues.append(f"CMP-reag-04: decay_factor={self.decay_factor_reag} outside [8.0, 186.0]")
        if self.competencies_reag_stage not in CMP_REPORT_AGGREGATOR_STATES:
            cmp_reag_skill__issues.append(f"CMP-reag-04: invalid stage {self.competencies_reag_stage}")
        return len(cmp_reag_skill__issues) == 0, cmp_reag_skill__issues


class CompetenciesReportAggregatorSkillAnchorProcessor:
    """Analytical Report Aggregator processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 186
    CMP_SKILL_ANCHOR_FACTOR = 1.8

    def __init__(self):
        self._cmp_reag_skill__registry: Dict[str, CompetenciesReportAggregatorSkillAnchorRecord] = {}
        self._cmp_reag_skill__audit: List[str] = []

    def upsert_skill_anchor_reag(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesReportAggregatorSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in report_aggregator."""
        cmp_reag_skill__rec = CompetenciesReportAggregatorSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_reag_stage=stage,
            decay_factor_reag=float(value),
        )
        self._cmp_reag_skill__registry[rec_id] = cmp_reag_skill__rec
        self._cmp_reag_skill__audit.append(f"CMP:reag:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_reag_skill__rec

    def entropy_skill_anchor_buckets(self, cmp_reag_skill__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SkillAnchor."""
        if not cmp_reag_skill__points:
            return {"entity": "SkillAnchor", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        cmp_reag_skill__lo, cmp_reag_skill__hi = min(cmp_reag_skill__points), max(cmp_reag_skill__points)
        cmp_reag_skill__span = (cmp_reag_skill__hi - cmp_reag_skill__lo) or 1.0
        cmp_reag_skill__hist = [0] * bins
        for cmp_reag_skill__p in cmp_reag_skill__points:
            cmp_reag_skill__bi = min(bins - 1, int(((cmp_reag_skill__p - cmp_reag_skill__lo) / cmp_reag_skill__span) * bins))
            cmp_reag_skill__hist[cmp_reag_skill__bi] += 1
        cmp_reag_skill__tot = float(len(cmp_reag_skill__points))
        cmp_reag_skill__ent = -sum((c / cmp_reag_skill__tot) * math.log2(c / cmp_reag_skill__tot) for c in cmp_reag_skill__hist if c > 0)
        return {
            "entity": "SkillAnchor",
            "bins": cmp_reag_skill__hist,
            "entropy": round(cmp_reag_skill__ent, 4),
        }

    def filter_skill_anchor_above_reag(self, min_decay_factor: float = 18.5) -> List[CompetenciesReportAggregatorSkillAnchorRecord]:
        """Return SkillAnchor records in report_aggregator where decay_factor_reag >= threshold."""
        return [r for r in self._cmp_reag_skill__registry.values() if r.decay_factor_reag >= min_decay_factor]

    def export_skill_anchor_snapshot_reag(self) -> str:
        """Serialize SkillAnchor report_aggregator registry state as JSON snapshot."""
        cmp_reag_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_reag_stage,
                "decay_factor": r.decay_factor_reag,
                "score": r.compute_skill_anchor_score_reag(),
            }
            for r in self._cmp_reag_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "report_aggregator", "entity": "SkillAnchor", "rows": cmp_reag_skill__rows}, indent=2)

@dataclass
class CompetenciesReportAggregatorRubricLinkRecord:
    """Analytical Report Aggregator record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_reag_stage: str = "INTRODUCED"
    mastery_level_reag: float = 22.0
    cmp_reag_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "reag", "rubric_link"])
    cmp_reag_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_reag(self, weight: float = 1.12) -> float:
        """Evaluate reag weighted mastery_level score for RubricLink."""
        cmp_reag_rubric_raw = (self.mastery_level_reag * weight) + 3.0
        cmp_reag_rubric_clamped = max(19.0, min(65.0, cmp_reag_rubric_raw))
        return round(cmp_reag_rubric_clamped, 4)

    def validate_rubric_link_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink report_aggregator invariants and mastery_level bounds [19.0, 65.0]."""
        cmp_reag_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_reag_rubric_issues.append("CMP-reag-05: missing rubric_link_id")
        if self.mastery_level_reag < 19.0 or self.mastery_level_reag > 65.0:
            cmp_reag_rubric_issues.append(f"CMP-reag-05: mastery_level={self.mastery_level_reag} outside [19.0, 65.0]")
        if self.competencies_reag_stage not in CMP_REPORT_AGGREGATOR_STATES:
            cmp_reag_rubric_issues.append(f"CMP-reag-05: invalid stage {self.competencies_reag_stage}")
        return len(cmp_reag_rubric_issues) == 0, cmp_reag_rubric_issues


class CompetenciesReportAggregatorRubricLinkProcessor:
    """Analytical Report Aggregator processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 65
    CMP_RUBRIC_LINK_FACTOR = 1.12

    def __init__(self):
        self._cmp_reag_rubric_registry: Dict[str, CompetenciesReportAggregatorRubricLinkRecord] = {}
        self._cmp_reag_rubric_audit: List[str] = []

    def upsert_rubric_link_reag(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesReportAggregatorRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in report_aggregator."""
        cmp_reag_rubric_rec = CompetenciesReportAggregatorRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_reag_stage=stage,
            mastery_level_reag=float(value),
        )
        self._cmp_reag_rubric_registry[rec_id] = cmp_reag_rubric_rec
        self._cmp_reag_rubric_audit.append(f"CMP:reag:RubricLink:{rec_id}={value:.2f}")
        return cmp_reag_rubric_rec

    def evaluate_rubric_link_cohort(self, cmp_reag_rubric_samples: List[float]) -> Dict[str, Any]:
        """Compute RubricLink cohort dispersion and z-score outlier count."""
        if not cmp_reag_rubric_samples:
            return {"entity": "RubricLink", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_reag_rubric_scaled = [round((v * self.CMP_RUBRIC_LINK_FACTOR) + 3.0, 4) for v in cmp_reag_rubric_samples]
        cmp_reag_rubric_n = len(cmp_reag_rubric_scaled)
        cmp_reag_rubric_mean = sum(cmp_reag_rubric_scaled) / float(cmp_reag_rubric_n)
        cmp_reag_rubric_var = sum((x - cmp_reag_rubric_mean) ** 2 for x in cmp_reag_rubric_scaled) / float(cmp_reag_rubric_n)
        cmp_reag_rubric_std = math.sqrt(cmp_reag_rubric_var) or 1e-6
        cmp_reag_rubric_outliers = sum(1 for x in cmp_reag_rubric_scaled if abs(x - cmp_reag_rubric_mean) > 2.0 * cmp_reag_rubric_std)
        return {
            "entity": "RubricLink",
            "metric": "mastery_level",
            "count": cmp_reag_rubric_n,
            "mean": round(cmp_reag_rubric_mean, 4),
            "std_dev": round(cmp_reag_rubric_std, 4),
            "outliers": cmp_reag_rubric_outliers,
        }

    def filter_rubric_link_above_reag(self, min_mastery_level: float = 33.0) -> List[CompetenciesReportAggregatorRubricLinkRecord]:
        """Return RubricLink records in report_aggregator where mastery_level_reag >= threshold."""
        return [r for r in self._cmp_reag_rubric_registry.values() if r.mastery_level_reag >= min_mastery_level]

    def export_rubric_link_snapshot_reag(self) -> str:
        """Serialize RubricLink report_aggregator registry state as JSON snapshot."""
        cmp_reag_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_reag_stage,
                "mastery_level": r.mastery_level_reag,
                "score": r.compute_rubric_link_score_reag(),
            }
            for r in self._cmp_reag_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "report_aggregator", "entity": "RubricLink", "rows": cmp_reag_rubric_rows}, indent=2)

@dataclass
class CompetenciesReportAggregatorEvidenceArtifactRecord:
    """Analytical Report Aggregator record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_reag_stage: str = "PRACTICED"
    bloom_depth_reag: float = 9.1
    cmp_reag_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "reag", "evidence_artifact"])
    cmp_reag_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_reag(self, weight: float = 1.29) -> float:
        """Evaluate reag weighted bloom_depth score for EvidenceArtifact."""
        cmp_reag_eviden_raw = (self.bloom_depth_reag * weight) + 4.1
        cmp_reag_eviden_clamped = max(5.0, min(94.0, cmp_reag_eviden_raw))
        return round(cmp_reag_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact report_aggregator invariants and bloom_depth bounds [5.0, 94.0]."""
        cmp_reag_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_reag_eviden_issues.append("CMP-reag-06: missing evidence_artifact_id")
        if self.bloom_depth_reag < 5.0 or self.bloom_depth_reag > 94.0:
            cmp_reag_eviden_issues.append(f"CMP-reag-06: bloom_depth={self.bloom_depth_reag} outside [5.0, 94.0]")
        if self.competencies_reag_stage not in CMP_REPORT_AGGREGATOR_STATES:
            cmp_reag_eviden_issues.append(f"CMP-reag-06: invalid stage {self.competencies_reag_stage}")
        return len(cmp_reag_eviden_issues) == 0, cmp_reag_eviden_issues


class CompetenciesReportAggregatorEvidenceArtifactProcessor:
    """Analytical Report Aggregator processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 94
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.29

    def __init__(self):
        self._cmp_reag_eviden_registry: Dict[str, CompetenciesReportAggregatorEvidenceArtifactRecord] = {}
        self._cmp_reag_eviden_audit: List[str] = []

    def upsert_evidence_artifact_reag(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesReportAggregatorEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in report_aggregator."""
        cmp_reag_eviden_rec = CompetenciesReportAggregatorEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_reag_stage=stage,
            bloom_depth_reag=float(value),
        )
        self._cmp_reag_eviden_registry[rec_id] = cmp_reag_eviden_rec
        self._cmp_reag_eviden_audit.append(f"CMP:reag:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_reag_eviden_rec

    def smooth_evidence_artifact_series(self, cmp_reag_eviden_series: List[float], alpha: float = 0.39) -> Dict[str, Any]:
        """Apply exponential smoothing over EvidenceArtifact bloom_depth time series."""
        if not cmp_reag_eviden_series:
            return {"entity": "EvidenceArtifact", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        cmp_reag_eviden_ema = cmp_reag_eviden_series[0] * self.CMP_EVIDENCE_ARTIFACT_FACTOR
        cmp_reag_eviden_prev = cmp_reag_eviden_ema
        for cmp_reag_eviden_pt in cmp_reag_eviden_series[1:]:
            cmp_reag_eviden_prev = cmp_reag_eviden_ema
            cmp_reag_eviden_adj = (cmp_reag_eviden_pt * self.CMP_EVIDENCE_ARTIFACT_FACTOR) + 4.1
            cmp_reag_eviden_ema = (alpha * cmp_reag_eviden_adj) + ((1.0 - alpha) * cmp_reag_eviden_ema)
        return {
            "entity": "EvidenceArtifact",
            "metric": "bloom_depth",
            "ema": round(cmp_reag_eviden_ema, 4),
            "slope": round(cmp_reag_eviden_ema - cmp_reag_eviden_prev, 4),
        }

    def filter_evidence_artifact_above_reag(self, min_bloom_depth: float = 22.5) -> List[CompetenciesReportAggregatorEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in report_aggregator where bloom_depth_reag >= threshold."""
        return [r for r in self._cmp_reag_eviden_registry.values() if r.bloom_depth_reag >= min_bloom_depth]

    def export_evidence_artifact_snapshot_reag(self) -> str:
        """Serialize EvidenceArtifact report_aggregator registry state as JSON snapshot."""
        cmp_reag_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_reag_stage,
                "bloom_depth": r.bloom_depth_reag,
                "score": r.compute_evidence_artifact_score_reag(),
            }
            for r in self._cmp_reag_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "report_aggregator", "entity": "EvidenceArtifact", "rows": cmp_reag_eviden_rows}, indent=2)
