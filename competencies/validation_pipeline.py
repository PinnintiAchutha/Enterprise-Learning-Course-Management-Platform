"""Enterprise LMS Competencies: Business Invariant Validator.

Domain Code: CMP | Module: competencies.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_VALIDATION_PIPELINE_VERSION = "2.6.5"
CMP_VALIDATION_PIPELINE_SEED = 185
CMP_VALIDATION_PIPELINE_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_VALIDATION_PIPELINE_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesValidationPipelineDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.6
    bloom_depth: float = 1.25
    evidence_weight: float = 15.0
    decay_factor: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_validation_pipeline_185"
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

class CompetenciesValidationPipelineService:
    """Specialized Business Invariant Validator controller for Competencies (CMP)."""

    def __init__(self, capacity: int = 285):
        self.capacity = capacity
        self._competencies_validation_pipeline_items: Dict[str, CompetenciesValidationPipelineDescriptor] = {}
        self._competencies_validation_pipeline_events: List[str] = []

    def register_bloom_node_cmp(self, item: CompetenciesValidationPipelineDescriptor) -> CompetenciesValidationPipelineDescriptor:
        """Register BloomNode descriptor inside Competencies validation_pipeline."""
        uid = item.competencies_uid
        self._competencies_validation_pipeline_items[uid] = item
        self._competencies_validation_pipeline_events.append(f"CMP:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_mastery_gate_cmp(self) -> Dict[str, Any]:
        """Summarize mastery_level and bloom_depth across registered MasteryGate records."""
        items = list(self._competencies_validation_pipeline_items.values())
        if not items:
            return {"domain": "competencies", "archetype": "validation_pipeline", "count": 0, "mastery_level_avg": 0.0}
        avg_m0 = sum(getattr(it, "mastery_level", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "bloom_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "competencies",
            "archetype": "validation_pipeline",
            "count": len(items),
            "mastery_level_avg": round(avg_m0, 4),
            "bloom_depth_avg": round(avg_m1, 4),
        }

@dataclass
class CompetenciesValidationPipelineBloomNodeRecord:
    """Business Invariant Validator record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_vapi_stage: str = "INTRODUCED"
    mastery_level_vapi: float = 14.8
    cmp_vapi_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "vapi", "bloom_node"])
    cmp_vapi_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_vapi(self, weight: float = 1.15) -> float:
        """Evaluate vapi weighted mastery_level score for BloomNode."""
        cmp_vapi_bloom__raw = (self.mastery_level_vapi * weight) + 3.8
        cmp_vapi_bloom__clamped = max(11.0, min(85.0, cmp_vapi_bloom__raw))
        return round(cmp_vapi_bloom__clamped, 4)

    def validate_bloom_node_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode validation_pipeline invariants and mastery_level bounds [11.0, 85.0]."""
        cmp_vapi_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_vapi_bloom__issues.append("CMP-vapi-01: missing bloom_node_id")
        if self.mastery_level_vapi < 11.0 or self.mastery_level_vapi > 85.0:
            cmp_vapi_bloom__issues.append(f"CMP-vapi-01: mastery_level={self.mastery_level_vapi} outside [11.0, 85.0]")
        if self.competencies_vapi_stage not in CMP_VALIDATION_PIPELINE_STATES:
            cmp_vapi_bloom__issues.append(f"CMP-vapi-01: invalid stage {self.competencies_vapi_stage}")
        return len(cmp_vapi_bloom__issues) == 0, cmp_vapi_bloom__issues


class CompetenciesValidationPipelineBloomNodeProcessor:
    """Business Invariant Validator processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 85
    CMP_BLOOM_NODE_FACTOR = 1.15

    def __init__(self):
        self._cmp_vapi_bloom__registry: Dict[str, CompetenciesValidationPipelineBloomNodeRecord] = {}
        self._cmp_vapi_bloom__audit: List[str] = []

    def upsert_bloom_node_vapi(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesValidationPipelineBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in validation_pipeline."""
        cmp_vapi_bloom__rec = CompetenciesValidationPipelineBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_vapi_stage=stage,
            mastery_level_vapi=float(value),
        )
        self._cmp_vapi_bloom__registry[rec_id] = cmp_vapi_bloom__rec
        self._cmp_vapi_bloom__audit.append(f"CMP:vapi:BloomNode:{rec_id}={value:.2f}")
        return cmp_vapi_bloom__rec

    def entropy_bloom_node_buckets(self, cmp_vapi_bloom__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for BloomNode."""
        if not cmp_vapi_bloom__points:
            return {"entity": "BloomNode", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        cmp_vapi_bloom__lo, cmp_vapi_bloom__hi = min(cmp_vapi_bloom__points), max(cmp_vapi_bloom__points)
        cmp_vapi_bloom__span = (cmp_vapi_bloom__hi - cmp_vapi_bloom__lo) or 1.0
        cmp_vapi_bloom__hist = [0] * bins
        for cmp_vapi_bloom__p in cmp_vapi_bloom__points:
            cmp_vapi_bloom__bi = min(bins - 1, int(((cmp_vapi_bloom__p - cmp_vapi_bloom__lo) / cmp_vapi_bloom__span) * bins))
            cmp_vapi_bloom__hist[cmp_vapi_bloom__bi] += 1
        cmp_vapi_bloom__tot = float(len(cmp_vapi_bloom__points))
        cmp_vapi_bloom__ent = -sum((c / cmp_vapi_bloom__tot) * math.log2(c / cmp_vapi_bloom__tot) for c in cmp_vapi_bloom__hist if c > 0)
        return {
            "entity": "BloomNode",
            "bins": cmp_vapi_bloom__hist,
            "entropy": round(cmp_vapi_bloom__ent, 4),
        }

    def filter_bloom_node_above_vapi(self, min_mastery_level: float = 11.0) -> List[CompetenciesValidationPipelineBloomNodeRecord]:
        """Return BloomNode records in validation_pipeline where mastery_level_vapi >= threshold."""
        return [r for r in self._cmp_vapi_bloom__registry.values() if r.mastery_level_vapi >= min_mastery_level]

    def export_bloom_node_snapshot_vapi(self) -> str:
        """Serialize BloomNode validation_pipeline registry state as JSON snapshot."""
        cmp_vapi_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_vapi_stage,
                "mastery_level": r.mastery_level_vapi,
                "score": r.compute_bloom_node_score_vapi(),
            }
            for r in self._cmp_vapi_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "validation_pipeline", "entity": "BloomNode", "rows": cmp_vapi_bloom__rows}, indent=2)

@dataclass
class CompetenciesValidationPipelineMasteryGateRecord:
    """Business Invariant Validator record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_vapi_stage: str = "PRACTICED"
    bloom_depth_vapi: float = 25.5
    cmp_vapi_master_tags: List[str] = field(default_factory=lambda: ["CMP", "vapi", "mastery_gate"])
    cmp_vapi_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_vapi(self, weight: float = 1.32) -> float:
        """Evaluate vapi weighted bloom_depth score for MasteryGate."""
        cmp_vapi_master_raw = (self.bloom_depth_vapi * weight) + 3.5
        cmp_vapi_master_clamped = max(22.0, min(114.0, cmp_vapi_master_raw))
        return round(cmp_vapi_master_clamped, 4)

    def validate_mastery_gate_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate validation_pipeline invariants and bloom_depth bounds [22.0, 114.0]."""
        cmp_vapi_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_vapi_master_issues.append("CMP-vapi-02: missing mastery_gate_id")
        if self.bloom_depth_vapi < 22.0 or self.bloom_depth_vapi > 114.0:
            cmp_vapi_master_issues.append(f"CMP-vapi-02: bloom_depth={self.bloom_depth_vapi} outside [22.0, 114.0]")
        if self.competencies_vapi_stage not in CMP_VALIDATION_PIPELINE_STATES:
            cmp_vapi_master_issues.append(f"CMP-vapi-02: invalid stage {self.competencies_vapi_stage}")
        return len(cmp_vapi_master_issues) == 0, cmp_vapi_master_issues


class CompetenciesValidationPipelineMasteryGateProcessor:
    """Business Invariant Validator processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 114
    CMP_MASTERY_GATE_FACTOR = 1.32

    def __init__(self):
        self._cmp_vapi_master_registry: Dict[str, CompetenciesValidationPipelineMasteryGateRecord] = {}
        self._cmp_vapi_master_audit: List[str] = []

    def upsert_mastery_gate_vapi(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesValidationPipelineMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in validation_pipeline."""
        cmp_vapi_master_rec = CompetenciesValidationPipelineMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_vapi_stage=stage,
            bloom_depth_vapi=float(value),
        )
        self._cmp_vapi_master_registry[rec_id] = cmp_vapi_master_rec
        self._cmp_vapi_master_audit.append(f"CMP:vapi:MasteryGate:{rec_id}={value:.2f}")
        return cmp_vapi_master_rec

    def evaluate_mastery_gate_cohort(self, cmp_vapi_master_samples: List[float]) -> Dict[str, Any]:
        """Compute MasteryGate cohort dispersion and z-score outlier count."""
        if not cmp_vapi_master_samples:
            return {"entity": "MasteryGate", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_vapi_master_scaled = [round((v * self.CMP_MASTERY_GATE_FACTOR) + 3.5, 4) for v in cmp_vapi_master_samples]
        cmp_vapi_master_n = len(cmp_vapi_master_scaled)
        cmp_vapi_master_mean = sum(cmp_vapi_master_scaled) / float(cmp_vapi_master_n)
        cmp_vapi_master_var = sum((x - cmp_vapi_master_mean) ** 2 for x in cmp_vapi_master_scaled) / float(cmp_vapi_master_n)
        cmp_vapi_master_std = math.sqrt(cmp_vapi_master_var) or 1e-6
        cmp_vapi_master_outliers = sum(1 for x in cmp_vapi_master_scaled if abs(x - cmp_vapi_master_mean) > 2.0 * cmp_vapi_master_std)
        return {
            "entity": "MasteryGate",
            "metric": "bloom_depth",
            "count": cmp_vapi_master_n,
            "mean": round(cmp_vapi_master_mean, 4),
            "std_dev": round(cmp_vapi_master_std, 4),
            "outliers": cmp_vapi_master_outliers,
        }

    def filter_mastery_gate_above_vapi(self, min_bloom_depth: float = 25.5) -> List[CompetenciesValidationPipelineMasteryGateRecord]:
        """Return MasteryGate records in validation_pipeline where bloom_depth_vapi >= threshold."""
        return [r for r in self._cmp_vapi_master_registry.values() if r.bloom_depth_vapi >= min_bloom_depth]

    def export_mastery_gate_snapshot_vapi(self) -> str:
        """Serialize MasteryGate validation_pipeline registry state as JSON snapshot."""
        cmp_vapi_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_vapi_stage,
                "bloom_depth": r.bloom_depth_vapi,
                "score": r.compute_mastery_gate_score_vapi(),
            }
            for r in self._cmp_vapi_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "validation_pipeline", "entity": "MasteryGate", "rows": cmp_vapi_master_rows}, indent=2)

@dataclass
class CompetenciesValidationPipelineOutcomeMatrixRecord:
    """Business Invariant Validator record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_vapi_stage: str = "DEMONSTRATED"
    evidence_weight_vapi: float = 11.2
    cmp_vapi_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "vapi", "outcome_matrix"])
    cmp_vapi_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_vapi(self, weight: float = 1.49) -> float:
        """Evaluate vapi weighted evidence_weight score for OutcomeMatrix."""
        cmp_vapi_outcom_raw = (self.evidence_weight_vapi * weight) + 3.2
        cmp_vapi_outcom_clamped = max(8.0, min(143.0, cmp_vapi_outcom_raw))
        return round(cmp_vapi_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix validation_pipeline invariants and evidence_weight bounds [8.0, 143.0]."""
        cmp_vapi_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_vapi_outcom_issues.append("CMP-vapi-03: missing outcome_matrix_id")
        if self.evidence_weight_vapi < 8.0 or self.evidence_weight_vapi > 143.0:
            cmp_vapi_outcom_issues.append(f"CMP-vapi-03: evidence_weight={self.evidence_weight_vapi} outside [8.0, 143.0]")
        if self.competencies_vapi_stage not in CMP_VALIDATION_PIPELINE_STATES:
            cmp_vapi_outcom_issues.append(f"CMP-vapi-03: invalid stage {self.competencies_vapi_stage}")
        return len(cmp_vapi_outcom_issues) == 0, cmp_vapi_outcom_issues


class CompetenciesValidationPipelineOutcomeMatrixProcessor:
    """Business Invariant Validator processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 143
    CMP_OUTCOME_MATRIX_FACTOR = 1.49

    def __init__(self):
        self._cmp_vapi_outcom_registry: Dict[str, CompetenciesValidationPipelineOutcomeMatrixRecord] = {}
        self._cmp_vapi_outcom_audit: List[str] = []

    def upsert_outcome_matrix_vapi(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesValidationPipelineOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in validation_pipeline."""
        cmp_vapi_outcom_rec = CompetenciesValidationPipelineOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_vapi_stage=stage,
            evidence_weight_vapi=float(value),
        )
        self._cmp_vapi_outcom_registry[rec_id] = cmp_vapi_outcom_rec
        self._cmp_vapi_outcom_audit.append(f"CMP:vapi:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_vapi_outcom_rec

    def smooth_outcome_matrix_series(self, cmp_vapi_outcom_series: List[float], alpha: float = 0.22) -> Dict[str, Any]:
        """Apply exponential smoothing over OutcomeMatrix evidence_weight time series."""
        if not cmp_vapi_outcom_series:
            return {"entity": "OutcomeMatrix", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        cmp_vapi_outcom_ema = cmp_vapi_outcom_series[0] * self.CMP_OUTCOME_MATRIX_FACTOR
        cmp_vapi_outcom_prev = cmp_vapi_outcom_ema
        for cmp_vapi_outcom_pt in cmp_vapi_outcom_series[1:]:
            cmp_vapi_outcom_prev = cmp_vapi_outcom_ema
            cmp_vapi_outcom_adj = (cmp_vapi_outcom_pt * self.CMP_OUTCOME_MATRIX_FACTOR) + 3.2
            cmp_vapi_outcom_ema = (alpha * cmp_vapi_outcom_adj) + ((1.0 - alpha) * cmp_vapi_outcom_ema)
        return {
            "entity": "OutcomeMatrix",
            "metric": "evidence_weight",
            "ema": round(cmp_vapi_outcom_ema, 4),
            "slope": round(cmp_vapi_outcom_ema - cmp_vapi_outcom_prev, 4),
        }

    def filter_outcome_matrix_above_vapi(self, min_evidence_weight: float = 15.0) -> List[CompetenciesValidationPipelineOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in validation_pipeline where evidence_weight_vapi >= threshold."""
        return [r for r in self._cmp_vapi_outcom_registry.values() if r.evidence_weight_vapi >= min_evidence_weight]

    def export_outcome_matrix_snapshot_vapi(self) -> str:
        """Serialize OutcomeMatrix validation_pipeline registry state as JSON snapshot."""
        cmp_vapi_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_vapi_stage,
                "evidence_weight": r.evidence_weight_vapi,
                "score": r.compute_outcome_matrix_score_vapi(),
            }
            for r in self._cmp_vapi_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "validation_pipeline", "entity": "OutcomeMatrix", "rows": cmp_vapi_outcom_rows}, indent=2)

@dataclass
class CompetenciesValidationPipelineSkillAnchorRecord:
    """Business Invariant Validator record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_vapi_stage: str = "MASTERED"
    decay_factor_vapi: float = 21.9
    cmp_vapi_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "vapi", "skill_anchor"])
    cmp_vapi_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_vapi(self, weight: float = 1.66) -> float:
        """Evaluate vapi weighted decay_factor score for SkillAnchor."""
        cmp_vapi_skill__raw = (self.decay_factor_vapi * weight) + 2.9
        cmp_vapi_skill__clamped = max(19.0, min(172.0, cmp_vapi_skill__raw))
        return round(cmp_vapi_skill__clamped, 4)

    def validate_skill_anchor_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor validation_pipeline invariants and decay_factor bounds [19.0, 172.0]."""
        cmp_vapi_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_vapi_skill__issues.append("CMP-vapi-04: missing skill_anchor_id")
        if self.decay_factor_vapi < 19.0 or self.decay_factor_vapi > 172.0:
            cmp_vapi_skill__issues.append(f"CMP-vapi-04: decay_factor={self.decay_factor_vapi} outside [19.0, 172.0]")
        if self.competencies_vapi_stage not in CMP_VALIDATION_PIPELINE_STATES:
            cmp_vapi_skill__issues.append(f"CMP-vapi-04: invalid stage {self.competencies_vapi_stage}")
        return len(cmp_vapi_skill__issues) == 0, cmp_vapi_skill__issues


class CompetenciesValidationPipelineSkillAnchorProcessor:
    """Business Invariant Validator processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 172
    CMP_SKILL_ANCHOR_FACTOR = 1.66

    def __init__(self):
        self._cmp_vapi_skill__registry: Dict[str, CompetenciesValidationPipelineSkillAnchorRecord] = {}
        self._cmp_vapi_skill__audit: List[str] = []

    def upsert_skill_anchor_vapi(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesValidationPipelineSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in validation_pipeline."""
        cmp_vapi_skill__rec = CompetenciesValidationPipelineSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_vapi_stage=stage,
            decay_factor_vapi=float(value),
        )
        self._cmp_vapi_skill__registry[rec_id] = cmp_vapi_skill__rec
        self._cmp_vapi_skill__audit.append(f"CMP:vapi:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_vapi_skill__rec

    def quantiles_skill_anchor_band(self, cmp_vapi_skill__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SkillAnchor decay_factor."""
        if not cmp_vapi_skill__values:
            return {"entity": "SkillAnchor", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_vapi_skill__sorted = sorted(round(v * self.CMP_SKILL_ANCHOR_FACTOR + 2.9, 4) for v in cmp_vapi_skill__values)
        cmp_vapi_skill__k = len(cmp_vapi_skill__sorted) - 1
        cmp_vapi_skill__p25 = cmp_vapi_skill__sorted[int(0.25 * cmp_vapi_skill__k)]
        cmp_vapi_skill__p50 = cmp_vapi_skill__sorted[int(0.50 * cmp_vapi_skill__k)]
        cmp_vapi_skill__p90 = cmp_vapi_skill__sorted[int(0.90 * cmp_vapi_skill__k)]
        return {
            "entity": "SkillAnchor",
            "metric": "decay_factor",
            "p25": cmp_vapi_skill__p25,
            "p50": cmp_vapi_skill__p50,
            "p90": cmp_vapi_skill__p90,
        }

    def filter_skill_anchor_above_vapi(self, min_decay_factor: float = 29.5) -> List[CompetenciesValidationPipelineSkillAnchorRecord]:
        """Return SkillAnchor records in validation_pipeline where decay_factor_vapi >= threshold."""
        return [r for r in self._cmp_vapi_skill__registry.values() if r.decay_factor_vapi >= min_decay_factor]

    def export_skill_anchor_snapshot_vapi(self) -> str:
        """Serialize SkillAnchor validation_pipeline registry state as JSON snapshot."""
        cmp_vapi_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_vapi_stage,
                "decay_factor": r.decay_factor_vapi,
                "score": r.compute_skill_anchor_score_vapi(),
            }
            for r in self._cmp_vapi_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "validation_pipeline", "entity": "SkillAnchor", "rows": cmp_vapi_skill__rows}, indent=2)

@dataclass
class CompetenciesValidationPipelineRubricLinkRecord:
    """Business Invariant Validator record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_vapi_stage: str = "INTRODUCED"
    mastery_level_vapi: float = 7.6
    cmp_vapi_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "vapi", "rubric_link"])
    cmp_vapi_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_vapi(self, weight: float = 1.83) -> float:
        """Evaluate vapi weighted mastery_level score for RubricLink."""
        cmp_vapi_rubric_raw = (self.mastery_level_vapi * weight) + 2.6
        cmp_vapi_rubric_clamped = max(5.0, min(51.0, cmp_vapi_rubric_raw))
        return round(cmp_vapi_rubric_clamped, 4)

    def validate_rubric_link_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink validation_pipeline invariants and mastery_level bounds [5.0, 51.0]."""
        cmp_vapi_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_vapi_rubric_issues.append("CMP-vapi-05: missing rubric_link_id")
        if self.mastery_level_vapi < 5.0 or self.mastery_level_vapi > 51.0:
            cmp_vapi_rubric_issues.append(f"CMP-vapi-05: mastery_level={self.mastery_level_vapi} outside [5.0, 51.0]")
        if self.competencies_vapi_stage not in CMP_VALIDATION_PIPELINE_STATES:
            cmp_vapi_rubric_issues.append(f"CMP-vapi-05: invalid stage {self.competencies_vapi_stage}")
        return len(cmp_vapi_rubric_issues) == 0, cmp_vapi_rubric_issues


class CompetenciesValidationPipelineRubricLinkProcessor:
    """Business Invariant Validator processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 51
    CMP_RUBRIC_LINK_FACTOR = 1.83

    def __init__(self):
        self._cmp_vapi_rubric_registry: Dict[str, CompetenciesValidationPipelineRubricLinkRecord] = {}
        self._cmp_vapi_rubric_audit: List[str] = []

    def upsert_rubric_link_vapi(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesValidationPipelineRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in validation_pipeline."""
        cmp_vapi_rubric_rec = CompetenciesValidationPipelineRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_vapi_stage=stage,
            mastery_level_vapi=float(value),
        )
        self._cmp_vapi_rubric_registry[rec_id] = cmp_vapi_rubric_rec
        self._cmp_vapi_rubric_audit.append(f"CMP:vapi:RubricLink:{rec_id}={value:.2f}")
        return cmp_vapi_rubric_rec

    def audit_rubric_link_drift(self, cmp_vapi_rubric_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RubricLink threshold drift and integrity digest."""
        cmp_vapi_rubric_breaches = [x for x in cmp_vapi_rubric_obs if x < 5.0 or x > 51.0]
        cmp_vapi_rubric_digest_src = f"CMP:vapi:RubricLink:{len(cmp_vapi_rubric_obs)}:{len(cmp_vapi_rubric_breaches)}"
        cmp_vapi_rubric_digest = hashlib.sha256(cmp_vapi_rubric_digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_vapi_rubric_ratio = round(len(cmp_vapi_rubric_breaches) / float(len(cmp_vapi_rubric_obs)), 4) if cmp_vapi_rubric_obs else 0.0
        return {
            "entity": "RubricLink",
            "total": len(cmp_vapi_rubric_obs),
            "breaches": len(cmp_vapi_rubric_breaches),
            "breach_ratio": cmp_vapi_rubric_ratio,
            "digest": cmp_vapi_rubric_digest,
        }

    def filter_rubric_link_above_vapi(self, min_mastery_level: float = 19.0) -> List[CompetenciesValidationPipelineRubricLinkRecord]:
        """Return RubricLink records in validation_pipeline where mastery_level_vapi >= threshold."""
        return [r for r in self._cmp_vapi_rubric_registry.values() if r.mastery_level_vapi >= min_mastery_level]

    def export_rubric_link_snapshot_vapi(self) -> str:
        """Serialize RubricLink validation_pipeline registry state as JSON snapshot."""
        cmp_vapi_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_vapi_stage,
                "mastery_level": r.mastery_level_vapi,
                "score": r.compute_rubric_link_score_vapi(),
            }
            for r in self._cmp_vapi_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "validation_pipeline", "entity": "RubricLink", "rows": cmp_vapi_rubric_rows}, indent=2)

@dataclass
class CompetenciesValidationPipelineEvidenceArtifactRecord:
    """Business Invariant Validator record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_vapi_stage: str = "PRACTICED"
    bloom_depth_vapi: float = 18.3
    cmp_vapi_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "vapi", "evidence_artifact"])
    cmp_vapi_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_vapi(self, weight: float = 1.15) -> float:
        """Evaluate vapi weighted bloom_depth score for EvidenceArtifact."""
        cmp_vapi_eviden_raw = (self.bloom_depth_vapi * weight) + 2.3
        cmp_vapi_eviden_clamped = max(16.0, min(80.0, cmp_vapi_eviden_raw))
        return round(cmp_vapi_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact validation_pipeline invariants and bloom_depth bounds [16.0, 80.0]."""
        cmp_vapi_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_vapi_eviden_issues.append("CMP-vapi-06: missing evidence_artifact_id")
        if self.bloom_depth_vapi < 16.0 or self.bloom_depth_vapi > 80.0:
            cmp_vapi_eviden_issues.append(f"CMP-vapi-06: bloom_depth={self.bloom_depth_vapi} outside [16.0, 80.0]")
        if self.competencies_vapi_stage not in CMP_VALIDATION_PIPELINE_STATES:
            cmp_vapi_eviden_issues.append(f"CMP-vapi-06: invalid stage {self.competencies_vapi_stage}")
        return len(cmp_vapi_eviden_issues) == 0, cmp_vapi_eviden_issues


class CompetenciesValidationPipelineEvidenceArtifactProcessor:
    """Business Invariant Validator processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 80
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.15

    def __init__(self):
        self._cmp_vapi_eviden_registry: Dict[str, CompetenciesValidationPipelineEvidenceArtifactRecord] = {}
        self._cmp_vapi_eviden_audit: List[str] = []

    def upsert_evidence_artifact_vapi(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesValidationPipelineEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in validation_pipeline."""
        cmp_vapi_eviden_rec = CompetenciesValidationPipelineEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_vapi_stage=stage,
            bloom_depth_vapi=float(value),
        )
        self._cmp_vapi_eviden_registry[rec_id] = cmp_vapi_eviden_rec
        self._cmp_vapi_eviden_audit.append(f"CMP:vapi:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_vapi_eviden_rec

    def entropy_evidence_artifact_buckets(self, cmp_vapi_eviden_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for EvidenceArtifact."""
        if not cmp_vapi_eviden_points:
            return {"entity": "EvidenceArtifact", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        cmp_vapi_eviden_lo, cmp_vapi_eviden_hi = min(cmp_vapi_eviden_points), max(cmp_vapi_eviden_points)
        cmp_vapi_eviden_span = (cmp_vapi_eviden_hi - cmp_vapi_eviden_lo) or 1.0
        cmp_vapi_eviden_hist = [0] * bins
        for cmp_vapi_eviden_p in cmp_vapi_eviden_points:
            cmp_vapi_eviden_bi = min(bins - 1, int(((cmp_vapi_eviden_p - cmp_vapi_eviden_lo) / cmp_vapi_eviden_span) * bins))
            cmp_vapi_eviden_hist[cmp_vapi_eviden_bi] += 1
        cmp_vapi_eviden_tot = float(len(cmp_vapi_eviden_points))
        cmp_vapi_eviden_ent = -sum((c / cmp_vapi_eviden_tot) * math.log2(c / cmp_vapi_eviden_tot) for c in cmp_vapi_eviden_hist if c > 0)
        return {
            "entity": "EvidenceArtifact",
            "bins": cmp_vapi_eviden_hist,
            "entropy": round(cmp_vapi_eviden_ent, 4),
        }

    def filter_evidence_artifact_above_vapi(self, min_bloom_depth: float = 33.5) -> List[CompetenciesValidationPipelineEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in validation_pipeline where bloom_depth_vapi >= threshold."""
        return [r for r in self._cmp_vapi_eviden_registry.values() if r.bloom_depth_vapi >= min_bloom_depth]

    def export_evidence_artifact_snapshot_vapi(self) -> str:
        """Serialize EvidenceArtifact validation_pipeline registry state as JSON snapshot."""
        cmp_vapi_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_vapi_stage,
                "bloom_depth": r.bloom_depth_vapi,
                "score": r.compute_evidence_artifact_score_vapi(),
            }
            for r in self._cmp_vapi_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "validation_pipeline", "entity": "EvidenceArtifact", "rows": cmp_vapi_eviden_rows}, indent=2)
