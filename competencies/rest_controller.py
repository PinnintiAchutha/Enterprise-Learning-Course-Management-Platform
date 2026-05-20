"""Enterprise LMS Competencies: REST API Endpoint Controller.

Domain Code: CMP | Module: competencies.rest_controller
Implements request validation, route dispatch, and structured response envelopes for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_REST_CONTROLLER_VERSION = "2.6.0"
CMP_REST_CONTROLLER_SEED = 220
CMP_REST_CONTROLLER_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_REST_CONTROLLER_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesRestControllerDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.45
    bloom_depth: float = 1.5
    evidence_weight: float = 50.0
    decay_factor: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_rest_controller_220"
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

class CompetenciesRestControllerService:
    """Specialized REST API Endpoint Controller controller for Competencies (CMP)."""

    def __init__(self, capacity: int = 320):
        self.capacity = capacity
        self._competencies_rest_controller_items: Dict[str, CompetenciesRestControllerDescriptor] = {}
        self._competencies_rest_controller_events: List[str] = []

    def register_bloom_node_cmp(self, item: CompetenciesRestControllerDescriptor) -> CompetenciesRestControllerDescriptor:
        """Register BloomNode descriptor inside Competencies rest_controller."""
        uid = item.competencies_uid
        self._competencies_rest_controller_items[uid] = item
        self._competencies_rest_controller_events.append(f"CMP:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_mastery_gate_cmp(self) -> Dict[str, Any]:
        """Summarize mastery_level and bloom_depth across registered MasteryGate records."""
        items = list(self._competencies_rest_controller_items.values())
        if not items:
            return {"domain": "competencies", "archetype": "rest_controller", "count": 0, "mastery_level_avg": 0.0}
        avg_m0 = sum(getattr(it, "mastery_level", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "bloom_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "competencies",
            "archetype": "rest_controller",
            "count": len(items),
            "mastery_level_avg": round(avg_m0, 4),
            "bloom_depth_avg": round(avg_m1, 4),
        }

@dataclass
class CompetenciesRestControllerBloomNodeRecord:
    """REST API Endpoint Controller record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_reco_stage: str = "INTRODUCED"
    mastery_level_reco: float = 21.2
    cmp_reco_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "reco", "bloom_node"])
    cmp_reco_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_reco(self, weight: float = 1.5) -> float:
        """Evaluate reco weighted mastery_level score for BloomNode."""
        cmp_reco_bloom__raw = (self.mastery_level_reco * weight) + 0.2
        cmp_reco_bloom__clamped = max(21.0, min(120.0, cmp_reco_bloom__raw))
        return round(cmp_reco_bloom__clamped, 4)

    def validate_bloom_node_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode rest_controller invariants and mastery_level bounds [21.0, 120.0]."""
        cmp_reco_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_reco_bloom__issues.append("CMP-reco-01: missing bloom_node_id")
        if self.mastery_level_reco < 21.0 or self.mastery_level_reco > 120.0:
            cmp_reco_bloom__issues.append(f"CMP-reco-01: mastery_level={self.mastery_level_reco} outside [21.0, 120.0]")
        if self.competencies_reco_stage not in CMP_REST_CONTROLLER_STATES:
            cmp_reco_bloom__issues.append(f"CMP-reco-01: invalid stage {self.competencies_reco_stage}")
        return len(cmp_reco_bloom__issues) == 0, cmp_reco_bloom__issues


class CompetenciesRestControllerBloomNodeProcessor:
    """REST API Endpoint Controller processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 120
    CMP_BLOOM_NODE_FACTOR = 1.5

    def __init__(self):
        self._cmp_reco_bloom__registry: Dict[str, CompetenciesRestControllerBloomNodeRecord] = {}
        self._cmp_reco_bloom__audit: List[str] = []

    def upsert_bloom_node_reco(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesRestControllerBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in rest_controller."""
        cmp_reco_bloom__rec = CompetenciesRestControllerBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_reco_stage=stage,
            mastery_level_reco=float(value),
        )
        self._cmp_reco_bloom__registry[rec_id] = cmp_reco_bloom__rec
        self._cmp_reco_bloom__audit.append(f"CMP:reco:BloomNode:{rec_id}={value:.2f}")
        return cmp_reco_bloom__rec

    def entropy_bloom_node_buckets(self, cmp_reco_bloom__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for BloomNode."""
        if not cmp_reco_bloom__points:
            return {"entity": "BloomNode", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        cmp_reco_bloom__lo, cmp_reco_bloom__hi = min(cmp_reco_bloom__points), max(cmp_reco_bloom__points)
        cmp_reco_bloom__span = (cmp_reco_bloom__hi - cmp_reco_bloom__lo) or 1.0
        cmp_reco_bloom__hist = [0] * bins
        for cmp_reco_bloom__p in cmp_reco_bloom__points:
            cmp_reco_bloom__bi = min(bins - 1, int(((cmp_reco_bloom__p - cmp_reco_bloom__lo) / cmp_reco_bloom__span) * bins))
            cmp_reco_bloom__hist[cmp_reco_bloom__bi] += 1
        cmp_reco_bloom__tot = float(len(cmp_reco_bloom__points))
        cmp_reco_bloom__ent = -sum((c / cmp_reco_bloom__tot) * math.log2(c / cmp_reco_bloom__tot) for c in cmp_reco_bloom__hist if c > 0)
        return {
            "entity": "BloomNode",
            "bins": cmp_reco_bloom__hist,
            "entropy": round(cmp_reco_bloom__ent, 4),
        }

    def filter_bloom_node_above_reco(self, min_mastery_level: float = 21.0) -> List[CompetenciesRestControllerBloomNodeRecord]:
        """Return BloomNode records in rest_controller where mastery_level_reco >= threshold."""
        return [r for r in self._cmp_reco_bloom__registry.values() if r.mastery_level_reco >= min_mastery_level]

    def export_bloom_node_snapshot_reco(self) -> str:
        """Serialize BloomNode rest_controller registry state as JSON snapshot."""
        cmp_reco_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_reco_stage,
                "mastery_level": r.mastery_level_reco,
                "score": r.compute_bloom_node_score_reco(),
            }
            for r in self._cmp_reco_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "rest_controller", "entity": "BloomNode", "rows": cmp_reco_bloom__rows}, indent=2)

@dataclass
class CompetenciesRestControllerMasteryGateRecord:
    """REST API Endpoint Controller record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_reco_stage: str = "PRACTICED"
    bloom_depth_reco: float = 10.4
    cmp_reco_master_tags: List[str] = field(default_factory=lambda: ["CMP", "reco", "mastery_gate"])
    cmp_reco_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_reco(self, weight: float = 1.67) -> float:
        """Evaluate reco weighted bloom_depth score for MasteryGate."""
        cmp_reco_master_raw = (self.bloom_depth_reco * weight) + 3.4
        cmp_reco_master_clamped = max(7.0, min(149.0, cmp_reco_master_raw))
        return round(cmp_reco_master_clamped, 4)

    def validate_mastery_gate_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate rest_controller invariants and bloom_depth bounds [7.0, 149.0]."""
        cmp_reco_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_reco_master_issues.append("CMP-reco-02: missing mastery_gate_id")
        if self.bloom_depth_reco < 7.0 or self.bloom_depth_reco > 149.0:
            cmp_reco_master_issues.append(f"CMP-reco-02: bloom_depth={self.bloom_depth_reco} outside [7.0, 149.0]")
        if self.competencies_reco_stage not in CMP_REST_CONTROLLER_STATES:
            cmp_reco_master_issues.append(f"CMP-reco-02: invalid stage {self.competencies_reco_stage}")
        return len(cmp_reco_master_issues) == 0, cmp_reco_master_issues


class CompetenciesRestControllerMasteryGateProcessor:
    """REST API Endpoint Controller processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 149
    CMP_MASTERY_GATE_FACTOR = 1.67

    def __init__(self):
        self._cmp_reco_master_registry: Dict[str, CompetenciesRestControllerMasteryGateRecord] = {}
        self._cmp_reco_master_audit: List[str] = []

    def upsert_mastery_gate_reco(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesRestControllerMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in rest_controller."""
        cmp_reco_master_rec = CompetenciesRestControllerMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_reco_stage=stage,
            bloom_depth_reco=float(value),
        )
        self._cmp_reco_master_registry[rec_id] = cmp_reco_master_rec
        self._cmp_reco_master_audit.append(f"CMP:reco:MasteryGate:{rec_id}={value:.2f}")
        return cmp_reco_master_rec

    def evaluate_mastery_gate_cohort(self, cmp_reco_master_samples: List[float]) -> Dict[str, Any]:
        """Compute MasteryGate cohort dispersion and z-score outlier count."""
        if not cmp_reco_master_samples:
            return {"entity": "MasteryGate", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_reco_master_scaled = [round((v * self.CMP_MASTERY_GATE_FACTOR) + 3.4, 4) for v in cmp_reco_master_samples]
        cmp_reco_master_n = len(cmp_reco_master_scaled)
        cmp_reco_master_mean = sum(cmp_reco_master_scaled) / float(cmp_reco_master_n)
        cmp_reco_master_var = sum((x - cmp_reco_master_mean) ** 2 for x in cmp_reco_master_scaled) / float(cmp_reco_master_n)
        cmp_reco_master_std = math.sqrt(cmp_reco_master_var) or 1e-6
        cmp_reco_master_outliers = sum(1 for x in cmp_reco_master_scaled if abs(x - cmp_reco_master_mean) > 2.0 * cmp_reco_master_std)
        return {
            "entity": "MasteryGate",
            "metric": "bloom_depth",
            "count": cmp_reco_master_n,
            "mean": round(cmp_reco_master_mean, 4),
            "std_dev": round(cmp_reco_master_std, 4),
            "outliers": cmp_reco_master_outliers,
        }

    def filter_mastery_gate_above_reco(self, min_bloom_depth: float = 10.5) -> List[CompetenciesRestControllerMasteryGateRecord]:
        """Return MasteryGate records in rest_controller where bloom_depth_reco >= threshold."""
        return [r for r in self._cmp_reco_master_registry.values() if r.bloom_depth_reco >= min_bloom_depth]

    def export_mastery_gate_snapshot_reco(self) -> str:
        """Serialize MasteryGate rest_controller registry state as JSON snapshot."""
        cmp_reco_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_reco_stage,
                "bloom_depth": r.bloom_depth_reco,
                "score": r.compute_mastery_gate_score_reco(),
            }
            for r in self._cmp_reco_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "rest_controller", "entity": "MasteryGate", "rows": cmp_reco_master_rows}, indent=2)

@dataclass
class CompetenciesRestControllerOutcomeMatrixRecord:
    """REST API Endpoint Controller record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_reco_stage: str = "DEMONSTRATED"
    evidence_weight_reco: float = 19.9
    cmp_reco_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "reco", "outcome_matrix"])
    cmp_reco_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_reco(self, weight: float = 1.84) -> float:
        """Evaluate reco weighted evidence_weight score for OutcomeMatrix."""
        cmp_reco_outcom_raw = (self.evidence_weight_reco * weight) + 1.9
        cmp_reco_outcom_clamped = max(18.0, min(178.0, cmp_reco_outcom_raw))
        return round(cmp_reco_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix rest_controller invariants and evidence_weight bounds [18.0, 178.0]."""
        cmp_reco_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_reco_outcom_issues.append("CMP-reco-03: missing outcome_matrix_id")
        if self.evidence_weight_reco < 18.0 or self.evidence_weight_reco > 178.0:
            cmp_reco_outcom_issues.append(f"CMP-reco-03: evidence_weight={self.evidence_weight_reco} outside [18.0, 178.0]")
        if self.competencies_reco_stage not in CMP_REST_CONTROLLER_STATES:
            cmp_reco_outcom_issues.append(f"CMP-reco-03: invalid stage {self.competencies_reco_stage}")
        return len(cmp_reco_outcom_issues) == 0, cmp_reco_outcom_issues


class CompetenciesRestControllerOutcomeMatrixProcessor:
    """REST API Endpoint Controller processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 178
    CMP_OUTCOME_MATRIX_FACTOR = 1.84

    def __init__(self):
        self._cmp_reco_outcom_registry: Dict[str, CompetenciesRestControllerOutcomeMatrixRecord] = {}
        self._cmp_reco_outcom_audit: List[str] = []

    def upsert_outcome_matrix_reco(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesRestControllerOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in rest_controller."""
        cmp_reco_outcom_rec = CompetenciesRestControllerOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_reco_stage=stage,
            evidence_weight_reco=float(value),
        )
        self._cmp_reco_outcom_registry[rec_id] = cmp_reco_outcom_rec
        self._cmp_reco_outcom_audit.append(f"CMP:reco:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_reco_outcom_rec

    def smooth_outcome_matrix_series(self, cmp_reco_outcom_series: List[float], alpha: float = 0.57) -> Dict[str, Any]:
        """Apply exponential smoothing over OutcomeMatrix evidence_weight time series."""
        if not cmp_reco_outcom_series:
            return {"entity": "OutcomeMatrix", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        cmp_reco_outcom_ema = cmp_reco_outcom_series[0] * self.CMP_OUTCOME_MATRIX_FACTOR
        cmp_reco_outcom_prev = cmp_reco_outcom_ema
        for cmp_reco_outcom_pt in cmp_reco_outcom_series[1:]:
            cmp_reco_outcom_prev = cmp_reco_outcom_ema
            cmp_reco_outcom_adj = (cmp_reco_outcom_pt * self.CMP_OUTCOME_MATRIX_FACTOR) + 1.9
            cmp_reco_outcom_ema = (alpha * cmp_reco_outcom_adj) + ((1.0 - alpha) * cmp_reco_outcom_ema)
        return {
            "entity": "OutcomeMatrix",
            "metric": "evidence_weight",
            "ema": round(cmp_reco_outcom_ema, 4),
            "slope": round(cmp_reco_outcom_ema - cmp_reco_outcom_prev, 4),
        }

    def filter_outcome_matrix_above_reco(self, min_evidence_weight: float = 25.0) -> List[CompetenciesRestControllerOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in rest_controller where evidence_weight_reco >= threshold."""
        return [r for r in self._cmp_reco_outcom_registry.values() if r.evidence_weight_reco >= min_evidence_weight]

    def export_outcome_matrix_snapshot_reco(self) -> str:
        """Serialize OutcomeMatrix rest_controller registry state as JSON snapshot."""
        cmp_reco_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_reco_stage,
                "evidence_weight": r.evidence_weight_reco,
                "score": r.compute_outcome_matrix_score_reco(),
            }
            for r in self._cmp_reco_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "rest_controller", "entity": "OutcomeMatrix", "rows": cmp_reco_outcom_rows}, indent=2)

@dataclass
class CompetenciesRestControllerSkillAnchorRecord:
    """REST API Endpoint Controller record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_reco_stage: str = "MASTERED"
    decay_factor_reco: float = 4.4
    cmp_reco_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "reco", "skill_anchor"])
    cmp_reco_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_reco(self, weight: float = 1.16) -> float:
        """Evaluate reco weighted decay_factor score for SkillAnchor."""
        cmp_reco_skill__raw = (self.decay_factor_reco * weight) + 0.4
        cmp_reco_skill__clamped = max(4.0, min(57.0, cmp_reco_skill__raw))
        return round(cmp_reco_skill__clamped, 4)

    def validate_skill_anchor_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor rest_controller invariants and decay_factor bounds [4.0, 57.0]."""
        cmp_reco_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_reco_skill__issues.append("CMP-reco-04: missing skill_anchor_id")
        if self.decay_factor_reco < 4.0 or self.decay_factor_reco > 57.0:
            cmp_reco_skill__issues.append(f"CMP-reco-04: decay_factor={self.decay_factor_reco} outside [4.0, 57.0]")
        if self.competencies_reco_stage not in CMP_REST_CONTROLLER_STATES:
            cmp_reco_skill__issues.append(f"CMP-reco-04: invalid stage {self.competencies_reco_stage}")
        return len(cmp_reco_skill__issues) == 0, cmp_reco_skill__issues


class CompetenciesRestControllerSkillAnchorProcessor:
    """REST API Endpoint Controller processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 57
    CMP_SKILL_ANCHOR_FACTOR = 1.16

    def __init__(self):
        self._cmp_reco_skill__registry: Dict[str, CompetenciesRestControllerSkillAnchorRecord] = {}
        self._cmp_reco_skill__audit: List[str] = []

    def upsert_skill_anchor_reco(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesRestControllerSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in rest_controller."""
        cmp_reco_skill__rec = CompetenciesRestControllerSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_reco_stage=stage,
            decay_factor_reco=float(value),
        )
        self._cmp_reco_skill__registry[rec_id] = cmp_reco_skill__rec
        self._cmp_reco_skill__audit.append(f"CMP:reco:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_reco_skill__rec

    def quantiles_skill_anchor_band(self, cmp_reco_skill__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SkillAnchor decay_factor."""
        if not cmp_reco_skill__values:
            return {"entity": "SkillAnchor", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_reco_skill__sorted = sorted(round(v * self.CMP_SKILL_ANCHOR_FACTOR + 0.4, 4) for v in cmp_reco_skill__values)
        cmp_reco_skill__k = len(cmp_reco_skill__sorted) - 1
        cmp_reco_skill__p25 = cmp_reco_skill__sorted[int(0.25 * cmp_reco_skill__k)]
        cmp_reco_skill__p50 = cmp_reco_skill__sorted[int(0.50 * cmp_reco_skill__k)]
        cmp_reco_skill__p90 = cmp_reco_skill__sorted[int(0.90 * cmp_reco_skill__k)]
        return {
            "entity": "SkillAnchor",
            "metric": "decay_factor",
            "p25": cmp_reco_skill__p25,
            "p50": cmp_reco_skill__p50,
            "p90": cmp_reco_skill__p90,
        }

    def filter_skill_anchor_above_reco(self, min_decay_factor: float = 14.5) -> List[CompetenciesRestControllerSkillAnchorRecord]:
        """Return SkillAnchor records in rest_controller where decay_factor_reco >= threshold."""
        return [r for r in self._cmp_reco_skill__registry.values() if r.decay_factor_reco >= min_decay_factor]

    def export_skill_anchor_snapshot_reco(self) -> str:
        """Serialize SkillAnchor rest_controller registry state as JSON snapshot."""
        cmp_reco_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_reco_stage,
                "decay_factor": r.decay_factor_reco,
                "score": r.compute_skill_anchor_score_reco(),
            }
            for r in self._cmp_reco_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "rest_controller", "entity": "SkillAnchor", "rows": cmp_reco_skill__rows}, indent=2)

@dataclass
class CompetenciesRestControllerRubricLinkRecord:
    """REST API Endpoint Controller record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_reco_stage: str = "INTRODUCED"
    mastery_level_reco: float = 18.6
    cmp_reco_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "reco", "rubric_link"])
    cmp_reco_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_reco(self, weight: float = 1.33) -> float:
        """Evaluate reco weighted mastery_level score for RubricLink."""
        cmp_reco_rubric_raw = (self.mastery_level_reco * weight) + 3.6
        cmp_reco_rubric_clamped = max(15.0, min(86.0, cmp_reco_rubric_raw))
        return round(cmp_reco_rubric_clamped, 4)

    def validate_rubric_link_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink rest_controller invariants and mastery_level bounds [15.0, 86.0]."""
        cmp_reco_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_reco_rubric_issues.append("CMP-reco-05: missing rubric_link_id")
        if self.mastery_level_reco < 15.0 or self.mastery_level_reco > 86.0:
            cmp_reco_rubric_issues.append(f"CMP-reco-05: mastery_level={self.mastery_level_reco} outside [15.0, 86.0]")
        if self.competencies_reco_stage not in CMP_REST_CONTROLLER_STATES:
            cmp_reco_rubric_issues.append(f"CMP-reco-05: invalid stage {self.competencies_reco_stage}")
        return len(cmp_reco_rubric_issues) == 0, cmp_reco_rubric_issues


class CompetenciesRestControllerRubricLinkProcessor:
    """REST API Endpoint Controller processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 86
    CMP_RUBRIC_LINK_FACTOR = 1.33

    def __init__(self):
        self._cmp_reco_rubric_registry: Dict[str, CompetenciesRestControllerRubricLinkRecord] = {}
        self._cmp_reco_rubric_audit: List[str] = []

    def upsert_rubric_link_reco(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesRestControllerRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in rest_controller."""
        cmp_reco_rubric_rec = CompetenciesRestControllerRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_reco_stage=stage,
            mastery_level_reco=float(value),
        )
        self._cmp_reco_rubric_registry[rec_id] = cmp_reco_rubric_rec
        self._cmp_reco_rubric_audit.append(f"CMP:reco:RubricLink:{rec_id}={value:.2f}")
        return cmp_reco_rubric_rec

    def audit_rubric_link_drift(self, cmp_reco_rubric_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RubricLink threshold drift and integrity digest."""
        cmp_reco_rubric_breaches = [x for x in cmp_reco_rubric_obs if x < 15.0 or x > 86.0]
        cmp_reco_rubric_digest_src = f"CMP:reco:RubricLink:{len(cmp_reco_rubric_obs)}:{len(cmp_reco_rubric_breaches)}"
        cmp_reco_rubric_digest = hashlib.sha256(cmp_reco_rubric_digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_reco_rubric_ratio = round(len(cmp_reco_rubric_breaches) / float(len(cmp_reco_rubric_obs)), 4) if cmp_reco_rubric_obs else 0.0
        return {
            "entity": "RubricLink",
            "total": len(cmp_reco_rubric_obs),
            "breaches": len(cmp_reco_rubric_breaches),
            "breach_ratio": cmp_reco_rubric_ratio,
            "digest": cmp_reco_rubric_digest,
        }

    def filter_rubric_link_above_reco(self, min_mastery_level: float = 29.0) -> List[CompetenciesRestControllerRubricLinkRecord]:
        """Return RubricLink records in rest_controller where mastery_level_reco >= threshold."""
        return [r for r in self._cmp_reco_rubric_registry.values() if r.mastery_level_reco >= min_mastery_level]

    def export_rubric_link_snapshot_reco(self) -> str:
        """Serialize RubricLink rest_controller registry state as JSON snapshot."""
        cmp_reco_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_reco_stage,
                "mastery_level": r.mastery_level_reco,
                "score": r.compute_rubric_link_score_reco(),
            }
            for r in self._cmp_reco_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "rest_controller", "entity": "RubricLink", "rows": cmp_reco_rubric_rows}, indent=2)

@dataclass
class CompetenciesRestControllerEvidenceArtifactRecord:
    """REST API Endpoint Controller record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_reco_stage: str = "PRACTICED"
    bloom_depth_reco: float = 3.1
    cmp_reco_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "reco", "evidence_artifact"])
    cmp_reco_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_reco(self, weight: float = 1.5) -> float:
        """Evaluate reco weighted bloom_depth score for EvidenceArtifact."""
        cmp_reco_eviden_raw = (self.bloom_depth_reco * weight) + 2.1
        cmp_reco_eviden_clamped = max(1.0, min(115.0, cmp_reco_eviden_raw))
        return round(cmp_reco_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact rest_controller invariants and bloom_depth bounds [1.0, 115.0]."""
        cmp_reco_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_reco_eviden_issues.append("CMP-reco-06: missing evidence_artifact_id")
        if self.bloom_depth_reco < 1.0 or self.bloom_depth_reco > 115.0:
            cmp_reco_eviden_issues.append(f"CMP-reco-06: bloom_depth={self.bloom_depth_reco} outside [1.0, 115.0]")
        if self.competencies_reco_stage not in CMP_REST_CONTROLLER_STATES:
            cmp_reco_eviden_issues.append(f"CMP-reco-06: invalid stage {self.competencies_reco_stage}")
        return len(cmp_reco_eviden_issues) == 0, cmp_reco_eviden_issues


class CompetenciesRestControllerEvidenceArtifactProcessor:
    """REST API Endpoint Controller processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 115
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.5

    def __init__(self):
        self._cmp_reco_eviden_registry: Dict[str, CompetenciesRestControllerEvidenceArtifactRecord] = {}
        self._cmp_reco_eviden_audit: List[str] = []

    def upsert_evidence_artifact_reco(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesRestControllerEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in rest_controller."""
        cmp_reco_eviden_rec = CompetenciesRestControllerEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_reco_stage=stage,
            bloom_depth_reco=float(value),
        )
        self._cmp_reco_eviden_registry[rec_id] = cmp_reco_eviden_rec
        self._cmp_reco_eviden_audit.append(f"CMP:reco:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_reco_eviden_rec

    def entropy_evidence_artifact_buckets(self, cmp_reco_eviden_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for EvidenceArtifact."""
        if not cmp_reco_eviden_points:
            return {"entity": "EvidenceArtifact", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        cmp_reco_eviden_lo, cmp_reco_eviden_hi = min(cmp_reco_eviden_points), max(cmp_reco_eviden_points)
        cmp_reco_eviden_span = (cmp_reco_eviden_hi - cmp_reco_eviden_lo) or 1.0
        cmp_reco_eviden_hist = [0] * bins
        for cmp_reco_eviden_p in cmp_reco_eviden_points:
            cmp_reco_eviden_bi = min(bins - 1, int(((cmp_reco_eviden_p - cmp_reco_eviden_lo) / cmp_reco_eviden_span) * bins))
            cmp_reco_eviden_hist[cmp_reco_eviden_bi] += 1
        cmp_reco_eviden_tot = float(len(cmp_reco_eviden_points))
        cmp_reco_eviden_ent = -sum((c / cmp_reco_eviden_tot) * math.log2(c / cmp_reco_eviden_tot) for c in cmp_reco_eviden_hist if c > 0)
        return {
            "entity": "EvidenceArtifact",
            "bins": cmp_reco_eviden_hist,
            "entropy": round(cmp_reco_eviden_ent, 4),
        }

    def filter_evidence_artifact_above_reco(self, min_bloom_depth: float = 18.5) -> List[CompetenciesRestControllerEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in rest_controller where bloom_depth_reco >= threshold."""
        return [r for r in self._cmp_reco_eviden_registry.values() if r.bloom_depth_reco >= min_bloom_depth]

    def export_evidence_artifact_snapshot_reco(self) -> str:
        """Serialize EvidenceArtifact rest_controller registry state as JSON snapshot."""
        cmp_reco_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_reco_stage,
                "bloom_depth": r.bloom_depth_reco,
                "score": r.compute_evidence_artifact_score_reco(),
            }
            for r in self._cmp_reco_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "rest_controller", "entity": "EvidenceArtifact", "rows": cmp_reco_eviden_rows}, indent=2)
