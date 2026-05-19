"""Enterprise LMS Competencies: Institutional Policy Evaluator.

Domain Code: CMP | Module: competencies.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_POLICY_EVALUATOR_VERSION = "2.6.4"
CMP_POLICY_EVALUATOR_SEED = 234
CMP_POLICY_EVALUATOR_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_POLICY_EVALUATOR_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesPolicyEvaluatorDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.59
    bloom_depth: float = 2.2
    evidence_weight: float = 64.0
    decay_factor: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_policy_evaluator_234"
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

class CompetenciesPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Competencies (CMP)."""

    def __init__(self, capacity: int = 334):
        self.capacity = capacity
        self._competencies_policy_evaluator_items: Dict[str, CompetenciesPolicyEvaluatorDescriptor] = {}
        self._competencies_policy_evaluator_events: List[str] = []

    def register_bloom_node_cmp(self, item: CompetenciesPolicyEvaluatorDescriptor) -> CompetenciesPolicyEvaluatorDescriptor:
        """Register BloomNode descriptor inside Competencies policy_evaluator."""
        uid = item.competencies_uid
        self._competencies_policy_evaluator_items[uid] = item
        self._competencies_policy_evaluator_events.append(f"CMP:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_mastery_gate_cmp(self) -> Dict[str, Any]:
        """Summarize mastery_level and bloom_depth across registered MasteryGate records."""
        items = list(self._competencies_policy_evaluator_items.values())
        if not items:
            return {"domain": "competencies", "archetype": "policy_evaluator", "count": 0, "mastery_level_avg": 0.0}
        avg_m0 = sum(getattr(it, "mastery_level", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "bloom_depth", 0.0) for it in items) / len(items)
        return {
            "domain": "competencies",
            "archetype": "policy_evaluator",
            "count": len(items),
            "mastery_level_avg": round(avg_m0, 4),
            "bloom_depth_avg": round(avg_m1, 4),
        }

@dataclass
class CompetenciesPolicyEvaluatorBloomNodeRecord:
    """Institutional Policy Evaluator record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_poev_stage: str = "INTRODUCED"
    mastery_level_poev: float = 14.4
    cmp_poev_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "poev", "bloom_node"])
    cmp_poev_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_poev(self, weight: float = 1.64) -> float:
        """Evaluate poev weighted mastery_level score for BloomNode."""
        cmp_poev_bloom__raw = (self.mastery_level_poev * weight) + 4.4
        cmp_poev_bloom__clamped = max(10.0, min(134.0, cmp_poev_bloom__raw))
        return round(cmp_poev_bloom__clamped, 4)

    def validate_bloom_node_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode policy_evaluator invariants and mastery_level bounds [10.0, 134.0]."""
        cmp_poev_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_poev_bloom__issues.append("CMP-poev-01: missing bloom_node_id")
        if self.mastery_level_poev < 10.0 or self.mastery_level_poev > 134.0:
            cmp_poev_bloom__issues.append(f"CMP-poev-01: mastery_level={self.mastery_level_poev} outside [10.0, 134.0]")
        if self.competencies_poev_stage not in CMP_POLICY_EVALUATOR_STATES:
            cmp_poev_bloom__issues.append(f"CMP-poev-01: invalid stage {self.competencies_poev_stage}")
        return len(cmp_poev_bloom__issues) == 0, cmp_poev_bloom__issues


class CompetenciesPolicyEvaluatorBloomNodeProcessor:
    """Institutional Policy Evaluator processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 134
    CMP_BLOOM_NODE_FACTOR = 1.64

    def __init__(self):
        self._cmp_poev_bloom__registry: Dict[str, CompetenciesPolicyEvaluatorBloomNodeRecord] = {}
        self._cmp_poev_bloom__audit: List[str] = []

    def upsert_bloom_node_poev(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesPolicyEvaluatorBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in policy_evaluator."""
        cmp_poev_bloom__rec = CompetenciesPolicyEvaluatorBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_poev_stage=stage,
            mastery_level_poev=float(value),
        )
        self._cmp_poev_bloom__registry[rec_id] = cmp_poev_bloom__rec
        self._cmp_poev_bloom__audit.append(f"CMP:poev:BloomNode:{rec_id}={value:.2f}")
        return cmp_poev_bloom__rec

    def smooth_bloom_node_series(self, cmp_poev_bloom__series: List[float], alpha: float = 0.69) -> Dict[str, Any]:
        """Apply exponential smoothing over BloomNode mastery_level time series."""
        if not cmp_poev_bloom__series:
            return {"entity": "BloomNode", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        cmp_poev_bloom__ema = cmp_poev_bloom__series[0] * self.CMP_BLOOM_NODE_FACTOR
        cmp_poev_bloom__prev = cmp_poev_bloom__ema
        for cmp_poev_bloom__pt in cmp_poev_bloom__series[1:]:
            cmp_poev_bloom__prev = cmp_poev_bloom__ema
            cmp_poev_bloom__adj = (cmp_poev_bloom__pt * self.CMP_BLOOM_NODE_FACTOR) + 4.4
            cmp_poev_bloom__ema = (alpha * cmp_poev_bloom__adj) + ((1.0 - alpha) * cmp_poev_bloom__ema)
        return {
            "entity": "BloomNode",
            "metric": "mastery_level",
            "ema": round(cmp_poev_bloom__ema, 4),
            "slope": round(cmp_poev_bloom__ema - cmp_poev_bloom__prev, 4),
        }

    def filter_bloom_node_above_poev(self, min_mastery_level: float = 10.0) -> List[CompetenciesPolicyEvaluatorBloomNodeRecord]:
        """Return BloomNode records in policy_evaluator where mastery_level_poev >= threshold."""
        return [r for r in self._cmp_poev_bloom__registry.values() if r.mastery_level_poev >= min_mastery_level]

    def export_bloom_node_snapshot_poev(self) -> str:
        """Serialize BloomNode policy_evaluator registry state as JSON snapshot."""
        cmp_poev_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_poev_stage,
                "mastery_level": r.mastery_level_poev,
                "score": r.compute_bloom_node_score_poev(),
            }
            for r in self._cmp_poev_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "policy_evaluator", "entity": "BloomNode", "rows": cmp_poev_bloom__rows}, indent=2)

@dataclass
class CompetenciesPolicyEvaluatorMasteryGateRecord:
    """Institutional Policy Evaluator record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_poev_stage: str = "PRACTICED"
    bloom_depth_poev: float = 25.3
    cmp_poev_master_tags: List[str] = field(default_factory=lambda: ["CMP", "poev", "mastery_gate"])
    cmp_poev_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_poev(self, weight: float = 1.81) -> float:
        """Evaluate poev weighted bloom_depth score for MasteryGate."""
        cmp_poev_master_raw = (self.bloom_depth_poev * weight) + 4.3
        cmp_poev_master_clamped = max(21.0, min(163.0, cmp_poev_master_raw))
        return round(cmp_poev_master_clamped, 4)

    def validate_mastery_gate_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate policy_evaluator invariants and bloom_depth bounds [21.0, 163.0]."""
        cmp_poev_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_poev_master_issues.append("CMP-poev-02: missing mastery_gate_id")
        if self.bloom_depth_poev < 21.0 or self.bloom_depth_poev > 163.0:
            cmp_poev_master_issues.append(f"CMP-poev-02: bloom_depth={self.bloom_depth_poev} outside [21.0, 163.0]")
        if self.competencies_poev_stage not in CMP_POLICY_EVALUATOR_STATES:
            cmp_poev_master_issues.append(f"CMP-poev-02: invalid stage {self.competencies_poev_stage}")
        return len(cmp_poev_master_issues) == 0, cmp_poev_master_issues


class CompetenciesPolicyEvaluatorMasteryGateProcessor:
    """Institutional Policy Evaluator processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 163
    CMP_MASTERY_GATE_FACTOR = 1.81

    def __init__(self):
        self._cmp_poev_master_registry: Dict[str, CompetenciesPolicyEvaluatorMasteryGateRecord] = {}
        self._cmp_poev_master_audit: List[str] = []

    def upsert_mastery_gate_poev(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesPolicyEvaluatorMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in policy_evaluator."""
        cmp_poev_master_rec = CompetenciesPolicyEvaluatorMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_poev_stage=stage,
            bloom_depth_poev=float(value),
        )
        self._cmp_poev_master_registry[rec_id] = cmp_poev_master_rec
        self._cmp_poev_master_audit.append(f"CMP:poev:MasteryGate:{rec_id}={value:.2f}")
        return cmp_poev_master_rec

    def quantiles_mastery_gate_band(self, cmp_poev_master_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MasteryGate bloom_depth."""
        if not cmp_poev_master_values:
            return {"entity": "MasteryGate", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_poev_master_sorted = sorted(round(v * self.CMP_MASTERY_GATE_FACTOR + 4.3, 4) for v in cmp_poev_master_values)
        cmp_poev_master_k = len(cmp_poev_master_sorted) - 1
        cmp_poev_master_p25 = cmp_poev_master_sorted[int(0.25 * cmp_poev_master_k)]
        cmp_poev_master_p50 = cmp_poev_master_sorted[int(0.50 * cmp_poev_master_k)]
        cmp_poev_master_p90 = cmp_poev_master_sorted[int(0.90 * cmp_poev_master_k)]
        return {
            "entity": "MasteryGate",
            "metric": "bloom_depth",
            "p25": cmp_poev_master_p25,
            "p50": cmp_poev_master_p50,
            "p90": cmp_poev_master_p90,
        }

    def filter_mastery_gate_above_poev(self, min_bloom_depth: float = 24.5) -> List[CompetenciesPolicyEvaluatorMasteryGateRecord]:
        """Return MasteryGate records in policy_evaluator where bloom_depth_poev >= threshold."""
        return [r for r in self._cmp_poev_master_registry.values() if r.bloom_depth_poev >= min_bloom_depth]

    def export_mastery_gate_snapshot_poev(self) -> str:
        """Serialize MasteryGate policy_evaluator registry state as JSON snapshot."""
        cmp_poev_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_poev_stage,
                "bloom_depth": r.bloom_depth_poev,
                "score": r.compute_mastery_gate_score_poev(),
            }
            for r in self._cmp_poev_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "policy_evaluator", "entity": "MasteryGate", "rows": cmp_poev_master_rows}, indent=2)

@dataclass
class CompetenciesPolicyEvaluatorOutcomeMatrixRecord:
    """Institutional Policy Evaluator record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_poev_stage: str = "DEMONSTRATED"
    evidence_weight_poev: float = 11.2
    cmp_poev_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "poev", "outcome_matrix"])
    cmp_poev_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_poev(self, weight: float = 1.13) -> float:
        """Evaluate poev weighted evidence_weight score for OutcomeMatrix."""
        cmp_poev_outcom_raw = (self.evidence_weight_poev * weight) + 4.2
        cmp_poev_outcom_clamped = max(7.0, min(192.0, cmp_poev_outcom_raw))
        return round(cmp_poev_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix policy_evaluator invariants and evidence_weight bounds [7.0, 192.0]."""
        cmp_poev_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_poev_outcom_issues.append("CMP-poev-03: missing outcome_matrix_id")
        if self.evidence_weight_poev < 7.0 or self.evidence_weight_poev > 192.0:
            cmp_poev_outcom_issues.append(f"CMP-poev-03: evidence_weight={self.evidence_weight_poev} outside [7.0, 192.0]")
        if self.competencies_poev_stage not in CMP_POLICY_EVALUATOR_STATES:
            cmp_poev_outcom_issues.append(f"CMP-poev-03: invalid stage {self.competencies_poev_stage}")
        return len(cmp_poev_outcom_issues) == 0, cmp_poev_outcom_issues


class CompetenciesPolicyEvaluatorOutcomeMatrixProcessor:
    """Institutional Policy Evaluator processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 192
    CMP_OUTCOME_MATRIX_FACTOR = 1.13

    def __init__(self):
        self._cmp_poev_outcom_registry: Dict[str, CompetenciesPolicyEvaluatorOutcomeMatrixRecord] = {}
        self._cmp_poev_outcom_audit: List[str] = []

    def upsert_outcome_matrix_poev(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesPolicyEvaluatorOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in policy_evaluator."""
        cmp_poev_outcom_rec = CompetenciesPolicyEvaluatorOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_poev_stage=stage,
            evidence_weight_poev=float(value),
        )
        self._cmp_poev_outcom_registry[rec_id] = cmp_poev_outcom_rec
        self._cmp_poev_outcom_audit.append(f"CMP:poev:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_poev_outcom_rec

    def audit_outcome_matrix_drift(self, cmp_poev_outcom_obs: List[float]) -> Dict[str, Any]:
        """Evaluate OutcomeMatrix threshold drift and integrity digest."""
        cmp_poev_outcom_breaches = [x for x in cmp_poev_outcom_obs if x < 7.0 or x > 192.0]
        cmp_poev_outcom_digest_src = f"CMP:poev:OutcomeMatrix:{len(cmp_poev_outcom_obs)}:{len(cmp_poev_outcom_breaches)}"
        cmp_poev_outcom_digest = hashlib.sha256(cmp_poev_outcom_digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_poev_outcom_ratio = round(len(cmp_poev_outcom_breaches) / float(len(cmp_poev_outcom_obs)), 4) if cmp_poev_outcom_obs else 0.0
        return {
            "entity": "OutcomeMatrix",
            "total": len(cmp_poev_outcom_obs),
            "breaches": len(cmp_poev_outcom_breaches),
            "breach_ratio": cmp_poev_outcom_ratio,
            "digest": cmp_poev_outcom_digest,
        }

    def filter_outcome_matrix_above_poev(self, min_evidence_weight: float = 14.0) -> List[CompetenciesPolicyEvaluatorOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in policy_evaluator where evidence_weight_poev >= threshold."""
        return [r for r in self._cmp_poev_outcom_registry.values() if r.evidence_weight_poev >= min_evidence_weight]

    def export_outcome_matrix_snapshot_poev(self) -> str:
        """Serialize OutcomeMatrix policy_evaluator registry state as JSON snapshot."""
        cmp_poev_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_poev_stage,
                "evidence_weight": r.evidence_weight_poev,
                "score": r.compute_outcome_matrix_score_poev(),
            }
            for r in self._cmp_poev_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "policy_evaluator", "entity": "OutcomeMatrix", "rows": cmp_poev_outcom_rows}, indent=2)

@dataclass
class CompetenciesPolicyEvaluatorSkillAnchorRecord:
    """Institutional Policy Evaluator record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_poev_stage: str = "MASTERED"
    decay_factor_poev: float = 22.1
    cmp_poev_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "poev", "skill_anchor"])
    cmp_poev_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_poev(self, weight: float = 1.3) -> float:
        """Evaluate poev weighted decay_factor score for SkillAnchor."""
        cmp_poev_skill__raw = (self.decay_factor_poev * weight) + 4.1
        cmp_poev_skill__clamped = max(18.0, min(71.0, cmp_poev_skill__raw))
        return round(cmp_poev_skill__clamped, 4)

    def validate_skill_anchor_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor policy_evaluator invariants and decay_factor bounds [18.0, 71.0]."""
        cmp_poev_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_poev_skill__issues.append("CMP-poev-04: missing skill_anchor_id")
        if self.decay_factor_poev < 18.0 or self.decay_factor_poev > 71.0:
            cmp_poev_skill__issues.append(f"CMP-poev-04: decay_factor={self.decay_factor_poev} outside [18.0, 71.0]")
        if self.competencies_poev_stage not in CMP_POLICY_EVALUATOR_STATES:
            cmp_poev_skill__issues.append(f"CMP-poev-04: invalid stage {self.competencies_poev_stage}")
        return len(cmp_poev_skill__issues) == 0, cmp_poev_skill__issues


class CompetenciesPolicyEvaluatorSkillAnchorProcessor:
    """Institutional Policy Evaluator processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 71
    CMP_SKILL_ANCHOR_FACTOR = 1.3

    def __init__(self):
        self._cmp_poev_skill__registry: Dict[str, CompetenciesPolicyEvaluatorSkillAnchorRecord] = {}
        self._cmp_poev_skill__audit: List[str] = []

    def upsert_skill_anchor_poev(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesPolicyEvaluatorSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in policy_evaluator."""
        cmp_poev_skill__rec = CompetenciesPolicyEvaluatorSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_poev_stage=stage,
            decay_factor_poev=float(value),
        )
        self._cmp_poev_skill__registry[rec_id] = cmp_poev_skill__rec
        self._cmp_poev_skill__audit.append(f"CMP:poev:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_poev_skill__rec

    def entropy_skill_anchor_buckets(self, cmp_poev_skill__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SkillAnchor."""
        if not cmp_poev_skill__points:
            return {"entity": "SkillAnchor", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        cmp_poev_skill__lo, cmp_poev_skill__hi = min(cmp_poev_skill__points), max(cmp_poev_skill__points)
        cmp_poev_skill__span = (cmp_poev_skill__hi - cmp_poev_skill__lo) or 1.0
        cmp_poev_skill__hist = [0] * bins
        for cmp_poev_skill__p in cmp_poev_skill__points:
            cmp_poev_skill__bi = min(bins - 1, int(((cmp_poev_skill__p - cmp_poev_skill__lo) / cmp_poev_skill__span) * bins))
            cmp_poev_skill__hist[cmp_poev_skill__bi] += 1
        cmp_poev_skill__tot = float(len(cmp_poev_skill__points))
        cmp_poev_skill__ent = -sum((c / cmp_poev_skill__tot) * math.log2(c / cmp_poev_skill__tot) for c in cmp_poev_skill__hist if c > 0)
        return {
            "entity": "SkillAnchor",
            "bins": cmp_poev_skill__hist,
            "entropy": round(cmp_poev_skill__ent, 4),
        }

    def filter_skill_anchor_above_poev(self, min_decay_factor: float = 28.5) -> List[CompetenciesPolicyEvaluatorSkillAnchorRecord]:
        """Return SkillAnchor records in policy_evaluator where decay_factor_poev >= threshold."""
        return [r for r in self._cmp_poev_skill__registry.values() if r.decay_factor_poev >= min_decay_factor]

    def export_skill_anchor_snapshot_poev(self) -> str:
        """Serialize SkillAnchor policy_evaluator registry state as JSON snapshot."""
        cmp_poev_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_poev_stage,
                "decay_factor": r.decay_factor_poev,
                "score": r.compute_skill_anchor_score_poev(),
            }
            for r in self._cmp_poev_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "policy_evaluator", "entity": "SkillAnchor", "rows": cmp_poev_skill__rows}, indent=2)

@dataclass
class CompetenciesPolicyEvaluatorRubricLinkRecord:
    """Institutional Policy Evaluator record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_poev_stage: str = "INTRODUCED"
    mastery_level_poev: float = 8.0
    cmp_poev_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "poev", "rubric_link"])
    cmp_poev_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_poev(self, weight: float = 1.47) -> float:
        """Evaluate poev weighted mastery_level score for RubricLink."""
        cmp_poev_rubric_raw = (self.mastery_level_poev * weight) + 4.0
        cmp_poev_rubric_clamped = max(4.0, min(100.0, cmp_poev_rubric_raw))
        return round(cmp_poev_rubric_clamped, 4)

    def validate_rubric_link_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink policy_evaluator invariants and mastery_level bounds [4.0, 100.0]."""
        cmp_poev_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_poev_rubric_issues.append("CMP-poev-05: missing rubric_link_id")
        if self.mastery_level_poev < 4.0 or self.mastery_level_poev > 100.0:
            cmp_poev_rubric_issues.append(f"CMP-poev-05: mastery_level={self.mastery_level_poev} outside [4.0, 100.0]")
        if self.competencies_poev_stage not in CMP_POLICY_EVALUATOR_STATES:
            cmp_poev_rubric_issues.append(f"CMP-poev-05: invalid stage {self.competencies_poev_stage}")
        return len(cmp_poev_rubric_issues) == 0, cmp_poev_rubric_issues


class CompetenciesPolicyEvaluatorRubricLinkProcessor:
    """Institutional Policy Evaluator processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 100
    CMP_RUBRIC_LINK_FACTOR = 1.47

    def __init__(self):
        self._cmp_poev_rubric_registry: Dict[str, CompetenciesPolicyEvaluatorRubricLinkRecord] = {}
        self._cmp_poev_rubric_audit: List[str] = []

    def upsert_rubric_link_poev(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesPolicyEvaluatorRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in policy_evaluator."""
        cmp_poev_rubric_rec = CompetenciesPolicyEvaluatorRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_poev_stage=stage,
            mastery_level_poev=float(value),
        )
        self._cmp_poev_rubric_registry[rec_id] = cmp_poev_rubric_rec
        self._cmp_poev_rubric_audit.append(f"CMP:poev:RubricLink:{rec_id}={value:.2f}")
        return cmp_poev_rubric_rec

    def evaluate_rubric_link_cohort(self, cmp_poev_rubric_samples: List[float]) -> Dict[str, Any]:
        """Compute RubricLink cohort dispersion and z-score outlier count."""
        if not cmp_poev_rubric_samples:
            return {"entity": "RubricLink", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_poev_rubric_scaled = [round((v * self.CMP_RUBRIC_LINK_FACTOR) + 4.0, 4) for v in cmp_poev_rubric_samples]
        cmp_poev_rubric_n = len(cmp_poev_rubric_scaled)
        cmp_poev_rubric_mean = sum(cmp_poev_rubric_scaled) / float(cmp_poev_rubric_n)
        cmp_poev_rubric_var = sum((x - cmp_poev_rubric_mean) ** 2 for x in cmp_poev_rubric_scaled) / float(cmp_poev_rubric_n)
        cmp_poev_rubric_std = math.sqrt(cmp_poev_rubric_var) or 1e-6
        cmp_poev_rubric_outliers = sum(1 for x in cmp_poev_rubric_scaled if abs(x - cmp_poev_rubric_mean) > 2.0 * cmp_poev_rubric_std)
        return {
            "entity": "RubricLink",
            "metric": "mastery_level",
            "count": cmp_poev_rubric_n,
            "mean": round(cmp_poev_rubric_mean, 4),
            "std_dev": round(cmp_poev_rubric_std, 4),
            "outliers": cmp_poev_rubric_outliers,
        }

    def filter_rubric_link_above_poev(self, min_mastery_level: float = 18.0) -> List[CompetenciesPolicyEvaluatorRubricLinkRecord]:
        """Return RubricLink records in policy_evaluator where mastery_level_poev >= threshold."""
        return [r for r in self._cmp_poev_rubric_registry.values() if r.mastery_level_poev >= min_mastery_level]

    def export_rubric_link_snapshot_poev(self) -> str:
        """Serialize RubricLink policy_evaluator registry state as JSON snapshot."""
        cmp_poev_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_poev_stage,
                "mastery_level": r.mastery_level_poev,
                "score": r.compute_rubric_link_score_poev(),
            }
            for r in self._cmp_poev_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "policy_evaluator", "entity": "RubricLink", "rows": cmp_poev_rubric_rows}, indent=2)

@dataclass
class CompetenciesPolicyEvaluatorEvidenceArtifactRecord:
    """Institutional Policy Evaluator record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_poev_stage: str = "PRACTICED"
    bloom_depth_poev: float = 18.9
    cmp_poev_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "poev", "evidence_artifact"])
    cmp_poev_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_poev(self, weight: float = 1.64) -> float:
        """Evaluate poev weighted bloom_depth score for EvidenceArtifact."""
        cmp_poev_eviden_raw = (self.bloom_depth_poev * weight) + 3.9
        cmp_poev_eviden_clamped = max(15.0, min(129.0, cmp_poev_eviden_raw))
        return round(cmp_poev_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact policy_evaluator invariants and bloom_depth bounds [15.0, 129.0]."""
        cmp_poev_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_poev_eviden_issues.append("CMP-poev-06: missing evidence_artifact_id")
        if self.bloom_depth_poev < 15.0 or self.bloom_depth_poev > 129.0:
            cmp_poev_eviden_issues.append(f"CMP-poev-06: bloom_depth={self.bloom_depth_poev} outside [15.0, 129.0]")
        if self.competencies_poev_stage not in CMP_POLICY_EVALUATOR_STATES:
            cmp_poev_eviden_issues.append(f"CMP-poev-06: invalid stage {self.competencies_poev_stage}")
        return len(cmp_poev_eviden_issues) == 0, cmp_poev_eviden_issues


class CompetenciesPolicyEvaluatorEvidenceArtifactProcessor:
    """Institutional Policy Evaluator processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 129
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.64

    def __init__(self):
        self._cmp_poev_eviden_registry: Dict[str, CompetenciesPolicyEvaluatorEvidenceArtifactRecord] = {}
        self._cmp_poev_eviden_audit: List[str] = []

    def upsert_evidence_artifact_poev(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesPolicyEvaluatorEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in policy_evaluator."""
        cmp_poev_eviden_rec = CompetenciesPolicyEvaluatorEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_poev_stage=stage,
            bloom_depth_poev=float(value),
        )
        self._cmp_poev_eviden_registry[rec_id] = cmp_poev_eviden_rec
        self._cmp_poev_eviden_audit.append(f"CMP:poev:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_poev_eviden_rec

    def smooth_evidence_artifact_series(self, cmp_poev_eviden_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over EvidenceArtifact bloom_depth time series."""
        if not cmp_poev_eviden_series:
            return {"entity": "EvidenceArtifact", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        cmp_poev_eviden_ema = cmp_poev_eviden_series[0] * self.CMP_EVIDENCE_ARTIFACT_FACTOR
        cmp_poev_eviden_prev = cmp_poev_eviden_ema
        for cmp_poev_eviden_pt in cmp_poev_eviden_series[1:]:
            cmp_poev_eviden_prev = cmp_poev_eviden_ema
            cmp_poev_eviden_adj = (cmp_poev_eviden_pt * self.CMP_EVIDENCE_ARTIFACT_FACTOR) + 3.9
            cmp_poev_eviden_ema = (alpha * cmp_poev_eviden_adj) + ((1.0 - alpha) * cmp_poev_eviden_ema)
        return {
            "entity": "EvidenceArtifact",
            "metric": "bloom_depth",
            "ema": round(cmp_poev_eviden_ema, 4),
            "slope": round(cmp_poev_eviden_ema - cmp_poev_eviden_prev, 4),
        }

    def filter_evidence_artifact_above_poev(self, min_bloom_depth: float = 32.5) -> List[CompetenciesPolicyEvaluatorEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in policy_evaluator where bloom_depth_poev >= threshold."""
        return [r for r in self._cmp_poev_eviden_registry.values() if r.bloom_depth_poev >= min_bloom_depth]

    def export_evidence_artifact_snapshot_poev(self) -> str:
        """Serialize EvidenceArtifact policy_evaluator registry state as JSON snapshot."""
        cmp_poev_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_poev_stage,
                "bloom_depth": r.bloom_depth_poev,
                "score": r.compute_evidence_artifact_score_poev(),
            }
            for r in self._cmp_poev_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "policy_evaluator", "entity": "EvidenceArtifact", "rows": cmp_poev_eviden_rows}, indent=2)
