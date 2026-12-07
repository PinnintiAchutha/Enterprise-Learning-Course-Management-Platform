"""Enterprise LMS Competencies: Finite State Machine Engine.

Domain Code: CMP | Module: competencies.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for BloomNode, MasteryGate, and OutcomeMatrix.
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

CMP_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
CMP_WORKFLOW_STATE_MACHINE_SEED = 269
CMP_WORKFLOW_STATE_MACHINE_STATES = ('INTRODUCED', 'PRACTICED', 'DEMONSTRATED', 'MASTERED')
CMP_WORKFLOW_STATE_MACHINE_METRICS = ('mastery_level', 'bloom_depth', 'evidence_weight', 'decay_factor')


@dataclass
class CompetenciesWorkflowStateMachineDescriptor:
    """Typed descriptor for Competencies BloomNode (CMP)."""
    competencies_uid: str = field(default_factory=lambda: f"CMP-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "BloomNode"
    lifecycle_state: str = "INTRODUCED"
    mastery_level: float = 0.44
    bloom_depth: float = 2.45
    evidence_weight: float = 99.0
    decay_factor: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["competencies", "cmp", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_cmp(self) -> str:
        """Generate deterministic SHA-256 signature for BloomNode."""
        raw_str = f"{self.competencies_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.mastery_level:.4f}|cmp_workflow_state_machine_269"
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

class CompetenciesWorkflowStateMachineMachine:
    """Deterministic finite state machine for Competencies (CMP)."""

    TRANSITIONS_CMP: Dict[str, Set[str]] = {
        "INTRODUCED": {"PRACTICED", "MASTERED"},
        "PRACTICED": {"DEMONSTRATED", "MASTERED"},
        "DEMONSTRATED": {"MASTERED", "PRACTICED"},
        "MASTERED": set(),
    }

    def __init__(self):
        self._competencies_states: Dict[str, str] = {}
        self._competencies_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_bloom_node_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_mastery_gate(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for MasteryGate to target_state."""
        current = self._competencies_states.get(entity_id, "INTRODUCED")
        allowed = self.TRANSITIONS_CMP.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed competencies transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked competencies transition {current} -> {target_state}"
        self._competencies_states[entity_id] = target_state
        self._competencies_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class CompetenciesWorkflowStateMachineBloomNodeRecord:
    """Finite State Machine Engine record for BloomNode in Competencies (CMP)."""
    bloom_node_id: str
    competencies_wostma_stage: str = "INTRODUCED"
    mastery_level_wostma: float = 20.8
    cmp_wostma_bloom__tags: List[str] = field(default_factory=lambda: ["CMP", "wostma", "bloom_node"])
    cmp_wostma_bloom__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_bloom_node_score_wostma(self, weight: float = 1.14) -> float:
        """Evaluate wostma weighted mastery_level score for BloomNode."""
        cmp_wostma_bloom__raw = (self.mastery_level_wostma * weight) + 0.8
        cmp_wostma_bloom__clamped = max(20.0, min(169.0, cmp_wostma_bloom__raw))
        return round(cmp_wostma_bloom__clamped, 4)

    def validate_bloom_node_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify BloomNode workflow_state_machine invariants and mastery_level bounds [20.0, 169.0]."""
        cmp_wostma_bloom__issues: List[str] = []
        if not self.bloom_node_id:
            cmp_wostma_bloom__issues.append("CMP-wostma-01: missing bloom_node_id")
        if self.mastery_level_wostma < 20.0 or self.mastery_level_wostma > 169.0:
            cmp_wostma_bloom__issues.append(f"CMP-wostma-01: mastery_level={self.mastery_level_wostma} outside [20.0, 169.0]")
        if self.competencies_wostma_stage not in CMP_WORKFLOW_STATE_MACHINE_STATES:
            cmp_wostma_bloom__issues.append(f"CMP-wostma-01: invalid stage {self.competencies_wostma_stage}")
        return len(cmp_wostma_bloom__issues) == 0, cmp_wostma_bloom__issues


class CompetenciesWorkflowStateMachineBloomNodeProcessor:
    """Finite State Machine Engine processor for BloomNode within Competencies (CMP)."""

    CMP_BLOOM_NODE_LIMIT = 169
    CMP_BLOOM_NODE_FACTOR = 1.14

    def __init__(self):
        self._cmp_wostma_bloom__registry: Dict[str, CompetenciesWorkflowStateMachineBloomNodeRecord] = {}
        self._cmp_wostma_bloom__audit: List[str] = []

    def upsert_bloom_node_wostma(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesWorkflowStateMachineBloomNodeRecord:
        """Create or update BloomNode record with mastery_level in workflow_state_machine."""
        cmp_wostma_bloom__rec = CompetenciesWorkflowStateMachineBloomNodeRecord(
            bloom_node_id=rec_id,
            competencies_wostma_stage=stage,
            mastery_level_wostma=float(value),
        )
        self._cmp_wostma_bloom__registry[rec_id] = cmp_wostma_bloom__rec
        self._cmp_wostma_bloom__audit.append(f"CMP:wostma:BloomNode:{rec_id}={value:.2f}")
        return cmp_wostma_bloom__rec

    def smooth_bloom_node_series(self, cmp_wostma_bloom__series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over BloomNode mastery_level time series."""
        if not cmp_wostma_bloom__series:
            return {"entity": "BloomNode", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        cmp_wostma_bloom__ema = cmp_wostma_bloom__series[0] * self.CMP_BLOOM_NODE_FACTOR
        cmp_wostma_bloom__prev = cmp_wostma_bloom__ema
        for cmp_wostma_bloom__pt in cmp_wostma_bloom__series[1:]:
            cmp_wostma_bloom__prev = cmp_wostma_bloom__ema
            cmp_wostma_bloom__adj = (cmp_wostma_bloom__pt * self.CMP_BLOOM_NODE_FACTOR) + 0.8
            cmp_wostma_bloom__ema = (alpha * cmp_wostma_bloom__adj) + ((1.0 - alpha) * cmp_wostma_bloom__ema)
        return {
            "entity": "BloomNode",
            "metric": "mastery_level",
            "ema": round(cmp_wostma_bloom__ema, 4),
            "slope": round(cmp_wostma_bloom__ema - cmp_wostma_bloom__prev, 4),
        }

    def filter_bloom_node_above_wostma(self, min_mastery_level: float = 20.0) -> List[CompetenciesWorkflowStateMachineBloomNodeRecord]:
        """Return BloomNode records in workflow_state_machine where mastery_level_wostma >= threshold."""
        return [r for r in self._cmp_wostma_bloom__registry.values() if r.mastery_level_wostma >= min_mastery_level]

    def export_bloom_node_snapshot_wostma(self) -> str:
        """Serialize BloomNode workflow_state_machine registry state as JSON snapshot."""
        cmp_wostma_bloom__rows = [
            {
                "id": r.bloom_node_id,
                "stage": r.competencies_wostma_stage,
                "mastery_level": r.mastery_level_wostma,
                "score": r.compute_bloom_node_score_wostma(),
            }
            for r in self._cmp_wostma_bloom__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "workflow_state_machine", "entity": "BloomNode", "rows": cmp_wostma_bloom__rows}, indent=2)

@dataclass
class CompetenciesWorkflowStateMachineMasteryGateRecord:
    """Finite State Machine Engine record for MasteryGate in Competencies (CMP)."""
    mastery_gate_id: str
    competencies_wostma_stage: str = "PRACTICED"
    bloom_depth_wostma: float = 10.2
    cmp_wostma_master_tags: List[str] = field(default_factory=lambda: ["CMP", "wostma", "mastery_gate"])
    cmp_wostma_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_gate_score_wostma(self, weight: float = 1.31) -> float:
        """Evaluate wostma weighted bloom_depth score for MasteryGate."""
        cmp_wostma_master_raw = (self.bloom_depth_wostma * weight) + 4.2
        cmp_wostma_master_clamped = max(6.0, min(198.0, cmp_wostma_master_raw))
        return round(cmp_wostma_master_clamped, 4)

    def validate_mastery_gate_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify MasteryGate workflow_state_machine invariants and bloom_depth bounds [6.0, 198.0]."""
        cmp_wostma_master_issues: List[str] = []
        if not self.mastery_gate_id:
            cmp_wostma_master_issues.append("CMP-wostma-02: missing mastery_gate_id")
        if self.bloom_depth_wostma < 6.0 or self.bloom_depth_wostma > 198.0:
            cmp_wostma_master_issues.append(f"CMP-wostma-02: bloom_depth={self.bloom_depth_wostma} outside [6.0, 198.0]")
        if self.competencies_wostma_stage not in CMP_WORKFLOW_STATE_MACHINE_STATES:
            cmp_wostma_master_issues.append(f"CMP-wostma-02: invalid stage {self.competencies_wostma_stage}")
        return len(cmp_wostma_master_issues) == 0, cmp_wostma_master_issues


class CompetenciesWorkflowStateMachineMasteryGateProcessor:
    """Finite State Machine Engine processor for MasteryGate within Competencies (CMP)."""

    CMP_MASTERY_GATE_LIMIT = 198
    CMP_MASTERY_GATE_FACTOR = 1.31

    def __init__(self):
        self._cmp_wostma_master_registry: Dict[str, CompetenciesWorkflowStateMachineMasteryGateRecord] = {}
        self._cmp_wostma_master_audit: List[str] = []

    def upsert_mastery_gate_wostma(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesWorkflowStateMachineMasteryGateRecord:
        """Create or update MasteryGate record with bloom_depth in workflow_state_machine."""
        cmp_wostma_master_rec = CompetenciesWorkflowStateMachineMasteryGateRecord(
            mastery_gate_id=rec_id,
            competencies_wostma_stage=stage,
            bloom_depth_wostma=float(value),
        )
        self._cmp_wostma_master_registry[rec_id] = cmp_wostma_master_rec
        self._cmp_wostma_master_audit.append(f"CMP:wostma:MasteryGate:{rec_id}={value:.2f}")
        return cmp_wostma_master_rec

    def quantiles_mastery_gate_band(self, cmp_wostma_master_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for MasteryGate bloom_depth."""
        if not cmp_wostma_master_values:
            return {"entity": "MasteryGate", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        cmp_wostma_master_sorted = sorted(round(v * self.CMP_MASTERY_GATE_FACTOR + 4.2, 4) for v in cmp_wostma_master_values)
        cmp_wostma_master_k = len(cmp_wostma_master_sorted) - 1
        cmp_wostma_master_p25 = cmp_wostma_master_sorted[int(0.25 * cmp_wostma_master_k)]
        cmp_wostma_master_p50 = cmp_wostma_master_sorted[int(0.50 * cmp_wostma_master_k)]
        cmp_wostma_master_p90 = cmp_wostma_master_sorted[int(0.90 * cmp_wostma_master_k)]
        return {
            "entity": "MasteryGate",
            "metric": "bloom_depth",
            "p25": cmp_wostma_master_p25,
            "p50": cmp_wostma_master_p50,
            "p90": cmp_wostma_master_p90,
        }

    def filter_mastery_gate_above_wostma(self, min_bloom_depth: float = 9.5) -> List[CompetenciesWorkflowStateMachineMasteryGateRecord]:
        """Return MasteryGate records in workflow_state_machine where bloom_depth_wostma >= threshold."""
        return [r for r in self._cmp_wostma_master_registry.values() if r.bloom_depth_wostma >= min_bloom_depth]

    def export_mastery_gate_snapshot_wostma(self) -> str:
        """Serialize MasteryGate workflow_state_machine registry state as JSON snapshot."""
        cmp_wostma_master_rows = [
            {
                "id": r.mastery_gate_id,
                "stage": r.competencies_wostma_stage,
                "bloom_depth": r.bloom_depth_wostma,
                "score": r.compute_mastery_gate_score_wostma(),
            }
            for r in self._cmp_wostma_master_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "workflow_state_machine", "entity": "MasteryGate", "rows": cmp_wostma_master_rows}, indent=2)

@dataclass
class CompetenciesWorkflowStateMachineOutcomeMatrixRecord:
    """Finite State Machine Engine record for OutcomeMatrix in Competencies (CMP)."""
    outcome_matrix_id: str
    competencies_wostma_stage: str = "DEMONSTRATED"
    evidence_weight_wostma: float = 19.9
    cmp_wostma_outcom_tags: List[str] = field(default_factory=lambda: ["CMP", "wostma", "outcome_matrix"])
    cmp_wostma_outcom_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_outcome_matrix_score_wostma(self, weight: float = 1.48) -> float:
        """Evaluate wostma weighted evidence_weight score for OutcomeMatrix."""
        cmp_wostma_outcom_raw = (self.evidence_weight_wostma * weight) + 2.9
        cmp_wostma_outcom_clamped = max(17.0, min(77.0, cmp_wostma_outcom_raw))
        return round(cmp_wostma_outcom_clamped, 4)

    def validate_outcome_matrix_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify OutcomeMatrix workflow_state_machine invariants and evidence_weight bounds [17.0, 77.0]."""
        cmp_wostma_outcom_issues: List[str] = []
        if not self.outcome_matrix_id:
            cmp_wostma_outcom_issues.append("CMP-wostma-03: missing outcome_matrix_id")
        if self.evidence_weight_wostma < 17.0 or self.evidence_weight_wostma > 77.0:
            cmp_wostma_outcom_issues.append(f"CMP-wostma-03: evidence_weight={self.evidence_weight_wostma} outside [17.0, 77.0]")
        if self.competencies_wostma_stage not in CMP_WORKFLOW_STATE_MACHINE_STATES:
            cmp_wostma_outcom_issues.append(f"CMP-wostma-03: invalid stage {self.competencies_wostma_stage}")
        return len(cmp_wostma_outcom_issues) == 0, cmp_wostma_outcom_issues


class CompetenciesWorkflowStateMachineOutcomeMatrixProcessor:
    """Finite State Machine Engine processor for OutcomeMatrix within Competencies (CMP)."""

    CMP_OUTCOME_MATRIX_LIMIT = 77
    CMP_OUTCOME_MATRIX_FACTOR = 1.48

    def __init__(self):
        self._cmp_wostma_outcom_registry: Dict[str, CompetenciesWorkflowStateMachineOutcomeMatrixRecord] = {}
        self._cmp_wostma_outcom_audit: List[str] = []

    def upsert_outcome_matrix_wostma(self, rec_id: str, value: float, stage: str = "DEMONSTRATED") -> CompetenciesWorkflowStateMachineOutcomeMatrixRecord:
        """Create or update OutcomeMatrix record with evidence_weight in workflow_state_machine."""
        cmp_wostma_outcom_rec = CompetenciesWorkflowStateMachineOutcomeMatrixRecord(
            outcome_matrix_id=rec_id,
            competencies_wostma_stage=stage,
            evidence_weight_wostma=float(value),
        )
        self._cmp_wostma_outcom_registry[rec_id] = cmp_wostma_outcom_rec
        self._cmp_wostma_outcom_audit.append(f"CMP:wostma:OutcomeMatrix:{rec_id}={value:.2f}")
        return cmp_wostma_outcom_rec

    def audit_outcome_matrix_drift(self, cmp_wostma_outcom_obs: List[float]) -> Dict[str, Any]:
        """Evaluate OutcomeMatrix threshold drift and integrity digest."""
        cmp_wostma_outcom_breaches = [x for x in cmp_wostma_outcom_obs if x < 17.0 or x > 77.0]
        cmp_wostma_outcom_digest_src = f"CMP:wostma:OutcomeMatrix:{len(cmp_wostma_outcom_obs)}:{len(cmp_wostma_outcom_breaches)}"
        cmp_wostma_outcom_digest = hashlib.sha256(cmp_wostma_outcom_digest_src.encode("utf-8")).hexdigest()[:16]
        cmp_wostma_outcom_ratio = round(len(cmp_wostma_outcom_breaches) / float(len(cmp_wostma_outcom_obs)), 4) if cmp_wostma_outcom_obs else 0.0
        return {
            "entity": "OutcomeMatrix",
            "total": len(cmp_wostma_outcom_obs),
            "breaches": len(cmp_wostma_outcom_breaches),
            "breach_ratio": cmp_wostma_outcom_ratio,
            "digest": cmp_wostma_outcom_digest,
        }

    def filter_outcome_matrix_above_wostma(self, min_evidence_weight: float = 24.0) -> List[CompetenciesWorkflowStateMachineOutcomeMatrixRecord]:
        """Return OutcomeMatrix records in workflow_state_machine where evidence_weight_wostma >= threshold."""
        return [r for r in self._cmp_wostma_outcom_registry.values() if r.evidence_weight_wostma >= min_evidence_weight]

    def export_outcome_matrix_snapshot_wostma(self) -> str:
        """Serialize OutcomeMatrix workflow_state_machine registry state as JSON snapshot."""
        cmp_wostma_outcom_rows = [
            {
                "id": r.outcome_matrix_id,
                "stage": r.competencies_wostma_stage,
                "evidence_weight": r.evidence_weight_wostma,
                "score": r.compute_outcome_matrix_score_wostma(),
            }
            for r in self._cmp_wostma_outcom_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "workflow_state_machine", "entity": "OutcomeMatrix", "rows": cmp_wostma_outcom_rows}, indent=2)

@dataclass
class CompetenciesWorkflowStateMachineSkillAnchorRecord:
    """Finite State Machine Engine record for SkillAnchor in Competencies (CMP)."""
    skill_anchor_id: str
    competencies_wostma_stage: str = "MASTERED"
    decay_factor_wostma: float = 4.6
    cmp_wostma_skill__tags: List[str] = field(default_factory=lambda: ["CMP", "wostma", "skill_anchor"])
    cmp_wostma_skill__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_skill_anchor_score_wostma(self, weight: float = 1.65) -> float:
        """Evaluate wostma weighted decay_factor score for SkillAnchor."""
        cmp_wostma_skill__raw = (self.decay_factor_wostma * weight) + 1.6
        cmp_wostma_skill__clamped = max(3.0, min(106.0, cmp_wostma_skill__raw))
        return round(cmp_wostma_skill__clamped, 4)

    def validate_skill_anchor_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SkillAnchor workflow_state_machine invariants and decay_factor bounds [3.0, 106.0]."""
        cmp_wostma_skill__issues: List[str] = []
        if not self.skill_anchor_id:
            cmp_wostma_skill__issues.append("CMP-wostma-04: missing skill_anchor_id")
        if self.decay_factor_wostma < 3.0 or self.decay_factor_wostma > 106.0:
            cmp_wostma_skill__issues.append(f"CMP-wostma-04: decay_factor={self.decay_factor_wostma} outside [3.0, 106.0]")
        if self.competencies_wostma_stage not in CMP_WORKFLOW_STATE_MACHINE_STATES:
            cmp_wostma_skill__issues.append(f"CMP-wostma-04: invalid stage {self.competencies_wostma_stage}")
        return len(cmp_wostma_skill__issues) == 0, cmp_wostma_skill__issues


class CompetenciesWorkflowStateMachineSkillAnchorProcessor:
    """Finite State Machine Engine processor for SkillAnchor within Competencies (CMP)."""

    CMP_SKILL_ANCHOR_LIMIT = 106
    CMP_SKILL_ANCHOR_FACTOR = 1.65

    def __init__(self):
        self._cmp_wostma_skill__registry: Dict[str, CompetenciesWorkflowStateMachineSkillAnchorRecord] = {}
        self._cmp_wostma_skill__audit: List[str] = []

    def upsert_skill_anchor_wostma(self, rec_id: str, value: float, stage: str = "MASTERED") -> CompetenciesWorkflowStateMachineSkillAnchorRecord:
        """Create or update SkillAnchor record with decay_factor in workflow_state_machine."""
        cmp_wostma_skill__rec = CompetenciesWorkflowStateMachineSkillAnchorRecord(
            skill_anchor_id=rec_id,
            competencies_wostma_stage=stage,
            decay_factor_wostma=float(value),
        )
        self._cmp_wostma_skill__registry[rec_id] = cmp_wostma_skill__rec
        self._cmp_wostma_skill__audit.append(f"CMP:wostma:SkillAnchor:{rec_id}={value:.2f}")
        return cmp_wostma_skill__rec

    def entropy_skill_anchor_buckets(self, cmp_wostma_skill__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SkillAnchor."""
        if not cmp_wostma_skill__points:
            return {"entity": "SkillAnchor", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        cmp_wostma_skill__lo, cmp_wostma_skill__hi = min(cmp_wostma_skill__points), max(cmp_wostma_skill__points)
        cmp_wostma_skill__span = (cmp_wostma_skill__hi - cmp_wostma_skill__lo) or 1.0
        cmp_wostma_skill__hist = [0] * bins
        for cmp_wostma_skill__p in cmp_wostma_skill__points:
            cmp_wostma_skill__bi = min(bins - 1, int(((cmp_wostma_skill__p - cmp_wostma_skill__lo) / cmp_wostma_skill__span) * bins))
            cmp_wostma_skill__hist[cmp_wostma_skill__bi] += 1
        cmp_wostma_skill__tot = float(len(cmp_wostma_skill__points))
        cmp_wostma_skill__ent = -sum((c / cmp_wostma_skill__tot) * math.log2(c / cmp_wostma_skill__tot) for c in cmp_wostma_skill__hist if c > 0)
        return {
            "entity": "SkillAnchor",
            "bins": cmp_wostma_skill__hist,
            "entropy": round(cmp_wostma_skill__ent, 4),
        }

    def filter_skill_anchor_above_wostma(self, min_decay_factor: float = 13.5) -> List[CompetenciesWorkflowStateMachineSkillAnchorRecord]:
        """Return SkillAnchor records in workflow_state_machine where decay_factor_wostma >= threshold."""
        return [r for r in self._cmp_wostma_skill__registry.values() if r.decay_factor_wostma >= min_decay_factor]

    def export_skill_anchor_snapshot_wostma(self) -> str:
        """Serialize SkillAnchor workflow_state_machine registry state as JSON snapshot."""
        cmp_wostma_skill__rows = [
            {
                "id": r.skill_anchor_id,
                "stage": r.competencies_wostma_stage,
                "decay_factor": r.decay_factor_wostma,
                "score": r.compute_skill_anchor_score_wostma(),
            }
            for r in self._cmp_wostma_skill__registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "workflow_state_machine", "entity": "SkillAnchor", "rows": cmp_wostma_skill__rows}, indent=2)

@dataclass
class CompetenciesWorkflowStateMachineRubricLinkRecord:
    """Finite State Machine Engine record for RubricLink in Competencies (CMP)."""
    rubric_link_id: str
    competencies_wostma_stage: str = "INTRODUCED"
    mastery_level_wostma: float = 14.3
    cmp_wostma_rubric_tags: List[str] = field(default_factory=lambda: ["CMP", "wostma", "rubric_link"])
    cmp_wostma_rubric_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rubric_link_score_wostma(self, weight: float = 1.82) -> float:
        """Evaluate wostma weighted mastery_level score for RubricLink."""
        cmp_wostma_rubric_raw = (self.mastery_level_wostma * weight) + 0.3
        cmp_wostma_rubric_clamped = max(14.0, min(135.0, cmp_wostma_rubric_raw))
        return round(cmp_wostma_rubric_clamped, 4)

    def validate_rubric_link_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RubricLink workflow_state_machine invariants and mastery_level bounds [14.0, 135.0]."""
        cmp_wostma_rubric_issues: List[str] = []
        if not self.rubric_link_id:
            cmp_wostma_rubric_issues.append("CMP-wostma-05: missing rubric_link_id")
        if self.mastery_level_wostma < 14.0 or self.mastery_level_wostma > 135.0:
            cmp_wostma_rubric_issues.append(f"CMP-wostma-05: mastery_level={self.mastery_level_wostma} outside [14.0, 135.0]")
        if self.competencies_wostma_stage not in CMP_WORKFLOW_STATE_MACHINE_STATES:
            cmp_wostma_rubric_issues.append(f"CMP-wostma-05: invalid stage {self.competencies_wostma_stage}")
        return len(cmp_wostma_rubric_issues) == 0, cmp_wostma_rubric_issues


class CompetenciesWorkflowStateMachineRubricLinkProcessor:
    """Finite State Machine Engine processor for RubricLink within Competencies (CMP)."""

    CMP_RUBRIC_LINK_LIMIT = 135
    CMP_RUBRIC_LINK_FACTOR = 1.82

    def __init__(self):
        self._cmp_wostma_rubric_registry: Dict[str, CompetenciesWorkflowStateMachineRubricLinkRecord] = {}
        self._cmp_wostma_rubric_audit: List[str] = []

    def upsert_rubric_link_wostma(self, rec_id: str, value: float, stage: str = "INTRODUCED") -> CompetenciesWorkflowStateMachineRubricLinkRecord:
        """Create or update RubricLink record with mastery_level in workflow_state_machine."""
        cmp_wostma_rubric_rec = CompetenciesWorkflowStateMachineRubricLinkRecord(
            rubric_link_id=rec_id,
            competencies_wostma_stage=stage,
            mastery_level_wostma=float(value),
        )
        self._cmp_wostma_rubric_registry[rec_id] = cmp_wostma_rubric_rec
        self._cmp_wostma_rubric_audit.append(f"CMP:wostma:RubricLink:{rec_id}={value:.2f}")
        return cmp_wostma_rubric_rec

    def evaluate_rubric_link_cohort(self, cmp_wostma_rubric_samples: List[float]) -> Dict[str, Any]:
        """Compute RubricLink cohort dispersion and z-score outlier count."""
        if not cmp_wostma_rubric_samples:
            return {"entity": "RubricLink", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        cmp_wostma_rubric_scaled = [round((v * self.CMP_RUBRIC_LINK_FACTOR) + 0.3, 4) for v in cmp_wostma_rubric_samples]
        cmp_wostma_rubric_n = len(cmp_wostma_rubric_scaled)
        cmp_wostma_rubric_mean = sum(cmp_wostma_rubric_scaled) / float(cmp_wostma_rubric_n)
        cmp_wostma_rubric_var = sum((x - cmp_wostma_rubric_mean) ** 2 for x in cmp_wostma_rubric_scaled) / float(cmp_wostma_rubric_n)
        cmp_wostma_rubric_std = math.sqrt(cmp_wostma_rubric_var) or 1e-6
        cmp_wostma_rubric_outliers = sum(1 for x in cmp_wostma_rubric_scaled if abs(x - cmp_wostma_rubric_mean) > 2.0 * cmp_wostma_rubric_std)
        return {
            "entity": "RubricLink",
            "metric": "mastery_level",
            "count": cmp_wostma_rubric_n,
            "mean": round(cmp_wostma_rubric_mean, 4),
            "std_dev": round(cmp_wostma_rubric_std, 4),
            "outliers": cmp_wostma_rubric_outliers,
        }

    def filter_rubric_link_above_wostma(self, min_mastery_level: float = 28.0) -> List[CompetenciesWorkflowStateMachineRubricLinkRecord]:
        """Return RubricLink records in workflow_state_machine where mastery_level_wostma >= threshold."""
        return [r for r in self._cmp_wostma_rubric_registry.values() if r.mastery_level_wostma >= min_mastery_level]

    def export_rubric_link_snapshot_wostma(self) -> str:
        """Serialize RubricLink workflow_state_machine registry state as JSON snapshot."""
        cmp_wostma_rubric_rows = [
            {
                "id": r.rubric_link_id,
                "stage": r.competencies_wostma_stage,
                "mastery_level": r.mastery_level_wostma,
                "score": r.compute_rubric_link_score_wostma(),
            }
            for r in self._cmp_wostma_rubric_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "workflow_state_machine", "entity": "RubricLink", "rows": cmp_wostma_rubric_rows}, indent=2)

@dataclass
class CompetenciesWorkflowStateMachineEvidenceArtifactRecord:
    """Finite State Machine Engine record for EvidenceArtifact in Competencies (CMP)."""
    evidence_artifact_id: str
    competencies_wostma_stage: str = "PRACTICED"
    bloom_depth_wostma: float = 28.7
    cmp_wostma_eviden_tags: List[str] = field(default_factory=lambda: ["CMP", "wostma", "evidence_artifact"])
    cmp_wostma_eviden_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_evidence_artifact_score_wostma(self, weight: float = 1.14) -> float:
        """Evaluate wostma weighted bloom_depth score for EvidenceArtifact."""
        cmp_wostma_eviden_raw = (self.bloom_depth_wostma * weight) + 3.7
        cmp_wostma_eviden_clamped = max(25.0, min(164.0, cmp_wostma_eviden_raw))
        return round(cmp_wostma_eviden_clamped, 4)

    def validate_evidence_artifact_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify EvidenceArtifact workflow_state_machine invariants and bloom_depth bounds [25.0, 164.0]."""
        cmp_wostma_eviden_issues: List[str] = []
        if not self.evidence_artifact_id:
            cmp_wostma_eviden_issues.append("CMP-wostma-06: missing evidence_artifact_id")
        if self.bloom_depth_wostma < 25.0 or self.bloom_depth_wostma > 164.0:
            cmp_wostma_eviden_issues.append(f"CMP-wostma-06: bloom_depth={self.bloom_depth_wostma} outside [25.0, 164.0]")
        if self.competencies_wostma_stage not in CMP_WORKFLOW_STATE_MACHINE_STATES:
            cmp_wostma_eviden_issues.append(f"CMP-wostma-06: invalid stage {self.competencies_wostma_stage}")
        return len(cmp_wostma_eviden_issues) == 0, cmp_wostma_eviden_issues


class CompetenciesWorkflowStateMachineEvidenceArtifactProcessor:
    """Finite State Machine Engine processor for EvidenceArtifact within Competencies (CMP)."""

    CMP_EVIDENCE_ARTIFACT_LIMIT = 164
    CMP_EVIDENCE_ARTIFACT_FACTOR = 1.14

    def __init__(self):
        self._cmp_wostma_eviden_registry: Dict[str, CompetenciesWorkflowStateMachineEvidenceArtifactRecord] = {}
        self._cmp_wostma_eviden_audit: List[str] = []

    def upsert_evidence_artifact_wostma(self, rec_id: str, value: float, stage: str = "PRACTICED") -> CompetenciesWorkflowStateMachineEvidenceArtifactRecord:
        """Create or update EvidenceArtifact record with bloom_depth in workflow_state_machine."""
        cmp_wostma_eviden_rec = CompetenciesWorkflowStateMachineEvidenceArtifactRecord(
            evidence_artifact_id=rec_id,
            competencies_wostma_stage=stage,
            bloom_depth_wostma=float(value),
        )
        self._cmp_wostma_eviden_registry[rec_id] = cmp_wostma_eviden_rec
        self._cmp_wostma_eviden_audit.append(f"CMP:wostma:EvidenceArtifact:{rec_id}={value:.2f}")
        return cmp_wostma_eviden_rec

    def smooth_evidence_artifact_series(self, cmp_wostma_eviden_series: List[float], alpha: float = 0.49) -> Dict[str, Any]:
        """Apply exponential smoothing over EvidenceArtifact bloom_depth time series."""
        if not cmp_wostma_eviden_series:
            return {"entity": "EvidenceArtifact", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        cmp_wostma_eviden_ema = cmp_wostma_eviden_series[0] * self.CMP_EVIDENCE_ARTIFACT_FACTOR
        cmp_wostma_eviden_prev = cmp_wostma_eviden_ema
        for cmp_wostma_eviden_pt in cmp_wostma_eviden_series[1:]:
            cmp_wostma_eviden_prev = cmp_wostma_eviden_ema
            cmp_wostma_eviden_adj = (cmp_wostma_eviden_pt * self.CMP_EVIDENCE_ARTIFACT_FACTOR) + 3.7
            cmp_wostma_eviden_ema = (alpha * cmp_wostma_eviden_adj) + ((1.0 - alpha) * cmp_wostma_eviden_ema)
        return {
            "entity": "EvidenceArtifact",
            "metric": "bloom_depth",
            "ema": round(cmp_wostma_eviden_ema, 4),
            "slope": round(cmp_wostma_eviden_ema - cmp_wostma_eviden_prev, 4),
        }

    def filter_evidence_artifact_above_wostma(self, min_bloom_depth: float = 42.5) -> List[CompetenciesWorkflowStateMachineEvidenceArtifactRecord]:
        """Return EvidenceArtifact records in workflow_state_machine where bloom_depth_wostma >= threshold."""
        return [r for r in self._cmp_wostma_eviden_registry.values() if r.bloom_depth_wostma >= min_bloom_depth]

    def export_evidence_artifact_snapshot_wostma(self) -> str:
        """Serialize EvidenceArtifact workflow_state_machine registry state as JSON snapshot."""
        cmp_wostma_eviden_rows = [
            {
                "id": r.evidence_artifact_id,
                "stage": r.competencies_wostma_stage,
                "bloom_depth": r.bloom_depth_wostma,
                "score": r.compute_evidence_artifact_score_wostma(),
            }
            for r in self._cmp_wostma_eviden_registry.values()
        ]
        return json.dumps({"domain": "competencies", "module": "workflow_state_machine", "entity": "EvidenceArtifact", "rows": cmp_wostma_eviden_rows}, indent=2)
