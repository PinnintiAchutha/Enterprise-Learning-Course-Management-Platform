"""Enterprise LMS Skills: Finite State Machine Engine.

Domain Code: SKL | Module: skills.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for OntologyNode, TagWeight, and PortfolioClaim.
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

SKL_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
SKL_WORKFLOW_STATE_MACHINE_SEED = 443
SKL_WORKFLOW_STATE_MACHINE_STATES = ('TAGGED', 'VERIFIED', 'ENDORSED', 'CERTIFIED')
SKL_WORKFLOW_STATE_MACHINE_METRICS = ('proficiency', 'decay_rate', 'endorse_cnt', 'coverage_pct')


@dataclass
class SkillsWorkflowStateMachineDescriptor:
    """Typed descriptor for Skills OntologyNode (SKL)."""
    skills_uid: str = field(default_factory=lambda: f"SKL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "OntologyNode"
    lifecycle_state: str = "TAGGED"
    proficiency: float = 0.68
    decay_rate: float = 2.15
    endorse_cnt: float = 93.0
    coverage_pct: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["skills", "skl", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_skl(self) -> str:
        """Generate deterministic SHA-256 signature for OntologyNode."""
        raw_str = f"{self.skills_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.proficiency:.4f}|skl_workflow_state_machine_443"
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

class SkillsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Skills (SKL)."""

    TRANSITIONS_SKL: Dict[str, Set[str]] = {
        "TAGGED": {"VERIFIED", "CERTIFIED"},
        "VERIFIED": {"ENDORSED", "CERTIFIED"},
        "ENDORSED": {"CERTIFIED", "VERIFIED"},
        "CERTIFIED": set(),
    }

    def __init__(self):
        self._skills_states: Dict[str, str] = {}
        self._skills_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_ontology_node_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_tag_weight(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for TagWeight to target_state."""
        current = self._skills_states.get(entity_id, "TAGGED")
        allowed = self.TRANSITIONS_SKL.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed skills transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked skills transition {current} -> {target_state}"
        self._skills_states[entity_id] = target_state
        self._skills_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class SkillsWorkflowStateMachineOntologyNodeRecord:
    """Finite State Machine Engine record for OntologyNode in Skills (SKL)."""
    ontology_node_id: str
    skills_wostma_stage: str = "TAGGED"
    proficiency_wostma: float = 20.3
    skl_wostma_ontolo_tags: List[str] = field(default_factory=lambda: ["SKL", "wostma", "ontology_node"])
    skl_wostma_ontolo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_ontology_node_score_wostma(self, weight: float = 1.18) -> float:
        """Evaluate wostma weighted proficiency score for OntologyNode."""
        skl_wostma_ontolo_raw = (self.proficiency_wostma * weight) + 1.3
        skl_wostma_ontolo_clamped = max(19.0, min(193.0, skl_wostma_ontolo_raw))
        return round(skl_wostma_ontolo_clamped, 4)

    def validate_ontology_node_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify OntologyNode workflow_state_machine invariants and proficiency bounds [19.0, 193.0]."""
        skl_wostma_ontolo_issues: List[str] = []
        if not self.ontology_node_id:
            skl_wostma_ontolo_issues.append("SKL-wostma-01: missing ontology_node_id")
        if self.proficiency_wostma < 19.0 or self.proficiency_wostma > 193.0:
            skl_wostma_ontolo_issues.append(f"SKL-wostma-01: proficiency={self.proficiency_wostma} outside [19.0, 193.0]")
        if self.skills_wostma_stage not in SKL_WORKFLOW_STATE_MACHINE_STATES:
            skl_wostma_ontolo_issues.append(f"SKL-wostma-01: invalid stage {self.skills_wostma_stage}")
        return len(skl_wostma_ontolo_issues) == 0, skl_wostma_ontolo_issues


class SkillsWorkflowStateMachineOntologyNodeProcessor:
    """Finite State Machine Engine processor for OntologyNode within Skills (SKL)."""

    SKL_ONTOLOGY_NODE_LIMIT = 193
    SKL_ONTOLOGY_NODE_FACTOR = 1.18

    def __init__(self):
        self._skl_wostma_ontolo_registry: Dict[str, SkillsWorkflowStateMachineOntologyNodeRecord] = {}
        self._skl_wostma_ontolo_audit: List[str] = []

    def upsert_ontology_node_wostma(self, rec_id: str, value: float, stage: str = "TAGGED") -> SkillsWorkflowStateMachineOntologyNodeRecord:
        """Create or update OntologyNode record with proficiency in workflow_state_machine."""
        skl_wostma_ontolo_rec = SkillsWorkflowStateMachineOntologyNodeRecord(
            ontology_node_id=rec_id,
            skills_wostma_stage=stage,
            proficiency_wostma=float(value),
        )
        self._skl_wostma_ontolo_registry[rec_id] = skl_wostma_ontolo_rec
        self._skl_wostma_ontolo_audit.append(f"SKL:wostma:OntologyNode:{rec_id}={value:.2f}")
        return skl_wostma_ontolo_rec

    def smooth_ontology_node_series(self, skl_wostma_ontolo_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over OntologyNode proficiency time series."""
        if not skl_wostma_ontolo_series:
            return {"entity": "OntologyNode", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        skl_wostma_ontolo_ema = skl_wostma_ontolo_series[0] * self.SKL_ONTOLOGY_NODE_FACTOR
        skl_wostma_ontolo_prev = skl_wostma_ontolo_ema
        for skl_wostma_ontolo_pt in skl_wostma_ontolo_series[1:]:
            skl_wostma_ontolo_prev = skl_wostma_ontolo_ema
            skl_wostma_ontolo_adj = (skl_wostma_ontolo_pt * self.SKL_ONTOLOGY_NODE_FACTOR) + 1.3
            skl_wostma_ontolo_ema = (alpha * skl_wostma_ontolo_adj) + ((1.0 - alpha) * skl_wostma_ontolo_ema)
        return {
            "entity": "OntologyNode",
            "metric": "proficiency",
            "ema": round(skl_wostma_ontolo_ema, 4),
            "slope": round(skl_wostma_ontolo_ema - skl_wostma_ontolo_prev, 4),
        }

    def filter_ontology_node_above_wostma(self, min_proficiency: float = 19.0) -> List[SkillsWorkflowStateMachineOntologyNodeRecord]:
        """Return OntologyNode records in workflow_state_machine where proficiency_wostma >= threshold."""
        return [r for r in self._skl_wostma_ontolo_registry.values() if r.proficiency_wostma >= min_proficiency]

    def export_ontology_node_snapshot_wostma(self) -> str:
        """Serialize OntologyNode workflow_state_machine registry state as JSON snapshot."""
        skl_wostma_ontolo_rows = [
            {
                "id": r.ontology_node_id,
                "stage": r.skills_wostma_stage,
                "proficiency": r.proficiency_wostma,
                "score": r.compute_ontology_node_score_wostma(),
            }
            for r in self._skl_wostma_ontolo_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "workflow_state_machine", "entity": "OntologyNode", "rows": skl_wostma_ontolo_rows}, indent=2)

@dataclass
class SkillsWorkflowStateMachineTagWeightRecord:
    """Finite State Machine Engine record for TagWeight in Skills (SKL)."""
    tag_weight_id: str
    skills_wostma_stage: str = "VERIFIED"
    decay_rate_wostma: float = 8.3
    skl_wostma_tag_we_tags: List[str] = field(default_factory=lambda: ["SKL", "wostma", "tag_weight"])
    skl_wostma_tag_we_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_tag_weight_score_wostma(self, weight: float = 1.35) -> float:
        """Evaluate wostma weighted decay_rate score for TagWeight."""
        skl_wostma_tag_we_raw = (self.decay_rate_wostma * weight) + 3.3
        skl_wostma_tag_we_clamped = max(5.0, min(72.0, skl_wostma_tag_we_raw))
        return round(skl_wostma_tag_we_clamped, 4)

    def validate_tag_weight_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TagWeight workflow_state_machine invariants and decay_rate bounds [5.0, 72.0]."""
        skl_wostma_tag_we_issues: List[str] = []
        if not self.tag_weight_id:
            skl_wostma_tag_we_issues.append("SKL-wostma-02: missing tag_weight_id")
        if self.decay_rate_wostma < 5.0 or self.decay_rate_wostma > 72.0:
            skl_wostma_tag_we_issues.append(f"SKL-wostma-02: decay_rate={self.decay_rate_wostma} outside [5.0, 72.0]")
        if self.skills_wostma_stage not in SKL_WORKFLOW_STATE_MACHINE_STATES:
            skl_wostma_tag_we_issues.append(f"SKL-wostma-02: invalid stage {self.skills_wostma_stage}")
        return len(skl_wostma_tag_we_issues) == 0, skl_wostma_tag_we_issues


class SkillsWorkflowStateMachineTagWeightProcessor:
    """Finite State Machine Engine processor for TagWeight within Skills (SKL)."""

    SKL_TAG_WEIGHT_LIMIT = 72
    SKL_TAG_WEIGHT_FACTOR = 1.35

    def __init__(self):
        self._skl_wostma_tag_we_registry: Dict[str, SkillsWorkflowStateMachineTagWeightRecord] = {}
        self._skl_wostma_tag_we_audit: List[str] = []

    def upsert_tag_weight_wostma(self, rec_id: str, value: float, stage: str = "VERIFIED") -> SkillsWorkflowStateMachineTagWeightRecord:
        """Create or update TagWeight record with decay_rate in workflow_state_machine."""
        skl_wostma_tag_we_rec = SkillsWorkflowStateMachineTagWeightRecord(
            tag_weight_id=rec_id,
            skills_wostma_stage=stage,
            decay_rate_wostma=float(value),
        )
        self._skl_wostma_tag_we_registry[rec_id] = skl_wostma_tag_we_rec
        self._skl_wostma_tag_we_audit.append(f"SKL:wostma:TagWeight:{rec_id}={value:.2f}")
        return skl_wostma_tag_we_rec

    def quantiles_tag_weight_band(self, skl_wostma_tag_we_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TagWeight decay_rate."""
        if not skl_wostma_tag_we_values:
            return {"entity": "TagWeight", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        skl_wostma_tag_we_sorted = sorted(round(v * self.SKL_TAG_WEIGHT_FACTOR + 3.3, 4) for v in skl_wostma_tag_we_values)
        skl_wostma_tag_we_k = len(skl_wostma_tag_we_sorted) - 1
        skl_wostma_tag_we_p25 = skl_wostma_tag_we_sorted[int(0.25 * skl_wostma_tag_we_k)]
        skl_wostma_tag_we_p50 = skl_wostma_tag_we_sorted[int(0.50 * skl_wostma_tag_we_k)]
        skl_wostma_tag_we_p90 = skl_wostma_tag_we_sorted[int(0.90 * skl_wostma_tag_we_k)]
        return {
            "entity": "TagWeight",
            "metric": "decay_rate",
            "p25": skl_wostma_tag_we_p25,
            "p50": skl_wostma_tag_we_p50,
            "p90": skl_wostma_tag_we_p90,
        }

    def filter_tag_weight_above_wostma(self, min_decay_rate: float = 8.5) -> List[SkillsWorkflowStateMachineTagWeightRecord]:
        """Return TagWeight records in workflow_state_machine where decay_rate_wostma >= threshold."""
        return [r for r in self._skl_wostma_tag_we_registry.values() if r.decay_rate_wostma >= min_decay_rate]

    def export_tag_weight_snapshot_wostma(self) -> str:
        """Serialize TagWeight workflow_state_machine registry state as JSON snapshot."""
        skl_wostma_tag_we_rows = [
            {
                "id": r.tag_weight_id,
                "stage": r.skills_wostma_stage,
                "decay_rate": r.decay_rate_wostma,
                "score": r.compute_tag_weight_score_wostma(),
            }
            for r in self._skl_wostma_tag_we_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "workflow_state_machine", "entity": "TagWeight", "rows": skl_wostma_tag_we_rows}, indent=2)

@dataclass
class SkillsWorkflowStateMachinePortfolioClaimRecord:
    """Finite State Machine Engine record for PortfolioClaim in Skills (SKL)."""
    portfolio_claim_id: str
    skills_wostma_stage: str = "ENDORSED"
    endorse_cnt_wostma: float = 16.6
    skl_wostma_portfo_tags: List[str] = field(default_factory=lambda: ["SKL", "wostma", "portfolio_claim"])
    skl_wostma_portfo_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portfolio_claim_score_wostma(self, weight: float = 1.52) -> float:
        """Evaluate wostma weighted endorse_cnt score for PortfolioClaim."""
        skl_wostma_portfo_raw = (self.endorse_cnt_wostma * weight) + 0.6
        skl_wostma_portfo_clamped = max(16.0, min(101.0, skl_wostma_portfo_raw))
        return round(skl_wostma_portfo_clamped, 4)

    def validate_portfolio_claim_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PortfolioClaim workflow_state_machine invariants and endorse_cnt bounds [16.0, 101.0]."""
        skl_wostma_portfo_issues: List[str] = []
        if not self.portfolio_claim_id:
            skl_wostma_portfo_issues.append("SKL-wostma-03: missing portfolio_claim_id")
        if self.endorse_cnt_wostma < 16.0 or self.endorse_cnt_wostma > 101.0:
            skl_wostma_portfo_issues.append(f"SKL-wostma-03: endorse_cnt={self.endorse_cnt_wostma} outside [16.0, 101.0]")
        if self.skills_wostma_stage not in SKL_WORKFLOW_STATE_MACHINE_STATES:
            skl_wostma_portfo_issues.append(f"SKL-wostma-03: invalid stage {self.skills_wostma_stage}")
        return len(skl_wostma_portfo_issues) == 0, skl_wostma_portfo_issues


class SkillsWorkflowStateMachinePortfolioClaimProcessor:
    """Finite State Machine Engine processor for PortfolioClaim within Skills (SKL)."""

    SKL_PORTFOLIO_CLAIM_LIMIT = 101
    SKL_PORTFOLIO_CLAIM_FACTOR = 1.52

    def __init__(self):
        self._skl_wostma_portfo_registry: Dict[str, SkillsWorkflowStateMachinePortfolioClaimRecord] = {}
        self._skl_wostma_portfo_audit: List[str] = []

    def upsert_portfolio_claim_wostma(self, rec_id: str, value: float, stage: str = "ENDORSED") -> SkillsWorkflowStateMachinePortfolioClaimRecord:
        """Create or update PortfolioClaim record with endorse_cnt in workflow_state_machine."""
        skl_wostma_portfo_rec = SkillsWorkflowStateMachinePortfolioClaimRecord(
            portfolio_claim_id=rec_id,
            skills_wostma_stage=stage,
            endorse_cnt_wostma=float(value),
        )
        self._skl_wostma_portfo_registry[rec_id] = skl_wostma_portfo_rec
        self._skl_wostma_portfo_audit.append(f"SKL:wostma:PortfolioClaim:{rec_id}={value:.2f}")
        return skl_wostma_portfo_rec

    def audit_portfolio_claim_drift(self, skl_wostma_portfo_obs: List[float]) -> Dict[str, Any]:
        """Evaluate PortfolioClaim threshold drift and integrity digest."""
        skl_wostma_portfo_breaches = [x for x in skl_wostma_portfo_obs if x < 16.0 or x > 101.0]
        skl_wostma_portfo_digest_src = f"SKL:wostma:PortfolioClaim:{len(skl_wostma_portfo_obs)}:{len(skl_wostma_portfo_breaches)}"
        skl_wostma_portfo_digest = hashlib.sha256(skl_wostma_portfo_digest_src.encode("utf-8")).hexdigest()[:16]
        skl_wostma_portfo_ratio = round(len(skl_wostma_portfo_breaches) / float(len(skl_wostma_portfo_obs)), 4) if skl_wostma_portfo_obs else 0.0
        return {
            "entity": "PortfolioClaim",
            "total": len(skl_wostma_portfo_obs),
            "breaches": len(skl_wostma_portfo_breaches),
            "breach_ratio": skl_wostma_portfo_ratio,
            "digest": skl_wostma_portfo_digest,
        }

    def filter_portfolio_claim_above_wostma(self, min_endorse_cnt: float = 23.0) -> List[SkillsWorkflowStateMachinePortfolioClaimRecord]:
        """Return PortfolioClaim records in workflow_state_machine where endorse_cnt_wostma >= threshold."""
        return [r for r in self._skl_wostma_portfo_registry.values() if r.endorse_cnt_wostma >= min_endorse_cnt]

    def export_portfolio_claim_snapshot_wostma(self) -> str:
        """Serialize PortfolioClaim workflow_state_machine registry state as JSON snapshot."""
        skl_wostma_portfo_rows = [
            {
                "id": r.portfolio_claim_id,
                "stage": r.skills_wostma_stage,
                "endorse_cnt": r.endorse_cnt_wostma,
                "score": r.compute_portfolio_claim_score_wostma(),
            }
            for r in self._skl_wostma_portfo_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "workflow_state_machine", "entity": "PortfolioClaim", "rows": skl_wostma_portfo_rows}, indent=2)

@dataclass
class SkillsWorkflowStateMachineGapVectorRecord:
    """Finite State Machine Engine record for GapVector in Skills (SKL)."""
    gap_vector_id: str
    skills_wostma_stage: str = "CERTIFIED"
    coverage_pct_wostma: float = 4.6
    skl_wostma_gap_ve_tags: List[str] = field(default_factory=lambda: ["SKL", "wostma", "gap_vector"])
    skl_wostma_gap_ve_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_gap_vector_score_wostma(self, weight: float = 1.69) -> float:
        """Evaluate wostma weighted coverage_pct score for GapVector."""
        skl_wostma_gap_ve_raw = (self.coverage_pct_wostma * weight) + 2.6
        skl_wostma_gap_ve_clamped = max(2.0, min(130.0, skl_wostma_gap_ve_raw))
        return round(skl_wostma_gap_ve_clamped, 4)

    def validate_gap_vector_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify GapVector workflow_state_machine invariants and coverage_pct bounds [2.0, 130.0]."""
        skl_wostma_gap_ve_issues: List[str] = []
        if not self.gap_vector_id:
            skl_wostma_gap_ve_issues.append("SKL-wostma-04: missing gap_vector_id")
        if self.coverage_pct_wostma < 2.0 or self.coverage_pct_wostma > 130.0:
            skl_wostma_gap_ve_issues.append(f"SKL-wostma-04: coverage_pct={self.coverage_pct_wostma} outside [2.0, 130.0]")
        if self.skills_wostma_stage not in SKL_WORKFLOW_STATE_MACHINE_STATES:
            skl_wostma_gap_ve_issues.append(f"SKL-wostma-04: invalid stage {self.skills_wostma_stage}")
        return len(skl_wostma_gap_ve_issues) == 0, skl_wostma_gap_ve_issues


class SkillsWorkflowStateMachineGapVectorProcessor:
    """Finite State Machine Engine processor for GapVector within Skills (SKL)."""

    SKL_GAP_VECTOR_LIMIT = 130
    SKL_GAP_VECTOR_FACTOR = 1.69

    def __init__(self):
        self._skl_wostma_gap_ve_registry: Dict[str, SkillsWorkflowStateMachineGapVectorRecord] = {}
        self._skl_wostma_gap_ve_audit: List[str] = []

    def upsert_gap_vector_wostma(self, rec_id: str, value: float, stage: str = "CERTIFIED") -> SkillsWorkflowStateMachineGapVectorRecord:
        """Create or update GapVector record with coverage_pct in workflow_state_machine."""
        skl_wostma_gap_ve_rec = SkillsWorkflowStateMachineGapVectorRecord(
            gap_vector_id=rec_id,
            skills_wostma_stage=stage,
            coverage_pct_wostma=float(value),
        )
        self._skl_wostma_gap_ve_registry[rec_id] = skl_wostma_gap_ve_rec
        self._skl_wostma_gap_ve_audit.append(f"SKL:wostma:GapVector:{rec_id}={value:.2f}")
        return skl_wostma_gap_ve_rec

    def entropy_gap_vector_buckets(self, skl_wostma_gap_ve_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for GapVector."""
        if not skl_wostma_gap_ve_points:
            return {"entity": "GapVector", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        skl_wostma_gap_ve_lo, skl_wostma_gap_ve_hi = min(skl_wostma_gap_ve_points), max(skl_wostma_gap_ve_points)
        skl_wostma_gap_ve_span = (skl_wostma_gap_ve_hi - skl_wostma_gap_ve_lo) or 1.0
        skl_wostma_gap_ve_hist = [0] * bins
        for skl_wostma_gap_ve_p in skl_wostma_gap_ve_points:
            skl_wostma_gap_ve_bi = min(bins - 1, int(((skl_wostma_gap_ve_p - skl_wostma_gap_ve_lo) / skl_wostma_gap_ve_span) * bins))
            skl_wostma_gap_ve_hist[skl_wostma_gap_ve_bi] += 1
        skl_wostma_gap_ve_tot = float(len(skl_wostma_gap_ve_points))
        skl_wostma_gap_ve_ent = -sum((c / skl_wostma_gap_ve_tot) * math.log2(c / skl_wostma_gap_ve_tot) for c in skl_wostma_gap_ve_hist if c > 0)
        return {
            "entity": "GapVector",
            "bins": skl_wostma_gap_ve_hist,
            "entropy": round(skl_wostma_gap_ve_ent, 4),
        }

    def filter_gap_vector_above_wostma(self, min_coverage_pct: float = 12.5) -> List[SkillsWorkflowStateMachineGapVectorRecord]:
        """Return GapVector records in workflow_state_machine where coverage_pct_wostma >= threshold."""
        return [r for r in self._skl_wostma_gap_ve_registry.values() if r.coverage_pct_wostma >= min_coverage_pct]

    def export_gap_vector_snapshot_wostma(self) -> str:
        """Serialize GapVector workflow_state_machine registry state as JSON snapshot."""
        skl_wostma_gap_ve_rows = [
            {
                "id": r.gap_vector_id,
                "stage": r.skills_wostma_stage,
                "coverage_pct": r.coverage_pct_wostma,
                "score": r.compute_gap_vector_score_wostma(),
            }
            for r in self._skl_wostma_gap_ve_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "workflow_state_machine", "entity": "GapVector", "rows": skl_wostma_gap_ve_rows}, indent=2)

@dataclass
class SkillsWorkflowStateMachineEndorseStampRecord:
    """Finite State Machine Engine record for EndorseStamp in Skills (SKL)."""
    endorse_stamp_id: str
    skills_wostma_stage: str = "TAGGED"
    proficiency_wostma: float = 17.6
    skl_wostma_endors_tags: List[str] = field(default_factory=lambda: ["SKL", "wostma", "endorse_stamp"])
    skl_wostma_endors_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_endorse_stamp_score_wostma(self, weight: float = 1.01) -> float:
        """Evaluate wostma weighted proficiency score for EndorseStamp."""
        skl_wostma_endors_raw = (self.proficiency_wostma * weight) + 4.6
        skl_wostma_endors_clamped = max(13.0, min(159.0, skl_wostma_endors_raw))
        return round(skl_wostma_endors_clamped, 4)

    def validate_endorse_stamp_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify EndorseStamp workflow_state_machine invariants and proficiency bounds [13.0, 159.0]."""
        skl_wostma_endors_issues: List[str] = []
        if not self.endorse_stamp_id:
            skl_wostma_endors_issues.append("SKL-wostma-05: missing endorse_stamp_id")
        if self.proficiency_wostma < 13.0 or self.proficiency_wostma > 159.0:
            skl_wostma_endors_issues.append(f"SKL-wostma-05: proficiency={self.proficiency_wostma} outside [13.0, 159.0]")
        if self.skills_wostma_stage not in SKL_WORKFLOW_STATE_MACHINE_STATES:
            skl_wostma_endors_issues.append(f"SKL-wostma-05: invalid stage {self.skills_wostma_stage}")
        return len(skl_wostma_endors_issues) == 0, skl_wostma_endors_issues


class SkillsWorkflowStateMachineEndorseStampProcessor:
    """Finite State Machine Engine processor for EndorseStamp within Skills (SKL)."""

    SKL_ENDORSE_STAMP_LIMIT = 159
    SKL_ENDORSE_STAMP_FACTOR = 1.01

    def __init__(self):
        self._skl_wostma_endors_registry: Dict[str, SkillsWorkflowStateMachineEndorseStampRecord] = {}
        self._skl_wostma_endors_audit: List[str] = []

    def upsert_endorse_stamp_wostma(self, rec_id: str, value: float, stage: str = "TAGGED") -> SkillsWorkflowStateMachineEndorseStampRecord:
        """Create or update EndorseStamp record with proficiency in workflow_state_machine."""
        skl_wostma_endors_rec = SkillsWorkflowStateMachineEndorseStampRecord(
            endorse_stamp_id=rec_id,
            skills_wostma_stage=stage,
            proficiency_wostma=float(value),
        )
        self._skl_wostma_endors_registry[rec_id] = skl_wostma_endors_rec
        self._skl_wostma_endors_audit.append(f"SKL:wostma:EndorseStamp:{rec_id}={value:.2f}")
        return skl_wostma_endors_rec

    def evaluate_endorse_stamp_cohort(self, skl_wostma_endors_samples: List[float]) -> Dict[str, Any]:
        """Compute EndorseStamp cohort dispersion and z-score outlier count."""
        if not skl_wostma_endors_samples:
            return {"entity": "EndorseStamp", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        skl_wostma_endors_scaled = [round((v * self.SKL_ENDORSE_STAMP_FACTOR) + 4.6, 4) for v in skl_wostma_endors_samples]
        skl_wostma_endors_n = len(skl_wostma_endors_scaled)
        skl_wostma_endors_mean = sum(skl_wostma_endors_scaled) / float(skl_wostma_endors_n)
        skl_wostma_endors_var = sum((x - skl_wostma_endors_mean) ** 2 for x in skl_wostma_endors_scaled) / float(skl_wostma_endors_n)
        skl_wostma_endors_std = math.sqrt(skl_wostma_endors_var) or 1e-6
        skl_wostma_endors_outliers = sum(1 for x in skl_wostma_endors_scaled if abs(x - skl_wostma_endors_mean) > 2.0 * skl_wostma_endors_std)
        return {
            "entity": "EndorseStamp",
            "metric": "proficiency",
            "count": skl_wostma_endors_n,
            "mean": round(skl_wostma_endors_mean, 4),
            "std_dev": round(skl_wostma_endors_std, 4),
            "outliers": skl_wostma_endors_outliers,
        }

    def filter_endorse_stamp_above_wostma(self, min_proficiency: float = 27.0) -> List[SkillsWorkflowStateMachineEndorseStampRecord]:
        """Return EndorseStamp records in workflow_state_machine where proficiency_wostma >= threshold."""
        return [r for r in self._skl_wostma_endors_registry.values() if r.proficiency_wostma >= min_proficiency]

    def export_endorse_stamp_snapshot_wostma(self) -> str:
        """Serialize EndorseStamp workflow_state_machine registry state as JSON snapshot."""
        skl_wostma_endors_rows = [
            {
                "id": r.endorse_stamp_id,
                "stage": r.skills_wostma_stage,
                "proficiency": r.proficiency_wostma,
                "score": r.compute_endorse_stamp_score_wostma(),
            }
            for r in self._skl_wostma_endors_registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "workflow_state_machine", "entity": "EndorseStamp", "rows": skl_wostma_endors_rows}, indent=2)

@dataclass
class SkillsWorkflowStateMachineLevelScaleRecord:
    """Finite State Machine Engine record for LevelScale in Skills (SKL)."""
    level_scale_id: str
    skills_wostma_stage: str = "VERIFIED"
    decay_rate_wostma: float = 25.9
    skl_wostma_level__tags: List[str] = field(default_factory=lambda: ["SKL", "wostma", "level_scale"])
    skl_wostma_level__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_level_scale_score_wostma(self, weight: float = 1.18) -> float:
        """Evaluate wostma weighted decay_rate score for LevelScale."""
        skl_wostma_level__raw = (self.decay_rate_wostma * weight) + 1.9
        skl_wostma_level__clamped = max(24.0, min(188.0, skl_wostma_level__raw))
        return round(skl_wostma_level__clamped, 4)

    def validate_level_scale_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify LevelScale workflow_state_machine invariants and decay_rate bounds [24.0, 188.0]."""
        skl_wostma_level__issues: List[str] = []
        if not self.level_scale_id:
            skl_wostma_level__issues.append("SKL-wostma-06: missing level_scale_id")
        if self.decay_rate_wostma < 24.0 or self.decay_rate_wostma > 188.0:
            skl_wostma_level__issues.append(f"SKL-wostma-06: decay_rate={self.decay_rate_wostma} outside [24.0, 188.0]")
        if self.skills_wostma_stage not in SKL_WORKFLOW_STATE_MACHINE_STATES:
            skl_wostma_level__issues.append(f"SKL-wostma-06: invalid stage {self.skills_wostma_stage}")
        return len(skl_wostma_level__issues) == 0, skl_wostma_level__issues


class SkillsWorkflowStateMachineLevelScaleProcessor:
    """Finite State Machine Engine processor for LevelScale within Skills (SKL)."""

    SKL_LEVEL_SCALE_LIMIT = 188
    SKL_LEVEL_SCALE_FACTOR = 1.18

    def __init__(self):
        self._skl_wostma_level__registry: Dict[str, SkillsWorkflowStateMachineLevelScaleRecord] = {}
        self._skl_wostma_level__audit: List[str] = []

    def upsert_level_scale_wostma(self, rec_id: str, value: float, stage: str = "VERIFIED") -> SkillsWorkflowStateMachineLevelScaleRecord:
        """Create or update LevelScale record with decay_rate in workflow_state_machine."""
        skl_wostma_level__rec = SkillsWorkflowStateMachineLevelScaleRecord(
            level_scale_id=rec_id,
            skills_wostma_stage=stage,
            decay_rate_wostma=float(value),
        )
        self._skl_wostma_level__registry[rec_id] = skl_wostma_level__rec
        self._skl_wostma_level__audit.append(f"SKL:wostma:LevelScale:{rec_id}={value:.2f}")
        return skl_wostma_level__rec

    def smooth_level_scale_series(self, skl_wostma_level__series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over LevelScale decay_rate time series."""
        if not skl_wostma_level__series:
            return {"entity": "LevelScale", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        skl_wostma_level__ema = skl_wostma_level__series[0] * self.SKL_LEVEL_SCALE_FACTOR
        skl_wostma_level__prev = skl_wostma_level__ema
        for skl_wostma_level__pt in skl_wostma_level__series[1:]:
            skl_wostma_level__prev = skl_wostma_level__ema
            skl_wostma_level__adj = (skl_wostma_level__pt * self.SKL_LEVEL_SCALE_FACTOR) + 1.9
            skl_wostma_level__ema = (alpha * skl_wostma_level__adj) + ((1.0 - alpha) * skl_wostma_level__ema)
        return {
            "entity": "LevelScale",
            "metric": "decay_rate",
            "ema": round(skl_wostma_level__ema, 4),
            "slope": round(skl_wostma_level__ema - skl_wostma_level__prev, 4),
        }

    def filter_level_scale_above_wostma(self, min_decay_rate: float = 41.5) -> List[SkillsWorkflowStateMachineLevelScaleRecord]:
        """Return LevelScale records in workflow_state_machine where decay_rate_wostma >= threshold."""
        return [r for r in self._skl_wostma_level__registry.values() if r.decay_rate_wostma >= min_decay_rate]

    def export_level_scale_snapshot_wostma(self) -> str:
        """Serialize LevelScale workflow_state_machine registry state as JSON snapshot."""
        skl_wostma_level__rows = [
            {
                "id": r.level_scale_id,
                "stage": r.skills_wostma_stage,
                "decay_rate": r.decay_rate_wostma,
                "score": r.compute_level_scale_score_wostma(),
            }
            for r in self._skl_wostma_level__registry.values()
        ]
        return json.dumps({"domain": "skills", "module": "workflow_state_machine", "entity": "LevelScale", "rows": skl_wostma_level__rows}, indent=2)
