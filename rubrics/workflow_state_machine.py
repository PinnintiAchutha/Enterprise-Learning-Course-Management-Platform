"""Enterprise LMS Rubrics: Finite State Machine Engine.

Domain Code: RBR | Module: rubrics.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for CriterionRow, DescriptorBand, and ScoreWeight.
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

RBR_WORKFLOW_STATE_MACHINE_VERSION = "2.6.9"
RBR_WORKFLOW_STATE_MACHINE_SEED = 419
RBR_WORKFLOW_STATE_MACHINE_STATES = ('DRAFTED', 'CALIBRATED', 'APPLIED', 'LOCKED')
RBR_WORKFLOW_STATE_MACHINE_METRICS = ('kappa_score', 'band_spread', 'weight_sum', 'rater_bias')


@dataclass
class RubricsWorkflowStateMachineDescriptor:
    """Typed descriptor for Rubrics CriterionRow (RBR)."""
    rubrics_uid: str = field(default_factory=lambda: f"RBR-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CriterionRow"
    lifecycle_state: str = "DRAFTED"
    kappa_score: float = 0.44
    band_spread: float = 2.45
    weight_sum: float = 69.0
    rater_bias: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["rubrics", "rbr", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rbr(self) -> str:
        """Generate deterministic SHA-256 signature for CriterionRow."""
        raw_str = f"{self.rubrics_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.kappa_score:.4f}|rbr_workflow_state_machine_419"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_rbr_map(self) -> Dict[str, Any]:
        """Convert CriterionRow descriptor to canonical dictionary."""
        return {
            "rubrics_uid": self.rubrics_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "kappa_score": self.kappa_score,
            "band_spread": self.band_spread,
            "weight_sum": self.weight_sum,
            "rater_bias": self.rater_bias,
            "signature": self.signature_rbr(),
        }

class RubricsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Rubrics (RBR)."""

    TRANSITIONS_RBR: Dict[str, Set[str]] = {
        "DRAFTED": {"CALIBRATED", "LOCKED"},
        "CALIBRATED": {"APPLIED", "LOCKED"},
        "APPLIED": {"LOCKED", "CALIBRATED"},
        "LOCKED": set(),
    }

    def __init__(self):
        self._rubrics_states: Dict[str, str] = {}
        self._rubrics_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_criterion_row_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_descriptor_band(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for DescriptorBand to target_state."""
        current = self._rubrics_states.get(entity_id, "DRAFTED")
        allowed = self.TRANSITIONS_RBR.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed rubrics transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked rubrics transition {current} -> {target_state}"
        self._rubrics_states[entity_id] = target_state
        self._rubrics_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class RubricsWorkflowStateMachineCriterionRowRecord:
    """Finite State Machine Engine record for CriterionRow in Rubrics (RBR)."""
    criterion_row_id: str
    rubrics_wostma_stage: str = "DRAFTED"
    kappa_score_wostma: float = 23.5
    rbr_wostma_criter_tags: List[str] = field(default_factory=lambda: ["RBR", "wostma", "criterion_row"])
    rbr_wostma_criter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_criterion_row_score_wostma(self, weight: float = 1.79) -> float:
        """Evaluate wostma weighted kappa_score score for CriterionRow."""
        rbr_wostma_criter_raw = (self.kappa_score_wostma * weight) + 3.5
        rbr_wostma_criter_clamped = max(20.0, min(169.0, rbr_wostma_criter_raw))
        return round(rbr_wostma_criter_clamped, 4)

    def validate_criterion_row_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CriterionRow workflow_state_machine invariants and kappa_score bounds [20.0, 169.0]."""
        rbr_wostma_criter_issues: List[str] = []
        if not self.criterion_row_id:
            rbr_wostma_criter_issues.append("RBR-wostma-01: missing criterion_row_id")
        if self.kappa_score_wostma < 20.0 or self.kappa_score_wostma > 169.0:
            rbr_wostma_criter_issues.append(f"RBR-wostma-01: kappa_score={self.kappa_score_wostma} outside [20.0, 169.0]")
        if self.rubrics_wostma_stage not in RBR_WORKFLOW_STATE_MACHINE_STATES:
            rbr_wostma_criter_issues.append(f"RBR-wostma-01: invalid stage {self.rubrics_wostma_stage}")
        return len(rbr_wostma_criter_issues) == 0, rbr_wostma_criter_issues


class RubricsWorkflowStateMachineCriterionRowProcessor:
    """Finite State Machine Engine processor for CriterionRow within Rubrics (RBR)."""

    RBR_CRITERION_ROW_LIMIT = 169
    RBR_CRITERION_ROW_FACTOR = 1.79

    def __init__(self):
        self._rbr_wostma_criter_registry: Dict[str, RubricsWorkflowStateMachineCriterionRowRecord] = {}
        self._rbr_wostma_criter_audit: List[str] = []

    def upsert_criterion_row_wostma(self, rec_id: str, value: float, stage: str = "DRAFTED") -> RubricsWorkflowStateMachineCriterionRowRecord:
        """Create or update CriterionRow record with kappa_score in workflow_state_machine."""
        rbr_wostma_criter_rec = RubricsWorkflowStateMachineCriterionRowRecord(
            criterion_row_id=rec_id,
            rubrics_wostma_stage=stage,
            kappa_score_wostma=float(value),
        )
        self._rbr_wostma_criter_registry[rec_id] = rbr_wostma_criter_rec
        self._rbr_wostma_criter_audit.append(f"RBR:wostma:CriterionRow:{rec_id}={value:.2f}")
        return rbr_wostma_criter_rec

    def smooth_criterion_row_series(self, rbr_wostma_criter_series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over CriterionRow kappa_score time series."""
        if not rbr_wostma_criter_series:
            return {"entity": "CriterionRow", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        rbr_wostma_criter_ema = rbr_wostma_criter_series[0] * self.RBR_CRITERION_ROW_FACTOR
        rbr_wostma_criter_prev = rbr_wostma_criter_ema
        for rbr_wostma_criter_pt in rbr_wostma_criter_series[1:]:
            rbr_wostma_criter_prev = rbr_wostma_criter_ema
            rbr_wostma_criter_adj = (rbr_wostma_criter_pt * self.RBR_CRITERION_ROW_FACTOR) + 3.5
            rbr_wostma_criter_ema = (alpha * rbr_wostma_criter_adj) + ((1.0 - alpha) * rbr_wostma_criter_ema)
        return {
            "entity": "CriterionRow",
            "metric": "kappa_score",
            "ema": round(rbr_wostma_criter_ema, 4),
            "slope": round(rbr_wostma_criter_ema - rbr_wostma_criter_prev, 4),
        }

    def filter_criterion_row_above_wostma(self, min_kappa_score: float = 20.0) -> List[RubricsWorkflowStateMachineCriterionRowRecord]:
        """Return CriterionRow records in workflow_state_machine where kappa_score_wostma >= threshold."""
        return [r for r in self._rbr_wostma_criter_registry.values() if r.kappa_score_wostma >= min_kappa_score]

    def export_criterion_row_snapshot_wostma(self) -> str:
        """Serialize CriterionRow workflow_state_machine registry state as JSON snapshot."""
        rbr_wostma_criter_rows = [
            {
                "id": r.criterion_row_id,
                "stage": r.rubrics_wostma_stage,
                "kappa_score": r.kappa_score_wostma,
                "score": r.compute_criterion_row_score_wostma(),
            }
            for r in self._rbr_wostma_criter_registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "workflow_state_machine", "entity": "CriterionRow", "rows": rbr_wostma_criter_rows}, indent=2)

@dataclass
class RubricsWorkflowStateMachineDescriptorBandRecord:
    """Finite State Machine Engine record for DescriptorBand in Rubrics (RBR)."""
    descriptor_band_id: str
    rubrics_wostma_stage: str = "CALIBRATED"
    band_spread_wostma: float = 9.1
    rbr_wostma_descri_tags: List[str] = field(default_factory=lambda: ["RBR", "wostma", "descriptor_band"])
    rbr_wostma_descri_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_descriptor_band_score_wostma(self, weight: float = 1.11) -> float:
        """Evaluate wostma weighted band_spread score for DescriptorBand."""
        rbr_wostma_descri_raw = (self.band_spread_wostma * weight) + 3.1
        rbr_wostma_descri_clamped = max(6.0, min(198.0, rbr_wostma_descri_raw))
        return round(rbr_wostma_descri_clamped, 4)

    def validate_descriptor_band_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify DescriptorBand workflow_state_machine invariants and band_spread bounds [6.0, 198.0]."""
        rbr_wostma_descri_issues: List[str] = []
        if not self.descriptor_band_id:
            rbr_wostma_descri_issues.append("RBR-wostma-02: missing descriptor_band_id")
        if self.band_spread_wostma < 6.0 or self.band_spread_wostma > 198.0:
            rbr_wostma_descri_issues.append(f"RBR-wostma-02: band_spread={self.band_spread_wostma} outside [6.0, 198.0]")
        if self.rubrics_wostma_stage not in RBR_WORKFLOW_STATE_MACHINE_STATES:
            rbr_wostma_descri_issues.append(f"RBR-wostma-02: invalid stage {self.rubrics_wostma_stage}")
        return len(rbr_wostma_descri_issues) == 0, rbr_wostma_descri_issues


class RubricsWorkflowStateMachineDescriptorBandProcessor:
    """Finite State Machine Engine processor for DescriptorBand within Rubrics (RBR)."""

    RBR_DESCRIPTOR_BAND_LIMIT = 198
    RBR_DESCRIPTOR_BAND_FACTOR = 1.11

    def __init__(self):
        self._rbr_wostma_descri_registry: Dict[str, RubricsWorkflowStateMachineDescriptorBandRecord] = {}
        self._rbr_wostma_descri_audit: List[str] = []

    def upsert_descriptor_band_wostma(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> RubricsWorkflowStateMachineDescriptorBandRecord:
        """Create or update DescriptorBand record with band_spread in workflow_state_machine."""
        rbr_wostma_descri_rec = RubricsWorkflowStateMachineDescriptorBandRecord(
            descriptor_band_id=rec_id,
            rubrics_wostma_stage=stage,
            band_spread_wostma=float(value),
        )
        self._rbr_wostma_descri_registry[rec_id] = rbr_wostma_descri_rec
        self._rbr_wostma_descri_audit.append(f"RBR:wostma:DescriptorBand:{rec_id}={value:.2f}")
        return rbr_wostma_descri_rec

    def quantiles_descriptor_band_band(self, rbr_wostma_descri_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for DescriptorBand band_spread."""
        if not rbr_wostma_descri_values:
            return {"entity": "DescriptorBand", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rbr_wostma_descri_sorted = sorted(round(v * self.RBR_DESCRIPTOR_BAND_FACTOR + 3.1, 4) for v in rbr_wostma_descri_values)
        rbr_wostma_descri_k = len(rbr_wostma_descri_sorted) - 1
        rbr_wostma_descri_p25 = rbr_wostma_descri_sorted[int(0.25 * rbr_wostma_descri_k)]
        rbr_wostma_descri_p50 = rbr_wostma_descri_sorted[int(0.50 * rbr_wostma_descri_k)]
        rbr_wostma_descri_p90 = rbr_wostma_descri_sorted[int(0.90 * rbr_wostma_descri_k)]
        return {
            "entity": "DescriptorBand",
            "metric": "band_spread",
            "p25": rbr_wostma_descri_p25,
            "p50": rbr_wostma_descri_p50,
            "p90": rbr_wostma_descri_p90,
        }

    def filter_descriptor_band_above_wostma(self, min_band_spread: float = 9.5) -> List[RubricsWorkflowStateMachineDescriptorBandRecord]:
        """Return DescriptorBand records in workflow_state_machine where band_spread_wostma >= threshold."""
        return [r for r in self._rbr_wostma_descri_registry.values() if r.band_spread_wostma >= min_band_spread]

    def export_descriptor_band_snapshot_wostma(self) -> str:
        """Serialize DescriptorBand workflow_state_machine registry state as JSON snapshot."""
        rbr_wostma_descri_rows = [
            {
                "id": r.descriptor_band_id,
                "stage": r.rubrics_wostma_stage,
                "band_spread": r.band_spread_wostma,
                "score": r.compute_descriptor_band_score_wostma(),
            }
            for r in self._rbr_wostma_descri_registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "workflow_state_machine", "entity": "DescriptorBand", "rows": rbr_wostma_descri_rows}, indent=2)

@dataclass
class RubricsWorkflowStateMachineScoreWeightRecord:
    """Finite State Machine Engine record for ScoreWeight in Rubrics (RBR)."""
    score_weight_id: str
    rubrics_wostma_stage: str = "APPLIED"
    weight_sum_wostma: float = 19.7
    rbr_wostma_score__tags: List[str] = field(default_factory=lambda: ["RBR", "wostma", "score_weight"])
    rbr_wostma_score__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_score_weight_score_wostma(self, weight: float = 1.28) -> float:
        """Evaluate wostma weighted weight_sum score for ScoreWeight."""
        rbr_wostma_score__raw = (self.weight_sum_wostma * weight) + 2.7
        rbr_wostma_score__clamped = max(17.0, min(77.0, rbr_wostma_score__raw))
        return round(rbr_wostma_score__clamped, 4)

    def validate_score_weight_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ScoreWeight workflow_state_machine invariants and weight_sum bounds [17.0, 77.0]."""
        rbr_wostma_score__issues: List[str] = []
        if not self.score_weight_id:
            rbr_wostma_score__issues.append("RBR-wostma-03: missing score_weight_id")
        if self.weight_sum_wostma < 17.0 or self.weight_sum_wostma > 77.0:
            rbr_wostma_score__issues.append(f"RBR-wostma-03: weight_sum={self.weight_sum_wostma} outside [17.0, 77.0]")
        if self.rubrics_wostma_stage not in RBR_WORKFLOW_STATE_MACHINE_STATES:
            rbr_wostma_score__issues.append(f"RBR-wostma-03: invalid stage {self.rubrics_wostma_stage}")
        return len(rbr_wostma_score__issues) == 0, rbr_wostma_score__issues


class RubricsWorkflowStateMachineScoreWeightProcessor:
    """Finite State Machine Engine processor for ScoreWeight within Rubrics (RBR)."""

    RBR_SCORE_WEIGHT_LIMIT = 77
    RBR_SCORE_WEIGHT_FACTOR = 1.28

    def __init__(self):
        self._rbr_wostma_score__registry: Dict[str, RubricsWorkflowStateMachineScoreWeightRecord] = {}
        self._rbr_wostma_score__audit: List[str] = []

    def upsert_score_weight_wostma(self, rec_id: str, value: float, stage: str = "APPLIED") -> RubricsWorkflowStateMachineScoreWeightRecord:
        """Create or update ScoreWeight record with weight_sum in workflow_state_machine."""
        rbr_wostma_score__rec = RubricsWorkflowStateMachineScoreWeightRecord(
            score_weight_id=rec_id,
            rubrics_wostma_stage=stage,
            weight_sum_wostma=float(value),
        )
        self._rbr_wostma_score__registry[rec_id] = rbr_wostma_score__rec
        self._rbr_wostma_score__audit.append(f"RBR:wostma:ScoreWeight:{rec_id}={value:.2f}")
        return rbr_wostma_score__rec

    def audit_score_weight_drift(self, rbr_wostma_score__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScoreWeight threshold drift and integrity digest."""
        rbr_wostma_score__breaches = [x for x in rbr_wostma_score__obs if x < 17.0 or x > 77.0]
        rbr_wostma_score__digest_src = f"RBR:wostma:ScoreWeight:{len(rbr_wostma_score__obs)}:{len(rbr_wostma_score__breaches)}"
        rbr_wostma_score__digest = hashlib.sha256(rbr_wostma_score__digest_src.encode("utf-8")).hexdigest()[:16]
        rbr_wostma_score__ratio = round(len(rbr_wostma_score__breaches) / float(len(rbr_wostma_score__obs)), 4) if rbr_wostma_score__obs else 0.0
        return {
            "entity": "ScoreWeight",
            "total": len(rbr_wostma_score__obs),
            "breaches": len(rbr_wostma_score__breaches),
            "breach_ratio": rbr_wostma_score__ratio,
            "digest": rbr_wostma_score__digest,
        }

    def filter_score_weight_above_wostma(self, min_weight_sum: float = 24.0) -> List[RubricsWorkflowStateMachineScoreWeightRecord]:
        """Return ScoreWeight records in workflow_state_machine where weight_sum_wostma >= threshold."""
        return [r for r in self._rbr_wostma_score__registry.values() if r.weight_sum_wostma >= min_weight_sum]

    def export_score_weight_snapshot_wostma(self) -> str:
        """Serialize ScoreWeight workflow_state_machine registry state as JSON snapshot."""
        rbr_wostma_score__rows = [
            {
                "id": r.score_weight_id,
                "stage": r.rubrics_wostma_stage,
                "weight_sum": r.weight_sum_wostma,
                "score": r.compute_score_weight_score_wostma(),
            }
            for r in self._rbr_wostma_score__registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "workflow_state_machine", "entity": "ScoreWeight", "rows": rbr_wostma_score__rows}, indent=2)

@dataclass
class RubricsWorkflowStateMachineInterRaterCheckRecord:
    """Finite State Machine Engine record for InterRaterCheck in Rubrics (RBR)."""
    inter_rater_check_id: str
    rubrics_wostma_stage: str = "LOCKED"
    rater_bias_wostma: float = 5.3
    rbr_wostma_inter__tags: List[str] = field(default_factory=lambda: ["RBR", "wostma", "inter_rater_check"])
    rbr_wostma_inter__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_inter_rater_check_score_wostma(self, weight: float = 1.45) -> float:
        """Evaluate wostma weighted rater_bias score for InterRaterCheck."""
        rbr_wostma_inter__raw = (self.rater_bias_wostma * weight) + 2.3
        rbr_wostma_inter__clamped = max(3.0, min(106.0, rbr_wostma_inter__raw))
        return round(rbr_wostma_inter__clamped, 4)

    def validate_inter_rater_check_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify InterRaterCheck workflow_state_machine invariants and rater_bias bounds [3.0, 106.0]."""
        rbr_wostma_inter__issues: List[str] = []
        if not self.inter_rater_check_id:
            rbr_wostma_inter__issues.append("RBR-wostma-04: missing inter_rater_check_id")
        if self.rater_bias_wostma < 3.0 or self.rater_bias_wostma > 106.0:
            rbr_wostma_inter__issues.append(f"RBR-wostma-04: rater_bias={self.rater_bias_wostma} outside [3.0, 106.0]")
        if self.rubrics_wostma_stage not in RBR_WORKFLOW_STATE_MACHINE_STATES:
            rbr_wostma_inter__issues.append(f"RBR-wostma-04: invalid stage {self.rubrics_wostma_stage}")
        return len(rbr_wostma_inter__issues) == 0, rbr_wostma_inter__issues


class RubricsWorkflowStateMachineInterRaterCheckProcessor:
    """Finite State Machine Engine processor for InterRaterCheck within Rubrics (RBR)."""

    RBR_INTER_RATER_CHECK_LIMIT = 106
    RBR_INTER_RATER_CHECK_FACTOR = 1.45

    def __init__(self):
        self._rbr_wostma_inter__registry: Dict[str, RubricsWorkflowStateMachineInterRaterCheckRecord] = {}
        self._rbr_wostma_inter__audit: List[str] = []

    def upsert_inter_rater_check_wostma(self, rec_id: str, value: float, stage: str = "LOCKED") -> RubricsWorkflowStateMachineInterRaterCheckRecord:
        """Create or update InterRaterCheck record with rater_bias in workflow_state_machine."""
        rbr_wostma_inter__rec = RubricsWorkflowStateMachineInterRaterCheckRecord(
            inter_rater_check_id=rec_id,
            rubrics_wostma_stage=stage,
            rater_bias_wostma=float(value),
        )
        self._rbr_wostma_inter__registry[rec_id] = rbr_wostma_inter__rec
        self._rbr_wostma_inter__audit.append(f"RBR:wostma:InterRaterCheck:{rec_id}={value:.2f}")
        return rbr_wostma_inter__rec

    def entropy_inter_rater_check_buckets(self, rbr_wostma_inter__points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for InterRaterCheck."""
        if not rbr_wostma_inter__points:
            return {"entity": "InterRaterCheck", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        rbr_wostma_inter__lo, rbr_wostma_inter__hi = min(rbr_wostma_inter__points), max(rbr_wostma_inter__points)
        rbr_wostma_inter__span = (rbr_wostma_inter__hi - rbr_wostma_inter__lo) or 1.0
        rbr_wostma_inter__hist = [0] * bins
        for rbr_wostma_inter__p in rbr_wostma_inter__points:
            rbr_wostma_inter__bi = min(bins - 1, int(((rbr_wostma_inter__p - rbr_wostma_inter__lo) / rbr_wostma_inter__span) * bins))
            rbr_wostma_inter__hist[rbr_wostma_inter__bi] += 1
        rbr_wostma_inter__tot = float(len(rbr_wostma_inter__points))
        rbr_wostma_inter__ent = -sum((c / rbr_wostma_inter__tot) * math.log2(c / rbr_wostma_inter__tot) for c in rbr_wostma_inter__hist if c > 0)
        return {
            "entity": "InterRaterCheck",
            "bins": rbr_wostma_inter__hist,
            "entropy": round(rbr_wostma_inter__ent, 4),
        }

    def filter_inter_rater_check_above_wostma(self, min_rater_bias: float = 13.5) -> List[RubricsWorkflowStateMachineInterRaterCheckRecord]:
        """Return InterRaterCheck records in workflow_state_machine where rater_bias_wostma >= threshold."""
        return [r for r in self._rbr_wostma_inter__registry.values() if r.rater_bias_wostma >= min_rater_bias]

    def export_inter_rater_check_snapshot_wostma(self) -> str:
        """Serialize InterRaterCheck workflow_state_machine registry state as JSON snapshot."""
        rbr_wostma_inter__rows = [
            {
                "id": r.inter_rater_check_id,
                "stage": r.rubrics_wostma_stage,
                "rater_bias": r.rater_bias_wostma,
                "score": r.compute_inter_rater_check_score_wostma(),
            }
            for r in self._rbr_wostma_inter__registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "workflow_state_machine", "entity": "InterRaterCheck", "rows": rbr_wostma_inter__rows}, indent=2)

@dataclass
class RubricsWorkflowStateMachineFeedbackPromptRecord:
    """Finite State Machine Engine record for FeedbackPrompt in Rubrics (RBR)."""
    feedback_prompt_id: str
    rubrics_wostma_stage: str = "DRAFTED"
    kappa_score_wostma: float = 15.9
    rbr_wostma_feedba_tags: List[str] = field(default_factory=lambda: ["RBR", "wostma", "feedback_prompt"])
    rbr_wostma_feedba_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_feedback_prompt_score_wostma(self, weight: float = 1.62) -> float:
        """Evaluate wostma weighted kappa_score score for FeedbackPrompt."""
        rbr_wostma_feedba_raw = (self.kappa_score_wostma * weight) + 1.9
        rbr_wostma_feedba_clamped = max(14.0, min(135.0, rbr_wostma_feedba_raw))
        return round(rbr_wostma_feedba_clamped, 4)

    def validate_feedback_prompt_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify FeedbackPrompt workflow_state_machine invariants and kappa_score bounds [14.0, 135.0]."""
        rbr_wostma_feedba_issues: List[str] = []
        if not self.feedback_prompt_id:
            rbr_wostma_feedba_issues.append("RBR-wostma-05: missing feedback_prompt_id")
        if self.kappa_score_wostma < 14.0 or self.kappa_score_wostma > 135.0:
            rbr_wostma_feedba_issues.append(f"RBR-wostma-05: kappa_score={self.kappa_score_wostma} outside [14.0, 135.0]")
        if self.rubrics_wostma_stage not in RBR_WORKFLOW_STATE_MACHINE_STATES:
            rbr_wostma_feedba_issues.append(f"RBR-wostma-05: invalid stage {self.rubrics_wostma_stage}")
        return len(rbr_wostma_feedba_issues) == 0, rbr_wostma_feedba_issues


class RubricsWorkflowStateMachineFeedbackPromptProcessor:
    """Finite State Machine Engine processor for FeedbackPrompt within Rubrics (RBR)."""

    RBR_FEEDBACK_PROMPT_LIMIT = 135
    RBR_FEEDBACK_PROMPT_FACTOR = 1.62

    def __init__(self):
        self._rbr_wostma_feedba_registry: Dict[str, RubricsWorkflowStateMachineFeedbackPromptRecord] = {}
        self._rbr_wostma_feedba_audit: List[str] = []

    def upsert_feedback_prompt_wostma(self, rec_id: str, value: float, stage: str = "DRAFTED") -> RubricsWorkflowStateMachineFeedbackPromptRecord:
        """Create or update FeedbackPrompt record with kappa_score in workflow_state_machine."""
        rbr_wostma_feedba_rec = RubricsWorkflowStateMachineFeedbackPromptRecord(
            feedback_prompt_id=rec_id,
            rubrics_wostma_stage=stage,
            kappa_score_wostma=float(value),
        )
        self._rbr_wostma_feedba_registry[rec_id] = rbr_wostma_feedba_rec
        self._rbr_wostma_feedba_audit.append(f"RBR:wostma:FeedbackPrompt:{rec_id}={value:.2f}")
        return rbr_wostma_feedba_rec

    def evaluate_feedback_prompt_cohort(self, rbr_wostma_feedba_samples: List[float]) -> Dict[str, Any]:
        """Compute FeedbackPrompt cohort dispersion and z-score outlier count."""
        if not rbr_wostma_feedba_samples:
            return {"entity": "FeedbackPrompt", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        rbr_wostma_feedba_scaled = [round((v * self.RBR_FEEDBACK_PROMPT_FACTOR) + 1.9, 4) for v in rbr_wostma_feedba_samples]
        rbr_wostma_feedba_n = len(rbr_wostma_feedba_scaled)
        rbr_wostma_feedba_mean = sum(rbr_wostma_feedba_scaled) / float(rbr_wostma_feedba_n)
        rbr_wostma_feedba_var = sum((x - rbr_wostma_feedba_mean) ** 2 for x in rbr_wostma_feedba_scaled) / float(rbr_wostma_feedba_n)
        rbr_wostma_feedba_std = math.sqrt(rbr_wostma_feedba_var) or 1e-6
        rbr_wostma_feedba_outliers = sum(1 for x in rbr_wostma_feedba_scaled if abs(x - rbr_wostma_feedba_mean) > 2.0 * rbr_wostma_feedba_std)
        return {
            "entity": "FeedbackPrompt",
            "metric": "kappa_score",
            "count": rbr_wostma_feedba_n,
            "mean": round(rbr_wostma_feedba_mean, 4),
            "std_dev": round(rbr_wostma_feedba_std, 4),
            "outliers": rbr_wostma_feedba_outliers,
        }

    def filter_feedback_prompt_above_wostma(self, min_kappa_score: float = 28.0) -> List[RubricsWorkflowStateMachineFeedbackPromptRecord]:
        """Return FeedbackPrompt records in workflow_state_machine where kappa_score_wostma >= threshold."""
        return [r for r in self._rbr_wostma_feedba_registry.values() if r.kappa_score_wostma >= min_kappa_score]

    def export_feedback_prompt_snapshot_wostma(self) -> str:
        """Serialize FeedbackPrompt workflow_state_machine registry state as JSON snapshot."""
        rbr_wostma_feedba_rows = [
            {
                "id": r.feedback_prompt_id,
                "stage": r.rubrics_wostma_stage,
                "kappa_score": r.kappa_score_wostma,
                "score": r.compute_feedback_prompt_score_wostma(),
            }
            for r in self._rbr_wostma_feedba_registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "workflow_state_machine", "entity": "FeedbackPrompt", "rows": rbr_wostma_feedba_rows}, indent=2)

@dataclass
class RubricsWorkflowStateMachineTotalScaleRecord:
    """Finite State Machine Engine record for TotalScale in Rubrics (RBR)."""
    total_scale_id: str
    rubrics_wostma_stage: str = "CALIBRATED"
    band_spread_wostma: float = 26.5
    rbr_wostma_total__tags: List[str] = field(default_factory=lambda: ["RBR", "wostma", "total_scale"])
    rbr_wostma_total__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_total_scale_score_wostma(self, weight: float = 1.79) -> float:
        """Evaluate wostma weighted band_spread score for TotalScale."""
        rbr_wostma_total__raw = (self.band_spread_wostma * weight) + 1.5
        rbr_wostma_total__clamped = max(25.0, min(164.0, rbr_wostma_total__raw))
        return round(rbr_wostma_total__clamped, 4)

    def validate_total_scale_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TotalScale workflow_state_machine invariants and band_spread bounds [25.0, 164.0]."""
        rbr_wostma_total__issues: List[str] = []
        if not self.total_scale_id:
            rbr_wostma_total__issues.append("RBR-wostma-06: missing total_scale_id")
        if self.band_spread_wostma < 25.0 or self.band_spread_wostma > 164.0:
            rbr_wostma_total__issues.append(f"RBR-wostma-06: band_spread={self.band_spread_wostma} outside [25.0, 164.0]")
        if self.rubrics_wostma_stage not in RBR_WORKFLOW_STATE_MACHINE_STATES:
            rbr_wostma_total__issues.append(f"RBR-wostma-06: invalid stage {self.rubrics_wostma_stage}")
        return len(rbr_wostma_total__issues) == 0, rbr_wostma_total__issues


class RubricsWorkflowStateMachineTotalScaleProcessor:
    """Finite State Machine Engine processor for TotalScale within Rubrics (RBR)."""

    RBR_TOTAL_SCALE_LIMIT = 164
    RBR_TOTAL_SCALE_FACTOR = 1.79

    def __init__(self):
        self._rbr_wostma_total__registry: Dict[str, RubricsWorkflowStateMachineTotalScaleRecord] = {}
        self._rbr_wostma_total__audit: List[str] = []

    def upsert_total_scale_wostma(self, rec_id: str, value: float, stage: str = "CALIBRATED") -> RubricsWorkflowStateMachineTotalScaleRecord:
        """Create or update TotalScale record with band_spread in workflow_state_machine."""
        rbr_wostma_total__rec = RubricsWorkflowStateMachineTotalScaleRecord(
            total_scale_id=rec_id,
            rubrics_wostma_stage=stage,
            band_spread_wostma=float(value),
        )
        self._rbr_wostma_total__registry[rec_id] = rbr_wostma_total__rec
        self._rbr_wostma_total__audit.append(f"RBR:wostma:TotalScale:{rec_id}={value:.2f}")
        return rbr_wostma_total__rec

    def smooth_total_scale_series(self, rbr_wostma_total__series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over TotalScale band_spread time series."""
        if not rbr_wostma_total__series:
            return {"entity": "TotalScale", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        rbr_wostma_total__ema = rbr_wostma_total__series[0] * self.RBR_TOTAL_SCALE_FACTOR
        rbr_wostma_total__prev = rbr_wostma_total__ema
        for rbr_wostma_total__pt in rbr_wostma_total__series[1:]:
            rbr_wostma_total__prev = rbr_wostma_total__ema
            rbr_wostma_total__adj = (rbr_wostma_total__pt * self.RBR_TOTAL_SCALE_FACTOR) + 1.5
            rbr_wostma_total__ema = (alpha * rbr_wostma_total__adj) + ((1.0 - alpha) * rbr_wostma_total__ema)
        return {
            "entity": "TotalScale",
            "metric": "band_spread",
            "ema": round(rbr_wostma_total__ema, 4),
            "slope": round(rbr_wostma_total__ema - rbr_wostma_total__prev, 4),
        }

    def filter_total_scale_above_wostma(self, min_band_spread: float = 42.5) -> List[RubricsWorkflowStateMachineTotalScaleRecord]:
        """Return TotalScale records in workflow_state_machine where band_spread_wostma >= threshold."""
        return [r for r in self._rbr_wostma_total__registry.values() if r.band_spread_wostma >= min_band_spread]

    def export_total_scale_snapshot_wostma(self) -> str:
        """Serialize TotalScale workflow_state_machine registry state as JSON snapshot."""
        rbr_wostma_total__rows = [
            {
                "id": r.total_scale_id,
                "stage": r.rubrics_wostma_stage,
                "band_spread": r.band_spread_wostma,
                "score": r.compute_total_scale_score_wostma(),
            }
            for r in self._rbr_wostma_total__registry.values()
        ]
        return json.dumps({"domain": "rubrics", "module": "workflow_state_machine", "entity": "TotalScale", "rows": rbr_wostma_total__rows}, indent=2)
