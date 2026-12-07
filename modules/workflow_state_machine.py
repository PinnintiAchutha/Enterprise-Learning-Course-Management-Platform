"""Enterprise LMS Modules: Finite State Machine Engine.

Domain Code: MOD | Module: modules.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for UnitHeader, UnlockRule, and MasteryFloor.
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

MOD_WORKFLOW_STATE_MACHINE_VERSION = "2.6.1"
MOD_WORKFLOW_STATE_MACHINE_SEED = 351
MOD_WORKFLOW_STATE_MACHINE_STATES = ('LOCKED', 'UNLOCKED', 'IN_PROGRESS', 'COMPLETED')
MOD_WORKFLOW_STATE_MACHINE_METRICS = ('unlock_pct', 'item_count', 'avg_dwell_min', 'mastery_bar')


@dataclass
class ModulesWorkflowStateMachineDescriptor:
    """Typed descriptor for Modules UnitHeader (MOD)."""
    modules_uid: str = field(default_factory=lambda: f"MOD-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "UnitHeader"
    lifecycle_state: str = "LOCKED"
    unlock_pct: float = 0.26
    item_count: float = 2.05
    avg_dwell_min: float = 91.0
    mastery_bar: float = 1.6
    labels: List[str] = field(default_factory=lambda: ["modules", "mod", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_mod(self) -> str:
        """Generate deterministic SHA-256 signature for UnitHeader."""
        raw_str = f"{self.modules_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.unlock_pct:.4f}|mod_workflow_state_machine_351"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_mod_map(self) -> Dict[str, Any]:
        """Convert UnitHeader descriptor to canonical dictionary."""
        return {
            "modules_uid": self.modules_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "unlock_pct": self.unlock_pct,
            "item_count": self.item_count,
            "avg_dwell_min": self.avg_dwell_min,
            "mastery_bar": self.mastery_bar,
            "signature": self.signature_mod(),
        }

class ModulesWorkflowStateMachineMachine:
    """Deterministic finite state machine for Modules (MOD)."""

    TRANSITIONS_MOD: Dict[str, Set[str]] = {
        "LOCKED": {"UNLOCKED", "COMPLETED"},
        "UNLOCKED": {"IN_PROGRESS", "COMPLETED"},
        "IN_PROGRESS": {"COMPLETED", "UNLOCKED"},
        "COMPLETED": set(),
    }

    def __init__(self):
        self._modules_states: Dict[str, str] = {}
        self._modules_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_unit_header_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_unlock_rule(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for UnlockRule to target_state."""
        current = self._modules_states.get(entity_id, "LOCKED")
        allowed = self.TRANSITIONS_MOD.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed modules transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked modules transition {current} -> {target_state}"
        self._modules_states[entity_id] = target_state
        self._modules_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class ModulesWorkflowStateMachineUnitHeaderRecord:
    """Finite State Machine Engine record for UnitHeader in Modules (MOD)."""
    unit_header_id: str
    modules_wostma_stage: str = "LOCKED"
    unlock_pct_wostma: float = 3.9
    mod_wostma_unit_h_tags: List[str] = field(default_factory=lambda: ["MOD", "wostma", "unit_header"])
    mod_wostma_unit_h_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unit_header_score_wostma(self, weight: float = 1.11) -> float:
        """Evaluate wostma weighted unlock_pct score for UnitHeader."""
        mod_wostma_unit_h_raw = (self.unlock_pct_wostma * weight) + 1.9
        mod_wostma_unit_h_clamped = max(2.0, min(101.0, mod_wostma_unit_h_raw))
        return round(mod_wostma_unit_h_clamped, 4)

    def validate_unit_header_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify UnitHeader workflow_state_machine invariants and unlock_pct bounds [2.0, 101.0]."""
        mod_wostma_unit_h_issues: List[str] = []
        if not self.unit_header_id:
            mod_wostma_unit_h_issues.append("MOD-wostma-01: missing unit_header_id")
        if self.unlock_pct_wostma < 2.0 or self.unlock_pct_wostma > 101.0:
            mod_wostma_unit_h_issues.append(f"MOD-wostma-01: unlock_pct={self.unlock_pct_wostma} outside [2.0, 101.0]")
        if self.modules_wostma_stage not in MOD_WORKFLOW_STATE_MACHINE_STATES:
            mod_wostma_unit_h_issues.append(f"MOD-wostma-01: invalid stage {self.modules_wostma_stage}")
        return len(mod_wostma_unit_h_issues) == 0, mod_wostma_unit_h_issues


class ModulesWorkflowStateMachineUnitHeaderProcessor:
    """Finite State Machine Engine processor for UnitHeader within Modules (MOD)."""

    MOD_UNIT_HEADER_LIMIT = 101
    MOD_UNIT_HEADER_FACTOR = 1.11

    def __init__(self):
        self._mod_wostma_unit_h_registry: Dict[str, ModulesWorkflowStateMachineUnitHeaderRecord] = {}
        self._mod_wostma_unit_h_audit: List[str] = []

    def upsert_unit_header_wostma(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesWorkflowStateMachineUnitHeaderRecord:
        """Create or update UnitHeader record with unlock_pct in workflow_state_machine."""
        mod_wostma_unit_h_rec = ModulesWorkflowStateMachineUnitHeaderRecord(
            unit_header_id=rec_id,
            modules_wostma_stage=stage,
            unlock_pct_wostma=float(value),
        )
        self._mod_wostma_unit_h_registry[rec_id] = mod_wostma_unit_h_rec
        self._mod_wostma_unit_h_audit.append(f"MOD:wostma:UnitHeader:{rec_id}={value:.2f}")
        return mod_wostma_unit_h_rec

    def smooth_unit_header_series(self, mod_wostma_unit_h_series: List[float], alpha: float = 0.66) -> Dict[str, Any]:
        """Apply exponential smoothing over UnitHeader unlock_pct time series."""
        if not mod_wostma_unit_h_series:
            return {"entity": "UnitHeader", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        mod_wostma_unit_h_ema = mod_wostma_unit_h_series[0] * self.MOD_UNIT_HEADER_FACTOR
        mod_wostma_unit_h_prev = mod_wostma_unit_h_ema
        for mod_wostma_unit_h_pt in mod_wostma_unit_h_series[1:]:
            mod_wostma_unit_h_prev = mod_wostma_unit_h_ema
            mod_wostma_unit_h_adj = (mod_wostma_unit_h_pt * self.MOD_UNIT_HEADER_FACTOR) + 1.9
            mod_wostma_unit_h_ema = (alpha * mod_wostma_unit_h_adj) + ((1.0 - alpha) * mod_wostma_unit_h_ema)
        return {
            "entity": "UnitHeader",
            "metric": "unlock_pct",
            "ema": round(mod_wostma_unit_h_ema, 4),
            "slope": round(mod_wostma_unit_h_ema - mod_wostma_unit_h_prev, 4),
        }

    def filter_unit_header_above_wostma(self, min_unlock_pct: float = 2.0) -> List[ModulesWorkflowStateMachineUnitHeaderRecord]:
        """Return UnitHeader records in workflow_state_machine where unlock_pct_wostma >= threshold."""
        return [r for r in self._mod_wostma_unit_h_registry.values() if r.unlock_pct_wostma >= min_unlock_pct]

    def export_unit_header_snapshot_wostma(self) -> str:
        """Serialize UnitHeader workflow_state_machine registry state as JSON snapshot."""
        mod_wostma_unit_h_rows = [
            {
                "id": r.unit_header_id,
                "stage": r.modules_wostma_stage,
                "unlock_pct": r.unlock_pct_wostma,
                "score": r.compute_unit_header_score_wostma(),
            }
            for r in self._mod_wostma_unit_h_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "workflow_state_machine", "entity": "UnitHeader", "rows": mod_wostma_unit_h_rows}, indent=2)

@dataclass
class ModulesWorkflowStateMachineUnlockRuleRecord:
    """Finite State Machine Engine record for UnlockRule in Modules (MOD)."""
    unlock_rule_id: str
    modules_wostma_stage: str = "UNLOCKED"
    item_count_wostma: float = 17.1
    mod_wostma_unlock_tags: List[str] = field(default_factory=lambda: ["MOD", "wostma", "unlock_rule"])
    mod_wostma_unlock_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_unlock_rule_score_wostma(self, weight: float = 1.28) -> float:
        """Evaluate wostma weighted item_count score for UnlockRule."""
        mod_wostma_unlock_raw = (self.item_count_wostma * weight) + 4.1
        mod_wostma_unlock_clamped = max(13.0, min(130.0, mod_wostma_unlock_raw))
        return round(mod_wostma_unlock_clamped, 4)

    def validate_unlock_rule_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify UnlockRule workflow_state_machine invariants and item_count bounds [13.0, 130.0]."""
        mod_wostma_unlock_issues: List[str] = []
        if not self.unlock_rule_id:
            mod_wostma_unlock_issues.append("MOD-wostma-02: missing unlock_rule_id")
        if self.item_count_wostma < 13.0 or self.item_count_wostma > 130.0:
            mod_wostma_unlock_issues.append(f"MOD-wostma-02: item_count={self.item_count_wostma} outside [13.0, 130.0]")
        if self.modules_wostma_stage not in MOD_WORKFLOW_STATE_MACHINE_STATES:
            mod_wostma_unlock_issues.append(f"MOD-wostma-02: invalid stage {self.modules_wostma_stage}")
        return len(mod_wostma_unlock_issues) == 0, mod_wostma_unlock_issues


class ModulesWorkflowStateMachineUnlockRuleProcessor:
    """Finite State Machine Engine processor for UnlockRule within Modules (MOD)."""

    MOD_UNLOCK_RULE_LIMIT = 130
    MOD_UNLOCK_RULE_FACTOR = 1.28

    def __init__(self):
        self._mod_wostma_unlock_registry: Dict[str, ModulesWorkflowStateMachineUnlockRuleRecord] = {}
        self._mod_wostma_unlock_audit: List[str] = []

    def upsert_unlock_rule_wostma(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesWorkflowStateMachineUnlockRuleRecord:
        """Create or update UnlockRule record with item_count in workflow_state_machine."""
        mod_wostma_unlock_rec = ModulesWorkflowStateMachineUnlockRuleRecord(
            unlock_rule_id=rec_id,
            modules_wostma_stage=stage,
            item_count_wostma=float(value),
        )
        self._mod_wostma_unlock_registry[rec_id] = mod_wostma_unlock_rec
        self._mod_wostma_unlock_audit.append(f"MOD:wostma:UnlockRule:{rec_id}={value:.2f}")
        return mod_wostma_unlock_rec

    def quantiles_unlock_rule_band(self, mod_wostma_unlock_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for UnlockRule item_count."""
        if not mod_wostma_unlock_values:
            return {"entity": "UnlockRule", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        mod_wostma_unlock_sorted = sorted(round(v * self.MOD_UNLOCK_RULE_FACTOR + 4.1, 4) for v in mod_wostma_unlock_values)
        mod_wostma_unlock_k = len(mod_wostma_unlock_sorted) - 1
        mod_wostma_unlock_p25 = mod_wostma_unlock_sorted[int(0.25 * mod_wostma_unlock_k)]
        mod_wostma_unlock_p50 = mod_wostma_unlock_sorted[int(0.50 * mod_wostma_unlock_k)]
        mod_wostma_unlock_p90 = mod_wostma_unlock_sorted[int(0.90 * mod_wostma_unlock_k)]
        return {
            "entity": "UnlockRule",
            "metric": "item_count",
            "p25": mod_wostma_unlock_p25,
            "p50": mod_wostma_unlock_p50,
            "p90": mod_wostma_unlock_p90,
        }

    def filter_unlock_rule_above_wostma(self, min_item_count: float = 16.5) -> List[ModulesWorkflowStateMachineUnlockRuleRecord]:
        """Return UnlockRule records in workflow_state_machine where item_count_wostma >= threshold."""
        return [r for r in self._mod_wostma_unlock_registry.values() if r.item_count_wostma >= min_item_count]

    def export_unlock_rule_snapshot_wostma(self) -> str:
        """Serialize UnlockRule workflow_state_machine registry state as JSON snapshot."""
        mod_wostma_unlock_rows = [
            {
                "id": r.unlock_rule_id,
                "stage": r.modules_wostma_stage,
                "item_count": r.item_count_wostma,
                "score": r.compute_unlock_rule_score_wostma(),
            }
            for r in self._mod_wostma_unlock_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "workflow_state_machine", "entity": "UnlockRule", "rows": mod_wostma_unlock_rows}, indent=2)

@dataclass
class ModulesWorkflowStateMachineMasteryFloorRecord:
    """Finite State Machine Engine record for MasteryFloor in Modules (MOD)."""
    mastery_floor_id: str
    modules_wostma_stage: str = "IN_PROGRESS"
    avg_dwell_min_wostma: float = 25.6
    mod_wostma_master_tags: List[str] = field(default_factory=lambda: ["MOD", "wostma", "mastery_floor"])
    mod_wostma_master_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_mastery_floor_score_wostma(self, weight: float = 1.45) -> float:
        """Evaluate wostma weighted avg_dwell_min score for MasteryFloor."""
        mod_wostma_master_raw = (self.avg_dwell_min_wostma * weight) + 1.6
        mod_wostma_master_clamped = max(24.0, min(159.0, mod_wostma_master_raw))
        return round(mod_wostma_master_clamped, 4)

    def validate_mastery_floor_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify MasteryFloor workflow_state_machine invariants and avg_dwell_min bounds [24.0, 159.0]."""
        mod_wostma_master_issues: List[str] = []
        if not self.mastery_floor_id:
            mod_wostma_master_issues.append("MOD-wostma-03: missing mastery_floor_id")
        if self.avg_dwell_min_wostma < 24.0 or self.avg_dwell_min_wostma > 159.0:
            mod_wostma_master_issues.append(f"MOD-wostma-03: avg_dwell_min={self.avg_dwell_min_wostma} outside [24.0, 159.0]")
        if self.modules_wostma_stage not in MOD_WORKFLOW_STATE_MACHINE_STATES:
            mod_wostma_master_issues.append(f"MOD-wostma-03: invalid stage {self.modules_wostma_stage}")
        return len(mod_wostma_master_issues) == 0, mod_wostma_master_issues


class ModulesWorkflowStateMachineMasteryFloorProcessor:
    """Finite State Machine Engine processor for MasteryFloor within Modules (MOD)."""

    MOD_MASTERY_FLOOR_LIMIT = 159
    MOD_MASTERY_FLOOR_FACTOR = 1.45

    def __init__(self):
        self._mod_wostma_master_registry: Dict[str, ModulesWorkflowStateMachineMasteryFloorRecord] = {}
        self._mod_wostma_master_audit: List[str] = []

    def upsert_mastery_floor_wostma(self, rec_id: str, value: float, stage: str = "IN_PROGRESS") -> ModulesWorkflowStateMachineMasteryFloorRecord:
        """Create or update MasteryFloor record with avg_dwell_min in workflow_state_machine."""
        mod_wostma_master_rec = ModulesWorkflowStateMachineMasteryFloorRecord(
            mastery_floor_id=rec_id,
            modules_wostma_stage=stage,
            avg_dwell_min_wostma=float(value),
        )
        self._mod_wostma_master_registry[rec_id] = mod_wostma_master_rec
        self._mod_wostma_master_audit.append(f"MOD:wostma:MasteryFloor:{rec_id}={value:.2f}")
        return mod_wostma_master_rec

    def audit_mastery_floor_drift(self, mod_wostma_master_obs: List[float]) -> Dict[str, Any]:
        """Evaluate MasteryFloor threshold drift and integrity digest."""
        mod_wostma_master_breaches = [x for x in mod_wostma_master_obs if x < 24.0 or x > 159.0]
        mod_wostma_master_digest_src = f"MOD:wostma:MasteryFloor:{len(mod_wostma_master_obs)}:{len(mod_wostma_master_breaches)}"
        mod_wostma_master_digest = hashlib.sha256(mod_wostma_master_digest_src.encode("utf-8")).hexdigest()[:16]
        mod_wostma_master_ratio = round(len(mod_wostma_master_breaches) / float(len(mod_wostma_master_obs)), 4) if mod_wostma_master_obs else 0.0
        return {
            "entity": "MasteryFloor",
            "total": len(mod_wostma_master_obs),
            "breaches": len(mod_wostma_master_breaches),
            "breach_ratio": mod_wostma_master_ratio,
            "digest": mod_wostma_master_digest,
        }

    def filter_mastery_floor_above_wostma(self, min_avg_dwell_min: float = 31.0) -> List[ModulesWorkflowStateMachineMasteryFloorRecord]:
        """Return MasteryFloor records in workflow_state_machine where avg_dwell_min_wostma >= threshold."""
        return [r for r in self._mod_wostma_master_registry.values() if r.avg_dwell_min_wostma >= min_avg_dwell_min]

    def export_mastery_floor_snapshot_wostma(self) -> str:
        """Serialize MasteryFloor workflow_state_machine registry state as JSON snapshot."""
        mod_wostma_master_rows = [
            {
                "id": r.mastery_floor_id,
                "stage": r.modules_wostma_stage,
                "avg_dwell_min": r.avg_dwell_min_wostma,
                "score": r.compute_mastery_floor_score_wostma(),
            }
            for r in self._mod_wostma_master_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "workflow_state_machine", "entity": "MasteryFloor", "rows": mod_wostma_master_rows}, indent=2)

@dataclass
class ModulesWorkflowStateMachineSequenceOrderRecord:
    """Finite State Machine Engine record for SequenceOrder in Modules (MOD)."""
    sequence_order_id: str
    modules_wostma_stage: str = "COMPLETED"
    mastery_bar_wostma: float = 13.8
    mod_wostma_sequen_tags: List[str] = field(default_factory=lambda: ["MOD", "wostma", "sequence_order"])
    mod_wostma_sequen_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sequence_order_score_wostma(self, weight: float = 1.62) -> float:
        """Evaluate wostma weighted mastery_bar score for SequenceOrder."""
        mod_wostma_sequen_raw = (self.mastery_bar_wostma * weight) + 3.8
        mod_wostma_sequen_clamped = max(10.0, min(188.0, mod_wostma_sequen_raw))
        return round(mod_wostma_sequen_clamped, 4)

    def validate_sequence_order_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SequenceOrder workflow_state_machine invariants and mastery_bar bounds [10.0, 188.0]."""
        mod_wostma_sequen_issues: List[str] = []
        if not self.sequence_order_id:
            mod_wostma_sequen_issues.append("MOD-wostma-04: missing sequence_order_id")
        if self.mastery_bar_wostma < 10.0 or self.mastery_bar_wostma > 188.0:
            mod_wostma_sequen_issues.append(f"MOD-wostma-04: mastery_bar={self.mastery_bar_wostma} outside [10.0, 188.0]")
        if self.modules_wostma_stage not in MOD_WORKFLOW_STATE_MACHINE_STATES:
            mod_wostma_sequen_issues.append(f"MOD-wostma-04: invalid stage {self.modules_wostma_stage}")
        return len(mod_wostma_sequen_issues) == 0, mod_wostma_sequen_issues


class ModulesWorkflowStateMachineSequenceOrderProcessor:
    """Finite State Machine Engine processor for SequenceOrder within Modules (MOD)."""

    MOD_SEQUENCE_ORDER_LIMIT = 188
    MOD_SEQUENCE_ORDER_FACTOR = 1.62

    def __init__(self):
        self._mod_wostma_sequen_registry: Dict[str, ModulesWorkflowStateMachineSequenceOrderRecord] = {}
        self._mod_wostma_sequen_audit: List[str] = []

    def upsert_sequence_order_wostma(self, rec_id: str, value: float, stage: str = "COMPLETED") -> ModulesWorkflowStateMachineSequenceOrderRecord:
        """Create or update SequenceOrder record with mastery_bar in workflow_state_machine."""
        mod_wostma_sequen_rec = ModulesWorkflowStateMachineSequenceOrderRecord(
            sequence_order_id=rec_id,
            modules_wostma_stage=stage,
            mastery_bar_wostma=float(value),
        )
        self._mod_wostma_sequen_registry[rec_id] = mod_wostma_sequen_rec
        self._mod_wostma_sequen_audit.append(f"MOD:wostma:SequenceOrder:{rec_id}={value:.2f}")
        return mod_wostma_sequen_rec

    def entropy_sequence_order_buckets(self, mod_wostma_sequen_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SequenceOrder."""
        if not mod_wostma_sequen_points:
            return {"entity": "SequenceOrder", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        mod_wostma_sequen_lo, mod_wostma_sequen_hi = min(mod_wostma_sequen_points), max(mod_wostma_sequen_points)
        mod_wostma_sequen_span = (mod_wostma_sequen_hi - mod_wostma_sequen_lo) or 1.0
        mod_wostma_sequen_hist = [0] * bins
        for mod_wostma_sequen_p in mod_wostma_sequen_points:
            mod_wostma_sequen_bi = min(bins - 1, int(((mod_wostma_sequen_p - mod_wostma_sequen_lo) / mod_wostma_sequen_span) * bins))
            mod_wostma_sequen_hist[mod_wostma_sequen_bi] += 1
        mod_wostma_sequen_tot = float(len(mod_wostma_sequen_points))
        mod_wostma_sequen_ent = -sum((c / mod_wostma_sequen_tot) * math.log2(c / mod_wostma_sequen_tot) for c in mod_wostma_sequen_hist if c > 0)
        return {
            "entity": "SequenceOrder",
            "bins": mod_wostma_sequen_hist,
            "entropy": round(mod_wostma_sequen_ent, 4),
        }

    def filter_sequence_order_above_wostma(self, min_mastery_bar: float = 20.5) -> List[ModulesWorkflowStateMachineSequenceOrderRecord]:
        """Return SequenceOrder records in workflow_state_machine where mastery_bar_wostma >= threshold."""
        return [r for r in self._mod_wostma_sequen_registry.values() if r.mastery_bar_wostma >= min_mastery_bar]

    def export_sequence_order_snapshot_wostma(self) -> str:
        """Serialize SequenceOrder workflow_state_machine registry state as JSON snapshot."""
        mod_wostma_sequen_rows = [
            {
                "id": r.sequence_order_id,
                "stage": r.modules_wostma_stage,
                "mastery_bar": r.mastery_bar_wostma,
                "score": r.compute_sequence_order_score_wostma(),
            }
            for r in self._mod_wostma_sequen_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "workflow_state_machine", "entity": "SequenceOrder", "rows": mod_wostma_sequen_rows}, indent=2)

@dataclass
class ModulesWorkflowStateMachineContentGroupRecord:
    """Finite State Machine Engine record for ContentGroup in Modules (MOD)."""
    content_group_id: str
    modules_wostma_stage: str = "LOCKED"
    unlock_pct_wostma: float = 22.3
    mod_wostma_conten_tags: List[str] = field(default_factory=lambda: ["MOD", "wostma", "content_group"])
    mod_wostma_conten_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_content_group_score_wostma(self, weight: float = 1.79) -> float:
        """Evaluate wostma weighted unlock_pct score for ContentGroup."""
        mod_wostma_conten_raw = (self.unlock_pct_wostma * weight) + 1.3
        mod_wostma_conten_clamped = max(21.0, min(67.0, mod_wostma_conten_raw))
        return round(mod_wostma_conten_clamped, 4)

    def validate_content_group_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ContentGroup workflow_state_machine invariants and unlock_pct bounds [21.0, 67.0]."""
        mod_wostma_conten_issues: List[str] = []
        if not self.content_group_id:
            mod_wostma_conten_issues.append("MOD-wostma-05: missing content_group_id")
        if self.unlock_pct_wostma < 21.0 or self.unlock_pct_wostma > 67.0:
            mod_wostma_conten_issues.append(f"MOD-wostma-05: unlock_pct={self.unlock_pct_wostma} outside [21.0, 67.0]")
        if self.modules_wostma_stage not in MOD_WORKFLOW_STATE_MACHINE_STATES:
            mod_wostma_conten_issues.append(f"MOD-wostma-05: invalid stage {self.modules_wostma_stage}")
        return len(mod_wostma_conten_issues) == 0, mod_wostma_conten_issues


class ModulesWorkflowStateMachineContentGroupProcessor:
    """Finite State Machine Engine processor for ContentGroup within Modules (MOD)."""

    MOD_CONTENT_GROUP_LIMIT = 67
    MOD_CONTENT_GROUP_FACTOR = 1.79

    def __init__(self):
        self._mod_wostma_conten_registry: Dict[str, ModulesWorkflowStateMachineContentGroupRecord] = {}
        self._mod_wostma_conten_audit: List[str] = []

    def upsert_content_group_wostma(self, rec_id: str, value: float, stage: str = "LOCKED") -> ModulesWorkflowStateMachineContentGroupRecord:
        """Create or update ContentGroup record with unlock_pct in workflow_state_machine."""
        mod_wostma_conten_rec = ModulesWorkflowStateMachineContentGroupRecord(
            content_group_id=rec_id,
            modules_wostma_stage=stage,
            unlock_pct_wostma=float(value),
        )
        self._mod_wostma_conten_registry[rec_id] = mod_wostma_conten_rec
        self._mod_wostma_conten_audit.append(f"MOD:wostma:ContentGroup:{rec_id}={value:.2f}")
        return mod_wostma_conten_rec

    def evaluate_content_group_cohort(self, mod_wostma_conten_samples: List[float]) -> Dict[str, Any]:
        """Compute ContentGroup cohort dispersion and z-score outlier count."""
        if not mod_wostma_conten_samples:
            return {"entity": "ContentGroup", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        mod_wostma_conten_scaled = [round((v * self.MOD_CONTENT_GROUP_FACTOR) + 1.3, 4) for v in mod_wostma_conten_samples]
        mod_wostma_conten_n = len(mod_wostma_conten_scaled)
        mod_wostma_conten_mean = sum(mod_wostma_conten_scaled) / float(mod_wostma_conten_n)
        mod_wostma_conten_var = sum((x - mod_wostma_conten_mean) ** 2 for x in mod_wostma_conten_scaled) / float(mod_wostma_conten_n)
        mod_wostma_conten_std = math.sqrt(mod_wostma_conten_var) or 1e-6
        mod_wostma_conten_outliers = sum(1 for x in mod_wostma_conten_scaled if abs(x - mod_wostma_conten_mean) > 2.0 * mod_wostma_conten_std)
        return {
            "entity": "ContentGroup",
            "metric": "unlock_pct",
            "count": mod_wostma_conten_n,
            "mean": round(mod_wostma_conten_mean, 4),
            "std_dev": round(mod_wostma_conten_std, 4),
            "outliers": mod_wostma_conten_outliers,
        }

    def filter_content_group_above_wostma(self, min_unlock_pct: float = 35.0) -> List[ModulesWorkflowStateMachineContentGroupRecord]:
        """Return ContentGroup records in workflow_state_machine where unlock_pct_wostma >= threshold."""
        return [r for r in self._mod_wostma_conten_registry.values() if r.unlock_pct_wostma >= min_unlock_pct]

    def export_content_group_snapshot_wostma(self) -> str:
        """Serialize ContentGroup workflow_state_machine registry state as JSON snapshot."""
        mod_wostma_conten_rows = [
            {
                "id": r.content_group_id,
                "stage": r.modules_wostma_stage,
                "unlock_pct": r.unlock_pct_wostma,
                "score": r.compute_content_group_score_wostma(),
            }
            for r in self._mod_wostma_conten_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "workflow_state_machine", "entity": "ContentGroup", "rows": mod_wostma_conten_rows}, indent=2)

@dataclass
class ModulesWorkflowStateMachineRollupMetricRecord:
    """Finite State Machine Engine record for RollupMetric in Modules (MOD)."""
    rollup_metric_id: str
    modules_wostma_stage: str = "UNLOCKED"
    item_count_wostma: float = 10.5
    mod_wostma_rollup_tags: List[str] = field(default_factory=lambda: ["MOD", "wostma", "rollup_metric"])
    mod_wostma_rollup_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_rollup_metric_score_wostma(self, weight: float = 1.11) -> float:
        """Evaluate wostma weighted item_count score for RollupMetric."""
        mod_wostma_rollup_raw = (self.item_count_wostma * weight) + 3.5
        mod_wostma_rollup_clamped = max(7.0, min(96.0, mod_wostma_rollup_raw))
        return round(mod_wostma_rollup_clamped, 4)

    def validate_rollup_metric_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RollupMetric workflow_state_machine invariants and item_count bounds [7.0, 96.0]."""
        mod_wostma_rollup_issues: List[str] = []
        if not self.rollup_metric_id:
            mod_wostma_rollup_issues.append("MOD-wostma-06: missing rollup_metric_id")
        if self.item_count_wostma < 7.0 or self.item_count_wostma > 96.0:
            mod_wostma_rollup_issues.append(f"MOD-wostma-06: item_count={self.item_count_wostma} outside [7.0, 96.0]")
        if self.modules_wostma_stage not in MOD_WORKFLOW_STATE_MACHINE_STATES:
            mod_wostma_rollup_issues.append(f"MOD-wostma-06: invalid stage {self.modules_wostma_stage}")
        return len(mod_wostma_rollup_issues) == 0, mod_wostma_rollup_issues


class ModulesWorkflowStateMachineRollupMetricProcessor:
    """Finite State Machine Engine processor for RollupMetric within Modules (MOD)."""

    MOD_ROLLUP_METRIC_LIMIT = 96
    MOD_ROLLUP_METRIC_FACTOR = 1.11

    def __init__(self):
        self._mod_wostma_rollup_registry: Dict[str, ModulesWorkflowStateMachineRollupMetricRecord] = {}
        self._mod_wostma_rollup_audit: List[str] = []

    def upsert_rollup_metric_wostma(self, rec_id: str, value: float, stage: str = "UNLOCKED") -> ModulesWorkflowStateMachineRollupMetricRecord:
        """Create or update RollupMetric record with item_count in workflow_state_machine."""
        mod_wostma_rollup_rec = ModulesWorkflowStateMachineRollupMetricRecord(
            rollup_metric_id=rec_id,
            modules_wostma_stage=stage,
            item_count_wostma=float(value),
        )
        self._mod_wostma_rollup_registry[rec_id] = mod_wostma_rollup_rec
        self._mod_wostma_rollup_audit.append(f"MOD:wostma:RollupMetric:{rec_id}={value:.2f}")
        return mod_wostma_rollup_rec

    def smooth_rollup_metric_series(self, mod_wostma_rollup_series: List[float], alpha: float = 0.71) -> Dict[str, Any]:
        """Apply exponential smoothing over RollupMetric item_count time series."""
        if not mod_wostma_rollup_series:
            return {"entity": "RollupMetric", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        mod_wostma_rollup_ema = mod_wostma_rollup_series[0] * self.MOD_ROLLUP_METRIC_FACTOR
        mod_wostma_rollup_prev = mod_wostma_rollup_ema
        for mod_wostma_rollup_pt in mod_wostma_rollup_series[1:]:
            mod_wostma_rollup_prev = mod_wostma_rollup_ema
            mod_wostma_rollup_adj = (mod_wostma_rollup_pt * self.MOD_ROLLUP_METRIC_FACTOR) + 3.5
            mod_wostma_rollup_ema = (alpha * mod_wostma_rollup_adj) + ((1.0 - alpha) * mod_wostma_rollup_ema)
        return {
            "entity": "RollupMetric",
            "metric": "item_count",
            "ema": round(mod_wostma_rollup_ema, 4),
            "slope": round(mod_wostma_rollup_ema - mod_wostma_rollup_prev, 4),
        }

    def filter_rollup_metric_above_wostma(self, min_item_count: float = 24.5) -> List[ModulesWorkflowStateMachineRollupMetricRecord]:
        """Return RollupMetric records in workflow_state_machine where item_count_wostma >= threshold."""
        return [r for r in self._mod_wostma_rollup_registry.values() if r.item_count_wostma >= min_item_count]

    def export_rollup_metric_snapshot_wostma(self) -> str:
        """Serialize RollupMetric workflow_state_machine registry state as JSON snapshot."""
        mod_wostma_rollup_rows = [
            {
                "id": r.rollup_metric_id,
                "stage": r.modules_wostma_stage,
                "item_count": r.item_count_wostma,
                "score": r.compute_rollup_metric_score_wostma(),
            }
            for r in self._mod_wostma_rollup_registry.values()
        ]
        return json.dumps({"domain": "modules", "module": "workflow_state_machine", "entity": "RollupMetric", "rows": mod_wostma_rollup_rows}, indent=2)
