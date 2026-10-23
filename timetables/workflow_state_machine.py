"""Enterprise LMS Timetables: Finite State Machine Engine.

Domain Code: TMT | Module: timetables.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_WORKFLOW_STATE_MACHINE_VERSION = "2.6.1"
TMT_WORKFLOW_STATE_MACHINE_SEED = 461
TMT_WORKFLOW_STATE_MACHINE_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_WORKFLOW_STATE_MACHINE_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesWorkflowStateMachineDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.36
    room_util_pct: float = 1.55
    backtrack_ops: float = 21.0
    slack_min: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_workflow_state_machine_461"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_tmt_map(self) -> Dict[str, Any]:
        """Convert CspVariable descriptor to canonical dictionary."""
        return {
            "timetables_uid": self.timetables_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "clash_count": self.clash_count,
            "room_util_pct": self.room_util_pct,
            "backtrack_ops": self.backtrack_ops,
            "slack_min": self.slack_min,
            "signature": self.signature_tmt(),
        }

class TimetablesWorkflowStateMachineMachine:
    """Deterministic finite state machine for Timetables (TMT)."""

    TRANSITIONS_TMT: Dict[str, Set[str]] = {
        "UNBOUND": {"ASSIGNED", "PUBLISHED"},
        "ASSIGNED": {"SOLVED", "PUBLISHED"},
        "SOLVED": {"PUBLISHED", "ASSIGNED"},
        "PUBLISHED": set(),
    }

    def __init__(self):
        self._timetables_states: Dict[str, str] = {}
        self._timetables_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_csp_variable_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_room_capacity(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for RoomCapacity to target_state."""
        current = self._timetables_states.get(entity_id, "UNBOUND")
        allowed = self.TRANSITIONS_TMT.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed timetables transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked timetables transition {current} -> {target_state}"
        self._timetables_states[entity_id] = target_state
        self._timetables_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class TimetablesWorkflowStateMachineCspVariableRecord:
    """Finite State Machine Engine record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_wostma_stage: str = "UNBOUND"
    clash_count_wostma: float = 14.0
    tmt_wostma_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "wostma", "csp_variable"])
    tmt_wostma_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_wostma(self, weight: float = 1.36) -> float:
        """Evaluate wostma weighted clash_count score for CspVariable."""
        tmt_wostma_csp_va_raw = (self.clash_count_wostma * weight) + 2.0
        tmt_wostma_csp_va_clamped = max(12.0, min(61.0, tmt_wostma_csp_va_raw))
        return round(tmt_wostma_csp_va_clamped, 4)

    def validate_csp_variable_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable workflow_state_machine invariants and clash_count bounds [12.0, 61.0]."""
        tmt_wostma_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_wostma_csp_va_issues.append("TMT-wostma-01: missing csp_variable_id")
        if self.clash_count_wostma < 12.0 or self.clash_count_wostma > 61.0:
            tmt_wostma_csp_va_issues.append(f"TMT-wostma-01: clash_count={self.clash_count_wostma} outside [12.0, 61.0]")
        if self.timetables_wostma_stage not in TMT_WORKFLOW_STATE_MACHINE_STATES:
            tmt_wostma_csp_va_issues.append(f"TMT-wostma-01: invalid stage {self.timetables_wostma_stage}")
        return len(tmt_wostma_csp_va_issues) == 0, tmt_wostma_csp_va_issues


class TimetablesWorkflowStateMachineCspVariableProcessor:
    """Finite State Machine Engine processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 61
    TMT_CSP_VARIABLE_FACTOR = 1.36

    def __init__(self):
        self._tmt_wostma_csp_va_registry: Dict[str, TimetablesWorkflowStateMachineCspVariableRecord] = {}
        self._tmt_wostma_csp_va_audit: List[str] = []

    def upsert_csp_variable_wostma(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesWorkflowStateMachineCspVariableRecord:
        """Create or update CspVariable record with clash_count in workflow_state_machine."""
        tmt_wostma_csp_va_rec = TimetablesWorkflowStateMachineCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_wostma_stage=stage,
            clash_count_wostma=float(value),
        )
        self._tmt_wostma_csp_va_registry[rec_id] = tmt_wostma_csp_va_rec
        self._tmt_wostma_csp_va_audit.append(f"TMT:wostma:CspVariable:{rec_id}={value:.2f}")
        return tmt_wostma_csp_va_rec

    def smooth_csp_variable_series(self, tmt_wostma_csp_va_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over CspVariable clash_count time series."""
        if not tmt_wostma_csp_va_series:
            return {"entity": "CspVariable", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        tmt_wostma_csp_va_ema = tmt_wostma_csp_va_series[0] * self.TMT_CSP_VARIABLE_FACTOR
        tmt_wostma_csp_va_prev = tmt_wostma_csp_va_ema
        for tmt_wostma_csp_va_pt in tmt_wostma_csp_va_series[1:]:
            tmt_wostma_csp_va_prev = tmt_wostma_csp_va_ema
            tmt_wostma_csp_va_adj = (tmt_wostma_csp_va_pt * self.TMT_CSP_VARIABLE_FACTOR) + 2.0
            tmt_wostma_csp_va_ema = (alpha * tmt_wostma_csp_va_adj) + ((1.0 - alpha) * tmt_wostma_csp_va_ema)
        return {
            "entity": "CspVariable",
            "metric": "clash_count",
            "ema": round(tmt_wostma_csp_va_ema, 4),
            "slope": round(tmt_wostma_csp_va_ema - tmt_wostma_csp_va_prev, 4),
        }

    def filter_csp_variable_above_wostma(self, min_clash_count: float = 12.0) -> List[TimetablesWorkflowStateMachineCspVariableRecord]:
        """Return CspVariable records in workflow_state_machine where clash_count_wostma >= threshold."""
        return [r for r in self._tmt_wostma_csp_va_registry.values() if r.clash_count_wostma >= min_clash_count]

    def export_csp_variable_snapshot_wostma(self) -> str:
        """Serialize CspVariable workflow_state_machine registry state as JSON snapshot."""
        tmt_wostma_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_wostma_stage,
                "clash_count": r.clash_count_wostma,
                "score": r.compute_csp_variable_score_wostma(),
            }
            for r in self._tmt_wostma_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "workflow_state_machine", "entity": "CspVariable", "rows": tmt_wostma_csp_va_rows}, indent=2)

@dataclass
class TimetablesWorkflowStateMachineRoomCapacityRecord:
    """Finite State Machine Engine record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_wostma_stage: str = "ASSIGNED"
    room_util_pct_wostma: float = 24.1
    tmt_wostma_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "wostma", "room_capacity"])
    tmt_wostma_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_wostma(self, weight: float = 1.53) -> float:
        """Evaluate wostma weighted room_util_pct score for RoomCapacity."""
        tmt_wostma_room_c_raw = (self.room_util_pct_wostma * weight) + 1.1
        tmt_wostma_room_c_clamped = max(23.0, min(90.0, tmt_wostma_room_c_raw))
        return round(tmt_wostma_room_c_clamped, 4)

    def validate_room_capacity_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity workflow_state_machine invariants and room_util_pct bounds [23.0, 90.0]."""
        tmt_wostma_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_wostma_room_c_issues.append("TMT-wostma-02: missing room_capacity_id")
        if self.room_util_pct_wostma < 23.0 or self.room_util_pct_wostma > 90.0:
            tmt_wostma_room_c_issues.append(f"TMT-wostma-02: room_util_pct={self.room_util_pct_wostma} outside [23.0, 90.0]")
        if self.timetables_wostma_stage not in TMT_WORKFLOW_STATE_MACHINE_STATES:
            tmt_wostma_room_c_issues.append(f"TMT-wostma-02: invalid stage {self.timetables_wostma_stage}")
        return len(tmt_wostma_room_c_issues) == 0, tmt_wostma_room_c_issues


class TimetablesWorkflowStateMachineRoomCapacityProcessor:
    """Finite State Machine Engine processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 90
    TMT_ROOM_CAPACITY_FACTOR = 1.53

    def __init__(self):
        self._tmt_wostma_room_c_registry: Dict[str, TimetablesWorkflowStateMachineRoomCapacityRecord] = {}
        self._tmt_wostma_room_c_audit: List[str] = []

    def upsert_room_capacity_wostma(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesWorkflowStateMachineRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in workflow_state_machine."""
        tmt_wostma_room_c_rec = TimetablesWorkflowStateMachineRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_wostma_stage=stage,
            room_util_pct_wostma=float(value),
        )
        self._tmt_wostma_room_c_registry[rec_id] = tmt_wostma_room_c_rec
        self._tmt_wostma_room_c_audit.append(f"TMT:wostma:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_wostma_room_c_rec

    def quantiles_room_capacity_band(self, tmt_wostma_room_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoomCapacity room_util_pct."""
        if not tmt_wostma_room_c_values:
            return {"entity": "RoomCapacity", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_wostma_room_c_sorted = sorted(round(v * self.TMT_ROOM_CAPACITY_FACTOR + 1.1, 4) for v in tmt_wostma_room_c_values)
        tmt_wostma_room_c_k = len(tmt_wostma_room_c_sorted) - 1
        tmt_wostma_room_c_p25 = tmt_wostma_room_c_sorted[int(0.25 * tmt_wostma_room_c_k)]
        tmt_wostma_room_c_p50 = tmt_wostma_room_c_sorted[int(0.50 * tmt_wostma_room_c_k)]
        tmt_wostma_room_c_p90 = tmt_wostma_room_c_sorted[int(0.90 * tmt_wostma_room_c_k)]
        return {
            "entity": "RoomCapacity",
            "metric": "room_util_pct",
            "p25": tmt_wostma_room_c_p25,
            "p50": tmt_wostma_room_c_p50,
            "p90": tmt_wostma_room_c_p90,
        }

    def filter_room_capacity_above_wostma(self, min_room_util_pct: float = 26.5) -> List[TimetablesWorkflowStateMachineRoomCapacityRecord]:
        """Return RoomCapacity records in workflow_state_machine where room_util_pct_wostma >= threshold."""
        return [r for r in self._tmt_wostma_room_c_registry.values() if r.room_util_pct_wostma >= min_room_util_pct]

    def export_room_capacity_snapshot_wostma(self) -> str:
        """Serialize RoomCapacity workflow_state_machine registry state as JSON snapshot."""
        tmt_wostma_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_wostma_stage,
                "room_util_pct": r.room_util_pct_wostma,
                "score": r.compute_room_capacity_score_wostma(),
            }
            for r in self._tmt_wostma_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "workflow_state_machine", "entity": "RoomCapacity", "rows": tmt_wostma_room_c_rows}, indent=2)

@dataclass
class TimetablesWorkflowStateMachineClashEdgeRecord:
    """Finite State Machine Engine record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_wostma_stage: str = "SOLVED"
    backtrack_ops_wostma: float = 9.2
    tmt_wostma_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "wostma", "clash_edge"])
    tmt_wostma_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_wostma(self, weight: float = 1.7) -> float:
        """Evaluate wostma weighted backtrack_ops score for ClashEdge."""
        tmt_wostma_clash__raw = (self.backtrack_ops_wostma * weight) + 0.2
        tmt_wostma_clash__clamped = max(9.0, min(119.0, tmt_wostma_clash__raw))
        return round(tmt_wostma_clash__clamped, 4)

    def validate_clash_edge_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge workflow_state_machine invariants and backtrack_ops bounds [9.0, 119.0]."""
        tmt_wostma_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_wostma_clash__issues.append("TMT-wostma-03: missing clash_edge_id")
        if self.backtrack_ops_wostma < 9.0 or self.backtrack_ops_wostma > 119.0:
            tmt_wostma_clash__issues.append(f"TMT-wostma-03: backtrack_ops={self.backtrack_ops_wostma} outside [9.0, 119.0]")
        if self.timetables_wostma_stage not in TMT_WORKFLOW_STATE_MACHINE_STATES:
            tmt_wostma_clash__issues.append(f"TMT-wostma-03: invalid stage {self.timetables_wostma_stage}")
        return len(tmt_wostma_clash__issues) == 0, tmt_wostma_clash__issues


class TimetablesWorkflowStateMachineClashEdgeProcessor:
    """Finite State Machine Engine processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 119
    TMT_CLASH_EDGE_FACTOR = 1.7

    def __init__(self):
        self._tmt_wostma_clash__registry: Dict[str, TimetablesWorkflowStateMachineClashEdgeRecord] = {}
        self._tmt_wostma_clash__audit: List[str] = []

    def upsert_clash_edge_wostma(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesWorkflowStateMachineClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in workflow_state_machine."""
        tmt_wostma_clash__rec = TimetablesWorkflowStateMachineClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_wostma_stage=stage,
            backtrack_ops_wostma=float(value),
        )
        self._tmt_wostma_clash__registry[rec_id] = tmt_wostma_clash__rec
        self._tmt_wostma_clash__audit.append(f"TMT:wostma:ClashEdge:{rec_id}={value:.2f}")
        return tmt_wostma_clash__rec

    def audit_clash_edge_drift(self, tmt_wostma_clash__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ClashEdge threshold drift and integrity digest."""
        tmt_wostma_clash__breaches = [x for x in tmt_wostma_clash__obs if x < 9.0 or x > 119.0]
        tmt_wostma_clash__digest_src = f"TMT:wostma:ClashEdge:{len(tmt_wostma_clash__obs)}:{len(tmt_wostma_clash__breaches)}"
        tmt_wostma_clash__digest = hashlib.sha256(tmt_wostma_clash__digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_wostma_clash__ratio = round(len(tmt_wostma_clash__breaches) / float(len(tmt_wostma_clash__obs)), 4) if tmt_wostma_clash__obs else 0.0
        return {
            "entity": "ClashEdge",
            "total": len(tmt_wostma_clash__obs),
            "breaches": len(tmt_wostma_clash__breaches),
            "breach_ratio": tmt_wostma_clash__ratio,
            "digest": tmt_wostma_clash__digest,
        }

    def filter_clash_edge_above_wostma(self, min_backtrack_ops: float = 16.0) -> List[TimetablesWorkflowStateMachineClashEdgeRecord]:
        """Return ClashEdge records in workflow_state_machine where backtrack_ops_wostma >= threshold."""
        return [r for r in self._tmt_wostma_clash__registry.values() if r.backtrack_ops_wostma >= min_backtrack_ops]

    def export_clash_edge_snapshot_wostma(self) -> str:
        """Serialize ClashEdge workflow_state_machine registry state as JSON snapshot."""
        tmt_wostma_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_wostma_stage,
                "backtrack_ops": r.backtrack_ops_wostma,
                "score": r.compute_clash_edge_score_wostma(),
            }
            for r in self._tmt_wostma_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "workflow_state_machine", "entity": "ClashEdge", "rows": tmt_wostma_clash__rows}, indent=2)

@dataclass
class TimetablesWorkflowStateMachineTimeSlotGridRecord:
    """Finite State Machine Engine record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_wostma_stage: str = "PUBLISHED"
    slack_min_wostma: float = 24.0
    tmt_wostma_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "wostma", "time_slot_grid"])
    tmt_wostma_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_wostma(self, weight: float = 1.02) -> float:
        """Evaluate wostma weighted slack_min score for TimeSlotGrid."""
        tmt_wostma_time_s_raw = (self.slack_min_wostma * weight) + 4.0
        tmt_wostma_time_s_clamped = max(20.0, min(148.0, tmt_wostma_time_s_raw))
        return round(tmt_wostma_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid workflow_state_machine invariants and slack_min bounds [20.0, 148.0]."""
        tmt_wostma_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_wostma_time_s_issues.append("TMT-wostma-04: missing time_slot_grid_id")
        if self.slack_min_wostma < 20.0 or self.slack_min_wostma > 148.0:
            tmt_wostma_time_s_issues.append(f"TMT-wostma-04: slack_min={self.slack_min_wostma} outside [20.0, 148.0]")
        if self.timetables_wostma_stage not in TMT_WORKFLOW_STATE_MACHINE_STATES:
            tmt_wostma_time_s_issues.append(f"TMT-wostma-04: invalid stage {self.timetables_wostma_stage}")
        return len(tmt_wostma_time_s_issues) == 0, tmt_wostma_time_s_issues


class TimetablesWorkflowStateMachineTimeSlotGridProcessor:
    """Finite State Machine Engine processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 148
    TMT_TIME_SLOT_GRID_FACTOR = 1.02

    def __init__(self):
        self._tmt_wostma_time_s_registry: Dict[str, TimetablesWorkflowStateMachineTimeSlotGridRecord] = {}
        self._tmt_wostma_time_s_audit: List[str] = []

    def upsert_time_slot_grid_wostma(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesWorkflowStateMachineTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in workflow_state_machine."""
        tmt_wostma_time_s_rec = TimetablesWorkflowStateMachineTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_wostma_stage=stage,
            slack_min_wostma=float(value),
        )
        self._tmt_wostma_time_s_registry[rec_id] = tmt_wostma_time_s_rec
        self._tmt_wostma_time_s_audit.append(f"TMT:wostma:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_wostma_time_s_rec

    def entropy_time_slot_grid_buckets(self, tmt_wostma_time_s_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TimeSlotGrid."""
        if not tmt_wostma_time_s_points:
            return {"entity": "TimeSlotGrid", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        tmt_wostma_time_s_lo, tmt_wostma_time_s_hi = min(tmt_wostma_time_s_points), max(tmt_wostma_time_s_points)
        tmt_wostma_time_s_span = (tmt_wostma_time_s_hi - tmt_wostma_time_s_lo) or 1.0
        tmt_wostma_time_s_hist = [0] * bins
        for tmt_wostma_time_s_p in tmt_wostma_time_s_points:
            tmt_wostma_time_s_bi = min(bins - 1, int(((tmt_wostma_time_s_p - tmt_wostma_time_s_lo) / tmt_wostma_time_s_span) * bins))
            tmt_wostma_time_s_hist[tmt_wostma_time_s_bi] += 1
        tmt_wostma_time_s_tot = float(len(tmt_wostma_time_s_points))
        tmt_wostma_time_s_ent = -sum((c / tmt_wostma_time_s_tot) * math.log2(c / tmt_wostma_time_s_tot) for c in tmt_wostma_time_s_hist if c > 0)
        return {
            "entity": "TimeSlotGrid",
            "bins": tmt_wostma_time_s_hist,
            "entropy": round(tmt_wostma_time_s_ent, 4),
        }

    def filter_time_slot_grid_above_wostma(self, min_slack_min: float = 30.5) -> List[TimetablesWorkflowStateMachineTimeSlotGridRecord]:
        """Return TimeSlotGrid records in workflow_state_machine where slack_min_wostma >= threshold."""
        return [r for r in self._tmt_wostma_time_s_registry.values() if r.slack_min_wostma >= min_slack_min]

    def export_time_slot_grid_snapshot_wostma(self) -> str:
        """Serialize TimeSlotGrid workflow_state_machine registry state as JSON snapshot."""
        tmt_wostma_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_wostma_stage,
                "slack_min": r.slack_min_wostma,
                "score": r.compute_time_slot_grid_score_wostma(),
            }
            for r in self._tmt_wostma_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "workflow_state_machine", "entity": "TimeSlotGrid", "rows": tmt_wostma_time_s_rows}, indent=2)

@dataclass
class TimetablesWorkflowStateMachineExamBlockRecord:
    """Finite State Machine Engine record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_wostma_stage: str = "UNBOUND"
    clash_count_wostma: float = 9.1
    tmt_wostma_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "wostma", "exam_block"])
    tmt_wostma_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_wostma(self, weight: float = 1.19) -> float:
        """Evaluate wostma weighted clash_count score for ExamBlock."""
        tmt_wostma_exam_b_raw = (self.clash_count_wostma * weight) + 3.1
        tmt_wostma_exam_b_clamped = max(6.0, min(177.0, tmt_wostma_exam_b_raw))
        return round(tmt_wostma_exam_b_clamped, 4)

    def validate_exam_block_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock workflow_state_machine invariants and clash_count bounds [6.0, 177.0]."""
        tmt_wostma_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_wostma_exam_b_issues.append("TMT-wostma-05: missing exam_block_id")
        if self.clash_count_wostma < 6.0 or self.clash_count_wostma > 177.0:
            tmt_wostma_exam_b_issues.append(f"TMT-wostma-05: clash_count={self.clash_count_wostma} outside [6.0, 177.0]")
        if self.timetables_wostma_stage not in TMT_WORKFLOW_STATE_MACHINE_STATES:
            tmt_wostma_exam_b_issues.append(f"TMT-wostma-05: invalid stage {self.timetables_wostma_stage}")
        return len(tmt_wostma_exam_b_issues) == 0, tmt_wostma_exam_b_issues


class TimetablesWorkflowStateMachineExamBlockProcessor:
    """Finite State Machine Engine processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 177
    TMT_EXAM_BLOCK_FACTOR = 1.19

    def __init__(self):
        self._tmt_wostma_exam_b_registry: Dict[str, TimetablesWorkflowStateMachineExamBlockRecord] = {}
        self._tmt_wostma_exam_b_audit: List[str] = []

    def upsert_exam_block_wostma(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesWorkflowStateMachineExamBlockRecord:
        """Create or update ExamBlock record with clash_count in workflow_state_machine."""
        tmt_wostma_exam_b_rec = TimetablesWorkflowStateMachineExamBlockRecord(
            exam_block_id=rec_id,
            timetables_wostma_stage=stage,
            clash_count_wostma=float(value),
        )
        self._tmt_wostma_exam_b_registry[rec_id] = tmt_wostma_exam_b_rec
        self._tmt_wostma_exam_b_audit.append(f"TMT:wostma:ExamBlock:{rec_id}={value:.2f}")
        return tmt_wostma_exam_b_rec

    def evaluate_exam_block_cohort(self, tmt_wostma_exam_b_samples: List[float]) -> Dict[str, Any]:
        """Compute ExamBlock cohort dispersion and z-score outlier count."""
        if not tmt_wostma_exam_b_samples:
            return {"entity": "ExamBlock", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_wostma_exam_b_scaled = [round((v * self.TMT_EXAM_BLOCK_FACTOR) + 3.1, 4) for v in tmt_wostma_exam_b_samples]
        tmt_wostma_exam_b_n = len(tmt_wostma_exam_b_scaled)
        tmt_wostma_exam_b_mean = sum(tmt_wostma_exam_b_scaled) / float(tmt_wostma_exam_b_n)
        tmt_wostma_exam_b_var = sum((x - tmt_wostma_exam_b_mean) ** 2 for x in tmt_wostma_exam_b_scaled) / float(tmt_wostma_exam_b_n)
        tmt_wostma_exam_b_std = math.sqrt(tmt_wostma_exam_b_var) or 1e-6
        tmt_wostma_exam_b_outliers = sum(1 for x in tmt_wostma_exam_b_scaled if abs(x - tmt_wostma_exam_b_mean) > 2.0 * tmt_wostma_exam_b_std)
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "count": tmt_wostma_exam_b_n,
            "mean": round(tmt_wostma_exam_b_mean, 4),
            "std_dev": round(tmt_wostma_exam_b_std, 4),
            "outliers": tmt_wostma_exam_b_outliers,
        }

    def filter_exam_block_above_wostma(self, min_clash_count: float = 20.0) -> List[TimetablesWorkflowStateMachineExamBlockRecord]:
        """Return ExamBlock records in workflow_state_machine where clash_count_wostma >= threshold."""
        return [r for r in self._tmt_wostma_exam_b_registry.values() if r.clash_count_wostma >= min_clash_count]

    def export_exam_block_snapshot_wostma(self) -> str:
        """Serialize ExamBlock workflow_state_machine registry state as JSON snapshot."""
        tmt_wostma_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_wostma_stage,
                "clash_count": r.clash_count_wostma,
                "score": r.compute_exam_block_score_wostma(),
            }
            for r in self._tmt_wostma_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "workflow_state_machine", "entity": "ExamBlock", "rows": tmt_wostma_exam_b_rows}, indent=2)

@dataclass
class TimetablesWorkflowStateMachineSolverTraceRecord:
    """Finite State Machine Engine record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_wostma_stage: str = "ASSIGNED"
    room_util_pct_wostma: float = 19.2
    tmt_wostma_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "wostma", "solver_trace"])
    tmt_wostma_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_wostma(self, weight: float = 1.36) -> float:
        """Evaluate wostma weighted room_util_pct score for SolverTrace."""
        tmt_wostma_solver_raw = (self.room_util_pct_wostma * weight) + 2.2
        tmt_wostma_solver_clamped = max(17.0, min(56.0, tmt_wostma_solver_raw))
        return round(tmt_wostma_solver_clamped, 4)

    def validate_solver_trace_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace workflow_state_machine invariants and room_util_pct bounds [17.0, 56.0]."""
        tmt_wostma_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_wostma_solver_issues.append("TMT-wostma-06: missing solver_trace_id")
        if self.room_util_pct_wostma < 17.0 or self.room_util_pct_wostma > 56.0:
            tmt_wostma_solver_issues.append(f"TMT-wostma-06: room_util_pct={self.room_util_pct_wostma} outside [17.0, 56.0]")
        if self.timetables_wostma_stage not in TMT_WORKFLOW_STATE_MACHINE_STATES:
            tmt_wostma_solver_issues.append(f"TMT-wostma-06: invalid stage {self.timetables_wostma_stage}")
        return len(tmt_wostma_solver_issues) == 0, tmt_wostma_solver_issues


class TimetablesWorkflowStateMachineSolverTraceProcessor:
    """Finite State Machine Engine processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 56
    TMT_SOLVER_TRACE_FACTOR = 1.36

    def __init__(self):
        self._tmt_wostma_solver_registry: Dict[str, TimetablesWorkflowStateMachineSolverTraceRecord] = {}
        self._tmt_wostma_solver_audit: List[str] = []

    def upsert_solver_trace_wostma(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesWorkflowStateMachineSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in workflow_state_machine."""
        tmt_wostma_solver_rec = TimetablesWorkflowStateMachineSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_wostma_stage=stage,
            room_util_pct_wostma=float(value),
        )
        self._tmt_wostma_solver_registry[rec_id] = tmt_wostma_solver_rec
        self._tmt_wostma_solver_audit.append(f"TMT:wostma:SolverTrace:{rec_id}={value:.2f}")
        return tmt_wostma_solver_rec

    def smooth_solver_trace_series(self, tmt_wostma_solver_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over SolverTrace room_util_pct time series."""
        if not tmt_wostma_solver_series:
            return {"entity": "SolverTrace", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        tmt_wostma_solver_ema = tmt_wostma_solver_series[0] * self.TMT_SOLVER_TRACE_FACTOR
        tmt_wostma_solver_prev = tmt_wostma_solver_ema
        for tmt_wostma_solver_pt in tmt_wostma_solver_series[1:]:
            tmt_wostma_solver_prev = tmt_wostma_solver_ema
            tmt_wostma_solver_adj = (tmt_wostma_solver_pt * self.TMT_SOLVER_TRACE_FACTOR) + 2.2
            tmt_wostma_solver_ema = (alpha * tmt_wostma_solver_adj) + ((1.0 - alpha) * tmt_wostma_solver_ema)
        return {
            "entity": "SolverTrace",
            "metric": "room_util_pct",
            "ema": round(tmt_wostma_solver_ema, 4),
            "slope": round(tmt_wostma_solver_ema - tmt_wostma_solver_prev, 4),
        }

    def filter_solver_trace_above_wostma(self, min_room_util_pct: float = 34.5) -> List[TimetablesWorkflowStateMachineSolverTraceRecord]:
        """Return SolverTrace records in workflow_state_machine where room_util_pct_wostma >= threshold."""
        return [r for r in self._tmt_wostma_solver_registry.values() if r.room_util_pct_wostma >= min_room_util_pct]

    def export_solver_trace_snapshot_wostma(self) -> str:
        """Serialize SolverTrace workflow_state_machine registry state as JSON snapshot."""
        tmt_wostma_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_wostma_stage,
                "room_util_pct": r.room_util_pct_wostma,
                "score": r.compute_solver_trace_score_wostma(),
            }
            for r in self._tmt_wostma_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "workflow_state_machine", "entity": "SolverTrace", "rows": tmt_wostma_solver_rows}, indent=2)
