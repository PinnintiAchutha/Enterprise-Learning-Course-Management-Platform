"""Enterprise LMS Timetables: Institutional Policy Evaluator.

Domain Code: TMT | Module: timetables.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_POLICY_EVALUATOR_VERSION = "2.6.6"
TMT_POLICY_EVALUATOR_SEED = 426
TMT_POLICY_EVALUATOR_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_POLICY_EVALUATOR_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesPolicyEvaluatorDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.51
    room_util_pct: float = 1.3
    backtrack_ops: float = 76.0
    slack_min: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_policy_evaluator_426"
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

class TimetablesPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 126):
        self.capacity = capacity
        self._timetables_policy_evaluator_items: Dict[str, TimetablesPolicyEvaluatorDescriptor] = {}
        self._timetables_policy_evaluator_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesPolicyEvaluatorDescriptor) -> TimetablesPolicyEvaluatorDescriptor:
        """Register CspVariable descriptor inside Timetables policy_evaluator."""
        uid = item.timetables_uid
        self._timetables_policy_evaluator_items[uid] = item
        self._timetables_policy_evaluator_events.append(f"TMT:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_policy_evaluator_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "policy_evaluator", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "policy_evaluator",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesPolicyEvaluatorCspVariableRecord:
    """Institutional Policy Evaluator record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_poev_stage: str = "UNBOUND"
    clash_count_poev: float = 2.9
    tmt_poev_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "poev", "csp_variable"])
    tmt_poev_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_poev(self, weight: float = 1.01) -> float:
        """Evaluate poev weighted clash_count score for CspVariable."""
        tmt_poev_csp_va_raw = (self.clash_count_poev * weight) + 0.9
        tmt_poev_csp_va_clamped = max(2.0, min(176.0, tmt_poev_csp_va_raw))
        return round(tmt_poev_csp_va_clamped, 4)

    def validate_csp_variable_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable policy_evaluator invariants and clash_count bounds [2.0, 176.0]."""
        tmt_poev_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_poev_csp_va_issues.append("TMT-poev-01: missing csp_variable_id")
        if self.clash_count_poev < 2.0 or self.clash_count_poev > 176.0:
            tmt_poev_csp_va_issues.append(f"TMT-poev-01: clash_count={self.clash_count_poev} outside [2.0, 176.0]")
        if self.timetables_poev_stage not in TMT_POLICY_EVALUATOR_STATES:
            tmt_poev_csp_va_issues.append(f"TMT-poev-01: invalid stage {self.timetables_poev_stage}")
        return len(tmt_poev_csp_va_issues) == 0, tmt_poev_csp_va_issues


class TimetablesPolicyEvaluatorCspVariableProcessor:
    """Institutional Policy Evaluator processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 176
    TMT_CSP_VARIABLE_FACTOR = 1.01

    def __init__(self):
        self._tmt_poev_csp_va_registry: Dict[str, TimetablesPolicyEvaluatorCspVariableRecord] = {}
        self._tmt_poev_csp_va_audit: List[str] = []

    def upsert_csp_variable_poev(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesPolicyEvaluatorCspVariableRecord:
        """Create or update CspVariable record with clash_count in policy_evaluator."""
        tmt_poev_csp_va_rec = TimetablesPolicyEvaluatorCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_poev_stage=stage,
            clash_count_poev=float(value),
        )
        self._tmt_poev_csp_va_registry[rec_id] = tmt_poev_csp_va_rec
        self._tmt_poev_csp_va_audit.append(f"TMT:poev:CspVariable:{rec_id}={value:.2f}")
        return tmt_poev_csp_va_rec

    def smooth_csp_variable_series(self, tmt_poev_csp_va_series: List[float], alpha: float = 0.21) -> Dict[str, Any]:
        """Apply exponential smoothing over CspVariable clash_count time series."""
        if not tmt_poev_csp_va_series:
            return {"entity": "CspVariable", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        tmt_poev_csp_va_ema = tmt_poev_csp_va_series[0] * self.TMT_CSP_VARIABLE_FACTOR
        tmt_poev_csp_va_prev = tmt_poev_csp_va_ema
        for tmt_poev_csp_va_pt in tmt_poev_csp_va_series[1:]:
            tmt_poev_csp_va_prev = tmt_poev_csp_va_ema
            tmt_poev_csp_va_adj = (tmt_poev_csp_va_pt * self.TMT_CSP_VARIABLE_FACTOR) + 0.9
            tmt_poev_csp_va_ema = (alpha * tmt_poev_csp_va_adj) + ((1.0 - alpha) * tmt_poev_csp_va_ema)
        return {
            "entity": "CspVariable",
            "metric": "clash_count",
            "ema": round(tmt_poev_csp_va_ema, 4),
            "slope": round(tmt_poev_csp_va_ema - tmt_poev_csp_va_prev, 4),
        }

    def filter_csp_variable_above_poev(self, min_clash_count: float = 2.0) -> List[TimetablesPolicyEvaluatorCspVariableRecord]:
        """Return CspVariable records in policy_evaluator where clash_count_poev >= threshold."""
        return [r for r in self._tmt_poev_csp_va_registry.values() if r.clash_count_poev >= min_clash_count]

    def export_csp_variable_snapshot_poev(self) -> str:
        """Serialize CspVariable policy_evaluator registry state as JSON snapshot."""
        tmt_poev_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_poev_stage,
                "clash_count": r.clash_count_poev,
                "score": r.compute_csp_variable_score_poev(),
            }
            for r in self._tmt_poev_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "policy_evaluator", "entity": "CspVariable", "rows": tmt_poev_csp_va_rows}, indent=2)

@dataclass
class TimetablesPolicyEvaluatorRoomCapacityRecord:
    """Institutional Policy Evaluator record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_poev_stage: str = "ASSIGNED"
    room_util_pct_poev: float = 14.2
    tmt_poev_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "poev", "room_capacity"])
    tmt_poev_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_poev(self, weight: float = 1.18) -> float:
        """Evaluate poev weighted room_util_pct score for RoomCapacity."""
        tmt_poev_room_c_raw = (self.room_util_pct_poev * weight) + 1.2
        tmt_poev_room_c_clamped = max(13.0, min(55.0, tmt_poev_room_c_raw))
        return round(tmt_poev_room_c_clamped, 4)

    def validate_room_capacity_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity policy_evaluator invariants and room_util_pct bounds [13.0, 55.0]."""
        tmt_poev_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_poev_room_c_issues.append("TMT-poev-02: missing room_capacity_id")
        if self.room_util_pct_poev < 13.0 or self.room_util_pct_poev > 55.0:
            tmt_poev_room_c_issues.append(f"TMT-poev-02: room_util_pct={self.room_util_pct_poev} outside [13.0, 55.0]")
        if self.timetables_poev_stage not in TMT_POLICY_EVALUATOR_STATES:
            tmt_poev_room_c_issues.append(f"TMT-poev-02: invalid stage {self.timetables_poev_stage}")
        return len(tmt_poev_room_c_issues) == 0, tmt_poev_room_c_issues


class TimetablesPolicyEvaluatorRoomCapacityProcessor:
    """Institutional Policy Evaluator processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 55
    TMT_ROOM_CAPACITY_FACTOR = 1.18

    def __init__(self):
        self._tmt_poev_room_c_registry: Dict[str, TimetablesPolicyEvaluatorRoomCapacityRecord] = {}
        self._tmt_poev_room_c_audit: List[str] = []

    def upsert_room_capacity_poev(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesPolicyEvaluatorRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in policy_evaluator."""
        tmt_poev_room_c_rec = TimetablesPolicyEvaluatorRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_poev_stage=stage,
            room_util_pct_poev=float(value),
        )
        self._tmt_poev_room_c_registry[rec_id] = tmt_poev_room_c_rec
        self._tmt_poev_room_c_audit.append(f"TMT:poev:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_poev_room_c_rec

    def quantiles_room_capacity_band(self, tmt_poev_room_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoomCapacity room_util_pct."""
        if not tmt_poev_room_c_values:
            return {"entity": "RoomCapacity", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_poev_room_c_sorted = sorted(round(v * self.TMT_ROOM_CAPACITY_FACTOR + 1.2, 4) for v in tmt_poev_room_c_values)
        tmt_poev_room_c_k = len(tmt_poev_room_c_sorted) - 1
        tmt_poev_room_c_p25 = tmt_poev_room_c_sorted[int(0.25 * tmt_poev_room_c_k)]
        tmt_poev_room_c_p50 = tmt_poev_room_c_sorted[int(0.50 * tmt_poev_room_c_k)]
        tmt_poev_room_c_p90 = tmt_poev_room_c_sorted[int(0.90 * tmt_poev_room_c_k)]
        return {
            "entity": "RoomCapacity",
            "metric": "room_util_pct",
            "p25": tmt_poev_room_c_p25,
            "p50": tmt_poev_room_c_p50,
            "p90": tmt_poev_room_c_p90,
        }

    def filter_room_capacity_above_poev(self, min_room_util_pct: float = 16.5) -> List[TimetablesPolicyEvaluatorRoomCapacityRecord]:
        """Return RoomCapacity records in policy_evaluator where room_util_pct_poev >= threshold."""
        return [r for r in self._tmt_poev_room_c_registry.values() if r.room_util_pct_poev >= min_room_util_pct]

    def export_room_capacity_snapshot_poev(self) -> str:
        """Serialize RoomCapacity policy_evaluator registry state as JSON snapshot."""
        tmt_poev_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_poev_stage,
                "room_util_pct": r.room_util_pct_poev,
                "score": r.compute_room_capacity_score_poev(),
            }
            for r in self._tmt_poev_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "policy_evaluator", "entity": "RoomCapacity", "rows": tmt_poev_room_c_rows}, indent=2)

@dataclass
class TimetablesPolicyEvaluatorClashEdgeRecord:
    """Institutional Policy Evaluator record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_poev_stage: str = "SOLVED"
    backtrack_ops_poev: float = 25.5
    tmt_poev_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "poev", "clash_edge"])
    tmt_poev_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_poev(self, weight: float = 1.35) -> float:
        """Evaluate poev weighted backtrack_ops score for ClashEdge."""
        tmt_poev_clash__raw = (self.backtrack_ops_poev * weight) + 1.5
        tmt_poev_clash__clamped = max(24.0, min(84.0, tmt_poev_clash__raw))
        return round(tmt_poev_clash__clamped, 4)

    def validate_clash_edge_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge policy_evaluator invariants and backtrack_ops bounds [24.0, 84.0]."""
        tmt_poev_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_poev_clash__issues.append("TMT-poev-03: missing clash_edge_id")
        if self.backtrack_ops_poev < 24.0 or self.backtrack_ops_poev > 84.0:
            tmt_poev_clash__issues.append(f"TMT-poev-03: backtrack_ops={self.backtrack_ops_poev} outside [24.0, 84.0]")
        if self.timetables_poev_stage not in TMT_POLICY_EVALUATOR_STATES:
            tmt_poev_clash__issues.append(f"TMT-poev-03: invalid stage {self.timetables_poev_stage}")
        return len(tmt_poev_clash__issues) == 0, tmt_poev_clash__issues


class TimetablesPolicyEvaluatorClashEdgeProcessor:
    """Institutional Policy Evaluator processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 84
    TMT_CLASH_EDGE_FACTOR = 1.35

    def __init__(self):
        self._tmt_poev_clash__registry: Dict[str, TimetablesPolicyEvaluatorClashEdgeRecord] = {}
        self._tmt_poev_clash__audit: List[str] = []

    def upsert_clash_edge_poev(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesPolicyEvaluatorClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in policy_evaluator."""
        tmt_poev_clash__rec = TimetablesPolicyEvaluatorClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_poev_stage=stage,
            backtrack_ops_poev=float(value),
        )
        self._tmt_poev_clash__registry[rec_id] = tmt_poev_clash__rec
        self._tmt_poev_clash__audit.append(f"TMT:poev:ClashEdge:{rec_id}={value:.2f}")
        return tmt_poev_clash__rec

    def audit_clash_edge_drift(self, tmt_poev_clash__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ClashEdge threshold drift and integrity digest."""
        tmt_poev_clash__breaches = [x for x in tmt_poev_clash__obs if x < 24.0 or x > 84.0]
        tmt_poev_clash__digest_src = f"TMT:poev:ClashEdge:{len(tmt_poev_clash__obs)}:{len(tmt_poev_clash__breaches)}"
        tmt_poev_clash__digest = hashlib.sha256(tmt_poev_clash__digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_poev_clash__ratio = round(len(tmt_poev_clash__breaches) / float(len(tmt_poev_clash__obs)), 4) if tmt_poev_clash__obs else 0.0
        return {
            "entity": "ClashEdge",
            "total": len(tmt_poev_clash__obs),
            "breaches": len(tmt_poev_clash__breaches),
            "breach_ratio": tmt_poev_clash__ratio,
            "digest": tmt_poev_clash__digest,
        }

    def filter_clash_edge_above_poev(self, min_backtrack_ops: float = 31.0) -> List[TimetablesPolicyEvaluatorClashEdgeRecord]:
        """Return ClashEdge records in policy_evaluator where backtrack_ops_poev >= threshold."""
        return [r for r in self._tmt_poev_clash__registry.values() if r.backtrack_ops_poev >= min_backtrack_ops]

    def export_clash_edge_snapshot_poev(self) -> str:
        """Serialize ClashEdge policy_evaluator registry state as JSON snapshot."""
        tmt_poev_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_poev_stage,
                "backtrack_ops": r.backtrack_ops_poev,
                "score": r.compute_clash_edge_score_poev(),
            }
            for r in self._tmt_poev_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "policy_evaluator", "entity": "ClashEdge", "rows": tmt_poev_clash__rows}, indent=2)

@dataclass
class TimetablesPolicyEvaluatorTimeSlotGridRecord:
    """Institutional Policy Evaluator record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_poev_stage: str = "PUBLISHED"
    slack_min_poev: float = 11.8
    tmt_poev_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "poev", "time_slot_grid"])
    tmt_poev_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_poev(self, weight: float = 1.52) -> float:
        """Evaluate poev weighted slack_min score for TimeSlotGrid."""
        tmt_poev_time_s_raw = (self.slack_min_poev * weight) + 1.8
        tmt_poev_time_s_clamped = max(10.0, min(113.0, tmt_poev_time_s_raw))
        return round(tmt_poev_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid policy_evaluator invariants and slack_min bounds [10.0, 113.0]."""
        tmt_poev_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_poev_time_s_issues.append("TMT-poev-04: missing time_slot_grid_id")
        if self.slack_min_poev < 10.0 or self.slack_min_poev > 113.0:
            tmt_poev_time_s_issues.append(f"TMT-poev-04: slack_min={self.slack_min_poev} outside [10.0, 113.0]")
        if self.timetables_poev_stage not in TMT_POLICY_EVALUATOR_STATES:
            tmt_poev_time_s_issues.append(f"TMT-poev-04: invalid stage {self.timetables_poev_stage}")
        return len(tmt_poev_time_s_issues) == 0, tmt_poev_time_s_issues


class TimetablesPolicyEvaluatorTimeSlotGridProcessor:
    """Institutional Policy Evaluator processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 113
    TMT_TIME_SLOT_GRID_FACTOR = 1.52

    def __init__(self):
        self._tmt_poev_time_s_registry: Dict[str, TimetablesPolicyEvaluatorTimeSlotGridRecord] = {}
        self._tmt_poev_time_s_audit: List[str] = []

    def upsert_time_slot_grid_poev(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesPolicyEvaluatorTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in policy_evaluator."""
        tmt_poev_time_s_rec = TimetablesPolicyEvaluatorTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_poev_stage=stage,
            slack_min_poev=float(value),
        )
        self._tmt_poev_time_s_registry[rec_id] = tmt_poev_time_s_rec
        self._tmt_poev_time_s_audit.append(f"TMT:poev:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_poev_time_s_rec

    def entropy_time_slot_grid_buckets(self, tmt_poev_time_s_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TimeSlotGrid."""
        if not tmt_poev_time_s_points:
            return {"entity": "TimeSlotGrid", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        tmt_poev_time_s_lo, tmt_poev_time_s_hi = min(tmt_poev_time_s_points), max(tmt_poev_time_s_points)
        tmt_poev_time_s_span = (tmt_poev_time_s_hi - tmt_poev_time_s_lo) or 1.0
        tmt_poev_time_s_hist = [0] * bins
        for tmt_poev_time_s_p in tmt_poev_time_s_points:
            tmt_poev_time_s_bi = min(bins - 1, int(((tmt_poev_time_s_p - tmt_poev_time_s_lo) / tmt_poev_time_s_span) * bins))
            tmt_poev_time_s_hist[tmt_poev_time_s_bi] += 1
        tmt_poev_time_s_tot = float(len(tmt_poev_time_s_points))
        tmt_poev_time_s_ent = -sum((c / tmt_poev_time_s_tot) * math.log2(c / tmt_poev_time_s_tot) for c in tmt_poev_time_s_hist if c > 0)
        return {
            "entity": "TimeSlotGrid",
            "bins": tmt_poev_time_s_hist,
            "entropy": round(tmt_poev_time_s_ent, 4),
        }

    def filter_time_slot_grid_above_poev(self, min_slack_min: float = 20.5) -> List[TimetablesPolicyEvaluatorTimeSlotGridRecord]:
        """Return TimeSlotGrid records in policy_evaluator where slack_min_poev >= threshold."""
        return [r for r in self._tmt_poev_time_s_registry.values() if r.slack_min_poev >= min_slack_min]

    def export_time_slot_grid_snapshot_poev(self) -> str:
        """Serialize TimeSlotGrid policy_evaluator registry state as JSON snapshot."""
        tmt_poev_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_poev_stage,
                "slack_min": r.slack_min_poev,
                "score": r.compute_time_slot_grid_score_poev(),
            }
            for r in self._tmt_poev_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "policy_evaluator", "entity": "TimeSlotGrid", "rows": tmt_poev_time_s_rows}, indent=2)

@dataclass
class TimetablesPolicyEvaluatorExamBlockRecord:
    """Institutional Policy Evaluator record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_poev_stage: str = "UNBOUND"
    clash_count_poev: float = 23.1
    tmt_poev_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "poev", "exam_block"])
    tmt_poev_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_poev(self, weight: float = 1.69) -> float:
        """Evaluate poev weighted clash_count score for ExamBlock."""
        tmt_poev_exam_b_raw = (self.clash_count_poev * weight) + 2.1
        tmt_poev_exam_b_clamped = max(21.0, min(142.0, tmt_poev_exam_b_raw))
        return round(tmt_poev_exam_b_clamped, 4)

    def validate_exam_block_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock policy_evaluator invariants and clash_count bounds [21.0, 142.0]."""
        tmt_poev_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_poev_exam_b_issues.append("TMT-poev-05: missing exam_block_id")
        if self.clash_count_poev < 21.0 or self.clash_count_poev > 142.0:
            tmt_poev_exam_b_issues.append(f"TMT-poev-05: clash_count={self.clash_count_poev} outside [21.0, 142.0]")
        if self.timetables_poev_stage not in TMT_POLICY_EVALUATOR_STATES:
            tmt_poev_exam_b_issues.append(f"TMT-poev-05: invalid stage {self.timetables_poev_stage}")
        return len(tmt_poev_exam_b_issues) == 0, tmt_poev_exam_b_issues


class TimetablesPolicyEvaluatorExamBlockProcessor:
    """Institutional Policy Evaluator processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 142
    TMT_EXAM_BLOCK_FACTOR = 1.69

    def __init__(self):
        self._tmt_poev_exam_b_registry: Dict[str, TimetablesPolicyEvaluatorExamBlockRecord] = {}
        self._tmt_poev_exam_b_audit: List[str] = []

    def upsert_exam_block_poev(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesPolicyEvaluatorExamBlockRecord:
        """Create or update ExamBlock record with clash_count in policy_evaluator."""
        tmt_poev_exam_b_rec = TimetablesPolicyEvaluatorExamBlockRecord(
            exam_block_id=rec_id,
            timetables_poev_stage=stage,
            clash_count_poev=float(value),
        )
        self._tmt_poev_exam_b_registry[rec_id] = tmt_poev_exam_b_rec
        self._tmt_poev_exam_b_audit.append(f"TMT:poev:ExamBlock:{rec_id}={value:.2f}")
        return tmt_poev_exam_b_rec

    def evaluate_exam_block_cohort(self, tmt_poev_exam_b_samples: List[float]) -> Dict[str, Any]:
        """Compute ExamBlock cohort dispersion and z-score outlier count."""
        if not tmt_poev_exam_b_samples:
            return {"entity": "ExamBlock", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_poev_exam_b_scaled = [round((v * self.TMT_EXAM_BLOCK_FACTOR) + 2.1, 4) for v in tmt_poev_exam_b_samples]
        tmt_poev_exam_b_n = len(tmt_poev_exam_b_scaled)
        tmt_poev_exam_b_mean = sum(tmt_poev_exam_b_scaled) / float(tmt_poev_exam_b_n)
        tmt_poev_exam_b_var = sum((x - tmt_poev_exam_b_mean) ** 2 for x in tmt_poev_exam_b_scaled) / float(tmt_poev_exam_b_n)
        tmt_poev_exam_b_std = math.sqrt(tmt_poev_exam_b_var) or 1e-6
        tmt_poev_exam_b_outliers = sum(1 for x in tmt_poev_exam_b_scaled if abs(x - tmt_poev_exam_b_mean) > 2.0 * tmt_poev_exam_b_std)
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "count": tmt_poev_exam_b_n,
            "mean": round(tmt_poev_exam_b_mean, 4),
            "std_dev": round(tmt_poev_exam_b_std, 4),
            "outliers": tmt_poev_exam_b_outliers,
        }

    def filter_exam_block_above_poev(self, min_clash_count: float = 35.0) -> List[TimetablesPolicyEvaluatorExamBlockRecord]:
        """Return ExamBlock records in policy_evaluator where clash_count_poev >= threshold."""
        return [r for r in self._tmt_poev_exam_b_registry.values() if r.clash_count_poev >= min_clash_count]

    def export_exam_block_snapshot_poev(self) -> str:
        """Serialize ExamBlock policy_evaluator registry state as JSON snapshot."""
        tmt_poev_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_poev_stage,
                "clash_count": r.clash_count_poev,
                "score": r.compute_exam_block_score_poev(),
            }
            for r in self._tmt_poev_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "policy_evaluator", "entity": "ExamBlock", "rows": tmt_poev_exam_b_rows}, indent=2)

@dataclass
class TimetablesPolicyEvaluatorSolverTraceRecord:
    """Institutional Policy Evaluator record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_poev_stage: str = "ASSIGNED"
    room_util_pct_poev: float = 9.4
    tmt_poev_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "poev", "solver_trace"])
    tmt_poev_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_poev(self, weight: float = 1.01) -> float:
        """Evaluate poev weighted room_util_pct score for SolverTrace."""
        tmt_poev_solver_raw = (self.room_util_pct_poev * weight) + 2.4
        tmt_poev_solver_clamped = max(7.0, min(171.0, tmt_poev_solver_raw))
        return round(tmt_poev_solver_clamped, 4)

    def validate_solver_trace_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace policy_evaluator invariants and room_util_pct bounds [7.0, 171.0]."""
        tmt_poev_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_poev_solver_issues.append("TMT-poev-06: missing solver_trace_id")
        if self.room_util_pct_poev < 7.0 or self.room_util_pct_poev > 171.0:
            tmt_poev_solver_issues.append(f"TMT-poev-06: room_util_pct={self.room_util_pct_poev} outside [7.0, 171.0]")
        if self.timetables_poev_stage not in TMT_POLICY_EVALUATOR_STATES:
            tmt_poev_solver_issues.append(f"TMT-poev-06: invalid stage {self.timetables_poev_stage}")
        return len(tmt_poev_solver_issues) == 0, tmt_poev_solver_issues


class TimetablesPolicyEvaluatorSolverTraceProcessor:
    """Institutional Policy Evaluator processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 171
    TMT_SOLVER_TRACE_FACTOR = 1.01

    def __init__(self):
        self._tmt_poev_solver_registry: Dict[str, TimetablesPolicyEvaluatorSolverTraceRecord] = {}
        self._tmt_poev_solver_audit: List[str] = []

    def upsert_solver_trace_poev(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesPolicyEvaluatorSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in policy_evaluator."""
        tmt_poev_solver_rec = TimetablesPolicyEvaluatorSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_poev_stage=stage,
            room_util_pct_poev=float(value),
        )
        self._tmt_poev_solver_registry[rec_id] = tmt_poev_solver_rec
        self._tmt_poev_solver_audit.append(f"TMT:poev:SolverTrace:{rec_id}={value:.2f}")
        return tmt_poev_solver_rec

    def smooth_solver_trace_series(self, tmt_poev_solver_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over SolverTrace room_util_pct time series."""
        if not tmt_poev_solver_series:
            return {"entity": "SolverTrace", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        tmt_poev_solver_ema = tmt_poev_solver_series[0] * self.TMT_SOLVER_TRACE_FACTOR
        tmt_poev_solver_prev = tmt_poev_solver_ema
        for tmt_poev_solver_pt in tmt_poev_solver_series[1:]:
            tmt_poev_solver_prev = tmt_poev_solver_ema
            tmt_poev_solver_adj = (tmt_poev_solver_pt * self.TMT_SOLVER_TRACE_FACTOR) + 2.4
            tmt_poev_solver_ema = (alpha * tmt_poev_solver_adj) + ((1.0 - alpha) * tmt_poev_solver_ema)
        return {
            "entity": "SolverTrace",
            "metric": "room_util_pct",
            "ema": round(tmt_poev_solver_ema, 4),
            "slope": round(tmt_poev_solver_ema - tmt_poev_solver_prev, 4),
        }

    def filter_solver_trace_above_poev(self, min_room_util_pct: float = 24.5) -> List[TimetablesPolicyEvaluatorSolverTraceRecord]:
        """Return SolverTrace records in policy_evaluator where room_util_pct_poev >= threshold."""
        return [r for r in self._tmt_poev_solver_registry.values() if r.room_util_pct_poev >= min_room_util_pct]

    def export_solver_trace_snapshot_poev(self) -> str:
        """Serialize SolverTrace policy_evaluator registry state as JSON snapshot."""
        tmt_poev_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_poev_stage,
                "room_util_pct": r.room_util_pct_poev,
                "score": r.compute_solver_trace_score_poev(),
            }
            for r in self._tmt_poev_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "policy_evaluator", "entity": "SolverTrace", "rows": tmt_poev_solver_rows}, indent=2)
