"""Enterprise LMS Timetables: REST API Endpoint Controller.

Domain Code: TMT | Module: timetables.rest_controller
Implements request validation, route dispatch, and structured response envelopes for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_REST_CONTROLLER_VERSION = "2.6.2"
TMT_REST_CONTROLLER_SEED = 412
TMT_REST_CONTROLLER_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_REST_CONTROLLER_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesRestControllerDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.37
    room_util_pct: float = 2.1
    backtrack_ops: float = 62.0
    slack_min: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_rest_controller_412"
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

class TimetablesRestControllerService:
    """Specialized REST API Endpoint Controller controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 112):
        self.capacity = capacity
        self._timetables_rest_controller_items: Dict[str, TimetablesRestControllerDescriptor] = {}
        self._timetables_rest_controller_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesRestControllerDescriptor) -> TimetablesRestControllerDescriptor:
        """Register CspVariable descriptor inside Timetables rest_controller."""
        uid = item.timetables_uid
        self._timetables_rest_controller_items[uid] = item
        self._timetables_rest_controller_events.append(f"TMT:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_rest_controller_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "rest_controller", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "rest_controller",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesRestControllerCspVariableRecord:
    """REST API Endpoint Controller record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_reco_stage: str = "UNBOUND"
    clash_count_reco: float = 14.4
    tmt_reco_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "reco", "csp_variable"])
    tmt_reco_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_reco(self, weight: float = 1.72) -> float:
        """Evaluate reco weighted clash_count score for CspVariable."""
        tmt_reco_csp_va_raw = (self.clash_count_reco * weight) + 1.4
        tmt_reco_csp_va_clamped = max(13.0, min(162.0, tmt_reco_csp_va_raw))
        return round(tmt_reco_csp_va_clamped, 4)

    def validate_csp_variable_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable rest_controller invariants and clash_count bounds [13.0, 162.0]."""
        tmt_reco_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_reco_csp_va_issues.append("TMT-reco-01: missing csp_variable_id")
        if self.clash_count_reco < 13.0 or self.clash_count_reco > 162.0:
            tmt_reco_csp_va_issues.append(f"TMT-reco-01: clash_count={self.clash_count_reco} outside [13.0, 162.0]")
        if self.timetables_reco_stage not in TMT_REST_CONTROLLER_STATES:
            tmt_reco_csp_va_issues.append(f"TMT-reco-01: invalid stage {self.timetables_reco_stage}")
        return len(tmt_reco_csp_va_issues) == 0, tmt_reco_csp_va_issues


class TimetablesRestControllerCspVariableProcessor:
    """REST API Endpoint Controller processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 162
    TMT_CSP_VARIABLE_FACTOR = 1.72

    def __init__(self):
        self._tmt_reco_csp_va_registry: Dict[str, TimetablesRestControllerCspVariableRecord] = {}
        self._tmt_reco_csp_va_audit: List[str] = []

    def upsert_csp_variable_reco(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesRestControllerCspVariableRecord:
        """Create or update CspVariable record with clash_count in rest_controller."""
        tmt_reco_csp_va_rec = TimetablesRestControllerCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_reco_stage=stage,
            clash_count_reco=float(value),
        )
        self._tmt_reco_csp_va_registry[rec_id] = tmt_reco_csp_va_rec
        self._tmt_reco_csp_va_audit.append(f"TMT:reco:CspVariable:{rec_id}={value:.2f}")
        return tmt_reco_csp_va_rec

    def entropy_csp_variable_buckets(self, tmt_reco_csp_va_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CspVariable."""
        if not tmt_reco_csp_va_points:
            return {"entity": "CspVariable", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        tmt_reco_csp_va_lo, tmt_reco_csp_va_hi = min(tmt_reco_csp_va_points), max(tmt_reco_csp_va_points)
        tmt_reco_csp_va_span = (tmt_reco_csp_va_hi - tmt_reco_csp_va_lo) or 1.0
        tmt_reco_csp_va_hist = [0] * bins
        for tmt_reco_csp_va_p in tmt_reco_csp_va_points:
            tmt_reco_csp_va_bi = min(bins - 1, int(((tmt_reco_csp_va_p - tmt_reco_csp_va_lo) / tmt_reco_csp_va_span) * bins))
            tmt_reco_csp_va_hist[tmt_reco_csp_va_bi] += 1
        tmt_reco_csp_va_tot = float(len(tmt_reco_csp_va_points))
        tmt_reco_csp_va_ent = -sum((c / tmt_reco_csp_va_tot) * math.log2(c / tmt_reco_csp_va_tot) for c in tmt_reco_csp_va_hist if c > 0)
        return {
            "entity": "CspVariable",
            "bins": tmt_reco_csp_va_hist,
            "entropy": round(tmt_reco_csp_va_ent, 4),
        }

    def filter_csp_variable_above_reco(self, min_clash_count: float = 13.0) -> List[TimetablesRestControllerCspVariableRecord]:
        """Return CspVariable records in rest_controller where clash_count_reco >= threshold."""
        return [r for r in self._tmt_reco_csp_va_registry.values() if r.clash_count_reco >= min_clash_count]

    def export_csp_variable_snapshot_reco(self) -> str:
        """Serialize CspVariable rest_controller registry state as JSON snapshot."""
        tmt_reco_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_reco_stage,
                "clash_count": r.clash_count_reco,
                "score": r.compute_csp_variable_score_reco(),
            }
            for r in self._tmt_reco_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "rest_controller", "entity": "CspVariable", "rows": tmt_reco_csp_va_rows}, indent=2)

@dataclass
class TimetablesRestControllerRoomCapacityRecord:
    """REST API Endpoint Controller record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_reco_stage: str = "ASSIGNED"
    room_util_pct_reco: float = 24.3
    tmt_reco_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "reco", "room_capacity"])
    tmt_reco_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_reco(self, weight: float = 1.04) -> float:
        """Evaluate reco weighted room_util_pct score for RoomCapacity."""
        tmt_reco_room_c_raw = (self.room_util_pct_reco * weight) + 0.3
        tmt_reco_room_c_clamped = max(24.0, min(191.0, tmt_reco_room_c_raw))
        return round(tmt_reco_room_c_clamped, 4)

    def validate_room_capacity_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity rest_controller invariants and room_util_pct bounds [24.0, 191.0]."""
        tmt_reco_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_reco_room_c_issues.append("TMT-reco-02: missing room_capacity_id")
        if self.room_util_pct_reco < 24.0 or self.room_util_pct_reco > 191.0:
            tmt_reco_room_c_issues.append(f"TMT-reco-02: room_util_pct={self.room_util_pct_reco} outside [24.0, 191.0]")
        if self.timetables_reco_stage not in TMT_REST_CONTROLLER_STATES:
            tmt_reco_room_c_issues.append(f"TMT-reco-02: invalid stage {self.timetables_reco_stage}")
        return len(tmt_reco_room_c_issues) == 0, tmt_reco_room_c_issues


class TimetablesRestControllerRoomCapacityProcessor:
    """REST API Endpoint Controller processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 191
    TMT_ROOM_CAPACITY_FACTOR = 1.04

    def __init__(self):
        self._tmt_reco_room_c_registry: Dict[str, TimetablesRestControllerRoomCapacityRecord] = {}
        self._tmt_reco_room_c_audit: List[str] = []

    def upsert_room_capacity_reco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesRestControllerRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in rest_controller."""
        tmt_reco_room_c_rec = TimetablesRestControllerRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_reco_stage=stage,
            room_util_pct_reco=float(value),
        )
        self._tmt_reco_room_c_registry[rec_id] = tmt_reco_room_c_rec
        self._tmt_reco_room_c_audit.append(f"TMT:reco:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_reco_room_c_rec

    def evaluate_room_capacity_cohort(self, tmt_reco_room_c_samples: List[float]) -> Dict[str, Any]:
        """Compute RoomCapacity cohort dispersion and z-score outlier count."""
        if not tmt_reco_room_c_samples:
            return {"entity": "RoomCapacity", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_reco_room_c_scaled = [round((v * self.TMT_ROOM_CAPACITY_FACTOR) + 0.3, 4) for v in tmt_reco_room_c_samples]
        tmt_reco_room_c_n = len(tmt_reco_room_c_scaled)
        tmt_reco_room_c_mean = sum(tmt_reco_room_c_scaled) / float(tmt_reco_room_c_n)
        tmt_reco_room_c_var = sum((x - tmt_reco_room_c_mean) ** 2 for x in tmt_reco_room_c_scaled) / float(tmt_reco_room_c_n)
        tmt_reco_room_c_std = math.sqrt(tmt_reco_room_c_var) or 1e-6
        tmt_reco_room_c_outliers = sum(1 for x in tmt_reco_room_c_scaled if abs(x - tmt_reco_room_c_mean) > 2.0 * tmt_reco_room_c_std)
        return {
            "entity": "RoomCapacity",
            "metric": "room_util_pct",
            "count": tmt_reco_room_c_n,
            "mean": round(tmt_reco_room_c_mean, 4),
            "std_dev": round(tmt_reco_room_c_std, 4),
            "outliers": tmt_reco_room_c_outliers,
        }

    def filter_room_capacity_above_reco(self, min_room_util_pct: float = 27.5) -> List[TimetablesRestControllerRoomCapacityRecord]:
        """Return RoomCapacity records in rest_controller where room_util_pct_reco >= threshold."""
        return [r for r in self._tmt_reco_room_c_registry.values() if r.room_util_pct_reco >= min_room_util_pct]

    def export_room_capacity_snapshot_reco(self) -> str:
        """Serialize RoomCapacity rest_controller registry state as JSON snapshot."""
        tmt_reco_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_reco_stage,
                "room_util_pct": r.room_util_pct_reco,
                "score": r.compute_room_capacity_score_reco(),
            }
            for r in self._tmt_reco_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "rest_controller", "entity": "RoomCapacity", "rows": tmt_reco_room_c_rows}, indent=2)

@dataclass
class TimetablesRestControllerClashEdgeRecord:
    """REST API Endpoint Controller record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_reco_stage: str = "SOLVED"
    backtrack_ops_reco: float = 13.9
    tmt_reco_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "reco", "clash_edge"])
    tmt_reco_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_reco(self, weight: float = 1.21) -> float:
        """Evaluate reco weighted backtrack_ops score for ClashEdge."""
        tmt_reco_clash__raw = (self.backtrack_ops_reco * weight) + 3.9
        tmt_reco_clash__clamped = max(10.0, min(70.0, tmt_reco_clash__raw))
        return round(tmt_reco_clash__clamped, 4)

    def validate_clash_edge_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge rest_controller invariants and backtrack_ops bounds [10.0, 70.0]."""
        tmt_reco_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_reco_clash__issues.append("TMT-reco-03: missing clash_edge_id")
        if self.backtrack_ops_reco < 10.0 or self.backtrack_ops_reco > 70.0:
            tmt_reco_clash__issues.append(f"TMT-reco-03: backtrack_ops={self.backtrack_ops_reco} outside [10.0, 70.0]")
        if self.timetables_reco_stage not in TMT_REST_CONTROLLER_STATES:
            tmt_reco_clash__issues.append(f"TMT-reco-03: invalid stage {self.timetables_reco_stage}")
        return len(tmt_reco_clash__issues) == 0, tmt_reco_clash__issues


class TimetablesRestControllerClashEdgeProcessor:
    """REST API Endpoint Controller processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 70
    TMT_CLASH_EDGE_FACTOR = 1.21

    def __init__(self):
        self._tmt_reco_clash__registry: Dict[str, TimetablesRestControllerClashEdgeRecord] = {}
        self._tmt_reco_clash__audit: List[str] = []

    def upsert_clash_edge_reco(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesRestControllerClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in rest_controller."""
        tmt_reco_clash__rec = TimetablesRestControllerClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_reco_stage=stage,
            backtrack_ops_reco=float(value),
        )
        self._tmt_reco_clash__registry[rec_id] = tmt_reco_clash__rec
        self._tmt_reco_clash__audit.append(f"TMT:reco:ClashEdge:{rec_id}={value:.2f}")
        return tmt_reco_clash__rec

    def smooth_clash_edge_series(self, tmt_reco_clash__series: List[float], alpha: float = 0.69) -> Dict[str, Any]:
        """Apply exponential smoothing over ClashEdge backtrack_ops time series."""
        if not tmt_reco_clash__series:
            return {"entity": "ClashEdge", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        tmt_reco_clash__ema = tmt_reco_clash__series[0] * self.TMT_CLASH_EDGE_FACTOR
        tmt_reco_clash__prev = tmt_reco_clash__ema
        for tmt_reco_clash__pt in tmt_reco_clash__series[1:]:
            tmt_reco_clash__prev = tmt_reco_clash__ema
            tmt_reco_clash__adj = (tmt_reco_clash__pt * self.TMT_CLASH_EDGE_FACTOR) + 3.9
            tmt_reco_clash__ema = (alpha * tmt_reco_clash__adj) + ((1.0 - alpha) * tmt_reco_clash__ema)
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "ema": round(tmt_reco_clash__ema, 4),
            "slope": round(tmt_reco_clash__ema - tmt_reco_clash__prev, 4),
        }

    def filter_clash_edge_above_reco(self, min_backtrack_ops: float = 17.0) -> List[TimetablesRestControllerClashEdgeRecord]:
        """Return ClashEdge records in rest_controller where backtrack_ops_reco >= threshold."""
        return [r for r in self._tmt_reco_clash__registry.values() if r.backtrack_ops_reco >= min_backtrack_ops]

    def export_clash_edge_snapshot_reco(self) -> str:
        """Serialize ClashEdge rest_controller registry state as JSON snapshot."""
        tmt_reco_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_reco_stage,
                "backtrack_ops": r.backtrack_ops_reco,
                "score": r.compute_clash_edge_score_reco(),
            }
            for r in self._tmt_reco_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "rest_controller", "entity": "ClashEdge", "rows": tmt_reco_clash__rows}, indent=2)

@dataclass
class TimetablesRestControllerTimeSlotGridRecord:
    """REST API Endpoint Controller record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_reco_stage: str = "PUBLISHED"
    slack_min_reco: float = 23.8
    tmt_reco_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "reco", "time_slot_grid"])
    tmt_reco_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_reco(self, weight: float = 1.38) -> float:
        """Evaluate reco weighted slack_min score for TimeSlotGrid."""
        tmt_reco_time_s_raw = (self.slack_min_reco * weight) + 2.8
        tmt_reco_time_s_clamped = max(21.0, min(99.0, tmt_reco_time_s_raw))
        return round(tmt_reco_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid rest_controller invariants and slack_min bounds [21.0, 99.0]."""
        tmt_reco_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_reco_time_s_issues.append("TMT-reco-04: missing time_slot_grid_id")
        if self.slack_min_reco < 21.0 or self.slack_min_reco > 99.0:
            tmt_reco_time_s_issues.append(f"TMT-reco-04: slack_min={self.slack_min_reco} outside [21.0, 99.0]")
        if self.timetables_reco_stage not in TMT_REST_CONTROLLER_STATES:
            tmt_reco_time_s_issues.append(f"TMT-reco-04: invalid stage {self.timetables_reco_stage}")
        return len(tmt_reco_time_s_issues) == 0, tmt_reco_time_s_issues


class TimetablesRestControllerTimeSlotGridProcessor:
    """REST API Endpoint Controller processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 99
    TMT_TIME_SLOT_GRID_FACTOR = 1.38

    def __init__(self):
        self._tmt_reco_time_s_registry: Dict[str, TimetablesRestControllerTimeSlotGridRecord] = {}
        self._tmt_reco_time_s_audit: List[str] = []

    def upsert_time_slot_grid_reco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesRestControllerTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in rest_controller."""
        tmt_reco_time_s_rec = TimetablesRestControllerTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_reco_stage=stage,
            slack_min_reco=float(value),
        )
        self._tmt_reco_time_s_registry[rec_id] = tmt_reco_time_s_rec
        self._tmt_reco_time_s_audit.append(f"TMT:reco:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_reco_time_s_rec

    def quantiles_time_slot_grid_band(self, tmt_reco_time_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TimeSlotGrid slack_min."""
        if not tmt_reco_time_s_values:
            return {"entity": "TimeSlotGrid", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_reco_time_s_sorted = sorted(round(v * self.TMT_TIME_SLOT_GRID_FACTOR + 2.8, 4) for v in tmt_reco_time_s_values)
        tmt_reco_time_s_k = len(tmt_reco_time_s_sorted) - 1
        tmt_reco_time_s_p25 = tmt_reco_time_s_sorted[int(0.25 * tmt_reco_time_s_k)]
        tmt_reco_time_s_p50 = tmt_reco_time_s_sorted[int(0.50 * tmt_reco_time_s_k)]
        tmt_reco_time_s_p90 = tmt_reco_time_s_sorted[int(0.90 * tmt_reco_time_s_k)]
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "p25": tmt_reco_time_s_p25,
            "p50": tmt_reco_time_s_p50,
            "p90": tmt_reco_time_s_p90,
        }

    def filter_time_slot_grid_above_reco(self, min_slack_min: float = 31.5) -> List[TimetablesRestControllerTimeSlotGridRecord]:
        """Return TimeSlotGrid records in rest_controller where slack_min_reco >= threshold."""
        return [r for r in self._tmt_reco_time_s_registry.values() if r.slack_min_reco >= min_slack_min]

    def export_time_slot_grid_snapshot_reco(self) -> str:
        """Serialize TimeSlotGrid rest_controller registry state as JSON snapshot."""
        tmt_reco_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_reco_stage,
                "slack_min": r.slack_min_reco,
                "score": r.compute_time_slot_grid_score_reco(),
            }
            for r in self._tmt_reco_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "rest_controller", "entity": "TimeSlotGrid", "rows": tmt_reco_time_s_rows}, indent=2)

@dataclass
class TimetablesRestControllerExamBlockRecord:
    """REST API Endpoint Controller record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_reco_stage: str = "UNBOUND"
    clash_count_reco: float = 8.7
    tmt_reco_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "reco", "exam_block"])
    tmt_reco_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_reco(self, weight: float = 1.55) -> float:
        """Evaluate reco weighted clash_count score for ExamBlock."""
        tmt_reco_exam_b_raw = (self.clash_count_reco * weight) + 1.7
        tmt_reco_exam_b_clamped = max(7.0, min(128.0, tmt_reco_exam_b_raw))
        return round(tmt_reco_exam_b_clamped, 4)

    def validate_exam_block_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock rest_controller invariants and clash_count bounds [7.0, 128.0]."""
        tmt_reco_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_reco_exam_b_issues.append("TMT-reco-05: missing exam_block_id")
        if self.clash_count_reco < 7.0 or self.clash_count_reco > 128.0:
            tmt_reco_exam_b_issues.append(f"TMT-reco-05: clash_count={self.clash_count_reco} outside [7.0, 128.0]")
        if self.timetables_reco_stage not in TMT_REST_CONTROLLER_STATES:
            tmt_reco_exam_b_issues.append(f"TMT-reco-05: invalid stage {self.timetables_reco_stage}")
        return len(tmt_reco_exam_b_issues) == 0, tmt_reco_exam_b_issues


class TimetablesRestControllerExamBlockProcessor:
    """REST API Endpoint Controller processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 128
    TMT_EXAM_BLOCK_FACTOR = 1.55

    def __init__(self):
        self._tmt_reco_exam_b_registry: Dict[str, TimetablesRestControllerExamBlockRecord] = {}
        self._tmt_reco_exam_b_audit: List[str] = []

    def upsert_exam_block_reco(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesRestControllerExamBlockRecord:
        """Create or update ExamBlock record with clash_count in rest_controller."""
        tmt_reco_exam_b_rec = TimetablesRestControllerExamBlockRecord(
            exam_block_id=rec_id,
            timetables_reco_stage=stage,
            clash_count_reco=float(value),
        )
        self._tmt_reco_exam_b_registry[rec_id] = tmt_reco_exam_b_rec
        self._tmt_reco_exam_b_audit.append(f"TMT:reco:ExamBlock:{rec_id}={value:.2f}")
        return tmt_reco_exam_b_rec

    def audit_exam_block_drift(self, tmt_reco_exam_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExamBlock threshold drift and integrity digest."""
        tmt_reco_exam_b_breaches = [x for x in tmt_reco_exam_b_obs if x < 7.0 or x > 128.0]
        tmt_reco_exam_b_digest_src = f"TMT:reco:ExamBlock:{len(tmt_reco_exam_b_obs)}:{len(tmt_reco_exam_b_breaches)}"
        tmt_reco_exam_b_digest = hashlib.sha256(tmt_reco_exam_b_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_reco_exam_b_ratio = round(len(tmt_reco_exam_b_breaches) / float(len(tmt_reco_exam_b_obs)), 4) if tmt_reco_exam_b_obs else 0.0
        return {
            "entity": "ExamBlock",
            "total": len(tmt_reco_exam_b_obs),
            "breaches": len(tmt_reco_exam_b_breaches),
            "breach_ratio": tmt_reco_exam_b_ratio,
            "digest": tmt_reco_exam_b_digest,
        }

    def filter_exam_block_above_reco(self, min_clash_count: float = 21.0) -> List[TimetablesRestControllerExamBlockRecord]:
        """Return ExamBlock records in rest_controller where clash_count_reco >= threshold."""
        return [r for r in self._tmt_reco_exam_b_registry.values() if r.clash_count_reco >= min_clash_count]

    def export_exam_block_snapshot_reco(self) -> str:
        """Serialize ExamBlock rest_controller registry state as JSON snapshot."""
        tmt_reco_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_reco_stage,
                "clash_count": r.clash_count_reco,
                "score": r.compute_exam_block_score_reco(),
            }
            for r in self._tmt_reco_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "rest_controller", "entity": "ExamBlock", "rows": tmt_reco_exam_b_rows}, indent=2)

@dataclass
class TimetablesRestControllerSolverTraceRecord:
    """REST API Endpoint Controller record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_reco_stage: str = "ASSIGNED"
    room_util_pct_reco: float = 18.6
    tmt_reco_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "reco", "solver_trace"])
    tmt_reco_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_reco(self, weight: float = 1.72) -> float:
        """Evaluate reco weighted room_util_pct score for SolverTrace."""
        tmt_reco_solver_raw = (self.room_util_pct_reco * weight) + 0.6
        tmt_reco_solver_clamped = max(18.0, min(157.0, tmt_reco_solver_raw))
        return round(tmt_reco_solver_clamped, 4)

    def validate_solver_trace_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace rest_controller invariants and room_util_pct bounds [18.0, 157.0]."""
        tmt_reco_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_reco_solver_issues.append("TMT-reco-06: missing solver_trace_id")
        if self.room_util_pct_reco < 18.0 or self.room_util_pct_reco > 157.0:
            tmt_reco_solver_issues.append(f"TMT-reco-06: room_util_pct={self.room_util_pct_reco} outside [18.0, 157.0]")
        if self.timetables_reco_stage not in TMT_REST_CONTROLLER_STATES:
            tmt_reco_solver_issues.append(f"TMT-reco-06: invalid stage {self.timetables_reco_stage}")
        return len(tmt_reco_solver_issues) == 0, tmt_reco_solver_issues


class TimetablesRestControllerSolverTraceProcessor:
    """REST API Endpoint Controller processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 157
    TMT_SOLVER_TRACE_FACTOR = 1.72

    def __init__(self):
        self._tmt_reco_solver_registry: Dict[str, TimetablesRestControllerSolverTraceRecord] = {}
        self._tmt_reco_solver_audit: List[str] = []

    def upsert_solver_trace_reco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesRestControllerSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in rest_controller."""
        tmt_reco_solver_rec = TimetablesRestControllerSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_reco_stage=stage,
            room_util_pct_reco=float(value),
        )
        self._tmt_reco_solver_registry[rec_id] = tmt_reco_solver_rec
        self._tmt_reco_solver_audit.append(f"TMT:reco:SolverTrace:{rec_id}={value:.2f}")
        return tmt_reco_solver_rec

    def entropy_solver_trace_buckets(self, tmt_reco_solver_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SolverTrace."""
        if not tmt_reco_solver_points:
            return {"entity": "SolverTrace", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        tmt_reco_solver_lo, tmt_reco_solver_hi = min(tmt_reco_solver_points), max(tmt_reco_solver_points)
        tmt_reco_solver_span = (tmt_reco_solver_hi - tmt_reco_solver_lo) or 1.0
        tmt_reco_solver_hist = [0] * bins
        for tmt_reco_solver_p in tmt_reco_solver_points:
            tmt_reco_solver_bi = min(bins - 1, int(((tmt_reco_solver_p - tmt_reco_solver_lo) / tmt_reco_solver_span) * bins))
            tmt_reco_solver_hist[tmt_reco_solver_bi] += 1
        tmt_reco_solver_tot = float(len(tmt_reco_solver_points))
        tmt_reco_solver_ent = -sum((c / tmt_reco_solver_tot) * math.log2(c / tmt_reco_solver_tot) for c in tmt_reco_solver_hist if c > 0)
        return {
            "entity": "SolverTrace",
            "bins": tmt_reco_solver_hist,
            "entropy": round(tmt_reco_solver_ent, 4),
        }

    def filter_solver_trace_above_reco(self, min_room_util_pct: float = 35.5) -> List[TimetablesRestControllerSolverTraceRecord]:
        """Return SolverTrace records in rest_controller where room_util_pct_reco >= threshold."""
        return [r for r in self._tmt_reco_solver_registry.values() if r.room_util_pct_reco >= min_room_util_pct]

    def export_solver_trace_snapshot_reco(self) -> str:
        """Serialize SolverTrace rest_controller registry state as JSON snapshot."""
        tmt_reco_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_reco_stage,
                "room_util_pct": r.room_util_pct_reco,
                "score": r.compute_solver_trace_score_reco(),
            }
            for r in self._tmt_reco_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "rest_controller", "entity": "SolverTrace", "rows": tmt_reco_solver_rows}, indent=2)
