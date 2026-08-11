"""Enterprise LMS Timetables: Analytical Report Aggregator.

Domain Code: TMT | Module: timetables.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_REPORT_AGGREGATOR_VERSION = "2.6.1"
TMT_REPORT_AGGREGATOR_SEED = 391
TMT_REPORT_AGGREGATOR_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_REPORT_AGGREGATOR_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesReportAggregatorDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.66
    room_util_pct: float = 1.05
    backtrack_ops: float = 41.0
    slack_min: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_report_aggregator_391"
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

class TimetablesReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 491):
        self.capacity = capacity
        self._timetables_report_aggregator_items: Dict[str, TimetablesReportAggregatorDescriptor] = {}
        self._timetables_report_aggregator_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesReportAggregatorDescriptor) -> TimetablesReportAggregatorDescriptor:
        """Register CspVariable descriptor inside Timetables report_aggregator."""
        uid = item.timetables_uid
        self._timetables_report_aggregator_items[uid] = item
        self._timetables_report_aggregator_events.append(f"TMT:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_report_aggregator_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "report_aggregator", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "report_aggregator",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesReportAggregatorCspVariableRecord:
    """Analytical Report Aggregator record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_reag_stage: str = "UNBOUND"
    clash_count_reag: float = 21.5
    tmt_reag_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "reag", "csp_variable"])
    tmt_reag_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_reag(self, weight: float = 1.51) -> float:
        """Evaluate reag weighted clash_count score for CspVariable."""
        tmt_reag_csp_va_raw = (self.clash_count_reag * weight) + 4.5
        tmt_reag_csp_va_clamped = max(17.0, min(141.0, tmt_reag_csp_va_raw))
        return round(tmt_reag_csp_va_clamped, 4)

    def validate_csp_variable_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable report_aggregator invariants and clash_count bounds [17.0, 141.0]."""
        tmt_reag_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_reag_csp_va_issues.append("TMT-reag-01: missing csp_variable_id")
        if self.clash_count_reag < 17.0 or self.clash_count_reag > 141.0:
            tmt_reag_csp_va_issues.append(f"TMT-reag-01: clash_count={self.clash_count_reag} outside [17.0, 141.0]")
        if self.timetables_reag_stage not in TMT_REPORT_AGGREGATOR_STATES:
            tmt_reag_csp_va_issues.append(f"TMT-reag-01: invalid stage {self.timetables_reag_stage}")
        return len(tmt_reag_csp_va_issues) == 0, tmt_reag_csp_va_issues


class TimetablesReportAggregatorCspVariableProcessor:
    """Analytical Report Aggregator processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 141
    TMT_CSP_VARIABLE_FACTOR = 1.51

    def __init__(self):
        self._tmt_reag_csp_va_registry: Dict[str, TimetablesReportAggregatorCspVariableRecord] = {}
        self._tmt_reag_csp_va_audit: List[str] = []

    def upsert_csp_variable_reag(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesReportAggregatorCspVariableRecord:
        """Create or update CspVariable record with clash_count in report_aggregator."""
        tmt_reag_csp_va_rec = TimetablesReportAggregatorCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_reag_stage=stage,
            clash_count_reag=float(value),
        )
        self._tmt_reag_csp_va_registry[rec_id] = tmt_reag_csp_va_rec
        self._tmt_reag_csp_va_audit.append(f"TMT:reag:CspVariable:{rec_id}={value:.2f}")
        return tmt_reag_csp_va_rec

    def smooth_csp_variable_series(self, tmt_reag_csp_va_series: List[float], alpha: float = 0.46) -> Dict[str, Any]:
        """Apply exponential smoothing over CspVariable clash_count time series."""
        if not tmt_reag_csp_va_series:
            return {"entity": "CspVariable", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        tmt_reag_csp_va_ema = tmt_reag_csp_va_series[0] * self.TMT_CSP_VARIABLE_FACTOR
        tmt_reag_csp_va_prev = tmt_reag_csp_va_ema
        for tmt_reag_csp_va_pt in tmt_reag_csp_va_series[1:]:
            tmt_reag_csp_va_prev = tmt_reag_csp_va_ema
            tmt_reag_csp_va_adj = (tmt_reag_csp_va_pt * self.TMT_CSP_VARIABLE_FACTOR) + 4.5
            tmt_reag_csp_va_ema = (alpha * tmt_reag_csp_va_adj) + ((1.0 - alpha) * tmt_reag_csp_va_ema)
        return {
            "entity": "CspVariable",
            "metric": "clash_count",
            "ema": round(tmt_reag_csp_va_ema, 4),
            "slope": round(tmt_reag_csp_va_ema - tmt_reag_csp_va_prev, 4),
        }

    def filter_csp_variable_above_reag(self, min_clash_count: float = 17.0) -> List[TimetablesReportAggregatorCspVariableRecord]:
        """Return CspVariable records in report_aggregator where clash_count_reag >= threshold."""
        return [r for r in self._tmt_reag_csp_va_registry.values() if r.clash_count_reag >= min_clash_count]

    def export_csp_variable_snapshot_reag(self) -> str:
        """Serialize CspVariable report_aggregator registry state as JSON snapshot."""
        tmt_reag_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_reag_stage,
                "clash_count": r.clash_count_reag,
                "score": r.compute_csp_variable_score_reag(),
            }
            for r in self._tmt_reag_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "report_aggregator", "entity": "CspVariable", "rows": tmt_reag_csp_va_rows}, indent=2)

@dataclass
class TimetablesReportAggregatorRoomCapacityRecord:
    """Analytical Report Aggregator record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_reag_stage: str = "ASSIGNED"
    room_util_pct_reag: float = 4.3
    tmt_reag_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "reag", "room_capacity"])
    tmt_reag_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_reag(self, weight: float = 1.68) -> float:
        """Evaluate reag weighted room_util_pct score for RoomCapacity."""
        tmt_reag_room_c_raw = (self.room_util_pct_reag * weight) + 1.3
        tmt_reag_room_c_clamped = max(3.0, min(170.0, tmt_reag_room_c_raw))
        return round(tmt_reag_room_c_clamped, 4)

    def validate_room_capacity_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity report_aggregator invariants and room_util_pct bounds [3.0, 170.0]."""
        tmt_reag_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_reag_room_c_issues.append("TMT-reag-02: missing room_capacity_id")
        if self.room_util_pct_reag < 3.0 or self.room_util_pct_reag > 170.0:
            tmt_reag_room_c_issues.append(f"TMT-reag-02: room_util_pct={self.room_util_pct_reag} outside [3.0, 170.0]")
        if self.timetables_reag_stage not in TMT_REPORT_AGGREGATOR_STATES:
            tmt_reag_room_c_issues.append(f"TMT-reag-02: invalid stage {self.timetables_reag_stage}")
        return len(tmt_reag_room_c_issues) == 0, tmt_reag_room_c_issues


class TimetablesReportAggregatorRoomCapacityProcessor:
    """Analytical Report Aggregator processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 170
    TMT_ROOM_CAPACITY_FACTOR = 1.68

    def __init__(self):
        self._tmt_reag_room_c_registry: Dict[str, TimetablesReportAggregatorRoomCapacityRecord] = {}
        self._tmt_reag_room_c_audit: List[str] = []

    def upsert_room_capacity_reag(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesReportAggregatorRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in report_aggregator."""
        tmt_reag_room_c_rec = TimetablesReportAggregatorRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_reag_stage=stage,
            room_util_pct_reag=float(value),
        )
        self._tmt_reag_room_c_registry[rec_id] = tmt_reag_room_c_rec
        self._tmt_reag_room_c_audit.append(f"TMT:reag:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_reag_room_c_rec

    def quantiles_room_capacity_band(self, tmt_reag_room_c_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RoomCapacity room_util_pct."""
        if not tmt_reag_room_c_values:
            return {"entity": "RoomCapacity", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_reag_room_c_sorted = sorted(round(v * self.TMT_ROOM_CAPACITY_FACTOR + 1.3, 4) for v in tmt_reag_room_c_values)
        tmt_reag_room_c_k = len(tmt_reag_room_c_sorted) - 1
        tmt_reag_room_c_p25 = tmt_reag_room_c_sorted[int(0.25 * tmt_reag_room_c_k)]
        tmt_reag_room_c_p50 = tmt_reag_room_c_sorted[int(0.50 * tmt_reag_room_c_k)]
        tmt_reag_room_c_p90 = tmt_reag_room_c_sorted[int(0.90 * tmt_reag_room_c_k)]
        return {
            "entity": "RoomCapacity",
            "metric": "room_util_pct",
            "p25": tmt_reag_room_c_p25,
            "p50": tmt_reag_room_c_p50,
            "p90": tmt_reag_room_c_p90,
        }

    def filter_room_capacity_above_reag(self, min_room_util_pct: float = 6.5) -> List[TimetablesReportAggregatorRoomCapacityRecord]:
        """Return RoomCapacity records in report_aggregator where room_util_pct_reag >= threshold."""
        return [r for r in self._tmt_reag_room_c_registry.values() if r.room_util_pct_reag >= min_room_util_pct]

    def export_room_capacity_snapshot_reag(self) -> str:
        """Serialize RoomCapacity report_aggregator registry state as JSON snapshot."""
        tmt_reag_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_reag_stage,
                "room_util_pct": r.room_util_pct_reag,
                "score": r.compute_room_capacity_score_reag(),
            }
            for r in self._tmt_reag_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "report_aggregator", "entity": "RoomCapacity", "rows": tmt_reag_room_c_rows}, indent=2)

@dataclass
class TimetablesReportAggregatorClashEdgeRecord:
    """Analytical Report Aggregator record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_reag_stage: str = "SOLVED"
    backtrack_ops_reag: float = 16.8
    tmt_reag_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "reag", "clash_edge"])
    tmt_reag_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_reag(self, weight: float = 1.0) -> float:
        """Evaluate reag weighted backtrack_ops score for ClashEdge."""
        tmt_reag_clash__raw = (self.backtrack_ops_reag * weight) + 2.8
        tmt_reag_clash__clamped = max(14.0, min(199.0, tmt_reag_clash__raw))
        return round(tmt_reag_clash__clamped, 4)

    def validate_clash_edge_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge report_aggregator invariants and backtrack_ops bounds [14.0, 199.0]."""
        tmt_reag_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_reag_clash__issues.append("TMT-reag-03: missing clash_edge_id")
        if self.backtrack_ops_reag < 14.0 or self.backtrack_ops_reag > 199.0:
            tmt_reag_clash__issues.append(f"TMT-reag-03: backtrack_ops={self.backtrack_ops_reag} outside [14.0, 199.0]")
        if self.timetables_reag_stage not in TMT_REPORT_AGGREGATOR_STATES:
            tmt_reag_clash__issues.append(f"TMT-reag-03: invalid stage {self.timetables_reag_stage}")
        return len(tmt_reag_clash__issues) == 0, tmt_reag_clash__issues


class TimetablesReportAggregatorClashEdgeProcessor:
    """Analytical Report Aggregator processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 199
    TMT_CLASH_EDGE_FACTOR = 1.0

    def __init__(self):
        self._tmt_reag_clash__registry: Dict[str, TimetablesReportAggregatorClashEdgeRecord] = {}
        self._tmt_reag_clash__audit: List[str] = []

    def upsert_clash_edge_reag(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesReportAggregatorClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in report_aggregator."""
        tmt_reag_clash__rec = TimetablesReportAggregatorClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_reag_stage=stage,
            backtrack_ops_reag=float(value),
        )
        self._tmt_reag_clash__registry[rec_id] = tmt_reag_clash__rec
        self._tmt_reag_clash__audit.append(f"TMT:reag:ClashEdge:{rec_id}={value:.2f}")
        return tmt_reag_clash__rec

    def audit_clash_edge_drift(self, tmt_reag_clash__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ClashEdge threshold drift and integrity digest."""
        tmt_reag_clash__breaches = [x for x in tmt_reag_clash__obs if x < 14.0 or x > 199.0]
        tmt_reag_clash__digest_src = f"TMT:reag:ClashEdge:{len(tmt_reag_clash__obs)}:{len(tmt_reag_clash__breaches)}"
        tmt_reag_clash__digest = hashlib.sha256(tmt_reag_clash__digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_reag_clash__ratio = round(len(tmt_reag_clash__breaches) / float(len(tmt_reag_clash__obs)), 4) if tmt_reag_clash__obs else 0.0
        return {
            "entity": "ClashEdge",
            "total": len(tmt_reag_clash__obs),
            "breaches": len(tmt_reag_clash__breaches),
            "breach_ratio": tmt_reag_clash__ratio,
            "digest": tmt_reag_clash__digest,
        }

    def filter_clash_edge_above_reag(self, min_backtrack_ops: float = 21.0) -> List[TimetablesReportAggregatorClashEdgeRecord]:
        """Return ClashEdge records in report_aggregator where backtrack_ops_reag >= threshold."""
        return [r for r in self._tmt_reag_clash__registry.values() if r.backtrack_ops_reag >= min_backtrack_ops]

    def export_clash_edge_snapshot_reag(self) -> str:
        """Serialize ClashEdge report_aggregator registry state as JSON snapshot."""
        tmt_reag_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_reag_stage,
                "backtrack_ops": r.backtrack_ops_reag,
                "score": r.compute_clash_edge_score_reag(),
            }
            for r in self._tmt_reag_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "report_aggregator", "entity": "ClashEdge", "rows": tmt_reag_clash__rows}, indent=2)

@dataclass
class TimetablesReportAggregatorTimeSlotGridRecord:
    """Analytical Report Aggregator record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_reag_stage: str = "PUBLISHED"
    slack_min_reag: float = 29.3
    tmt_reag_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "reag", "time_slot_grid"])
    tmt_reag_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_reag(self, weight: float = 1.17) -> float:
        """Evaluate reag weighted slack_min score for TimeSlotGrid."""
        tmt_reag_time_s_raw = (self.slack_min_reag * weight) + 4.3
        tmt_reag_time_s_clamped = max(25.0, min(78.0, tmt_reag_time_s_raw))
        return round(tmt_reag_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid report_aggregator invariants and slack_min bounds [25.0, 78.0]."""
        tmt_reag_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_reag_time_s_issues.append("TMT-reag-04: missing time_slot_grid_id")
        if self.slack_min_reag < 25.0 or self.slack_min_reag > 78.0:
            tmt_reag_time_s_issues.append(f"TMT-reag-04: slack_min={self.slack_min_reag} outside [25.0, 78.0]")
        if self.timetables_reag_stage not in TMT_REPORT_AGGREGATOR_STATES:
            tmt_reag_time_s_issues.append(f"TMT-reag-04: invalid stage {self.timetables_reag_stage}")
        return len(tmt_reag_time_s_issues) == 0, tmt_reag_time_s_issues


class TimetablesReportAggregatorTimeSlotGridProcessor:
    """Analytical Report Aggregator processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 78
    TMT_TIME_SLOT_GRID_FACTOR = 1.17

    def __init__(self):
        self._tmt_reag_time_s_registry: Dict[str, TimetablesReportAggregatorTimeSlotGridRecord] = {}
        self._tmt_reag_time_s_audit: List[str] = []

    def upsert_time_slot_grid_reag(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesReportAggregatorTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in report_aggregator."""
        tmt_reag_time_s_rec = TimetablesReportAggregatorTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_reag_stage=stage,
            slack_min_reag=float(value),
        )
        self._tmt_reag_time_s_registry[rec_id] = tmt_reag_time_s_rec
        self._tmt_reag_time_s_audit.append(f"TMT:reag:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_reag_time_s_rec

    def entropy_time_slot_grid_buckets(self, tmt_reag_time_s_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for TimeSlotGrid."""
        if not tmt_reag_time_s_points:
            return {"entity": "TimeSlotGrid", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        tmt_reag_time_s_lo, tmt_reag_time_s_hi = min(tmt_reag_time_s_points), max(tmt_reag_time_s_points)
        tmt_reag_time_s_span = (tmt_reag_time_s_hi - tmt_reag_time_s_lo) or 1.0
        tmt_reag_time_s_hist = [0] * bins
        for tmt_reag_time_s_p in tmt_reag_time_s_points:
            tmt_reag_time_s_bi = min(bins - 1, int(((tmt_reag_time_s_p - tmt_reag_time_s_lo) / tmt_reag_time_s_span) * bins))
            tmt_reag_time_s_hist[tmt_reag_time_s_bi] += 1
        tmt_reag_time_s_tot = float(len(tmt_reag_time_s_points))
        tmt_reag_time_s_ent = -sum((c / tmt_reag_time_s_tot) * math.log2(c / tmt_reag_time_s_tot) for c in tmt_reag_time_s_hist if c > 0)
        return {
            "entity": "TimeSlotGrid",
            "bins": tmt_reag_time_s_hist,
            "entropy": round(tmt_reag_time_s_ent, 4),
        }

    def filter_time_slot_grid_above_reag(self, min_slack_min: float = 35.5) -> List[TimetablesReportAggregatorTimeSlotGridRecord]:
        """Return TimeSlotGrid records in report_aggregator where slack_min_reag >= threshold."""
        return [r for r in self._tmt_reag_time_s_registry.values() if r.slack_min_reag >= min_slack_min]

    def export_time_slot_grid_snapshot_reag(self) -> str:
        """Serialize TimeSlotGrid report_aggregator registry state as JSON snapshot."""
        tmt_reag_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_reag_stage,
                "slack_min": r.slack_min_reag,
                "score": r.compute_time_slot_grid_score_reag(),
            }
            for r in self._tmt_reag_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "report_aggregator", "entity": "TimeSlotGrid", "rows": tmt_reag_time_s_rows}, indent=2)

@dataclass
class TimetablesReportAggregatorExamBlockRecord:
    """Analytical Report Aggregator record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_reag_stage: str = "UNBOUND"
    clash_count_reag: float = 12.1
    tmt_reag_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "reag", "exam_block"])
    tmt_reag_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_reag(self, weight: float = 1.34) -> float:
        """Evaluate reag weighted clash_count score for ExamBlock."""
        tmt_reag_exam_b_raw = (self.clash_count_reag * weight) + 1.1
        tmt_reag_exam_b_clamped = max(11.0, min(107.0, tmt_reag_exam_b_raw))
        return round(tmt_reag_exam_b_clamped, 4)

    def validate_exam_block_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock report_aggregator invariants and clash_count bounds [11.0, 107.0]."""
        tmt_reag_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_reag_exam_b_issues.append("TMT-reag-05: missing exam_block_id")
        if self.clash_count_reag < 11.0 or self.clash_count_reag > 107.0:
            tmt_reag_exam_b_issues.append(f"TMT-reag-05: clash_count={self.clash_count_reag} outside [11.0, 107.0]")
        if self.timetables_reag_stage not in TMT_REPORT_AGGREGATOR_STATES:
            tmt_reag_exam_b_issues.append(f"TMT-reag-05: invalid stage {self.timetables_reag_stage}")
        return len(tmt_reag_exam_b_issues) == 0, tmt_reag_exam_b_issues


class TimetablesReportAggregatorExamBlockProcessor:
    """Analytical Report Aggregator processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 107
    TMT_EXAM_BLOCK_FACTOR = 1.34

    def __init__(self):
        self._tmt_reag_exam_b_registry: Dict[str, TimetablesReportAggregatorExamBlockRecord] = {}
        self._tmt_reag_exam_b_audit: List[str] = []

    def upsert_exam_block_reag(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesReportAggregatorExamBlockRecord:
        """Create or update ExamBlock record with clash_count in report_aggregator."""
        tmt_reag_exam_b_rec = TimetablesReportAggregatorExamBlockRecord(
            exam_block_id=rec_id,
            timetables_reag_stage=stage,
            clash_count_reag=float(value),
        )
        self._tmt_reag_exam_b_registry[rec_id] = tmt_reag_exam_b_rec
        self._tmt_reag_exam_b_audit.append(f"TMT:reag:ExamBlock:{rec_id}={value:.2f}")
        return tmt_reag_exam_b_rec

    def evaluate_exam_block_cohort(self, tmt_reag_exam_b_samples: List[float]) -> Dict[str, Any]:
        """Compute ExamBlock cohort dispersion and z-score outlier count."""
        if not tmt_reag_exam_b_samples:
            return {"entity": "ExamBlock", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_reag_exam_b_scaled = [round((v * self.TMT_EXAM_BLOCK_FACTOR) + 1.1, 4) for v in tmt_reag_exam_b_samples]
        tmt_reag_exam_b_n = len(tmt_reag_exam_b_scaled)
        tmt_reag_exam_b_mean = sum(tmt_reag_exam_b_scaled) / float(tmt_reag_exam_b_n)
        tmt_reag_exam_b_var = sum((x - tmt_reag_exam_b_mean) ** 2 for x in tmt_reag_exam_b_scaled) / float(tmt_reag_exam_b_n)
        tmt_reag_exam_b_std = math.sqrt(tmt_reag_exam_b_var) or 1e-6
        tmt_reag_exam_b_outliers = sum(1 for x in tmt_reag_exam_b_scaled if abs(x - tmt_reag_exam_b_mean) > 2.0 * tmt_reag_exam_b_std)
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "count": tmt_reag_exam_b_n,
            "mean": round(tmt_reag_exam_b_mean, 4),
            "std_dev": round(tmt_reag_exam_b_std, 4),
            "outliers": tmt_reag_exam_b_outliers,
        }

    def filter_exam_block_above_reag(self, min_clash_count: float = 25.0) -> List[TimetablesReportAggregatorExamBlockRecord]:
        """Return ExamBlock records in report_aggregator where clash_count_reag >= threshold."""
        return [r for r in self._tmt_reag_exam_b_registry.values() if r.clash_count_reag >= min_clash_count]

    def export_exam_block_snapshot_reag(self) -> str:
        """Serialize ExamBlock report_aggregator registry state as JSON snapshot."""
        tmt_reag_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_reag_stage,
                "clash_count": r.clash_count_reag,
                "score": r.compute_exam_block_score_reag(),
            }
            for r in self._tmt_reag_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "report_aggregator", "entity": "ExamBlock", "rows": tmt_reag_exam_b_rows}, indent=2)

@dataclass
class TimetablesReportAggregatorSolverTraceRecord:
    """Analytical Report Aggregator record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_reag_stage: str = "ASSIGNED"
    room_util_pct_reag: float = 24.6
    tmt_reag_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "reag", "solver_trace"])
    tmt_reag_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_reag(self, weight: float = 1.51) -> float:
        """Evaluate reag weighted room_util_pct score for SolverTrace."""
        tmt_reag_solver_raw = (self.room_util_pct_reag * weight) + 2.6
        tmt_reag_solver_clamped = max(22.0, min(136.0, tmt_reag_solver_raw))
        return round(tmt_reag_solver_clamped, 4)

    def validate_solver_trace_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace report_aggregator invariants and room_util_pct bounds [22.0, 136.0]."""
        tmt_reag_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_reag_solver_issues.append("TMT-reag-06: missing solver_trace_id")
        if self.room_util_pct_reag < 22.0 or self.room_util_pct_reag > 136.0:
            tmt_reag_solver_issues.append(f"TMT-reag-06: room_util_pct={self.room_util_pct_reag} outside [22.0, 136.0]")
        if self.timetables_reag_stage not in TMT_REPORT_AGGREGATOR_STATES:
            tmt_reag_solver_issues.append(f"TMT-reag-06: invalid stage {self.timetables_reag_stage}")
        return len(tmt_reag_solver_issues) == 0, tmt_reag_solver_issues


class TimetablesReportAggregatorSolverTraceProcessor:
    """Analytical Report Aggregator processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 136
    TMT_SOLVER_TRACE_FACTOR = 1.51

    def __init__(self):
        self._tmt_reag_solver_registry: Dict[str, TimetablesReportAggregatorSolverTraceRecord] = {}
        self._tmt_reag_solver_audit: List[str] = []

    def upsert_solver_trace_reag(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesReportAggregatorSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in report_aggregator."""
        tmt_reag_solver_rec = TimetablesReportAggregatorSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_reag_stage=stage,
            room_util_pct_reag=float(value),
        )
        self._tmt_reag_solver_registry[rec_id] = tmt_reag_solver_rec
        self._tmt_reag_solver_audit.append(f"TMT:reag:SolverTrace:{rec_id}={value:.2f}")
        return tmt_reag_solver_rec

    def smooth_solver_trace_series(self, tmt_reag_solver_series: List[float], alpha: float = 0.51) -> Dict[str, Any]:
        """Apply exponential smoothing over SolverTrace room_util_pct time series."""
        if not tmt_reag_solver_series:
            return {"entity": "SolverTrace", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        tmt_reag_solver_ema = tmt_reag_solver_series[0] * self.TMT_SOLVER_TRACE_FACTOR
        tmt_reag_solver_prev = tmt_reag_solver_ema
        for tmt_reag_solver_pt in tmt_reag_solver_series[1:]:
            tmt_reag_solver_prev = tmt_reag_solver_ema
            tmt_reag_solver_adj = (tmt_reag_solver_pt * self.TMT_SOLVER_TRACE_FACTOR) + 2.6
            tmt_reag_solver_ema = (alpha * tmt_reag_solver_adj) + ((1.0 - alpha) * tmt_reag_solver_ema)
        return {
            "entity": "SolverTrace",
            "metric": "room_util_pct",
            "ema": round(tmt_reag_solver_ema, 4),
            "slope": round(tmt_reag_solver_ema - tmt_reag_solver_prev, 4),
        }

    def filter_solver_trace_above_reag(self, min_room_util_pct: float = 39.5) -> List[TimetablesReportAggregatorSolverTraceRecord]:
        """Return SolverTrace records in report_aggregator where room_util_pct_reag >= threshold."""
        return [r for r in self._tmt_reag_solver_registry.values() if r.room_util_pct_reag >= min_room_util_pct]

    def export_solver_trace_snapshot_reag(self) -> str:
        """Serialize SolverTrace report_aggregator registry state as JSON snapshot."""
        tmt_reag_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_reag_stage,
                "room_util_pct": r.room_util_pct_reag,
                "score": r.compute_solver_trace_score_reag(),
            }
            for r in self._tmt_reag_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "report_aggregator", "entity": "SolverTrace", "rows": tmt_reag_solver_rows}, indent=2)
