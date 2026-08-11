"""Enterprise LMS Timetables: Domain Event Bus Subscriber.

Domain Code: TMT | Module: timetables.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
TMT_EVENT_BUS_SUBSCRIBER_SEED = 370
TMT_EVENT_BUS_SUBSCRIBER_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_EVENT_BUS_SUBSCRIBER_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesEventBusSubscriberDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.45
    room_util_pct: float = 1.5
    backtrack_ops: float = 20.0
    slack_min: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_event_bus_subscriber_370"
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

class TimetablesEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 470):
        self.capacity = capacity
        self._timetables_event_bus_subscriber_items: Dict[str, TimetablesEventBusSubscriberDescriptor] = {}
        self._timetables_event_bus_subscriber_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesEventBusSubscriberDescriptor) -> TimetablesEventBusSubscriberDescriptor:
        """Register CspVariable descriptor inside Timetables event_bus_subscriber."""
        uid = item.timetables_uid
        self._timetables_event_bus_subscriber_items[uid] = item
        self._timetables_event_bus_subscriber_events.append(f"TMT:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "event_bus_subscriber", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesEventBusSubscriberCspVariableRecord:
    """Domain Event Bus Subscriber record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_evbusu_stage: str = "UNBOUND"
    clash_count_evbusu: float = 23.9
    tmt_evbusu_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "evbusu", "csp_variable"])
    tmt_evbusu_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_evbusu(self, weight: float = 1.3) -> float:
        """Evaluate evbusu weighted clash_count score for CspVariable."""
        tmt_evbusu_csp_va_raw = (self.clash_count_evbusu * weight) + 2.9
        tmt_evbusu_csp_va_clamped = max(21.0, min(120.0, tmt_evbusu_csp_va_raw))
        return round(tmt_evbusu_csp_va_clamped, 4)

    def validate_csp_variable_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable event_bus_subscriber invariants and clash_count bounds [21.0, 120.0]."""
        tmt_evbusu_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_evbusu_csp_va_issues.append("TMT-evbusu-01: missing csp_variable_id")
        if self.clash_count_evbusu < 21.0 or self.clash_count_evbusu > 120.0:
            tmt_evbusu_csp_va_issues.append(f"TMT-evbusu-01: clash_count={self.clash_count_evbusu} outside [21.0, 120.0]")
        if self.timetables_evbusu_stage not in TMT_EVENT_BUS_SUBSCRIBER_STATES:
            tmt_evbusu_csp_va_issues.append(f"TMT-evbusu-01: invalid stage {self.timetables_evbusu_stage}")
        return len(tmt_evbusu_csp_va_issues) == 0, tmt_evbusu_csp_va_issues


class TimetablesEventBusSubscriberCspVariableProcessor:
    """Domain Event Bus Subscriber processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 120
    TMT_CSP_VARIABLE_FACTOR = 1.3

    def __init__(self):
        self._tmt_evbusu_csp_va_registry: Dict[str, TimetablesEventBusSubscriberCspVariableRecord] = {}
        self._tmt_evbusu_csp_va_audit: List[str] = []

    def upsert_csp_variable_evbusu(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesEventBusSubscriberCspVariableRecord:
        """Create or update CspVariable record with clash_count in event_bus_subscriber."""
        tmt_evbusu_csp_va_rec = TimetablesEventBusSubscriberCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_evbusu_stage=stage,
            clash_count_evbusu=float(value),
        )
        self._tmt_evbusu_csp_va_registry[rec_id] = tmt_evbusu_csp_va_rec
        self._tmt_evbusu_csp_va_audit.append(f"TMT:evbusu:CspVariable:{rec_id}={value:.2f}")
        return tmt_evbusu_csp_va_rec

    def audit_csp_variable_drift(self, tmt_evbusu_csp_va_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CspVariable threshold drift and integrity digest."""
        tmt_evbusu_csp_va_breaches = [x for x in tmt_evbusu_csp_va_obs if x < 21.0 or x > 120.0]
        tmt_evbusu_csp_va_digest_src = f"TMT:evbusu:CspVariable:{len(tmt_evbusu_csp_va_obs)}:{len(tmt_evbusu_csp_va_breaches)}"
        tmt_evbusu_csp_va_digest = hashlib.sha256(tmt_evbusu_csp_va_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_evbusu_csp_va_ratio = round(len(tmt_evbusu_csp_va_breaches) / float(len(tmt_evbusu_csp_va_obs)), 4) if tmt_evbusu_csp_va_obs else 0.0
        return {
            "entity": "CspVariable",
            "total": len(tmt_evbusu_csp_va_obs),
            "breaches": len(tmt_evbusu_csp_va_breaches),
            "breach_ratio": tmt_evbusu_csp_va_ratio,
            "digest": tmt_evbusu_csp_va_digest,
        }

    def filter_csp_variable_above_evbusu(self, min_clash_count: float = 21.0) -> List[TimetablesEventBusSubscriberCspVariableRecord]:
        """Return CspVariable records in event_bus_subscriber where clash_count_evbusu >= threshold."""
        return [r for r in self._tmt_evbusu_csp_va_registry.values() if r.clash_count_evbusu >= min_clash_count]

    def export_csp_variable_snapshot_evbusu(self) -> str:
        """Serialize CspVariable event_bus_subscriber registry state as JSON snapshot."""
        tmt_evbusu_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_evbusu_stage,
                "clash_count": r.clash_count_evbusu,
                "score": r.compute_csp_variable_score_evbusu(),
            }
            for r in self._tmt_evbusu_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "event_bus_subscriber", "entity": "CspVariable", "rows": tmt_evbusu_csp_va_rows}, indent=2)

@dataclass
class TimetablesEventBusSubscriberRoomCapacityRecord:
    """Domain Event Bus Subscriber record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_evbusu_stage: str = "ASSIGNED"
    room_util_pct_evbusu: float = 9.3
    tmt_evbusu_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "evbusu", "room_capacity"])
    tmt_evbusu_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_evbusu(self, weight: float = 1.47) -> float:
        """Evaluate evbusu weighted room_util_pct score for RoomCapacity."""
        tmt_evbusu_room_c_raw = (self.room_util_pct_evbusu * weight) + 2.3
        tmt_evbusu_room_c_clamped = max(7.0, min(149.0, tmt_evbusu_room_c_raw))
        return round(tmt_evbusu_room_c_clamped, 4)

    def validate_room_capacity_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity event_bus_subscriber invariants and room_util_pct bounds [7.0, 149.0]."""
        tmt_evbusu_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_evbusu_room_c_issues.append("TMT-evbusu-02: missing room_capacity_id")
        if self.room_util_pct_evbusu < 7.0 or self.room_util_pct_evbusu > 149.0:
            tmt_evbusu_room_c_issues.append(f"TMT-evbusu-02: room_util_pct={self.room_util_pct_evbusu} outside [7.0, 149.0]")
        if self.timetables_evbusu_stage not in TMT_EVENT_BUS_SUBSCRIBER_STATES:
            tmt_evbusu_room_c_issues.append(f"TMT-evbusu-02: invalid stage {self.timetables_evbusu_stage}")
        return len(tmt_evbusu_room_c_issues) == 0, tmt_evbusu_room_c_issues


class TimetablesEventBusSubscriberRoomCapacityProcessor:
    """Domain Event Bus Subscriber processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 149
    TMT_ROOM_CAPACITY_FACTOR = 1.47

    def __init__(self):
        self._tmt_evbusu_room_c_registry: Dict[str, TimetablesEventBusSubscriberRoomCapacityRecord] = {}
        self._tmt_evbusu_room_c_audit: List[str] = []

    def upsert_room_capacity_evbusu(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesEventBusSubscriberRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in event_bus_subscriber."""
        tmt_evbusu_room_c_rec = TimetablesEventBusSubscriberRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_evbusu_stage=stage,
            room_util_pct_evbusu=float(value),
        )
        self._tmt_evbusu_room_c_registry[rec_id] = tmt_evbusu_room_c_rec
        self._tmt_evbusu_room_c_audit.append(f"TMT:evbusu:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_evbusu_room_c_rec

    def entropy_room_capacity_buckets(self, tmt_evbusu_room_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoomCapacity."""
        if not tmt_evbusu_room_c_points:
            return {"entity": "RoomCapacity", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        tmt_evbusu_room_c_lo, tmt_evbusu_room_c_hi = min(tmt_evbusu_room_c_points), max(tmt_evbusu_room_c_points)
        tmt_evbusu_room_c_span = (tmt_evbusu_room_c_hi - tmt_evbusu_room_c_lo) or 1.0
        tmt_evbusu_room_c_hist = [0] * bins
        for tmt_evbusu_room_c_p in tmt_evbusu_room_c_points:
            tmt_evbusu_room_c_bi = min(bins - 1, int(((tmt_evbusu_room_c_p - tmt_evbusu_room_c_lo) / tmt_evbusu_room_c_span) * bins))
            tmt_evbusu_room_c_hist[tmt_evbusu_room_c_bi] += 1
        tmt_evbusu_room_c_tot = float(len(tmt_evbusu_room_c_points))
        tmt_evbusu_room_c_ent = -sum((c / tmt_evbusu_room_c_tot) * math.log2(c / tmt_evbusu_room_c_tot) for c in tmt_evbusu_room_c_hist if c > 0)
        return {
            "entity": "RoomCapacity",
            "bins": tmt_evbusu_room_c_hist,
            "entropy": round(tmt_evbusu_room_c_ent, 4),
        }

    def filter_room_capacity_above_evbusu(self, min_room_util_pct: float = 10.5) -> List[TimetablesEventBusSubscriberRoomCapacityRecord]:
        """Return RoomCapacity records in event_bus_subscriber where room_util_pct_evbusu >= threshold."""
        return [r for r in self._tmt_evbusu_room_c_registry.values() if r.room_util_pct_evbusu >= min_room_util_pct]

    def export_room_capacity_snapshot_evbusu(self) -> str:
        """Serialize RoomCapacity event_bus_subscriber registry state as JSON snapshot."""
        tmt_evbusu_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_evbusu_stage,
                "room_util_pct": r.room_util_pct_evbusu,
                "score": r.compute_room_capacity_score_evbusu(),
            }
            for r in self._tmt_evbusu_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "event_bus_subscriber", "entity": "RoomCapacity", "rows": tmt_evbusu_room_c_rows}, indent=2)

@dataclass
class TimetablesEventBusSubscriberClashEdgeRecord:
    """Domain Event Bus Subscriber record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_evbusu_stage: str = "SOLVED"
    backtrack_ops_evbusu: float = 19.7
    tmt_evbusu_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "evbusu", "clash_edge"])
    tmt_evbusu_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_evbusu(self, weight: float = 1.64) -> float:
        """Evaluate evbusu weighted backtrack_ops score for ClashEdge."""
        tmt_evbusu_clash__raw = (self.backtrack_ops_evbusu * weight) + 1.7
        tmt_evbusu_clash__clamped = max(18.0, min(178.0, tmt_evbusu_clash__raw))
        return round(tmt_evbusu_clash__clamped, 4)

    def validate_clash_edge_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge event_bus_subscriber invariants and backtrack_ops bounds [18.0, 178.0]."""
        tmt_evbusu_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_evbusu_clash__issues.append("TMT-evbusu-03: missing clash_edge_id")
        if self.backtrack_ops_evbusu < 18.0 or self.backtrack_ops_evbusu > 178.0:
            tmt_evbusu_clash__issues.append(f"TMT-evbusu-03: backtrack_ops={self.backtrack_ops_evbusu} outside [18.0, 178.0]")
        if self.timetables_evbusu_stage not in TMT_EVENT_BUS_SUBSCRIBER_STATES:
            tmt_evbusu_clash__issues.append(f"TMT-evbusu-03: invalid stage {self.timetables_evbusu_stage}")
        return len(tmt_evbusu_clash__issues) == 0, tmt_evbusu_clash__issues


class TimetablesEventBusSubscriberClashEdgeProcessor:
    """Domain Event Bus Subscriber processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 178
    TMT_CLASH_EDGE_FACTOR = 1.64

    def __init__(self):
        self._tmt_evbusu_clash__registry: Dict[str, TimetablesEventBusSubscriberClashEdgeRecord] = {}
        self._tmt_evbusu_clash__audit: List[str] = []

    def upsert_clash_edge_evbusu(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesEventBusSubscriberClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in event_bus_subscriber."""
        tmt_evbusu_clash__rec = TimetablesEventBusSubscriberClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_evbusu_stage=stage,
            backtrack_ops_evbusu=float(value),
        )
        self._tmt_evbusu_clash__registry[rec_id] = tmt_evbusu_clash__rec
        self._tmt_evbusu_clash__audit.append(f"TMT:evbusu:ClashEdge:{rec_id}={value:.2f}")
        return tmt_evbusu_clash__rec

    def evaluate_clash_edge_cohort(self, tmt_evbusu_clash__samples: List[float]) -> Dict[str, Any]:
        """Compute ClashEdge cohort dispersion and z-score outlier count."""
        if not tmt_evbusu_clash__samples:
            return {"entity": "ClashEdge", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_evbusu_clash__scaled = [round((v * self.TMT_CLASH_EDGE_FACTOR) + 1.7, 4) for v in tmt_evbusu_clash__samples]
        tmt_evbusu_clash__n = len(tmt_evbusu_clash__scaled)
        tmt_evbusu_clash__mean = sum(tmt_evbusu_clash__scaled) / float(tmt_evbusu_clash__n)
        tmt_evbusu_clash__var = sum((x - tmt_evbusu_clash__mean) ** 2 for x in tmt_evbusu_clash__scaled) / float(tmt_evbusu_clash__n)
        tmt_evbusu_clash__std = math.sqrt(tmt_evbusu_clash__var) or 1e-6
        tmt_evbusu_clash__outliers = sum(1 for x in tmt_evbusu_clash__scaled if abs(x - tmt_evbusu_clash__mean) > 2.0 * tmt_evbusu_clash__std)
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "count": tmt_evbusu_clash__n,
            "mean": round(tmt_evbusu_clash__mean, 4),
            "std_dev": round(tmt_evbusu_clash__std, 4),
            "outliers": tmt_evbusu_clash__outliers,
        }

    def filter_clash_edge_above_evbusu(self, min_backtrack_ops: float = 25.0) -> List[TimetablesEventBusSubscriberClashEdgeRecord]:
        """Return ClashEdge records in event_bus_subscriber where backtrack_ops_evbusu >= threshold."""
        return [r for r in self._tmt_evbusu_clash__registry.values() if r.backtrack_ops_evbusu >= min_backtrack_ops]

    def export_clash_edge_snapshot_evbusu(self) -> str:
        """Serialize ClashEdge event_bus_subscriber registry state as JSON snapshot."""
        tmt_evbusu_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_evbusu_stage,
                "backtrack_ops": r.backtrack_ops_evbusu,
                "score": r.compute_clash_edge_score_evbusu(),
            }
            for r in self._tmt_evbusu_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "event_bus_subscriber", "entity": "ClashEdge", "rows": tmt_evbusu_clash__rows}, indent=2)

@dataclass
class TimetablesEventBusSubscriberTimeSlotGridRecord:
    """Domain Event Bus Subscriber record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_evbusu_stage: str = "PUBLISHED"
    slack_min_evbusu: float = 5.1
    tmt_evbusu_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "evbusu", "time_slot_grid"])
    tmt_evbusu_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_evbusu(self, weight: float = 1.81) -> float:
        """Evaluate evbusu weighted slack_min score for TimeSlotGrid."""
        tmt_evbusu_time_s_raw = (self.slack_min_evbusu * weight) + 1.1
        tmt_evbusu_time_s_clamped = max(4.0, min(57.0, tmt_evbusu_time_s_raw))
        return round(tmt_evbusu_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid event_bus_subscriber invariants and slack_min bounds [4.0, 57.0]."""
        tmt_evbusu_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_evbusu_time_s_issues.append("TMT-evbusu-04: missing time_slot_grid_id")
        if self.slack_min_evbusu < 4.0 or self.slack_min_evbusu > 57.0:
            tmt_evbusu_time_s_issues.append(f"TMT-evbusu-04: slack_min={self.slack_min_evbusu} outside [4.0, 57.0]")
        if self.timetables_evbusu_stage not in TMT_EVENT_BUS_SUBSCRIBER_STATES:
            tmt_evbusu_time_s_issues.append(f"TMT-evbusu-04: invalid stage {self.timetables_evbusu_stage}")
        return len(tmt_evbusu_time_s_issues) == 0, tmt_evbusu_time_s_issues


class TimetablesEventBusSubscriberTimeSlotGridProcessor:
    """Domain Event Bus Subscriber processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 57
    TMT_TIME_SLOT_GRID_FACTOR = 1.81

    def __init__(self):
        self._tmt_evbusu_time_s_registry: Dict[str, TimetablesEventBusSubscriberTimeSlotGridRecord] = {}
        self._tmt_evbusu_time_s_audit: List[str] = []

    def upsert_time_slot_grid_evbusu(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesEventBusSubscriberTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in event_bus_subscriber."""
        tmt_evbusu_time_s_rec = TimetablesEventBusSubscriberTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_evbusu_stage=stage,
            slack_min_evbusu=float(value),
        )
        self._tmt_evbusu_time_s_registry[rec_id] = tmt_evbusu_time_s_rec
        self._tmt_evbusu_time_s_audit.append(f"TMT:evbusu:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_evbusu_time_s_rec

    def smooth_time_slot_grid_series(self, tmt_evbusu_time_s_series: List[float], alpha: float = 0.28) -> Dict[str, Any]:
        """Apply exponential smoothing over TimeSlotGrid slack_min time series."""
        if not tmt_evbusu_time_s_series:
            return {"entity": "TimeSlotGrid", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        tmt_evbusu_time_s_ema = tmt_evbusu_time_s_series[0] * self.TMT_TIME_SLOT_GRID_FACTOR
        tmt_evbusu_time_s_prev = tmt_evbusu_time_s_ema
        for tmt_evbusu_time_s_pt in tmt_evbusu_time_s_series[1:]:
            tmt_evbusu_time_s_prev = tmt_evbusu_time_s_ema
            tmt_evbusu_time_s_adj = (tmt_evbusu_time_s_pt * self.TMT_TIME_SLOT_GRID_FACTOR) + 1.1
            tmt_evbusu_time_s_ema = (alpha * tmt_evbusu_time_s_adj) + ((1.0 - alpha) * tmt_evbusu_time_s_ema)
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "ema": round(tmt_evbusu_time_s_ema, 4),
            "slope": round(tmt_evbusu_time_s_ema - tmt_evbusu_time_s_prev, 4),
        }

    def filter_time_slot_grid_above_evbusu(self, min_slack_min: float = 14.5) -> List[TimetablesEventBusSubscriberTimeSlotGridRecord]:
        """Return TimeSlotGrid records in event_bus_subscriber where slack_min_evbusu >= threshold."""
        return [r for r in self._tmt_evbusu_time_s_registry.values() if r.slack_min_evbusu >= min_slack_min]

    def export_time_slot_grid_snapshot_evbusu(self) -> str:
        """Serialize TimeSlotGrid event_bus_subscriber registry state as JSON snapshot."""
        tmt_evbusu_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_evbusu_stage,
                "slack_min": r.slack_min_evbusu,
                "score": r.compute_time_slot_grid_score_evbusu(),
            }
            for r in self._tmt_evbusu_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "event_bus_subscriber", "entity": "TimeSlotGrid", "rows": tmt_evbusu_time_s_rows}, indent=2)

@dataclass
class TimetablesEventBusSubscriberExamBlockRecord:
    """Domain Event Bus Subscriber record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_evbusu_stage: str = "UNBOUND"
    clash_count_evbusu: float = 15.5
    tmt_evbusu_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "evbusu", "exam_block"])
    tmt_evbusu_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_evbusu(self, weight: float = 1.13) -> float:
        """Evaluate evbusu weighted clash_count score for ExamBlock."""
        tmt_evbusu_exam_b_raw = (self.clash_count_evbusu * weight) + 0.5
        tmt_evbusu_exam_b_clamped = max(15.0, min(86.0, tmt_evbusu_exam_b_raw))
        return round(tmt_evbusu_exam_b_clamped, 4)

    def validate_exam_block_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock event_bus_subscriber invariants and clash_count bounds [15.0, 86.0]."""
        tmt_evbusu_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_evbusu_exam_b_issues.append("TMT-evbusu-05: missing exam_block_id")
        if self.clash_count_evbusu < 15.0 or self.clash_count_evbusu > 86.0:
            tmt_evbusu_exam_b_issues.append(f"TMT-evbusu-05: clash_count={self.clash_count_evbusu} outside [15.0, 86.0]")
        if self.timetables_evbusu_stage not in TMT_EVENT_BUS_SUBSCRIBER_STATES:
            tmt_evbusu_exam_b_issues.append(f"TMT-evbusu-05: invalid stage {self.timetables_evbusu_stage}")
        return len(tmt_evbusu_exam_b_issues) == 0, tmt_evbusu_exam_b_issues


class TimetablesEventBusSubscriberExamBlockProcessor:
    """Domain Event Bus Subscriber processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 86
    TMT_EXAM_BLOCK_FACTOR = 1.13

    def __init__(self):
        self._tmt_evbusu_exam_b_registry: Dict[str, TimetablesEventBusSubscriberExamBlockRecord] = {}
        self._tmt_evbusu_exam_b_audit: List[str] = []

    def upsert_exam_block_evbusu(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesEventBusSubscriberExamBlockRecord:
        """Create or update ExamBlock record with clash_count in event_bus_subscriber."""
        tmt_evbusu_exam_b_rec = TimetablesEventBusSubscriberExamBlockRecord(
            exam_block_id=rec_id,
            timetables_evbusu_stage=stage,
            clash_count_evbusu=float(value),
        )
        self._tmt_evbusu_exam_b_registry[rec_id] = tmt_evbusu_exam_b_rec
        self._tmt_evbusu_exam_b_audit.append(f"TMT:evbusu:ExamBlock:{rec_id}={value:.2f}")
        return tmt_evbusu_exam_b_rec

    def quantiles_exam_block_band(self, tmt_evbusu_exam_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExamBlock clash_count."""
        if not tmt_evbusu_exam_b_values:
            return {"entity": "ExamBlock", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_evbusu_exam_b_sorted = sorted(round(v * self.TMT_EXAM_BLOCK_FACTOR + 0.5, 4) for v in tmt_evbusu_exam_b_values)
        tmt_evbusu_exam_b_k = len(tmt_evbusu_exam_b_sorted) - 1
        tmt_evbusu_exam_b_p25 = tmt_evbusu_exam_b_sorted[int(0.25 * tmt_evbusu_exam_b_k)]
        tmt_evbusu_exam_b_p50 = tmt_evbusu_exam_b_sorted[int(0.50 * tmt_evbusu_exam_b_k)]
        tmt_evbusu_exam_b_p90 = tmt_evbusu_exam_b_sorted[int(0.90 * tmt_evbusu_exam_b_k)]
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "p25": tmt_evbusu_exam_b_p25,
            "p50": tmt_evbusu_exam_b_p50,
            "p90": tmt_evbusu_exam_b_p90,
        }

    def filter_exam_block_above_evbusu(self, min_clash_count: float = 29.0) -> List[TimetablesEventBusSubscriberExamBlockRecord]:
        """Return ExamBlock records in event_bus_subscriber where clash_count_evbusu >= threshold."""
        return [r for r in self._tmt_evbusu_exam_b_registry.values() if r.clash_count_evbusu >= min_clash_count]

    def export_exam_block_snapshot_evbusu(self) -> str:
        """Serialize ExamBlock event_bus_subscriber registry state as JSON snapshot."""
        tmt_evbusu_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_evbusu_stage,
                "clash_count": r.clash_count_evbusu,
                "score": r.compute_exam_block_score_evbusu(),
            }
            for r in self._tmt_evbusu_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "event_bus_subscriber", "entity": "ExamBlock", "rows": tmt_evbusu_exam_b_rows}, indent=2)

@dataclass
class TimetablesEventBusSubscriberSolverTraceRecord:
    """Domain Event Bus Subscriber record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_evbusu_stage: str = "ASSIGNED"
    room_util_pct_evbusu: float = 5.6
    tmt_evbusu_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "evbusu", "solver_trace"])
    tmt_evbusu_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_evbusu(self, weight: float = 1.3) -> float:
        """Evaluate evbusu weighted room_util_pct score for SolverTrace."""
        tmt_evbusu_solver_raw = (self.room_util_pct_evbusu * weight) + 4.6
        tmt_evbusu_solver_clamped = max(1.0, min(115.0, tmt_evbusu_solver_raw))
        return round(tmt_evbusu_solver_clamped, 4)

    def validate_solver_trace_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace event_bus_subscriber invariants and room_util_pct bounds [1.0, 115.0]."""
        tmt_evbusu_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_evbusu_solver_issues.append("TMT-evbusu-06: missing solver_trace_id")
        if self.room_util_pct_evbusu < 1.0 or self.room_util_pct_evbusu > 115.0:
            tmt_evbusu_solver_issues.append(f"TMT-evbusu-06: room_util_pct={self.room_util_pct_evbusu} outside [1.0, 115.0]")
        if self.timetables_evbusu_stage not in TMT_EVENT_BUS_SUBSCRIBER_STATES:
            tmt_evbusu_solver_issues.append(f"TMT-evbusu-06: invalid stage {self.timetables_evbusu_stage}")
        return len(tmt_evbusu_solver_issues) == 0, tmt_evbusu_solver_issues


class TimetablesEventBusSubscriberSolverTraceProcessor:
    """Domain Event Bus Subscriber processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 115
    TMT_SOLVER_TRACE_FACTOR = 1.3

    def __init__(self):
        self._tmt_evbusu_solver_registry: Dict[str, TimetablesEventBusSubscriberSolverTraceRecord] = {}
        self._tmt_evbusu_solver_audit: List[str] = []

    def upsert_solver_trace_evbusu(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesEventBusSubscriberSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in event_bus_subscriber."""
        tmt_evbusu_solver_rec = TimetablesEventBusSubscriberSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_evbusu_stage=stage,
            room_util_pct_evbusu=float(value),
        )
        self._tmt_evbusu_solver_registry[rec_id] = tmt_evbusu_solver_rec
        self._tmt_evbusu_solver_audit.append(f"TMT:evbusu:SolverTrace:{rec_id}={value:.2f}")
        return tmt_evbusu_solver_rec

    def audit_solver_trace_drift(self, tmt_evbusu_solver_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SolverTrace threshold drift and integrity digest."""
        tmt_evbusu_solver_breaches = [x for x in tmt_evbusu_solver_obs if x < 1.0 or x > 115.0]
        tmt_evbusu_solver_digest_src = f"TMT:evbusu:SolverTrace:{len(tmt_evbusu_solver_obs)}:{len(tmt_evbusu_solver_breaches)}"
        tmt_evbusu_solver_digest = hashlib.sha256(tmt_evbusu_solver_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_evbusu_solver_ratio = round(len(tmt_evbusu_solver_breaches) / float(len(tmt_evbusu_solver_obs)), 4) if tmt_evbusu_solver_obs else 0.0
        return {
            "entity": "SolverTrace",
            "total": len(tmt_evbusu_solver_obs),
            "breaches": len(tmt_evbusu_solver_breaches),
            "breach_ratio": tmt_evbusu_solver_ratio,
            "digest": tmt_evbusu_solver_digest,
        }

    def filter_solver_trace_above_evbusu(self, min_room_util_pct: float = 18.5) -> List[TimetablesEventBusSubscriberSolverTraceRecord]:
        """Return SolverTrace records in event_bus_subscriber where room_util_pct_evbusu >= threshold."""
        return [r for r in self._tmt_evbusu_solver_registry.values() if r.room_util_pct_evbusu >= min_room_util_pct]

    def export_solver_trace_snapshot_evbusu(self) -> str:
        """Serialize SolverTrace event_bus_subscriber registry state as JSON snapshot."""
        tmt_evbusu_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_evbusu_stage,
                "room_util_pct": r.room_util_pct_evbusu,
                "score": r.compute_solver_trace_score_evbusu(),
            }
            for r in self._tmt_evbusu_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "event_bus_subscriber", "entity": "SolverTrace", "rows": tmt_evbusu_solver_rows}, indent=2)
