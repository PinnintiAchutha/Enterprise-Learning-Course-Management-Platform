"""Enterprise LMS Timetables: Alert & Notification Dispatcher.

Domain Code: TMT | Module: timetables.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_NOTIFICATION_DISPATCHER_VERSION = "2.6.8"
TMT_NOTIFICATION_DISPATCHER_SEED = 468
TMT_NOTIFICATION_DISPATCHER_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_NOTIFICATION_DISPATCHER_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesNotificationDispatcherDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.43
    room_util_pct: float = 1.9
    backtrack_ops: float = 28.0
    slack_min: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_notification_dispatcher_468"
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

class TimetablesNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 168):
        self.capacity = capacity
        self._timetables_notification_dispatcher_items: Dict[str, TimetablesNotificationDispatcherDescriptor] = {}
        self._timetables_notification_dispatcher_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesNotificationDispatcherDescriptor) -> TimetablesNotificationDispatcherDescriptor:
        """Register CspVariable descriptor inside Timetables notification_dispatcher."""
        uid = item.timetables_uid
        self._timetables_notification_dispatcher_items[uid] = item
        self._timetables_notification_dispatcher_events.append(f"TMT:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_notification_dispatcher_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "notification_dispatcher", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesNotificationDispatcherCspVariableRecord:
    """Alert & Notification Dispatcher record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_nodi_stage: str = "UNBOUND"
    clash_count_nodi: float = 23.1
    tmt_nodi_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "nodi", "csp_variable"])
    tmt_nodi_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_nodi(self, weight: float = 1.43) -> float:
        """Evaluate nodi weighted clash_count score for CspVariable."""
        tmt_nodi_csp_va_raw = (self.clash_count_nodi * weight) + 4.1
        tmt_nodi_csp_va_clamped = max(19.0, min(68.0, tmt_nodi_csp_va_raw))
        return round(tmt_nodi_csp_va_clamped, 4)

    def validate_csp_variable_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable notification_dispatcher invariants and clash_count bounds [19.0, 68.0]."""
        tmt_nodi_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_nodi_csp_va_issues.append("TMT-nodi-01: missing csp_variable_id")
        if self.clash_count_nodi < 19.0 or self.clash_count_nodi > 68.0:
            tmt_nodi_csp_va_issues.append(f"TMT-nodi-01: clash_count={self.clash_count_nodi} outside [19.0, 68.0]")
        if self.timetables_nodi_stage not in TMT_NOTIFICATION_DISPATCHER_STATES:
            tmt_nodi_csp_va_issues.append(f"TMT-nodi-01: invalid stage {self.timetables_nodi_stage}")
        return len(tmt_nodi_csp_va_issues) == 0, tmt_nodi_csp_va_issues


class TimetablesNotificationDispatcherCspVariableProcessor:
    """Alert & Notification Dispatcher processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 68
    TMT_CSP_VARIABLE_FACTOR = 1.43

    def __init__(self):
        self._tmt_nodi_csp_va_registry: Dict[str, TimetablesNotificationDispatcherCspVariableRecord] = {}
        self._tmt_nodi_csp_va_audit: List[str] = []

    def upsert_csp_variable_nodi(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesNotificationDispatcherCspVariableRecord:
        """Create or update CspVariable record with clash_count in notification_dispatcher."""
        tmt_nodi_csp_va_rec = TimetablesNotificationDispatcherCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_nodi_stage=stage,
            clash_count_nodi=float(value),
        )
        self._tmt_nodi_csp_va_registry[rec_id] = tmt_nodi_csp_va_rec
        self._tmt_nodi_csp_va_audit.append(f"TMT:nodi:CspVariable:{rec_id}={value:.2f}")
        return tmt_nodi_csp_va_rec

    def quantiles_csp_variable_band(self, tmt_nodi_csp_va_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CspVariable clash_count."""
        if not tmt_nodi_csp_va_values:
            return {"entity": "CspVariable", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_nodi_csp_va_sorted = sorted(round(v * self.TMT_CSP_VARIABLE_FACTOR + 4.1, 4) for v in tmt_nodi_csp_va_values)
        tmt_nodi_csp_va_k = len(tmt_nodi_csp_va_sorted) - 1
        tmt_nodi_csp_va_p25 = tmt_nodi_csp_va_sorted[int(0.25 * tmt_nodi_csp_va_k)]
        tmt_nodi_csp_va_p50 = tmt_nodi_csp_va_sorted[int(0.50 * tmt_nodi_csp_va_k)]
        tmt_nodi_csp_va_p90 = tmt_nodi_csp_va_sorted[int(0.90 * tmt_nodi_csp_va_k)]
        return {
            "entity": "CspVariable",
            "metric": "clash_count",
            "p25": tmt_nodi_csp_va_p25,
            "p50": tmt_nodi_csp_va_p50,
            "p90": tmt_nodi_csp_va_p90,
        }

    def filter_csp_variable_above_nodi(self, min_clash_count: float = 19.0) -> List[TimetablesNotificationDispatcherCspVariableRecord]:
        """Return CspVariable records in notification_dispatcher where clash_count_nodi >= threshold."""
        return [r for r in self._tmt_nodi_csp_va_registry.values() if r.clash_count_nodi >= min_clash_count]

    def export_csp_variable_snapshot_nodi(self) -> str:
        """Serialize CspVariable notification_dispatcher registry state as JSON snapshot."""
        tmt_nodi_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_nodi_stage,
                "clash_count": r.clash_count_nodi,
                "score": r.compute_csp_variable_score_nodi(),
            }
            for r in self._tmt_nodi_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "notification_dispatcher", "entity": "CspVariable", "rows": tmt_nodi_csp_va_rows}, indent=2)

@dataclass
class TimetablesNotificationDispatcherRoomCapacityRecord:
    """Alert & Notification Dispatcher record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_nodi_stage: str = "ASSIGNED"
    room_util_pct_nodi: float = 8.9
    tmt_nodi_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "nodi", "room_capacity"])
    tmt_nodi_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_nodi(self, weight: float = 1.6) -> float:
        """Evaluate nodi weighted room_util_pct score for RoomCapacity."""
        tmt_nodi_room_c_raw = (self.room_util_pct_nodi * weight) + 3.9
        tmt_nodi_room_c_clamped = max(5.0, min(97.0, tmt_nodi_room_c_raw))
        return round(tmt_nodi_room_c_clamped, 4)

    def validate_room_capacity_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity notification_dispatcher invariants and room_util_pct bounds [5.0, 97.0]."""
        tmt_nodi_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_nodi_room_c_issues.append("TMT-nodi-02: missing room_capacity_id")
        if self.room_util_pct_nodi < 5.0 or self.room_util_pct_nodi > 97.0:
            tmt_nodi_room_c_issues.append(f"TMT-nodi-02: room_util_pct={self.room_util_pct_nodi} outside [5.0, 97.0]")
        if self.timetables_nodi_stage not in TMT_NOTIFICATION_DISPATCHER_STATES:
            tmt_nodi_room_c_issues.append(f"TMT-nodi-02: invalid stage {self.timetables_nodi_stage}")
        return len(tmt_nodi_room_c_issues) == 0, tmt_nodi_room_c_issues


class TimetablesNotificationDispatcherRoomCapacityProcessor:
    """Alert & Notification Dispatcher processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 97
    TMT_ROOM_CAPACITY_FACTOR = 1.6

    def __init__(self):
        self._tmt_nodi_room_c_registry: Dict[str, TimetablesNotificationDispatcherRoomCapacityRecord] = {}
        self._tmt_nodi_room_c_audit: List[str] = []

    def upsert_room_capacity_nodi(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesNotificationDispatcherRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in notification_dispatcher."""
        tmt_nodi_room_c_rec = TimetablesNotificationDispatcherRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_nodi_stage=stage,
            room_util_pct_nodi=float(value),
        )
        self._tmt_nodi_room_c_registry[rec_id] = tmt_nodi_room_c_rec
        self._tmt_nodi_room_c_audit.append(f"TMT:nodi:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_nodi_room_c_rec

    def audit_room_capacity_drift(self, tmt_nodi_room_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoomCapacity threshold drift and integrity digest."""
        tmt_nodi_room_c_breaches = [x for x in tmt_nodi_room_c_obs if x < 5.0 or x > 97.0]
        tmt_nodi_room_c_digest_src = f"TMT:nodi:RoomCapacity:{len(tmt_nodi_room_c_obs)}:{len(tmt_nodi_room_c_breaches)}"
        tmt_nodi_room_c_digest = hashlib.sha256(tmt_nodi_room_c_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_nodi_room_c_ratio = round(len(tmt_nodi_room_c_breaches) / float(len(tmt_nodi_room_c_obs)), 4) if tmt_nodi_room_c_obs else 0.0
        return {
            "entity": "RoomCapacity",
            "total": len(tmt_nodi_room_c_obs),
            "breaches": len(tmt_nodi_room_c_breaches),
            "breach_ratio": tmt_nodi_room_c_ratio,
            "digest": tmt_nodi_room_c_digest,
        }

    def filter_room_capacity_above_nodi(self, min_room_util_pct: float = 8.5) -> List[TimetablesNotificationDispatcherRoomCapacityRecord]:
        """Return RoomCapacity records in notification_dispatcher where room_util_pct_nodi >= threshold."""
        return [r for r in self._tmt_nodi_room_c_registry.values() if r.room_util_pct_nodi >= min_room_util_pct]

    def export_room_capacity_snapshot_nodi(self) -> str:
        """Serialize RoomCapacity notification_dispatcher registry state as JSON snapshot."""
        tmt_nodi_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_nodi_stage,
                "room_util_pct": r.room_util_pct_nodi,
                "score": r.compute_room_capacity_score_nodi(),
            }
            for r in self._tmt_nodi_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "notification_dispatcher", "entity": "RoomCapacity", "rows": tmt_nodi_room_c_rows}, indent=2)

@dataclass
class TimetablesNotificationDispatcherClashEdgeRecord:
    """Alert & Notification Dispatcher record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_nodi_stage: str = "SOLVED"
    backtrack_ops_nodi: float = 19.7
    tmt_nodi_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "nodi", "clash_edge"])
    tmt_nodi_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_nodi(self, weight: float = 1.77) -> float:
        """Evaluate nodi weighted backtrack_ops score for ClashEdge."""
        tmt_nodi_clash__raw = (self.backtrack_ops_nodi * weight) + 3.7
        tmt_nodi_clash__clamped = max(16.0, min(126.0, tmt_nodi_clash__raw))
        return round(tmt_nodi_clash__clamped, 4)

    def validate_clash_edge_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge notification_dispatcher invariants and backtrack_ops bounds [16.0, 126.0]."""
        tmt_nodi_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_nodi_clash__issues.append("TMT-nodi-03: missing clash_edge_id")
        if self.backtrack_ops_nodi < 16.0 or self.backtrack_ops_nodi > 126.0:
            tmt_nodi_clash__issues.append(f"TMT-nodi-03: backtrack_ops={self.backtrack_ops_nodi} outside [16.0, 126.0]")
        if self.timetables_nodi_stage not in TMT_NOTIFICATION_DISPATCHER_STATES:
            tmt_nodi_clash__issues.append(f"TMT-nodi-03: invalid stage {self.timetables_nodi_stage}")
        return len(tmt_nodi_clash__issues) == 0, tmt_nodi_clash__issues


class TimetablesNotificationDispatcherClashEdgeProcessor:
    """Alert & Notification Dispatcher processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 126
    TMT_CLASH_EDGE_FACTOR = 1.77

    def __init__(self):
        self._tmt_nodi_clash__registry: Dict[str, TimetablesNotificationDispatcherClashEdgeRecord] = {}
        self._tmt_nodi_clash__audit: List[str] = []

    def upsert_clash_edge_nodi(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesNotificationDispatcherClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in notification_dispatcher."""
        tmt_nodi_clash__rec = TimetablesNotificationDispatcherClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_nodi_stage=stage,
            backtrack_ops_nodi=float(value),
        )
        self._tmt_nodi_clash__registry[rec_id] = tmt_nodi_clash__rec
        self._tmt_nodi_clash__audit.append(f"TMT:nodi:ClashEdge:{rec_id}={value:.2f}")
        return tmt_nodi_clash__rec

    def entropy_clash_edge_buckets(self, tmt_nodi_clash__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ClashEdge."""
        if not tmt_nodi_clash__points:
            return {"entity": "ClashEdge", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        tmt_nodi_clash__lo, tmt_nodi_clash__hi = min(tmt_nodi_clash__points), max(tmt_nodi_clash__points)
        tmt_nodi_clash__span = (tmt_nodi_clash__hi - tmt_nodi_clash__lo) or 1.0
        tmt_nodi_clash__hist = [0] * bins
        for tmt_nodi_clash__p in tmt_nodi_clash__points:
            tmt_nodi_clash__bi = min(bins - 1, int(((tmt_nodi_clash__p - tmt_nodi_clash__lo) / tmt_nodi_clash__span) * bins))
            tmt_nodi_clash__hist[tmt_nodi_clash__bi] += 1
        tmt_nodi_clash__tot = float(len(tmt_nodi_clash__points))
        tmt_nodi_clash__ent = -sum((c / tmt_nodi_clash__tot) * math.log2(c / tmt_nodi_clash__tot) for c in tmt_nodi_clash__hist if c > 0)
        return {
            "entity": "ClashEdge",
            "bins": tmt_nodi_clash__hist,
            "entropy": round(tmt_nodi_clash__ent, 4),
        }

    def filter_clash_edge_above_nodi(self, min_backtrack_ops: float = 23.0) -> List[TimetablesNotificationDispatcherClashEdgeRecord]:
        """Return ClashEdge records in notification_dispatcher where backtrack_ops_nodi >= threshold."""
        return [r for r in self._tmt_nodi_clash__registry.values() if r.backtrack_ops_nodi >= min_backtrack_ops]

    def export_clash_edge_snapshot_nodi(self) -> str:
        """Serialize ClashEdge notification_dispatcher registry state as JSON snapshot."""
        tmt_nodi_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_nodi_stage,
                "backtrack_ops": r.backtrack_ops_nodi,
                "score": r.compute_clash_edge_score_nodi(),
            }
            for r in self._tmt_nodi_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "notification_dispatcher", "entity": "ClashEdge", "rows": tmt_nodi_clash__rows}, indent=2)

@dataclass
class TimetablesNotificationDispatcherTimeSlotGridRecord:
    """Alert & Notification Dispatcher record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_nodi_stage: str = "PUBLISHED"
    slack_min_nodi: float = 5.5
    tmt_nodi_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "nodi", "time_slot_grid"])
    tmt_nodi_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_nodi(self, weight: float = 1.09) -> float:
        """Evaluate nodi weighted slack_min score for TimeSlotGrid."""
        tmt_nodi_time_s_raw = (self.slack_min_nodi * weight) + 3.5
        tmt_nodi_time_s_clamped = max(2.0, min(155.0, tmt_nodi_time_s_raw))
        return round(tmt_nodi_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid notification_dispatcher invariants and slack_min bounds [2.0, 155.0]."""
        tmt_nodi_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_nodi_time_s_issues.append("TMT-nodi-04: missing time_slot_grid_id")
        if self.slack_min_nodi < 2.0 or self.slack_min_nodi > 155.0:
            tmt_nodi_time_s_issues.append(f"TMT-nodi-04: slack_min={self.slack_min_nodi} outside [2.0, 155.0]")
        if self.timetables_nodi_stage not in TMT_NOTIFICATION_DISPATCHER_STATES:
            tmt_nodi_time_s_issues.append(f"TMT-nodi-04: invalid stage {self.timetables_nodi_stage}")
        return len(tmt_nodi_time_s_issues) == 0, tmt_nodi_time_s_issues


class TimetablesNotificationDispatcherTimeSlotGridProcessor:
    """Alert & Notification Dispatcher processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 155
    TMT_TIME_SLOT_GRID_FACTOR = 1.09

    def __init__(self):
        self._tmt_nodi_time_s_registry: Dict[str, TimetablesNotificationDispatcherTimeSlotGridRecord] = {}
        self._tmt_nodi_time_s_audit: List[str] = []

    def upsert_time_slot_grid_nodi(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesNotificationDispatcherTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in notification_dispatcher."""
        tmt_nodi_time_s_rec = TimetablesNotificationDispatcherTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_nodi_stage=stage,
            slack_min_nodi=float(value),
        )
        self._tmt_nodi_time_s_registry[rec_id] = tmt_nodi_time_s_rec
        self._tmt_nodi_time_s_audit.append(f"TMT:nodi:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_nodi_time_s_rec

    def evaluate_time_slot_grid_cohort(self, tmt_nodi_time_s_samples: List[float]) -> Dict[str, Any]:
        """Compute TimeSlotGrid cohort dispersion and z-score outlier count."""
        if not tmt_nodi_time_s_samples:
            return {"entity": "TimeSlotGrid", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_nodi_time_s_scaled = [round((v * self.TMT_TIME_SLOT_GRID_FACTOR) + 3.5, 4) for v in tmt_nodi_time_s_samples]
        tmt_nodi_time_s_n = len(tmt_nodi_time_s_scaled)
        tmt_nodi_time_s_mean = sum(tmt_nodi_time_s_scaled) / float(tmt_nodi_time_s_n)
        tmt_nodi_time_s_var = sum((x - tmt_nodi_time_s_mean) ** 2 for x in tmt_nodi_time_s_scaled) / float(tmt_nodi_time_s_n)
        tmt_nodi_time_s_std = math.sqrt(tmt_nodi_time_s_var) or 1e-6
        tmt_nodi_time_s_outliers = sum(1 for x in tmt_nodi_time_s_scaled if abs(x - tmt_nodi_time_s_mean) > 2.0 * tmt_nodi_time_s_std)
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "count": tmt_nodi_time_s_n,
            "mean": round(tmt_nodi_time_s_mean, 4),
            "std_dev": round(tmt_nodi_time_s_std, 4),
            "outliers": tmt_nodi_time_s_outliers,
        }

    def filter_time_slot_grid_above_nodi(self, min_slack_min: float = 12.5) -> List[TimetablesNotificationDispatcherTimeSlotGridRecord]:
        """Return TimeSlotGrid records in notification_dispatcher where slack_min_nodi >= threshold."""
        return [r for r in self._tmt_nodi_time_s_registry.values() if r.slack_min_nodi >= min_slack_min]

    def export_time_slot_grid_snapshot_nodi(self) -> str:
        """Serialize TimeSlotGrid notification_dispatcher registry state as JSON snapshot."""
        tmt_nodi_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_nodi_stage,
                "slack_min": r.slack_min_nodi,
                "score": r.compute_time_slot_grid_score_nodi(),
            }
            for r in self._tmt_nodi_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "notification_dispatcher", "entity": "TimeSlotGrid", "rows": tmt_nodi_time_s_rows}, indent=2)

@dataclass
class TimetablesNotificationDispatcherExamBlockRecord:
    """Alert & Notification Dispatcher record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_nodi_stage: str = "UNBOUND"
    clash_count_nodi: float = 16.3
    tmt_nodi_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "nodi", "exam_block"])
    tmt_nodi_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_nodi(self, weight: float = 1.26) -> float:
        """Evaluate nodi weighted clash_count score for ExamBlock."""
        tmt_nodi_exam_b_raw = (self.clash_count_nodi * weight) + 3.3
        tmt_nodi_exam_b_clamped = max(13.0, min(184.0, tmt_nodi_exam_b_raw))
        return round(tmt_nodi_exam_b_clamped, 4)

    def validate_exam_block_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock notification_dispatcher invariants and clash_count bounds [13.0, 184.0]."""
        tmt_nodi_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_nodi_exam_b_issues.append("TMT-nodi-05: missing exam_block_id")
        if self.clash_count_nodi < 13.0 or self.clash_count_nodi > 184.0:
            tmt_nodi_exam_b_issues.append(f"TMT-nodi-05: clash_count={self.clash_count_nodi} outside [13.0, 184.0]")
        if self.timetables_nodi_stage not in TMT_NOTIFICATION_DISPATCHER_STATES:
            tmt_nodi_exam_b_issues.append(f"TMT-nodi-05: invalid stage {self.timetables_nodi_stage}")
        return len(tmt_nodi_exam_b_issues) == 0, tmt_nodi_exam_b_issues


class TimetablesNotificationDispatcherExamBlockProcessor:
    """Alert & Notification Dispatcher processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 184
    TMT_EXAM_BLOCK_FACTOR = 1.26

    def __init__(self):
        self._tmt_nodi_exam_b_registry: Dict[str, TimetablesNotificationDispatcherExamBlockRecord] = {}
        self._tmt_nodi_exam_b_audit: List[str] = []

    def upsert_exam_block_nodi(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesNotificationDispatcherExamBlockRecord:
        """Create or update ExamBlock record with clash_count in notification_dispatcher."""
        tmt_nodi_exam_b_rec = TimetablesNotificationDispatcherExamBlockRecord(
            exam_block_id=rec_id,
            timetables_nodi_stage=stage,
            clash_count_nodi=float(value),
        )
        self._tmt_nodi_exam_b_registry[rec_id] = tmt_nodi_exam_b_rec
        self._tmt_nodi_exam_b_audit.append(f"TMT:nodi:ExamBlock:{rec_id}={value:.2f}")
        return tmt_nodi_exam_b_rec

    def smooth_exam_block_series(self, tmt_nodi_exam_b_series: List[float], alpha: float = 0.67) -> Dict[str, Any]:
        """Apply exponential smoothing over ExamBlock clash_count time series."""
        if not tmt_nodi_exam_b_series:
            return {"entity": "ExamBlock", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        tmt_nodi_exam_b_ema = tmt_nodi_exam_b_series[0] * self.TMT_EXAM_BLOCK_FACTOR
        tmt_nodi_exam_b_prev = tmt_nodi_exam_b_ema
        for tmt_nodi_exam_b_pt in tmt_nodi_exam_b_series[1:]:
            tmt_nodi_exam_b_prev = tmt_nodi_exam_b_ema
            tmt_nodi_exam_b_adj = (tmt_nodi_exam_b_pt * self.TMT_EXAM_BLOCK_FACTOR) + 3.3
            tmt_nodi_exam_b_ema = (alpha * tmt_nodi_exam_b_adj) + ((1.0 - alpha) * tmt_nodi_exam_b_ema)
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "ema": round(tmt_nodi_exam_b_ema, 4),
            "slope": round(tmt_nodi_exam_b_ema - tmt_nodi_exam_b_prev, 4),
        }

    def filter_exam_block_above_nodi(self, min_clash_count: float = 27.0) -> List[TimetablesNotificationDispatcherExamBlockRecord]:
        """Return ExamBlock records in notification_dispatcher where clash_count_nodi >= threshold."""
        return [r for r in self._tmt_nodi_exam_b_registry.values() if r.clash_count_nodi >= min_clash_count]

    def export_exam_block_snapshot_nodi(self) -> str:
        """Serialize ExamBlock notification_dispatcher registry state as JSON snapshot."""
        tmt_nodi_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_nodi_stage,
                "clash_count": r.clash_count_nodi,
                "score": r.compute_exam_block_score_nodi(),
            }
            for r in self._tmt_nodi_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "notification_dispatcher", "entity": "ExamBlock", "rows": tmt_nodi_exam_b_rows}, indent=2)

@dataclass
class TimetablesNotificationDispatcherSolverTraceRecord:
    """Alert & Notification Dispatcher record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_nodi_stage: str = "ASSIGNED"
    room_util_pct_nodi: float = 27.1
    tmt_nodi_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "nodi", "solver_trace"])
    tmt_nodi_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_nodi(self, weight: float = 1.43) -> float:
        """Evaluate nodi weighted room_util_pct score for SolverTrace."""
        tmt_nodi_solver_raw = (self.room_util_pct_nodi * weight) + 3.1
        tmt_nodi_solver_clamped = max(24.0, min(63.0, tmt_nodi_solver_raw))
        return round(tmt_nodi_solver_clamped, 4)

    def validate_solver_trace_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace notification_dispatcher invariants and room_util_pct bounds [24.0, 63.0]."""
        tmt_nodi_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_nodi_solver_issues.append("TMT-nodi-06: missing solver_trace_id")
        if self.room_util_pct_nodi < 24.0 or self.room_util_pct_nodi > 63.0:
            tmt_nodi_solver_issues.append(f"TMT-nodi-06: room_util_pct={self.room_util_pct_nodi} outside [24.0, 63.0]")
        if self.timetables_nodi_stage not in TMT_NOTIFICATION_DISPATCHER_STATES:
            tmt_nodi_solver_issues.append(f"TMT-nodi-06: invalid stage {self.timetables_nodi_stage}")
        return len(tmt_nodi_solver_issues) == 0, tmt_nodi_solver_issues


class TimetablesNotificationDispatcherSolverTraceProcessor:
    """Alert & Notification Dispatcher processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 63
    TMT_SOLVER_TRACE_FACTOR = 1.43

    def __init__(self):
        self._tmt_nodi_solver_registry: Dict[str, TimetablesNotificationDispatcherSolverTraceRecord] = {}
        self._tmt_nodi_solver_audit: List[str] = []

    def upsert_solver_trace_nodi(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesNotificationDispatcherSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in notification_dispatcher."""
        tmt_nodi_solver_rec = TimetablesNotificationDispatcherSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_nodi_stage=stage,
            room_util_pct_nodi=float(value),
        )
        self._tmt_nodi_solver_registry[rec_id] = tmt_nodi_solver_rec
        self._tmt_nodi_solver_audit.append(f"TMT:nodi:SolverTrace:{rec_id}={value:.2f}")
        return tmt_nodi_solver_rec

    def quantiles_solver_trace_band(self, tmt_nodi_solver_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SolverTrace room_util_pct."""
        if not tmt_nodi_solver_values:
            return {"entity": "SolverTrace", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_nodi_solver_sorted = sorted(round(v * self.TMT_SOLVER_TRACE_FACTOR + 3.1, 4) for v in tmt_nodi_solver_values)
        tmt_nodi_solver_k = len(tmt_nodi_solver_sorted) - 1
        tmt_nodi_solver_p25 = tmt_nodi_solver_sorted[int(0.25 * tmt_nodi_solver_k)]
        tmt_nodi_solver_p50 = tmt_nodi_solver_sorted[int(0.50 * tmt_nodi_solver_k)]
        tmt_nodi_solver_p90 = tmt_nodi_solver_sorted[int(0.90 * tmt_nodi_solver_k)]
        return {
            "entity": "SolverTrace",
            "metric": "room_util_pct",
            "p25": tmt_nodi_solver_p25,
            "p50": tmt_nodi_solver_p50,
            "p90": tmt_nodi_solver_p90,
        }

    def filter_solver_trace_above_nodi(self, min_room_util_pct: float = 41.5) -> List[TimetablesNotificationDispatcherSolverTraceRecord]:
        """Return SolverTrace records in notification_dispatcher where room_util_pct_nodi >= threshold."""
        return [r for r in self._tmt_nodi_solver_registry.values() if r.room_util_pct_nodi >= min_room_util_pct]

    def export_solver_trace_snapshot_nodi(self) -> str:
        """Serialize SolverTrace notification_dispatcher registry state as JSON snapshot."""
        tmt_nodi_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_nodi_stage,
                "room_util_pct": r.room_util_pct_nodi,
                "score": r.compute_solver_trace_score_nodi(),
            }
            for r in self._tmt_nodi_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "notification_dispatcher", "entity": "SolverTrace", "rows": tmt_nodi_solver_rows}, indent=2)
