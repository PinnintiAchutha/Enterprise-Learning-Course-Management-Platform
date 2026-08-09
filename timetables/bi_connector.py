"""Enterprise LMS Timetables: Business Intelligence Data Connector.

Domain Code: TMT | Module: timetables.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_BI_CONNECTOR_VERSION = "2.6.5"
TMT_BI_CONNECTOR_SEED = 475
TMT_BI_CONNECTOR_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_BI_CONNECTOR_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesBiConnectorDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.5
    room_util_pct: float = 2.25
    backtrack_ops: float = 35.0
    slack_min: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_bi_connector_475"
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

class TimetablesBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 175):
        self.capacity = capacity
        self._timetables_bi_connector_items: Dict[str, TimetablesBiConnectorDescriptor] = {}
        self._timetables_bi_connector_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesBiConnectorDescriptor) -> TimetablesBiConnectorDescriptor:
        """Register CspVariable descriptor inside Timetables bi_connector."""
        uid = item.timetables_uid
        self._timetables_bi_connector_items[uid] = item
        self._timetables_bi_connector_events.append(f"TMT:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_bi_connector_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "bi_connector", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "bi_connector",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesBiConnectorCspVariableRecord:
    """Business Intelligence Data Connector record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_bico_stage: str = "UNBOUND"
    clash_count_bico: float = 2.5
    tmt_bico_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "bico", "csp_variable"])
    tmt_bico_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_bico(self, weight: float = 1.5) -> float:
        """Evaluate bico weighted clash_count score for CspVariable."""
        tmt_bico_csp_va_raw = (self.clash_count_bico * weight) + 1.5
        tmt_bico_csp_va_clamped = max(1.0, min(75.0, tmt_bico_csp_va_raw))
        return round(tmt_bico_csp_va_clamped, 4)

    def validate_csp_variable_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable bi_connector invariants and clash_count bounds [1.0, 75.0]."""
        tmt_bico_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_bico_csp_va_issues.append("TMT-bico-01: missing csp_variable_id")
        if self.clash_count_bico < 1.0 or self.clash_count_bico > 75.0:
            tmt_bico_csp_va_issues.append(f"TMT-bico-01: clash_count={self.clash_count_bico} outside [1.0, 75.0]")
        if self.timetables_bico_stage not in TMT_BI_CONNECTOR_STATES:
            tmt_bico_csp_va_issues.append(f"TMT-bico-01: invalid stage {self.timetables_bico_stage}")
        return len(tmt_bico_csp_va_issues) == 0, tmt_bico_csp_va_issues


class TimetablesBiConnectorCspVariableProcessor:
    """Business Intelligence Data Connector processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 75
    TMT_CSP_VARIABLE_FACTOR = 1.5

    def __init__(self):
        self._tmt_bico_csp_va_registry: Dict[str, TimetablesBiConnectorCspVariableRecord] = {}
        self._tmt_bico_csp_va_audit: List[str] = []

    def upsert_csp_variable_bico(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesBiConnectorCspVariableRecord:
        """Create or update CspVariable record with clash_count in bi_connector."""
        tmt_bico_csp_va_rec = TimetablesBiConnectorCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_bico_stage=stage,
            clash_count_bico=float(value),
        )
        self._tmt_bico_csp_va_registry[rec_id] = tmt_bico_csp_va_rec
        self._tmt_bico_csp_va_audit.append(f"TMT:bico:CspVariable:{rec_id}={value:.2f}")
        return tmt_bico_csp_va_rec

    def audit_csp_variable_drift(self, tmt_bico_csp_va_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CspVariable threshold drift and integrity digest."""
        tmt_bico_csp_va_breaches = [x for x in tmt_bico_csp_va_obs if x < 1.0 or x > 75.0]
        tmt_bico_csp_va_digest_src = f"TMT:bico:CspVariable:{len(tmt_bico_csp_va_obs)}:{len(tmt_bico_csp_va_breaches)}"
        tmt_bico_csp_va_digest = hashlib.sha256(tmt_bico_csp_va_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_bico_csp_va_ratio = round(len(tmt_bico_csp_va_breaches) / float(len(tmt_bico_csp_va_obs)), 4) if tmt_bico_csp_va_obs else 0.0
        return {
            "entity": "CspVariable",
            "total": len(tmt_bico_csp_va_obs),
            "breaches": len(tmt_bico_csp_va_breaches),
            "breach_ratio": tmt_bico_csp_va_ratio,
            "digest": tmt_bico_csp_va_digest,
        }

    def filter_csp_variable_above_bico(self, min_clash_count: float = 1.0) -> List[TimetablesBiConnectorCspVariableRecord]:
        """Return CspVariable records in bi_connector where clash_count_bico >= threshold."""
        return [r for r in self._tmt_bico_csp_va_registry.values() if r.clash_count_bico >= min_clash_count]

    def export_csp_variable_snapshot_bico(self) -> str:
        """Serialize CspVariable bi_connector registry state as JSON snapshot."""
        tmt_bico_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_bico_stage,
                "clash_count": r.clash_count_bico,
                "score": r.compute_csp_variable_score_bico(),
            }
            for r in self._tmt_bico_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "bi_connector", "entity": "CspVariable", "rows": tmt_bico_csp_va_rows}, indent=2)

@dataclass
class TimetablesBiConnectorRoomCapacityRecord:
    """Business Intelligence Data Connector record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_bico_stage: str = "ASSIGNED"
    room_util_pct_bico: float = 14.0
    tmt_bico_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "bico", "room_capacity"])
    tmt_bico_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_bico(self, weight: float = 1.67) -> float:
        """Evaluate bico weighted room_util_pct score for RoomCapacity."""
        tmt_bico_room_c_raw = (self.room_util_pct_bico * weight) + 2.0
        tmt_bico_room_c_clamped = max(12.0, min(104.0, tmt_bico_room_c_raw))
        return round(tmt_bico_room_c_clamped, 4)

    def validate_room_capacity_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity bi_connector invariants and room_util_pct bounds [12.0, 104.0]."""
        tmt_bico_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_bico_room_c_issues.append("TMT-bico-02: missing room_capacity_id")
        if self.room_util_pct_bico < 12.0 or self.room_util_pct_bico > 104.0:
            tmt_bico_room_c_issues.append(f"TMT-bico-02: room_util_pct={self.room_util_pct_bico} outside [12.0, 104.0]")
        if self.timetables_bico_stage not in TMT_BI_CONNECTOR_STATES:
            tmt_bico_room_c_issues.append(f"TMT-bico-02: invalid stage {self.timetables_bico_stage}")
        return len(tmt_bico_room_c_issues) == 0, tmt_bico_room_c_issues


class TimetablesBiConnectorRoomCapacityProcessor:
    """Business Intelligence Data Connector processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 104
    TMT_ROOM_CAPACITY_FACTOR = 1.67

    def __init__(self):
        self._tmt_bico_room_c_registry: Dict[str, TimetablesBiConnectorRoomCapacityRecord] = {}
        self._tmt_bico_room_c_audit: List[str] = []

    def upsert_room_capacity_bico(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesBiConnectorRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in bi_connector."""
        tmt_bico_room_c_rec = TimetablesBiConnectorRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_bico_stage=stage,
            room_util_pct_bico=float(value),
        )
        self._tmt_bico_room_c_registry[rec_id] = tmt_bico_room_c_rec
        self._tmt_bico_room_c_audit.append(f"TMT:bico:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_bico_room_c_rec

    def entropy_room_capacity_buckets(self, tmt_bico_room_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoomCapacity."""
        if not tmt_bico_room_c_points:
            return {"entity": "RoomCapacity", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        tmt_bico_room_c_lo, tmt_bico_room_c_hi = min(tmt_bico_room_c_points), max(tmt_bico_room_c_points)
        tmt_bico_room_c_span = (tmt_bico_room_c_hi - tmt_bico_room_c_lo) or 1.0
        tmt_bico_room_c_hist = [0] * bins
        for tmt_bico_room_c_p in tmt_bico_room_c_points:
            tmt_bico_room_c_bi = min(bins - 1, int(((tmt_bico_room_c_p - tmt_bico_room_c_lo) / tmt_bico_room_c_span) * bins))
            tmt_bico_room_c_hist[tmt_bico_room_c_bi] += 1
        tmt_bico_room_c_tot = float(len(tmt_bico_room_c_points))
        tmt_bico_room_c_ent = -sum((c / tmt_bico_room_c_tot) * math.log2(c / tmt_bico_room_c_tot) for c in tmt_bico_room_c_hist if c > 0)
        return {
            "entity": "RoomCapacity",
            "bins": tmt_bico_room_c_hist,
            "entropy": round(tmt_bico_room_c_ent, 4),
        }

    def filter_room_capacity_above_bico(self, min_room_util_pct: float = 15.5) -> List[TimetablesBiConnectorRoomCapacityRecord]:
        """Return RoomCapacity records in bi_connector where room_util_pct_bico >= threshold."""
        return [r for r in self._tmt_bico_room_c_registry.values() if r.room_util_pct_bico >= min_room_util_pct]

    def export_room_capacity_snapshot_bico(self) -> str:
        """Serialize RoomCapacity bi_connector registry state as JSON snapshot."""
        tmt_bico_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_bico_stage,
                "room_util_pct": r.room_util_pct_bico,
                "score": r.compute_room_capacity_score_bico(),
            }
            for r in self._tmt_bico_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "bi_connector", "entity": "RoomCapacity", "rows": tmt_bico_room_c_rows}, indent=2)

@dataclass
class TimetablesBiConnectorClashEdgeRecord:
    """Business Intelligence Data Connector record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_bico_stage: str = "SOLVED"
    backtrack_ops_bico: float = 25.5
    tmt_bico_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "bico", "clash_edge"])
    tmt_bico_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_bico(self, weight: float = 1.84) -> float:
        """Evaluate bico weighted backtrack_ops score for ClashEdge."""
        tmt_bico_clash__raw = (self.backtrack_ops_bico * weight) + 2.5
        tmt_bico_clash__clamped = max(23.0, min(133.0, tmt_bico_clash__raw))
        return round(tmt_bico_clash__clamped, 4)

    def validate_clash_edge_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge bi_connector invariants and backtrack_ops bounds [23.0, 133.0]."""
        tmt_bico_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_bico_clash__issues.append("TMT-bico-03: missing clash_edge_id")
        if self.backtrack_ops_bico < 23.0 or self.backtrack_ops_bico > 133.0:
            tmt_bico_clash__issues.append(f"TMT-bico-03: backtrack_ops={self.backtrack_ops_bico} outside [23.0, 133.0]")
        if self.timetables_bico_stage not in TMT_BI_CONNECTOR_STATES:
            tmt_bico_clash__issues.append(f"TMT-bico-03: invalid stage {self.timetables_bico_stage}")
        return len(tmt_bico_clash__issues) == 0, tmt_bico_clash__issues


class TimetablesBiConnectorClashEdgeProcessor:
    """Business Intelligence Data Connector processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 133
    TMT_CLASH_EDGE_FACTOR = 1.84

    def __init__(self):
        self._tmt_bico_clash__registry: Dict[str, TimetablesBiConnectorClashEdgeRecord] = {}
        self._tmt_bico_clash__audit: List[str] = []

    def upsert_clash_edge_bico(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesBiConnectorClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in bi_connector."""
        tmt_bico_clash__rec = TimetablesBiConnectorClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_bico_stage=stage,
            backtrack_ops_bico=float(value),
        )
        self._tmt_bico_clash__registry[rec_id] = tmt_bico_clash__rec
        self._tmt_bico_clash__audit.append(f"TMT:bico:ClashEdge:{rec_id}={value:.2f}")
        return tmt_bico_clash__rec

    def evaluate_clash_edge_cohort(self, tmt_bico_clash__samples: List[float]) -> Dict[str, Any]:
        """Compute ClashEdge cohort dispersion and z-score outlier count."""
        if not tmt_bico_clash__samples:
            return {"entity": "ClashEdge", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_bico_clash__scaled = [round((v * self.TMT_CLASH_EDGE_FACTOR) + 2.5, 4) for v in tmt_bico_clash__samples]
        tmt_bico_clash__n = len(tmt_bico_clash__scaled)
        tmt_bico_clash__mean = sum(tmt_bico_clash__scaled) / float(tmt_bico_clash__n)
        tmt_bico_clash__var = sum((x - tmt_bico_clash__mean) ** 2 for x in tmt_bico_clash__scaled) / float(tmt_bico_clash__n)
        tmt_bico_clash__std = math.sqrt(tmt_bico_clash__var) or 1e-6
        tmt_bico_clash__outliers = sum(1 for x in tmt_bico_clash__scaled if abs(x - tmt_bico_clash__mean) > 2.0 * tmt_bico_clash__std)
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "count": tmt_bico_clash__n,
            "mean": round(tmt_bico_clash__mean, 4),
            "std_dev": round(tmt_bico_clash__std, 4),
            "outliers": tmt_bico_clash__outliers,
        }

    def filter_clash_edge_above_bico(self, min_backtrack_ops: float = 30.0) -> List[TimetablesBiConnectorClashEdgeRecord]:
        """Return ClashEdge records in bi_connector where backtrack_ops_bico >= threshold."""
        return [r for r in self._tmt_bico_clash__registry.values() if r.backtrack_ops_bico >= min_backtrack_ops]

    def export_clash_edge_snapshot_bico(self) -> str:
        """Serialize ClashEdge bi_connector registry state as JSON snapshot."""
        tmt_bico_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_bico_stage,
                "backtrack_ops": r.backtrack_ops_bico,
                "score": r.compute_clash_edge_score_bico(),
            }
            for r in self._tmt_bico_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "bi_connector", "entity": "ClashEdge", "rows": tmt_bico_clash__rows}, indent=2)

@dataclass
class TimetablesBiConnectorTimeSlotGridRecord:
    """Business Intelligence Data Connector record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_bico_stage: str = "PUBLISHED"
    slack_min_bico: float = 12.0
    tmt_bico_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "bico", "time_slot_grid"])
    tmt_bico_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_bico(self, weight: float = 1.16) -> float:
        """Evaluate bico weighted slack_min score for TimeSlotGrid."""
        tmt_bico_time_s_raw = (self.slack_min_bico * weight) + 3.0
        tmt_bico_time_s_clamped = max(9.0, min(162.0, tmt_bico_time_s_raw))
        return round(tmt_bico_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid bi_connector invariants and slack_min bounds [9.0, 162.0]."""
        tmt_bico_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_bico_time_s_issues.append("TMT-bico-04: missing time_slot_grid_id")
        if self.slack_min_bico < 9.0 or self.slack_min_bico > 162.0:
            tmt_bico_time_s_issues.append(f"TMT-bico-04: slack_min={self.slack_min_bico} outside [9.0, 162.0]")
        if self.timetables_bico_stage not in TMT_BI_CONNECTOR_STATES:
            tmt_bico_time_s_issues.append(f"TMT-bico-04: invalid stage {self.timetables_bico_stage}")
        return len(tmt_bico_time_s_issues) == 0, tmt_bico_time_s_issues


class TimetablesBiConnectorTimeSlotGridProcessor:
    """Business Intelligence Data Connector processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 162
    TMT_TIME_SLOT_GRID_FACTOR = 1.16

    def __init__(self):
        self._tmt_bico_time_s_registry: Dict[str, TimetablesBiConnectorTimeSlotGridRecord] = {}
        self._tmt_bico_time_s_audit: List[str] = []

    def upsert_time_slot_grid_bico(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesBiConnectorTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in bi_connector."""
        tmt_bico_time_s_rec = TimetablesBiConnectorTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_bico_stage=stage,
            slack_min_bico=float(value),
        )
        self._tmt_bico_time_s_registry[rec_id] = tmt_bico_time_s_rec
        self._tmt_bico_time_s_audit.append(f"TMT:bico:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_bico_time_s_rec

    def smooth_time_slot_grid_series(self, tmt_bico_time_s_series: List[float], alpha: float = 0.73) -> Dict[str, Any]:
        """Apply exponential smoothing over TimeSlotGrid slack_min time series."""
        if not tmt_bico_time_s_series:
            return {"entity": "TimeSlotGrid", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        tmt_bico_time_s_ema = tmt_bico_time_s_series[0] * self.TMT_TIME_SLOT_GRID_FACTOR
        tmt_bico_time_s_prev = tmt_bico_time_s_ema
        for tmt_bico_time_s_pt in tmt_bico_time_s_series[1:]:
            tmt_bico_time_s_prev = tmt_bico_time_s_ema
            tmt_bico_time_s_adj = (tmt_bico_time_s_pt * self.TMT_TIME_SLOT_GRID_FACTOR) + 3.0
            tmt_bico_time_s_ema = (alpha * tmt_bico_time_s_adj) + ((1.0 - alpha) * tmt_bico_time_s_ema)
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "ema": round(tmt_bico_time_s_ema, 4),
            "slope": round(tmt_bico_time_s_ema - tmt_bico_time_s_prev, 4),
        }

    def filter_time_slot_grid_above_bico(self, min_slack_min: float = 19.5) -> List[TimetablesBiConnectorTimeSlotGridRecord]:
        """Return TimeSlotGrid records in bi_connector where slack_min_bico >= threshold."""
        return [r for r in self._tmt_bico_time_s_registry.values() if r.slack_min_bico >= min_slack_min]

    def export_time_slot_grid_snapshot_bico(self) -> str:
        """Serialize TimeSlotGrid bi_connector registry state as JSON snapshot."""
        tmt_bico_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_bico_stage,
                "slack_min": r.slack_min_bico,
                "score": r.compute_time_slot_grid_score_bico(),
            }
            for r in self._tmt_bico_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "bi_connector", "entity": "TimeSlotGrid", "rows": tmt_bico_time_s_rows}, indent=2)

@dataclass
class TimetablesBiConnectorExamBlockRecord:
    """Business Intelligence Data Connector record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_bico_stage: str = "UNBOUND"
    clash_count_bico: float = 23.5
    tmt_bico_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "bico", "exam_block"])
    tmt_bico_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_bico(self, weight: float = 1.33) -> float:
        """Evaluate bico weighted clash_count score for ExamBlock."""
        tmt_bico_exam_b_raw = (self.clash_count_bico * weight) + 3.5
        tmt_bico_exam_b_clamped = max(20.0, min(191.0, tmt_bico_exam_b_raw))
        return round(tmt_bico_exam_b_clamped, 4)

    def validate_exam_block_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock bi_connector invariants and clash_count bounds [20.0, 191.0]."""
        tmt_bico_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_bico_exam_b_issues.append("TMT-bico-05: missing exam_block_id")
        if self.clash_count_bico < 20.0 or self.clash_count_bico > 191.0:
            tmt_bico_exam_b_issues.append(f"TMT-bico-05: clash_count={self.clash_count_bico} outside [20.0, 191.0]")
        if self.timetables_bico_stage not in TMT_BI_CONNECTOR_STATES:
            tmt_bico_exam_b_issues.append(f"TMT-bico-05: invalid stage {self.timetables_bico_stage}")
        return len(tmt_bico_exam_b_issues) == 0, tmt_bico_exam_b_issues


class TimetablesBiConnectorExamBlockProcessor:
    """Business Intelligence Data Connector processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 191
    TMT_EXAM_BLOCK_FACTOR = 1.33

    def __init__(self):
        self._tmt_bico_exam_b_registry: Dict[str, TimetablesBiConnectorExamBlockRecord] = {}
        self._tmt_bico_exam_b_audit: List[str] = []

    def upsert_exam_block_bico(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesBiConnectorExamBlockRecord:
        """Create or update ExamBlock record with clash_count in bi_connector."""
        tmt_bico_exam_b_rec = TimetablesBiConnectorExamBlockRecord(
            exam_block_id=rec_id,
            timetables_bico_stage=stage,
            clash_count_bico=float(value),
        )
        self._tmt_bico_exam_b_registry[rec_id] = tmt_bico_exam_b_rec
        self._tmt_bico_exam_b_audit.append(f"TMT:bico:ExamBlock:{rec_id}={value:.2f}")
        return tmt_bico_exam_b_rec

    def quantiles_exam_block_band(self, tmt_bico_exam_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExamBlock clash_count."""
        if not tmt_bico_exam_b_values:
            return {"entity": "ExamBlock", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_bico_exam_b_sorted = sorted(round(v * self.TMT_EXAM_BLOCK_FACTOR + 3.5, 4) for v in tmt_bico_exam_b_values)
        tmt_bico_exam_b_k = len(tmt_bico_exam_b_sorted) - 1
        tmt_bico_exam_b_p25 = tmt_bico_exam_b_sorted[int(0.25 * tmt_bico_exam_b_k)]
        tmt_bico_exam_b_p50 = tmt_bico_exam_b_sorted[int(0.50 * tmt_bico_exam_b_k)]
        tmt_bico_exam_b_p90 = tmt_bico_exam_b_sorted[int(0.90 * tmt_bico_exam_b_k)]
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "p25": tmt_bico_exam_b_p25,
            "p50": tmt_bico_exam_b_p50,
            "p90": tmt_bico_exam_b_p90,
        }

    def filter_exam_block_above_bico(self, min_clash_count: float = 34.0) -> List[TimetablesBiConnectorExamBlockRecord]:
        """Return ExamBlock records in bi_connector where clash_count_bico >= threshold."""
        return [r for r in self._tmt_bico_exam_b_registry.values() if r.clash_count_bico >= min_clash_count]

    def export_exam_block_snapshot_bico(self) -> str:
        """Serialize ExamBlock bi_connector registry state as JSON snapshot."""
        tmt_bico_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_bico_stage,
                "clash_count": r.clash_count_bico,
                "score": r.compute_exam_block_score_bico(),
            }
            for r in self._tmt_bico_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "bi_connector", "entity": "ExamBlock", "rows": tmt_bico_exam_b_rows}, indent=2)

@dataclass
class TimetablesBiConnectorSolverTraceRecord:
    """Business Intelligence Data Connector record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_bico_stage: str = "ASSIGNED"
    room_util_pct_bico: float = 10.0
    tmt_bico_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "bico", "solver_trace"])
    tmt_bico_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_bico(self, weight: float = 1.5) -> float:
        """Evaluate bico weighted room_util_pct score for SolverTrace."""
        tmt_bico_solver_raw = (self.room_util_pct_bico * weight) + 4.0
        tmt_bico_solver_clamped = max(6.0, min(70.0, tmt_bico_solver_raw))
        return round(tmt_bico_solver_clamped, 4)

    def validate_solver_trace_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace bi_connector invariants and room_util_pct bounds [6.0, 70.0]."""
        tmt_bico_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_bico_solver_issues.append("TMT-bico-06: missing solver_trace_id")
        if self.room_util_pct_bico < 6.0 or self.room_util_pct_bico > 70.0:
            tmt_bico_solver_issues.append(f"TMT-bico-06: room_util_pct={self.room_util_pct_bico} outside [6.0, 70.0]")
        if self.timetables_bico_stage not in TMT_BI_CONNECTOR_STATES:
            tmt_bico_solver_issues.append(f"TMT-bico-06: invalid stage {self.timetables_bico_stage}")
        return len(tmt_bico_solver_issues) == 0, tmt_bico_solver_issues


class TimetablesBiConnectorSolverTraceProcessor:
    """Business Intelligence Data Connector processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 70
    TMT_SOLVER_TRACE_FACTOR = 1.5

    def __init__(self):
        self._tmt_bico_solver_registry: Dict[str, TimetablesBiConnectorSolverTraceRecord] = {}
        self._tmt_bico_solver_audit: List[str] = []

    def upsert_solver_trace_bico(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesBiConnectorSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in bi_connector."""
        tmt_bico_solver_rec = TimetablesBiConnectorSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_bico_stage=stage,
            room_util_pct_bico=float(value),
        )
        self._tmt_bico_solver_registry[rec_id] = tmt_bico_solver_rec
        self._tmt_bico_solver_audit.append(f"TMT:bico:SolverTrace:{rec_id}={value:.2f}")
        return tmt_bico_solver_rec

    def audit_solver_trace_drift(self, tmt_bico_solver_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SolverTrace threshold drift and integrity digest."""
        tmt_bico_solver_breaches = [x for x in tmt_bico_solver_obs if x < 6.0 or x > 70.0]
        tmt_bico_solver_digest_src = f"TMT:bico:SolverTrace:{len(tmt_bico_solver_obs)}:{len(tmt_bico_solver_breaches)}"
        tmt_bico_solver_digest = hashlib.sha256(tmt_bico_solver_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_bico_solver_ratio = round(len(tmt_bico_solver_breaches) / float(len(tmt_bico_solver_obs)), 4) if tmt_bico_solver_obs else 0.0
        return {
            "entity": "SolverTrace",
            "total": len(tmt_bico_solver_obs),
            "breaches": len(tmt_bico_solver_breaches),
            "breach_ratio": tmt_bico_solver_ratio,
            "digest": tmt_bico_solver_digest,
        }

    def filter_solver_trace_above_bico(self, min_room_util_pct: float = 23.5) -> List[TimetablesBiConnectorSolverTraceRecord]:
        """Return SolverTrace records in bi_connector where room_util_pct_bico >= threshold."""
        return [r for r in self._tmt_bico_solver_registry.values() if r.room_util_pct_bico >= min_room_util_pct]

    def export_solver_trace_snapshot_bico(self) -> str:
        """Serialize SolverTrace bi_connector registry state as JSON snapshot."""
        tmt_bico_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_bico_stage,
                "room_util_pct": r.room_util_pct_bico,
                "score": r.compute_solver_trace_score_bico(),
            }
            for r in self._tmt_bico_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "bi_connector", "entity": "SolverTrace", "rows": tmt_bico_solver_rows}, indent=2)
