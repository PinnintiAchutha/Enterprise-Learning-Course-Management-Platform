"""Enterprise LMS Timetables: Multi-Format Export Engine.

Domain Code: TMT | Module: timetables.export_engine
Implements CSV, JSONL, XML, and tabular payload serialization streams for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_EXPORT_ENGINE_VERSION = "2.6.0"
TMT_EXPORT_ENGINE_SEED = 440
TMT_EXPORT_ENGINE_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_EXPORT_ENGINE_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesExportEngineDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.65
    room_util_pct: float = 2.0
    backtrack_ops: float = 90.0
    slack_min: float = 2.0
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "export_engine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_export_engine_440"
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

class TimetablesExportEngineService:
    """Specialized Multi-Format Export Engine controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 140):
        self.capacity = capacity
        self._timetables_export_engine_items: Dict[str, TimetablesExportEngineDescriptor] = {}
        self._timetables_export_engine_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesExportEngineDescriptor) -> TimetablesExportEngineDescriptor:
        """Register CspVariable descriptor inside Timetables export_engine."""
        uid = item.timetables_uid
        self._timetables_export_engine_items[uid] = item
        self._timetables_export_engine_events.append(f"TMT:EXPORT_ENGINE:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_export_engine_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "export_engine", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "export_engine",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesExportEngineCspVariableRecord:
    """Multi-Format Export Engine record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_exen_stage: str = "UNBOUND"
    clash_count_exen: float = 16.4
    tmt_exen_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "exen", "csp_variable"])
    tmt_exen_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_exen(self, weight: float = 1.15) -> float:
        """Evaluate exen weighted clash_count score for CspVariable."""
        tmt_exen_csp_va_raw = (self.clash_count_exen * weight) + 0.4
        tmt_exen_csp_va_clamped = max(16.0, min(190.0, tmt_exen_csp_va_raw))
        return round(tmt_exen_csp_va_clamped, 4)

    def validate_csp_variable_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable export_engine invariants and clash_count bounds [16.0, 190.0]."""
        tmt_exen_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_exen_csp_va_issues.append("TMT-exen-01: missing csp_variable_id")
        if self.clash_count_exen < 16.0 or self.clash_count_exen > 190.0:
            tmt_exen_csp_va_issues.append(f"TMT-exen-01: clash_count={self.clash_count_exen} outside [16.0, 190.0]")
        if self.timetables_exen_stage not in TMT_EXPORT_ENGINE_STATES:
            tmt_exen_csp_va_issues.append(f"TMT-exen-01: invalid stage {self.timetables_exen_stage}")
        return len(tmt_exen_csp_va_issues) == 0, tmt_exen_csp_va_issues


class TimetablesExportEngineCspVariableProcessor:
    """Multi-Format Export Engine processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 190
    TMT_CSP_VARIABLE_FACTOR = 1.15

    def __init__(self):
        self._tmt_exen_csp_va_registry: Dict[str, TimetablesExportEngineCspVariableRecord] = {}
        self._tmt_exen_csp_va_audit: List[str] = []

    def upsert_csp_variable_exen(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesExportEngineCspVariableRecord:
        """Create or update CspVariable record with clash_count in export_engine."""
        tmt_exen_csp_va_rec = TimetablesExportEngineCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_exen_stage=stage,
            clash_count_exen=float(value),
        )
        self._tmt_exen_csp_va_registry[rec_id] = tmt_exen_csp_va_rec
        self._tmt_exen_csp_va_audit.append(f"TMT:exen:CspVariable:{rec_id}={value:.2f}")
        return tmt_exen_csp_va_rec

    def audit_csp_variable_drift(self, tmt_exen_csp_va_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CspVariable threshold drift and integrity digest."""
        tmt_exen_csp_va_breaches = [x for x in tmt_exen_csp_va_obs if x < 16.0 or x > 190.0]
        tmt_exen_csp_va_digest_src = f"TMT:exen:CspVariable:{len(tmt_exen_csp_va_obs)}:{len(tmt_exen_csp_va_breaches)}"
        tmt_exen_csp_va_digest = hashlib.sha256(tmt_exen_csp_va_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_exen_csp_va_ratio = round(len(tmt_exen_csp_va_breaches) / float(len(tmt_exen_csp_va_obs)), 4) if tmt_exen_csp_va_obs else 0.0
        return {
            "entity": "CspVariable",
            "total": len(tmt_exen_csp_va_obs),
            "breaches": len(tmt_exen_csp_va_breaches),
            "breach_ratio": tmt_exen_csp_va_ratio,
            "digest": tmt_exen_csp_va_digest,
        }

    def filter_csp_variable_above_exen(self, min_clash_count: float = 16.0) -> List[TimetablesExportEngineCspVariableRecord]:
        """Return CspVariable records in export_engine where clash_count_exen >= threshold."""
        return [r for r in self._tmt_exen_csp_va_registry.values() if r.clash_count_exen >= min_clash_count]

    def export_csp_variable_snapshot_exen(self) -> str:
        """Serialize CspVariable export_engine registry state as JSON snapshot."""
        tmt_exen_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_exen_stage,
                "clash_count": r.clash_count_exen,
                "score": r.compute_csp_variable_score_exen(),
            }
            for r in self._tmt_exen_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "export_engine", "entity": "CspVariable", "rows": tmt_exen_csp_va_rows}, indent=2)

@dataclass
class TimetablesExportEngineRoomCapacityRecord:
    """Multi-Format Export Engine record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_exen_stage: str = "ASSIGNED"
    room_util_pct_exen: float = 4.1
    tmt_exen_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "exen", "room_capacity"])
    tmt_exen_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_exen(self, weight: float = 1.32) -> float:
        """Evaluate exen weighted room_util_pct score for RoomCapacity."""
        tmt_exen_room_c_raw = (self.room_util_pct_exen * weight) + 2.1
        tmt_exen_room_c_clamped = max(2.0, min(69.0, tmt_exen_room_c_raw))
        return round(tmt_exen_room_c_clamped, 4)

    def validate_room_capacity_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity export_engine invariants and room_util_pct bounds [2.0, 69.0]."""
        tmt_exen_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_exen_room_c_issues.append("TMT-exen-02: missing room_capacity_id")
        if self.room_util_pct_exen < 2.0 or self.room_util_pct_exen > 69.0:
            tmt_exen_room_c_issues.append(f"TMT-exen-02: room_util_pct={self.room_util_pct_exen} outside [2.0, 69.0]")
        if self.timetables_exen_stage not in TMT_EXPORT_ENGINE_STATES:
            tmt_exen_room_c_issues.append(f"TMT-exen-02: invalid stage {self.timetables_exen_stage}")
        return len(tmt_exen_room_c_issues) == 0, tmt_exen_room_c_issues


class TimetablesExportEngineRoomCapacityProcessor:
    """Multi-Format Export Engine processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 69
    TMT_ROOM_CAPACITY_FACTOR = 1.32

    def __init__(self):
        self._tmt_exen_room_c_registry: Dict[str, TimetablesExportEngineRoomCapacityRecord] = {}
        self._tmt_exen_room_c_audit: List[str] = []

    def upsert_room_capacity_exen(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesExportEngineRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in export_engine."""
        tmt_exen_room_c_rec = TimetablesExportEngineRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_exen_stage=stage,
            room_util_pct_exen=float(value),
        )
        self._tmt_exen_room_c_registry[rec_id] = tmt_exen_room_c_rec
        self._tmt_exen_room_c_audit.append(f"TMT:exen:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_exen_room_c_rec

    def entropy_room_capacity_buckets(self, tmt_exen_room_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoomCapacity."""
        if not tmt_exen_room_c_points:
            return {"entity": "RoomCapacity", "mode": "entropy_exen", "entropy": 0.0, "bins": bins}
        tmt_exen_room_c_lo, tmt_exen_room_c_hi = min(tmt_exen_room_c_points), max(tmt_exen_room_c_points)
        tmt_exen_room_c_span = (tmt_exen_room_c_hi - tmt_exen_room_c_lo) or 1.0
        tmt_exen_room_c_hist = [0] * bins
        for tmt_exen_room_c_p in tmt_exen_room_c_points:
            tmt_exen_room_c_bi = min(bins - 1, int(((tmt_exen_room_c_p - tmt_exen_room_c_lo) / tmt_exen_room_c_span) * bins))
            tmt_exen_room_c_hist[tmt_exen_room_c_bi] += 1
        tmt_exen_room_c_tot = float(len(tmt_exen_room_c_points))
        tmt_exen_room_c_ent = -sum((c / tmt_exen_room_c_tot) * math.log2(c / tmt_exen_room_c_tot) for c in tmt_exen_room_c_hist if c > 0)
        return {
            "entity": "RoomCapacity",
            "bins": tmt_exen_room_c_hist,
            "entropy": round(tmt_exen_room_c_ent, 4),
        }

    def filter_room_capacity_above_exen(self, min_room_util_pct: float = 5.5) -> List[TimetablesExportEngineRoomCapacityRecord]:
        """Return RoomCapacity records in export_engine where room_util_pct_exen >= threshold."""
        return [r for r in self._tmt_exen_room_c_registry.values() if r.room_util_pct_exen >= min_room_util_pct]

    def export_room_capacity_snapshot_exen(self) -> str:
        """Serialize RoomCapacity export_engine registry state as JSON snapshot."""
        tmt_exen_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_exen_stage,
                "room_util_pct": r.room_util_pct_exen,
                "score": r.compute_room_capacity_score_exen(),
            }
            for r in self._tmt_exen_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "export_engine", "entity": "RoomCapacity", "rows": tmt_exen_room_c_rows}, indent=2)

@dataclass
class TimetablesExportEngineClashEdgeRecord:
    """Multi-Format Export Engine record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_exen_stage: str = "SOLVED"
    backtrack_ops_exen: float = 16.8
    tmt_exen_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "exen", "clash_edge"])
    tmt_exen_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_exen(self, weight: float = 1.49) -> float:
        """Evaluate exen weighted backtrack_ops score for ClashEdge."""
        tmt_exen_clash__raw = (self.backtrack_ops_exen * weight) + 3.8
        tmt_exen_clash__clamped = max(13.0, min(98.0, tmt_exen_clash__raw))
        return round(tmt_exen_clash__clamped, 4)

    def validate_clash_edge_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge export_engine invariants and backtrack_ops bounds [13.0, 98.0]."""
        tmt_exen_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_exen_clash__issues.append("TMT-exen-03: missing clash_edge_id")
        if self.backtrack_ops_exen < 13.0 or self.backtrack_ops_exen > 98.0:
            tmt_exen_clash__issues.append(f"TMT-exen-03: backtrack_ops={self.backtrack_ops_exen} outside [13.0, 98.0]")
        if self.timetables_exen_stage not in TMT_EXPORT_ENGINE_STATES:
            tmt_exen_clash__issues.append(f"TMT-exen-03: invalid stage {self.timetables_exen_stage}")
        return len(tmt_exen_clash__issues) == 0, tmt_exen_clash__issues


class TimetablesExportEngineClashEdgeProcessor:
    """Multi-Format Export Engine processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 98
    TMT_CLASH_EDGE_FACTOR = 1.49

    def __init__(self):
        self._tmt_exen_clash__registry: Dict[str, TimetablesExportEngineClashEdgeRecord] = {}
        self._tmt_exen_clash__audit: List[str] = []

    def upsert_clash_edge_exen(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesExportEngineClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in export_engine."""
        tmt_exen_clash__rec = TimetablesExportEngineClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_exen_stage=stage,
            backtrack_ops_exen=float(value),
        )
        self._tmt_exen_clash__registry[rec_id] = tmt_exen_clash__rec
        self._tmt_exen_clash__audit.append(f"TMT:exen:ClashEdge:{rec_id}={value:.2f}")
        return tmt_exen_clash__rec

    def evaluate_clash_edge_cohort(self, tmt_exen_clash__samples: List[float]) -> Dict[str, Any]:
        """Compute ClashEdge cohort dispersion and z-score outlier count."""
        if not tmt_exen_clash__samples:
            return {"entity": "ClashEdge", "mode": "zscore_exen", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_exen_clash__scaled = [round((v * self.TMT_CLASH_EDGE_FACTOR) + 3.8, 4) for v in tmt_exen_clash__samples]
        tmt_exen_clash__n = len(tmt_exen_clash__scaled)
        tmt_exen_clash__mean = sum(tmt_exen_clash__scaled) / float(tmt_exen_clash__n)
        tmt_exen_clash__var = sum((x - tmt_exen_clash__mean) ** 2 for x in tmt_exen_clash__scaled) / float(tmt_exen_clash__n)
        tmt_exen_clash__std = math.sqrt(tmt_exen_clash__var) or 1e-6
        tmt_exen_clash__outliers = sum(1 for x in tmt_exen_clash__scaled if abs(x - tmt_exen_clash__mean) > 2.0 * tmt_exen_clash__std)
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "count": tmt_exen_clash__n,
            "mean": round(tmt_exen_clash__mean, 4),
            "std_dev": round(tmt_exen_clash__std, 4),
            "outliers": tmt_exen_clash__outliers,
        }

    def filter_clash_edge_above_exen(self, min_backtrack_ops: float = 20.0) -> List[TimetablesExportEngineClashEdgeRecord]:
        """Return ClashEdge records in export_engine where backtrack_ops_exen >= threshold."""
        return [r for r in self._tmt_exen_clash__registry.values() if r.backtrack_ops_exen >= min_backtrack_ops]

    def export_clash_edge_snapshot_exen(self) -> str:
        """Serialize ClashEdge export_engine registry state as JSON snapshot."""
        tmt_exen_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_exen_stage,
                "backtrack_ops": r.backtrack_ops_exen,
                "score": r.compute_clash_edge_score_exen(),
            }
            for r in self._tmt_exen_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "export_engine", "entity": "ClashEdge", "rows": tmt_exen_clash__rows}, indent=2)

@dataclass
class TimetablesExportEngineTimeSlotGridRecord:
    """Multi-Format Export Engine record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_exen_stage: str = "PUBLISHED"
    slack_min_exen: float = 24.8
    tmt_exen_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "exen", "time_slot_grid"])
    tmt_exen_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_exen(self, weight: float = 1.66) -> float:
        """Evaluate exen weighted slack_min score for TimeSlotGrid."""
        tmt_exen_time_s_raw = (self.slack_min_exen * weight) + 0.8
        tmt_exen_time_s_clamped = max(24.0, min(127.0, tmt_exen_time_s_raw))
        return round(tmt_exen_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid export_engine invariants and slack_min bounds [24.0, 127.0]."""
        tmt_exen_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_exen_time_s_issues.append("TMT-exen-04: missing time_slot_grid_id")
        if self.slack_min_exen < 24.0 or self.slack_min_exen > 127.0:
            tmt_exen_time_s_issues.append(f"TMT-exen-04: slack_min={self.slack_min_exen} outside [24.0, 127.0]")
        if self.timetables_exen_stage not in TMT_EXPORT_ENGINE_STATES:
            tmt_exen_time_s_issues.append(f"TMT-exen-04: invalid stage {self.timetables_exen_stage}")
        return len(tmt_exen_time_s_issues) == 0, tmt_exen_time_s_issues


class TimetablesExportEngineTimeSlotGridProcessor:
    """Multi-Format Export Engine processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 127
    TMT_TIME_SLOT_GRID_FACTOR = 1.66

    def __init__(self):
        self._tmt_exen_time_s_registry: Dict[str, TimetablesExportEngineTimeSlotGridRecord] = {}
        self._tmt_exen_time_s_audit: List[str] = []

    def upsert_time_slot_grid_exen(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesExportEngineTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in export_engine."""
        tmt_exen_time_s_rec = TimetablesExportEngineTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_exen_stage=stage,
            slack_min_exen=float(value),
        )
        self._tmt_exen_time_s_registry[rec_id] = tmt_exen_time_s_rec
        self._tmt_exen_time_s_audit.append(f"TMT:exen:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_exen_time_s_rec

    def smooth_time_slot_grid_series(self, tmt_exen_time_s_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over TimeSlotGrid slack_min time series."""
        if not tmt_exen_time_s_series:
            return {"entity": "TimeSlotGrid", "mode": "ema_exen", "ema": 0.0, "slope": 0.0}
        tmt_exen_time_s_ema = tmt_exen_time_s_series[0] * self.TMT_TIME_SLOT_GRID_FACTOR
        tmt_exen_time_s_prev = tmt_exen_time_s_ema
        for tmt_exen_time_s_pt in tmt_exen_time_s_series[1:]:
            tmt_exen_time_s_prev = tmt_exen_time_s_ema
            tmt_exen_time_s_adj = (tmt_exen_time_s_pt * self.TMT_TIME_SLOT_GRID_FACTOR) + 0.8
            tmt_exen_time_s_ema = (alpha * tmt_exen_time_s_adj) + ((1.0 - alpha) * tmt_exen_time_s_ema)
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "ema": round(tmt_exen_time_s_ema, 4),
            "slope": round(tmt_exen_time_s_ema - tmt_exen_time_s_prev, 4),
        }

    def filter_time_slot_grid_above_exen(self, min_slack_min: float = 34.5) -> List[TimetablesExportEngineTimeSlotGridRecord]:
        """Return TimeSlotGrid records in export_engine where slack_min_exen >= threshold."""
        return [r for r in self._tmt_exen_time_s_registry.values() if r.slack_min_exen >= min_slack_min]

    def export_time_slot_grid_snapshot_exen(self) -> str:
        """Serialize TimeSlotGrid export_engine registry state as JSON snapshot."""
        tmt_exen_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_exen_stage,
                "slack_min": r.slack_min_exen,
                "score": r.compute_time_slot_grid_score_exen(),
            }
            for r in self._tmt_exen_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "export_engine", "entity": "TimeSlotGrid", "rows": tmt_exen_time_s_rows}, indent=2)

@dataclass
class TimetablesExportEngineExamBlockRecord:
    """Multi-Format Export Engine record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_exen_stage: str = "UNBOUND"
    clash_count_exen: float = 12.5
    tmt_exen_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "exen", "exam_block"])
    tmt_exen_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_exen(self, weight: float = 1.83) -> float:
        """Evaluate exen weighted clash_count score for ExamBlock."""
        tmt_exen_exam_b_raw = (self.clash_count_exen * weight) + 2.5
        tmt_exen_exam_b_clamped = max(10.0, min(156.0, tmt_exen_exam_b_raw))
        return round(tmt_exen_exam_b_clamped, 4)

    def validate_exam_block_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock export_engine invariants and clash_count bounds [10.0, 156.0]."""
        tmt_exen_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_exen_exam_b_issues.append("TMT-exen-05: missing exam_block_id")
        if self.clash_count_exen < 10.0 or self.clash_count_exen > 156.0:
            tmt_exen_exam_b_issues.append(f"TMT-exen-05: clash_count={self.clash_count_exen} outside [10.0, 156.0]")
        if self.timetables_exen_stage not in TMT_EXPORT_ENGINE_STATES:
            tmt_exen_exam_b_issues.append(f"TMT-exen-05: invalid stage {self.timetables_exen_stage}")
        return len(tmt_exen_exam_b_issues) == 0, tmt_exen_exam_b_issues


class TimetablesExportEngineExamBlockProcessor:
    """Multi-Format Export Engine processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 156
    TMT_EXAM_BLOCK_FACTOR = 1.83

    def __init__(self):
        self._tmt_exen_exam_b_registry: Dict[str, TimetablesExportEngineExamBlockRecord] = {}
        self._tmt_exen_exam_b_audit: List[str] = []

    def upsert_exam_block_exen(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesExportEngineExamBlockRecord:
        """Create or update ExamBlock record with clash_count in export_engine."""
        tmt_exen_exam_b_rec = TimetablesExportEngineExamBlockRecord(
            exam_block_id=rec_id,
            timetables_exen_stage=stage,
            clash_count_exen=float(value),
        )
        self._tmt_exen_exam_b_registry[rec_id] = tmt_exen_exam_b_rec
        self._tmt_exen_exam_b_audit.append(f"TMT:exen:ExamBlock:{rec_id}={value:.2f}")
        return tmt_exen_exam_b_rec

    def quantiles_exam_block_band(self, tmt_exen_exam_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExamBlock clash_count."""
        if not tmt_exen_exam_b_values:
            return {"entity": "ExamBlock", "mode": "quantile_exen", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_exen_exam_b_sorted = sorted(round(v * self.TMT_EXAM_BLOCK_FACTOR + 2.5, 4) for v in tmt_exen_exam_b_values)
        tmt_exen_exam_b_k = len(tmt_exen_exam_b_sorted) - 1
        tmt_exen_exam_b_p25 = tmt_exen_exam_b_sorted[int(0.25 * tmt_exen_exam_b_k)]
        tmt_exen_exam_b_p50 = tmt_exen_exam_b_sorted[int(0.50 * tmt_exen_exam_b_k)]
        tmt_exen_exam_b_p90 = tmt_exen_exam_b_sorted[int(0.90 * tmt_exen_exam_b_k)]
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "p25": tmt_exen_exam_b_p25,
            "p50": tmt_exen_exam_b_p50,
            "p90": tmt_exen_exam_b_p90,
        }

    def filter_exam_block_above_exen(self, min_clash_count: float = 24.0) -> List[TimetablesExportEngineExamBlockRecord]:
        """Return ExamBlock records in export_engine where clash_count_exen >= threshold."""
        return [r for r in self._tmt_exen_exam_b_registry.values() if r.clash_count_exen >= min_clash_count]

    def export_exam_block_snapshot_exen(self) -> str:
        """Serialize ExamBlock export_engine registry state as JSON snapshot."""
        tmt_exen_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_exen_stage,
                "clash_count": r.clash_count_exen,
                "score": r.compute_exam_block_score_exen(),
            }
            for r in self._tmt_exen_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "export_engine", "entity": "ExamBlock", "rows": tmt_exen_exam_b_rows}, indent=2)

@dataclass
class TimetablesExportEngineSolverTraceRecord:
    """Multi-Format Export Engine record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_exen_stage: str = "ASSIGNED"
    room_util_pct_exen: float = 25.2
    tmt_exen_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "exen", "solver_trace"])
    tmt_exen_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_exen(self, weight: float = 1.15) -> float:
        """Evaluate exen weighted room_util_pct score for SolverTrace."""
        tmt_exen_solver_raw = (self.room_util_pct_exen * weight) + 4.2
        tmt_exen_solver_clamped = max(21.0, min(185.0, tmt_exen_solver_raw))
        return round(tmt_exen_solver_clamped, 4)

    def validate_solver_trace_bounds_exen(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace export_engine invariants and room_util_pct bounds [21.0, 185.0]."""
        tmt_exen_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_exen_solver_issues.append("TMT-exen-06: missing solver_trace_id")
        if self.room_util_pct_exen < 21.0 or self.room_util_pct_exen > 185.0:
            tmt_exen_solver_issues.append(f"TMT-exen-06: room_util_pct={self.room_util_pct_exen} outside [21.0, 185.0]")
        if self.timetables_exen_stage not in TMT_EXPORT_ENGINE_STATES:
            tmt_exen_solver_issues.append(f"TMT-exen-06: invalid stage {self.timetables_exen_stage}")
        return len(tmt_exen_solver_issues) == 0, tmt_exen_solver_issues


class TimetablesExportEngineSolverTraceProcessor:
    """Multi-Format Export Engine processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 185
    TMT_SOLVER_TRACE_FACTOR = 1.15

    def __init__(self):
        self._tmt_exen_solver_registry: Dict[str, TimetablesExportEngineSolverTraceRecord] = {}
        self._tmt_exen_solver_audit: List[str] = []

    def upsert_solver_trace_exen(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesExportEngineSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in export_engine."""
        tmt_exen_solver_rec = TimetablesExportEngineSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_exen_stage=stage,
            room_util_pct_exen=float(value),
        )
        self._tmt_exen_solver_registry[rec_id] = tmt_exen_solver_rec
        self._tmt_exen_solver_audit.append(f"TMT:exen:SolverTrace:{rec_id}={value:.2f}")
        return tmt_exen_solver_rec

    def audit_solver_trace_drift(self, tmt_exen_solver_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SolverTrace threshold drift and integrity digest."""
        tmt_exen_solver_breaches = [x for x in tmt_exen_solver_obs if x < 21.0 or x > 185.0]
        tmt_exen_solver_digest_src = f"TMT:exen:SolverTrace:{len(tmt_exen_solver_obs)}:{len(tmt_exen_solver_breaches)}"
        tmt_exen_solver_digest = hashlib.sha256(tmt_exen_solver_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_exen_solver_ratio = round(len(tmt_exen_solver_breaches) / float(len(tmt_exen_solver_obs)), 4) if tmt_exen_solver_obs else 0.0
        return {
            "entity": "SolverTrace",
            "total": len(tmt_exen_solver_obs),
            "breaches": len(tmt_exen_solver_breaches),
            "breach_ratio": tmt_exen_solver_ratio,
            "digest": tmt_exen_solver_digest,
        }

    def filter_solver_trace_above_exen(self, min_room_util_pct: float = 38.5) -> List[TimetablesExportEngineSolverTraceRecord]:
        """Return SolverTrace records in export_engine where room_util_pct_exen >= threshold."""
        return [r for r in self._tmt_exen_solver_registry.values() if r.room_util_pct_exen >= min_room_util_pct]

    def export_solver_trace_snapshot_exen(self) -> str:
        """Serialize SolverTrace export_engine registry state as JSON snapshot."""
        tmt_exen_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_exen_stage,
                "room_util_pct": r.room_util_pct_exen,
                "score": r.compute_solver_trace_score_exen(),
            }
            for r in self._tmt_exen_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "export_engine", "entity": "SolverTrace", "rows": tmt_exen_solver_rows}, indent=2)
