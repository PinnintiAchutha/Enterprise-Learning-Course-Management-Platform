"""Enterprise LMS Timetables: Entity Schema & Type Annotations.

Domain Code: TMT | Module: timetables.schema_definitions
Implements dataclass schemas, field constraints, and typed JSON serialization for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_SCHEMA_DEFINITIONS_VERSION = "2.6.9"
TMT_SCHEMA_DEFINITIONS_SEED = 349
TMT_SCHEMA_DEFINITIONS_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_SCHEMA_DEFINITIONS_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesSchemaDefinitionsDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.74
    room_util_pct: float = 1.95
    backtrack_ops: float = 89.0
    slack_min: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "schema_definitions"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_schema_definitions_349"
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

class TimetablesSchemaDefinitionsService:
    """Specialized Entity Schema & Type Annotations controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 449):
        self.capacity = capacity
        self._timetables_schema_definitions_items: Dict[str, TimetablesSchemaDefinitionsDescriptor] = {}
        self._timetables_schema_definitions_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesSchemaDefinitionsDescriptor) -> TimetablesSchemaDefinitionsDescriptor:
        """Register CspVariable descriptor inside Timetables schema_definitions."""
        uid = item.timetables_uid
        self._timetables_schema_definitions_items[uid] = item
        self._timetables_schema_definitions_events.append(f"TMT:SCHEMA_DEFINITIONS:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_schema_definitions_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "schema_definitions", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "schema_definitions",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesSchemaDefinitionsCspVariableRecord:
    """Entity Schema & Type Annotations record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_scde_stage: str = "UNBOUND"
    clash_count_scde: float = 26.3
    tmt_scde_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "scde", "csp_variable"])
    tmt_scde_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_scde(self, weight: float = 1.09) -> float:
        """Evaluate scde weighted clash_count score for CspVariable."""
        tmt_scde_csp_va_raw = (self.clash_count_scde * weight) + 1.3
        tmt_scde_csp_va_clamped = max(25.0, min(99.0, tmt_scde_csp_va_raw))
        return round(tmt_scde_csp_va_clamped, 4)

    def validate_csp_variable_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable schema_definitions invariants and clash_count bounds [25.0, 99.0]."""
        tmt_scde_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_scde_csp_va_issues.append("TMT-scde-01: missing csp_variable_id")
        if self.clash_count_scde < 25.0 or self.clash_count_scde > 99.0:
            tmt_scde_csp_va_issues.append(f"TMT-scde-01: clash_count={self.clash_count_scde} outside [25.0, 99.0]")
        if self.timetables_scde_stage not in TMT_SCHEMA_DEFINITIONS_STATES:
            tmt_scde_csp_va_issues.append(f"TMT-scde-01: invalid stage {self.timetables_scde_stage}")
        return len(tmt_scde_csp_va_issues) == 0, tmt_scde_csp_va_issues


class TimetablesSchemaDefinitionsCspVariableProcessor:
    """Entity Schema & Type Annotations processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 99
    TMT_CSP_VARIABLE_FACTOR = 1.09

    def __init__(self):
        self._tmt_scde_csp_va_registry: Dict[str, TimetablesSchemaDefinitionsCspVariableRecord] = {}
        self._tmt_scde_csp_va_audit: List[str] = []

    def upsert_csp_variable_scde(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesSchemaDefinitionsCspVariableRecord:
        """Create or update CspVariable record with clash_count in schema_definitions."""
        tmt_scde_csp_va_rec = TimetablesSchemaDefinitionsCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_scde_stage=stage,
            clash_count_scde=float(value),
        )
        self._tmt_scde_csp_va_registry[rec_id] = tmt_scde_csp_va_rec
        self._tmt_scde_csp_va_audit.append(f"TMT:scde:CspVariable:{rec_id}={value:.2f}")
        return tmt_scde_csp_va_rec

    def evaluate_csp_variable_cohort(self, tmt_scde_csp_va_samples: List[float]) -> Dict[str, Any]:
        """Compute CspVariable cohort dispersion and z-score outlier count."""
        if not tmt_scde_csp_va_samples:
            return {"entity": "CspVariable", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_scde_csp_va_scaled = [round((v * self.TMT_CSP_VARIABLE_FACTOR) + 1.3, 4) for v in tmt_scde_csp_va_samples]
        tmt_scde_csp_va_n = len(tmt_scde_csp_va_scaled)
        tmt_scde_csp_va_mean = sum(tmt_scde_csp_va_scaled) / float(tmt_scde_csp_va_n)
        tmt_scde_csp_va_var = sum((x - tmt_scde_csp_va_mean) ** 2 for x in tmt_scde_csp_va_scaled) / float(tmt_scde_csp_va_n)
        tmt_scde_csp_va_std = math.sqrt(tmt_scde_csp_va_var) or 1e-6
        tmt_scde_csp_va_outliers = sum(1 for x in tmt_scde_csp_va_scaled if abs(x - tmt_scde_csp_va_mean) > 2.0 * tmt_scde_csp_va_std)
        return {
            "entity": "CspVariable",
            "metric": "clash_count",
            "count": tmt_scde_csp_va_n,
            "mean": round(tmt_scde_csp_va_mean, 4),
            "std_dev": round(tmt_scde_csp_va_std, 4),
            "outliers": tmt_scde_csp_va_outliers,
        }

    def filter_csp_variable_above_scde(self, min_clash_count: float = 25.0) -> List[TimetablesSchemaDefinitionsCspVariableRecord]:
        """Return CspVariable records in schema_definitions where clash_count_scde >= threshold."""
        return [r for r in self._tmt_scde_csp_va_registry.values() if r.clash_count_scde >= min_clash_count]

    def export_csp_variable_snapshot_scde(self) -> str:
        """Serialize CspVariable schema_definitions registry state as JSON snapshot."""
        tmt_scde_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_scde_stage,
                "clash_count": r.clash_count_scde,
                "score": r.compute_csp_variable_score_scde(),
            }
            for r in self._tmt_scde_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "schema_definitions", "entity": "CspVariable", "rows": tmt_scde_csp_va_rows}, indent=2)

@dataclass
class TimetablesSchemaDefinitionsRoomCapacityRecord:
    """Entity Schema & Type Annotations record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_scde_stage: str = "ASSIGNED"
    room_util_pct_scde: float = 14.3
    tmt_scde_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "scde", "room_capacity"])
    tmt_scde_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_scde(self, weight: float = 1.26) -> float:
        """Evaluate scde weighted room_util_pct score for RoomCapacity."""
        tmt_scde_room_c_raw = (self.room_util_pct_scde * weight) + 3.3
        tmt_scde_room_c_clamped = max(11.0, min(128.0, tmt_scde_room_c_raw))
        return round(tmt_scde_room_c_clamped, 4)

    def validate_room_capacity_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity schema_definitions invariants and room_util_pct bounds [11.0, 128.0]."""
        tmt_scde_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_scde_room_c_issues.append("TMT-scde-02: missing room_capacity_id")
        if self.room_util_pct_scde < 11.0 or self.room_util_pct_scde > 128.0:
            tmt_scde_room_c_issues.append(f"TMT-scde-02: room_util_pct={self.room_util_pct_scde} outside [11.0, 128.0]")
        if self.timetables_scde_stage not in TMT_SCHEMA_DEFINITIONS_STATES:
            tmt_scde_room_c_issues.append(f"TMT-scde-02: invalid stage {self.timetables_scde_stage}")
        return len(tmt_scde_room_c_issues) == 0, tmt_scde_room_c_issues


class TimetablesSchemaDefinitionsRoomCapacityProcessor:
    """Entity Schema & Type Annotations processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 128
    TMT_ROOM_CAPACITY_FACTOR = 1.26

    def __init__(self):
        self._tmt_scde_room_c_registry: Dict[str, TimetablesSchemaDefinitionsRoomCapacityRecord] = {}
        self._tmt_scde_room_c_audit: List[str] = []

    def upsert_room_capacity_scde(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesSchemaDefinitionsRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in schema_definitions."""
        tmt_scde_room_c_rec = TimetablesSchemaDefinitionsRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_scde_stage=stage,
            room_util_pct_scde=float(value),
        )
        self._tmt_scde_room_c_registry[rec_id] = tmt_scde_room_c_rec
        self._tmt_scde_room_c_audit.append(f"TMT:scde:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_scde_room_c_rec

    def smooth_room_capacity_series(self, tmt_scde_room_c_series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over RoomCapacity room_util_pct time series."""
        if not tmt_scde_room_c_series:
            return {"entity": "RoomCapacity", "mode": "ema_scde", "ema": 0.0, "slope": 0.0}
        tmt_scde_room_c_ema = tmt_scde_room_c_series[0] * self.TMT_ROOM_CAPACITY_FACTOR
        tmt_scde_room_c_prev = tmt_scde_room_c_ema
        for tmt_scde_room_c_pt in tmt_scde_room_c_series[1:]:
            tmt_scde_room_c_prev = tmt_scde_room_c_ema
            tmt_scde_room_c_adj = (tmt_scde_room_c_pt * self.TMT_ROOM_CAPACITY_FACTOR) + 3.3
            tmt_scde_room_c_ema = (alpha * tmt_scde_room_c_adj) + ((1.0 - alpha) * tmt_scde_room_c_ema)
        return {
            "entity": "RoomCapacity",
            "metric": "room_util_pct",
            "ema": round(tmt_scde_room_c_ema, 4),
            "slope": round(tmt_scde_room_c_ema - tmt_scde_room_c_prev, 4),
        }

    def filter_room_capacity_above_scde(self, min_room_util_pct: float = 14.5) -> List[TimetablesSchemaDefinitionsRoomCapacityRecord]:
        """Return RoomCapacity records in schema_definitions where room_util_pct_scde >= threshold."""
        return [r for r in self._tmt_scde_room_c_registry.values() if r.room_util_pct_scde >= min_room_util_pct]

    def export_room_capacity_snapshot_scde(self) -> str:
        """Serialize RoomCapacity schema_definitions registry state as JSON snapshot."""
        tmt_scde_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_scde_stage,
                "room_util_pct": r.room_util_pct_scde,
                "score": r.compute_room_capacity_score_scde(),
            }
            for r in self._tmt_scde_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "schema_definitions", "entity": "RoomCapacity", "rows": tmt_scde_room_c_rows}, indent=2)

@dataclass
class TimetablesSchemaDefinitionsClashEdgeRecord:
    """Entity Schema & Type Annotations record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_scde_stage: str = "SOLVED"
    backtrack_ops_scde: float = 22.6
    tmt_scde_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "scde", "clash_edge"])
    tmt_scde_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_scde(self, weight: float = 1.43) -> float:
        """Evaluate scde weighted backtrack_ops score for ClashEdge."""
        tmt_scde_clash__raw = (self.backtrack_ops_scde * weight) + 0.6
        tmt_scde_clash__clamped = max(22.0, min(157.0, tmt_scde_clash__raw))
        return round(tmt_scde_clash__clamped, 4)

    def validate_clash_edge_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge schema_definitions invariants and backtrack_ops bounds [22.0, 157.0]."""
        tmt_scde_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_scde_clash__issues.append("TMT-scde-03: missing clash_edge_id")
        if self.backtrack_ops_scde < 22.0 or self.backtrack_ops_scde > 157.0:
            tmt_scde_clash__issues.append(f"TMT-scde-03: backtrack_ops={self.backtrack_ops_scde} outside [22.0, 157.0]")
        if self.timetables_scde_stage not in TMT_SCHEMA_DEFINITIONS_STATES:
            tmt_scde_clash__issues.append(f"TMT-scde-03: invalid stage {self.timetables_scde_stage}")
        return len(tmt_scde_clash__issues) == 0, tmt_scde_clash__issues


class TimetablesSchemaDefinitionsClashEdgeProcessor:
    """Entity Schema & Type Annotations processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 157
    TMT_CLASH_EDGE_FACTOR = 1.43

    def __init__(self):
        self._tmt_scde_clash__registry: Dict[str, TimetablesSchemaDefinitionsClashEdgeRecord] = {}
        self._tmt_scde_clash__audit: List[str] = []

    def upsert_clash_edge_scde(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesSchemaDefinitionsClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in schema_definitions."""
        tmt_scde_clash__rec = TimetablesSchemaDefinitionsClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_scde_stage=stage,
            backtrack_ops_scde=float(value),
        )
        self._tmt_scde_clash__registry[rec_id] = tmt_scde_clash__rec
        self._tmt_scde_clash__audit.append(f"TMT:scde:ClashEdge:{rec_id}={value:.2f}")
        return tmt_scde_clash__rec

    def quantiles_clash_edge_band(self, tmt_scde_clash__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ClashEdge backtrack_ops."""
        if not tmt_scde_clash__values:
            return {"entity": "ClashEdge", "mode": "quantile_scde", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_scde_clash__sorted = sorted(round(v * self.TMT_CLASH_EDGE_FACTOR + 0.6, 4) for v in tmt_scde_clash__values)
        tmt_scde_clash__k = len(tmt_scde_clash__sorted) - 1
        tmt_scde_clash__p25 = tmt_scde_clash__sorted[int(0.25 * tmt_scde_clash__k)]
        tmt_scde_clash__p50 = tmt_scde_clash__sorted[int(0.50 * tmt_scde_clash__k)]
        tmt_scde_clash__p90 = tmt_scde_clash__sorted[int(0.90 * tmt_scde_clash__k)]
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "p25": tmt_scde_clash__p25,
            "p50": tmt_scde_clash__p50,
            "p90": tmt_scde_clash__p90,
        }

    def filter_clash_edge_above_scde(self, min_backtrack_ops: float = 29.0) -> List[TimetablesSchemaDefinitionsClashEdgeRecord]:
        """Return ClashEdge records in schema_definitions where backtrack_ops_scde >= threshold."""
        return [r for r in self._tmt_scde_clash__registry.values() if r.backtrack_ops_scde >= min_backtrack_ops]

    def export_clash_edge_snapshot_scde(self) -> str:
        """Serialize ClashEdge schema_definitions registry state as JSON snapshot."""
        tmt_scde_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_scde_stage,
                "backtrack_ops": r.backtrack_ops_scde,
                "score": r.compute_clash_edge_score_scde(),
            }
            for r in self._tmt_scde_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "schema_definitions", "entity": "ClashEdge", "rows": tmt_scde_clash__rows}, indent=2)

@dataclass
class TimetablesSchemaDefinitionsTimeSlotGridRecord:
    """Entity Schema & Type Annotations record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_scde_stage: str = "PUBLISHED"
    slack_min_scde: float = 10.6
    tmt_scde_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "scde", "time_slot_grid"])
    tmt_scde_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_scde(self, weight: float = 1.6) -> float:
        """Evaluate scde weighted slack_min score for TimeSlotGrid."""
        tmt_scde_time_s_raw = (self.slack_min_scde * weight) + 2.6
        tmt_scde_time_s_clamped = max(8.0, min(186.0, tmt_scde_time_s_raw))
        return round(tmt_scde_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid schema_definitions invariants and slack_min bounds [8.0, 186.0]."""
        tmt_scde_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_scde_time_s_issues.append("TMT-scde-04: missing time_slot_grid_id")
        if self.slack_min_scde < 8.0 or self.slack_min_scde > 186.0:
            tmt_scde_time_s_issues.append(f"TMT-scde-04: slack_min={self.slack_min_scde} outside [8.0, 186.0]")
        if self.timetables_scde_stage not in TMT_SCHEMA_DEFINITIONS_STATES:
            tmt_scde_time_s_issues.append(f"TMT-scde-04: invalid stage {self.timetables_scde_stage}")
        return len(tmt_scde_time_s_issues) == 0, tmt_scde_time_s_issues


class TimetablesSchemaDefinitionsTimeSlotGridProcessor:
    """Entity Schema & Type Annotations processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 186
    TMT_TIME_SLOT_GRID_FACTOR = 1.6

    def __init__(self):
        self._tmt_scde_time_s_registry: Dict[str, TimetablesSchemaDefinitionsTimeSlotGridRecord] = {}
        self._tmt_scde_time_s_audit: List[str] = []

    def upsert_time_slot_grid_scde(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesSchemaDefinitionsTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in schema_definitions."""
        tmt_scde_time_s_rec = TimetablesSchemaDefinitionsTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_scde_stage=stage,
            slack_min_scde=float(value),
        )
        self._tmt_scde_time_s_registry[rec_id] = tmt_scde_time_s_rec
        self._tmt_scde_time_s_audit.append(f"TMT:scde:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_scde_time_s_rec

    def audit_time_slot_grid_drift(self, tmt_scde_time_s_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TimeSlotGrid threshold drift and integrity digest."""
        tmt_scde_time_s_breaches = [x for x in tmt_scde_time_s_obs if x < 8.0 or x > 186.0]
        tmt_scde_time_s_digest_src = f"TMT:scde:TimeSlotGrid:{len(tmt_scde_time_s_obs)}:{len(tmt_scde_time_s_breaches)}"
        tmt_scde_time_s_digest = hashlib.sha256(tmt_scde_time_s_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_scde_time_s_ratio = round(len(tmt_scde_time_s_breaches) / float(len(tmt_scde_time_s_obs)), 4) if tmt_scde_time_s_obs else 0.0
        return {
            "entity": "TimeSlotGrid",
            "total": len(tmt_scde_time_s_obs),
            "breaches": len(tmt_scde_time_s_breaches),
            "breach_ratio": tmt_scde_time_s_ratio,
            "digest": tmt_scde_time_s_digest,
        }

    def filter_time_slot_grid_above_scde(self, min_slack_min: float = 18.5) -> List[TimetablesSchemaDefinitionsTimeSlotGridRecord]:
        """Return TimeSlotGrid records in schema_definitions where slack_min_scde >= threshold."""
        return [r for r in self._tmt_scde_time_s_registry.values() if r.slack_min_scde >= min_slack_min]

    def export_time_slot_grid_snapshot_scde(self) -> str:
        """Serialize TimeSlotGrid schema_definitions registry state as JSON snapshot."""
        tmt_scde_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_scde_stage,
                "slack_min": r.slack_min_scde,
                "score": r.compute_time_slot_grid_score_scde(),
            }
            for r in self._tmt_scde_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "schema_definitions", "entity": "TimeSlotGrid", "rows": tmt_scde_time_s_rows}, indent=2)

@dataclass
class TimetablesSchemaDefinitionsExamBlockRecord:
    """Entity Schema & Type Annotations record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_scde_stage: str = "UNBOUND"
    clash_count_scde: float = 23.6
    tmt_scde_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "scde", "exam_block"])
    tmt_scde_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_scde(self, weight: float = 1.77) -> float:
        """Evaluate scde weighted clash_count score for ExamBlock."""
        tmt_scde_exam_b_raw = (self.clash_count_scde * weight) + 4.6
        tmt_scde_exam_b_clamped = max(19.0, min(65.0, tmt_scde_exam_b_raw))
        return round(tmt_scde_exam_b_clamped, 4)

    def validate_exam_block_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock schema_definitions invariants and clash_count bounds [19.0, 65.0]."""
        tmt_scde_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_scde_exam_b_issues.append("TMT-scde-05: missing exam_block_id")
        if self.clash_count_scde < 19.0 or self.clash_count_scde > 65.0:
            tmt_scde_exam_b_issues.append(f"TMT-scde-05: clash_count={self.clash_count_scde} outside [19.0, 65.0]")
        if self.timetables_scde_stage not in TMT_SCHEMA_DEFINITIONS_STATES:
            tmt_scde_exam_b_issues.append(f"TMT-scde-05: invalid stage {self.timetables_scde_stage}")
        return len(tmt_scde_exam_b_issues) == 0, tmt_scde_exam_b_issues


class TimetablesSchemaDefinitionsExamBlockProcessor:
    """Entity Schema & Type Annotations processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 65
    TMT_EXAM_BLOCK_FACTOR = 1.77

    def __init__(self):
        self._tmt_scde_exam_b_registry: Dict[str, TimetablesSchemaDefinitionsExamBlockRecord] = {}
        self._tmt_scde_exam_b_audit: List[str] = []

    def upsert_exam_block_scde(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesSchemaDefinitionsExamBlockRecord:
        """Create or update ExamBlock record with clash_count in schema_definitions."""
        tmt_scde_exam_b_rec = TimetablesSchemaDefinitionsExamBlockRecord(
            exam_block_id=rec_id,
            timetables_scde_stage=stage,
            clash_count_scde=float(value),
        )
        self._tmt_scde_exam_b_registry[rec_id] = tmt_scde_exam_b_rec
        self._tmt_scde_exam_b_audit.append(f"TMT:scde:ExamBlock:{rec_id}={value:.2f}")
        return tmt_scde_exam_b_rec

    def entropy_exam_block_buckets(self, tmt_scde_exam_b_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ExamBlock."""
        if not tmt_scde_exam_b_points:
            return {"entity": "ExamBlock", "mode": "entropy_scde", "entropy": 0.0, "bins": bins}
        tmt_scde_exam_b_lo, tmt_scde_exam_b_hi = min(tmt_scde_exam_b_points), max(tmt_scde_exam_b_points)
        tmt_scde_exam_b_span = (tmt_scde_exam_b_hi - tmt_scde_exam_b_lo) or 1.0
        tmt_scde_exam_b_hist = [0] * bins
        for tmt_scde_exam_b_p in tmt_scde_exam_b_points:
            tmt_scde_exam_b_bi = min(bins - 1, int(((tmt_scde_exam_b_p - tmt_scde_exam_b_lo) / tmt_scde_exam_b_span) * bins))
            tmt_scde_exam_b_hist[tmt_scde_exam_b_bi] += 1
        tmt_scde_exam_b_tot = float(len(tmt_scde_exam_b_points))
        tmt_scde_exam_b_ent = -sum((c / tmt_scde_exam_b_tot) * math.log2(c / tmt_scde_exam_b_tot) for c in tmt_scde_exam_b_hist if c > 0)
        return {
            "entity": "ExamBlock",
            "bins": tmt_scde_exam_b_hist,
            "entropy": round(tmt_scde_exam_b_ent, 4),
        }

    def filter_exam_block_above_scde(self, min_clash_count: float = 33.0) -> List[TimetablesSchemaDefinitionsExamBlockRecord]:
        """Return ExamBlock records in schema_definitions where clash_count_scde >= threshold."""
        return [r for r in self._tmt_scde_exam_b_registry.values() if r.clash_count_scde >= min_clash_count]

    def export_exam_block_snapshot_scde(self) -> str:
        """Serialize ExamBlock schema_definitions registry state as JSON snapshot."""
        tmt_scde_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_scde_stage,
                "clash_count": r.clash_count_scde,
                "score": r.compute_exam_block_score_scde(),
            }
            for r in self._tmt_scde_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "schema_definitions", "entity": "ExamBlock", "rows": tmt_scde_exam_b_rows}, indent=2)

@dataclass
class TimetablesSchemaDefinitionsSolverTraceRecord:
    """Entity Schema & Type Annotations record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_scde_stage: str = "ASSIGNED"
    room_util_pct_scde: float = 6.9
    tmt_scde_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "scde", "solver_trace"])
    tmt_scde_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_scde(self, weight: float = 1.09) -> float:
        """Evaluate scde weighted room_util_pct score for SolverTrace."""
        tmt_scde_solver_raw = (self.room_util_pct_scde * weight) + 1.9
        tmt_scde_solver_clamped = max(5.0, min(94.0, tmt_scde_solver_raw))
        return round(tmt_scde_solver_clamped, 4)

    def validate_solver_trace_bounds_scde(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace schema_definitions invariants and room_util_pct bounds [5.0, 94.0]."""
        tmt_scde_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_scde_solver_issues.append("TMT-scde-06: missing solver_trace_id")
        if self.room_util_pct_scde < 5.0 or self.room_util_pct_scde > 94.0:
            tmt_scde_solver_issues.append(f"TMT-scde-06: room_util_pct={self.room_util_pct_scde} outside [5.0, 94.0]")
        if self.timetables_scde_stage not in TMT_SCHEMA_DEFINITIONS_STATES:
            tmt_scde_solver_issues.append(f"TMT-scde-06: invalid stage {self.timetables_scde_stage}")
        return len(tmt_scde_solver_issues) == 0, tmt_scde_solver_issues


class TimetablesSchemaDefinitionsSolverTraceProcessor:
    """Entity Schema & Type Annotations processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 94
    TMT_SOLVER_TRACE_FACTOR = 1.09

    def __init__(self):
        self._tmt_scde_solver_registry: Dict[str, TimetablesSchemaDefinitionsSolverTraceRecord] = {}
        self._tmt_scde_solver_audit: List[str] = []

    def upsert_solver_trace_scde(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesSchemaDefinitionsSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in schema_definitions."""
        tmt_scde_solver_rec = TimetablesSchemaDefinitionsSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_scde_stage=stage,
            room_util_pct_scde=float(value),
        )
        self._tmt_scde_solver_registry[rec_id] = tmt_scde_solver_rec
        self._tmt_scde_solver_audit.append(f"TMT:scde:SolverTrace:{rec_id}={value:.2f}")
        return tmt_scde_solver_rec

    def evaluate_solver_trace_cohort(self, tmt_scde_solver_samples: List[float]) -> Dict[str, Any]:
        """Compute SolverTrace cohort dispersion and z-score outlier count."""
        if not tmt_scde_solver_samples:
            return {"entity": "SolverTrace", "mode": "zscore_scde", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_scde_solver_scaled = [round((v * self.TMT_SOLVER_TRACE_FACTOR) + 1.9, 4) for v in tmt_scde_solver_samples]
        tmt_scde_solver_n = len(tmt_scde_solver_scaled)
        tmt_scde_solver_mean = sum(tmt_scde_solver_scaled) / float(tmt_scde_solver_n)
        tmt_scde_solver_var = sum((x - tmt_scde_solver_mean) ** 2 for x in tmt_scde_solver_scaled) / float(tmt_scde_solver_n)
        tmt_scde_solver_std = math.sqrt(tmt_scde_solver_var) or 1e-6
        tmt_scde_solver_outliers = sum(1 for x in tmt_scde_solver_scaled if abs(x - tmt_scde_solver_mean) > 2.0 * tmt_scde_solver_std)
        return {
            "entity": "SolverTrace",
            "metric": "room_util_pct",
            "count": tmt_scde_solver_n,
            "mean": round(tmt_scde_solver_mean, 4),
            "std_dev": round(tmt_scde_solver_std, 4),
            "outliers": tmt_scde_solver_outliers,
        }

    def filter_solver_trace_above_scde(self, min_room_util_pct: float = 22.5) -> List[TimetablesSchemaDefinitionsSolverTraceRecord]:
        """Return SolverTrace records in schema_definitions where room_util_pct_scde >= threshold."""
        return [r for r in self._tmt_scde_solver_registry.values() if r.room_util_pct_scde >= min_room_util_pct]

    def export_solver_trace_snapshot_scde(self) -> str:
        """Serialize SolverTrace schema_definitions registry state as JSON snapshot."""
        tmt_scde_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_scde_stage,
                "room_util_pct": r.room_util_pct_scde,
                "score": r.compute_solver_trace_score_scde(),
            }
            for r in self._tmt_scde_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "schema_definitions", "entity": "SolverTrace", "rows": tmt_scde_solver_rows}, indent=2)
