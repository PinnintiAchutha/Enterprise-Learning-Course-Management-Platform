"""Enterprise LMS Timetables: ETL Data Transformer.

Domain Code: TMT | Module: timetables.data_transformer
Implements field normalization, enrichment mapping, and schema projection for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_DATA_TRANSFORMER_VERSION = "2.6.4"
TMT_DATA_TRANSFORMER_SEED = 384
TMT_DATA_TRANSFORMER_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_DATA_TRANSFORMER_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesDataTransformerDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.59
    room_util_pct: float = 2.2
    backtrack_ops: float = 34.0
    slack_min: float = 1.5
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "data_transformer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_data_transformer_384"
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

class TimetablesDataTransformerService:
    """Specialized ETL Data Transformer controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 484):
        self.capacity = capacity
        self._timetables_data_transformer_items: Dict[str, TimetablesDataTransformerDescriptor] = {}
        self._timetables_data_transformer_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesDataTransformerDescriptor) -> TimetablesDataTransformerDescriptor:
        """Register CspVariable descriptor inside Timetables data_transformer."""
        uid = item.timetables_uid
        self._timetables_data_transformer_items[uid] = item
        self._timetables_data_transformer_events.append(f"TMT:DATA_TRANSFORMER:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_data_transformer_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "data_transformer", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "data_transformer",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesDataTransformerCspVariableRecord:
    """ETL Data Transformer record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_datr_stage: str = "UNBOUND"
    clash_count_datr: float = 12.4
    tmt_datr_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "datr", "csp_variable"])
    tmt_datr_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_datr(self, weight: float = 1.44) -> float:
        """Evaluate datr weighted clash_count score for CspVariable."""
        tmt_datr_csp_va_raw = (self.clash_count_datr * weight) + 2.4
        tmt_datr_csp_va_clamped = max(10.0, min(134.0, tmt_datr_csp_va_raw))
        return round(tmt_datr_csp_va_clamped, 4)

    def validate_csp_variable_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable data_transformer invariants and clash_count bounds [10.0, 134.0]."""
        tmt_datr_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_datr_csp_va_issues.append("TMT-datr-01: missing csp_variable_id")
        if self.clash_count_datr < 10.0 or self.clash_count_datr > 134.0:
            tmt_datr_csp_va_issues.append(f"TMT-datr-01: clash_count={self.clash_count_datr} outside [10.0, 134.0]")
        if self.timetables_datr_stage not in TMT_DATA_TRANSFORMER_STATES:
            tmt_datr_csp_va_issues.append(f"TMT-datr-01: invalid stage {self.timetables_datr_stage}")
        return len(tmt_datr_csp_va_issues) == 0, tmt_datr_csp_va_issues


class TimetablesDataTransformerCspVariableProcessor:
    """ETL Data Transformer processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 134
    TMT_CSP_VARIABLE_FACTOR = 1.44

    def __init__(self):
        self._tmt_datr_csp_va_registry: Dict[str, TimetablesDataTransformerCspVariableRecord] = {}
        self._tmt_datr_csp_va_audit: List[str] = []

    def upsert_csp_variable_datr(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesDataTransformerCspVariableRecord:
        """Create or update CspVariable record with clash_count in data_transformer."""
        tmt_datr_csp_va_rec = TimetablesDataTransformerCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_datr_stage=stage,
            clash_count_datr=float(value),
        )
        self._tmt_datr_csp_va_registry[rec_id] = tmt_datr_csp_va_rec
        self._tmt_datr_csp_va_audit.append(f"TMT:datr:CspVariable:{rec_id}={value:.2f}")
        return tmt_datr_csp_va_rec

    def evaluate_csp_variable_cohort(self, tmt_datr_csp_va_samples: List[float]) -> Dict[str, Any]:
        """Compute CspVariable cohort dispersion and z-score outlier count."""
        if not tmt_datr_csp_va_samples:
            return {"entity": "CspVariable", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_datr_csp_va_scaled = [round((v * self.TMT_CSP_VARIABLE_FACTOR) + 2.4, 4) for v in tmt_datr_csp_va_samples]
        tmt_datr_csp_va_n = len(tmt_datr_csp_va_scaled)
        tmt_datr_csp_va_mean = sum(tmt_datr_csp_va_scaled) / float(tmt_datr_csp_va_n)
        tmt_datr_csp_va_var = sum((x - tmt_datr_csp_va_mean) ** 2 for x in tmt_datr_csp_va_scaled) / float(tmt_datr_csp_va_n)
        tmt_datr_csp_va_std = math.sqrt(tmt_datr_csp_va_var) or 1e-6
        tmt_datr_csp_va_outliers = sum(1 for x in tmt_datr_csp_va_scaled if abs(x - tmt_datr_csp_va_mean) > 2.0 * tmt_datr_csp_va_std)
        return {
            "entity": "CspVariable",
            "metric": "clash_count",
            "count": tmt_datr_csp_va_n,
            "mean": round(tmt_datr_csp_va_mean, 4),
            "std_dev": round(tmt_datr_csp_va_std, 4),
            "outliers": tmt_datr_csp_va_outliers,
        }

    def filter_csp_variable_above_datr(self, min_clash_count: float = 10.0) -> List[TimetablesDataTransformerCspVariableRecord]:
        """Return CspVariable records in data_transformer where clash_count_datr >= threshold."""
        return [r for r in self._tmt_datr_csp_va_registry.values() if r.clash_count_datr >= min_clash_count]

    def export_csp_variable_snapshot_datr(self) -> str:
        """Serialize CspVariable data_transformer registry state as JSON snapshot."""
        tmt_datr_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_datr_stage,
                "clash_count": r.clash_count_datr,
                "score": r.compute_csp_variable_score_datr(),
            }
            for r in self._tmt_datr_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "data_transformer", "entity": "CspVariable", "rows": tmt_datr_csp_va_rows}, indent=2)

@dataclass
class TimetablesDataTransformerRoomCapacityRecord:
    """ETL Data Transformer record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_datr_stage: str = "ASSIGNED"
    room_util_pct_datr: float = 24.2
    tmt_datr_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "datr", "room_capacity"])
    tmt_datr_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_datr(self, weight: float = 1.61) -> float:
        """Evaluate datr weighted room_util_pct score for RoomCapacity."""
        tmt_datr_room_c_raw = (self.room_util_pct_datr * weight) + 3.2
        tmt_datr_room_c_clamped = max(21.0, min(163.0, tmt_datr_room_c_raw))
        return round(tmt_datr_room_c_clamped, 4)

    def validate_room_capacity_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity data_transformer invariants and room_util_pct bounds [21.0, 163.0]."""
        tmt_datr_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_datr_room_c_issues.append("TMT-datr-02: missing room_capacity_id")
        if self.room_util_pct_datr < 21.0 or self.room_util_pct_datr > 163.0:
            tmt_datr_room_c_issues.append(f"TMT-datr-02: room_util_pct={self.room_util_pct_datr} outside [21.0, 163.0]")
        if self.timetables_datr_stage not in TMT_DATA_TRANSFORMER_STATES:
            tmt_datr_room_c_issues.append(f"TMT-datr-02: invalid stage {self.timetables_datr_stage}")
        return len(tmt_datr_room_c_issues) == 0, tmt_datr_room_c_issues


class TimetablesDataTransformerRoomCapacityProcessor:
    """ETL Data Transformer processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 163
    TMT_ROOM_CAPACITY_FACTOR = 1.61

    def __init__(self):
        self._tmt_datr_room_c_registry: Dict[str, TimetablesDataTransformerRoomCapacityRecord] = {}
        self._tmt_datr_room_c_audit: List[str] = []

    def upsert_room_capacity_datr(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesDataTransformerRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in data_transformer."""
        tmt_datr_room_c_rec = TimetablesDataTransformerRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_datr_stage=stage,
            room_util_pct_datr=float(value),
        )
        self._tmt_datr_room_c_registry[rec_id] = tmt_datr_room_c_rec
        self._tmt_datr_room_c_audit.append(f"TMT:datr:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_datr_room_c_rec

    def smooth_room_capacity_series(self, tmt_datr_room_c_series: List[float], alpha: float = 0.4) -> Dict[str, Any]:
        """Apply exponential smoothing over RoomCapacity room_util_pct time series."""
        if not tmt_datr_room_c_series:
            return {"entity": "RoomCapacity", "mode": "ema_datr", "ema": 0.0, "slope": 0.0}
        tmt_datr_room_c_ema = tmt_datr_room_c_series[0] * self.TMT_ROOM_CAPACITY_FACTOR
        tmt_datr_room_c_prev = tmt_datr_room_c_ema
        for tmt_datr_room_c_pt in tmt_datr_room_c_series[1:]:
            tmt_datr_room_c_prev = tmt_datr_room_c_ema
            tmt_datr_room_c_adj = (tmt_datr_room_c_pt * self.TMT_ROOM_CAPACITY_FACTOR) + 3.2
            tmt_datr_room_c_ema = (alpha * tmt_datr_room_c_adj) + ((1.0 - alpha) * tmt_datr_room_c_ema)
        return {
            "entity": "RoomCapacity",
            "metric": "room_util_pct",
            "ema": round(tmt_datr_room_c_ema, 4),
            "slope": round(tmt_datr_room_c_ema - tmt_datr_room_c_prev, 4),
        }

    def filter_room_capacity_above_datr(self, min_room_util_pct: float = 24.5) -> List[TimetablesDataTransformerRoomCapacityRecord]:
        """Return RoomCapacity records in data_transformer where room_util_pct_datr >= threshold."""
        return [r for r in self._tmt_datr_room_c_registry.values() if r.room_util_pct_datr >= min_room_util_pct]

    def export_room_capacity_snapshot_datr(self) -> str:
        """Serialize RoomCapacity data_transformer registry state as JSON snapshot."""
        tmt_datr_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_datr_stage,
                "room_util_pct": r.room_util_pct_datr,
                "score": r.compute_room_capacity_score_datr(),
            }
            for r in self._tmt_datr_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "data_transformer", "entity": "RoomCapacity", "rows": tmt_datr_room_c_rows}, indent=2)

@dataclass
class TimetablesDataTransformerClashEdgeRecord:
    """ETL Data Transformer record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_datr_stage: str = "SOLVED"
    backtrack_ops_datr: float = 11.0
    tmt_datr_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "datr", "clash_edge"])
    tmt_datr_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_datr(self, weight: float = 1.78) -> float:
        """Evaluate datr weighted backtrack_ops score for ClashEdge."""
        tmt_datr_clash__raw = (self.backtrack_ops_datr * weight) + 4.0
        tmt_datr_clash__clamped = max(7.0, min(192.0, tmt_datr_clash__raw))
        return round(tmt_datr_clash__clamped, 4)

    def validate_clash_edge_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge data_transformer invariants and backtrack_ops bounds [7.0, 192.0]."""
        tmt_datr_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_datr_clash__issues.append("TMT-datr-03: missing clash_edge_id")
        if self.backtrack_ops_datr < 7.0 or self.backtrack_ops_datr > 192.0:
            tmt_datr_clash__issues.append(f"TMT-datr-03: backtrack_ops={self.backtrack_ops_datr} outside [7.0, 192.0]")
        if self.timetables_datr_stage not in TMT_DATA_TRANSFORMER_STATES:
            tmt_datr_clash__issues.append(f"TMT-datr-03: invalid stage {self.timetables_datr_stage}")
        return len(tmt_datr_clash__issues) == 0, tmt_datr_clash__issues


class TimetablesDataTransformerClashEdgeProcessor:
    """ETL Data Transformer processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 192
    TMT_CLASH_EDGE_FACTOR = 1.78

    def __init__(self):
        self._tmt_datr_clash__registry: Dict[str, TimetablesDataTransformerClashEdgeRecord] = {}
        self._tmt_datr_clash__audit: List[str] = []

    def upsert_clash_edge_datr(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesDataTransformerClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in data_transformer."""
        tmt_datr_clash__rec = TimetablesDataTransformerClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_datr_stage=stage,
            backtrack_ops_datr=float(value),
        )
        self._tmt_datr_clash__registry[rec_id] = tmt_datr_clash__rec
        self._tmt_datr_clash__audit.append(f"TMT:datr:ClashEdge:{rec_id}={value:.2f}")
        return tmt_datr_clash__rec

    def quantiles_clash_edge_band(self, tmt_datr_clash__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ClashEdge backtrack_ops."""
        if not tmt_datr_clash__values:
            return {"entity": "ClashEdge", "mode": "quantile_datr", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_datr_clash__sorted = sorted(round(v * self.TMT_CLASH_EDGE_FACTOR + 4.0, 4) for v in tmt_datr_clash__values)
        tmt_datr_clash__k = len(tmt_datr_clash__sorted) - 1
        tmt_datr_clash__p25 = tmt_datr_clash__sorted[int(0.25 * tmt_datr_clash__k)]
        tmt_datr_clash__p50 = tmt_datr_clash__sorted[int(0.50 * tmt_datr_clash__k)]
        tmt_datr_clash__p90 = tmt_datr_clash__sorted[int(0.90 * tmt_datr_clash__k)]
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "p25": tmt_datr_clash__p25,
            "p50": tmt_datr_clash__p50,
            "p90": tmt_datr_clash__p90,
        }

    def filter_clash_edge_above_datr(self, min_backtrack_ops: float = 14.0) -> List[TimetablesDataTransformerClashEdgeRecord]:
        """Return ClashEdge records in data_transformer where backtrack_ops_datr >= threshold."""
        return [r for r in self._tmt_datr_clash__registry.values() if r.backtrack_ops_datr >= min_backtrack_ops]

    def export_clash_edge_snapshot_datr(self) -> str:
        """Serialize ClashEdge data_transformer registry state as JSON snapshot."""
        tmt_datr_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_datr_stage,
                "backtrack_ops": r.backtrack_ops_datr,
                "score": r.compute_clash_edge_score_datr(),
            }
            for r in self._tmt_datr_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "data_transformer", "entity": "ClashEdge", "rows": tmt_datr_clash__rows}, indent=2)

@dataclass
class TimetablesDataTransformerTimeSlotGridRecord:
    """ETL Data Transformer record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_datr_stage: str = "PUBLISHED"
    slack_min_datr: float = 18.1
    tmt_datr_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "datr", "time_slot_grid"])
    tmt_datr_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_datr(self, weight: float = 1.1) -> float:
        """Evaluate datr weighted slack_min score for TimeSlotGrid."""
        tmt_datr_time_s_raw = (self.slack_min_datr * weight) + 0.1
        tmt_datr_time_s_clamped = max(18.0, min(71.0, tmt_datr_time_s_raw))
        return round(tmt_datr_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid data_transformer invariants and slack_min bounds [18.0, 71.0]."""
        tmt_datr_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_datr_time_s_issues.append("TMT-datr-04: missing time_slot_grid_id")
        if self.slack_min_datr < 18.0 or self.slack_min_datr > 71.0:
            tmt_datr_time_s_issues.append(f"TMT-datr-04: slack_min={self.slack_min_datr} outside [18.0, 71.0]")
        if self.timetables_datr_stage not in TMT_DATA_TRANSFORMER_STATES:
            tmt_datr_time_s_issues.append(f"TMT-datr-04: invalid stage {self.timetables_datr_stage}")
        return len(tmt_datr_time_s_issues) == 0, tmt_datr_time_s_issues


class TimetablesDataTransformerTimeSlotGridProcessor:
    """ETL Data Transformer processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 71
    TMT_TIME_SLOT_GRID_FACTOR = 1.1

    def __init__(self):
        self._tmt_datr_time_s_registry: Dict[str, TimetablesDataTransformerTimeSlotGridRecord] = {}
        self._tmt_datr_time_s_audit: List[str] = []

    def upsert_time_slot_grid_datr(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesDataTransformerTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in data_transformer."""
        tmt_datr_time_s_rec = TimetablesDataTransformerTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_datr_stage=stage,
            slack_min_datr=float(value),
        )
        self._tmt_datr_time_s_registry[rec_id] = tmt_datr_time_s_rec
        self._tmt_datr_time_s_audit.append(f"TMT:datr:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_datr_time_s_rec

    def audit_time_slot_grid_drift(self, tmt_datr_time_s_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TimeSlotGrid threshold drift and integrity digest."""
        tmt_datr_time_s_breaches = [x for x in tmt_datr_time_s_obs if x < 18.0 or x > 71.0]
        tmt_datr_time_s_digest_src = f"TMT:datr:TimeSlotGrid:{len(tmt_datr_time_s_obs)}:{len(tmt_datr_time_s_breaches)}"
        tmt_datr_time_s_digest = hashlib.sha256(tmt_datr_time_s_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_datr_time_s_ratio = round(len(tmt_datr_time_s_breaches) / float(len(tmt_datr_time_s_obs)), 4) if tmt_datr_time_s_obs else 0.0
        return {
            "entity": "TimeSlotGrid",
            "total": len(tmt_datr_time_s_obs),
            "breaches": len(tmt_datr_time_s_breaches),
            "breach_ratio": tmt_datr_time_s_ratio,
            "digest": tmt_datr_time_s_digest,
        }

    def filter_time_slot_grid_above_datr(self, min_slack_min: float = 28.5) -> List[TimetablesDataTransformerTimeSlotGridRecord]:
        """Return TimeSlotGrid records in data_transformer where slack_min_datr >= threshold."""
        return [r for r in self._tmt_datr_time_s_registry.values() if r.slack_min_datr >= min_slack_min]

    def export_time_slot_grid_snapshot_datr(self) -> str:
        """Serialize TimeSlotGrid data_transformer registry state as JSON snapshot."""
        tmt_datr_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_datr_stage,
                "slack_min": r.slack_min_datr,
                "score": r.compute_time_slot_grid_score_datr(),
            }
            for r in self._tmt_datr_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "data_transformer", "entity": "TimeSlotGrid", "rows": tmt_datr_time_s_rows}, indent=2)

@dataclass
class TimetablesDataTransformerExamBlockRecord:
    """ETL Data Transformer record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_datr_stage: str = "UNBOUND"
    clash_count_datr: float = 4.9
    tmt_datr_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "datr", "exam_block"])
    tmt_datr_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_datr(self, weight: float = 1.27) -> float:
        """Evaluate datr weighted clash_count score for ExamBlock."""
        tmt_datr_exam_b_raw = (self.clash_count_datr * weight) + 0.9
        tmt_datr_exam_b_clamped = max(4.0, min(100.0, tmt_datr_exam_b_raw))
        return round(tmt_datr_exam_b_clamped, 4)

    def validate_exam_block_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock data_transformer invariants and clash_count bounds [4.0, 100.0]."""
        tmt_datr_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_datr_exam_b_issues.append("TMT-datr-05: missing exam_block_id")
        if self.clash_count_datr < 4.0 or self.clash_count_datr > 100.0:
            tmt_datr_exam_b_issues.append(f"TMT-datr-05: clash_count={self.clash_count_datr} outside [4.0, 100.0]")
        if self.timetables_datr_stage not in TMT_DATA_TRANSFORMER_STATES:
            tmt_datr_exam_b_issues.append(f"TMT-datr-05: invalid stage {self.timetables_datr_stage}")
        return len(tmt_datr_exam_b_issues) == 0, tmt_datr_exam_b_issues


class TimetablesDataTransformerExamBlockProcessor:
    """ETL Data Transformer processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 100
    TMT_EXAM_BLOCK_FACTOR = 1.27

    def __init__(self):
        self._tmt_datr_exam_b_registry: Dict[str, TimetablesDataTransformerExamBlockRecord] = {}
        self._tmt_datr_exam_b_audit: List[str] = []

    def upsert_exam_block_datr(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesDataTransformerExamBlockRecord:
        """Create or update ExamBlock record with clash_count in data_transformer."""
        tmt_datr_exam_b_rec = TimetablesDataTransformerExamBlockRecord(
            exam_block_id=rec_id,
            timetables_datr_stage=stage,
            clash_count_datr=float(value),
        )
        self._tmt_datr_exam_b_registry[rec_id] = tmt_datr_exam_b_rec
        self._tmt_datr_exam_b_audit.append(f"TMT:datr:ExamBlock:{rec_id}={value:.2f}")
        return tmt_datr_exam_b_rec

    def entropy_exam_block_buckets(self, tmt_datr_exam_b_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for ExamBlock."""
        if not tmt_datr_exam_b_points:
            return {"entity": "ExamBlock", "mode": "entropy_datr", "entropy": 0.0, "bins": bins}
        tmt_datr_exam_b_lo, tmt_datr_exam_b_hi = min(tmt_datr_exam_b_points), max(tmt_datr_exam_b_points)
        tmt_datr_exam_b_span = (tmt_datr_exam_b_hi - tmt_datr_exam_b_lo) or 1.0
        tmt_datr_exam_b_hist = [0] * bins
        for tmt_datr_exam_b_p in tmt_datr_exam_b_points:
            tmt_datr_exam_b_bi = min(bins - 1, int(((tmt_datr_exam_b_p - tmt_datr_exam_b_lo) / tmt_datr_exam_b_span) * bins))
            tmt_datr_exam_b_hist[tmt_datr_exam_b_bi] += 1
        tmt_datr_exam_b_tot = float(len(tmt_datr_exam_b_points))
        tmt_datr_exam_b_ent = -sum((c / tmt_datr_exam_b_tot) * math.log2(c / tmt_datr_exam_b_tot) for c in tmt_datr_exam_b_hist if c > 0)
        return {
            "entity": "ExamBlock",
            "bins": tmt_datr_exam_b_hist,
            "entropy": round(tmt_datr_exam_b_ent, 4),
        }

    def filter_exam_block_above_datr(self, min_clash_count: float = 18.0) -> List[TimetablesDataTransformerExamBlockRecord]:
        """Return ExamBlock records in data_transformer where clash_count_datr >= threshold."""
        return [r for r in self._tmt_datr_exam_b_registry.values() if r.clash_count_datr >= min_clash_count]

    def export_exam_block_snapshot_datr(self) -> str:
        """Serialize ExamBlock data_transformer registry state as JSON snapshot."""
        tmt_datr_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_datr_stage,
                "clash_count": r.clash_count_datr,
                "score": r.compute_exam_block_score_datr(),
            }
            for r in self._tmt_datr_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "data_transformer", "entity": "ExamBlock", "rows": tmt_datr_exam_b_rows}, indent=2)

@dataclass
class TimetablesDataTransformerSolverTraceRecord:
    """ETL Data Transformer record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_datr_stage: str = "ASSIGNED"
    room_util_pct_datr: float = 16.7
    tmt_datr_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "datr", "solver_trace"])
    tmt_datr_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_datr(self, weight: float = 1.44) -> float:
        """Evaluate datr weighted room_util_pct score for SolverTrace."""
        tmt_datr_solver_raw = (self.room_util_pct_datr * weight) + 1.7
        tmt_datr_solver_clamped = max(15.0, min(129.0, tmt_datr_solver_raw))
        return round(tmt_datr_solver_clamped, 4)

    def validate_solver_trace_bounds_datr(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace data_transformer invariants and room_util_pct bounds [15.0, 129.0]."""
        tmt_datr_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_datr_solver_issues.append("TMT-datr-06: missing solver_trace_id")
        if self.room_util_pct_datr < 15.0 or self.room_util_pct_datr > 129.0:
            tmt_datr_solver_issues.append(f"TMT-datr-06: room_util_pct={self.room_util_pct_datr} outside [15.0, 129.0]")
        if self.timetables_datr_stage not in TMT_DATA_TRANSFORMER_STATES:
            tmt_datr_solver_issues.append(f"TMT-datr-06: invalid stage {self.timetables_datr_stage}")
        return len(tmt_datr_solver_issues) == 0, tmt_datr_solver_issues


class TimetablesDataTransformerSolverTraceProcessor:
    """ETL Data Transformer processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 129
    TMT_SOLVER_TRACE_FACTOR = 1.44

    def __init__(self):
        self._tmt_datr_solver_registry: Dict[str, TimetablesDataTransformerSolverTraceRecord] = {}
        self._tmt_datr_solver_audit: List[str] = []

    def upsert_solver_trace_datr(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesDataTransformerSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in data_transformer."""
        tmt_datr_solver_rec = TimetablesDataTransformerSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_datr_stage=stage,
            room_util_pct_datr=float(value),
        )
        self._tmt_datr_solver_registry[rec_id] = tmt_datr_solver_rec
        self._tmt_datr_solver_audit.append(f"TMT:datr:SolverTrace:{rec_id}={value:.2f}")
        return tmt_datr_solver_rec

    def evaluate_solver_trace_cohort(self, tmt_datr_solver_samples: List[float]) -> Dict[str, Any]:
        """Compute SolverTrace cohort dispersion and z-score outlier count."""
        if not tmt_datr_solver_samples:
            return {"entity": "SolverTrace", "mode": "zscore_datr", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_datr_solver_scaled = [round((v * self.TMT_SOLVER_TRACE_FACTOR) + 1.7, 4) for v in tmt_datr_solver_samples]
        tmt_datr_solver_n = len(tmt_datr_solver_scaled)
        tmt_datr_solver_mean = sum(tmt_datr_solver_scaled) / float(tmt_datr_solver_n)
        tmt_datr_solver_var = sum((x - tmt_datr_solver_mean) ** 2 for x in tmt_datr_solver_scaled) / float(tmt_datr_solver_n)
        tmt_datr_solver_std = math.sqrt(tmt_datr_solver_var) or 1e-6
        tmt_datr_solver_outliers = sum(1 for x in tmt_datr_solver_scaled if abs(x - tmt_datr_solver_mean) > 2.0 * tmt_datr_solver_std)
        return {
            "entity": "SolverTrace",
            "metric": "room_util_pct",
            "count": tmt_datr_solver_n,
            "mean": round(tmt_datr_solver_mean, 4),
            "std_dev": round(tmt_datr_solver_std, 4),
            "outliers": tmt_datr_solver_outliers,
        }

    def filter_solver_trace_above_datr(self, min_room_util_pct: float = 32.5) -> List[TimetablesDataTransformerSolverTraceRecord]:
        """Return SolverTrace records in data_transformer where room_util_pct_datr >= threshold."""
        return [r for r in self._tmt_datr_solver_registry.values() if r.room_util_pct_datr >= min_room_util_pct]

    def export_solver_trace_snapshot_datr(self) -> str:
        """Serialize SolverTrace data_transformer registry state as JSON snapshot."""
        tmt_datr_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_datr_stage,
                "room_util_pct": r.room_util_pct_datr,
                "score": r.compute_solver_trace_score_datr(),
            }
            for r in self._tmt_datr_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "data_transformer", "entity": "SolverTrace", "rows": tmt_datr_solver_rows}, indent=2)
