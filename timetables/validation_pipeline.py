"""Enterprise LMS Timetables: Business Invariant Validator.

Domain Code: TMT | Module: timetables.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_VALIDATION_PIPELINE_VERSION = "2.6.7"
TMT_VALIDATION_PIPELINE_SEED = 377
TMT_VALIDATION_PIPELINE_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_VALIDATION_PIPELINE_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesValidationPipelineDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.52
    room_util_pct: float = 1.85
    backtrack_ops: float = 27.0
    slack_min: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_validation_pipeline_377"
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

class TimetablesValidationPipelineService:
    """Specialized Business Invariant Validator controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 477):
        self.capacity = capacity
        self._timetables_validation_pipeline_items: Dict[str, TimetablesValidationPipelineDescriptor] = {}
        self._timetables_validation_pipeline_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesValidationPipelineDescriptor) -> TimetablesValidationPipelineDescriptor:
        """Register CspVariable descriptor inside Timetables validation_pipeline."""
        uid = item.timetables_uid
        self._timetables_validation_pipeline_items[uid] = item
        self._timetables_validation_pipeline_events.append(f"TMT:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_validation_pipeline_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "validation_pipeline", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "validation_pipeline",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesValidationPipelineCspVariableRecord:
    """Business Invariant Validator record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_vapi_stage: str = "UNBOUND"
    clash_count_vapi: float = 3.3
    tmt_vapi_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "vapi", "csp_variable"])
    tmt_vapi_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_vapi(self, weight: float = 1.37) -> float:
        """Evaluate vapi weighted clash_count score for CspVariable."""
        tmt_vapi_csp_va_raw = (self.clash_count_vapi * weight) + 0.3
        tmt_vapi_csp_va_clamped = max(3.0, min(127.0, tmt_vapi_csp_va_raw))
        return round(tmt_vapi_csp_va_clamped, 4)

    def validate_csp_variable_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable validation_pipeline invariants and clash_count bounds [3.0, 127.0]."""
        tmt_vapi_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_vapi_csp_va_issues.append("TMT-vapi-01: missing csp_variable_id")
        if self.clash_count_vapi < 3.0 or self.clash_count_vapi > 127.0:
            tmt_vapi_csp_va_issues.append(f"TMT-vapi-01: clash_count={self.clash_count_vapi} outside [3.0, 127.0]")
        if self.timetables_vapi_stage not in TMT_VALIDATION_PIPELINE_STATES:
            tmt_vapi_csp_va_issues.append(f"TMT-vapi-01: invalid stage {self.timetables_vapi_stage}")
        return len(tmt_vapi_csp_va_issues) == 0, tmt_vapi_csp_va_issues


class TimetablesValidationPipelineCspVariableProcessor:
    """Business Invariant Validator processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 127
    TMT_CSP_VARIABLE_FACTOR = 1.37

    def __init__(self):
        self._tmt_vapi_csp_va_registry: Dict[str, TimetablesValidationPipelineCspVariableRecord] = {}
        self._tmt_vapi_csp_va_audit: List[str] = []

    def upsert_csp_variable_vapi(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesValidationPipelineCspVariableRecord:
        """Create or update CspVariable record with clash_count in validation_pipeline."""
        tmt_vapi_csp_va_rec = TimetablesValidationPipelineCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_vapi_stage=stage,
            clash_count_vapi=float(value),
        )
        self._tmt_vapi_csp_va_registry[rec_id] = tmt_vapi_csp_va_rec
        self._tmt_vapi_csp_va_audit.append(f"TMT:vapi:CspVariable:{rec_id}={value:.2f}")
        return tmt_vapi_csp_va_rec

    def entropy_csp_variable_buckets(self, tmt_vapi_csp_va_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CspVariable."""
        if not tmt_vapi_csp_va_points:
            return {"entity": "CspVariable", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        tmt_vapi_csp_va_lo, tmt_vapi_csp_va_hi = min(tmt_vapi_csp_va_points), max(tmt_vapi_csp_va_points)
        tmt_vapi_csp_va_span = (tmt_vapi_csp_va_hi - tmt_vapi_csp_va_lo) or 1.0
        tmt_vapi_csp_va_hist = [0] * bins
        for tmt_vapi_csp_va_p in tmt_vapi_csp_va_points:
            tmt_vapi_csp_va_bi = min(bins - 1, int(((tmt_vapi_csp_va_p - tmt_vapi_csp_va_lo) / tmt_vapi_csp_va_span) * bins))
            tmt_vapi_csp_va_hist[tmt_vapi_csp_va_bi] += 1
        tmt_vapi_csp_va_tot = float(len(tmt_vapi_csp_va_points))
        tmt_vapi_csp_va_ent = -sum((c / tmt_vapi_csp_va_tot) * math.log2(c / tmt_vapi_csp_va_tot) for c in tmt_vapi_csp_va_hist if c > 0)
        return {
            "entity": "CspVariable",
            "bins": tmt_vapi_csp_va_hist,
            "entropy": round(tmt_vapi_csp_va_ent, 4),
        }

    def filter_csp_variable_above_vapi(self, min_clash_count: float = 3.0) -> List[TimetablesValidationPipelineCspVariableRecord]:
        """Return CspVariable records in validation_pipeline where clash_count_vapi >= threshold."""
        return [r for r in self._tmt_vapi_csp_va_registry.values() if r.clash_count_vapi >= min_clash_count]

    def export_csp_variable_snapshot_vapi(self) -> str:
        """Serialize CspVariable validation_pipeline registry state as JSON snapshot."""
        tmt_vapi_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_vapi_stage,
                "clash_count": r.clash_count_vapi,
                "score": r.compute_csp_variable_score_vapi(),
            }
            for r in self._tmt_vapi_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "validation_pipeline", "entity": "CspVariable", "rows": tmt_vapi_csp_va_rows}, indent=2)

@dataclass
class TimetablesValidationPipelineRoomCapacityRecord:
    """Business Invariant Validator record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_vapi_stage: str = "ASSIGNED"
    room_util_pct_vapi: float = 14.4
    tmt_vapi_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "vapi", "room_capacity"])
    tmt_vapi_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_vapi(self, weight: float = 1.54) -> float:
        """Evaluate vapi weighted room_util_pct score for RoomCapacity."""
        tmt_vapi_room_c_raw = (self.room_util_pct_vapi * weight) + 0.4
        tmt_vapi_room_c_clamped = max(14.0, min(156.0, tmt_vapi_room_c_raw))
        return round(tmt_vapi_room_c_clamped, 4)

    def validate_room_capacity_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity validation_pipeline invariants and room_util_pct bounds [14.0, 156.0]."""
        tmt_vapi_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_vapi_room_c_issues.append("TMT-vapi-02: missing room_capacity_id")
        if self.room_util_pct_vapi < 14.0 or self.room_util_pct_vapi > 156.0:
            tmt_vapi_room_c_issues.append(f"TMT-vapi-02: room_util_pct={self.room_util_pct_vapi} outside [14.0, 156.0]")
        if self.timetables_vapi_stage not in TMT_VALIDATION_PIPELINE_STATES:
            tmt_vapi_room_c_issues.append(f"TMT-vapi-02: invalid stage {self.timetables_vapi_stage}")
        return len(tmt_vapi_room_c_issues) == 0, tmt_vapi_room_c_issues


class TimetablesValidationPipelineRoomCapacityProcessor:
    """Business Invariant Validator processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 156
    TMT_ROOM_CAPACITY_FACTOR = 1.54

    def __init__(self):
        self._tmt_vapi_room_c_registry: Dict[str, TimetablesValidationPipelineRoomCapacityRecord] = {}
        self._tmt_vapi_room_c_audit: List[str] = []

    def upsert_room_capacity_vapi(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesValidationPipelineRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in validation_pipeline."""
        tmt_vapi_room_c_rec = TimetablesValidationPipelineRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_vapi_stage=stage,
            room_util_pct_vapi=float(value),
        )
        self._tmt_vapi_room_c_registry[rec_id] = tmt_vapi_room_c_rec
        self._tmt_vapi_room_c_audit.append(f"TMT:vapi:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_vapi_room_c_rec

    def evaluate_room_capacity_cohort(self, tmt_vapi_room_c_samples: List[float]) -> Dict[str, Any]:
        """Compute RoomCapacity cohort dispersion and z-score outlier count."""
        if not tmt_vapi_room_c_samples:
            return {"entity": "RoomCapacity", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_vapi_room_c_scaled = [round((v * self.TMT_ROOM_CAPACITY_FACTOR) + 0.4, 4) for v in tmt_vapi_room_c_samples]
        tmt_vapi_room_c_n = len(tmt_vapi_room_c_scaled)
        tmt_vapi_room_c_mean = sum(tmt_vapi_room_c_scaled) / float(tmt_vapi_room_c_n)
        tmt_vapi_room_c_var = sum((x - tmt_vapi_room_c_mean) ** 2 for x in tmt_vapi_room_c_scaled) / float(tmt_vapi_room_c_n)
        tmt_vapi_room_c_std = math.sqrt(tmt_vapi_room_c_var) or 1e-6
        tmt_vapi_room_c_outliers = sum(1 for x in tmt_vapi_room_c_scaled if abs(x - tmt_vapi_room_c_mean) > 2.0 * tmt_vapi_room_c_std)
        return {
            "entity": "RoomCapacity",
            "metric": "room_util_pct",
            "count": tmt_vapi_room_c_n,
            "mean": round(tmt_vapi_room_c_mean, 4),
            "std_dev": round(tmt_vapi_room_c_std, 4),
            "outliers": tmt_vapi_room_c_outliers,
        }

    def filter_room_capacity_above_vapi(self, min_room_util_pct: float = 17.5) -> List[TimetablesValidationPipelineRoomCapacityRecord]:
        """Return RoomCapacity records in validation_pipeline where room_util_pct_vapi >= threshold."""
        return [r for r in self._tmt_vapi_room_c_registry.values() if r.room_util_pct_vapi >= min_room_util_pct]

    def export_room_capacity_snapshot_vapi(self) -> str:
        """Serialize RoomCapacity validation_pipeline registry state as JSON snapshot."""
        tmt_vapi_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_vapi_stage,
                "room_util_pct": r.room_util_pct_vapi,
                "score": r.compute_room_capacity_score_vapi(),
            }
            for r in self._tmt_vapi_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "validation_pipeline", "entity": "RoomCapacity", "rows": tmt_vapi_room_c_rows}, indent=2)

@dataclass
class TimetablesValidationPipelineClashEdgeRecord:
    """Business Invariant Validator record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_vapi_stage: str = "SOLVED"
    backtrack_ops_vapi: float = 25.5
    tmt_vapi_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "vapi", "clash_edge"])
    tmt_vapi_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_vapi(self, weight: float = 1.71) -> float:
        """Evaluate vapi weighted backtrack_ops score for ClashEdge."""
        tmt_vapi_clash__raw = (self.backtrack_ops_vapi * weight) + 0.5
        tmt_vapi_clash__clamped = max(25.0, min(185.0, tmt_vapi_clash__raw))
        return round(tmt_vapi_clash__clamped, 4)

    def validate_clash_edge_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge validation_pipeline invariants and backtrack_ops bounds [25.0, 185.0]."""
        tmt_vapi_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_vapi_clash__issues.append("TMT-vapi-03: missing clash_edge_id")
        if self.backtrack_ops_vapi < 25.0 or self.backtrack_ops_vapi > 185.0:
            tmt_vapi_clash__issues.append(f"TMT-vapi-03: backtrack_ops={self.backtrack_ops_vapi} outside [25.0, 185.0]")
        if self.timetables_vapi_stage not in TMT_VALIDATION_PIPELINE_STATES:
            tmt_vapi_clash__issues.append(f"TMT-vapi-03: invalid stage {self.timetables_vapi_stage}")
        return len(tmt_vapi_clash__issues) == 0, tmt_vapi_clash__issues


class TimetablesValidationPipelineClashEdgeProcessor:
    """Business Invariant Validator processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 185
    TMT_CLASH_EDGE_FACTOR = 1.71

    def __init__(self):
        self._tmt_vapi_clash__registry: Dict[str, TimetablesValidationPipelineClashEdgeRecord] = {}
        self._tmt_vapi_clash__audit: List[str] = []

    def upsert_clash_edge_vapi(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesValidationPipelineClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in validation_pipeline."""
        tmt_vapi_clash__rec = TimetablesValidationPipelineClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_vapi_stage=stage,
            backtrack_ops_vapi=float(value),
        )
        self._tmt_vapi_clash__registry[rec_id] = tmt_vapi_clash__rec
        self._tmt_vapi_clash__audit.append(f"TMT:vapi:ClashEdge:{rec_id}={value:.2f}")
        return tmt_vapi_clash__rec

    def smooth_clash_edge_series(self, tmt_vapi_clash__series: List[float], alpha: float = 0.34) -> Dict[str, Any]:
        """Apply exponential smoothing over ClashEdge backtrack_ops time series."""
        if not tmt_vapi_clash__series:
            return {"entity": "ClashEdge", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        tmt_vapi_clash__ema = tmt_vapi_clash__series[0] * self.TMT_CLASH_EDGE_FACTOR
        tmt_vapi_clash__prev = tmt_vapi_clash__ema
        for tmt_vapi_clash__pt in tmt_vapi_clash__series[1:]:
            tmt_vapi_clash__prev = tmt_vapi_clash__ema
            tmt_vapi_clash__adj = (tmt_vapi_clash__pt * self.TMT_CLASH_EDGE_FACTOR) + 0.5
            tmt_vapi_clash__ema = (alpha * tmt_vapi_clash__adj) + ((1.0 - alpha) * tmt_vapi_clash__ema)
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "ema": round(tmt_vapi_clash__ema, 4),
            "slope": round(tmt_vapi_clash__ema - tmt_vapi_clash__prev, 4),
        }

    def filter_clash_edge_above_vapi(self, min_backtrack_ops: float = 32.0) -> List[TimetablesValidationPipelineClashEdgeRecord]:
        """Return ClashEdge records in validation_pipeline where backtrack_ops_vapi >= threshold."""
        return [r for r in self._tmt_vapi_clash__registry.values() if r.backtrack_ops_vapi >= min_backtrack_ops]

    def export_clash_edge_snapshot_vapi(self) -> str:
        """Serialize ClashEdge validation_pipeline registry state as JSON snapshot."""
        tmt_vapi_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_vapi_stage,
                "backtrack_ops": r.backtrack_ops_vapi,
                "score": r.compute_clash_edge_score_vapi(),
            }
            for r in self._tmt_vapi_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "validation_pipeline", "entity": "ClashEdge", "rows": tmt_vapi_clash__rows}, indent=2)

@dataclass
class TimetablesValidationPipelineTimeSlotGridRecord:
    """Business Invariant Validator record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_vapi_stage: str = "PUBLISHED"
    slack_min_vapi: float = 11.6
    tmt_vapi_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "vapi", "time_slot_grid"])
    tmt_vapi_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_vapi(self, weight: float = 1.03) -> float:
        """Evaluate vapi weighted slack_min score for TimeSlotGrid."""
        tmt_vapi_time_s_raw = (self.slack_min_vapi * weight) + 0.6
        tmt_vapi_time_s_clamped = max(11.0, min(64.0, tmt_vapi_time_s_raw))
        return round(tmt_vapi_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid validation_pipeline invariants and slack_min bounds [11.0, 64.0]."""
        tmt_vapi_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_vapi_time_s_issues.append("TMT-vapi-04: missing time_slot_grid_id")
        if self.slack_min_vapi < 11.0 or self.slack_min_vapi > 64.0:
            tmt_vapi_time_s_issues.append(f"TMT-vapi-04: slack_min={self.slack_min_vapi} outside [11.0, 64.0]")
        if self.timetables_vapi_stage not in TMT_VALIDATION_PIPELINE_STATES:
            tmt_vapi_time_s_issues.append(f"TMT-vapi-04: invalid stage {self.timetables_vapi_stage}")
        return len(tmt_vapi_time_s_issues) == 0, tmt_vapi_time_s_issues


class TimetablesValidationPipelineTimeSlotGridProcessor:
    """Business Invariant Validator processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 64
    TMT_TIME_SLOT_GRID_FACTOR = 1.03

    def __init__(self):
        self._tmt_vapi_time_s_registry: Dict[str, TimetablesValidationPipelineTimeSlotGridRecord] = {}
        self._tmt_vapi_time_s_audit: List[str] = []

    def upsert_time_slot_grid_vapi(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesValidationPipelineTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in validation_pipeline."""
        tmt_vapi_time_s_rec = TimetablesValidationPipelineTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_vapi_stage=stage,
            slack_min_vapi=float(value),
        )
        self._tmt_vapi_time_s_registry[rec_id] = tmt_vapi_time_s_rec
        self._tmt_vapi_time_s_audit.append(f"TMT:vapi:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_vapi_time_s_rec

    def quantiles_time_slot_grid_band(self, tmt_vapi_time_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TimeSlotGrid slack_min."""
        if not tmt_vapi_time_s_values:
            return {"entity": "TimeSlotGrid", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_vapi_time_s_sorted = sorted(round(v * self.TMT_TIME_SLOT_GRID_FACTOR + 0.6, 4) for v in tmt_vapi_time_s_values)
        tmt_vapi_time_s_k = len(tmt_vapi_time_s_sorted) - 1
        tmt_vapi_time_s_p25 = tmt_vapi_time_s_sorted[int(0.25 * tmt_vapi_time_s_k)]
        tmt_vapi_time_s_p50 = tmt_vapi_time_s_sorted[int(0.50 * tmt_vapi_time_s_k)]
        tmt_vapi_time_s_p90 = tmt_vapi_time_s_sorted[int(0.90 * tmt_vapi_time_s_k)]
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "p25": tmt_vapi_time_s_p25,
            "p50": tmt_vapi_time_s_p50,
            "p90": tmt_vapi_time_s_p90,
        }

    def filter_time_slot_grid_above_vapi(self, min_slack_min: float = 21.5) -> List[TimetablesValidationPipelineTimeSlotGridRecord]:
        """Return TimeSlotGrid records in validation_pipeline where slack_min_vapi >= threshold."""
        return [r for r in self._tmt_vapi_time_s_registry.values() if r.slack_min_vapi >= min_slack_min]

    def export_time_slot_grid_snapshot_vapi(self) -> str:
        """Serialize TimeSlotGrid validation_pipeline registry state as JSON snapshot."""
        tmt_vapi_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_vapi_stage,
                "slack_min": r.slack_min_vapi,
                "score": r.compute_time_slot_grid_score_vapi(),
            }
            for r in self._tmt_vapi_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "validation_pipeline", "entity": "TimeSlotGrid", "rows": tmt_vapi_time_s_rows}, indent=2)

@dataclass
class TimetablesValidationPipelineExamBlockRecord:
    """Business Invariant Validator record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_vapi_stage: str = "UNBOUND"
    clash_count_vapi: float = 22.7
    tmt_vapi_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "vapi", "exam_block"])
    tmt_vapi_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_vapi(self, weight: float = 1.2) -> float:
        """Evaluate vapi weighted clash_count score for ExamBlock."""
        tmt_vapi_exam_b_raw = (self.clash_count_vapi * weight) + 0.7
        tmt_vapi_exam_b_clamped = max(22.0, min(93.0, tmt_vapi_exam_b_raw))
        return round(tmt_vapi_exam_b_clamped, 4)

    def validate_exam_block_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock validation_pipeline invariants and clash_count bounds [22.0, 93.0]."""
        tmt_vapi_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_vapi_exam_b_issues.append("TMT-vapi-05: missing exam_block_id")
        if self.clash_count_vapi < 22.0 or self.clash_count_vapi > 93.0:
            tmt_vapi_exam_b_issues.append(f"TMT-vapi-05: clash_count={self.clash_count_vapi} outside [22.0, 93.0]")
        if self.timetables_vapi_stage not in TMT_VALIDATION_PIPELINE_STATES:
            tmt_vapi_exam_b_issues.append(f"TMT-vapi-05: invalid stage {self.timetables_vapi_stage}")
        return len(tmt_vapi_exam_b_issues) == 0, tmt_vapi_exam_b_issues


class TimetablesValidationPipelineExamBlockProcessor:
    """Business Invariant Validator processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 93
    TMT_EXAM_BLOCK_FACTOR = 1.2

    def __init__(self):
        self._tmt_vapi_exam_b_registry: Dict[str, TimetablesValidationPipelineExamBlockRecord] = {}
        self._tmt_vapi_exam_b_audit: List[str] = []

    def upsert_exam_block_vapi(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesValidationPipelineExamBlockRecord:
        """Create or update ExamBlock record with clash_count in validation_pipeline."""
        tmt_vapi_exam_b_rec = TimetablesValidationPipelineExamBlockRecord(
            exam_block_id=rec_id,
            timetables_vapi_stage=stage,
            clash_count_vapi=float(value),
        )
        self._tmt_vapi_exam_b_registry[rec_id] = tmt_vapi_exam_b_rec
        self._tmt_vapi_exam_b_audit.append(f"TMT:vapi:ExamBlock:{rec_id}={value:.2f}")
        return tmt_vapi_exam_b_rec

    def audit_exam_block_drift(self, tmt_vapi_exam_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExamBlock threshold drift and integrity digest."""
        tmt_vapi_exam_b_breaches = [x for x in tmt_vapi_exam_b_obs if x < 22.0 or x > 93.0]
        tmt_vapi_exam_b_digest_src = f"TMT:vapi:ExamBlock:{len(tmt_vapi_exam_b_obs)}:{len(tmt_vapi_exam_b_breaches)}"
        tmt_vapi_exam_b_digest = hashlib.sha256(tmt_vapi_exam_b_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_vapi_exam_b_ratio = round(len(tmt_vapi_exam_b_breaches) / float(len(tmt_vapi_exam_b_obs)), 4) if tmt_vapi_exam_b_obs else 0.0
        return {
            "entity": "ExamBlock",
            "total": len(tmt_vapi_exam_b_obs),
            "breaches": len(tmt_vapi_exam_b_breaches),
            "breach_ratio": tmt_vapi_exam_b_ratio,
            "digest": tmt_vapi_exam_b_digest,
        }

    def filter_exam_block_above_vapi(self, min_clash_count: float = 36.0) -> List[TimetablesValidationPipelineExamBlockRecord]:
        """Return ExamBlock records in validation_pipeline where clash_count_vapi >= threshold."""
        return [r for r in self._tmt_vapi_exam_b_registry.values() if r.clash_count_vapi >= min_clash_count]

    def export_exam_block_snapshot_vapi(self) -> str:
        """Serialize ExamBlock validation_pipeline registry state as JSON snapshot."""
        tmt_vapi_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_vapi_stage,
                "clash_count": r.clash_count_vapi,
                "score": r.compute_exam_block_score_vapi(),
            }
            for r in self._tmt_vapi_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "validation_pipeline", "entity": "ExamBlock", "rows": tmt_vapi_exam_b_rows}, indent=2)

@dataclass
class TimetablesValidationPipelineSolverTraceRecord:
    """Business Invariant Validator record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_vapi_stage: str = "ASSIGNED"
    room_util_pct_vapi: float = 8.8
    tmt_vapi_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "vapi", "solver_trace"])
    tmt_vapi_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_vapi(self, weight: float = 1.37) -> float:
        """Evaluate vapi weighted room_util_pct score for SolverTrace."""
        tmt_vapi_solver_raw = (self.room_util_pct_vapi * weight) + 0.8
        tmt_vapi_solver_clamped = max(8.0, min(122.0, tmt_vapi_solver_raw))
        return round(tmt_vapi_solver_clamped, 4)

    def validate_solver_trace_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace validation_pipeline invariants and room_util_pct bounds [8.0, 122.0]."""
        tmt_vapi_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_vapi_solver_issues.append("TMT-vapi-06: missing solver_trace_id")
        if self.room_util_pct_vapi < 8.0 or self.room_util_pct_vapi > 122.0:
            tmt_vapi_solver_issues.append(f"TMT-vapi-06: room_util_pct={self.room_util_pct_vapi} outside [8.0, 122.0]")
        if self.timetables_vapi_stage not in TMT_VALIDATION_PIPELINE_STATES:
            tmt_vapi_solver_issues.append(f"TMT-vapi-06: invalid stage {self.timetables_vapi_stage}")
        return len(tmt_vapi_solver_issues) == 0, tmt_vapi_solver_issues


class TimetablesValidationPipelineSolverTraceProcessor:
    """Business Invariant Validator processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 122
    TMT_SOLVER_TRACE_FACTOR = 1.37

    def __init__(self):
        self._tmt_vapi_solver_registry: Dict[str, TimetablesValidationPipelineSolverTraceRecord] = {}
        self._tmt_vapi_solver_audit: List[str] = []

    def upsert_solver_trace_vapi(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesValidationPipelineSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in validation_pipeline."""
        tmt_vapi_solver_rec = TimetablesValidationPipelineSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_vapi_stage=stage,
            room_util_pct_vapi=float(value),
        )
        self._tmt_vapi_solver_registry[rec_id] = tmt_vapi_solver_rec
        self._tmt_vapi_solver_audit.append(f"TMT:vapi:SolverTrace:{rec_id}={value:.2f}")
        return tmt_vapi_solver_rec

    def entropy_solver_trace_buckets(self, tmt_vapi_solver_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SolverTrace."""
        if not tmt_vapi_solver_points:
            return {"entity": "SolverTrace", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        tmt_vapi_solver_lo, tmt_vapi_solver_hi = min(tmt_vapi_solver_points), max(tmt_vapi_solver_points)
        tmt_vapi_solver_span = (tmt_vapi_solver_hi - tmt_vapi_solver_lo) or 1.0
        tmt_vapi_solver_hist = [0] * bins
        for tmt_vapi_solver_p in tmt_vapi_solver_points:
            tmt_vapi_solver_bi = min(bins - 1, int(((tmt_vapi_solver_p - tmt_vapi_solver_lo) / tmt_vapi_solver_span) * bins))
            tmt_vapi_solver_hist[tmt_vapi_solver_bi] += 1
        tmt_vapi_solver_tot = float(len(tmt_vapi_solver_points))
        tmt_vapi_solver_ent = -sum((c / tmt_vapi_solver_tot) * math.log2(c / tmt_vapi_solver_tot) for c in tmt_vapi_solver_hist if c > 0)
        return {
            "entity": "SolverTrace",
            "bins": tmt_vapi_solver_hist,
            "entropy": round(tmt_vapi_solver_ent, 4),
        }

    def filter_solver_trace_above_vapi(self, min_room_util_pct: float = 25.5) -> List[TimetablesValidationPipelineSolverTraceRecord]:
        """Return SolverTrace records in validation_pipeline where room_util_pct_vapi >= threshold."""
        return [r for r in self._tmt_vapi_solver_registry.values() if r.room_util_pct_vapi >= min_room_util_pct]

    def export_solver_trace_snapshot_vapi(self) -> str:
        """Serialize SolverTrace validation_pipeline registry state as JSON snapshot."""
        tmt_vapi_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_vapi_stage,
                "room_util_pct": r.room_util_pct_vapi,
                "score": r.compute_solver_trace_score_vapi(),
            }
            for r in self._tmt_vapi_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "validation_pipeline", "entity": "SolverTrace", "rows": tmt_vapi_solver_rows}, indent=2)
