"""Enterprise LMS Timetables: Performance Telemetry Collector.

Domain Code: TMT | Module: timetables.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_TELEMETRY_COLLECTOR_VERSION = "2.6.3"
TMT_TELEMETRY_COLLECTOR_SEED = 433
TMT_TELEMETRY_COLLECTOR_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_TELEMETRY_COLLECTOR_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesTelemetryCollectorDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.58
    room_util_pct: float = 1.65
    backtrack_ops: float = 83.0
    slack_min: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_telemetry_collector_433"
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

class TimetablesTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Timetables (TMT)."""

    def __init__(self, window_limit: int = 333):
        self.window_limit = window_limit
        self._timetables_samples: Dict[str, List[float]] = defaultdict(list)
        self._timetables_counters: Dict[str, int] = defaultdict(int)

    def record_csp_variable_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._timetables_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._timetables_counters[operation] += 1

    def percentiles_room_capacity(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for RoomCapacity."""
        vals = sorted(self._timetables_samples.get(operation, []))
        n = len(vals)
        if n == 0:
            return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
        return {
            "count": n,
            "p50": round(vals[int(0.50 * (n - 1))], 3),
            "p95": round(vals[int(0.95 * (n - 1))], 3),
            "p99": round(vals[int(0.99 * (n - 1))], 3),
        }

@dataclass
class TimetablesTelemetryCollectorCspVariableRecord:
    """Performance Telemetry Collector record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_teco_stage: str = "UNBOUND"
    clash_count_teco: float = 12.0
    tmt_teco_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "teco", "csp_variable"])
    tmt_teco_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_teco(self, weight: float = 1.08) -> float:
        """Evaluate teco weighted clash_count score for CspVariable."""
        tmt_teco_csp_va_raw = (self.clash_count_teco * weight) + 3.0
        tmt_teco_csp_va_clamped = max(9.0, min(183.0, tmt_teco_csp_va_raw))
        return round(tmt_teco_csp_va_clamped, 4)

    def validate_csp_variable_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable telemetry_collector invariants and clash_count bounds [9.0, 183.0]."""
        tmt_teco_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_teco_csp_va_issues.append("TMT-teco-01: missing csp_variable_id")
        if self.clash_count_teco < 9.0 or self.clash_count_teco > 183.0:
            tmt_teco_csp_va_issues.append(f"TMT-teco-01: clash_count={self.clash_count_teco} outside [9.0, 183.0]")
        if self.timetables_teco_stage not in TMT_TELEMETRY_COLLECTOR_STATES:
            tmt_teco_csp_va_issues.append(f"TMT-teco-01: invalid stage {self.timetables_teco_stage}")
        return len(tmt_teco_csp_va_issues) == 0, tmt_teco_csp_va_issues


class TimetablesTelemetryCollectorCspVariableProcessor:
    """Performance Telemetry Collector processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 183
    TMT_CSP_VARIABLE_FACTOR = 1.08

    def __init__(self):
        self._tmt_teco_csp_va_registry: Dict[str, TimetablesTelemetryCollectorCspVariableRecord] = {}
        self._tmt_teco_csp_va_audit: List[str] = []

    def upsert_csp_variable_teco(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesTelemetryCollectorCspVariableRecord:
        """Create or update CspVariable record with clash_count in telemetry_collector."""
        tmt_teco_csp_va_rec = TimetablesTelemetryCollectorCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_teco_stage=stage,
            clash_count_teco=float(value),
        )
        self._tmt_teco_csp_va_registry[rec_id] = tmt_teco_csp_va_rec
        self._tmt_teco_csp_va_audit.append(f"TMT:teco:CspVariable:{rec_id}={value:.2f}")
        return tmt_teco_csp_va_rec

    def quantiles_csp_variable_band(self, tmt_teco_csp_va_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CspVariable clash_count."""
        if not tmt_teco_csp_va_values:
            return {"entity": "CspVariable", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_teco_csp_va_sorted = sorted(round(v * self.TMT_CSP_VARIABLE_FACTOR + 3.0, 4) for v in tmt_teco_csp_va_values)
        tmt_teco_csp_va_k = len(tmt_teco_csp_va_sorted) - 1
        tmt_teco_csp_va_p25 = tmt_teco_csp_va_sorted[int(0.25 * tmt_teco_csp_va_k)]
        tmt_teco_csp_va_p50 = tmt_teco_csp_va_sorted[int(0.50 * tmt_teco_csp_va_k)]
        tmt_teco_csp_va_p90 = tmt_teco_csp_va_sorted[int(0.90 * tmt_teco_csp_va_k)]
        return {
            "entity": "CspVariable",
            "metric": "clash_count",
            "p25": tmt_teco_csp_va_p25,
            "p50": tmt_teco_csp_va_p50,
            "p90": tmt_teco_csp_va_p90,
        }

    def filter_csp_variable_above_teco(self, min_clash_count: float = 9.0) -> List[TimetablesTelemetryCollectorCspVariableRecord]:
        """Return CspVariable records in telemetry_collector where clash_count_teco >= threshold."""
        return [r for r in self._tmt_teco_csp_va_registry.values() if r.clash_count_teco >= min_clash_count]

    def export_csp_variable_snapshot_teco(self) -> str:
        """Serialize CspVariable telemetry_collector registry state as JSON snapshot."""
        tmt_teco_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_teco_stage,
                "clash_count": r.clash_count_teco,
                "score": r.compute_csp_variable_score_teco(),
            }
            for r in self._tmt_teco_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "telemetry_collector", "entity": "CspVariable", "rows": tmt_teco_csp_va_rows}, indent=2)

@dataclass
class TimetablesTelemetryCollectorRoomCapacityRecord:
    """Performance Telemetry Collector record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_teco_stage: str = "ASSIGNED"
    room_util_pct_teco: float = 24.0
    tmt_teco_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "teco", "room_capacity"])
    tmt_teco_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_teco(self, weight: float = 1.25) -> float:
        """Evaluate teco weighted room_util_pct score for RoomCapacity."""
        tmt_teco_room_c_raw = (self.room_util_pct_teco * weight) + 4.0
        tmt_teco_room_c_clamped = max(20.0, min(62.0, tmt_teco_room_c_raw))
        return round(tmt_teco_room_c_clamped, 4)

    def validate_room_capacity_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity telemetry_collector invariants and room_util_pct bounds [20.0, 62.0]."""
        tmt_teco_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_teco_room_c_issues.append("TMT-teco-02: missing room_capacity_id")
        if self.room_util_pct_teco < 20.0 or self.room_util_pct_teco > 62.0:
            tmt_teco_room_c_issues.append(f"TMT-teco-02: room_util_pct={self.room_util_pct_teco} outside [20.0, 62.0]")
        if self.timetables_teco_stage not in TMT_TELEMETRY_COLLECTOR_STATES:
            tmt_teco_room_c_issues.append(f"TMT-teco-02: invalid stage {self.timetables_teco_stage}")
        return len(tmt_teco_room_c_issues) == 0, tmt_teco_room_c_issues


class TimetablesTelemetryCollectorRoomCapacityProcessor:
    """Performance Telemetry Collector processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 62
    TMT_ROOM_CAPACITY_FACTOR = 1.25

    def __init__(self):
        self._tmt_teco_room_c_registry: Dict[str, TimetablesTelemetryCollectorRoomCapacityRecord] = {}
        self._tmt_teco_room_c_audit: List[str] = []

    def upsert_room_capacity_teco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesTelemetryCollectorRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in telemetry_collector."""
        tmt_teco_room_c_rec = TimetablesTelemetryCollectorRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_teco_stage=stage,
            room_util_pct_teco=float(value),
        )
        self._tmt_teco_room_c_registry[rec_id] = tmt_teco_room_c_rec
        self._tmt_teco_room_c_audit.append(f"TMT:teco:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_teco_room_c_rec

    def audit_room_capacity_drift(self, tmt_teco_room_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoomCapacity threshold drift and integrity digest."""
        tmt_teco_room_c_breaches = [x for x in tmt_teco_room_c_obs if x < 20.0 or x > 62.0]
        tmt_teco_room_c_digest_src = f"TMT:teco:RoomCapacity:{len(tmt_teco_room_c_obs)}:{len(tmt_teco_room_c_breaches)}"
        tmt_teco_room_c_digest = hashlib.sha256(tmt_teco_room_c_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_teco_room_c_ratio = round(len(tmt_teco_room_c_breaches) / float(len(tmt_teco_room_c_obs)), 4) if tmt_teco_room_c_obs else 0.0
        return {
            "entity": "RoomCapacity",
            "total": len(tmt_teco_room_c_obs),
            "breaches": len(tmt_teco_room_c_breaches),
            "breach_ratio": tmt_teco_room_c_ratio,
            "digest": tmt_teco_room_c_digest,
        }

    def filter_room_capacity_above_teco(self, min_room_util_pct: float = 23.5) -> List[TimetablesTelemetryCollectorRoomCapacityRecord]:
        """Return RoomCapacity records in telemetry_collector where room_util_pct_teco >= threshold."""
        return [r for r in self._tmt_teco_room_c_registry.values() if r.room_util_pct_teco >= min_room_util_pct]

    def export_room_capacity_snapshot_teco(self) -> str:
        """Serialize RoomCapacity telemetry_collector registry state as JSON snapshot."""
        tmt_teco_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_teco_stage,
                "room_util_pct": r.room_util_pct_teco,
                "score": r.compute_room_capacity_score_teco(),
            }
            for r in self._tmt_teco_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "telemetry_collector", "entity": "RoomCapacity", "rows": tmt_teco_room_c_rows}, indent=2)

@dataclass
class TimetablesTelemetryCollectorClashEdgeRecord:
    """Performance Telemetry Collector record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_teco_stage: str = "SOLVED"
    backtrack_ops_teco: float = 6.3
    tmt_teco_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "teco", "clash_edge"])
    tmt_teco_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_teco(self, weight: float = 1.42) -> float:
        """Evaluate teco weighted backtrack_ops score for ClashEdge."""
        tmt_teco_clash__raw = (self.backtrack_ops_teco * weight) + 0.3
        tmt_teco_clash__clamped = max(6.0, min(91.0, tmt_teco_clash__raw))
        return round(tmt_teco_clash__clamped, 4)

    def validate_clash_edge_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge telemetry_collector invariants and backtrack_ops bounds [6.0, 91.0]."""
        tmt_teco_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_teco_clash__issues.append("TMT-teco-03: missing clash_edge_id")
        if self.backtrack_ops_teco < 6.0 or self.backtrack_ops_teco > 91.0:
            tmt_teco_clash__issues.append(f"TMT-teco-03: backtrack_ops={self.backtrack_ops_teco} outside [6.0, 91.0]")
        if self.timetables_teco_stage not in TMT_TELEMETRY_COLLECTOR_STATES:
            tmt_teco_clash__issues.append(f"TMT-teco-03: invalid stage {self.timetables_teco_stage}")
        return len(tmt_teco_clash__issues) == 0, tmt_teco_clash__issues


class TimetablesTelemetryCollectorClashEdgeProcessor:
    """Performance Telemetry Collector processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 91
    TMT_CLASH_EDGE_FACTOR = 1.42

    def __init__(self):
        self._tmt_teco_clash__registry: Dict[str, TimetablesTelemetryCollectorClashEdgeRecord] = {}
        self._tmt_teco_clash__audit: List[str] = []

    def upsert_clash_edge_teco(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesTelemetryCollectorClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in telemetry_collector."""
        tmt_teco_clash__rec = TimetablesTelemetryCollectorClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_teco_stage=stage,
            backtrack_ops_teco=float(value),
        )
        self._tmt_teco_clash__registry[rec_id] = tmt_teco_clash__rec
        self._tmt_teco_clash__audit.append(f"TMT:teco:ClashEdge:{rec_id}={value:.2f}")
        return tmt_teco_clash__rec

    def entropy_clash_edge_buckets(self, tmt_teco_clash__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ClashEdge."""
        if not tmt_teco_clash__points:
            return {"entity": "ClashEdge", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        tmt_teco_clash__lo, tmt_teco_clash__hi = min(tmt_teco_clash__points), max(tmt_teco_clash__points)
        tmt_teco_clash__span = (tmt_teco_clash__hi - tmt_teco_clash__lo) or 1.0
        tmt_teco_clash__hist = [0] * bins
        for tmt_teco_clash__p in tmt_teco_clash__points:
            tmt_teco_clash__bi = min(bins - 1, int(((tmt_teco_clash__p - tmt_teco_clash__lo) / tmt_teco_clash__span) * bins))
            tmt_teco_clash__hist[tmt_teco_clash__bi] += 1
        tmt_teco_clash__tot = float(len(tmt_teco_clash__points))
        tmt_teco_clash__ent = -sum((c / tmt_teco_clash__tot) * math.log2(c / tmt_teco_clash__tot) for c in tmt_teco_clash__hist if c > 0)
        return {
            "entity": "ClashEdge",
            "bins": tmt_teco_clash__hist,
            "entropy": round(tmt_teco_clash__ent, 4),
        }

    def filter_clash_edge_above_teco(self, min_backtrack_ops: float = 13.0) -> List[TimetablesTelemetryCollectorClashEdgeRecord]:
        """Return ClashEdge records in telemetry_collector where backtrack_ops_teco >= threshold."""
        return [r for r in self._tmt_teco_clash__registry.values() if r.backtrack_ops_teco >= min_backtrack_ops]

    def export_clash_edge_snapshot_teco(self) -> str:
        """Serialize ClashEdge telemetry_collector registry state as JSON snapshot."""
        tmt_teco_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_teco_stage,
                "backtrack_ops": r.backtrack_ops_teco,
                "score": r.compute_clash_edge_score_teco(),
            }
            for r in self._tmt_teco_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "telemetry_collector", "entity": "ClashEdge", "rows": tmt_teco_clash__rows}, indent=2)

@dataclass
class TimetablesTelemetryCollectorTimeSlotGridRecord:
    """Performance Telemetry Collector record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_teco_stage: str = "PUBLISHED"
    slack_min_teco: float = 18.3
    tmt_teco_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "teco", "time_slot_grid"])
    tmt_teco_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_teco(self, weight: float = 1.59) -> float:
        """Evaluate teco weighted slack_min score for TimeSlotGrid."""
        tmt_teco_time_s_raw = (self.slack_min_teco * weight) + 1.3
        tmt_teco_time_s_clamped = max(17.0, min(120.0, tmt_teco_time_s_raw))
        return round(tmt_teco_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid telemetry_collector invariants and slack_min bounds [17.0, 120.0]."""
        tmt_teco_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_teco_time_s_issues.append("TMT-teco-04: missing time_slot_grid_id")
        if self.slack_min_teco < 17.0 or self.slack_min_teco > 120.0:
            tmt_teco_time_s_issues.append(f"TMT-teco-04: slack_min={self.slack_min_teco} outside [17.0, 120.0]")
        if self.timetables_teco_stage not in TMT_TELEMETRY_COLLECTOR_STATES:
            tmt_teco_time_s_issues.append(f"TMT-teco-04: invalid stage {self.timetables_teco_stage}")
        return len(tmt_teco_time_s_issues) == 0, tmt_teco_time_s_issues


class TimetablesTelemetryCollectorTimeSlotGridProcessor:
    """Performance Telemetry Collector processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 120
    TMT_TIME_SLOT_GRID_FACTOR = 1.59

    def __init__(self):
        self._tmt_teco_time_s_registry: Dict[str, TimetablesTelemetryCollectorTimeSlotGridRecord] = {}
        self._tmt_teco_time_s_audit: List[str] = []

    def upsert_time_slot_grid_teco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesTelemetryCollectorTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in telemetry_collector."""
        tmt_teco_time_s_rec = TimetablesTelemetryCollectorTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_teco_stage=stage,
            slack_min_teco=float(value),
        )
        self._tmt_teco_time_s_registry[rec_id] = tmt_teco_time_s_rec
        self._tmt_teco_time_s_audit.append(f"TMT:teco:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_teco_time_s_rec

    def evaluate_time_slot_grid_cohort(self, tmt_teco_time_s_samples: List[float]) -> Dict[str, Any]:
        """Compute TimeSlotGrid cohort dispersion and z-score outlier count."""
        if not tmt_teco_time_s_samples:
            return {"entity": "TimeSlotGrid", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_teco_time_s_scaled = [round((v * self.TMT_TIME_SLOT_GRID_FACTOR) + 1.3, 4) for v in tmt_teco_time_s_samples]
        tmt_teco_time_s_n = len(tmt_teco_time_s_scaled)
        tmt_teco_time_s_mean = sum(tmt_teco_time_s_scaled) / float(tmt_teco_time_s_n)
        tmt_teco_time_s_var = sum((x - tmt_teco_time_s_mean) ** 2 for x in tmt_teco_time_s_scaled) / float(tmt_teco_time_s_n)
        tmt_teco_time_s_std = math.sqrt(tmt_teco_time_s_var) or 1e-6
        tmt_teco_time_s_outliers = sum(1 for x in tmt_teco_time_s_scaled if abs(x - tmt_teco_time_s_mean) > 2.0 * tmt_teco_time_s_std)
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "count": tmt_teco_time_s_n,
            "mean": round(tmt_teco_time_s_mean, 4),
            "std_dev": round(tmt_teco_time_s_std, 4),
            "outliers": tmt_teco_time_s_outliers,
        }

    def filter_time_slot_grid_above_teco(self, min_slack_min: float = 27.5) -> List[TimetablesTelemetryCollectorTimeSlotGridRecord]:
        """Return TimeSlotGrid records in telemetry_collector where slack_min_teco >= threshold."""
        return [r for r in self._tmt_teco_time_s_registry.values() if r.slack_min_teco >= min_slack_min]

    def export_time_slot_grid_snapshot_teco(self) -> str:
        """Serialize TimeSlotGrid telemetry_collector registry state as JSON snapshot."""
        tmt_teco_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_teco_stage,
                "slack_min": r.slack_min_teco,
                "score": r.compute_time_slot_grid_score_teco(),
            }
            for r in self._tmt_teco_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "telemetry_collector", "entity": "TimeSlotGrid", "rows": tmt_teco_time_s_rows}, indent=2)

@dataclass
class TimetablesTelemetryCollectorExamBlockRecord:
    """Performance Telemetry Collector record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_teco_stage: str = "UNBOUND"
    clash_count_teco: float = 5.3
    tmt_teco_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "teco", "exam_block"])
    tmt_teco_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_teco(self, weight: float = 1.76) -> float:
        """Evaluate teco weighted clash_count score for ExamBlock."""
        tmt_teco_exam_b_raw = (self.clash_count_teco * weight) + 2.3
        tmt_teco_exam_b_clamped = max(3.0, min(149.0, tmt_teco_exam_b_raw))
        return round(tmt_teco_exam_b_clamped, 4)

    def validate_exam_block_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock telemetry_collector invariants and clash_count bounds [3.0, 149.0]."""
        tmt_teco_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_teco_exam_b_issues.append("TMT-teco-05: missing exam_block_id")
        if self.clash_count_teco < 3.0 or self.clash_count_teco > 149.0:
            tmt_teco_exam_b_issues.append(f"TMT-teco-05: clash_count={self.clash_count_teco} outside [3.0, 149.0]")
        if self.timetables_teco_stage not in TMT_TELEMETRY_COLLECTOR_STATES:
            tmt_teco_exam_b_issues.append(f"TMT-teco-05: invalid stage {self.timetables_teco_stage}")
        return len(tmt_teco_exam_b_issues) == 0, tmt_teco_exam_b_issues


class TimetablesTelemetryCollectorExamBlockProcessor:
    """Performance Telemetry Collector processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 149
    TMT_EXAM_BLOCK_FACTOR = 1.76

    def __init__(self):
        self._tmt_teco_exam_b_registry: Dict[str, TimetablesTelemetryCollectorExamBlockRecord] = {}
        self._tmt_teco_exam_b_audit: List[str] = []

    def upsert_exam_block_teco(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesTelemetryCollectorExamBlockRecord:
        """Create or update ExamBlock record with clash_count in telemetry_collector."""
        tmt_teco_exam_b_rec = TimetablesTelemetryCollectorExamBlockRecord(
            exam_block_id=rec_id,
            timetables_teco_stage=stage,
            clash_count_teco=float(value),
        )
        self._tmt_teco_exam_b_registry[rec_id] = tmt_teco_exam_b_rec
        self._tmt_teco_exam_b_audit.append(f"TMT:teco:ExamBlock:{rec_id}={value:.2f}")
        return tmt_teco_exam_b_rec

    def smooth_exam_block_series(self, tmt_teco_exam_b_series: List[float], alpha: float = 0.32) -> Dict[str, Any]:
        """Apply exponential smoothing over ExamBlock clash_count time series."""
        if not tmt_teco_exam_b_series:
            return {"entity": "ExamBlock", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        tmt_teco_exam_b_ema = tmt_teco_exam_b_series[0] * self.TMT_EXAM_BLOCK_FACTOR
        tmt_teco_exam_b_prev = tmt_teco_exam_b_ema
        for tmt_teco_exam_b_pt in tmt_teco_exam_b_series[1:]:
            tmt_teco_exam_b_prev = tmt_teco_exam_b_ema
            tmt_teco_exam_b_adj = (tmt_teco_exam_b_pt * self.TMT_EXAM_BLOCK_FACTOR) + 2.3
            tmt_teco_exam_b_ema = (alpha * tmt_teco_exam_b_adj) + ((1.0 - alpha) * tmt_teco_exam_b_ema)
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "ema": round(tmt_teco_exam_b_ema, 4),
            "slope": round(tmt_teco_exam_b_ema - tmt_teco_exam_b_prev, 4),
        }

    def filter_exam_block_above_teco(self, min_clash_count: float = 17.0) -> List[TimetablesTelemetryCollectorExamBlockRecord]:
        """Return ExamBlock records in telemetry_collector where clash_count_teco >= threshold."""
        return [r for r in self._tmt_teco_exam_b_registry.values() if r.clash_count_teco >= min_clash_count]

    def export_exam_block_snapshot_teco(self) -> str:
        """Serialize ExamBlock telemetry_collector registry state as JSON snapshot."""
        tmt_teco_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_teco_stage,
                "clash_count": r.clash_count_teco,
                "score": r.compute_exam_block_score_teco(),
            }
            for r in self._tmt_teco_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "telemetry_collector", "entity": "ExamBlock", "rows": tmt_teco_exam_b_rows}, indent=2)

@dataclass
class TimetablesTelemetryCollectorSolverTraceRecord:
    """Performance Telemetry Collector record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_teco_stage: str = "ASSIGNED"
    room_util_pct_teco: float = 17.3
    tmt_teco_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "teco", "solver_trace"])
    tmt_teco_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_teco(self, weight: float = 1.08) -> float:
        """Evaluate teco weighted room_util_pct score for SolverTrace."""
        tmt_teco_solver_raw = (self.room_util_pct_teco * weight) + 3.3
        tmt_teco_solver_clamped = max(14.0, min(178.0, tmt_teco_solver_raw))
        return round(tmt_teco_solver_clamped, 4)

    def validate_solver_trace_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace telemetry_collector invariants and room_util_pct bounds [14.0, 178.0]."""
        tmt_teco_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_teco_solver_issues.append("TMT-teco-06: missing solver_trace_id")
        if self.room_util_pct_teco < 14.0 or self.room_util_pct_teco > 178.0:
            tmt_teco_solver_issues.append(f"TMT-teco-06: room_util_pct={self.room_util_pct_teco} outside [14.0, 178.0]")
        if self.timetables_teco_stage not in TMT_TELEMETRY_COLLECTOR_STATES:
            tmt_teco_solver_issues.append(f"TMT-teco-06: invalid stage {self.timetables_teco_stage}")
        return len(tmt_teco_solver_issues) == 0, tmt_teco_solver_issues


class TimetablesTelemetryCollectorSolverTraceProcessor:
    """Performance Telemetry Collector processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 178
    TMT_SOLVER_TRACE_FACTOR = 1.08

    def __init__(self):
        self._tmt_teco_solver_registry: Dict[str, TimetablesTelemetryCollectorSolverTraceRecord] = {}
        self._tmt_teco_solver_audit: List[str] = []

    def upsert_solver_trace_teco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesTelemetryCollectorSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in telemetry_collector."""
        tmt_teco_solver_rec = TimetablesTelemetryCollectorSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_teco_stage=stage,
            room_util_pct_teco=float(value),
        )
        self._tmt_teco_solver_registry[rec_id] = tmt_teco_solver_rec
        self._tmt_teco_solver_audit.append(f"TMT:teco:SolverTrace:{rec_id}={value:.2f}")
        return tmt_teco_solver_rec

    def quantiles_solver_trace_band(self, tmt_teco_solver_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SolverTrace room_util_pct."""
        if not tmt_teco_solver_values:
            return {"entity": "SolverTrace", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_teco_solver_sorted = sorted(round(v * self.TMT_SOLVER_TRACE_FACTOR + 3.3, 4) for v in tmt_teco_solver_values)
        tmt_teco_solver_k = len(tmt_teco_solver_sorted) - 1
        tmt_teco_solver_p25 = tmt_teco_solver_sorted[int(0.25 * tmt_teco_solver_k)]
        tmt_teco_solver_p50 = tmt_teco_solver_sorted[int(0.50 * tmt_teco_solver_k)]
        tmt_teco_solver_p90 = tmt_teco_solver_sorted[int(0.90 * tmt_teco_solver_k)]
        return {
            "entity": "SolverTrace",
            "metric": "room_util_pct",
            "p25": tmt_teco_solver_p25,
            "p50": tmt_teco_solver_p50,
            "p90": tmt_teco_solver_p90,
        }

    def filter_solver_trace_above_teco(self, min_room_util_pct: float = 31.5) -> List[TimetablesTelemetryCollectorSolverTraceRecord]:
        """Return SolverTrace records in telemetry_collector where room_util_pct_teco >= threshold."""
        return [r for r in self._tmt_teco_solver_registry.values() if r.room_util_pct_teco >= min_room_util_pct]

    def export_solver_trace_snapshot_teco(self) -> str:
        """Serialize SolverTrace telemetry_collector registry state as JSON snapshot."""
        tmt_teco_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_teco_stage,
                "room_util_pct": r.room_util_pct_teco,
                "score": r.compute_solver_trace_score_teco(),
            }
            for r in self._tmt_teco_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "telemetry_collector", "entity": "SolverTrace", "rows": tmt_teco_solver_rows}, indent=2)
