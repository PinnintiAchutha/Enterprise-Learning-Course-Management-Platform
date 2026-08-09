"""Enterprise LMS Timetables: Distributed Cache Adapter.

Domain Code: TMT | Module: timetables.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_CACHE_LAYER_VERSION = "2.6.8"
TMT_CACHE_LAYER_SEED = 398
TMT_CACHE_LAYER_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_CACHE_LAYER_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesCacheLayerDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.73
    room_util_pct: float = 1.4
    backtrack_ops: float = 48.0
    slack_min: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_cache_layer_398"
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

class TimetablesCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Timetables (TMT)."""

    def __init__(self, max_entries: int = 654, default_ttl: float = 158.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._timetables_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_csp_variable(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store CspVariable payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._timetables_store:
            self._timetables_store.move_to_end(key)
        self._timetables_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._timetables_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._timetables_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_csp_variable(self, key: str, default: Any = None) -> Any:
        """Fetch cached CspVariable entry if present and unexpired."""
        entry = self._timetables_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._timetables_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._timetables_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_room_capacity_tag(self, tag: str) -> int:
        """Invalidate all RoomCapacity keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._timetables_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_tmt(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "timetables",
            "entries": len(self._timetables_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class TimetablesCacheLayerCspVariableRecord:
    """Distributed Cache Adapter record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_cala_stage: str = "UNBOUND"
    clash_count_cala: float = 25.9
    tmt_cala_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "cala", "csp_variable"])
    tmt_cala_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_cala(self, weight: float = 1.58) -> float:
        """Evaluate cala weighted clash_count score for CspVariable."""
        tmt_cala_csp_va_raw = (self.clash_count_cala * weight) + 1.9
        tmt_cala_csp_va_clamped = max(24.0, min(148.0, tmt_cala_csp_va_raw))
        return round(tmt_cala_csp_va_clamped, 4)

    def validate_csp_variable_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable cache_layer invariants and clash_count bounds [24.0, 148.0]."""
        tmt_cala_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_cala_csp_va_issues.append("TMT-cala-01: missing csp_variable_id")
        if self.clash_count_cala < 24.0 or self.clash_count_cala > 148.0:
            tmt_cala_csp_va_issues.append(f"TMT-cala-01: clash_count={self.clash_count_cala} outside [24.0, 148.0]")
        if self.timetables_cala_stage not in TMT_CACHE_LAYER_STATES:
            tmt_cala_csp_va_issues.append(f"TMT-cala-01: invalid stage {self.timetables_cala_stage}")
        return len(tmt_cala_csp_va_issues) == 0, tmt_cala_csp_va_issues


class TimetablesCacheLayerCspVariableProcessor:
    """Distributed Cache Adapter processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 148
    TMT_CSP_VARIABLE_FACTOR = 1.58

    def __init__(self):
        self._tmt_cala_csp_va_registry: Dict[str, TimetablesCacheLayerCspVariableRecord] = {}
        self._tmt_cala_csp_va_audit: List[str] = []

    def upsert_csp_variable_cala(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesCacheLayerCspVariableRecord:
        """Create or update CspVariable record with clash_count in cache_layer."""
        tmt_cala_csp_va_rec = TimetablesCacheLayerCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_cala_stage=stage,
            clash_count_cala=float(value),
        )
        self._tmt_cala_csp_va_registry[rec_id] = tmt_cala_csp_va_rec
        self._tmt_cala_csp_va_audit.append(f"TMT:cala:CspVariable:{rec_id}={value:.2f}")
        return tmt_cala_csp_va_rec

    def quantiles_csp_variable_band(self, tmt_cala_csp_va_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CspVariable clash_count."""
        if not tmt_cala_csp_va_values:
            return {"entity": "CspVariable", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_cala_csp_va_sorted = sorted(round(v * self.TMT_CSP_VARIABLE_FACTOR + 1.9, 4) for v in tmt_cala_csp_va_values)
        tmt_cala_csp_va_k = len(tmt_cala_csp_va_sorted) - 1
        tmt_cala_csp_va_p25 = tmt_cala_csp_va_sorted[int(0.25 * tmt_cala_csp_va_k)]
        tmt_cala_csp_va_p50 = tmt_cala_csp_va_sorted[int(0.50 * tmt_cala_csp_va_k)]
        tmt_cala_csp_va_p90 = tmt_cala_csp_va_sorted[int(0.90 * tmt_cala_csp_va_k)]
        return {
            "entity": "CspVariable",
            "metric": "clash_count",
            "p25": tmt_cala_csp_va_p25,
            "p50": tmt_cala_csp_va_p50,
            "p90": tmt_cala_csp_va_p90,
        }

    def filter_csp_variable_above_cala(self, min_clash_count: float = 24.0) -> List[TimetablesCacheLayerCspVariableRecord]:
        """Return CspVariable records in cache_layer where clash_count_cala >= threshold."""
        return [r for r in self._tmt_cala_csp_va_registry.values() if r.clash_count_cala >= min_clash_count]

    def export_csp_variable_snapshot_cala(self) -> str:
        """Serialize CspVariable cache_layer registry state as JSON snapshot."""
        tmt_cala_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_cala_stage,
                "clash_count": r.clash_count_cala,
                "score": r.compute_csp_variable_score_cala(),
            }
            for r in self._tmt_cala_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "cache_layer", "entity": "CspVariable", "rows": tmt_cala_csp_va_rows}, indent=2)

@dataclass
class TimetablesCacheLayerRoomCapacityRecord:
    """Distributed Cache Adapter record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_cala_stage: str = "ASSIGNED"
    room_util_pct_cala: float = 14.1
    tmt_cala_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "cala", "room_capacity"])
    tmt_cala_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_cala(self, weight: float = 1.75) -> float:
        """Evaluate cala weighted room_util_pct score for RoomCapacity."""
        tmt_cala_room_c_raw = (self.room_util_pct_cala * weight) + 4.1
        tmt_cala_room_c_clamped = max(10.0, min(177.0, tmt_cala_room_c_raw))
        return round(tmt_cala_room_c_clamped, 4)

    def validate_room_capacity_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity cache_layer invariants and room_util_pct bounds [10.0, 177.0]."""
        tmt_cala_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_cala_room_c_issues.append("TMT-cala-02: missing room_capacity_id")
        if self.room_util_pct_cala < 10.0 or self.room_util_pct_cala > 177.0:
            tmt_cala_room_c_issues.append(f"TMT-cala-02: room_util_pct={self.room_util_pct_cala} outside [10.0, 177.0]")
        if self.timetables_cala_stage not in TMT_CACHE_LAYER_STATES:
            tmt_cala_room_c_issues.append(f"TMT-cala-02: invalid stage {self.timetables_cala_stage}")
        return len(tmt_cala_room_c_issues) == 0, tmt_cala_room_c_issues


class TimetablesCacheLayerRoomCapacityProcessor:
    """Distributed Cache Adapter processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 177
    TMT_ROOM_CAPACITY_FACTOR = 1.75

    def __init__(self):
        self._tmt_cala_room_c_registry: Dict[str, TimetablesCacheLayerRoomCapacityRecord] = {}
        self._tmt_cala_room_c_audit: List[str] = []

    def upsert_room_capacity_cala(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesCacheLayerRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in cache_layer."""
        tmt_cala_room_c_rec = TimetablesCacheLayerRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_cala_stage=stage,
            room_util_pct_cala=float(value),
        )
        self._tmt_cala_room_c_registry[rec_id] = tmt_cala_room_c_rec
        self._tmt_cala_room_c_audit.append(f"TMT:cala:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_cala_room_c_rec

    def audit_room_capacity_drift(self, tmt_cala_room_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoomCapacity threshold drift and integrity digest."""
        tmt_cala_room_c_breaches = [x for x in tmt_cala_room_c_obs if x < 10.0 or x > 177.0]
        tmt_cala_room_c_digest_src = f"TMT:cala:RoomCapacity:{len(tmt_cala_room_c_obs)}:{len(tmt_cala_room_c_breaches)}"
        tmt_cala_room_c_digest = hashlib.sha256(tmt_cala_room_c_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_cala_room_c_ratio = round(len(tmt_cala_room_c_breaches) / float(len(tmt_cala_room_c_obs)), 4) if tmt_cala_room_c_obs else 0.0
        return {
            "entity": "RoomCapacity",
            "total": len(tmt_cala_room_c_obs),
            "breaches": len(tmt_cala_room_c_breaches),
            "breach_ratio": tmt_cala_room_c_ratio,
            "digest": tmt_cala_room_c_digest,
        }

    def filter_room_capacity_above_cala(self, min_room_util_pct: float = 13.5) -> List[TimetablesCacheLayerRoomCapacityRecord]:
        """Return RoomCapacity records in cache_layer where room_util_pct_cala >= threshold."""
        return [r for r in self._tmt_cala_room_c_registry.values() if r.room_util_pct_cala >= min_room_util_pct]

    def export_room_capacity_snapshot_cala(self) -> str:
        """Serialize RoomCapacity cache_layer registry state as JSON snapshot."""
        tmt_cala_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_cala_stage,
                "room_util_pct": r.room_util_pct_cala,
                "score": r.compute_room_capacity_score_cala(),
            }
            for r in self._tmt_cala_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "cache_layer", "entity": "RoomCapacity", "rows": tmt_cala_room_c_rows}, indent=2)

@dataclass
class TimetablesCacheLayerClashEdgeRecord:
    """Distributed Cache Adapter record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_cala_stage: str = "SOLVED"
    backtrack_ops_cala: float = 22.6
    tmt_cala_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "cala", "clash_edge"])
    tmt_cala_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_cala(self, weight: float = 1.07) -> float:
        """Evaluate cala weighted backtrack_ops score for ClashEdge."""
        tmt_cala_clash__raw = (self.backtrack_ops_cala * weight) + 1.6
        tmt_cala_clash__clamped = max(21.0, min(56.0, tmt_cala_clash__raw))
        return round(tmt_cala_clash__clamped, 4)

    def validate_clash_edge_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge cache_layer invariants and backtrack_ops bounds [21.0, 56.0]."""
        tmt_cala_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_cala_clash__issues.append("TMT-cala-03: missing clash_edge_id")
        if self.backtrack_ops_cala < 21.0 or self.backtrack_ops_cala > 56.0:
            tmt_cala_clash__issues.append(f"TMT-cala-03: backtrack_ops={self.backtrack_ops_cala} outside [21.0, 56.0]")
        if self.timetables_cala_stage not in TMT_CACHE_LAYER_STATES:
            tmt_cala_clash__issues.append(f"TMT-cala-03: invalid stage {self.timetables_cala_stage}")
        return len(tmt_cala_clash__issues) == 0, tmt_cala_clash__issues


class TimetablesCacheLayerClashEdgeProcessor:
    """Distributed Cache Adapter processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 56
    TMT_CLASH_EDGE_FACTOR = 1.07

    def __init__(self):
        self._tmt_cala_clash__registry: Dict[str, TimetablesCacheLayerClashEdgeRecord] = {}
        self._tmt_cala_clash__audit: List[str] = []

    def upsert_clash_edge_cala(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesCacheLayerClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in cache_layer."""
        tmt_cala_clash__rec = TimetablesCacheLayerClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_cala_stage=stage,
            backtrack_ops_cala=float(value),
        )
        self._tmt_cala_clash__registry[rec_id] = tmt_cala_clash__rec
        self._tmt_cala_clash__audit.append(f"TMT:cala:ClashEdge:{rec_id}={value:.2f}")
        return tmt_cala_clash__rec

    def entropy_clash_edge_buckets(self, tmt_cala_clash__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ClashEdge."""
        if not tmt_cala_clash__points:
            return {"entity": "ClashEdge", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        tmt_cala_clash__lo, tmt_cala_clash__hi = min(tmt_cala_clash__points), max(tmt_cala_clash__points)
        tmt_cala_clash__span = (tmt_cala_clash__hi - tmt_cala_clash__lo) or 1.0
        tmt_cala_clash__hist = [0] * bins
        for tmt_cala_clash__p in tmt_cala_clash__points:
            tmt_cala_clash__bi = min(bins - 1, int(((tmt_cala_clash__p - tmt_cala_clash__lo) / tmt_cala_clash__span) * bins))
            tmt_cala_clash__hist[tmt_cala_clash__bi] += 1
        tmt_cala_clash__tot = float(len(tmt_cala_clash__points))
        tmt_cala_clash__ent = -sum((c / tmt_cala_clash__tot) * math.log2(c / tmt_cala_clash__tot) for c in tmt_cala_clash__hist if c > 0)
        return {
            "entity": "ClashEdge",
            "bins": tmt_cala_clash__hist,
            "entropy": round(tmt_cala_clash__ent, 4),
        }

    def filter_clash_edge_above_cala(self, min_backtrack_ops: float = 28.0) -> List[TimetablesCacheLayerClashEdgeRecord]:
        """Return ClashEdge records in cache_layer where backtrack_ops_cala >= threshold."""
        return [r for r in self._tmt_cala_clash__registry.values() if r.backtrack_ops_cala >= min_backtrack_ops]

    def export_clash_edge_snapshot_cala(self) -> str:
        """Serialize ClashEdge cache_layer registry state as JSON snapshot."""
        tmt_cala_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_cala_stage,
                "backtrack_ops": r.backtrack_ops_cala,
                "score": r.compute_clash_edge_score_cala(),
            }
            for r in self._tmt_cala_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "cache_layer", "entity": "ClashEdge", "rows": tmt_cala_clash__rows}, indent=2)

@dataclass
class TimetablesCacheLayerTimeSlotGridRecord:
    """Distributed Cache Adapter record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_cala_stage: str = "PUBLISHED"
    slack_min_cala: float = 10.8
    tmt_cala_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "cala", "time_slot_grid"])
    tmt_cala_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_cala(self, weight: float = 1.24) -> float:
        """Evaluate cala weighted slack_min score for TimeSlotGrid."""
        tmt_cala_time_s_raw = (self.slack_min_cala * weight) + 3.8
        tmt_cala_time_s_clamped = max(7.0, min(85.0, tmt_cala_time_s_raw))
        return round(tmt_cala_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid cache_layer invariants and slack_min bounds [7.0, 85.0]."""
        tmt_cala_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_cala_time_s_issues.append("TMT-cala-04: missing time_slot_grid_id")
        if self.slack_min_cala < 7.0 or self.slack_min_cala > 85.0:
            tmt_cala_time_s_issues.append(f"TMT-cala-04: slack_min={self.slack_min_cala} outside [7.0, 85.0]")
        if self.timetables_cala_stage not in TMT_CACHE_LAYER_STATES:
            tmt_cala_time_s_issues.append(f"TMT-cala-04: invalid stage {self.timetables_cala_stage}")
        return len(tmt_cala_time_s_issues) == 0, tmt_cala_time_s_issues


class TimetablesCacheLayerTimeSlotGridProcessor:
    """Distributed Cache Adapter processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 85
    TMT_TIME_SLOT_GRID_FACTOR = 1.24

    def __init__(self):
        self._tmt_cala_time_s_registry: Dict[str, TimetablesCacheLayerTimeSlotGridRecord] = {}
        self._tmt_cala_time_s_audit: List[str] = []

    def upsert_time_slot_grid_cala(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesCacheLayerTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in cache_layer."""
        tmt_cala_time_s_rec = TimetablesCacheLayerTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_cala_stage=stage,
            slack_min_cala=float(value),
        )
        self._tmt_cala_time_s_registry[rec_id] = tmt_cala_time_s_rec
        self._tmt_cala_time_s_audit.append(f"TMT:cala:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_cala_time_s_rec

    def evaluate_time_slot_grid_cohort(self, tmt_cala_time_s_samples: List[float]) -> Dict[str, Any]:
        """Compute TimeSlotGrid cohort dispersion and z-score outlier count."""
        if not tmt_cala_time_s_samples:
            return {"entity": "TimeSlotGrid", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_cala_time_s_scaled = [round((v * self.TMT_TIME_SLOT_GRID_FACTOR) + 3.8, 4) for v in tmt_cala_time_s_samples]
        tmt_cala_time_s_n = len(tmt_cala_time_s_scaled)
        tmt_cala_time_s_mean = sum(tmt_cala_time_s_scaled) / float(tmt_cala_time_s_n)
        tmt_cala_time_s_var = sum((x - tmt_cala_time_s_mean) ** 2 for x in tmt_cala_time_s_scaled) / float(tmt_cala_time_s_n)
        tmt_cala_time_s_std = math.sqrt(tmt_cala_time_s_var) or 1e-6
        tmt_cala_time_s_outliers = sum(1 for x in tmt_cala_time_s_scaled if abs(x - tmt_cala_time_s_mean) > 2.0 * tmt_cala_time_s_std)
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "count": tmt_cala_time_s_n,
            "mean": round(tmt_cala_time_s_mean, 4),
            "std_dev": round(tmt_cala_time_s_std, 4),
            "outliers": tmt_cala_time_s_outliers,
        }

    def filter_time_slot_grid_above_cala(self, min_slack_min: float = 17.5) -> List[TimetablesCacheLayerTimeSlotGridRecord]:
        """Return TimeSlotGrid records in cache_layer where slack_min_cala >= threshold."""
        return [r for r in self._tmt_cala_time_s_registry.values() if r.slack_min_cala >= min_slack_min]

    def export_time_slot_grid_snapshot_cala(self) -> str:
        """Serialize TimeSlotGrid cache_layer registry state as JSON snapshot."""
        tmt_cala_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_cala_stage,
                "slack_min": r.slack_min_cala,
                "score": r.compute_time_slot_grid_score_cala(),
            }
            for r in self._tmt_cala_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "cache_layer", "entity": "TimeSlotGrid", "rows": tmt_cala_time_s_rows}, indent=2)

@dataclass
class TimetablesCacheLayerExamBlockRecord:
    """Distributed Cache Adapter record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_cala_stage: str = "UNBOUND"
    clash_count_cala: float = 19.3
    tmt_cala_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "cala", "exam_block"])
    tmt_cala_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_cala(self, weight: float = 1.41) -> float:
        """Evaluate cala weighted clash_count score for ExamBlock."""
        tmt_cala_exam_b_raw = (self.clash_count_cala * weight) + 1.3
        tmt_cala_exam_b_clamped = max(18.0, min(114.0, tmt_cala_exam_b_raw))
        return round(tmt_cala_exam_b_clamped, 4)

    def validate_exam_block_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock cache_layer invariants and clash_count bounds [18.0, 114.0]."""
        tmt_cala_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_cala_exam_b_issues.append("TMT-cala-05: missing exam_block_id")
        if self.clash_count_cala < 18.0 or self.clash_count_cala > 114.0:
            tmt_cala_exam_b_issues.append(f"TMT-cala-05: clash_count={self.clash_count_cala} outside [18.0, 114.0]")
        if self.timetables_cala_stage not in TMT_CACHE_LAYER_STATES:
            tmt_cala_exam_b_issues.append(f"TMT-cala-05: invalid stage {self.timetables_cala_stage}")
        return len(tmt_cala_exam_b_issues) == 0, tmt_cala_exam_b_issues


class TimetablesCacheLayerExamBlockProcessor:
    """Distributed Cache Adapter processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 114
    TMT_EXAM_BLOCK_FACTOR = 1.41

    def __init__(self):
        self._tmt_cala_exam_b_registry: Dict[str, TimetablesCacheLayerExamBlockRecord] = {}
        self._tmt_cala_exam_b_audit: List[str] = []

    def upsert_exam_block_cala(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesCacheLayerExamBlockRecord:
        """Create or update ExamBlock record with clash_count in cache_layer."""
        tmt_cala_exam_b_rec = TimetablesCacheLayerExamBlockRecord(
            exam_block_id=rec_id,
            timetables_cala_stage=stage,
            clash_count_cala=float(value),
        )
        self._tmt_cala_exam_b_registry[rec_id] = tmt_cala_exam_b_rec
        self._tmt_cala_exam_b_audit.append(f"TMT:cala:ExamBlock:{rec_id}={value:.2f}")
        return tmt_cala_exam_b_rec

    def smooth_exam_block_series(self, tmt_cala_exam_b_series: List[float], alpha: float = 0.57) -> Dict[str, Any]:
        """Apply exponential smoothing over ExamBlock clash_count time series."""
        if not tmt_cala_exam_b_series:
            return {"entity": "ExamBlock", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        tmt_cala_exam_b_ema = tmt_cala_exam_b_series[0] * self.TMT_EXAM_BLOCK_FACTOR
        tmt_cala_exam_b_prev = tmt_cala_exam_b_ema
        for tmt_cala_exam_b_pt in tmt_cala_exam_b_series[1:]:
            tmt_cala_exam_b_prev = tmt_cala_exam_b_ema
            tmt_cala_exam_b_adj = (tmt_cala_exam_b_pt * self.TMT_EXAM_BLOCK_FACTOR) + 1.3
            tmt_cala_exam_b_ema = (alpha * tmt_cala_exam_b_adj) + ((1.0 - alpha) * tmt_cala_exam_b_ema)
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "ema": round(tmt_cala_exam_b_ema, 4),
            "slope": round(tmt_cala_exam_b_ema - tmt_cala_exam_b_prev, 4),
        }

    def filter_exam_block_above_cala(self, min_clash_count: float = 32.0) -> List[TimetablesCacheLayerExamBlockRecord]:
        """Return ExamBlock records in cache_layer where clash_count_cala >= threshold."""
        return [r for r in self._tmt_cala_exam_b_registry.values() if r.clash_count_cala >= min_clash_count]

    def export_exam_block_snapshot_cala(self) -> str:
        """Serialize ExamBlock cache_layer registry state as JSON snapshot."""
        tmt_cala_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_cala_stage,
                "clash_count": r.clash_count_cala,
                "score": r.compute_exam_block_score_cala(),
            }
            for r in self._tmt_cala_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "cache_layer", "entity": "ExamBlock", "rows": tmt_cala_exam_b_rows}, indent=2)

@dataclass
class TimetablesCacheLayerSolverTraceRecord:
    """Distributed Cache Adapter record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_cala_stage: str = "ASSIGNED"
    room_util_pct_cala: float = 7.5
    tmt_cala_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "cala", "solver_trace"])
    tmt_cala_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_cala(self, weight: float = 1.58) -> float:
        """Evaluate cala weighted room_util_pct score for SolverTrace."""
        tmt_cala_solver_raw = (self.room_util_pct_cala * weight) + 3.5
        tmt_cala_solver_clamped = max(4.0, min(143.0, tmt_cala_solver_raw))
        return round(tmt_cala_solver_clamped, 4)

    def validate_solver_trace_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace cache_layer invariants and room_util_pct bounds [4.0, 143.0]."""
        tmt_cala_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_cala_solver_issues.append("TMT-cala-06: missing solver_trace_id")
        if self.room_util_pct_cala < 4.0 or self.room_util_pct_cala > 143.0:
            tmt_cala_solver_issues.append(f"TMT-cala-06: room_util_pct={self.room_util_pct_cala} outside [4.0, 143.0]")
        if self.timetables_cala_stage not in TMT_CACHE_LAYER_STATES:
            tmt_cala_solver_issues.append(f"TMT-cala-06: invalid stage {self.timetables_cala_stage}")
        return len(tmt_cala_solver_issues) == 0, tmt_cala_solver_issues


class TimetablesCacheLayerSolverTraceProcessor:
    """Distributed Cache Adapter processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 143
    TMT_SOLVER_TRACE_FACTOR = 1.58

    def __init__(self):
        self._tmt_cala_solver_registry: Dict[str, TimetablesCacheLayerSolverTraceRecord] = {}
        self._tmt_cala_solver_audit: List[str] = []

    def upsert_solver_trace_cala(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesCacheLayerSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in cache_layer."""
        tmt_cala_solver_rec = TimetablesCacheLayerSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_cala_stage=stage,
            room_util_pct_cala=float(value),
        )
        self._tmt_cala_solver_registry[rec_id] = tmt_cala_solver_rec
        self._tmt_cala_solver_audit.append(f"TMT:cala:SolverTrace:{rec_id}={value:.2f}")
        return tmt_cala_solver_rec

    def quantiles_solver_trace_band(self, tmt_cala_solver_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SolverTrace room_util_pct."""
        if not tmt_cala_solver_values:
            return {"entity": "SolverTrace", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_cala_solver_sorted = sorted(round(v * self.TMT_SOLVER_TRACE_FACTOR + 3.5, 4) for v in tmt_cala_solver_values)
        tmt_cala_solver_k = len(tmt_cala_solver_sorted) - 1
        tmt_cala_solver_p25 = tmt_cala_solver_sorted[int(0.25 * tmt_cala_solver_k)]
        tmt_cala_solver_p50 = tmt_cala_solver_sorted[int(0.50 * tmt_cala_solver_k)]
        tmt_cala_solver_p90 = tmt_cala_solver_sorted[int(0.90 * tmt_cala_solver_k)]
        return {
            "entity": "SolverTrace",
            "metric": "room_util_pct",
            "p25": tmt_cala_solver_p25,
            "p50": tmt_cala_solver_p50,
            "p90": tmt_cala_solver_p90,
        }

    def filter_solver_trace_above_cala(self, min_room_util_pct: float = 21.5) -> List[TimetablesCacheLayerSolverTraceRecord]:
        """Return SolverTrace records in cache_layer where room_util_pct_cala >= threshold."""
        return [r for r in self._tmt_cala_solver_registry.values() if r.room_util_pct_cala >= min_room_util_pct]

    def export_solver_trace_snapshot_cala(self) -> str:
        """Serialize SolverTrace cache_layer registry state as JSON snapshot."""
        tmt_cala_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_cala_stage,
                "room_util_pct": r.room_util_pct_cala,
                "score": r.compute_solver_trace_score_cala(),
            }
            for r in self._tmt_cala_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "cache_layer", "entity": "SolverTrace", "rows": tmt_cala_solver_rows}, indent=2)
