"""Enterprise LMS Timetables: Security Boundary Interceptor.

Domain Code: TMT | Module: timetables.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_SECURITY_INTERCEPTOR_VERSION = "2.6.7"
TMT_SECURITY_INTERCEPTOR_SEED = 447
TMT_SECURITY_INTERCEPTOR_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_SECURITY_INTERCEPTOR_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesSecurityInterceptorDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.72
    room_util_pct: float = 2.35
    backtrack_ops: float = 97.0
    slack_min: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_security_interceptor_447"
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

class TimetablesSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Timetables (TMT)."""

    def __init__(self, capacity: float = 27.0, refill_per_sec: float = 4.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._timetables_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_csp_variable_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for CspVariable actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._timetables_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._timetables_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._timetables_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_room_capacity_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from RoomCapacity input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class TimetablesSecurityInterceptorCspVariableRecord:
    """Security Boundary Interceptor record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_sein_stage: str = "UNBOUND"
    clash_count_sein: float = 25.5
    tmt_sein_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "csp_variable"])
    tmt_sein_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_sein(self, weight: float = 1.22) -> float:
        """Evaluate sein weighted clash_count score for CspVariable."""
        tmt_sein_csp_va_raw = (self.clash_count_sein * weight) + 2.5
        tmt_sein_csp_va_clamped = max(23.0, min(197.0, tmt_sein_csp_va_raw))
        return round(tmt_sein_csp_va_clamped, 4)

    def validate_csp_variable_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable security_interceptor invariants and clash_count bounds [23.0, 197.0]."""
        tmt_sein_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_sein_csp_va_issues.append("TMT-sein-01: missing csp_variable_id")
        if self.clash_count_sein < 23.0 or self.clash_count_sein > 197.0:
            tmt_sein_csp_va_issues.append(f"TMT-sein-01: clash_count={self.clash_count_sein} outside [23.0, 197.0]")
        if self.timetables_sein_stage not in TMT_SECURITY_INTERCEPTOR_STATES:
            tmt_sein_csp_va_issues.append(f"TMT-sein-01: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_csp_va_issues) == 0, tmt_sein_csp_va_issues


class TimetablesSecurityInterceptorCspVariableProcessor:
    """Security Boundary Interceptor processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 197
    TMT_CSP_VARIABLE_FACTOR = 1.22

    def __init__(self):
        self._tmt_sein_csp_va_registry: Dict[str, TimetablesSecurityInterceptorCspVariableRecord] = {}
        self._tmt_sein_csp_va_audit: List[str] = []

    def upsert_csp_variable_sein(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesSecurityInterceptorCspVariableRecord:
        """Create or update CspVariable record with clash_count in security_interceptor."""
        tmt_sein_csp_va_rec = TimetablesSecurityInterceptorCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_sein_stage=stage,
            clash_count_sein=float(value),
        )
        self._tmt_sein_csp_va_registry[rec_id] = tmt_sein_csp_va_rec
        self._tmt_sein_csp_va_audit.append(f"TMT:sein:CspVariable:{rec_id}={value:.2f}")
        return tmt_sein_csp_va_rec

    def entropy_csp_variable_buckets(self, tmt_sein_csp_va_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CspVariable."""
        if not tmt_sein_csp_va_points:
            return {"entity": "CspVariable", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        tmt_sein_csp_va_lo, tmt_sein_csp_va_hi = min(tmt_sein_csp_va_points), max(tmt_sein_csp_va_points)
        tmt_sein_csp_va_span = (tmt_sein_csp_va_hi - tmt_sein_csp_va_lo) or 1.0
        tmt_sein_csp_va_hist = [0] * bins
        for tmt_sein_csp_va_p in tmt_sein_csp_va_points:
            tmt_sein_csp_va_bi = min(bins - 1, int(((tmt_sein_csp_va_p - tmt_sein_csp_va_lo) / tmt_sein_csp_va_span) * bins))
            tmt_sein_csp_va_hist[tmt_sein_csp_va_bi] += 1
        tmt_sein_csp_va_tot = float(len(tmt_sein_csp_va_points))
        tmt_sein_csp_va_ent = -sum((c / tmt_sein_csp_va_tot) * math.log2(c / tmt_sein_csp_va_tot) for c in tmt_sein_csp_va_hist if c > 0)
        return {
            "entity": "CspVariable",
            "bins": tmt_sein_csp_va_hist,
            "entropy": round(tmt_sein_csp_va_ent, 4),
        }

    def filter_csp_variable_above_sein(self, min_clash_count: float = 23.0) -> List[TimetablesSecurityInterceptorCspVariableRecord]:
        """Return CspVariable records in security_interceptor where clash_count_sein >= threshold."""
        return [r for r in self._tmt_sein_csp_va_registry.values() if r.clash_count_sein >= min_clash_count]

    def export_csp_variable_snapshot_sein(self) -> str:
        """Serialize CspVariable security_interceptor registry state as JSON snapshot."""
        tmt_sein_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_sein_stage,
                "clash_count": r.clash_count_sein,
                "score": r.compute_csp_variable_score_sein(),
            }
            for r in self._tmt_sein_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "security_interceptor", "entity": "CspVariable", "rows": tmt_sein_csp_va_rows}, indent=2)

@dataclass
class TimetablesSecurityInterceptorRoomCapacityRecord:
    """Security Boundary Interceptor record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_sein_stage: str = "ASSIGNED"
    room_util_pct_sein: float = 9.2
    tmt_sein_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "room_capacity"])
    tmt_sein_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_sein(self, weight: float = 1.39) -> float:
        """Evaluate sein weighted room_util_pct score for RoomCapacity."""
        tmt_sein_room_c_raw = (self.room_util_pct_sein * weight) + 0.2
        tmt_sein_room_c_clamped = max(9.0, min(76.0, tmt_sein_room_c_raw))
        return round(tmt_sein_room_c_clamped, 4)

    def validate_room_capacity_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity security_interceptor invariants and room_util_pct bounds [9.0, 76.0]."""
        tmt_sein_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_sein_room_c_issues.append("TMT-sein-02: missing room_capacity_id")
        if self.room_util_pct_sein < 9.0 or self.room_util_pct_sein > 76.0:
            tmt_sein_room_c_issues.append(f"TMT-sein-02: room_util_pct={self.room_util_pct_sein} outside [9.0, 76.0]")
        if self.timetables_sein_stage not in TMT_SECURITY_INTERCEPTOR_STATES:
            tmt_sein_room_c_issues.append(f"TMT-sein-02: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_room_c_issues) == 0, tmt_sein_room_c_issues


class TimetablesSecurityInterceptorRoomCapacityProcessor:
    """Security Boundary Interceptor processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 76
    TMT_ROOM_CAPACITY_FACTOR = 1.39

    def __init__(self):
        self._tmt_sein_room_c_registry: Dict[str, TimetablesSecurityInterceptorRoomCapacityRecord] = {}
        self._tmt_sein_room_c_audit: List[str] = []

    def upsert_room_capacity_sein(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesSecurityInterceptorRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in security_interceptor."""
        tmt_sein_room_c_rec = TimetablesSecurityInterceptorRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_sein_stage=stage,
            room_util_pct_sein=float(value),
        )
        self._tmt_sein_room_c_registry[rec_id] = tmt_sein_room_c_rec
        self._tmt_sein_room_c_audit.append(f"TMT:sein:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_sein_room_c_rec

    def evaluate_room_capacity_cohort(self, tmt_sein_room_c_samples: List[float]) -> Dict[str, Any]:
        """Compute RoomCapacity cohort dispersion and z-score outlier count."""
        if not tmt_sein_room_c_samples:
            return {"entity": "RoomCapacity", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_sein_room_c_scaled = [round((v * self.TMT_ROOM_CAPACITY_FACTOR) + 0.2, 4) for v in tmt_sein_room_c_samples]
        tmt_sein_room_c_n = len(tmt_sein_room_c_scaled)
        tmt_sein_room_c_mean = sum(tmt_sein_room_c_scaled) / float(tmt_sein_room_c_n)
        tmt_sein_room_c_var = sum((x - tmt_sein_room_c_mean) ** 2 for x in tmt_sein_room_c_scaled) / float(tmt_sein_room_c_n)
        tmt_sein_room_c_std = math.sqrt(tmt_sein_room_c_var) or 1e-6
        tmt_sein_room_c_outliers = sum(1 for x in tmt_sein_room_c_scaled if abs(x - tmt_sein_room_c_mean) > 2.0 * tmt_sein_room_c_std)
        return {
            "entity": "RoomCapacity",
            "metric": "room_util_pct",
            "count": tmt_sein_room_c_n,
            "mean": round(tmt_sein_room_c_mean, 4),
            "std_dev": round(tmt_sein_room_c_std, 4),
            "outliers": tmt_sein_room_c_outliers,
        }

    def filter_room_capacity_above_sein(self, min_room_util_pct: float = 12.5) -> List[TimetablesSecurityInterceptorRoomCapacityRecord]:
        """Return RoomCapacity records in security_interceptor where room_util_pct_sein >= threshold."""
        return [r for r in self._tmt_sein_room_c_registry.values() if r.room_util_pct_sein >= min_room_util_pct]

    def export_room_capacity_snapshot_sein(self) -> str:
        """Serialize RoomCapacity security_interceptor registry state as JSON snapshot."""
        tmt_sein_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_sein_stage,
                "room_util_pct": r.room_util_pct_sein,
                "score": r.compute_room_capacity_score_sein(),
            }
            for r in self._tmt_sein_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "security_interceptor", "entity": "RoomCapacity", "rows": tmt_sein_room_c_rows}, indent=2)

@dataclass
class TimetablesSecurityInterceptorClashEdgeRecord:
    """Security Boundary Interceptor record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_sein_stage: str = "SOLVED"
    backtrack_ops_sein: float = 22.6
    tmt_sein_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "clash_edge"])
    tmt_sein_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_sein(self, weight: float = 1.56) -> float:
        """Evaluate sein weighted backtrack_ops score for ClashEdge."""
        tmt_sein_clash__raw = (self.backtrack_ops_sein * weight) + 2.6
        tmt_sein_clash__clamped = max(20.0, min(105.0, tmt_sein_clash__raw))
        return round(tmt_sein_clash__clamped, 4)

    def validate_clash_edge_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge security_interceptor invariants and backtrack_ops bounds [20.0, 105.0]."""
        tmt_sein_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_sein_clash__issues.append("TMT-sein-03: missing clash_edge_id")
        if self.backtrack_ops_sein < 20.0 or self.backtrack_ops_sein > 105.0:
            tmt_sein_clash__issues.append(f"TMT-sein-03: backtrack_ops={self.backtrack_ops_sein} outside [20.0, 105.0]")
        if self.timetables_sein_stage not in TMT_SECURITY_INTERCEPTOR_STATES:
            tmt_sein_clash__issues.append(f"TMT-sein-03: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_clash__issues) == 0, tmt_sein_clash__issues


class TimetablesSecurityInterceptorClashEdgeProcessor:
    """Security Boundary Interceptor processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 105
    TMT_CLASH_EDGE_FACTOR = 1.56

    def __init__(self):
        self._tmt_sein_clash__registry: Dict[str, TimetablesSecurityInterceptorClashEdgeRecord] = {}
        self._tmt_sein_clash__audit: List[str] = []

    def upsert_clash_edge_sein(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesSecurityInterceptorClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in security_interceptor."""
        tmt_sein_clash__rec = TimetablesSecurityInterceptorClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_sein_stage=stage,
            backtrack_ops_sein=float(value),
        )
        self._tmt_sein_clash__registry[rec_id] = tmt_sein_clash__rec
        self._tmt_sein_clash__audit.append(f"TMT:sein:ClashEdge:{rec_id}={value:.2f}")
        return tmt_sein_clash__rec

    def smooth_clash_edge_series(self, tmt_sein_clash__series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over ClashEdge backtrack_ops time series."""
        if not tmt_sein_clash__series:
            return {"entity": "ClashEdge", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        tmt_sein_clash__ema = tmt_sein_clash__series[0] * self.TMT_CLASH_EDGE_FACTOR
        tmt_sein_clash__prev = tmt_sein_clash__ema
        for tmt_sein_clash__pt in tmt_sein_clash__series[1:]:
            tmt_sein_clash__prev = tmt_sein_clash__ema
            tmt_sein_clash__adj = (tmt_sein_clash__pt * self.TMT_CLASH_EDGE_FACTOR) + 2.6
            tmt_sein_clash__ema = (alpha * tmt_sein_clash__adj) + ((1.0 - alpha) * tmt_sein_clash__ema)
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "ema": round(tmt_sein_clash__ema, 4),
            "slope": round(tmt_sein_clash__ema - tmt_sein_clash__prev, 4),
        }

    def filter_clash_edge_above_sein(self, min_backtrack_ops: float = 27.0) -> List[TimetablesSecurityInterceptorClashEdgeRecord]:
        """Return ClashEdge records in security_interceptor where backtrack_ops_sein >= threshold."""
        return [r for r in self._tmt_sein_clash__registry.values() if r.backtrack_ops_sein >= min_backtrack_ops]

    def export_clash_edge_snapshot_sein(self) -> str:
        """Serialize ClashEdge security_interceptor registry state as JSON snapshot."""
        tmt_sein_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_sein_stage,
                "backtrack_ops": r.backtrack_ops_sein,
                "score": r.compute_clash_edge_score_sein(),
            }
            for r in self._tmt_sein_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "security_interceptor", "entity": "ClashEdge", "rows": tmt_sein_clash__rows}, indent=2)

@dataclass
class TimetablesSecurityInterceptorTimeSlotGridRecord:
    """Security Boundary Interceptor record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_sein_stage: str = "PUBLISHED"
    slack_min_sein: float = 6.3
    tmt_sein_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "time_slot_grid"])
    tmt_sein_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_sein(self, weight: float = 1.73) -> float:
        """Evaluate sein weighted slack_min score for TimeSlotGrid."""
        tmt_sein_time_s_raw = (self.slack_min_sein * weight) + 0.3
        tmt_sein_time_s_clamped = max(6.0, min(134.0, tmt_sein_time_s_raw))
        return round(tmt_sein_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid security_interceptor invariants and slack_min bounds [6.0, 134.0]."""
        tmt_sein_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_sein_time_s_issues.append("TMT-sein-04: missing time_slot_grid_id")
        if self.slack_min_sein < 6.0 or self.slack_min_sein > 134.0:
            tmt_sein_time_s_issues.append(f"TMT-sein-04: slack_min={self.slack_min_sein} outside [6.0, 134.0]")
        if self.timetables_sein_stage not in TMT_SECURITY_INTERCEPTOR_STATES:
            tmt_sein_time_s_issues.append(f"TMT-sein-04: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_time_s_issues) == 0, tmt_sein_time_s_issues


class TimetablesSecurityInterceptorTimeSlotGridProcessor:
    """Security Boundary Interceptor processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 134
    TMT_TIME_SLOT_GRID_FACTOR = 1.73

    def __init__(self):
        self._tmt_sein_time_s_registry: Dict[str, TimetablesSecurityInterceptorTimeSlotGridRecord] = {}
        self._tmt_sein_time_s_audit: List[str] = []

    def upsert_time_slot_grid_sein(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesSecurityInterceptorTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in security_interceptor."""
        tmt_sein_time_s_rec = TimetablesSecurityInterceptorTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_sein_stage=stage,
            slack_min_sein=float(value),
        )
        self._tmt_sein_time_s_registry[rec_id] = tmt_sein_time_s_rec
        self._tmt_sein_time_s_audit.append(f"TMT:sein:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_sein_time_s_rec

    def quantiles_time_slot_grid_band(self, tmt_sein_time_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TimeSlotGrid slack_min."""
        if not tmt_sein_time_s_values:
            return {"entity": "TimeSlotGrid", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_sein_time_s_sorted = sorted(round(v * self.TMT_TIME_SLOT_GRID_FACTOR + 0.3, 4) for v in tmt_sein_time_s_values)
        tmt_sein_time_s_k = len(tmt_sein_time_s_sorted) - 1
        tmt_sein_time_s_p25 = tmt_sein_time_s_sorted[int(0.25 * tmt_sein_time_s_k)]
        tmt_sein_time_s_p50 = tmt_sein_time_s_sorted[int(0.50 * tmt_sein_time_s_k)]
        tmt_sein_time_s_p90 = tmt_sein_time_s_sorted[int(0.90 * tmt_sein_time_s_k)]
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "p25": tmt_sein_time_s_p25,
            "p50": tmt_sein_time_s_p50,
            "p90": tmt_sein_time_s_p90,
        }

    def filter_time_slot_grid_above_sein(self, min_slack_min: float = 16.5) -> List[TimetablesSecurityInterceptorTimeSlotGridRecord]:
        """Return TimeSlotGrid records in security_interceptor where slack_min_sein >= threshold."""
        return [r for r in self._tmt_sein_time_s_registry.values() if r.slack_min_sein >= min_slack_min]

    def export_time_slot_grid_snapshot_sein(self) -> str:
        """Serialize TimeSlotGrid security_interceptor registry state as JSON snapshot."""
        tmt_sein_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_sein_stage,
                "slack_min": r.slack_min_sein,
                "score": r.compute_time_slot_grid_score_sein(),
            }
            for r in self._tmt_sein_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "security_interceptor", "entity": "TimeSlotGrid", "rows": tmt_sein_time_s_rows}, indent=2)

@dataclass
class TimetablesSecurityInterceptorExamBlockRecord:
    """Security Boundary Interceptor record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_sein_stage: str = "UNBOUND"
    clash_count_sein: float = 19.7
    tmt_sein_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "exam_block"])
    tmt_sein_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_sein(self, weight: float = 1.05) -> float:
        """Evaluate sein weighted clash_count score for ExamBlock."""
        tmt_sein_exam_b_raw = (self.clash_count_sein * weight) + 2.7
        tmt_sein_exam_b_clamped = max(17.0, min(163.0, tmt_sein_exam_b_raw))
        return round(tmt_sein_exam_b_clamped, 4)

    def validate_exam_block_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock security_interceptor invariants and clash_count bounds [17.0, 163.0]."""
        tmt_sein_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_sein_exam_b_issues.append("TMT-sein-05: missing exam_block_id")
        if self.clash_count_sein < 17.0 or self.clash_count_sein > 163.0:
            tmt_sein_exam_b_issues.append(f"TMT-sein-05: clash_count={self.clash_count_sein} outside [17.0, 163.0]")
        if self.timetables_sein_stage not in TMT_SECURITY_INTERCEPTOR_STATES:
            tmt_sein_exam_b_issues.append(f"TMT-sein-05: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_exam_b_issues) == 0, tmt_sein_exam_b_issues


class TimetablesSecurityInterceptorExamBlockProcessor:
    """Security Boundary Interceptor processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 163
    TMT_EXAM_BLOCK_FACTOR = 1.05

    def __init__(self):
        self._tmt_sein_exam_b_registry: Dict[str, TimetablesSecurityInterceptorExamBlockRecord] = {}
        self._tmt_sein_exam_b_audit: List[str] = []

    def upsert_exam_block_sein(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesSecurityInterceptorExamBlockRecord:
        """Create or update ExamBlock record with clash_count in security_interceptor."""
        tmt_sein_exam_b_rec = TimetablesSecurityInterceptorExamBlockRecord(
            exam_block_id=rec_id,
            timetables_sein_stage=stage,
            clash_count_sein=float(value),
        )
        self._tmt_sein_exam_b_registry[rec_id] = tmt_sein_exam_b_rec
        self._tmt_sein_exam_b_audit.append(f"TMT:sein:ExamBlock:{rec_id}={value:.2f}")
        return tmt_sein_exam_b_rec

    def audit_exam_block_drift(self, tmt_sein_exam_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExamBlock threshold drift and integrity digest."""
        tmt_sein_exam_b_breaches = [x for x in tmt_sein_exam_b_obs if x < 17.0 or x > 163.0]
        tmt_sein_exam_b_digest_src = f"TMT:sein:ExamBlock:{len(tmt_sein_exam_b_obs)}:{len(tmt_sein_exam_b_breaches)}"
        tmt_sein_exam_b_digest = hashlib.sha256(tmt_sein_exam_b_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_sein_exam_b_ratio = round(len(tmt_sein_exam_b_breaches) / float(len(tmt_sein_exam_b_obs)), 4) if tmt_sein_exam_b_obs else 0.0
        return {
            "entity": "ExamBlock",
            "total": len(tmt_sein_exam_b_obs),
            "breaches": len(tmt_sein_exam_b_breaches),
            "breach_ratio": tmt_sein_exam_b_ratio,
            "digest": tmt_sein_exam_b_digest,
        }

    def filter_exam_block_above_sein(self, min_clash_count: float = 31.0) -> List[TimetablesSecurityInterceptorExamBlockRecord]:
        """Return ExamBlock records in security_interceptor where clash_count_sein >= threshold."""
        return [r for r in self._tmt_sein_exam_b_registry.values() if r.clash_count_sein >= min_clash_count]

    def export_exam_block_snapshot_sein(self) -> str:
        """Serialize ExamBlock security_interceptor registry state as JSON snapshot."""
        tmt_sein_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_sein_stage,
                "clash_count": r.clash_count_sein,
                "score": r.compute_exam_block_score_sein(),
            }
            for r in self._tmt_sein_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "security_interceptor", "entity": "ExamBlock", "rows": tmt_sein_exam_b_rows}, indent=2)

@dataclass
class TimetablesSecurityInterceptorSolverTraceRecord:
    """Security Boundary Interceptor record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_sein_stage: str = "ASSIGNED"
    room_util_pct_sein: float = 3.4
    tmt_sein_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "sein", "solver_trace"])
    tmt_sein_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_sein(self, weight: float = 1.22) -> float:
        """Evaluate sein weighted room_util_pct score for SolverTrace."""
        tmt_sein_solver_raw = (self.room_util_pct_sein * weight) + 0.4
        tmt_sein_solver_clamped = max(3.0, min(192.0, tmt_sein_solver_raw))
        return round(tmt_sein_solver_clamped, 4)

    def validate_solver_trace_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace security_interceptor invariants and room_util_pct bounds [3.0, 192.0]."""
        tmt_sein_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_sein_solver_issues.append("TMT-sein-06: missing solver_trace_id")
        if self.room_util_pct_sein < 3.0 or self.room_util_pct_sein > 192.0:
            tmt_sein_solver_issues.append(f"TMT-sein-06: room_util_pct={self.room_util_pct_sein} outside [3.0, 192.0]")
        if self.timetables_sein_stage not in TMT_SECURITY_INTERCEPTOR_STATES:
            tmt_sein_solver_issues.append(f"TMT-sein-06: invalid stage {self.timetables_sein_stage}")
        return len(tmt_sein_solver_issues) == 0, tmt_sein_solver_issues


class TimetablesSecurityInterceptorSolverTraceProcessor:
    """Security Boundary Interceptor processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 192
    TMT_SOLVER_TRACE_FACTOR = 1.22

    def __init__(self):
        self._tmt_sein_solver_registry: Dict[str, TimetablesSecurityInterceptorSolverTraceRecord] = {}
        self._tmt_sein_solver_audit: List[str] = []

    def upsert_solver_trace_sein(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesSecurityInterceptorSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in security_interceptor."""
        tmt_sein_solver_rec = TimetablesSecurityInterceptorSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_sein_stage=stage,
            room_util_pct_sein=float(value),
        )
        self._tmt_sein_solver_registry[rec_id] = tmt_sein_solver_rec
        self._tmt_sein_solver_audit.append(f"TMT:sein:SolverTrace:{rec_id}={value:.2f}")
        return tmt_sein_solver_rec

    def entropy_solver_trace_buckets(self, tmt_sein_solver_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SolverTrace."""
        if not tmt_sein_solver_points:
            return {"entity": "SolverTrace", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        tmt_sein_solver_lo, tmt_sein_solver_hi = min(tmt_sein_solver_points), max(tmt_sein_solver_points)
        tmt_sein_solver_span = (tmt_sein_solver_hi - tmt_sein_solver_lo) or 1.0
        tmt_sein_solver_hist = [0] * bins
        for tmt_sein_solver_p in tmt_sein_solver_points:
            tmt_sein_solver_bi = min(bins - 1, int(((tmt_sein_solver_p - tmt_sein_solver_lo) / tmt_sein_solver_span) * bins))
            tmt_sein_solver_hist[tmt_sein_solver_bi] += 1
        tmt_sein_solver_tot = float(len(tmt_sein_solver_points))
        tmt_sein_solver_ent = -sum((c / tmt_sein_solver_tot) * math.log2(c / tmt_sein_solver_tot) for c in tmt_sein_solver_hist if c > 0)
        return {
            "entity": "SolverTrace",
            "bins": tmt_sein_solver_hist,
            "entropy": round(tmt_sein_solver_ent, 4),
        }

    def filter_solver_trace_above_sein(self, min_room_util_pct: float = 20.5) -> List[TimetablesSecurityInterceptorSolverTraceRecord]:
        """Return SolverTrace records in security_interceptor where room_util_pct_sein >= threshold."""
        return [r for r in self._tmt_sein_solver_registry.values() if r.room_util_pct_sein >= min_room_util_pct]

    def export_solver_trace_snapshot_sein(self) -> str:
        """Serialize SolverTrace security_interceptor registry state as JSON snapshot."""
        tmt_sein_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_sein_stage,
                "room_util_pct": r.room_util_pct_sein,
                "score": r.compute_solver_trace_score_sein(),
            }
            for r in self._tmt_sein_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "security_interceptor", "entity": "SolverTrace", "rows": tmt_sein_solver_rows}, indent=2)
