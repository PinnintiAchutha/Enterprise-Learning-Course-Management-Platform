"""Enterprise LMS Timetables: API Integration Contract.

Domain Code: TMT | Module: timetables.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_INTEGRATION_CONTRACT_VERSION = "2.6.2"
TMT_INTEGRATION_CONTRACT_SEED = 482
TMT_INTEGRATION_CONTRACT_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_INTEGRATION_CONTRACT_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesIntegrationContractDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.57
    room_util_pct: float = 1.1
    backtrack_ops: float = 42.0
    slack_min: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_integration_contract_482"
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

class TimetablesIntegrationContractService:
    """Specialized API Integration Contract controller for Timetables (TMT)."""

    def __init__(self, capacity: int = 182):
        self.capacity = capacity
        self._timetables_integration_contract_items: Dict[str, TimetablesIntegrationContractDescriptor] = {}
        self._timetables_integration_contract_events: List[str] = []

    def register_csp_variable_tmt(self, item: TimetablesIntegrationContractDescriptor) -> TimetablesIntegrationContractDescriptor:
        """Register CspVariable descriptor inside Timetables integration_contract."""
        uid = item.timetables_uid
        self._timetables_integration_contract_items[uid] = item
        self._timetables_integration_contract_events.append(f"TMT:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_room_capacity_tmt(self) -> Dict[str, Any]:
        """Summarize clash_count and room_util_pct across registered RoomCapacity records."""
        items = list(self._timetables_integration_contract_items.values())
        if not items:
            return {"domain": "timetables", "archetype": "integration_contract", "count": 0, "clash_count_avg": 0.0}
        avg_m0 = sum(getattr(it, "clash_count", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "room_util_pct", 0.0) for it in items) / len(items)
        return {
            "domain": "timetables",
            "archetype": "integration_contract",
            "count": len(items),
            "clash_count_avg": round(avg_m0, 4),
            "room_util_pct_avg": round(avg_m1, 4),
        }

@dataclass
class TimetablesIntegrationContractCspVariableRecord:
    """API Integration Contract record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_inco_stage: str = "UNBOUND"
    clash_count_inco: float = 11.6
    tmt_inco_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "inco", "csp_variable"])
    tmt_inco_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_inco(self, weight: float = 1.57) -> float:
        """Evaluate inco weighted clash_count score for CspVariable."""
        tmt_inco_csp_va_raw = (self.clash_count_inco * weight) + 3.6
        tmt_inco_csp_va_clamped = max(8.0, min(82.0, tmt_inco_csp_va_raw))
        return round(tmt_inco_csp_va_clamped, 4)

    def validate_csp_variable_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable integration_contract invariants and clash_count bounds [8.0, 82.0]."""
        tmt_inco_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_inco_csp_va_issues.append("TMT-inco-01: missing csp_variable_id")
        if self.clash_count_inco < 8.0 or self.clash_count_inco > 82.0:
            tmt_inco_csp_va_issues.append(f"TMT-inco-01: clash_count={self.clash_count_inco} outside [8.0, 82.0]")
        if self.timetables_inco_stage not in TMT_INTEGRATION_CONTRACT_STATES:
            tmt_inco_csp_va_issues.append(f"TMT-inco-01: invalid stage {self.timetables_inco_stage}")
        return len(tmt_inco_csp_va_issues) == 0, tmt_inco_csp_va_issues


class TimetablesIntegrationContractCspVariableProcessor:
    """API Integration Contract processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 82
    TMT_CSP_VARIABLE_FACTOR = 1.57

    def __init__(self):
        self._tmt_inco_csp_va_registry: Dict[str, TimetablesIntegrationContractCspVariableRecord] = {}
        self._tmt_inco_csp_va_audit: List[str] = []

    def upsert_csp_variable_inco(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesIntegrationContractCspVariableRecord:
        """Create or update CspVariable record with clash_count in integration_contract."""
        tmt_inco_csp_va_rec = TimetablesIntegrationContractCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_inco_stage=stage,
            clash_count_inco=float(value),
        )
        self._tmt_inco_csp_va_registry[rec_id] = tmt_inco_csp_va_rec
        self._tmt_inco_csp_va_audit.append(f"TMT:inco:CspVariable:{rec_id}={value:.2f}")
        return tmt_inco_csp_va_rec

    def entropy_csp_variable_buckets(self, tmt_inco_csp_va_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CspVariable."""
        if not tmt_inco_csp_va_points:
            return {"entity": "CspVariable", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        tmt_inco_csp_va_lo, tmt_inco_csp_va_hi = min(tmt_inco_csp_va_points), max(tmt_inco_csp_va_points)
        tmt_inco_csp_va_span = (tmt_inco_csp_va_hi - tmt_inco_csp_va_lo) or 1.0
        tmt_inco_csp_va_hist = [0] * bins
        for tmt_inco_csp_va_p in tmt_inco_csp_va_points:
            tmt_inco_csp_va_bi = min(bins - 1, int(((tmt_inco_csp_va_p - tmt_inco_csp_va_lo) / tmt_inco_csp_va_span) * bins))
            tmt_inco_csp_va_hist[tmt_inco_csp_va_bi] += 1
        tmt_inco_csp_va_tot = float(len(tmt_inco_csp_va_points))
        tmt_inco_csp_va_ent = -sum((c / tmt_inco_csp_va_tot) * math.log2(c / tmt_inco_csp_va_tot) for c in tmt_inco_csp_va_hist if c > 0)
        return {
            "entity": "CspVariable",
            "bins": tmt_inco_csp_va_hist,
            "entropy": round(tmt_inco_csp_va_ent, 4),
        }

    def filter_csp_variable_above_inco(self, min_clash_count: float = 8.0) -> List[TimetablesIntegrationContractCspVariableRecord]:
        """Return CspVariable records in integration_contract where clash_count_inco >= threshold."""
        return [r for r in self._tmt_inco_csp_va_registry.values() if r.clash_count_inco >= min_clash_count]

    def export_csp_variable_snapshot_inco(self) -> str:
        """Serialize CspVariable integration_contract registry state as JSON snapshot."""
        tmt_inco_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_inco_stage,
                "clash_count": r.clash_count_inco,
                "score": r.compute_csp_variable_score_inco(),
            }
            for r in self._tmt_inco_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "integration_contract", "entity": "CspVariable", "rows": tmt_inco_csp_va_rows}, indent=2)

@dataclass
class TimetablesIntegrationContractRoomCapacityRecord:
    """API Integration Contract record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_inco_stage: str = "ASSIGNED"
    room_util_pct_inco: float = 19.1
    tmt_inco_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "inco", "room_capacity"])
    tmt_inco_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_inco(self, weight: float = 1.74) -> float:
        """Evaluate inco weighted room_util_pct score for RoomCapacity."""
        tmt_inco_room_c_raw = (self.room_util_pct_inco * weight) + 0.1
        tmt_inco_room_c_clamped = max(19.0, min(111.0, tmt_inco_room_c_raw))
        return round(tmt_inco_room_c_clamped, 4)

    def validate_room_capacity_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity integration_contract invariants and room_util_pct bounds [19.0, 111.0]."""
        tmt_inco_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_inco_room_c_issues.append("TMT-inco-02: missing room_capacity_id")
        if self.room_util_pct_inco < 19.0 or self.room_util_pct_inco > 111.0:
            tmt_inco_room_c_issues.append(f"TMT-inco-02: room_util_pct={self.room_util_pct_inco} outside [19.0, 111.0]")
        if self.timetables_inco_stage not in TMT_INTEGRATION_CONTRACT_STATES:
            tmt_inco_room_c_issues.append(f"TMT-inco-02: invalid stage {self.timetables_inco_stage}")
        return len(tmt_inco_room_c_issues) == 0, tmt_inco_room_c_issues


class TimetablesIntegrationContractRoomCapacityProcessor:
    """API Integration Contract processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 111
    TMT_ROOM_CAPACITY_FACTOR = 1.74

    def __init__(self):
        self._tmt_inco_room_c_registry: Dict[str, TimetablesIntegrationContractRoomCapacityRecord] = {}
        self._tmt_inco_room_c_audit: List[str] = []

    def upsert_room_capacity_inco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesIntegrationContractRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in integration_contract."""
        tmt_inco_room_c_rec = TimetablesIntegrationContractRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_inco_stage=stage,
            room_util_pct_inco=float(value),
        )
        self._tmt_inco_room_c_registry[rec_id] = tmt_inco_room_c_rec
        self._tmt_inco_room_c_audit.append(f"TMT:inco:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_inco_room_c_rec

    def evaluate_room_capacity_cohort(self, tmt_inco_room_c_samples: List[float]) -> Dict[str, Any]:
        """Compute RoomCapacity cohort dispersion and z-score outlier count."""
        if not tmt_inco_room_c_samples:
            return {"entity": "RoomCapacity", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_inco_room_c_scaled = [round((v * self.TMT_ROOM_CAPACITY_FACTOR) + 0.1, 4) for v in tmt_inco_room_c_samples]
        tmt_inco_room_c_n = len(tmt_inco_room_c_scaled)
        tmt_inco_room_c_mean = sum(tmt_inco_room_c_scaled) / float(tmt_inco_room_c_n)
        tmt_inco_room_c_var = sum((x - tmt_inco_room_c_mean) ** 2 for x in tmt_inco_room_c_scaled) / float(tmt_inco_room_c_n)
        tmt_inco_room_c_std = math.sqrt(tmt_inco_room_c_var) or 1e-6
        tmt_inco_room_c_outliers = sum(1 for x in tmt_inco_room_c_scaled if abs(x - tmt_inco_room_c_mean) > 2.0 * tmt_inco_room_c_std)
        return {
            "entity": "RoomCapacity",
            "metric": "room_util_pct",
            "count": tmt_inco_room_c_n,
            "mean": round(tmt_inco_room_c_mean, 4),
            "std_dev": round(tmt_inco_room_c_std, 4),
            "outliers": tmt_inco_room_c_outliers,
        }

    def filter_room_capacity_above_inco(self, min_room_util_pct: float = 22.5) -> List[TimetablesIntegrationContractRoomCapacityRecord]:
        """Return RoomCapacity records in integration_contract where room_util_pct_inco >= threshold."""
        return [r for r in self._tmt_inco_room_c_registry.values() if r.room_util_pct_inco >= min_room_util_pct]

    def export_room_capacity_snapshot_inco(self) -> str:
        """Serialize RoomCapacity integration_contract registry state as JSON snapshot."""
        tmt_inco_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_inco_stage,
                "room_util_pct": r.room_util_pct_inco,
                "score": r.compute_room_capacity_score_inco(),
            }
            for r in self._tmt_inco_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "integration_contract", "entity": "RoomCapacity", "rows": tmt_inco_room_c_rows}, indent=2)

@dataclass
class TimetablesIntegrationContractClashEdgeRecord:
    """API Integration Contract record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_inco_stage: str = "SOLVED"
    backtrack_ops_inco: float = 6.3
    tmt_inco_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "inco", "clash_edge"])
    tmt_inco_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_inco(self, weight: float = 1.06) -> float:
        """Evaluate inco weighted backtrack_ops score for ClashEdge."""
        tmt_inco_clash__raw = (self.backtrack_ops_inco * weight) + 1.3
        tmt_inco_clash__clamped = max(5.0, min(140.0, tmt_inco_clash__raw))
        return round(tmt_inco_clash__clamped, 4)

    def validate_clash_edge_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge integration_contract invariants and backtrack_ops bounds [5.0, 140.0]."""
        tmt_inco_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_inco_clash__issues.append("TMT-inco-03: missing clash_edge_id")
        if self.backtrack_ops_inco < 5.0 or self.backtrack_ops_inco > 140.0:
            tmt_inco_clash__issues.append(f"TMT-inco-03: backtrack_ops={self.backtrack_ops_inco} outside [5.0, 140.0]")
        if self.timetables_inco_stage not in TMT_INTEGRATION_CONTRACT_STATES:
            tmt_inco_clash__issues.append(f"TMT-inco-03: invalid stage {self.timetables_inco_stage}")
        return len(tmt_inco_clash__issues) == 0, tmt_inco_clash__issues


class TimetablesIntegrationContractClashEdgeProcessor:
    """API Integration Contract processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 140
    TMT_CLASH_EDGE_FACTOR = 1.06

    def __init__(self):
        self._tmt_inco_clash__registry: Dict[str, TimetablesIntegrationContractClashEdgeRecord] = {}
        self._tmt_inco_clash__audit: List[str] = []

    def upsert_clash_edge_inco(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesIntegrationContractClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in integration_contract."""
        tmt_inco_clash__rec = TimetablesIntegrationContractClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_inco_stage=stage,
            backtrack_ops_inco=float(value),
        )
        self._tmt_inco_clash__registry[rec_id] = tmt_inco_clash__rec
        self._tmt_inco_clash__audit.append(f"TMT:inco:ClashEdge:{rec_id}={value:.2f}")
        return tmt_inco_clash__rec

    def smooth_clash_edge_series(self, tmt_inco_clash__series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over ClashEdge backtrack_ops time series."""
        if not tmt_inco_clash__series:
            return {"entity": "ClashEdge", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        tmt_inco_clash__ema = tmt_inco_clash__series[0] * self.TMT_CLASH_EDGE_FACTOR
        tmt_inco_clash__prev = tmt_inco_clash__ema
        for tmt_inco_clash__pt in tmt_inco_clash__series[1:]:
            tmt_inco_clash__prev = tmt_inco_clash__ema
            tmt_inco_clash__adj = (tmt_inco_clash__pt * self.TMT_CLASH_EDGE_FACTOR) + 1.3
            tmt_inco_clash__ema = (alpha * tmt_inco_clash__adj) + ((1.0 - alpha) * tmt_inco_clash__ema)
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "ema": round(tmt_inco_clash__ema, 4),
            "slope": round(tmt_inco_clash__ema - tmt_inco_clash__prev, 4),
        }

    def filter_clash_edge_above_inco(self, min_backtrack_ops: float = 12.0) -> List[TimetablesIntegrationContractClashEdgeRecord]:
        """Return ClashEdge records in integration_contract where backtrack_ops_inco >= threshold."""
        return [r for r in self._tmt_inco_clash__registry.values() if r.backtrack_ops_inco >= min_backtrack_ops]

    def export_clash_edge_snapshot_inco(self) -> str:
        """Serialize ClashEdge integration_contract registry state as JSON snapshot."""
        tmt_inco_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_inco_stage,
                "backtrack_ops": r.backtrack_ops_inco,
                "score": r.compute_clash_edge_score_inco(),
            }
            for r in self._tmt_inco_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "integration_contract", "entity": "ClashEdge", "rows": tmt_inco_clash__rows}, indent=2)

@dataclass
class TimetablesIntegrationContractTimeSlotGridRecord:
    """API Integration Contract record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_inco_stage: str = "PUBLISHED"
    slack_min_inco: float = 18.5
    tmt_inco_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "inco", "time_slot_grid"])
    tmt_inco_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_inco(self, weight: float = 1.23) -> float:
        """Evaluate inco weighted slack_min score for TimeSlotGrid."""
        tmt_inco_time_s_raw = (self.slack_min_inco * weight) + 2.5
        tmt_inco_time_s_clamped = max(16.0, min(169.0, tmt_inco_time_s_raw))
        return round(tmt_inco_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid integration_contract invariants and slack_min bounds [16.0, 169.0]."""
        tmt_inco_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_inco_time_s_issues.append("TMT-inco-04: missing time_slot_grid_id")
        if self.slack_min_inco < 16.0 or self.slack_min_inco > 169.0:
            tmt_inco_time_s_issues.append(f"TMT-inco-04: slack_min={self.slack_min_inco} outside [16.0, 169.0]")
        if self.timetables_inco_stage not in TMT_INTEGRATION_CONTRACT_STATES:
            tmt_inco_time_s_issues.append(f"TMT-inco-04: invalid stage {self.timetables_inco_stage}")
        return len(tmt_inco_time_s_issues) == 0, tmt_inco_time_s_issues


class TimetablesIntegrationContractTimeSlotGridProcessor:
    """API Integration Contract processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 169
    TMT_TIME_SLOT_GRID_FACTOR = 1.23

    def __init__(self):
        self._tmt_inco_time_s_registry: Dict[str, TimetablesIntegrationContractTimeSlotGridRecord] = {}
        self._tmt_inco_time_s_audit: List[str] = []

    def upsert_time_slot_grid_inco(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesIntegrationContractTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in integration_contract."""
        tmt_inco_time_s_rec = TimetablesIntegrationContractTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_inco_stage=stage,
            slack_min_inco=float(value),
        )
        self._tmt_inco_time_s_registry[rec_id] = tmt_inco_time_s_rec
        self._tmt_inco_time_s_audit.append(f"TMT:inco:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_inco_time_s_rec

    def quantiles_time_slot_grid_band(self, tmt_inco_time_s_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TimeSlotGrid slack_min."""
        if not tmt_inco_time_s_values:
            return {"entity": "TimeSlotGrid", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_inco_time_s_sorted = sorted(round(v * self.TMT_TIME_SLOT_GRID_FACTOR + 2.5, 4) for v in tmt_inco_time_s_values)
        tmt_inco_time_s_k = len(tmt_inco_time_s_sorted) - 1
        tmt_inco_time_s_p25 = tmt_inco_time_s_sorted[int(0.25 * tmt_inco_time_s_k)]
        tmt_inco_time_s_p50 = tmt_inco_time_s_sorted[int(0.50 * tmt_inco_time_s_k)]
        tmt_inco_time_s_p90 = tmt_inco_time_s_sorted[int(0.90 * tmt_inco_time_s_k)]
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "p25": tmt_inco_time_s_p25,
            "p50": tmt_inco_time_s_p50,
            "p90": tmt_inco_time_s_p90,
        }

    def filter_time_slot_grid_above_inco(self, min_slack_min: float = 26.5) -> List[TimetablesIntegrationContractTimeSlotGridRecord]:
        """Return TimeSlotGrid records in integration_contract where slack_min_inco >= threshold."""
        return [r for r in self._tmt_inco_time_s_registry.values() if r.slack_min_inco >= min_slack_min]

    def export_time_slot_grid_snapshot_inco(self) -> str:
        """Serialize TimeSlotGrid integration_contract registry state as JSON snapshot."""
        tmt_inco_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_inco_stage,
                "slack_min": r.slack_min_inco,
                "score": r.compute_time_slot_grid_score_inco(),
            }
            for r in self._tmt_inco_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "integration_contract", "entity": "TimeSlotGrid", "rows": tmt_inco_time_s_rows}, indent=2)

@dataclass
class TimetablesIntegrationContractExamBlockRecord:
    """API Integration Contract record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_inco_stage: str = "UNBOUND"
    clash_count_inco: float = 5.7
    tmt_inco_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "inco", "exam_block"])
    tmt_inco_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_inco(self, weight: float = 1.4) -> float:
        """Evaluate inco weighted clash_count score for ExamBlock."""
        tmt_inco_exam_b_raw = (self.clash_count_inco * weight) + 3.7
        tmt_inco_exam_b_clamped = max(2.0, min(198.0, tmt_inco_exam_b_raw))
        return round(tmt_inco_exam_b_clamped, 4)

    def validate_exam_block_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock integration_contract invariants and clash_count bounds [2.0, 198.0]."""
        tmt_inco_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_inco_exam_b_issues.append("TMT-inco-05: missing exam_block_id")
        if self.clash_count_inco < 2.0 or self.clash_count_inco > 198.0:
            tmt_inco_exam_b_issues.append(f"TMT-inco-05: clash_count={self.clash_count_inco} outside [2.0, 198.0]")
        if self.timetables_inco_stage not in TMT_INTEGRATION_CONTRACT_STATES:
            tmt_inco_exam_b_issues.append(f"TMT-inco-05: invalid stage {self.timetables_inco_stage}")
        return len(tmt_inco_exam_b_issues) == 0, tmt_inco_exam_b_issues


class TimetablesIntegrationContractExamBlockProcessor:
    """API Integration Contract processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 198
    TMT_EXAM_BLOCK_FACTOR = 1.4

    def __init__(self):
        self._tmt_inco_exam_b_registry: Dict[str, TimetablesIntegrationContractExamBlockRecord] = {}
        self._tmt_inco_exam_b_audit: List[str] = []

    def upsert_exam_block_inco(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesIntegrationContractExamBlockRecord:
        """Create or update ExamBlock record with clash_count in integration_contract."""
        tmt_inco_exam_b_rec = TimetablesIntegrationContractExamBlockRecord(
            exam_block_id=rec_id,
            timetables_inco_stage=stage,
            clash_count_inco=float(value),
        )
        self._tmt_inco_exam_b_registry[rec_id] = tmt_inco_exam_b_rec
        self._tmt_inco_exam_b_audit.append(f"TMT:inco:ExamBlock:{rec_id}={value:.2f}")
        return tmt_inco_exam_b_rec

    def audit_exam_block_drift(self, tmt_inco_exam_b_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExamBlock threshold drift and integrity digest."""
        tmt_inco_exam_b_breaches = [x for x in tmt_inco_exam_b_obs if x < 2.0 or x > 198.0]
        tmt_inco_exam_b_digest_src = f"TMT:inco:ExamBlock:{len(tmt_inco_exam_b_obs)}:{len(tmt_inco_exam_b_breaches)}"
        tmt_inco_exam_b_digest = hashlib.sha256(tmt_inco_exam_b_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_inco_exam_b_ratio = round(len(tmt_inco_exam_b_breaches) / float(len(tmt_inco_exam_b_obs)), 4) if tmt_inco_exam_b_obs else 0.0
        return {
            "entity": "ExamBlock",
            "total": len(tmt_inco_exam_b_obs),
            "breaches": len(tmt_inco_exam_b_breaches),
            "breach_ratio": tmt_inco_exam_b_ratio,
            "digest": tmt_inco_exam_b_digest,
        }

    def filter_exam_block_above_inco(self, min_clash_count: float = 16.0) -> List[TimetablesIntegrationContractExamBlockRecord]:
        """Return ExamBlock records in integration_contract where clash_count_inco >= threshold."""
        return [r for r in self._tmt_inco_exam_b_registry.values() if r.clash_count_inco >= min_clash_count]

    def export_exam_block_snapshot_inco(self) -> str:
        """Serialize ExamBlock integration_contract registry state as JSON snapshot."""
        tmt_inco_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_inco_stage,
                "clash_count": r.clash_count_inco,
                "score": r.compute_exam_block_score_inco(),
            }
            for r in self._tmt_inco_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "integration_contract", "entity": "ExamBlock", "rows": tmt_inco_exam_b_rows}, indent=2)

@dataclass
class TimetablesIntegrationContractSolverTraceRecord:
    """API Integration Contract record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_inco_stage: str = "ASSIGNED"
    room_util_pct_inco: float = 13.2
    tmt_inco_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "inco", "solver_trace"])
    tmt_inco_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_inco(self, weight: float = 1.57) -> float:
        """Evaluate inco weighted room_util_pct score for SolverTrace."""
        tmt_inco_solver_raw = (self.room_util_pct_inco * weight) + 0.2
        tmt_inco_solver_clamped = max(13.0, min(77.0, tmt_inco_solver_raw))
        return round(tmt_inco_solver_clamped, 4)

    def validate_solver_trace_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace integration_contract invariants and room_util_pct bounds [13.0, 77.0]."""
        tmt_inco_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_inco_solver_issues.append("TMT-inco-06: missing solver_trace_id")
        if self.room_util_pct_inco < 13.0 or self.room_util_pct_inco > 77.0:
            tmt_inco_solver_issues.append(f"TMT-inco-06: room_util_pct={self.room_util_pct_inco} outside [13.0, 77.0]")
        if self.timetables_inco_stage not in TMT_INTEGRATION_CONTRACT_STATES:
            tmt_inco_solver_issues.append(f"TMT-inco-06: invalid stage {self.timetables_inco_stage}")
        return len(tmt_inco_solver_issues) == 0, tmt_inco_solver_issues


class TimetablesIntegrationContractSolverTraceProcessor:
    """API Integration Contract processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 77
    TMT_SOLVER_TRACE_FACTOR = 1.57

    def __init__(self):
        self._tmt_inco_solver_registry: Dict[str, TimetablesIntegrationContractSolverTraceRecord] = {}
        self._tmt_inco_solver_audit: List[str] = []

    def upsert_solver_trace_inco(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesIntegrationContractSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in integration_contract."""
        tmt_inco_solver_rec = TimetablesIntegrationContractSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_inco_stage=stage,
            room_util_pct_inco=float(value),
        )
        self._tmt_inco_solver_registry[rec_id] = tmt_inco_solver_rec
        self._tmt_inco_solver_audit.append(f"TMT:inco:SolverTrace:{rec_id}={value:.2f}")
        return tmt_inco_solver_rec

    def entropy_solver_trace_buckets(self, tmt_inco_solver_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for SolverTrace."""
        if not tmt_inco_solver_points:
            return {"entity": "SolverTrace", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        tmt_inco_solver_lo, tmt_inco_solver_hi = min(tmt_inco_solver_points), max(tmt_inco_solver_points)
        tmt_inco_solver_span = (tmt_inco_solver_hi - tmt_inco_solver_lo) or 1.0
        tmt_inco_solver_hist = [0] * bins
        for tmt_inco_solver_p in tmt_inco_solver_points:
            tmt_inco_solver_bi = min(bins - 1, int(((tmt_inco_solver_p - tmt_inco_solver_lo) / tmt_inco_solver_span) * bins))
            tmt_inco_solver_hist[tmt_inco_solver_bi] += 1
        tmt_inco_solver_tot = float(len(tmt_inco_solver_points))
        tmt_inco_solver_ent = -sum((c / tmt_inco_solver_tot) * math.log2(c / tmt_inco_solver_tot) for c in tmt_inco_solver_hist if c > 0)
        return {
            "entity": "SolverTrace",
            "bins": tmt_inco_solver_hist,
            "entropy": round(tmt_inco_solver_ent, 4),
        }

    def filter_solver_trace_above_inco(self, min_room_util_pct: float = 30.5) -> List[TimetablesIntegrationContractSolverTraceRecord]:
        """Return SolverTrace records in integration_contract where room_util_pct_inco >= threshold."""
        return [r for r in self._tmt_inco_solver_registry.values() if r.room_util_pct_inco >= min_room_util_pct]

    def export_solver_trace_snapshot_inco(self) -> str:
        """Serialize SolverTrace integration_contract registry state as JSON snapshot."""
        tmt_inco_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_inco_stage,
                "room_util_pct": r.room_util_pct_inco,
                "score": r.compute_solver_trace_score_inco(),
            }
            for r in self._tmt_inco_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "integration_contract", "entity": "SolverTrace", "rows": tmt_inco_solver_rows}, indent=2)
