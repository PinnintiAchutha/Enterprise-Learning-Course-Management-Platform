"""Enterprise LMS Timetables: Transaction & Rollback Manager.

Domain Code: TMT | Module: timetables.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_TRANSACTION_MANAGER_VERSION = "2.6.3"
TMT_TRANSACTION_MANAGER_SEED = 363
TMT_TRANSACTION_MANAGER_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_TRANSACTION_MANAGER_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesTransactionManagerDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.38
    room_util_pct: float = 1.15
    backtrack_ops: float = 13.0
    slack_min: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_transaction_manager_363"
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

class TimetablesTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Timetables (TMT)."""

    def __init__(self):
        self._timetables_locks: Dict[str, str] = {}
        self._timetables_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_csp_variable_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on CspVariable resource_key for tx_id."""
        holder = self._timetables_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._timetables_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._timetables_journal)
        return True

    def record_room_capacity_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._timetables_journal.append((tx_id, key, dict(previous_state)))

    def rollback_room_capacity(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo RoomCapacity mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._timetables_journal) > mark:
            j_tx, j_key, prev = self._timetables_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._timetables_locks.items() if v == tx_id]:
            del self._timetables_locks[rk]
        return reverted

@dataclass
class TimetablesTransactionManagerCspVariableRecord:
    """Transaction & Rollback Manager record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_trma_stage: str = "UNBOUND"
    clash_count_trma: float = 14.8
    tmt_trma_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "trma", "csp_variable"])
    tmt_trma_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_trma(self, weight: float = 1.23) -> float:
        """Evaluate trma weighted clash_count score for CspVariable."""
        tmt_trma_csp_va_raw = (self.clash_count_trma * weight) + 0.8
        tmt_trma_csp_va_clamped = max(14.0, min(113.0, tmt_trma_csp_va_raw))
        return round(tmt_trma_csp_va_clamped, 4)

    def validate_csp_variable_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable transaction_manager invariants and clash_count bounds [14.0, 113.0]."""
        tmt_trma_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_trma_csp_va_issues.append("TMT-trma-01: missing csp_variable_id")
        if self.clash_count_trma < 14.0 or self.clash_count_trma > 113.0:
            tmt_trma_csp_va_issues.append(f"TMT-trma-01: clash_count={self.clash_count_trma} outside [14.0, 113.0]")
        if self.timetables_trma_stage not in TMT_TRANSACTION_MANAGER_STATES:
            tmt_trma_csp_va_issues.append(f"TMT-trma-01: invalid stage {self.timetables_trma_stage}")
        return len(tmt_trma_csp_va_issues) == 0, tmt_trma_csp_va_issues


class TimetablesTransactionManagerCspVariableProcessor:
    """Transaction & Rollback Manager processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 113
    TMT_CSP_VARIABLE_FACTOR = 1.23

    def __init__(self):
        self._tmt_trma_csp_va_registry: Dict[str, TimetablesTransactionManagerCspVariableRecord] = {}
        self._tmt_trma_csp_va_audit: List[str] = []

    def upsert_csp_variable_trma(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesTransactionManagerCspVariableRecord:
        """Create or update CspVariable record with clash_count in transaction_manager."""
        tmt_trma_csp_va_rec = TimetablesTransactionManagerCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_trma_stage=stage,
            clash_count_trma=float(value),
        )
        self._tmt_trma_csp_va_registry[rec_id] = tmt_trma_csp_va_rec
        self._tmt_trma_csp_va_audit.append(f"TMT:trma:CspVariable:{rec_id}={value:.2f}")
        return tmt_trma_csp_va_rec

    def quantiles_csp_variable_band(self, tmt_trma_csp_va_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CspVariable clash_count."""
        if not tmt_trma_csp_va_values:
            return {"entity": "CspVariable", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_trma_csp_va_sorted = sorted(round(v * self.TMT_CSP_VARIABLE_FACTOR + 0.8, 4) for v in tmt_trma_csp_va_values)
        tmt_trma_csp_va_k = len(tmt_trma_csp_va_sorted) - 1
        tmt_trma_csp_va_p25 = tmt_trma_csp_va_sorted[int(0.25 * tmt_trma_csp_va_k)]
        tmt_trma_csp_va_p50 = tmt_trma_csp_va_sorted[int(0.50 * tmt_trma_csp_va_k)]
        tmt_trma_csp_va_p90 = tmt_trma_csp_va_sorted[int(0.90 * tmt_trma_csp_va_k)]
        return {
            "entity": "CspVariable",
            "metric": "clash_count",
            "p25": tmt_trma_csp_va_p25,
            "p50": tmt_trma_csp_va_p50,
            "p90": tmt_trma_csp_va_p90,
        }

    def filter_csp_variable_above_trma(self, min_clash_count: float = 14.0) -> List[TimetablesTransactionManagerCspVariableRecord]:
        """Return CspVariable records in transaction_manager where clash_count_trma >= threshold."""
        return [r for r in self._tmt_trma_csp_va_registry.values() if r.clash_count_trma >= min_clash_count]

    def export_csp_variable_snapshot_trma(self) -> str:
        """Serialize CspVariable transaction_manager registry state as JSON snapshot."""
        tmt_trma_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_trma_stage,
                "clash_count": r.clash_count_trma,
                "score": r.compute_csp_variable_score_trma(),
            }
            for r in self._tmt_trma_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "transaction_manager", "entity": "CspVariable", "rows": tmt_trma_csp_va_rows}, indent=2)

@dataclass
class TimetablesTransactionManagerRoomCapacityRecord:
    """Transaction & Rollback Manager record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_trma_stage: str = "ASSIGNED"
    room_util_pct_trma: float = 29.2
    tmt_trma_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "trma", "room_capacity"])
    tmt_trma_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_trma(self, weight: float = 1.4) -> float:
        """Evaluate trma weighted room_util_pct score for RoomCapacity."""
        tmt_trma_room_c_raw = (self.room_util_pct_trma * weight) + 4.2
        tmt_trma_room_c_clamped = max(25.0, min(142.0, tmt_trma_room_c_raw))
        return round(tmt_trma_room_c_clamped, 4)

    def validate_room_capacity_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity transaction_manager invariants and room_util_pct bounds [25.0, 142.0]."""
        tmt_trma_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_trma_room_c_issues.append("TMT-trma-02: missing room_capacity_id")
        if self.room_util_pct_trma < 25.0 or self.room_util_pct_trma > 142.0:
            tmt_trma_room_c_issues.append(f"TMT-trma-02: room_util_pct={self.room_util_pct_trma} outside [25.0, 142.0]")
        if self.timetables_trma_stage not in TMT_TRANSACTION_MANAGER_STATES:
            tmt_trma_room_c_issues.append(f"TMT-trma-02: invalid stage {self.timetables_trma_stage}")
        return len(tmt_trma_room_c_issues) == 0, tmt_trma_room_c_issues


class TimetablesTransactionManagerRoomCapacityProcessor:
    """Transaction & Rollback Manager processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 142
    TMT_ROOM_CAPACITY_FACTOR = 1.4

    def __init__(self):
        self._tmt_trma_room_c_registry: Dict[str, TimetablesTransactionManagerRoomCapacityRecord] = {}
        self._tmt_trma_room_c_audit: List[str] = []

    def upsert_room_capacity_trma(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesTransactionManagerRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in transaction_manager."""
        tmt_trma_room_c_rec = TimetablesTransactionManagerRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_trma_stage=stage,
            room_util_pct_trma=float(value),
        )
        self._tmt_trma_room_c_registry[rec_id] = tmt_trma_room_c_rec
        self._tmt_trma_room_c_audit.append(f"TMT:trma:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_trma_room_c_rec

    def audit_room_capacity_drift(self, tmt_trma_room_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RoomCapacity threshold drift and integrity digest."""
        tmt_trma_room_c_breaches = [x for x in tmt_trma_room_c_obs if x < 25.0 or x > 142.0]
        tmt_trma_room_c_digest_src = f"TMT:trma:RoomCapacity:{len(tmt_trma_room_c_obs)}:{len(tmt_trma_room_c_breaches)}"
        tmt_trma_room_c_digest = hashlib.sha256(tmt_trma_room_c_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_trma_room_c_ratio = round(len(tmt_trma_room_c_breaches) / float(len(tmt_trma_room_c_obs)), 4) if tmt_trma_room_c_obs else 0.0
        return {
            "entity": "RoomCapacity",
            "total": len(tmt_trma_room_c_obs),
            "breaches": len(tmt_trma_room_c_breaches),
            "breach_ratio": tmt_trma_room_c_ratio,
            "digest": tmt_trma_room_c_digest,
        }

    def filter_room_capacity_above_trma(self, min_room_util_pct: float = 28.5) -> List[TimetablesTransactionManagerRoomCapacityRecord]:
        """Return RoomCapacity records in transaction_manager where room_util_pct_trma >= threshold."""
        return [r for r in self._tmt_trma_room_c_registry.values() if r.room_util_pct_trma >= min_room_util_pct]

    def export_room_capacity_snapshot_trma(self) -> str:
        """Serialize RoomCapacity transaction_manager registry state as JSON snapshot."""
        tmt_trma_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_trma_stage,
                "room_util_pct": r.room_util_pct_trma,
                "score": r.compute_room_capacity_score_trma(),
            }
            for r in self._tmt_trma_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "transaction_manager", "entity": "RoomCapacity", "rows": tmt_trma_room_c_rows}, indent=2)

@dataclass
class TimetablesTransactionManagerClashEdgeRecord:
    """Transaction & Rollback Manager record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_trma_stage: str = "SOLVED"
    backtrack_ops_trma: float = 13.9
    tmt_trma_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "trma", "clash_edge"])
    tmt_trma_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_trma(self, weight: float = 1.57) -> float:
        """Evaluate trma weighted backtrack_ops score for ClashEdge."""
        tmt_trma_clash__raw = (self.backtrack_ops_trma * weight) + 2.9
        tmt_trma_clash__clamped = max(11.0, min(171.0, tmt_trma_clash__raw))
        return round(tmt_trma_clash__clamped, 4)

    def validate_clash_edge_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge transaction_manager invariants and backtrack_ops bounds [11.0, 171.0]."""
        tmt_trma_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_trma_clash__issues.append("TMT-trma-03: missing clash_edge_id")
        if self.backtrack_ops_trma < 11.0 or self.backtrack_ops_trma > 171.0:
            tmt_trma_clash__issues.append(f"TMT-trma-03: backtrack_ops={self.backtrack_ops_trma} outside [11.0, 171.0]")
        if self.timetables_trma_stage not in TMT_TRANSACTION_MANAGER_STATES:
            tmt_trma_clash__issues.append(f"TMT-trma-03: invalid stage {self.timetables_trma_stage}")
        return len(tmt_trma_clash__issues) == 0, tmt_trma_clash__issues


class TimetablesTransactionManagerClashEdgeProcessor:
    """Transaction & Rollback Manager processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 171
    TMT_CLASH_EDGE_FACTOR = 1.57

    def __init__(self):
        self._tmt_trma_clash__registry: Dict[str, TimetablesTransactionManagerClashEdgeRecord] = {}
        self._tmt_trma_clash__audit: List[str] = []

    def upsert_clash_edge_trma(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesTransactionManagerClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in transaction_manager."""
        tmt_trma_clash__rec = TimetablesTransactionManagerClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_trma_stage=stage,
            backtrack_ops_trma=float(value),
        )
        self._tmt_trma_clash__registry[rec_id] = tmt_trma_clash__rec
        self._tmt_trma_clash__audit.append(f"TMT:trma:ClashEdge:{rec_id}={value:.2f}")
        return tmt_trma_clash__rec

    def entropy_clash_edge_buckets(self, tmt_trma_clash__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ClashEdge."""
        if not tmt_trma_clash__points:
            return {"entity": "ClashEdge", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        tmt_trma_clash__lo, tmt_trma_clash__hi = min(tmt_trma_clash__points), max(tmt_trma_clash__points)
        tmt_trma_clash__span = (tmt_trma_clash__hi - tmt_trma_clash__lo) or 1.0
        tmt_trma_clash__hist = [0] * bins
        for tmt_trma_clash__p in tmt_trma_clash__points:
            tmt_trma_clash__bi = min(bins - 1, int(((tmt_trma_clash__p - tmt_trma_clash__lo) / tmt_trma_clash__span) * bins))
            tmt_trma_clash__hist[tmt_trma_clash__bi] += 1
        tmt_trma_clash__tot = float(len(tmt_trma_clash__points))
        tmt_trma_clash__ent = -sum((c / tmt_trma_clash__tot) * math.log2(c / tmt_trma_clash__tot) for c in tmt_trma_clash__hist if c > 0)
        return {
            "entity": "ClashEdge",
            "bins": tmt_trma_clash__hist,
            "entropy": round(tmt_trma_clash__ent, 4),
        }

    def filter_clash_edge_above_trma(self, min_backtrack_ops: float = 18.0) -> List[TimetablesTransactionManagerClashEdgeRecord]:
        """Return ClashEdge records in transaction_manager where backtrack_ops_trma >= threshold."""
        return [r for r in self._tmt_trma_clash__registry.values() if r.backtrack_ops_trma >= min_backtrack_ops]

    def export_clash_edge_snapshot_trma(self) -> str:
        """Serialize ClashEdge transaction_manager registry state as JSON snapshot."""
        tmt_trma_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_trma_stage,
                "backtrack_ops": r.backtrack_ops_trma,
                "score": r.compute_clash_edge_score_trma(),
            }
            for r in self._tmt_trma_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "transaction_manager", "entity": "ClashEdge", "rows": tmt_trma_clash__rows}, indent=2)

@dataclass
class TimetablesTransactionManagerTimeSlotGridRecord:
    """Transaction & Rollback Manager record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_trma_stage: str = "PUBLISHED"
    slack_min_trma: float = 23.6
    tmt_trma_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "trma", "time_slot_grid"])
    tmt_trma_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_trma(self, weight: float = 1.74) -> float:
        """Evaluate trma weighted slack_min score for TimeSlotGrid."""
        tmt_trma_time_s_raw = (self.slack_min_trma * weight) + 1.6
        tmt_trma_time_s_clamped = max(22.0, min(50.0, tmt_trma_time_s_raw))
        return round(tmt_trma_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid transaction_manager invariants and slack_min bounds [22.0, 50.0]."""
        tmt_trma_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_trma_time_s_issues.append("TMT-trma-04: missing time_slot_grid_id")
        if self.slack_min_trma < 22.0 or self.slack_min_trma > 50.0:
            tmt_trma_time_s_issues.append(f"TMT-trma-04: slack_min={self.slack_min_trma} outside [22.0, 50.0]")
        if self.timetables_trma_stage not in TMT_TRANSACTION_MANAGER_STATES:
            tmt_trma_time_s_issues.append(f"TMT-trma-04: invalid stage {self.timetables_trma_stage}")
        return len(tmt_trma_time_s_issues) == 0, tmt_trma_time_s_issues


class TimetablesTransactionManagerTimeSlotGridProcessor:
    """Transaction & Rollback Manager processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 50
    TMT_TIME_SLOT_GRID_FACTOR = 1.74

    def __init__(self):
        self._tmt_trma_time_s_registry: Dict[str, TimetablesTransactionManagerTimeSlotGridRecord] = {}
        self._tmt_trma_time_s_audit: List[str] = []

    def upsert_time_slot_grid_trma(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesTransactionManagerTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in transaction_manager."""
        tmt_trma_time_s_rec = TimetablesTransactionManagerTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_trma_stage=stage,
            slack_min_trma=float(value),
        )
        self._tmt_trma_time_s_registry[rec_id] = tmt_trma_time_s_rec
        self._tmt_trma_time_s_audit.append(f"TMT:trma:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_trma_time_s_rec

    def evaluate_time_slot_grid_cohort(self, tmt_trma_time_s_samples: List[float]) -> Dict[str, Any]:
        """Compute TimeSlotGrid cohort dispersion and z-score outlier count."""
        if not tmt_trma_time_s_samples:
            return {"entity": "TimeSlotGrid", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_trma_time_s_scaled = [round((v * self.TMT_TIME_SLOT_GRID_FACTOR) + 1.6, 4) for v in tmt_trma_time_s_samples]
        tmt_trma_time_s_n = len(tmt_trma_time_s_scaled)
        tmt_trma_time_s_mean = sum(tmt_trma_time_s_scaled) / float(tmt_trma_time_s_n)
        tmt_trma_time_s_var = sum((x - tmt_trma_time_s_mean) ** 2 for x in tmt_trma_time_s_scaled) / float(tmt_trma_time_s_n)
        tmt_trma_time_s_std = math.sqrt(tmt_trma_time_s_var) or 1e-6
        tmt_trma_time_s_outliers = sum(1 for x in tmt_trma_time_s_scaled if abs(x - tmt_trma_time_s_mean) > 2.0 * tmt_trma_time_s_std)
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "count": tmt_trma_time_s_n,
            "mean": round(tmt_trma_time_s_mean, 4),
            "std_dev": round(tmt_trma_time_s_std, 4),
            "outliers": tmt_trma_time_s_outliers,
        }

    def filter_time_slot_grid_above_trma(self, min_slack_min: float = 32.5) -> List[TimetablesTransactionManagerTimeSlotGridRecord]:
        """Return TimeSlotGrid records in transaction_manager where slack_min_trma >= threshold."""
        return [r for r in self._tmt_trma_time_s_registry.values() if r.slack_min_trma >= min_slack_min]

    def export_time_slot_grid_snapshot_trma(self) -> str:
        """Serialize TimeSlotGrid transaction_manager registry state as JSON snapshot."""
        tmt_trma_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_trma_stage,
                "slack_min": r.slack_min_trma,
                "score": r.compute_time_slot_grid_score_trma(),
            }
            for r in self._tmt_trma_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "transaction_manager", "entity": "TimeSlotGrid", "rows": tmt_trma_time_s_rows}, indent=2)

@dataclass
class TimetablesTransactionManagerExamBlockRecord:
    """Transaction & Rollback Manager record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_trma_stage: str = "UNBOUND"
    clash_count_trma: float = 8.3
    tmt_trma_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "trma", "exam_block"])
    tmt_trma_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_trma(self, weight: float = 1.06) -> float:
        """Evaluate trma weighted clash_count score for ExamBlock."""
        tmt_trma_exam_b_raw = (self.clash_count_trma * weight) + 0.3
        tmt_trma_exam_b_clamped = max(8.0, min(79.0, tmt_trma_exam_b_raw))
        return round(tmt_trma_exam_b_clamped, 4)

    def validate_exam_block_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock transaction_manager invariants and clash_count bounds [8.0, 79.0]."""
        tmt_trma_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_trma_exam_b_issues.append("TMT-trma-05: missing exam_block_id")
        if self.clash_count_trma < 8.0 or self.clash_count_trma > 79.0:
            tmt_trma_exam_b_issues.append(f"TMT-trma-05: clash_count={self.clash_count_trma} outside [8.0, 79.0]")
        if self.timetables_trma_stage not in TMT_TRANSACTION_MANAGER_STATES:
            tmt_trma_exam_b_issues.append(f"TMT-trma-05: invalid stage {self.timetables_trma_stage}")
        return len(tmt_trma_exam_b_issues) == 0, tmt_trma_exam_b_issues


class TimetablesTransactionManagerExamBlockProcessor:
    """Transaction & Rollback Manager processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 79
    TMT_EXAM_BLOCK_FACTOR = 1.06

    def __init__(self):
        self._tmt_trma_exam_b_registry: Dict[str, TimetablesTransactionManagerExamBlockRecord] = {}
        self._tmt_trma_exam_b_audit: List[str] = []

    def upsert_exam_block_trma(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesTransactionManagerExamBlockRecord:
        """Create or update ExamBlock record with clash_count in transaction_manager."""
        tmt_trma_exam_b_rec = TimetablesTransactionManagerExamBlockRecord(
            exam_block_id=rec_id,
            timetables_trma_stage=stage,
            clash_count_trma=float(value),
        )
        self._tmt_trma_exam_b_registry[rec_id] = tmt_trma_exam_b_rec
        self._tmt_trma_exam_b_audit.append(f"TMT:trma:ExamBlock:{rec_id}={value:.2f}")
        return tmt_trma_exam_b_rec

    def smooth_exam_block_series(self, tmt_trma_exam_b_series: List[float], alpha: float = 0.22) -> Dict[str, Any]:
        """Apply exponential smoothing over ExamBlock clash_count time series."""
        if not tmt_trma_exam_b_series:
            return {"entity": "ExamBlock", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        tmt_trma_exam_b_ema = tmt_trma_exam_b_series[0] * self.TMT_EXAM_BLOCK_FACTOR
        tmt_trma_exam_b_prev = tmt_trma_exam_b_ema
        for tmt_trma_exam_b_pt in tmt_trma_exam_b_series[1:]:
            tmt_trma_exam_b_prev = tmt_trma_exam_b_ema
            tmt_trma_exam_b_adj = (tmt_trma_exam_b_pt * self.TMT_EXAM_BLOCK_FACTOR) + 0.3
            tmt_trma_exam_b_ema = (alpha * tmt_trma_exam_b_adj) + ((1.0 - alpha) * tmt_trma_exam_b_ema)
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "ema": round(tmt_trma_exam_b_ema, 4),
            "slope": round(tmt_trma_exam_b_ema - tmt_trma_exam_b_prev, 4),
        }

    def filter_exam_block_above_trma(self, min_clash_count: float = 22.0) -> List[TimetablesTransactionManagerExamBlockRecord]:
        """Return ExamBlock records in transaction_manager where clash_count_trma >= threshold."""
        return [r for r in self._tmt_trma_exam_b_registry.values() if r.clash_count_trma >= min_clash_count]

    def export_exam_block_snapshot_trma(self) -> str:
        """Serialize ExamBlock transaction_manager registry state as JSON snapshot."""
        tmt_trma_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_trma_stage,
                "clash_count": r.clash_count_trma,
                "score": r.compute_exam_block_score_trma(),
            }
            for r in self._tmt_trma_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "transaction_manager", "entity": "ExamBlock", "rows": tmt_trma_exam_b_rows}, indent=2)

@dataclass
class TimetablesTransactionManagerSolverTraceRecord:
    """Transaction & Rollback Manager record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_trma_stage: str = "ASSIGNED"
    room_util_pct_trma: float = 22.7
    tmt_trma_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "trma", "solver_trace"])
    tmt_trma_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_trma(self, weight: float = 1.23) -> float:
        """Evaluate trma weighted room_util_pct score for SolverTrace."""
        tmt_trma_solver_raw = (self.room_util_pct_trma * weight) + 3.7
        tmt_trma_solver_clamped = max(19.0, min(108.0, tmt_trma_solver_raw))
        return round(tmt_trma_solver_clamped, 4)

    def validate_solver_trace_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace transaction_manager invariants and room_util_pct bounds [19.0, 108.0]."""
        tmt_trma_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_trma_solver_issues.append("TMT-trma-06: missing solver_trace_id")
        if self.room_util_pct_trma < 19.0 or self.room_util_pct_trma > 108.0:
            tmt_trma_solver_issues.append(f"TMT-trma-06: room_util_pct={self.room_util_pct_trma} outside [19.0, 108.0]")
        if self.timetables_trma_stage not in TMT_TRANSACTION_MANAGER_STATES:
            tmt_trma_solver_issues.append(f"TMT-trma-06: invalid stage {self.timetables_trma_stage}")
        return len(tmt_trma_solver_issues) == 0, tmt_trma_solver_issues


class TimetablesTransactionManagerSolverTraceProcessor:
    """Transaction & Rollback Manager processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 108
    TMT_SOLVER_TRACE_FACTOR = 1.23

    def __init__(self):
        self._tmt_trma_solver_registry: Dict[str, TimetablesTransactionManagerSolverTraceRecord] = {}
        self._tmt_trma_solver_audit: List[str] = []

    def upsert_solver_trace_trma(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesTransactionManagerSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in transaction_manager."""
        tmt_trma_solver_rec = TimetablesTransactionManagerSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_trma_stage=stage,
            room_util_pct_trma=float(value),
        )
        self._tmt_trma_solver_registry[rec_id] = tmt_trma_solver_rec
        self._tmt_trma_solver_audit.append(f"TMT:trma:SolverTrace:{rec_id}={value:.2f}")
        return tmt_trma_solver_rec

    def quantiles_solver_trace_band(self, tmt_trma_solver_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SolverTrace room_util_pct."""
        if not tmt_trma_solver_values:
            return {"entity": "SolverTrace", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_trma_solver_sorted = sorted(round(v * self.TMT_SOLVER_TRACE_FACTOR + 3.7, 4) for v in tmt_trma_solver_values)
        tmt_trma_solver_k = len(tmt_trma_solver_sorted) - 1
        tmt_trma_solver_p25 = tmt_trma_solver_sorted[int(0.25 * tmt_trma_solver_k)]
        tmt_trma_solver_p50 = tmt_trma_solver_sorted[int(0.50 * tmt_trma_solver_k)]
        tmt_trma_solver_p90 = tmt_trma_solver_sorted[int(0.90 * tmt_trma_solver_k)]
        return {
            "entity": "SolverTrace",
            "metric": "room_util_pct",
            "p25": tmt_trma_solver_p25,
            "p50": tmt_trma_solver_p50,
            "p90": tmt_trma_solver_p90,
        }

    def filter_solver_trace_above_trma(self, min_room_util_pct: float = 36.5) -> List[TimetablesTransactionManagerSolverTraceRecord]:
        """Return SolverTrace records in transaction_manager where room_util_pct_trma >= threshold."""
        return [r for r in self._tmt_trma_solver_registry.values() if r.room_util_pct_trma >= min_room_util_pct]

    def export_solver_trace_snapshot_trma(self) -> str:
        """Serialize SolverTrace transaction_manager registry state as JSON snapshot."""
        tmt_trma_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_trma_stage,
                "room_util_pct": r.room_util_pct_trma,
                "score": r.compute_solver_trace_score_trma(),
            }
            for r in self._tmt_trma_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "transaction_manager", "entity": "SolverTrace", "rows": tmt_trma_solver_rows}, indent=2)
