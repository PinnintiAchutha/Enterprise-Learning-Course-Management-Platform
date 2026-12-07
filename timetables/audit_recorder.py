"""Enterprise LMS Timetables: Cryptographic Audit Recorder.

Domain Code: TMT | Module: timetables.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for CspVariable, RoomCapacity, and ClashEdge.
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

TMT_AUDIT_RECORDER_VERSION = "2.6.5"
TMT_AUDIT_RECORDER_SEED = 405
TMT_AUDIT_RECORDER_STATES = ('UNBOUND', 'ASSIGNED', 'SOLVED', 'PUBLISHED')
TMT_AUDIT_RECORDER_METRICS = ('clash_count', 'room_util_pct', 'backtrack_ops', 'slack_min')


@dataclass
class TimetablesAuditRecorderDescriptor:
    """Typed descriptor for Timetables CspVariable (TMT)."""
    timetables_uid: str = field(default_factory=lambda: f"TMT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CspVariable"
    lifecycle_state: str = "UNBOUND"
    clash_count: float = 0.3
    room_util_pct: float = 1.75
    backtrack_ops: float = 55.0
    slack_min: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["timetables", "tmt", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_tmt(self) -> str:
        """Generate deterministic SHA-256 signature for CspVariable."""
        raw_str = f"{self.timetables_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.clash_count:.4f}|tmt_audit_recorder_405"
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

class TimetablesAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Timetables (TMT)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"tmt_audit_recorder_405_genesis").hexdigest()
        self._timetables_blocks: List[Dict[str, Any]] = []

    def append_csp_variable_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable CspVariable audit block linked to previous SHA-256 digest."""
        prev = self._timetables_blocks[-1]["block_hash"] if self._timetables_blocks else self._genesis
        seq = len(self._timetables_blocks) + 1
        body = {
            "seq": seq,
            "domain": "timetables",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._timetables_blocks.append(body)
        return body

    def verify_room_capacity_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full RoomCapacity ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._timetables_blocks):
            if blk.get("prev_hash") != expected_prev:
                return False, idx
            check_body = {k: v for k, v in blk.items() if k != "block_hash"}
            canonical = json.dumps(check_body, sort_keys=True, separators=(",", ":"))
            recomputed = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if recomputed != blk.get("block_hash"):
                return False, idx
            expected_prev = recomputed
        return True, None

@dataclass
class TimetablesAuditRecorderCspVariableRecord:
    """Cryptographic Audit Recorder record for CspVariable in Timetables (TMT)."""
    csp_variable_id: str
    timetables_aure_stage: str = "UNBOUND"
    clash_count_aure: float = 10.0
    tmt_aure_csp_va_tags: List[str] = field(default_factory=lambda: ["TMT", "aure", "csp_variable"])
    tmt_aure_csp_va_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csp_variable_score_aure(self, weight: float = 1.65) -> float:
        """Evaluate aure weighted clash_count score for CspVariable."""
        tmt_aure_csp_va_raw = (self.clash_count_aure * weight) + 4.0
        tmt_aure_csp_va_clamped = max(6.0, min(155.0, tmt_aure_csp_va_raw))
        return round(tmt_aure_csp_va_clamped, 4)

    def validate_csp_variable_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify CspVariable audit_recorder invariants and clash_count bounds [6.0, 155.0]."""
        tmt_aure_csp_va_issues: List[str] = []
        if not self.csp_variable_id:
            tmt_aure_csp_va_issues.append("TMT-aure-01: missing csp_variable_id")
        if self.clash_count_aure < 6.0 or self.clash_count_aure > 155.0:
            tmt_aure_csp_va_issues.append(f"TMT-aure-01: clash_count={self.clash_count_aure} outside [6.0, 155.0]")
        if self.timetables_aure_stage not in TMT_AUDIT_RECORDER_STATES:
            tmt_aure_csp_va_issues.append(f"TMT-aure-01: invalid stage {self.timetables_aure_stage}")
        return len(tmt_aure_csp_va_issues) == 0, tmt_aure_csp_va_issues


class TimetablesAuditRecorderCspVariableProcessor:
    """Cryptographic Audit Recorder processor for CspVariable within Timetables (TMT)."""

    TMT_CSP_VARIABLE_LIMIT = 155
    TMT_CSP_VARIABLE_FACTOR = 1.65

    def __init__(self):
        self._tmt_aure_csp_va_registry: Dict[str, TimetablesAuditRecorderCspVariableRecord] = {}
        self._tmt_aure_csp_va_audit: List[str] = []

    def upsert_csp_variable_aure(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesAuditRecorderCspVariableRecord:
        """Create or update CspVariable record with clash_count in audit_recorder."""
        tmt_aure_csp_va_rec = TimetablesAuditRecorderCspVariableRecord(
            csp_variable_id=rec_id,
            timetables_aure_stage=stage,
            clash_count_aure=float(value),
        )
        self._tmt_aure_csp_va_registry[rec_id] = tmt_aure_csp_va_rec
        self._tmt_aure_csp_va_audit.append(f"TMT:aure:CspVariable:{rec_id}={value:.2f}")
        return tmt_aure_csp_va_rec

    def audit_csp_variable_drift(self, tmt_aure_csp_va_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CspVariable threshold drift and integrity digest."""
        tmt_aure_csp_va_breaches = [x for x in tmt_aure_csp_va_obs if x < 6.0 or x > 155.0]
        tmt_aure_csp_va_digest_src = f"TMT:aure:CspVariable:{len(tmt_aure_csp_va_obs)}:{len(tmt_aure_csp_va_breaches)}"
        tmt_aure_csp_va_digest = hashlib.sha256(tmt_aure_csp_va_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_aure_csp_va_ratio = round(len(tmt_aure_csp_va_breaches) / float(len(tmt_aure_csp_va_obs)), 4) if tmt_aure_csp_va_obs else 0.0
        return {
            "entity": "CspVariable",
            "total": len(tmt_aure_csp_va_obs),
            "breaches": len(tmt_aure_csp_va_breaches),
            "breach_ratio": tmt_aure_csp_va_ratio,
            "digest": tmt_aure_csp_va_digest,
        }

    def filter_csp_variable_above_aure(self, min_clash_count: float = 6.0) -> List[TimetablesAuditRecorderCspVariableRecord]:
        """Return CspVariable records in audit_recorder where clash_count_aure >= threshold."""
        return [r for r in self._tmt_aure_csp_va_registry.values() if r.clash_count_aure >= min_clash_count]

    def export_csp_variable_snapshot_aure(self) -> str:
        """Serialize CspVariable audit_recorder registry state as JSON snapshot."""
        tmt_aure_csp_va_rows = [
            {
                "id": r.csp_variable_id,
                "stage": r.timetables_aure_stage,
                "clash_count": r.clash_count_aure,
                "score": r.compute_csp_variable_score_aure(),
            }
            for r in self._tmt_aure_csp_va_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "audit_recorder", "entity": "CspVariable", "rows": tmt_aure_csp_va_rows}, indent=2)

@dataclass
class TimetablesAuditRecorderRoomCapacityRecord:
    """Cryptographic Audit Recorder record for RoomCapacity in Timetables (TMT)."""
    room_capacity_id: str
    timetables_aure_stage: str = "ASSIGNED"
    room_util_pct_aure: float = 19.2
    tmt_aure_room_c_tags: List[str] = field(default_factory=lambda: ["TMT", "aure", "room_capacity"])
    tmt_aure_room_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_room_capacity_score_aure(self, weight: float = 1.82) -> float:
        """Evaluate aure weighted room_util_pct score for RoomCapacity."""
        tmt_aure_room_c_raw = (self.room_util_pct_aure * weight) + 2.2
        tmt_aure_room_c_clamped = max(17.0, min(184.0, tmt_aure_room_c_raw))
        return round(tmt_aure_room_c_clamped, 4)

    def validate_room_capacity_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify RoomCapacity audit_recorder invariants and room_util_pct bounds [17.0, 184.0]."""
        tmt_aure_room_c_issues: List[str] = []
        if not self.room_capacity_id:
            tmt_aure_room_c_issues.append("TMT-aure-02: missing room_capacity_id")
        if self.room_util_pct_aure < 17.0 or self.room_util_pct_aure > 184.0:
            tmt_aure_room_c_issues.append(f"TMT-aure-02: room_util_pct={self.room_util_pct_aure} outside [17.0, 184.0]")
        if self.timetables_aure_stage not in TMT_AUDIT_RECORDER_STATES:
            tmt_aure_room_c_issues.append(f"TMT-aure-02: invalid stage {self.timetables_aure_stage}")
        return len(tmt_aure_room_c_issues) == 0, tmt_aure_room_c_issues


class TimetablesAuditRecorderRoomCapacityProcessor:
    """Cryptographic Audit Recorder processor for RoomCapacity within Timetables (TMT)."""

    TMT_ROOM_CAPACITY_LIMIT = 184
    TMT_ROOM_CAPACITY_FACTOR = 1.82

    def __init__(self):
        self._tmt_aure_room_c_registry: Dict[str, TimetablesAuditRecorderRoomCapacityRecord] = {}
        self._tmt_aure_room_c_audit: List[str] = []

    def upsert_room_capacity_aure(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesAuditRecorderRoomCapacityRecord:
        """Create or update RoomCapacity record with room_util_pct in audit_recorder."""
        tmt_aure_room_c_rec = TimetablesAuditRecorderRoomCapacityRecord(
            room_capacity_id=rec_id,
            timetables_aure_stage=stage,
            room_util_pct_aure=float(value),
        )
        self._tmt_aure_room_c_registry[rec_id] = tmt_aure_room_c_rec
        self._tmt_aure_room_c_audit.append(f"TMT:aure:RoomCapacity:{rec_id}={value:.2f}")
        return tmt_aure_room_c_rec

    def entropy_room_capacity_buckets(self, tmt_aure_room_c_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RoomCapacity."""
        if not tmt_aure_room_c_points:
            return {"entity": "RoomCapacity", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        tmt_aure_room_c_lo, tmt_aure_room_c_hi = min(tmt_aure_room_c_points), max(tmt_aure_room_c_points)
        tmt_aure_room_c_span = (tmt_aure_room_c_hi - tmt_aure_room_c_lo) or 1.0
        tmt_aure_room_c_hist = [0] * bins
        for tmt_aure_room_c_p in tmt_aure_room_c_points:
            tmt_aure_room_c_bi = min(bins - 1, int(((tmt_aure_room_c_p - tmt_aure_room_c_lo) / tmt_aure_room_c_span) * bins))
            tmt_aure_room_c_hist[tmt_aure_room_c_bi] += 1
        tmt_aure_room_c_tot = float(len(tmt_aure_room_c_points))
        tmt_aure_room_c_ent = -sum((c / tmt_aure_room_c_tot) * math.log2(c / tmt_aure_room_c_tot) for c in tmt_aure_room_c_hist if c > 0)
        return {
            "entity": "RoomCapacity",
            "bins": tmt_aure_room_c_hist,
            "entropy": round(tmt_aure_room_c_ent, 4),
        }

    def filter_room_capacity_above_aure(self, min_room_util_pct: float = 20.5) -> List[TimetablesAuditRecorderRoomCapacityRecord]:
        """Return RoomCapacity records in audit_recorder where room_util_pct_aure >= threshold."""
        return [r for r in self._tmt_aure_room_c_registry.values() if r.room_util_pct_aure >= min_room_util_pct]

    def export_room_capacity_snapshot_aure(self) -> str:
        """Serialize RoomCapacity audit_recorder registry state as JSON snapshot."""
        tmt_aure_room_c_rows = [
            {
                "id": r.room_capacity_id,
                "stage": r.timetables_aure_stage,
                "room_util_pct": r.room_util_pct_aure,
                "score": r.compute_room_capacity_score_aure(),
            }
            for r in self._tmt_aure_room_c_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "audit_recorder", "entity": "RoomCapacity", "rows": tmt_aure_room_c_rows}, indent=2)

@dataclass
class TimetablesAuditRecorderClashEdgeRecord:
    """Cryptographic Audit Recorder record for ClashEdge in Timetables (TMT)."""
    clash_edge_id: str
    timetables_aure_stage: str = "SOLVED"
    backtrack_ops_aure: float = 3.4
    tmt_aure_clash__tags: List[str] = field(default_factory=lambda: ["TMT", "aure", "clash_edge"])
    tmt_aure_clash__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_clash_edge_score_aure(self, weight: float = 1.14) -> float:
        """Evaluate aure weighted backtrack_ops score for ClashEdge."""
        tmt_aure_clash__raw = (self.backtrack_ops_aure * weight) + 0.4
        tmt_aure_clash__clamped = max(3.0, min(63.0, tmt_aure_clash__raw))
        return round(tmt_aure_clash__clamped, 4)

    def validate_clash_edge_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ClashEdge audit_recorder invariants and backtrack_ops bounds [3.0, 63.0]."""
        tmt_aure_clash__issues: List[str] = []
        if not self.clash_edge_id:
            tmt_aure_clash__issues.append("TMT-aure-03: missing clash_edge_id")
        if self.backtrack_ops_aure < 3.0 or self.backtrack_ops_aure > 63.0:
            tmt_aure_clash__issues.append(f"TMT-aure-03: backtrack_ops={self.backtrack_ops_aure} outside [3.0, 63.0]")
        if self.timetables_aure_stage not in TMT_AUDIT_RECORDER_STATES:
            tmt_aure_clash__issues.append(f"TMT-aure-03: invalid stage {self.timetables_aure_stage}")
        return len(tmt_aure_clash__issues) == 0, tmt_aure_clash__issues


class TimetablesAuditRecorderClashEdgeProcessor:
    """Cryptographic Audit Recorder processor for ClashEdge within Timetables (TMT)."""

    TMT_CLASH_EDGE_LIMIT = 63
    TMT_CLASH_EDGE_FACTOR = 1.14

    def __init__(self):
        self._tmt_aure_clash__registry: Dict[str, TimetablesAuditRecorderClashEdgeRecord] = {}
        self._tmt_aure_clash__audit: List[str] = []

    def upsert_clash_edge_aure(self, rec_id: str, value: float, stage: str = "SOLVED") -> TimetablesAuditRecorderClashEdgeRecord:
        """Create or update ClashEdge record with backtrack_ops in audit_recorder."""
        tmt_aure_clash__rec = TimetablesAuditRecorderClashEdgeRecord(
            clash_edge_id=rec_id,
            timetables_aure_stage=stage,
            backtrack_ops_aure=float(value),
        )
        self._tmt_aure_clash__registry[rec_id] = tmt_aure_clash__rec
        self._tmt_aure_clash__audit.append(f"TMT:aure:ClashEdge:{rec_id}={value:.2f}")
        return tmt_aure_clash__rec

    def evaluate_clash_edge_cohort(self, tmt_aure_clash__samples: List[float]) -> Dict[str, Any]:
        """Compute ClashEdge cohort dispersion and z-score outlier count."""
        if not tmt_aure_clash__samples:
            return {"entity": "ClashEdge", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        tmt_aure_clash__scaled = [round((v * self.TMT_CLASH_EDGE_FACTOR) + 0.4, 4) for v in tmt_aure_clash__samples]
        tmt_aure_clash__n = len(tmt_aure_clash__scaled)
        tmt_aure_clash__mean = sum(tmt_aure_clash__scaled) / float(tmt_aure_clash__n)
        tmt_aure_clash__var = sum((x - tmt_aure_clash__mean) ** 2 for x in tmt_aure_clash__scaled) / float(tmt_aure_clash__n)
        tmt_aure_clash__std = math.sqrt(tmt_aure_clash__var) or 1e-6
        tmt_aure_clash__outliers = sum(1 for x in tmt_aure_clash__scaled if abs(x - tmt_aure_clash__mean) > 2.0 * tmt_aure_clash__std)
        return {
            "entity": "ClashEdge",
            "metric": "backtrack_ops",
            "count": tmt_aure_clash__n,
            "mean": round(tmt_aure_clash__mean, 4),
            "std_dev": round(tmt_aure_clash__std, 4),
            "outliers": tmt_aure_clash__outliers,
        }

    def filter_clash_edge_above_aure(self, min_backtrack_ops: float = 10.0) -> List[TimetablesAuditRecorderClashEdgeRecord]:
        """Return ClashEdge records in audit_recorder where backtrack_ops_aure >= threshold."""
        return [r for r in self._tmt_aure_clash__registry.values() if r.backtrack_ops_aure >= min_backtrack_ops]

    def export_clash_edge_snapshot_aure(self) -> str:
        """Serialize ClashEdge audit_recorder registry state as JSON snapshot."""
        tmt_aure_clash__rows = [
            {
                "id": r.clash_edge_id,
                "stage": r.timetables_aure_stage,
                "backtrack_ops": r.backtrack_ops_aure,
                "score": r.compute_clash_edge_score_aure(),
            }
            for r in self._tmt_aure_clash__registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "audit_recorder", "entity": "ClashEdge", "rows": tmt_aure_clash__rows}, indent=2)

@dataclass
class TimetablesAuditRecorderTimeSlotGridRecord:
    """Cryptographic Audit Recorder record for TimeSlotGrid in Timetables (TMT)."""
    time_slot_grid_id: str
    timetables_aure_stage: str = "PUBLISHED"
    slack_min_aure: float = 17.3
    tmt_aure_time_s_tags: List[str] = field(default_factory=lambda: ["TMT", "aure", "time_slot_grid"])
    tmt_aure_time_s_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_time_slot_grid_score_aure(self, weight: float = 1.31) -> float:
        """Evaluate aure weighted slack_min score for TimeSlotGrid."""
        tmt_aure_time_s_raw = (self.slack_min_aure * weight) + 3.3
        tmt_aure_time_s_clamped = max(14.0, min(92.0, tmt_aure_time_s_raw))
        return round(tmt_aure_time_s_clamped, 4)

    def validate_time_slot_grid_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify TimeSlotGrid audit_recorder invariants and slack_min bounds [14.0, 92.0]."""
        tmt_aure_time_s_issues: List[str] = []
        if not self.time_slot_grid_id:
            tmt_aure_time_s_issues.append("TMT-aure-04: missing time_slot_grid_id")
        if self.slack_min_aure < 14.0 or self.slack_min_aure > 92.0:
            tmt_aure_time_s_issues.append(f"TMT-aure-04: slack_min={self.slack_min_aure} outside [14.0, 92.0]")
        if self.timetables_aure_stage not in TMT_AUDIT_RECORDER_STATES:
            tmt_aure_time_s_issues.append(f"TMT-aure-04: invalid stage {self.timetables_aure_stage}")
        return len(tmt_aure_time_s_issues) == 0, tmt_aure_time_s_issues


class TimetablesAuditRecorderTimeSlotGridProcessor:
    """Cryptographic Audit Recorder processor for TimeSlotGrid within Timetables (TMT)."""

    TMT_TIME_SLOT_GRID_LIMIT = 92
    TMT_TIME_SLOT_GRID_FACTOR = 1.31

    def __init__(self):
        self._tmt_aure_time_s_registry: Dict[str, TimetablesAuditRecorderTimeSlotGridRecord] = {}
        self._tmt_aure_time_s_audit: List[str] = []

    def upsert_time_slot_grid_aure(self, rec_id: str, value: float, stage: str = "PUBLISHED") -> TimetablesAuditRecorderTimeSlotGridRecord:
        """Create or update TimeSlotGrid record with slack_min in audit_recorder."""
        tmt_aure_time_s_rec = TimetablesAuditRecorderTimeSlotGridRecord(
            time_slot_grid_id=rec_id,
            timetables_aure_stage=stage,
            slack_min_aure=float(value),
        )
        self._tmt_aure_time_s_registry[rec_id] = tmt_aure_time_s_rec
        self._tmt_aure_time_s_audit.append(f"TMT:aure:TimeSlotGrid:{rec_id}={value:.2f}")
        return tmt_aure_time_s_rec

    def smooth_time_slot_grid_series(self, tmt_aure_time_s_series: List[float], alpha: float = 0.63) -> Dict[str, Any]:
        """Apply exponential smoothing over TimeSlotGrid slack_min time series."""
        if not tmt_aure_time_s_series:
            return {"entity": "TimeSlotGrid", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        tmt_aure_time_s_ema = tmt_aure_time_s_series[0] * self.TMT_TIME_SLOT_GRID_FACTOR
        tmt_aure_time_s_prev = tmt_aure_time_s_ema
        for tmt_aure_time_s_pt in tmt_aure_time_s_series[1:]:
            tmt_aure_time_s_prev = tmt_aure_time_s_ema
            tmt_aure_time_s_adj = (tmt_aure_time_s_pt * self.TMT_TIME_SLOT_GRID_FACTOR) + 3.3
            tmt_aure_time_s_ema = (alpha * tmt_aure_time_s_adj) + ((1.0 - alpha) * tmt_aure_time_s_ema)
        return {
            "entity": "TimeSlotGrid",
            "metric": "slack_min",
            "ema": round(tmt_aure_time_s_ema, 4),
            "slope": round(tmt_aure_time_s_ema - tmt_aure_time_s_prev, 4),
        }

    def filter_time_slot_grid_above_aure(self, min_slack_min: float = 24.5) -> List[TimetablesAuditRecorderTimeSlotGridRecord]:
        """Return TimeSlotGrid records in audit_recorder where slack_min_aure >= threshold."""
        return [r for r in self._tmt_aure_time_s_registry.values() if r.slack_min_aure >= min_slack_min]

    def export_time_slot_grid_snapshot_aure(self) -> str:
        """Serialize TimeSlotGrid audit_recorder registry state as JSON snapshot."""
        tmt_aure_time_s_rows = [
            {
                "id": r.time_slot_grid_id,
                "stage": r.timetables_aure_stage,
                "slack_min": r.slack_min_aure,
                "score": r.compute_time_slot_grid_score_aure(),
            }
            for r in self._tmt_aure_time_s_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "audit_recorder", "entity": "TimeSlotGrid", "rows": tmt_aure_time_s_rows}, indent=2)

@dataclass
class TimetablesAuditRecorderExamBlockRecord:
    """Cryptographic Audit Recorder record for ExamBlock in Timetables (TMT)."""
    exam_block_id: str
    timetables_aure_stage: str = "UNBOUND"
    clash_count_aure: float = 26.5
    tmt_aure_exam_b_tags: List[str] = field(default_factory=lambda: ["TMT", "aure", "exam_block"])
    tmt_aure_exam_b_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_exam_block_score_aure(self, weight: float = 1.48) -> float:
        """Evaluate aure weighted clash_count score for ExamBlock."""
        tmt_aure_exam_b_raw = (self.clash_count_aure * weight) + 1.5
        tmt_aure_exam_b_clamped = max(25.0, min(121.0, tmt_aure_exam_b_raw))
        return round(tmt_aure_exam_b_clamped, 4)

    def validate_exam_block_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ExamBlock audit_recorder invariants and clash_count bounds [25.0, 121.0]."""
        tmt_aure_exam_b_issues: List[str] = []
        if not self.exam_block_id:
            tmt_aure_exam_b_issues.append("TMT-aure-05: missing exam_block_id")
        if self.clash_count_aure < 25.0 or self.clash_count_aure > 121.0:
            tmt_aure_exam_b_issues.append(f"TMT-aure-05: clash_count={self.clash_count_aure} outside [25.0, 121.0]")
        if self.timetables_aure_stage not in TMT_AUDIT_RECORDER_STATES:
            tmt_aure_exam_b_issues.append(f"TMT-aure-05: invalid stage {self.timetables_aure_stage}")
        return len(tmt_aure_exam_b_issues) == 0, tmt_aure_exam_b_issues


class TimetablesAuditRecorderExamBlockProcessor:
    """Cryptographic Audit Recorder processor for ExamBlock within Timetables (TMT)."""

    TMT_EXAM_BLOCK_LIMIT = 121
    TMT_EXAM_BLOCK_FACTOR = 1.48

    def __init__(self):
        self._tmt_aure_exam_b_registry: Dict[str, TimetablesAuditRecorderExamBlockRecord] = {}
        self._tmt_aure_exam_b_audit: List[str] = []

    def upsert_exam_block_aure(self, rec_id: str, value: float, stage: str = "UNBOUND") -> TimetablesAuditRecorderExamBlockRecord:
        """Create or update ExamBlock record with clash_count in audit_recorder."""
        tmt_aure_exam_b_rec = TimetablesAuditRecorderExamBlockRecord(
            exam_block_id=rec_id,
            timetables_aure_stage=stage,
            clash_count_aure=float(value),
        )
        self._tmt_aure_exam_b_registry[rec_id] = tmt_aure_exam_b_rec
        self._tmt_aure_exam_b_audit.append(f"TMT:aure:ExamBlock:{rec_id}={value:.2f}")
        return tmt_aure_exam_b_rec

    def quantiles_exam_block_band(self, tmt_aure_exam_b_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExamBlock clash_count."""
        if not tmt_aure_exam_b_values:
            return {"entity": "ExamBlock", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        tmt_aure_exam_b_sorted = sorted(round(v * self.TMT_EXAM_BLOCK_FACTOR + 1.5, 4) for v in tmt_aure_exam_b_values)
        tmt_aure_exam_b_k = len(tmt_aure_exam_b_sorted) - 1
        tmt_aure_exam_b_p25 = tmt_aure_exam_b_sorted[int(0.25 * tmt_aure_exam_b_k)]
        tmt_aure_exam_b_p50 = tmt_aure_exam_b_sorted[int(0.50 * tmt_aure_exam_b_k)]
        tmt_aure_exam_b_p90 = tmt_aure_exam_b_sorted[int(0.90 * tmt_aure_exam_b_k)]
        return {
            "entity": "ExamBlock",
            "metric": "clash_count",
            "p25": tmt_aure_exam_b_p25,
            "p50": tmt_aure_exam_b_p50,
            "p90": tmt_aure_exam_b_p90,
        }

    def filter_exam_block_above_aure(self, min_clash_count: float = 39.0) -> List[TimetablesAuditRecorderExamBlockRecord]:
        """Return ExamBlock records in audit_recorder where clash_count_aure >= threshold."""
        return [r for r in self._tmt_aure_exam_b_registry.values() if r.clash_count_aure >= min_clash_count]

    def export_exam_block_snapshot_aure(self) -> str:
        """Serialize ExamBlock audit_recorder registry state as JSON snapshot."""
        tmt_aure_exam_b_rows = [
            {
                "id": r.exam_block_id,
                "stage": r.timetables_aure_stage,
                "clash_count": r.clash_count_aure,
                "score": r.compute_exam_block_score_aure(),
            }
            for r in self._tmt_aure_exam_b_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "audit_recorder", "entity": "ExamBlock", "rows": tmt_aure_exam_b_rows}, indent=2)

@dataclass
class TimetablesAuditRecorderSolverTraceRecord:
    """Cryptographic Audit Recorder record for SolverTrace in Timetables (TMT)."""
    solver_trace_id: str
    timetables_aure_stage: str = "ASSIGNED"
    room_util_pct_aure: float = 15.4
    tmt_aure_solver_tags: List[str] = field(default_factory=lambda: ["TMT", "aure", "solver_trace"])
    tmt_aure_solver_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_solver_trace_score_aure(self, weight: float = 1.65) -> float:
        """Evaluate aure weighted room_util_pct score for SolverTrace."""
        tmt_aure_solver_raw = (self.room_util_pct_aure * weight) + 4.4
        tmt_aure_solver_clamped = max(11.0, min(150.0, tmt_aure_solver_raw))
        return round(tmt_aure_solver_clamped, 4)

    def validate_solver_trace_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SolverTrace audit_recorder invariants and room_util_pct bounds [11.0, 150.0]."""
        tmt_aure_solver_issues: List[str] = []
        if not self.solver_trace_id:
            tmt_aure_solver_issues.append("TMT-aure-06: missing solver_trace_id")
        if self.room_util_pct_aure < 11.0 or self.room_util_pct_aure > 150.0:
            tmt_aure_solver_issues.append(f"TMT-aure-06: room_util_pct={self.room_util_pct_aure} outside [11.0, 150.0]")
        if self.timetables_aure_stage not in TMT_AUDIT_RECORDER_STATES:
            tmt_aure_solver_issues.append(f"TMT-aure-06: invalid stage {self.timetables_aure_stage}")
        return len(tmt_aure_solver_issues) == 0, tmt_aure_solver_issues


class TimetablesAuditRecorderSolverTraceProcessor:
    """Cryptographic Audit Recorder processor for SolverTrace within Timetables (TMT)."""

    TMT_SOLVER_TRACE_LIMIT = 150
    TMT_SOLVER_TRACE_FACTOR = 1.65

    def __init__(self):
        self._tmt_aure_solver_registry: Dict[str, TimetablesAuditRecorderSolverTraceRecord] = {}
        self._tmt_aure_solver_audit: List[str] = []

    def upsert_solver_trace_aure(self, rec_id: str, value: float, stage: str = "ASSIGNED") -> TimetablesAuditRecorderSolverTraceRecord:
        """Create or update SolverTrace record with room_util_pct in audit_recorder."""
        tmt_aure_solver_rec = TimetablesAuditRecorderSolverTraceRecord(
            solver_trace_id=rec_id,
            timetables_aure_stage=stage,
            room_util_pct_aure=float(value),
        )
        self._tmt_aure_solver_registry[rec_id] = tmt_aure_solver_rec
        self._tmt_aure_solver_audit.append(f"TMT:aure:SolverTrace:{rec_id}={value:.2f}")
        return tmt_aure_solver_rec

    def audit_solver_trace_drift(self, tmt_aure_solver_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SolverTrace threshold drift and integrity digest."""
        tmt_aure_solver_breaches = [x for x in tmt_aure_solver_obs if x < 11.0 or x > 150.0]
        tmt_aure_solver_digest_src = f"TMT:aure:SolverTrace:{len(tmt_aure_solver_obs)}:{len(tmt_aure_solver_breaches)}"
        tmt_aure_solver_digest = hashlib.sha256(tmt_aure_solver_digest_src.encode("utf-8")).hexdigest()[:16]
        tmt_aure_solver_ratio = round(len(tmt_aure_solver_breaches) / float(len(tmt_aure_solver_obs)), 4) if tmt_aure_solver_obs else 0.0
        return {
            "entity": "SolverTrace",
            "total": len(tmt_aure_solver_obs),
            "breaches": len(tmt_aure_solver_breaches),
            "breach_ratio": tmt_aure_solver_ratio,
            "digest": tmt_aure_solver_digest,
        }

    def filter_solver_trace_above_aure(self, min_room_util_pct: float = 28.5) -> List[TimetablesAuditRecorderSolverTraceRecord]:
        """Return SolverTrace records in audit_recorder where room_util_pct_aure >= threshold."""
        return [r for r in self._tmt_aure_solver_registry.values() if r.room_util_pct_aure >= min_room_util_pct]

    def export_solver_trace_snapshot_aure(self) -> str:
        """Serialize SolverTrace audit_recorder registry state as JSON snapshot."""
        tmt_aure_solver_rows = [
            {
                "id": r.solver_trace_id,
                "stage": r.timetables_aure_stage,
                "room_util_pct": r.room_util_pct_aure,
                "score": r.compute_solver_trace_score_aure(),
            }
            for r in self._tmt_aure_solver_registry.values()
        ]
        return json.dumps({"domain": "timetables", "module": "audit_recorder", "entity": "SolverTrace", "rows": tmt_aure_solver_rows}, indent=2)
