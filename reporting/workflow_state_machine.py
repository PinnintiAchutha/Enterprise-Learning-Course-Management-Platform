"""Enterprise LMS Reporting: Finite State Machine Engine.

Domain Code: RPT | Module: reporting.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_WORKFLOW_STATE_MACHINE_VERSION = "2.6.3"
RPT_WORKFLOW_STATE_MACHINE_SEED = 393
RPT_WORKFLOW_STATE_MACHINE_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_WORKFLOW_STATE_MACHINE_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingWorkflowStateMachineDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.68
    chunk_kb: float = 1.15
    compress_ratio: float = 43.0
    flush_ms: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_workflow_state_machine_393"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_rpt_map(self) -> Dict[str, Any]:
        """Convert CsvStreamer descriptor to canonical dictionary."""
        return {
            "reporting_uid": self.reporting_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "rows_per_sec": self.rows_per_sec,
            "chunk_kb": self.chunk_kb,
            "compress_ratio": self.compress_ratio,
            "flush_ms": self.flush_ms,
            "signature": self.signature_rpt(),
        }

class ReportingWorkflowStateMachineMachine:
    """Deterministic finite state machine for Reporting (RPT)."""

    TRANSITIONS_RPT: Dict[str, Set[str]] = {
        "PREPARING": {"STREAMING", "READY"},
        "STREAMING": {"FLUSHED", "READY"},
        "FLUSHED": {"READY", "STREAMING"},
        "READY": set(),
    }

    def __init__(self):
        self._reporting_states: Dict[str, str] = {}
        self._reporting_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_csv_streamer_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_jsonl_chunk(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for JsonlChunk to target_state."""
        current = self._reporting_states.get(entity_id, "PREPARING")
        allowed = self.TRANSITIONS_RPT.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed reporting transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked reporting transition {current} -> {target_state}"
        self._reporting_states[entity_id] = target_state
        self._reporting_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class ReportingWorkflowStateMachineCsvStreamerRecord:
    """Finite State Machine Engine record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_wostma_stage: str = "PREPARING"
    rows_per_sec_wostma: float = 19.4
    rpt_wostma_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "wostma", "csv_streamer"])
    rpt_wostma_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_wostma(self, weight: float = 1.53) -> float:
        """Evaluate wostma weighted rows_per_sec score for CsvStreamer."""
        rpt_wostma_csv_st_raw = (self.rows_per_sec_wostma * weight) + 0.4
        rpt_wostma_csv_st_clamped = max(19.0, min(143.0, rpt_wostma_csv_st_raw))
        return round(rpt_wostma_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer workflow_state_machine invariants and rows_per_sec bounds [19.0, 143.0]."""
        rpt_wostma_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_wostma_csv_st_issues.append("RPT-wostma-01: missing csv_streamer_id")
        if self.rows_per_sec_wostma < 19.0 or self.rows_per_sec_wostma > 143.0:
            rpt_wostma_csv_st_issues.append(f"RPT-wostma-01: rows_per_sec={self.rows_per_sec_wostma} outside [19.0, 143.0]")
        if self.reporting_wostma_stage not in RPT_WORKFLOW_STATE_MACHINE_STATES:
            rpt_wostma_csv_st_issues.append(f"RPT-wostma-01: invalid stage {self.reporting_wostma_stage}")
        return len(rpt_wostma_csv_st_issues) == 0, rpt_wostma_csv_st_issues


class ReportingWorkflowStateMachineCsvStreamerProcessor:
    """Finite State Machine Engine processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 143
    RPT_CSV_STREAMER_FACTOR = 1.53

    def __init__(self):
        self._rpt_wostma_csv_st_registry: Dict[str, ReportingWorkflowStateMachineCsvStreamerRecord] = {}
        self._rpt_wostma_csv_st_audit: List[str] = []

    def upsert_csv_streamer_wostma(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingWorkflowStateMachineCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in workflow_state_machine."""
        rpt_wostma_csv_st_rec = ReportingWorkflowStateMachineCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_wostma_stage=stage,
            rows_per_sec_wostma=float(value),
        )
        self._rpt_wostma_csv_st_registry[rec_id] = rpt_wostma_csv_st_rec
        self._rpt_wostma_csv_st_audit.append(f"RPT:wostma:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_wostma_csv_st_rec

    def smooth_csv_streamer_series(self, rpt_wostma_csv_st_series: List[float], alpha: float = 0.48) -> Dict[str, Any]:
        """Apply exponential smoothing over CsvStreamer rows_per_sec time series."""
        if not rpt_wostma_csv_st_series:
            return {"entity": "CsvStreamer", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        rpt_wostma_csv_st_ema = rpt_wostma_csv_st_series[0] * self.RPT_CSV_STREAMER_FACTOR
        rpt_wostma_csv_st_prev = rpt_wostma_csv_st_ema
        for rpt_wostma_csv_st_pt in rpt_wostma_csv_st_series[1:]:
            rpt_wostma_csv_st_prev = rpt_wostma_csv_st_ema
            rpt_wostma_csv_st_adj = (rpt_wostma_csv_st_pt * self.RPT_CSV_STREAMER_FACTOR) + 0.4
            rpt_wostma_csv_st_ema = (alpha * rpt_wostma_csv_st_adj) + ((1.0 - alpha) * rpt_wostma_csv_st_ema)
        return {
            "entity": "CsvStreamer",
            "metric": "rows_per_sec",
            "ema": round(rpt_wostma_csv_st_ema, 4),
            "slope": round(rpt_wostma_csv_st_ema - rpt_wostma_csv_st_prev, 4),
        }

    def filter_csv_streamer_above_wostma(self, min_rows_per_sec: float = 19.0) -> List[ReportingWorkflowStateMachineCsvStreamerRecord]:
        """Return CsvStreamer records in workflow_state_machine where rows_per_sec_wostma >= threshold."""
        return [r for r in self._rpt_wostma_csv_st_registry.values() if r.rows_per_sec_wostma >= min_rows_per_sec]

    def export_csv_streamer_snapshot_wostma(self) -> str:
        """Serialize CsvStreamer workflow_state_machine registry state as JSON snapshot."""
        rpt_wostma_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_wostma_stage,
                "rows_per_sec": r.rows_per_sec_wostma,
                "score": r.compute_csv_streamer_score_wostma(),
            }
            for r in self._rpt_wostma_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "workflow_state_machine", "entity": "CsvStreamer", "rows": rpt_wostma_csv_st_rows}, indent=2)

@dataclass
class ReportingWorkflowStateMachineJsonlChunkRecord:
    """Finite State Machine Engine record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_wostma_stage: str = "STREAMING"
    chunk_kb_wostma: float = 7.1
    rpt_wostma_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "wostma", "jsonl_chunk"])
    rpt_wostma_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_wostma(self, weight: float = 1.7) -> float:
        """Evaluate wostma weighted chunk_kb score for JsonlChunk."""
        rpt_wostma_jsonl__raw = (self.chunk_kb_wostma * weight) + 2.1
        rpt_wostma_jsonl__clamped = max(5.0, min(172.0, rpt_wostma_jsonl__raw))
        return round(rpt_wostma_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk workflow_state_machine invariants and chunk_kb bounds [5.0, 172.0]."""
        rpt_wostma_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_wostma_jsonl__issues.append("RPT-wostma-02: missing jsonl_chunk_id")
        if self.chunk_kb_wostma < 5.0 or self.chunk_kb_wostma > 172.0:
            rpt_wostma_jsonl__issues.append(f"RPT-wostma-02: chunk_kb={self.chunk_kb_wostma} outside [5.0, 172.0]")
        if self.reporting_wostma_stage not in RPT_WORKFLOW_STATE_MACHINE_STATES:
            rpt_wostma_jsonl__issues.append(f"RPT-wostma-02: invalid stage {self.reporting_wostma_stage}")
        return len(rpt_wostma_jsonl__issues) == 0, rpt_wostma_jsonl__issues


class ReportingWorkflowStateMachineJsonlChunkProcessor:
    """Finite State Machine Engine processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 172
    RPT_JSONL_CHUNK_FACTOR = 1.7

    def __init__(self):
        self._rpt_wostma_jsonl__registry: Dict[str, ReportingWorkflowStateMachineJsonlChunkRecord] = {}
        self._rpt_wostma_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_wostma(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingWorkflowStateMachineJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in workflow_state_machine."""
        rpt_wostma_jsonl__rec = ReportingWorkflowStateMachineJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_wostma_stage=stage,
            chunk_kb_wostma=float(value),
        )
        self._rpt_wostma_jsonl__registry[rec_id] = rpt_wostma_jsonl__rec
        self._rpt_wostma_jsonl__audit.append(f"RPT:wostma:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_wostma_jsonl__rec

    def quantiles_jsonl_chunk_band(self, rpt_wostma_jsonl__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for JsonlChunk chunk_kb."""
        if not rpt_wostma_jsonl__values:
            return {"entity": "JsonlChunk", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_wostma_jsonl__sorted = sorted(round(v * self.RPT_JSONL_CHUNK_FACTOR + 2.1, 4) for v in rpt_wostma_jsonl__values)
        rpt_wostma_jsonl__k = len(rpt_wostma_jsonl__sorted) - 1
        rpt_wostma_jsonl__p25 = rpt_wostma_jsonl__sorted[int(0.25 * rpt_wostma_jsonl__k)]
        rpt_wostma_jsonl__p50 = rpt_wostma_jsonl__sorted[int(0.50 * rpt_wostma_jsonl__k)]
        rpt_wostma_jsonl__p90 = rpt_wostma_jsonl__sorted[int(0.90 * rpt_wostma_jsonl__k)]
        return {
            "entity": "JsonlChunk",
            "metric": "chunk_kb",
            "p25": rpt_wostma_jsonl__p25,
            "p50": rpt_wostma_jsonl__p50,
            "p90": rpt_wostma_jsonl__p90,
        }

    def filter_jsonl_chunk_above_wostma(self, min_chunk_kb: float = 8.5) -> List[ReportingWorkflowStateMachineJsonlChunkRecord]:
        """Return JsonlChunk records in workflow_state_machine where chunk_kb_wostma >= threshold."""
        return [r for r in self._rpt_wostma_jsonl__registry.values() if r.chunk_kb_wostma >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_wostma(self) -> str:
        """Serialize JsonlChunk workflow_state_machine registry state as JSON snapshot."""
        rpt_wostma_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_wostma_stage,
                "chunk_kb": r.chunk_kb_wostma,
                "score": r.compute_jsonl_chunk_score_wostma(),
            }
            for r in self._rpt_wostma_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "workflow_state_machine", "entity": "JsonlChunk", "rows": rpt_wostma_jsonl__rows}, indent=2)

@dataclass
class ReportingWorkflowStateMachineSchemaHeaderRecord:
    """Finite State Machine Engine record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_wostma_stage: str = "FLUSHED"
    compress_ratio_wostma: float = 19.8
    rpt_wostma_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "wostma", "schema_header"])
    rpt_wostma_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_wostma(self, weight: float = 1.02) -> float:
        """Evaluate wostma weighted compress_ratio score for SchemaHeader."""
        rpt_wostma_schema_raw = (self.compress_ratio_wostma * weight) + 3.8
        rpt_wostma_schema_clamped = max(16.0, min(51.0, rpt_wostma_schema_raw))
        return round(rpt_wostma_schema_clamped, 4)

    def validate_schema_header_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader workflow_state_machine invariants and compress_ratio bounds [16.0, 51.0]."""
        rpt_wostma_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_wostma_schema_issues.append("RPT-wostma-03: missing schema_header_id")
        if self.compress_ratio_wostma < 16.0 or self.compress_ratio_wostma > 51.0:
            rpt_wostma_schema_issues.append(f"RPT-wostma-03: compress_ratio={self.compress_ratio_wostma} outside [16.0, 51.0]")
        if self.reporting_wostma_stage not in RPT_WORKFLOW_STATE_MACHINE_STATES:
            rpt_wostma_schema_issues.append(f"RPT-wostma-03: invalid stage {self.reporting_wostma_stage}")
        return len(rpt_wostma_schema_issues) == 0, rpt_wostma_schema_issues


class ReportingWorkflowStateMachineSchemaHeaderProcessor:
    """Finite State Machine Engine processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 51
    RPT_SCHEMA_HEADER_FACTOR = 1.02

    def __init__(self):
        self._rpt_wostma_schema_registry: Dict[str, ReportingWorkflowStateMachineSchemaHeaderRecord] = {}
        self._rpt_wostma_schema_audit: List[str] = []

    def upsert_schema_header_wostma(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingWorkflowStateMachineSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in workflow_state_machine."""
        rpt_wostma_schema_rec = ReportingWorkflowStateMachineSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_wostma_stage=stage,
            compress_ratio_wostma=float(value),
        )
        self._rpt_wostma_schema_registry[rec_id] = rpt_wostma_schema_rec
        self._rpt_wostma_schema_audit.append(f"RPT:wostma:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_wostma_schema_rec

    def audit_schema_header_drift(self, rpt_wostma_schema_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SchemaHeader threshold drift and integrity digest."""
        rpt_wostma_schema_breaches = [x for x in rpt_wostma_schema_obs if x < 16.0 or x > 51.0]
        rpt_wostma_schema_digest_src = f"RPT:wostma:SchemaHeader:{len(rpt_wostma_schema_obs)}:{len(rpt_wostma_schema_breaches)}"
        rpt_wostma_schema_digest = hashlib.sha256(rpt_wostma_schema_digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_wostma_schema_ratio = round(len(rpt_wostma_schema_breaches) / float(len(rpt_wostma_schema_obs)), 4) if rpt_wostma_schema_obs else 0.0
        return {
            "entity": "SchemaHeader",
            "total": len(rpt_wostma_schema_obs),
            "breaches": len(rpt_wostma_schema_breaches),
            "breach_ratio": rpt_wostma_schema_ratio,
            "digest": rpt_wostma_schema_digest,
        }

    def filter_schema_header_above_wostma(self, min_compress_ratio: float = 23.0) -> List[ReportingWorkflowStateMachineSchemaHeaderRecord]:
        """Return SchemaHeader records in workflow_state_machine where compress_ratio_wostma >= threshold."""
        return [r for r in self._rpt_wostma_schema_registry.values() if r.compress_ratio_wostma >= min_compress_ratio]

    def export_schema_header_snapshot_wostma(self) -> str:
        """Serialize SchemaHeader workflow_state_machine registry state as JSON snapshot."""
        rpt_wostma_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_wostma_stage,
                "compress_ratio": r.compress_ratio_wostma,
                "score": r.compute_schema_header_score_wostma(),
            }
            for r in self._rpt_wostma_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "workflow_state_machine", "entity": "SchemaHeader", "rows": rpt_wostma_schema_rows}, indent=2)

@dataclass
class ReportingWorkflowStateMachineExportCursorRecord:
    """Finite State Machine Engine record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_wostma_stage: str = "READY"
    flush_ms_wostma: float = 2.8
    rpt_wostma_export_tags: List[str] = field(default_factory=lambda: ["RPT", "wostma", "export_cursor"])
    rpt_wostma_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_wostma(self, weight: float = 1.19) -> float:
        """Evaluate wostma weighted flush_ms score for ExportCursor."""
        rpt_wostma_export_raw = (self.flush_ms_wostma * weight) + 0.8
        rpt_wostma_export_clamped = max(2.0, min(80.0, rpt_wostma_export_raw))
        return round(rpt_wostma_export_clamped, 4)

    def validate_export_cursor_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor workflow_state_machine invariants and flush_ms bounds [2.0, 80.0]."""
        rpt_wostma_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_wostma_export_issues.append("RPT-wostma-04: missing export_cursor_id")
        if self.flush_ms_wostma < 2.0 or self.flush_ms_wostma > 80.0:
            rpt_wostma_export_issues.append(f"RPT-wostma-04: flush_ms={self.flush_ms_wostma} outside [2.0, 80.0]")
        if self.reporting_wostma_stage not in RPT_WORKFLOW_STATE_MACHINE_STATES:
            rpt_wostma_export_issues.append(f"RPT-wostma-04: invalid stage {self.reporting_wostma_stage}")
        return len(rpt_wostma_export_issues) == 0, rpt_wostma_export_issues


class ReportingWorkflowStateMachineExportCursorProcessor:
    """Finite State Machine Engine processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 80
    RPT_EXPORT_CURSOR_FACTOR = 1.19

    def __init__(self):
        self._rpt_wostma_export_registry: Dict[str, ReportingWorkflowStateMachineExportCursorRecord] = {}
        self._rpt_wostma_export_audit: List[str] = []

    def upsert_export_cursor_wostma(self, rec_id: str, value: float, stage: str = "READY") -> ReportingWorkflowStateMachineExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in workflow_state_machine."""
        rpt_wostma_export_rec = ReportingWorkflowStateMachineExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_wostma_stage=stage,
            flush_ms_wostma=float(value),
        )
        self._rpt_wostma_export_registry[rec_id] = rpt_wostma_export_rec
        self._rpt_wostma_export_audit.append(f"RPT:wostma:ExportCursor:{rec_id}={value:.2f}")
        return rpt_wostma_export_rec

    def entropy_export_cursor_buckets(self, rpt_wostma_export_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for ExportCursor."""
        if not rpt_wostma_export_points:
            return {"entity": "ExportCursor", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        rpt_wostma_export_lo, rpt_wostma_export_hi = min(rpt_wostma_export_points), max(rpt_wostma_export_points)
        rpt_wostma_export_span = (rpt_wostma_export_hi - rpt_wostma_export_lo) or 1.0
        rpt_wostma_export_hist = [0] * bins
        for rpt_wostma_export_p in rpt_wostma_export_points:
            rpt_wostma_export_bi = min(bins - 1, int(((rpt_wostma_export_p - rpt_wostma_export_lo) / rpt_wostma_export_span) * bins))
            rpt_wostma_export_hist[rpt_wostma_export_bi] += 1
        rpt_wostma_export_tot = float(len(rpt_wostma_export_points))
        rpt_wostma_export_ent = -sum((c / rpt_wostma_export_tot) * math.log2(c / rpt_wostma_export_tot) for c in rpt_wostma_export_hist if c > 0)
        return {
            "entity": "ExportCursor",
            "bins": rpt_wostma_export_hist,
            "entropy": round(rpt_wostma_export_ent, 4),
        }

    def filter_export_cursor_above_wostma(self, min_flush_ms: float = 12.5) -> List[ReportingWorkflowStateMachineExportCursorRecord]:
        """Return ExportCursor records in workflow_state_machine where flush_ms_wostma >= threshold."""
        return [r for r in self._rpt_wostma_export_registry.values() if r.flush_ms_wostma >= min_flush_ms]

    def export_export_cursor_snapshot_wostma(self) -> str:
        """Serialize ExportCursor workflow_state_machine registry state as JSON snapshot."""
        rpt_wostma_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_wostma_stage,
                "flush_ms": r.flush_ms_wostma,
                "score": r.compute_export_cursor_score_wostma(),
            }
            for r in self._rpt_wostma_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "workflow_state_machine", "entity": "ExportCursor", "rows": rpt_wostma_export_rows}, indent=2)

@dataclass
class ReportingWorkflowStateMachinePivotBucketRecord:
    """Finite State Machine Engine record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_wostma_stage: str = "PREPARING"
    rows_per_sec_wostma: float = 15.5
    rpt_wostma_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "wostma", "pivot_bucket"])
    rpt_wostma_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_wostma(self, weight: float = 1.36) -> float:
        """Evaluate wostma weighted rows_per_sec score for PivotBucket."""
        rpt_wostma_pivot__raw = (self.rows_per_sec_wostma * weight) + 2.5
        rpt_wostma_pivot__clamped = max(13.0, min(109.0, rpt_wostma_pivot__raw))
        return round(rpt_wostma_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket workflow_state_machine invariants and rows_per_sec bounds [13.0, 109.0]."""
        rpt_wostma_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_wostma_pivot__issues.append("RPT-wostma-05: missing pivot_bucket_id")
        if self.rows_per_sec_wostma < 13.0 or self.rows_per_sec_wostma > 109.0:
            rpt_wostma_pivot__issues.append(f"RPT-wostma-05: rows_per_sec={self.rows_per_sec_wostma} outside [13.0, 109.0]")
        if self.reporting_wostma_stage not in RPT_WORKFLOW_STATE_MACHINE_STATES:
            rpt_wostma_pivot__issues.append(f"RPT-wostma-05: invalid stage {self.reporting_wostma_stage}")
        return len(rpt_wostma_pivot__issues) == 0, rpt_wostma_pivot__issues


class ReportingWorkflowStateMachinePivotBucketProcessor:
    """Finite State Machine Engine processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 109
    RPT_PIVOT_BUCKET_FACTOR = 1.36

    def __init__(self):
        self._rpt_wostma_pivot__registry: Dict[str, ReportingWorkflowStateMachinePivotBucketRecord] = {}
        self._rpt_wostma_pivot__audit: List[str] = []

    def upsert_pivot_bucket_wostma(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingWorkflowStateMachinePivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in workflow_state_machine."""
        rpt_wostma_pivot__rec = ReportingWorkflowStateMachinePivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_wostma_stage=stage,
            rows_per_sec_wostma=float(value),
        )
        self._rpt_wostma_pivot__registry[rec_id] = rpt_wostma_pivot__rec
        self._rpt_wostma_pivot__audit.append(f"RPT:wostma:PivotBucket:{rec_id}={value:.2f}")
        return rpt_wostma_pivot__rec

    def evaluate_pivot_bucket_cohort(self, rpt_wostma_pivot__samples: List[float]) -> Dict[str, Any]:
        """Compute PivotBucket cohort dispersion and z-score outlier count."""
        if not rpt_wostma_pivot__samples:
            return {"entity": "PivotBucket", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_wostma_pivot__scaled = [round((v * self.RPT_PIVOT_BUCKET_FACTOR) + 2.5, 4) for v in rpt_wostma_pivot__samples]
        rpt_wostma_pivot__n = len(rpt_wostma_pivot__scaled)
        rpt_wostma_pivot__mean = sum(rpt_wostma_pivot__scaled) / float(rpt_wostma_pivot__n)
        rpt_wostma_pivot__var = sum((x - rpt_wostma_pivot__mean) ** 2 for x in rpt_wostma_pivot__scaled) / float(rpt_wostma_pivot__n)
        rpt_wostma_pivot__std = math.sqrt(rpt_wostma_pivot__var) or 1e-6
        rpt_wostma_pivot__outliers = sum(1 for x in rpt_wostma_pivot__scaled if abs(x - rpt_wostma_pivot__mean) > 2.0 * rpt_wostma_pivot__std)
        return {
            "entity": "PivotBucket",
            "metric": "rows_per_sec",
            "count": rpt_wostma_pivot__n,
            "mean": round(rpt_wostma_pivot__mean, 4),
            "std_dev": round(rpt_wostma_pivot__std, 4),
            "outliers": rpt_wostma_pivot__outliers,
        }

    def filter_pivot_bucket_above_wostma(self, min_rows_per_sec: float = 27.0) -> List[ReportingWorkflowStateMachinePivotBucketRecord]:
        """Return PivotBucket records in workflow_state_machine where rows_per_sec_wostma >= threshold."""
        return [r for r in self._rpt_wostma_pivot__registry.values() if r.rows_per_sec_wostma >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_wostma(self) -> str:
        """Serialize PivotBucket workflow_state_machine registry state as JSON snapshot."""
        rpt_wostma_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_wostma_stage,
                "rows_per_sec": r.rows_per_sec_wostma,
                "score": r.compute_pivot_bucket_score_wostma(),
            }
            for r in self._rpt_wostma_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "workflow_state_machine", "entity": "PivotBucket", "rows": rpt_wostma_pivot__rows}, indent=2)

@dataclass
class ReportingWorkflowStateMachineScheduleCronRecord:
    """Finite State Machine Engine record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_wostma_stage: str = "STREAMING"
    chunk_kb_wostma: float = 28.2
    rpt_wostma_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "wostma", "schedule_cron"])
    rpt_wostma_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_wostma(self, weight: float = 1.53) -> float:
        """Evaluate wostma weighted chunk_kb score for ScheduleCron."""
        rpt_wostma_schedu_raw = (self.chunk_kb_wostma * weight) + 4.2
        rpt_wostma_schedu_clamped = max(24.0, min(138.0, rpt_wostma_schedu_raw))
        return round(rpt_wostma_schedu_clamped, 4)

    def validate_schedule_cron_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron workflow_state_machine invariants and chunk_kb bounds [24.0, 138.0]."""
        rpt_wostma_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_wostma_schedu_issues.append("RPT-wostma-06: missing schedule_cron_id")
        if self.chunk_kb_wostma < 24.0 or self.chunk_kb_wostma > 138.0:
            rpt_wostma_schedu_issues.append(f"RPT-wostma-06: chunk_kb={self.chunk_kb_wostma} outside [24.0, 138.0]")
        if self.reporting_wostma_stage not in RPT_WORKFLOW_STATE_MACHINE_STATES:
            rpt_wostma_schedu_issues.append(f"RPT-wostma-06: invalid stage {self.reporting_wostma_stage}")
        return len(rpt_wostma_schedu_issues) == 0, rpt_wostma_schedu_issues


class ReportingWorkflowStateMachineScheduleCronProcessor:
    """Finite State Machine Engine processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 138
    RPT_SCHEDULE_CRON_FACTOR = 1.53

    def __init__(self):
        self._rpt_wostma_schedu_registry: Dict[str, ReportingWorkflowStateMachineScheduleCronRecord] = {}
        self._rpt_wostma_schedu_audit: List[str] = []

    def upsert_schedule_cron_wostma(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingWorkflowStateMachineScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in workflow_state_machine."""
        rpt_wostma_schedu_rec = ReportingWorkflowStateMachineScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_wostma_stage=stage,
            chunk_kb_wostma=float(value),
        )
        self._rpt_wostma_schedu_registry[rec_id] = rpt_wostma_schedu_rec
        self._rpt_wostma_schedu_audit.append(f"RPT:wostma:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_wostma_schedu_rec

    def smooth_schedule_cron_series(self, rpt_wostma_schedu_series: List[float], alpha: float = 0.53) -> Dict[str, Any]:
        """Apply exponential smoothing over ScheduleCron chunk_kb time series."""
        if not rpt_wostma_schedu_series:
            return {"entity": "ScheduleCron", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        rpt_wostma_schedu_ema = rpt_wostma_schedu_series[0] * self.RPT_SCHEDULE_CRON_FACTOR
        rpt_wostma_schedu_prev = rpt_wostma_schedu_ema
        for rpt_wostma_schedu_pt in rpt_wostma_schedu_series[1:]:
            rpt_wostma_schedu_prev = rpt_wostma_schedu_ema
            rpt_wostma_schedu_adj = (rpt_wostma_schedu_pt * self.RPT_SCHEDULE_CRON_FACTOR) + 4.2
            rpt_wostma_schedu_ema = (alpha * rpt_wostma_schedu_adj) + ((1.0 - alpha) * rpt_wostma_schedu_ema)
        return {
            "entity": "ScheduleCron",
            "metric": "chunk_kb",
            "ema": round(rpt_wostma_schedu_ema, 4),
            "slope": round(rpt_wostma_schedu_ema - rpt_wostma_schedu_prev, 4),
        }

    def filter_schedule_cron_above_wostma(self, min_chunk_kb: float = 41.5) -> List[ReportingWorkflowStateMachineScheduleCronRecord]:
        """Return ScheduleCron records in workflow_state_machine where chunk_kb_wostma >= threshold."""
        return [r for r in self._rpt_wostma_schedu_registry.values() if r.chunk_kb_wostma >= min_chunk_kb]

    def export_schedule_cron_snapshot_wostma(self) -> str:
        """Serialize ScheduleCron workflow_state_machine registry state as JSON snapshot."""
        rpt_wostma_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_wostma_stage,
                "chunk_kb": r.chunk_kb_wostma,
                "score": r.compute_schedule_cron_score_wostma(),
            }
            for r in self._rpt_wostma_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "workflow_state_machine", "entity": "ScheduleCron", "rows": rpt_wostma_schedu_rows}, indent=2)
