"""Enterprise LMS Reporting: REST API Endpoint Controller.

Domain Code: RPT | Module: reporting.rest_controller
Implements request validation, route dispatch, and structured response envelopes for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_REST_CONTROLLER_VERSION = "2.6.4"
RPT_REST_CONTROLLER_SEED = 344
RPT_REST_CONTROLLER_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_REST_CONTROLLER_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingRestControllerDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.69
    chunk_kb: float = 1.7
    compress_ratio: float = 84.0
    flush_ms: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_rest_controller_344"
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

class ReportingRestControllerService:
    """Specialized REST API Endpoint Controller controller for Reporting (RPT)."""

    def __init__(self, capacity: int = 444):
        self.capacity = capacity
        self._reporting_rest_controller_items: Dict[str, ReportingRestControllerDescriptor] = {}
        self._reporting_rest_controller_events: List[str] = []

    def register_csv_streamer_rpt(self, item: ReportingRestControllerDescriptor) -> ReportingRestControllerDescriptor:
        """Register CsvStreamer descriptor inside Reporting rest_controller."""
        uid = item.reporting_uid
        self._reporting_rest_controller_items[uid] = item
        self._reporting_rest_controller_events.append(f"RPT:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_jsonl_chunk_rpt(self) -> Dict[str, Any]:
        """Summarize rows_per_sec and chunk_kb across registered JsonlChunk records."""
        items = list(self._reporting_rest_controller_items.values())
        if not items:
            return {"domain": "reporting", "archetype": "rest_controller", "count": 0, "rows_per_sec_avg": 0.0}
        avg_m0 = sum(getattr(it, "rows_per_sec", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "chunk_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "reporting",
            "archetype": "rest_controller",
            "count": len(items),
            "rows_per_sec_avg": round(avg_m0, 4),
            "chunk_kb_avg": round(avg_m1, 4),
        }

@dataclass
class ReportingRestControllerCsvStreamerRecord:
    """REST API Endpoint Controller record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_reco_stage: str = "PREPARING"
    rows_per_sec_reco: float = 24.5
    rpt_reco_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "reco", "csv_streamer"])
    rpt_reco_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_reco(self, weight: float = 1.04) -> float:
        """Evaluate reco weighted rows_per_sec score for CsvStreamer."""
        rpt_reco_csv_st_raw = (self.rows_per_sec_reco * weight) + 4.5
        rpt_reco_csv_st_clamped = max(20.0, min(94.0, rpt_reco_csv_st_raw))
        return round(rpt_reco_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer rest_controller invariants and rows_per_sec bounds [20.0, 94.0]."""
        rpt_reco_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_reco_csv_st_issues.append("RPT-reco-01: missing csv_streamer_id")
        if self.rows_per_sec_reco < 20.0 or self.rows_per_sec_reco > 94.0:
            rpt_reco_csv_st_issues.append(f"RPT-reco-01: rows_per_sec={self.rows_per_sec_reco} outside [20.0, 94.0]")
        if self.reporting_reco_stage not in RPT_REST_CONTROLLER_STATES:
            rpt_reco_csv_st_issues.append(f"RPT-reco-01: invalid stage {self.reporting_reco_stage}")
        return len(rpt_reco_csv_st_issues) == 0, rpt_reco_csv_st_issues


class ReportingRestControllerCsvStreamerProcessor:
    """REST API Endpoint Controller processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 94
    RPT_CSV_STREAMER_FACTOR = 1.04

    def __init__(self):
        self._rpt_reco_csv_st_registry: Dict[str, ReportingRestControllerCsvStreamerRecord] = {}
        self._rpt_reco_csv_st_audit: List[str] = []

    def upsert_csv_streamer_reco(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingRestControllerCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in rest_controller."""
        rpt_reco_csv_st_rec = ReportingRestControllerCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_reco_stage=stage,
            rows_per_sec_reco=float(value),
        )
        self._rpt_reco_csv_st_registry[rec_id] = rpt_reco_csv_st_rec
        self._rpt_reco_csv_st_audit.append(f"RPT:reco:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_reco_csv_st_rec

    def entropy_csv_streamer_buckets(self, rpt_reco_csv_st_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CsvStreamer."""
        if not rpt_reco_csv_st_points:
            return {"entity": "CsvStreamer", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        rpt_reco_csv_st_lo, rpt_reco_csv_st_hi = min(rpt_reco_csv_st_points), max(rpt_reco_csv_st_points)
        rpt_reco_csv_st_span = (rpt_reco_csv_st_hi - rpt_reco_csv_st_lo) or 1.0
        rpt_reco_csv_st_hist = [0] * bins
        for rpt_reco_csv_st_p in rpt_reco_csv_st_points:
            rpt_reco_csv_st_bi = min(bins - 1, int(((rpt_reco_csv_st_p - rpt_reco_csv_st_lo) / rpt_reco_csv_st_span) * bins))
            rpt_reco_csv_st_hist[rpt_reco_csv_st_bi] += 1
        rpt_reco_csv_st_tot = float(len(rpt_reco_csv_st_points))
        rpt_reco_csv_st_ent = -sum((c / rpt_reco_csv_st_tot) * math.log2(c / rpt_reco_csv_st_tot) for c in rpt_reco_csv_st_hist if c > 0)
        return {
            "entity": "CsvStreamer",
            "bins": rpt_reco_csv_st_hist,
            "entropy": round(rpt_reco_csv_st_ent, 4),
        }

    def filter_csv_streamer_above_reco(self, min_rows_per_sec: float = 20.0) -> List[ReportingRestControllerCsvStreamerRecord]:
        """Return CsvStreamer records in rest_controller where rows_per_sec_reco >= threshold."""
        return [r for r in self._rpt_reco_csv_st_registry.values() if r.rows_per_sec_reco >= min_rows_per_sec]

    def export_csv_streamer_snapshot_reco(self) -> str:
        """Serialize CsvStreamer rest_controller registry state as JSON snapshot."""
        rpt_reco_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_reco_stage,
                "rows_per_sec": r.rows_per_sec_reco,
                "score": r.compute_csv_streamer_score_reco(),
            }
            for r in self._rpt_reco_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "rest_controller", "entity": "CsvStreamer", "rows": rpt_reco_csv_st_rows}, indent=2)

@dataclass
class ReportingRestControllerJsonlChunkRecord:
    """REST API Endpoint Controller record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_reco_stage: str = "STREAMING"
    chunk_kb_reco: float = 7.3
    rpt_reco_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "reco", "jsonl_chunk"])
    rpt_reco_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_reco(self, weight: float = 1.21) -> float:
        """Evaluate reco weighted chunk_kb score for JsonlChunk."""
        rpt_reco_jsonl__raw = (self.chunk_kb_reco * weight) + 1.3
        rpt_reco_jsonl__clamped = max(6.0, min(123.0, rpt_reco_jsonl__raw))
        return round(rpt_reco_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk rest_controller invariants and chunk_kb bounds [6.0, 123.0]."""
        rpt_reco_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_reco_jsonl__issues.append("RPT-reco-02: missing jsonl_chunk_id")
        if self.chunk_kb_reco < 6.0 or self.chunk_kb_reco > 123.0:
            rpt_reco_jsonl__issues.append(f"RPT-reco-02: chunk_kb={self.chunk_kb_reco} outside [6.0, 123.0]")
        if self.reporting_reco_stage not in RPT_REST_CONTROLLER_STATES:
            rpt_reco_jsonl__issues.append(f"RPT-reco-02: invalid stage {self.reporting_reco_stage}")
        return len(rpt_reco_jsonl__issues) == 0, rpt_reco_jsonl__issues


class ReportingRestControllerJsonlChunkProcessor:
    """REST API Endpoint Controller processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 123
    RPT_JSONL_CHUNK_FACTOR = 1.21

    def __init__(self):
        self._rpt_reco_jsonl__registry: Dict[str, ReportingRestControllerJsonlChunkRecord] = {}
        self._rpt_reco_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_reco(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingRestControllerJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in rest_controller."""
        rpt_reco_jsonl__rec = ReportingRestControllerJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_reco_stage=stage,
            chunk_kb_reco=float(value),
        )
        self._rpt_reco_jsonl__registry[rec_id] = rpt_reco_jsonl__rec
        self._rpt_reco_jsonl__audit.append(f"RPT:reco:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_reco_jsonl__rec

    def evaluate_jsonl_chunk_cohort(self, rpt_reco_jsonl__samples: List[float]) -> Dict[str, Any]:
        """Compute JsonlChunk cohort dispersion and z-score outlier count."""
        if not rpt_reco_jsonl__samples:
            return {"entity": "JsonlChunk", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_reco_jsonl__scaled = [round((v * self.RPT_JSONL_CHUNK_FACTOR) + 1.3, 4) for v in rpt_reco_jsonl__samples]
        rpt_reco_jsonl__n = len(rpt_reco_jsonl__scaled)
        rpt_reco_jsonl__mean = sum(rpt_reco_jsonl__scaled) / float(rpt_reco_jsonl__n)
        rpt_reco_jsonl__var = sum((x - rpt_reco_jsonl__mean) ** 2 for x in rpt_reco_jsonl__scaled) / float(rpt_reco_jsonl__n)
        rpt_reco_jsonl__std = math.sqrt(rpt_reco_jsonl__var) or 1e-6
        rpt_reco_jsonl__outliers = sum(1 for x in rpt_reco_jsonl__scaled if abs(x - rpt_reco_jsonl__mean) > 2.0 * rpt_reco_jsonl__std)
        return {
            "entity": "JsonlChunk",
            "metric": "chunk_kb",
            "count": rpt_reco_jsonl__n,
            "mean": round(rpt_reco_jsonl__mean, 4),
            "std_dev": round(rpt_reco_jsonl__std, 4),
            "outliers": rpt_reco_jsonl__outliers,
        }

    def filter_jsonl_chunk_above_reco(self, min_chunk_kb: float = 9.5) -> List[ReportingRestControllerJsonlChunkRecord]:
        """Return JsonlChunk records in rest_controller where chunk_kb_reco >= threshold."""
        return [r for r in self._rpt_reco_jsonl__registry.values() if r.chunk_kb_reco >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_reco(self) -> str:
        """Serialize JsonlChunk rest_controller registry state as JSON snapshot."""
        rpt_reco_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_reco_stage,
                "chunk_kb": r.chunk_kb_reco,
                "score": r.compute_jsonl_chunk_score_reco(),
            }
            for r in self._rpt_reco_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "rest_controller", "entity": "JsonlChunk", "rows": rpt_reco_jsonl__rows}, indent=2)

@dataclass
class ReportingRestControllerSchemaHeaderRecord:
    """REST API Endpoint Controller record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_reco_stage: str = "FLUSHED"
    compress_ratio_reco: float = 19.8
    rpt_reco_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "reco", "schema_header"])
    rpt_reco_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_reco(self, weight: float = 1.38) -> float:
        """Evaluate reco weighted compress_ratio score for SchemaHeader."""
        rpt_reco_schema_raw = (self.compress_ratio_reco * weight) + 2.8
        rpt_reco_schema_clamped = max(17.0, min(152.0, rpt_reco_schema_raw))
        return round(rpt_reco_schema_clamped, 4)

    def validate_schema_header_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader rest_controller invariants and compress_ratio bounds [17.0, 152.0]."""
        rpt_reco_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_reco_schema_issues.append("RPT-reco-03: missing schema_header_id")
        if self.compress_ratio_reco < 17.0 or self.compress_ratio_reco > 152.0:
            rpt_reco_schema_issues.append(f"RPT-reco-03: compress_ratio={self.compress_ratio_reco} outside [17.0, 152.0]")
        if self.reporting_reco_stage not in RPT_REST_CONTROLLER_STATES:
            rpt_reco_schema_issues.append(f"RPT-reco-03: invalid stage {self.reporting_reco_stage}")
        return len(rpt_reco_schema_issues) == 0, rpt_reco_schema_issues


class ReportingRestControllerSchemaHeaderProcessor:
    """REST API Endpoint Controller processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 152
    RPT_SCHEMA_HEADER_FACTOR = 1.38

    def __init__(self):
        self._rpt_reco_schema_registry: Dict[str, ReportingRestControllerSchemaHeaderRecord] = {}
        self._rpt_reco_schema_audit: List[str] = []

    def upsert_schema_header_reco(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingRestControllerSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in rest_controller."""
        rpt_reco_schema_rec = ReportingRestControllerSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_reco_stage=stage,
            compress_ratio_reco=float(value),
        )
        self._rpt_reco_schema_registry[rec_id] = rpt_reco_schema_rec
        self._rpt_reco_schema_audit.append(f"RPT:reco:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_reco_schema_rec

    def smooth_schema_header_series(self, rpt_reco_schema_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over SchemaHeader compress_ratio time series."""
        if not rpt_reco_schema_series:
            return {"entity": "SchemaHeader", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        rpt_reco_schema_ema = rpt_reco_schema_series[0] * self.RPT_SCHEMA_HEADER_FACTOR
        rpt_reco_schema_prev = rpt_reco_schema_ema
        for rpt_reco_schema_pt in rpt_reco_schema_series[1:]:
            rpt_reco_schema_prev = rpt_reco_schema_ema
            rpt_reco_schema_adj = (rpt_reco_schema_pt * self.RPT_SCHEMA_HEADER_FACTOR) + 2.8
            rpt_reco_schema_ema = (alpha * rpt_reco_schema_adj) + ((1.0 - alpha) * rpt_reco_schema_ema)
        return {
            "entity": "SchemaHeader",
            "metric": "compress_ratio",
            "ema": round(rpt_reco_schema_ema, 4),
            "slope": round(rpt_reco_schema_ema - rpt_reco_schema_prev, 4),
        }

    def filter_schema_header_above_reco(self, min_compress_ratio: float = 24.0) -> List[ReportingRestControllerSchemaHeaderRecord]:
        """Return SchemaHeader records in rest_controller where compress_ratio_reco >= threshold."""
        return [r for r in self._rpt_reco_schema_registry.values() if r.compress_ratio_reco >= min_compress_ratio]

    def export_schema_header_snapshot_reco(self) -> str:
        """Serialize SchemaHeader rest_controller registry state as JSON snapshot."""
        rpt_reco_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_reco_stage,
                "compress_ratio": r.compress_ratio_reco,
                "score": r.compute_schema_header_score_reco(),
            }
            for r in self._rpt_reco_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "rest_controller", "entity": "SchemaHeader", "rows": rpt_reco_schema_rows}, indent=2)

@dataclass
class ReportingRestControllerExportCursorRecord:
    """REST API Endpoint Controller record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_reco_stage: str = "READY"
    flush_ms_reco: float = 7.3
    rpt_reco_export_tags: List[str] = field(default_factory=lambda: ["RPT", "reco", "export_cursor"])
    rpt_reco_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_reco(self, weight: float = 1.55) -> float:
        """Evaluate reco weighted flush_ms score for ExportCursor."""
        rpt_reco_export_raw = (self.flush_ms_reco * weight) + 4.3
        rpt_reco_export_clamped = max(3.0, min(181.0, rpt_reco_export_raw))
        return round(rpt_reco_export_clamped, 4)

    def validate_export_cursor_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor rest_controller invariants and flush_ms bounds [3.0, 181.0]."""
        rpt_reco_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_reco_export_issues.append("RPT-reco-04: missing export_cursor_id")
        if self.flush_ms_reco < 3.0 or self.flush_ms_reco > 181.0:
            rpt_reco_export_issues.append(f"RPT-reco-04: flush_ms={self.flush_ms_reco} outside [3.0, 181.0]")
        if self.reporting_reco_stage not in RPT_REST_CONTROLLER_STATES:
            rpt_reco_export_issues.append(f"RPT-reco-04: invalid stage {self.reporting_reco_stage}")
        return len(rpt_reco_export_issues) == 0, rpt_reco_export_issues


class ReportingRestControllerExportCursorProcessor:
    """REST API Endpoint Controller processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 181
    RPT_EXPORT_CURSOR_FACTOR = 1.55

    def __init__(self):
        self._rpt_reco_export_registry: Dict[str, ReportingRestControllerExportCursorRecord] = {}
        self._rpt_reco_export_audit: List[str] = []

    def upsert_export_cursor_reco(self, rec_id: str, value: float, stage: str = "READY") -> ReportingRestControllerExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in rest_controller."""
        rpt_reco_export_rec = ReportingRestControllerExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_reco_stage=stage,
            flush_ms_reco=float(value),
        )
        self._rpt_reco_export_registry[rec_id] = rpt_reco_export_rec
        self._rpt_reco_export_audit.append(f"RPT:reco:ExportCursor:{rec_id}={value:.2f}")
        return rpt_reco_export_rec

    def quantiles_export_cursor_band(self, rpt_reco_export_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExportCursor flush_ms."""
        if not rpt_reco_export_values:
            return {"entity": "ExportCursor", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_reco_export_sorted = sorted(round(v * self.RPT_EXPORT_CURSOR_FACTOR + 4.3, 4) for v in rpt_reco_export_values)
        rpt_reco_export_k = len(rpt_reco_export_sorted) - 1
        rpt_reco_export_p25 = rpt_reco_export_sorted[int(0.25 * rpt_reco_export_k)]
        rpt_reco_export_p50 = rpt_reco_export_sorted[int(0.50 * rpt_reco_export_k)]
        rpt_reco_export_p90 = rpt_reco_export_sorted[int(0.90 * rpt_reco_export_k)]
        return {
            "entity": "ExportCursor",
            "metric": "flush_ms",
            "p25": rpt_reco_export_p25,
            "p50": rpt_reco_export_p50,
            "p90": rpt_reco_export_p90,
        }

    def filter_export_cursor_above_reco(self, min_flush_ms: float = 13.5) -> List[ReportingRestControllerExportCursorRecord]:
        """Return ExportCursor records in rest_controller where flush_ms_reco >= threshold."""
        return [r for r in self._rpt_reco_export_registry.values() if r.flush_ms_reco >= min_flush_ms]

    def export_export_cursor_snapshot_reco(self) -> str:
        """Serialize ExportCursor rest_controller registry state as JSON snapshot."""
        rpt_reco_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_reco_stage,
                "flush_ms": r.flush_ms_reco,
                "score": r.compute_export_cursor_score_reco(),
            }
            for r in self._rpt_reco_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "rest_controller", "entity": "ExportCursor", "rows": rpt_reco_export_rows}, indent=2)

@dataclass
class ReportingRestControllerPivotBucketRecord:
    """REST API Endpoint Controller record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_reco_stage: str = "PREPARING"
    rows_per_sec_reco: float = 15.1
    rpt_reco_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "reco", "pivot_bucket"])
    rpt_reco_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_reco(self, weight: float = 1.72) -> float:
        """Evaluate reco weighted rows_per_sec score for PivotBucket."""
        rpt_reco_pivot__raw = (self.rows_per_sec_reco * weight) + 1.1
        rpt_reco_pivot__clamped = max(14.0, min(60.0, rpt_reco_pivot__raw))
        return round(rpt_reco_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket rest_controller invariants and rows_per_sec bounds [14.0, 60.0]."""
        rpt_reco_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_reco_pivot__issues.append("RPT-reco-05: missing pivot_bucket_id")
        if self.rows_per_sec_reco < 14.0 or self.rows_per_sec_reco > 60.0:
            rpt_reco_pivot__issues.append(f"RPT-reco-05: rows_per_sec={self.rows_per_sec_reco} outside [14.0, 60.0]")
        if self.reporting_reco_stage not in RPT_REST_CONTROLLER_STATES:
            rpt_reco_pivot__issues.append(f"RPT-reco-05: invalid stage {self.reporting_reco_stage}")
        return len(rpt_reco_pivot__issues) == 0, rpt_reco_pivot__issues


class ReportingRestControllerPivotBucketProcessor:
    """REST API Endpoint Controller processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 60
    RPT_PIVOT_BUCKET_FACTOR = 1.72

    def __init__(self):
        self._rpt_reco_pivot__registry: Dict[str, ReportingRestControllerPivotBucketRecord] = {}
        self._rpt_reco_pivot__audit: List[str] = []

    def upsert_pivot_bucket_reco(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingRestControllerPivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in rest_controller."""
        rpt_reco_pivot__rec = ReportingRestControllerPivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_reco_stage=stage,
            rows_per_sec_reco=float(value),
        )
        self._rpt_reco_pivot__registry[rec_id] = rpt_reco_pivot__rec
        self._rpt_reco_pivot__audit.append(f"RPT:reco:PivotBucket:{rec_id}={value:.2f}")
        return rpt_reco_pivot__rec

    def audit_pivot_bucket_drift(self, rpt_reco_pivot__obs: List[float]) -> Dict[str, Any]:
        """Evaluate PivotBucket threshold drift and integrity digest."""
        rpt_reco_pivot__breaches = [x for x in rpt_reco_pivot__obs if x < 14.0 or x > 60.0]
        rpt_reco_pivot__digest_src = f"RPT:reco:PivotBucket:{len(rpt_reco_pivot__obs)}:{len(rpt_reco_pivot__breaches)}"
        rpt_reco_pivot__digest = hashlib.sha256(rpt_reco_pivot__digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_reco_pivot__ratio = round(len(rpt_reco_pivot__breaches) / float(len(rpt_reco_pivot__obs)), 4) if rpt_reco_pivot__obs else 0.0
        return {
            "entity": "PivotBucket",
            "total": len(rpt_reco_pivot__obs),
            "breaches": len(rpt_reco_pivot__breaches),
            "breach_ratio": rpt_reco_pivot__ratio,
            "digest": rpt_reco_pivot__digest,
        }

    def filter_pivot_bucket_above_reco(self, min_rows_per_sec: float = 28.0) -> List[ReportingRestControllerPivotBucketRecord]:
        """Return PivotBucket records in rest_controller where rows_per_sec_reco >= threshold."""
        return [r for r in self._rpt_reco_pivot__registry.values() if r.rows_per_sec_reco >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_reco(self) -> str:
        """Serialize PivotBucket rest_controller registry state as JSON snapshot."""
        rpt_reco_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_reco_stage,
                "rows_per_sec": r.rows_per_sec_reco,
                "score": r.compute_pivot_bucket_score_reco(),
            }
            for r in self._rpt_reco_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "rest_controller", "entity": "PivotBucket", "rows": rpt_reco_pivot__rows}, indent=2)

@dataclass
class ReportingRestControllerScheduleCronRecord:
    """REST API Endpoint Controller record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_reco_stage: str = "STREAMING"
    chunk_kb_reco: float = 27.6
    rpt_reco_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "reco", "schedule_cron"])
    rpt_reco_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_reco(self, weight: float = 1.04) -> float:
        """Evaluate reco weighted chunk_kb score for ScheduleCron."""
        rpt_reco_schedu_raw = (self.chunk_kb_reco * weight) + 2.6
        rpt_reco_schedu_clamped = max(25.0, min(89.0, rpt_reco_schedu_raw))
        return round(rpt_reco_schedu_clamped, 4)

    def validate_schedule_cron_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron rest_controller invariants and chunk_kb bounds [25.0, 89.0]."""
        rpt_reco_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_reco_schedu_issues.append("RPT-reco-06: missing schedule_cron_id")
        if self.chunk_kb_reco < 25.0 or self.chunk_kb_reco > 89.0:
            rpt_reco_schedu_issues.append(f"RPT-reco-06: chunk_kb={self.chunk_kb_reco} outside [25.0, 89.0]")
        if self.reporting_reco_stage not in RPT_REST_CONTROLLER_STATES:
            rpt_reco_schedu_issues.append(f"RPT-reco-06: invalid stage {self.reporting_reco_stage}")
        return len(rpt_reco_schedu_issues) == 0, rpt_reco_schedu_issues


class ReportingRestControllerScheduleCronProcessor:
    """REST API Endpoint Controller processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 89
    RPT_SCHEDULE_CRON_FACTOR = 1.04

    def __init__(self):
        self._rpt_reco_schedu_registry: Dict[str, ReportingRestControllerScheduleCronRecord] = {}
        self._rpt_reco_schedu_audit: List[str] = []

    def upsert_schedule_cron_reco(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingRestControllerScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in rest_controller."""
        rpt_reco_schedu_rec = ReportingRestControllerScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_reco_stage=stage,
            chunk_kb_reco=float(value),
        )
        self._rpt_reco_schedu_registry[rec_id] = rpt_reco_schedu_rec
        self._rpt_reco_schedu_audit.append(f"RPT:reco:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_reco_schedu_rec

    def entropy_schedule_cron_buckets(self, rpt_reco_schedu_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ScheduleCron."""
        if not rpt_reco_schedu_points:
            return {"entity": "ScheduleCron", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        rpt_reco_schedu_lo, rpt_reco_schedu_hi = min(rpt_reco_schedu_points), max(rpt_reco_schedu_points)
        rpt_reco_schedu_span = (rpt_reco_schedu_hi - rpt_reco_schedu_lo) or 1.0
        rpt_reco_schedu_hist = [0] * bins
        for rpt_reco_schedu_p in rpt_reco_schedu_points:
            rpt_reco_schedu_bi = min(bins - 1, int(((rpt_reco_schedu_p - rpt_reco_schedu_lo) / rpt_reco_schedu_span) * bins))
            rpt_reco_schedu_hist[rpt_reco_schedu_bi] += 1
        rpt_reco_schedu_tot = float(len(rpt_reco_schedu_points))
        rpt_reco_schedu_ent = -sum((c / rpt_reco_schedu_tot) * math.log2(c / rpt_reco_schedu_tot) for c in rpt_reco_schedu_hist if c > 0)
        return {
            "entity": "ScheduleCron",
            "bins": rpt_reco_schedu_hist,
            "entropy": round(rpt_reco_schedu_ent, 4),
        }

    def filter_schedule_cron_above_reco(self, min_chunk_kb: float = 42.5) -> List[ReportingRestControllerScheduleCronRecord]:
        """Return ScheduleCron records in rest_controller where chunk_kb_reco >= threshold."""
        return [r for r in self._rpt_reco_schedu_registry.values() if r.chunk_kb_reco >= min_chunk_kb]

    def export_schedule_cron_snapshot_reco(self) -> str:
        """Serialize ScheduleCron rest_controller registry state as JSON snapshot."""
        rpt_reco_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_reco_stage,
                "chunk_kb": r.chunk_kb_reco,
                "score": r.compute_schedule_cron_score_reco(),
            }
            for r in self._rpt_reco_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "rest_controller", "entity": "ScheduleCron", "rows": rpt_reco_schedu_rows}, indent=2)
