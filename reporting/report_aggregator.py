"""Enterprise LMS Reporting: Analytical Report Aggregator.

Domain Code: RPT | Module: reporting.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_REPORT_AGGREGATOR_VERSION = "2.6.3"
RPT_REPORT_AGGREGATOR_SEED = 323
RPT_REPORT_AGGREGATOR_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_REPORT_AGGREGATOR_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingReportAggregatorDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.48
    chunk_kb: float = 2.15
    compress_ratio: float = 63.0
    flush_ms: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_report_aggregator_323"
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

class ReportingReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Reporting (RPT)."""

    def __init__(self, capacity: int = 423):
        self.capacity = capacity
        self._reporting_report_aggregator_items: Dict[str, ReportingReportAggregatorDescriptor] = {}
        self._reporting_report_aggregator_events: List[str] = []

    def register_csv_streamer_rpt(self, item: ReportingReportAggregatorDescriptor) -> ReportingReportAggregatorDescriptor:
        """Register CsvStreamer descriptor inside Reporting report_aggregator."""
        uid = item.reporting_uid
        self._reporting_report_aggregator_items[uid] = item
        self._reporting_report_aggregator_events.append(f"RPT:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_jsonl_chunk_rpt(self) -> Dict[str, Any]:
        """Summarize rows_per_sec and chunk_kb across registered JsonlChunk records."""
        items = list(self._reporting_report_aggregator_items.values())
        if not items:
            return {"domain": "reporting", "archetype": "report_aggregator", "count": 0, "rows_per_sec_avg": 0.0}
        avg_m0 = sum(getattr(it, "rows_per_sec", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "chunk_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "reporting",
            "archetype": "report_aggregator",
            "count": len(items),
            "rows_per_sec_avg": round(avg_m0, 4),
            "chunk_kb_avg": round(avg_m1, 4),
        }

@dataclass
class ReportingReportAggregatorCsvStreamerRecord:
    """Analytical Report Aggregator record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_reag_stage: str = "PREPARING"
    rows_per_sec_reag: float = 26.9
    rpt_reag_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "reag", "csv_streamer"])
    rpt_reag_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_reag(self, weight: float = 1.68) -> float:
        """Evaluate reag weighted rows_per_sec score for CsvStreamer."""
        rpt_reag_csv_st_raw = (self.rows_per_sec_reag * weight) + 2.9
        rpt_reag_csv_st_clamped = max(24.0, min(73.0, rpt_reag_csv_st_raw))
        return round(rpt_reag_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer report_aggregator invariants and rows_per_sec bounds [24.0, 73.0]."""
        rpt_reag_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_reag_csv_st_issues.append("RPT-reag-01: missing csv_streamer_id")
        if self.rows_per_sec_reag < 24.0 or self.rows_per_sec_reag > 73.0:
            rpt_reag_csv_st_issues.append(f"RPT-reag-01: rows_per_sec={self.rows_per_sec_reag} outside [24.0, 73.0]")
        if self.reporting_reag_stage not in RPT_REPORT_AGGREGATOR_STATES:
            rpt_reag_csv_st_issues.append(f"RPT-reag-01: invalid stage {self.reporting_reag_stage}")
        return len(rpt_reag_csv_st_issues) == 0, rpt_reag_csv_st_issues


class ReportingReportAggregatorCsvStreamerProcessor:
    """Analytical Report Aggregator processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 73
    RPT_CSV_STREAMER_FACTOR = 1.68

    def __init__(self):
        self._rpt_reag_csv_st_registry: Dict[str, ReportingReportAggregatorCsvStreamerRecord] = {}
        self._rpt_reag_csv_st_audit: List[str] = []

    def upsert_csv_streamer_reag(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingReportAggregatorCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in report_aggregator."""
        rpt_reag_csv_st_rec = ReportingReportAggregatorCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_reag_stage=stage,
            rows_per_sec_reag=float(value),
        )
        self._rpt_reag_csv_st_registry[rec_id] = rpt_reag_csv_st_rec
        self._rpt_reag_csv_st_audit.append(f"RPT:reag:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_reag_csv_st_rec

    def smooth_csv_streamer_series(self, rpt_reag_csv_st_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over CsvStreamer rows_per_sec time series."""
        if not rpt_reag_csv_st_series:
            return {"entity": "CsvStreamer", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        rpt_reag_csv_st_ema = rpt_reag_csv_st_series[0] * self.RPT_CSV_STREAMER_FACTOR
        rpt_reag_csv_st_prev = rpt_reag_csv_st_ema
        for rpt_reag_csv_st_pt in rpt_reag_csv_st_series[1:]:
            rpt_reag_csv_st_prev = rpt_reag_csv_st_ema
            rpt_reag_csv_st_adj = (rpt_reag_csv_st_pt * self.RPT_CSV_STREAMER_FACTOR) + 2.9
            rpt_reag_csv_st_ema = (alpha * rpt_reag_csv_st_adj) + ((1.0 - alpha) * rpt_reag_csv_st_ema)
        return {
            "entity": "CsvStreamer",
            "metric": "rows_per_sec",
            "ema": round(rpt_reag_csv_st_ema, 4),
            "slope": round(rpt_reag_csv_st_ema - rpt_reag_csv_st_prev, 4),
        }

    def filter_csv_streamer_above_reag(self, min_rows_per_sec: float = 24.0) -> List[ReportingReportAggregatorCsvStreamerRecord]:
        """Return CsvStreamer records in report_aggregator where rows_per_sec_reag >= threshold."""
        return [r for r in self._rpt_reag_csv_st_registry.values() if r.rows_per_sec_reag >= min_rows_per_sec]

    def export_csv_streamer_snapshot_reag(self) -> str:
        """Serialize CsvStreamer report_aggregator registry state as JSON snapshot."""
        rpt_reag_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_reag_stage,
                "rows_per_sec": r.rows_per_sec_reag,
                "score": r.compute_csv_streamer_score_reag(),
            }
            for r in self._rpt_reag_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "report_aggregator", "entity": "CsvStreamer", "rows": rpt_reag_csv_st_rows}, indent=2)

@dataclass
class ReportingReportAggregatorJsonlChunkRecord:
    """Analytical Report Aggregator record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_reag_stage: str = "STREAMING"
    chunk_kb_reag: float = 12.3
    rpt_reag_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "reag", "jsonl_chunk"])
    rpt_reag_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_reag(self, weight: float = 1.0) -> float:
        """Evaluate reag weighted chunk_kb score for JsonlChunk."""
        rpt_reag_jsonl__raw = (self.chunk_kb_reag * weight) + 2.3
        rpt_reag_jsonl__clamped = max(10.0, min(102.0, rpt_reag_jsonl__raw))
        return round(rpt_reag_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk report_aggregator invariants and chunk_kb bounds [10.0, 102.0]."""
        rpt_reag_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_reag_jsonl__issues.append("RPT-reag-02: missing jsonl_chunk_id")
        if self.chunk_kb_reag < 10.0 or self.chunk_kb_reag > 102.0:
            rpt_reag_jsonl__issues.append(f"RPT-reag-02: chunk_kb={self.chunk_kb_reag} outside [10.0, 102.0]")
        if self.reporting_reag_stage not in RPT_REPORT_AGGREGATOR_STATES:
            rpt_reag_jsonl__issues.append(f"RPT-reag-02: invalid stage {self.reporting_reag_stage}")
        return len(rpt_reag_jsonl__issues) == 0, rpt_reag_jsonl__issues


class ReportingReportAggregatorJsonlChunkProcessor:
    """Analytical Report Aggregator processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 102
    RPT_JSONL_CHUNK_FACTOR = 1.0

    def __init__(self):
        self._rpt_reag_jsonl__registry: Dict[str, ReportingReportAggregatorJsonlChunkRecord] = {}
        self._rpt_reag_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_reag(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingReportAggregatorJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in report_aggregator."""
        rpt_reag_jsonl__rec = ReportingReportAggregatorJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_reag_stage=stage,
            chunk_kb_reag=float(value),
        )
        self._rpt_reag_jsonl__registry[rec_id] = rpt_reag_jsonl__rec
        self._rpt_reag_jsonl__audit.append(f"RPT:reag:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_reag_jsonl__rec

    def quantiles_jsonl_chunk_band(self, rpt_reag_jsonl__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for JsonlChunk chunk_kb."""
        if not rpt_reag_jsonl__values:
            return {"entity": "JsonlChunk", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_reag_jsonl__sorted = sorted(round(v * self.RPT_JSONL_CHUNK_FACTOR + 2.3, 4) for v in rpt_reag_jsonl__values)
        rpt_reag_jsonl__k = len(rpt_reag_jsonl__sorted) - 1
        rpt_reag_jsonl__p25 = rpt_reag_jsonl__sorted[int(0.25 * rpt_reag_jsonl__k)]
        rpt_reag_jsonl__p50 = rpt_reag_jsonl__sorted[int(0.50 * rpt_reag_jsonl__k)]
        rpt_reag_jsonl__p90 = rpt_reag_jsonl__sorted[int(0.90 * rpt_reag_jsonl__k)]
        return {
            "entity": "JsonlChunk",
            "metric": "chunk_kb",
            "p25": rpt_reag_jsonl__p25,
            "p50": rpt_reag_jsonl__p50,
            "p90": rpt_reag_jsonl__p90,
        }

    def filter_jsonl_chunk_above_reag(self, min_chunk_kb: float = 13.5) -> List[ReportingReportAggregatorJsonlChunkRecord]:
        """Return JsonlChunk records in report_aggregator where chunk_kb_reag >= threshold."""
        return [r for r in self._rpt_reag_jsonl__registry.values() if r.chunk_kb_reag >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_reag(self) -> str:
        """Serialize JsonlChunk report_aggregator registry state as JSON snapshot."""
        rpt_reag_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_reag_stage,
                "chunk_kb": r.chunk_kb_reag,
                "score": r.compute_jsonl_chunk_score_reag(),
            }
            for r in self._rpt_reag_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "report_aggregator", "entity": "JsonlChunk", "rows": rpt_reag_jsonl__rows}, indent=2)

@dataclass
class ReportingReportAggregatorSchemaHeaderRecord:
    """Analytical Report Aggregator record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_reag_stage: str = "FLUSHED"
    compress_ratio_reag: float = 22.7
    rpt_reag_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "reag", "schema_header"])
    rpt_reag_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_reag(self, weight: float = 1.17) -> float:
        """Evaluate reag weighted compress_ratio score for SchemaHeader."""
        rpt_reag_schema_raw = (self.compress_ratio_reag * weight) + 1.7
        rpt_reag_schema_clamped = max(21.0, min(131.0, rpt_reag_schema_raw))
        return round(rpt_reag_schema_clamped, 4)

    def validate_schema_header_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader report_aggregator invariants and compress_ratio bounds [21.0, 131.0]."""
        rpt_reag_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_reag_schema_issues.append("RPT-reag-03: missing schema_header_id")
        if self.compress_ratio_reag < 21.0 or self.compress_ratio_reag > 131.0:
            rpt_reag_schema_issues.append(f"RPT-reag-03: compress_ratio={self.compress_ratio_reag} outside [21.0, 131.0]")
        if self.reporting_reag_stage not in RPT_REPORT_AGGREGATOR_STATES:
            rpt_reag_schema_issues.append(f"RPT-reag-03: invalid stage {self.reporting_reag_stage}")
        return len(rpt_reag_schema_issues) == 0, rpt_reag_schema_issues


class ReportingReportAggregatorSchemaHeaderProcessor:
    """Analytical Report Aggregator processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 131
    RPT_SCHEMA_HEADER_FACTOR = 1.17

    def __init__(self):
        self._rpt_reag_schema_registry: Dict[str, ReportingReportAggregatorSchemaHeaderRecord] = {}
        self._rpt_reag_schema_audit: List[str] = []

    def upsert_schema_header_reag(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingReportAggregatorSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in report_aggregator."""
        rpt_reag_schema_rec = ReportingReportAggregatorSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_reag_stage=stage,
            compress_ratio_reag=float(value),
        )
        self._rpt_reag_schema_registry[rec_id] = rpt_reag_schema_rec
        self._rpt_reag_schema_audit.append(f"RPT:reag:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_reag_schema_rec

    def audit_schema_header_drift(self, rpt_reag_schema_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SchemaHeader threshold drift and integrity digest."""
        rpt_reag_schema_breaches = [x for x in rpt_reag_schema_obs if x < 21.0 or x > 131.0]
        rpt_reag_schema_digest_src = f"RPT:reag:SchemaHeader:{len(rpt_reag_schema_obs)}:{len(rpt_reag_schema_breaches)}"
        rpt_reag_schema_digest = hashlib.sha256(rpt_reag_schema_digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_reag_schema_ratio = round(len(rpt_reag_schema_breaches) / float(len(rpt_reag_schema_obs)), 4) if rpt_reag_schema_obs else 0.0
        return {
            "entity": "SchemaHeader",
            "total": len(rpt_reag_schema_obs),
            "breaches": len(rpt_reag_schema_breaches),
            "breach_ratio": rpt_reag_schema_ratio,
            "digest": rpt_reag_schema_digest,
        }

    def filter_schema_header_above_reag(self, min_compress_ratio: float = 28.0) -> List[ReportingReportAggregatorSchemaHeaderRecord]:
        """Return SchemaHeader records in report_aggregator where compress_ratio_reag >= threshold."""
        return [r for r in self._rpt_reag_schema_registry.values() if r.compress_ratio_reag >= min_compress_ratio]

    def export_schema_header_snapshot_reag(self) -> str:
        """Serialize SchemaHeader report_aggregator registry state as JSON snapshot."""
        rpt_reag_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_reag_stage,
                "compress_ratio": r.compress_ratio_reag,
                "score": r.compute_schema_header_score_reag(),
            }
            for r in self._rpt_reag_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "report_aggregator", "entity": "SchemaHeader", "rows": rpt_reag_schema_rows}, indent=2)

@dataclass
class ReportingReportAggregatorExportCursorRecord:
    """Analytical Report Aggregator record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_reag_stage: str = "READY"
    flush_ms_reag: float = 8.1
    rpt_reag_export_tags: List[str] = field(default_factory=lambda: ["RPT", "reag", "export_cursor"])
    rpt_reag_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_reag(self, weight: float = 1.34) -> float:
        """Evaluate reag weighted flush_ms score for ExportCursor."""
        rpt_reag_export_raw = (self.flush_ms_reag * weight) + 1.1
        rpt_reag_export_clamped = max(7.0, min(160.0, rpt_reag_export_raw))
        return round(rpt_reag_export_clamped, 4)

    def validate_export_cursor_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor report_aggregator invariants and flush_ms bounds [7.0, 160.0]."""
        rpt_reag_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_reag_export_issues.append("RPT-reag-04: missing export_cursor_id")
        if self.flush_ms_reag < 7.0 or self.flush_ms_reag > 160.0:
            rpt_reag_export_issues.append(f"RPT-reag-04: flush_ms={self.flush_ms_reag} outside [7.0, 160.0]")
        if self.reporting_reag_stage not in RPT_REPORT_AGGREGATOR_STATES:
            rpt_reag_export_issues.append(f"RPT-reag-04: invalid stage {self.reporting_reag_stage}")
        return len(rpt_reag_export_issues) == 0, rpt_reag_export_issues


class ReportingReportAggregatorExportCursorProcessor:
    """Analytical Report Aggregator processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 160
    RPT_EXPORT_CURSOR_FACTOR = 1.34

    def __init__(self):
        self._rpt_reag_export_registry: Dict[str, ReportingReportAggregatorExportCursorRecord] = {}
        self._rpt_reag_export_audit: List[str] = []

    def upsert_export_cursor_reag(self, rec_id: str, value: float, stage: str = "READY") -> ReportingReportAggregatorExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in report_aggregator."""
        rpt_reag_export_rec = ReportingReportAggregatorExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_reag_stage=stage,
            flush_ms_reag=float(value),
        )
        self._rpt_reag_export_registry[rec_id] = rpt_reag_export_rec
        self._rpt_reag_export_audit.append(f"RPT:reag:ExportCursor:{rec_id}={value:.2f}")
        return rpt_reag_export_rec

    def entropy_export_cursor_buckets(self, rpt_reag_export_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for ExportCursor."""
        if not rpt_reag_export_points:
            return {"entity": "ExportCursor", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        rpt_reag_export_lo, rpt_reag_export_hi = min(rpt_reag_export_points), max(rpt_reag_export_points)
        rpt_reag_export_span = (rpt_reag_export_hi - rpt_reag_export_lo) or 1.0
        rpt_reag_export_hist = [0] * bins
        for rpt_reag_export_p in rpt_reag_export_points:
            rpt_reag_export_bi = min(bins - 1, int(((rpt_reag_export_p - rpt_reag_export_lo) / rpt_reag_export_span) * bins))
            rpt_reag_export_hist[rpt_reag_export_bi] += 1
        rpt_reag_export_tot = float(len(rpt_reag_export_points))
        rpt_reag_export_ent = -sum((c / rpt_reag_export_tot) * math.log2(c / rpt_reag_export_tot) for c in rpt_reag_export_hist if c > 0)
        return {
            "entity": "ExportCursor",
            "bins": rpt_reag_export_hist,
            "entropy": round(rpt_reag_export_ent, 4),
        }

    def filter_export_cursor_above_reag(self, min_flush_ms: float = 17.5) -> List[ReportingReportAggregatorExportCursorRecord]:
        """Return ExportCursor records in report_aggregator where flush_ms_reag >= threshold."""
        return [r for r in self._rpt_reag_export_registry.values() if r.flush_ms_reag >= min_flush_ms]

    def export_export_cursor_snapshot_reag(self) -> str:
        """Serialize ExportCursor report_aggregator registry state as JSON snapshot."""
        rpt_reag_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_reag_stage,
                "flush_ms": r.flush_ms_reag,
                "score": r.compute_export_cursor_score_reag(),
            }
            for r in self._rpt_reag_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "report_aggregator", "entity": "ExportCursor", "rows": rpt_reag_export_rows}, indent=2)

@dataclass
class ReportingReportAggregatorPivotBucketRecord:
    """Analytical Report Aggregator record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_reag_stage: str = "PREPARING"
    rows_per_sec_reag: float = 18.5
    rpt_reag_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "reag", "pivot_bucket"])
    rpt_reag_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_reag(self, weight: float = 1.51) -> float:
        """Evaluate reag weighted rows_per_sec score for PivotBucket."""
        rpt_reag_pivot__raw = (self.rows_per_sec_reag * weight) + 0.5
        rpt_reag_pivot__clamped = max(18.0, min(189.0, rpt_reag_pivot__raw))
        return round(rpt_reag_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket report_aggregator invariants and rows_per_sec bounds [18.0, 189.0]."""
        rpt_reag_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_reag_pivot__issues.append("RPT-reag-05: missing pivot_bucket_id")
        if self.rows_per_sec_reag < 18.0 or self.rows_per_sec_reag > 189.0:
            rpt_reag_pivot__issues.append(f"RPT-reag-05: rows_per_sec={self.rows_per_sec_reag} outside [18.0, 189.0]")
        if self.reporting_reag_stage not in RPT_REPORT_AGGREGATOR_STATES:
            rpt_reag_pivot__issues.append(f"RPT-reag-05: invalid stage {self.reporting_reag_stage}")
        return len(rpt_reag_pivot__issues) == 0, rpt_reag_pivot__issues


class ReportingReportAggregatorPivotBucketProcessor:
    """Analytical Report Aggregator processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 189
    RPT_PIVOT_BUCKET_FACTOR = 1.51

    def __init__(self):
        self._rpt_reag_pivot__registry: Dict[str, ReportingReportAggregatorPivotBucketRecord] = {}
        self._rpt_reag_pivot__audit: List[str] = []

    def upsert_pivot_bucket_reag(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingReportAggregatorPivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in report_aggregator."""
        rpt_reag_pivot__rec = ReportingReportAggregatorPivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_reag_stage=stage,
            rows_per_sec_reag=float(value),
        )
        self._rpt_reag_pivot__registry[rec_id] = rpt_reag_pivot__rec
        self._rpt_reag_pivot__audit.append(f"RPT:reag:PivotBucket:{rec_id}={value:.2f}")
        return rpt_reag_pivot__rec

    def evaluate_pivot_bucket_cohort(self, rpt_reag_pivot__samples: List[float]) -> Dict[str, Any]:
        """Compute PivotBucket cohort dispersion and z-score outlier count."""
        if not rpt_reag_pivot__samples:
            return {"entity": "PivotBucket", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_reag_pivot__scaled = [round((v * self.RPT_PIVOT_BUCKET_FACTOR) + 0.5, 4) for v in rpt_reag_pivot__samples]
        rpt_reag_pivot__n = len(rpt_reag_pivot__scaled)
        rpt_reag_pivot__mean = sum(rpt_reag_pivot__scaled) / float(rpt_reag_pivot__n)
        rpt_reag_pivot__var = sum((x - rpt_reag_pivot__mean) ** 2 for x in rpt_reag_pivot__scaled) / float(rpt_reag_pivot__n)
        rpt_reag_pivot__std = math.sqrt(rpt_reag_pivot__var) or 1e-6
        rpt_reag_pivot__outliers = sum(1 for x in rpt_reag_pivot__scaled if abs(x - rpt_reag_pivot__mean) > 2.0 * rpt_reag_pivot__std)
        return {
            "entity": "PivotBucket",
            "metric": "rows_per_sec",
            "count": rpt_reag_pivot__n,
            "mean": round(rpt_reag_pivot__mean, 4),
            "std_dev": round(rpt_reag_pivot__std, 4),
            "outliers": rpt_reag_pivot__outliers,
        }

    def filter_pivot_bucket_above_reag(self, min_rows_per_sec: float = 32.0) -> List[ReportingReportAggregatorPivotBucketRecord]:
        """Return PivotBucket records in report_aggregator where rows_per_sec_reag >= threshold."""
        return [r for r in self._rpt_reag_pivot__registry.values() if r.rows_per_sec_reag >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_reag(self) -> str:
        """Serialize PivotBucket report_aggregator registry state as JSON snapshot."""
        rpt_reag_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_reag_stage,
                "rows_per_sec": r.rows_per_sec_reag,
                "score": r.compute_pivot_bucket_score_reag(),
            }
            for r in self._rpt_reag_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "report_aggregator", "entity": "PivotBucket", "rows": rpt_reag_pivot__rows}, indent=2)

@dataclass
class ReportingReportAggregatorScheduleCronRecord:
    """Analytical Report Aggregator record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_reag_stage: str = "STREAMING"
    chunk_kb_reag: float = 8.6
    rpt_reag_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "reag", "schedule_cron"])
    rpt_reag_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_reag(self, weight: float = 1.68) -> float:
        """Evaluate reag weighted chunk_kb score for ScheduleCron."""
        rpt_reag_schedu_raw = (self.chunk_kb_reag * weight) + 4.6
        rpt_reag_schedu_clamped = max(4.0, min(68.0, rpt_reag_schedu_raw))
        return round(rpt_reag_schedu_clamped, 4)

    def validate_schedule_cron_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron report_aggregator invariants and chunk_kb bounds [4.0, 68.0]."""
        rpt_reag_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_reag_schedu_issues.append("RPT-reag-06: missing schedule_cron_id")
        if self.chunk_kb_reag < 4.0 or self.chunk_kb_reag > 68.0:
            rpt_reag_schedu_issues.append(f"RPT-reag-06: chunk_kb={self.chunk_kb_reag} outside [4.0, 68.0]")
        if self.reporting_reag_stage not in RPT_REPORT_AGGREGATOR_STATES:
            rpt_reag_schedu_issues.append(f"RPT-reag-06: invalid stage {self.reporting_reag_stage}")
        return len(rpt_reag_schedu_issues) == 0, rpt_reag_schedu_issues


class ReportingReportAggregatorScheduleCronProcessor:
    """Analytical Report Aggregator processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 68
    RPT_SCHEDULE_CRON_FACTOR = 1.68

    def __init__(self):
        self._rpt_reag_schedu_registry: Dict[str, ReportingReportAggregatorScheduleCronRecord] = {}
        self._rpt_reag_schedu_audit: List[str] = []

    def upsert_schedule_cron_reag(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingReportAggregatorScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in report_aggregator."""
        rpt_reag_schedu_rec = ReportingReportAggregatorScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_reag_stage=stage,
            chunk_kb_reag=float(value),
        )
        self._rpt_reag_schedu_registry[rec_id] = rpt_reag_schedu_rec
        self._rpt_reag_schedu_audit.append(f"RPT:reag:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_reag_schedu_rec

    def smooth_schedule_cron_series(self, rpt_reag_schedu_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over ScheduleCron chunk_kb time series."""
        if not rpt_reag_schedu_series:
            return {"entity": "ScheduleCron", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        rpt_reag_schedu_ema = rpt_reag_schedu_series[0] * self.RPT_SCHEDULE_CRON_FACTOR
        rpt_reag_schedu_prev = rpt_reag_schedu_ema
        for rpt_reag_schedu_pt in rpt_reag_schedu_series[1:]:
            rpt_reag_schedu_prev = rpt_reag_schedu_ema
            rpt_reag_schedu_adj = (rpt_reag_schedu_pt * self.RPT_SCHEDULE_CRON_FACTOR) + 4.6
            rpt_reag_schedu_ema = (alpha * rpt_reag_schedu_adj) + ((1.0 - alpha) * rpt_reag_schedu_ema)
        return {
            "entity": "ScheduleCron",
            "metric": "chunk_kb",
            "ema": round(rpt_reag_schedu_ema, 4),
            "slope": round(rpt_reag_schedu_ema - rpt_reag_schedu_prev, 4),
        }

    def filter_schedule_cron_above_reag(self, min_chunk_kb: float = 21.5) -> List[ReportingReportAggregatorScheduleCronRecord]:
        """Return ScheduleCron records in report_aggregator where chunk_kb_reag >= threshold."""
        return [r for r in self._rpt_reag_schedu_registry.values() if r.chunk_kb_reag >= min_chunk_kb]

    def export_schedule_cron_snapshot_reag(self) -> str:
        """Serialize ScheduleCron report_aggregator registry state as JSON snapshot."""
        rpt_reag_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_reag_stage,
                "chunk_kb": r.chunk_kb_reag,
                "score": r.compute_schedule_cron_score_reag(),
            }
            for r in self._rpt_reag_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "report_aggregator", "entity": "ScheduleCron", "rows": rpt_reag_schedu_rows}, indent=2)
