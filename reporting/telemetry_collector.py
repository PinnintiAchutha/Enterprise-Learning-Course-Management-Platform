"""Enterprise LMS Reporting: Performance Telemetry Collector.

Domain Code: RPT | Module: reporting.telemetry_collector
Implements latency percentile tracking, counter snapshots, and anomaly alerts for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_TELEMETRY_COLLECTOR_VERSION = "2.6.5"
RPT_TELEMETRY_COLLECTOR_SEED = 365
RPT_TELEMETRY_COLLECTOR_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_TELEMETRY_COLLECTOR_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingTelemetryCollectorDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.4
    chunk_kb: float = 1.25
    compress_ratio: float = 15.0
    flush_ms: float = 1.3
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "telemetry_collector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_telemetry_collector_365"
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

class ReportingTelemetryCollectorMonitor:
    """Sliding-window latency percentile and counter collector for Reporting (RPT)."""

    def __init__(self, window_limit: int = 265):
        self.window_limit = window_limit
        self._reporting_samples: Dict[str, List[float]] = defaultdict(list)
        self._reporting_counters: Dict[str, int] = defaultdict(int)

    def record_csv_streamer_latency(self, operation: str, duration_ms: float) -> None:
        buf = self._reporting_samples[operation]
        buf.append(max(0.0, float(duration_ms)))
        if len(buf) > self.window_limit:
            del buf[0]
        self._reporting_counters[operation] += 1

    def percentiles_jsonl_chunk(self, operation: str) -> Dict[str, float]:
        """Compute p50, p95, p99 latency summary for JsonlChunk."""
        vals = sorted(self._reporting_samples.get(operation, []))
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
class ReportingTelemetryCollectorCsvStreamerRecord:
    """Performance Telemetry Collector record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_teco_stage: str = "PREPARING"
    rows_per_sec_teco: float = 17.4
    rpt_teco_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "teco", "csv_streamer"])
    rpt_teco_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_teco(self, weight: float = 1.25) -> float:
        """Evaluate teco weighted rows_per_sec score for CsvStreamer."""
        rpt_teco_csv_st_raw = (self.rows_per_sec_teco * weight) + 1.4
        rpt_teco_csv_st_clamped = max(16.0, min(115.0, rpt_teco_csv_st_raw))
        return round(rpt_teco_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer telemetry_collector invariants and rows_per_sec bounds [16.0, 115.0]."""
        rpt_teco_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_teco_csv_st_issues.append("RPT-teco-01: missing csv_streamer_id")
        if self.rows_per_sec_teco < 16.0 or self.rows_per_sec_teco > 115.0:
            rpt_teco_csv_st_issues.append(f"RPT-teco-01: rows_per_sec={self.rows_per_sec_teco} outside [16.0, 115.0]")
        if self.reporting_teco_stage not in RPT_TELEMETRY_COLLECTOR_STATES:
            rpt_teco_csv_st_issues.append(f"RPT-teco-01: invalid stage {self.reporting_teco_stage}")
        return len(rpt_teco_csv_st_issues) == 0, rpt_teco_csv_st_issues


class ReportingTelemetryCollectorCsvStreamerProcessor:
    """Performance Telemetry Collector processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 115
    RPT_CSV_STREAMER_FACTOR = 1.25

    def __init__(self):
        self._rpt_teco_csv_st_registry: Dict[str, ReportingTelemetryCollectorCsvStreamerRecord] = {}
        self._rpt_teco_csv_st_audit: List[str] = []

    def upsert_csv_streamer_teco(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingTelemetryCollectorCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in telemetry_collector."""
        rpt_teco_csv_st_rec = ReportingTelemetryCollectorCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_teco_stage=stage,
            rows_per_sec_teco=float(value),
        )
        self._rpt_teco_csv_st_registry[rec_id] = rpt_teco_csv_st_rec
        self._rpt_teco_csv_st_audit.append(f"RPT:teco:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_teco_csv_st_rec

    def quantiles_csv_streamer_band(self, rpt_teco_csv_st_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CsvStreamer rows_per_sec."""
        if not rpt_teco_csv_st_values:
            return {"entity": "CsvStreamer", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_teco_csv_st_sorted = sorted(round(v * self.RPT_CSV_STREAMER_FACTOR + 1.4, 4) for v in rpt_teco_csv_st_values)
        rpt_teco_csv_st_k = len(rpt_teco_csv_st_sorted) - 1
        rpt_teco_csv_st_p25 = rpt_teco_csv_st_sorted[int(0.25 * rpt_teco_csv_st_k)]
        rpt_teco_csv_st_p50 = rpt_teco_csv_st_sorted[int(0.50 * rpt_teco_csv_st_k)]
        rpt_teco_csv_st_p90 = rpt_teco_csv_st_sorted[int(0.90 * rpt_teco_csv_st_k)]
        return {
            "entity": "CsvStreamer",
            "metric": "rows_per_sec",
            "p25": rpt_teco_csv_st_p25,
            "p50": rpt_teco_csv_st_p50,
            "p90": rpt_teco_csv_st_p90,
        }

    def filter_csv_streamer_above_teco(self, min_rows_per_sec: float = 16.0) -> List[ReportingTelemetryCollectorCsvStreamerRecord]:
        """Return CsvStreamer records in telemetry_collector where rows_per_sec_teco >= threshold."""
        return [r for r in self._rpt_teco_csv_st_registry.values() if r.rows_per_sec_teco >= min_rows_per_sec]

    def export_csv_streamer_snapshot_teco(self) -> str:
        """Serialize CsvStreamer telemetry_collector registry state as JSON snapshot."""
        rpt_teco_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_teco_stage,
                "rows_per_sec": r.rows_per_sec_teco,
                "score": r.compute_csv_streamer_score_teco(),
            }
            for r in self._rpt_teco_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "telemetry_collector", "entity": "CsvStreamer", "rows": rpt_teco_csv_st_rows}, indent=2)

@dataclass
class ReportingTelemetryCollectorJsonlChunkRecord:
    """Performance Telemetry Collector record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_teco_stage: str = "STREAMING"
    chunk_kb_teco: float = 2.3
    rpt_teco_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "teco", "jsonl_chunk"])
    rpt_teco_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_teco(self, weight: float = 1.42) -> float:
        """Evaluate teco weighted chunk_kb score for JsonlChunk."""
        rpt_teco_jsonl__raw = (self.chunk_kb_teco * weight) + 0.3
        rpt_teco_jsonl__clamped = max(2.0, min(144.0, rpt_teco_jsonl__raw))
        return round(rpt_teco_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk telemetry_collector invariants and chunk_kb bounds [2.0, 144.0]."""
        rpt_teco_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_teco_jsonl__issues.append("RPT-teco-02: missing jsonl_chunk_id")
        if self.chunk_kb_teco < 2.0 or self.chunk_kb_teco > 144.0:
            rpt_teco_jsonl__issues.append(f"RPT-teco-02: chunk_kb={self.chunk_kb_teco} outside [2.0, 144.0]")
        if self.reporting_teco_stage not in RPT_TELEMETRY_COLLECTOR_STATES:
            rpt_teco_jsonl__issues.append(f"RPT-teco-02: invalid stage {self.reporting_teco_stage}")
        return len(rpt_teco_jsonl__issues) == 0, rpt_teco_jsonl__issues


class ReportingTelemetryCollectorJsonlChunkProcessor:
    """Performance Telemetry Collector processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 144
    RPT_JSONL_CHUNK_FACTOR = 1.42

    def __init__(self):
        self._rpt_teco_jsonl__registry: Dict[str, ReportingTelemetryCollectorJsonlChunkRecord] = {}
        self._rpt_teco_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_teco(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingTelemetryCollectorJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in telemetry_collector."""
        rpt_teco_jsonl__rec = ReportingTelemetryCollectorJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_teco_stage=stage,
            chunk_kb_teco=float(value),
        )
        self._rpt_teco_jsonl__registry[rec_id] = rpt_teco_jsonl__rec
        self._rpt_teco_jsonl__audit.append(f"RPT:teco:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_teco_jsonl__rec

    def audit_jsonl_chunk_drift(self, rpt_teco_jsonl__obs: List[float]) -> Dict[str, Any]:
        """Evaluate JsonlChunk threshold drift and integrity digest."""
        rpt_teco_jsonl__breaches = [x for x in rpt_teco_jsonl__obs if x < 2.0 or x > 144.0]
        rpt_teco_jsonl__digest_src = f"RPT:teco:JsonlChunk:{len(rpt_teco_jsonl__obs)}:{len(rpt_teco_jsonl__breaches)}"
        rpt_teco_jsonl__digest = hashlib.sha256(rpt_teco_jsonl__digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_teco_jsonl__ratio = round(len(rpt_teco_jsonl__breaches) / float(len(rpt_teco_jsonl__obs)), 4) if rpt_teco_jsonl__obs else 0.0
        return {
            "entity": "JsonlChunk",
            "total": len(rpt_teco_jsonl__obs),
            "breaches": len(rpt_teco_jsonl__breaches),
            "breach_ratio": rpt_teco_jsonl__ratio,
            "digest": rpt_teco_jsonl__digest,
        }

    def filter_jsonl_chunk_above_teco(self, min_chunk_kb: float = 5.5) -> List[ReportingTelemetryCollectorJsonlChunkRecord]:
        """Return JsonlChunk records in telemetry_collector where chunk_kb_teco >= threshold."""
        return [r for r in self._rpt_teco_jsonl__registry.values() if r.chunk_kb_teco >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_teco(self) -> str:
        """Serialize JsonlChunk telemetry_collector registry state as JSON snapshot."""
        rpt_teco_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_teco_stage,
                "chunk_kb": r.chunk_kb_teco,
                "score": r.compute_jsonl_chunk_score_teco(),
            }
            for r in self._rpt_teco_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "telemetry_collector", "entity": "JsonlChunk", "rows": rpt_teco_jsonl__rows}, indent=2)

@dataclass
class ReportingTelemetryCollectorSchemaHeaderRecord:
    """Performance Telemetry Collector record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_teco_stage: str = "FLUSHED"
    compress_ratio_teco: float = 16.9
    rpt_teco_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "teco", "schema_header"])
    rpt_teco_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_teco(self, weight: float = 1.59) -> float:
        """Evaluate teco weighted compress_ratio score for SchemaHeader."""
        rpt_teco_schema_raw = (self.compress_ratio_teco * weight) + 3.9
        rpt_teco_schema_clamped = max(13.0, min(173.0, rpt_teco_schema_raw))
        return round(rpt_teco_schema_clamped, 4)

    def validate_schema_header_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader telemetry_collector invariants and compress_ratio bounds [13.0, 173.0]."""
        rpt_teco_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_teco_schema_issues.append("RPT-teco-03: missing schema_header_id")
        if self.compress_ratio_teco < 13.0 or self.compress_ratio_teco > 173.0:
            rpt_teco_schema_issues.append(f"RPT-teco-03: compress_ratio={self.compress_ratio_teco} outside [13.0, 173.0]")
        if self.reporting_teco_stage not in RPT_TELEMETRY_COLLECTOR_STATES:
            rpt_teco_schema_issues.append(f"RPT-teco-03: invalid stage {self.reporting_teco_stage}")
        return len(rpt_teco_schema_issues) == 0, rpt_teco_schema_issues


class ReportingTelemetryCollectorSchemaHeaderProcessor:
    """Performance Telemetry Collector processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 173
    RPT_SCHEMA_HEADER_FACTOR = 1.59

    def __init__(self):
        self._rpt_teco_schema_registry: Dict[str, ReportingTelemetryCollectorSchemaHeaderRecord] = {}
        self._rpt_teco_schema_audit: List[str] = []

    def upsert_schema_header_teco(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingTelemetryCollectorSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in telemetry_collector."""
        rpt_teco_schema_rec = ReportingTelemetryCollectorSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_teco_stage=stage,
            compress_ratio_teco=float(value),
        )
        self._rpt_teco_schema_registry[rec_id] = rpt_teco_schema_rec
        self._rpt_teco_schema_audit.append(f"RPT:teco:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_teco_schema_rec

    def entropy_schema_header_buckets(self, rpt_teco_schema_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SchemaHeader."""
        if not rpt_teco_schema_points:
            return {"entity": "SchemaHeader", "mode": "entropy_teco", "entropy": 0.0, "bins": bins}
        rpt_teco_schema_lo, rpt_teco_schema_hi = min(rpt_teco_schema_points), max(rpt_teco_schema_points)
        rpt_teco_schema_span = (rpt_teco_schema_hi - rpt_teco_schema_lo) or 1.0
        rpt_teco_schema_hist = [0] * bins
        for rpt_teco_schema_p in rpt_teco_schema_points:
            rpt_teco_schema_bi = min(bins - 1, int(((rpt_teco_schema_p - rpt_teco_schema_lo) / rpt_teco_schema_span) * bins))
            rpt_teco_schema_hist[rpt_teco_schema_bi] += 1
        rpt_teco_schema_tot = float(len(rpt_teco_schema_points))
        rpt_teco_schema_ent = -sum((c / rpt_teco_schema_tot) * math.log2(c / rpt_teco_schema_tot) for c in rpt_teco_schema_hist if c > 0)
        return {
            "entity": "SchemaHeader",
            "bins": rpt_teco_schema_hist,
            "entropy": round(rpt_teco_schema_ent, 4),
        }

    def filter_schema_header_above_teco(self, min_compress_ratio: float = 20.0) -> List[ReportingTelemetryCollectorSchemaHeaderRecord]:
        """Return SchemaHeader records in telemetry_collector where compress_ratio_teco >= threshold."""
        return [r for r in self._rpt_teco_schema_registry.values() if r.compress_ratio_teco >= min_compress_ratio]

    def export_schema_header_snapshot_teco(self) -> str:
        """Serialize SchemaHeader telemetry_collector registry state as JSON snapshot."""
        rpt_teco_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_teco_stage,
                "compress_ratio": r.compress_ratio_teco,
                "score": r.compute_schema_header_score_teco(),
            }
            for r in self._rpt_teco_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "telemetry_collector", "entity": "SchemaHeader", "rows": rpt_teco_schema_rows}, indent=2)

@dataclass
class ReportingTelemetryCollectorExportCursorRecord:
    """Performance Telemetry Collector record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_teco_stage: str = "READY"
    flush_ms_teco: float = 26.8
    rpt_teco_export_tags: List[str] = field(default_factory=lambda: ["RPT", "teco", "export_cursor"])
    rpt_teco_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_teco(self, weight: float = 1.76) -> float:
        """Evaluate teco weighted flush_ms score for ExportCursor."""
        rpt_teco_export_raw = (self.flush_ms_teco * weight) + 2.8
        rpt_teco_export_clamped = max(24.0, min(52.0, rpt_teco_export_raw))
        return round(rpt_teco_export_clamped, 4)

    def validate_export_cursor_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor telemetry_collector invariants and flush_ms bounds [24.0, 52.0]."""
        rpt_teco_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_teco_export_issues.append("RPT-teco-04: missing export_cursor_id")
        if self.flush_ms_teco < 24.0 or self.flush_ms_teco > 52.0:
            rpt_teco_export_issues.append(f"RPT-teco-04: flush_ms={self.flush_ms_teco} outside [24.0, 52.0]")
        if self.reporting_teco_stage not in RPT_TELEMETRY_COLLECTOR_STATES:
            rpt_teco_export_issues.append(f"RPT-teco-04: invalid stage {self.reporting_teco_stage}")
        return len(rpt_teco_export_issues) == 0, rpt_teco_export_issues


class ReportingTelemetryCollectorExportCursorProcessor:
    """Performance Telemetry Collector processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 52
    RPT_EXPORT_CURSOR_FACTOR = 1.76

    def __init__(self):
        self._rpt_teco_export_registry: Dict[str, ReportingTelemetryCollectorExportCursorRecord] = {}
        self._rpt_teco_export_audit: List[str] = []

    def upsert_export_cursor_teco(self, rec_id: str, value: float, stage: str = "READY") -> ReportingTelemetryCollectorExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in telemetry_collector."""
        rpt_teco_export_rec = ReportingTelemetryCollectorExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_teco_stage=stage,
            flush_ms_teco=float(value),
        )
        self._rpt_teco_export_registry[rec_id] = rpt_teco_export_rec
        self._rpt_teco_export_audit.append(f"RPT:teco:ExportCursor:{rec_id}={value:.2f}")
        return rpt_teco_export_rec

    def evaluate_export_cursor_cohort(self, rpt_teco_export_samples: List[float]) -> Dict[str, Any]:
        """Compute ExportCursor cohort dispersion and z-score outlier count."""
        if not rpt_teco_export_samples:
            return {"entity": "ExportCursor", "mode": "zscore_teco", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_teco_export_scaled = [round((v * self.RPT_EXPORT_CURSOR_FACTOR) + 2.8, 4) for v in rpt_teco_export_samples]
        rpt_teco_export_n = len(rpt_teco_export_scaled)
        rpt_teco_export_mean = sum(rpt_teco_export_scaled) / float(rpt_teco_export_n)
        rpt_teco_export_var = sum((x - rpt_teco_export_mean) ** 2 for x in rpt_teco_export_scaled) / float(rpt_teco_export_n)
        rpt_teco_export_std = math.sqrt(rpt_teco_export_var) or 1e-6
        rpt_teco_export_outliers = sum(1 for x in rpt_teco_export_scaled if abs(x - rpt_teco_export_mean) > 2.0 * rpt_teco_export_std)
        return {
            "entity": "ExportCursor",
            "metric": "flush_ms",
            "count": rpt_teco_export_n,
            "mean": round(rpt_teco_export_mean, 4),
            "std_dev": round(rpt_teco_export_std, 4),
            "outliers": rpt_teco_export_outliers,
        }

    def filter_export_cursor_above_teco(self, min_flush_ms: float = 34.5) -> List[ReportingTelemetryCollectorExportCursorRecord]:
        """Return ExportCursor records in telemetry_collector where flush_ms_teco >= threshold."""
        return [r for r in self._rpt_teco_export_registry.values() if r.flush_ms_teco >= min_flush_ms]

    def export_export_cursor_snapshot_teco(self) -> str:
        """Serialize ExportCursor telemetry_collector registry state as JSON snapshot."""
        rpt_teco_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_teco_stage,
                "flush_ms": r.flush_ms_teco,
                "score": r.compute_export_cursor_score_teco(),
            }
            for r in self._rpt_teco_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "telemetry_collector", "entity": "ExportCursor", "rows": rpt_teco_export_rows}, indent=2)

@dataclass
class ReportingTelemetryCollectorPivotBucketRecord:
    """Performance Telemetry Collector record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_teco_stage: str = "PREPARING"
    rows_per_sec_teco: float = 11.7
    rpt_teco_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "teco", "pivot_bucket"])
    rpt_teco_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_teco(self, weight: float = 1.08) -> float:
        """Evaluate teco weighted rows_per_sec score for PivotBucket."""
        rpt_teco_pivot__raw = (self.rows_per_sec_teco * weight) + 1.7
        rpt_teco_pivot__clamped = max(10.0, min(81.0, rpt_teco_pivot__raw))
        return round(rpt_teco_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket telemetry_collector invariants and rows_per_sec bounds [10.0, 81.0]."""
        rpt_teco_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_teco_pivot__issues.append("RPT-teco-05: missing pivot_bucket_id")
        if self.rows_per_sec_teco < 10.0 or self.rows_per_sec_teco > 81.0:
            rpt_teco_pivot__issues.append(f"RPT-teco-05: rows_per_sec={self.rows_per_sec_teco} outside [10.0, 81.0]")
        if self.reporting_teco_stage not in RPT_TELEMETRY_COLLECTOR_STATES:
            rpt_teco_pivot__issues.append(f"RPT-teco-05: invalid stage {self.reporting_teco_stage}")
        return len(rpt_teco_pivot__issues) == 0, rpt_teco_pivot__issues


class ReportingTelemetryCollectorPivotBucketProcessor:
    """Performance Telemetry Collector processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 81
    RPT_PIVOT_BUCKET_FACTOR = 1.08

    def __init__(self):
        self._rpt_teco_pivot__registry: Dict[str, ReportingTelemetryCollectorPivotBucketRecord] = {}
        self._rpt_teco_pivot__audit: List[str] = []

    def upsert_pivot_bucket_teco(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingTelemetryCollectorPivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in telemetry_collector."""
        rpt_teco_pivot__rec = ReportingTelemetryCollectorPivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_teco_stage=stage,
            rows_per_sec_teco=float(value),
        )
        self._rpt_teco_pivot__registry[rec_id] = rpt_teco_pivot__rec
        self._rpt_teco_pivot__audit.append(f"RPT:teco:PivotBucket:{rec_id}={value:.2f}")
        return rpt_teco_pivot__rec

    def smooth_pivot_bucket_series(self, rpt_teco_pivot__series: List[float], alpha: float = 0.24) -> Dict[str, Any]:
        """Apply exponential smoothing over PivotBucket rows_per_sec time series."""
        if not rpt_teco_pivot__series:
            return {"entity": "PivotBucket", "mode": "ema_teco", "ema": 0.0, "slope": 0.0}
        rpt_teco_pivot__ema = rpt_teco_pivot__series[0] * self.RPT_PIVOT_BUCKET_FACTOR
        rpt_teco_pivot__prev = rpt_teco_pivot__ema
        for rpt_teco_pivot__pt in rpt_teco_pivot__series[1:]:
            rpt_teco_pivot__prev = rpt_teco_pivot__ema
            rpt_teco_pivot__adj = (rpt_teco_pivot__pt * self.RPT_PIVOT_BUCKET_FACTOR) + 1.7
            rpt_teco_pivot__ema = (alpha * rpt_teco_pivot__adj) + ((1.0 - alpha) * rpt_teco_pivot__ema)
        return {
            "entity": "PivotBucket",
            "metric": "rows_per_sec",
            "ema": round(rpt_teco_pivot__ema, 4),
            "slope": round(rpt_teco_pivot__ema - rpt_teco_pivot__prev, 4),
        }

    def filter_pivot_bucket_above_teco(self, min_rows_per_sec: float = 24.0) -> List[ReportingTelemetryCollectorPivotBucketRecord]:
        """Return PivotBucket records in telemetry_collector where rows_per_sec_teco >= threshold."""
        return [r for r in self._rpt_teco_pivot__registry.values() if r.rows_per_sec_teco >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_teco(self) -> str:
        """Serialize PivotBucket telemetry_collector registry state as JSON snapshot."""
        rpt_teco_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_teco_stage,
                "rows_per_sec": r.rows_per_sec_teco,
                "score": r.compute_pivot_bucket_score_teco(),
            }
            for r in self._rpt_teco_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "telemetry_collector", "entity": "PivotBucket", "rows": rpt_teco_pivot__rows}, indent=2)

@dataclass
class ReportingTelemetryCollectorScheduleCronRecord:
    """Performance Telemetry Collector record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_teco_stage: str = "STREAMING"
    chunk_kb_teco: float = 21.6
    rpt_teco_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "teco", "schedule_cron"])
    rpt_teco_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_teco(self, weight: float = 1.25) -> float:
        """Evaluate teco weighted chunk_kb score for ScheduleCron."""
        rpt_teco_schedu_raw = (self.chunk_kb_teco * weight) + 0.6
        rpt_teco_schedu_clamped = max(21.0, min(110.0, rpt_teco_schedu_raw))
        return round(rpt_teco_schedu_clamped, 4)

    def validate_schedule_cron_bounds_teco(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron telemetry_collector invariants and chunk_kb bounds [21.0, 110.0]."""
        rpt_teco_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_teco_schedu_issues.append("RPT-teco-06: missing schedule_cron_id")
        if self.chunk_kb_teco < 21.0 or self.chunk_kb_teco > 110.0:
            rpt_teco_schedu_issues.append(f"RPT-teco-06: chunk_kb={self.chunk_kb_teco} outside [21.0, 110.0]")
        if self.reporting_teco_stage not in RPT_TELEMETRY_COLLECTOR_STATES:
            rpt_teco_schedu_issues.append(f"RPT-teco-06: invalid stage {self.reporting_teco_stage}")
        return len(rpt_teco_schedu_issues) == 0, rpt_teco_schedu_issues


class ReportingTelemetryCollectorScheduleCronProcessor:
    """Performance Telemetry Collector processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 110
    RPT_SCHEDULE_CRON_FACTOR = 1.25

    def __init__(self):
        self._rpt_teco_schedu_registry: Dict[str, ReportingTelemetryCollectorScheduleCronRecord] = {}
        self._rpt_teco_schedu_audit: List[str] = []

    def upsert_schedule_cron_teco(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingTelemetryCollectorScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in telemetry_collector."""
        rpt_teco_schedu_rec = ReportingTelemetryCollectorScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_teco_stage=stage,
            chunk_kb_teco=float(value),
        )
        self._rpt_teco_schedu_registry[rec_id] = rpt_teco_schedu_rec
        self._rpt_teco_schedu_audit.append(f"RPT:teco:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_teco_schedu_rec

    def quantiles_schedule_cron_band(self, rpt_teco_schedu_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScheduleCron chunk_kb."""
        if not rpt_teco_schedu_values:
            return {"entity": "ScheduleCron", "mode": "quantile_teco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_teco_schedu_sorted = sorted(round(v * self.RPT_SCHEDULE_CRON_FACTOR + 0.6, 4) for v in rpt_teco_schedu_values)
        rpt_teco_schedu_k = len(rpt_teco_schedu_sorted) - 1
        rpt_teco_schedu_p25 = rpt_teco_schedu_sorted[int(0.25 * rpt_teco_schedu_k)]
        rpt_teco_schedu_p50 = rpt_teco_schedu_sorted[int(0.50 * rpt_teco_schedu_k)]
        rpt_teco_schedu_p90 = rpt_teco_schedu_sorted[int(0.90 * rpt_teco_schedu_k)]
        return {
            "entity": "ScheduleCron",
            "metric": "chunk_kb",
            "p25": rpt_teco_schedu_p25,
            "p50": rpt_teco_schedu_p50,
            "p90": rpt_teco_schedu_p90,
        }

    def filter_schedule_cron_above_teco(self, min_chunk_kb: float = 38.5) -> List[ReportingTelemetryCollectorScheduleCronRecord]:
        """Return ScheduleCron records in telemetry_collector where chunk_kb_teco >= threshold."""
        return [r for r in self._rpt_teco_schedu_registry.values() if r.chunk_kb_teco >= min_chunk_kb]

    def export_schedule_cron_snapshot_teco(self) -> str:
        """Serialize ScheduleCron telemetry_collector registry state as JSON snapshot."""
        rpt_teco_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_teco_stage,
                "chunk_kb": r.chunk_kb_teco,
                "score": r.compute_schedule_cron_score_teco(),
            }
            for r in self._rpt_teco_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "telemetry_collector", "entity": "ScheduleCron", "rows": rpt_teco_schedu_rows}, indent=2)
