"""Enterprise LMS Reporting: Business Invariant Validator.

Domain Code: RPT | Module: reporting.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_VALIDATION_PIPELINE_VERSION = "2.6.9"
RPT_VALIDATION_PIPELINE_SEED = 309
RPT_VALIDATION_PIPELINE_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_VALIDATION_PIPELINE_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingValidationPipelineDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.34
    chunk_kb: float = 1.45
    compress_ratio: float = 49.0
    flush_ms: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_validation_pipeline_309"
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

class ReportingValidationPipelineService:
    """Specialized Business Invariant Validator controller for Reporting (RPT)."""

    def __init__(self, capacity: int = 409):
        self.capacity = capacity
        self._reporting_validation_pipeline_items: Dict[str, ReportingValidationPipelineDescriptor] = {}
        self._reporting_validation_pipeline_events: List[str] = []

    def register_csv_streamer_rpt(self, item: ReportingValidationPipelineDescriptor) -> ReportingValidationPipelineDescriptor:
        """Register CsvStreamer descriptor inside Reporting validation_pipeline."""
        uid = item.reporting_uid
        self._reporting_validation_pipeline_items[uid] = item
        self._reporting_validation_pipeline_events.append(f"RPT:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_jsonl_chunk_rpt(self) -> Dict[str, Any]:
        """Summarize rows_per_sec and chunk_kb across registered JsonlChunk records."""
        items = list(self._reporting_validation_pipeline_items.values())
        if not items:
            return {"domain": "reporting", "archetype": "validation_pipeline", "count": 0, "rows_per_sec_avg": 0.0}
        avg_m0 = sum(getattr(it, "rows_per_sec", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "chunk_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "reporting",
            "archetype": "validation_pipeline",
            "count": len(items),
            "rows_per_sec_avg": round(avg_m0, 4),
            "chunk_kb_avg": round(avg_m1, 4),
        }

@dataclass
class ReportingValidationPipelineCsvStreamerRecord:
    """Business Invariant Validator record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_vapi_stage: str = "PREPARING"
    rows_per_sec_vapi: float = 13.4
    rpt_vapi_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "vapi", "csv_streamer"])
    rpt_vapi_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_vapi(self, weight: float = 1.54) -> float:
        """Evaluate vapi weighted rows_per_sec score for CsvStreamer."""
        rpt_vapi_csv_st_raw = (self.rows_per_sec_vapi * weight) + 3.4
        rpt_vapi_csv_st_clamped = max(10.0, min(59.0, rpt_vapi_csv_st_raw))
        return round(rpt_vapi_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer validation_pipeline invariants and rows_per_sec bounds [10.0, 59.0]."""
        rpt_vapi_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_vapi_csv_st_issues.append("RPT-vapi-01: missing csv_streamer_id")
        if self.rows_per_sec_vapi < 10.0 or self.rows_per_sec_vapi > 59.0:
            rpt_vapi_csv_st_issues.append(f"RPT-vapi-01: rows_per_sec={self.rows_per_sec_vapi} outside [10.0, 59.0]")
        if self.reporting_vapi_stage not in RPT_VALIDATION_PIPELINE_STATES:
            rpt_vapi_csv_st_issues.append(f"RPT-vapi-01: invalid stage {self.reporting_vapi_stage}")
        return len(rpt_vapi_csv_st_issues) == 0, rpt_vapi_csv_st_issues


class ReportingValidationPipelineCsvStreamerProcessor:
    """Business Invariant Validator processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 59
    RPT_CSV_STREAMER_FACTOR = 1.54

    def __init__(self):
        self._rpt_vapi_csv_st_registry: Dict[str, ReportingValidationPipelineCsvStreamerRecord] = {}
        self._rpt_vapi_csv_st_audit: List[str] = []

    def upsert_csv_streamer_vapi(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingValidationPipelineCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in validation_pipeline."""
        rpt_vapi_csv_st_rec = ReportingValidationPipelineCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_vapi_stage=stage,
            rows_per_sec_vapi=float(value),
        )
        self._rpt_vapi_csv_st_registry[rec_id] = rpt_vapi_csv_st_rec
        self._rpt_vapi_csv_st_audit.append(f"RPT:vapi:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_vapi_csv_st_rec

    def entropy_csv_streamer_buckets(self, rpt_vapi_csv_st_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CsvStreamer."""
        if not rpt_vapi_csv_st_points:
            return {"entity": "CsvStreamer", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        rpt_vapi_csv_st_lo, rpt_vapi_csv_st_hi = min(rpt_vapi_csv_st_points), max(rpt_vapi_csv_st_points)
        rpt_vapi_csv_st_span = (rpt_vapi_csv_st_hi - rpt_vapi_csv_st_lo) or 1.0
        rpt_vapi_csv_st_hist = [0] * bins
        for rpt_vapi_csv_st_p in rpt_vapi_csv_st_points:
            rpt_vapi_csv_st_bi = min(bins - 1, int(((rpt_vapi_csv_st_p - rpt_vapi_csv_st_lo) / rpt_vapi_csv_st_span) * bins))
            rpt_vapi_csv_st_hist[rpt_vapi_csv_st_bi] += 1
        rpt_vapi_csv_st_tot = float(len(rpt_vapi_csv_st_points))
        rpt_vapi_csv_st_ent = -sum((c / rpt_vapi_csv_st_tot) * math.log2(c / rpt_vapi_csv_st_tot) for c in rpt_vapi_csv_st_hist if c > 0)
        return {
            "entity": "CsvStreamer",
            "bins": rpt_vapi_csv_st_hist,
            "entropy": round(rpt_vapi_csv_st_ent, 4),
        }

    def filter_csv_streamer_above_vapi(self, min_rows_per_sec: float = 10.0) -> List[ReportingValidationPipelineCsvStreamerRecord]:
        """Return CsvStreamer records in validation_pipeline where rows_per_sec_vapi >= threshold."""
        return [r for r in self._rpt_vapi_csv_st_registry.values() if r.rows_per_sec_vapi >= min_rows_per_sec]

    def export_csv_streamer_snapshot_vapi(self) -> str:
        """Serialize CsvStreamer validation_pipeline registry state as JSON snapshot."""
        rpt_vapi_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_vapi_stage,
                "rows_per_sec": r.rows_per_sec_vapi,
                "score": r.compute_csv_streamer_score_vapi(),
            }
            for r in self._rpt_vapi_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "validation_pipeline", "entity": "CsvStreamer", "rows": rpt_vapi_csv_st_rows}, indent=2)

@dataclass
class ReportingValidationPipelineJsonlChunkRecord:
    """Business Invariant Validator record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_vapi_stage: str = "STREAMING"
    chunk_kb_vapi: float = 22.4
    rpt_vapi_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "vapi", "jsonl_chunk"])
    rpt_vapi_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_vapi(self, weight: float = 1.71) -> float:
        """Evaluate vapi weighted chunk_kb score for JsonlChunk."""
        rpt_vapi_jsonl__raw = (self.chunk_kb_vapi * weight) + 1.4
        rpt_vapi_jsonl__clamped = max(21.0, min(88.0, rpt_vapi_jsonl__raw))
        return round(rpt_vapi_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk validation_pipeline invariants and chunk_kb bounds [21.0, 88.0]."""
        rpt_vapi_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_vapi_jsonl__issues.append("RPT-vapi-02: missing jsonl_chunk_id")
        if self.chunk_kb_vapi < 21.0 or self.chunk_kb_vapi > 88.0:
            rpt_vapi_jsonl__issues.append(f"RPT-vapi-02: chunk_kb={self.chunk_kb_vapi} outside [21.0, 88.0]")
        if self.reporting_vapi_stage not in RPT_VALIDATION_PIPELINE_STATES:
            rpt_vapi_jsonl__issues.append(f"RPT-vapi-02: invalid stage {self.reporting_vapi_stage}")
        return len(rpt_vapi_jsonl__issues) == 0, rpt_vapi_jsonl__issues


class ReportingValidationPipelineJsonlChunkProcessor:
    """Business Invariant Validator processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 88
    RPT_JSONL_CHUNK_FACTOR = 1.71

    def __init__(self):
        self._rpt_vapi_jsonl__registry: Dict[str, ReportingValidationPipelineJsonlChunkRecord] = {}
        self._rpt_vapi_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_vapi(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingValidationPipelineJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in validation_pipeline."""
        rpt_vapi_jsonl__rec = ReportingValidationPipelineJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_vapi_stage=stage,
            chunk_kb_vapi=float(value),
        )
        self._rpt_vapi_jsonl__registry[rec_id] = rpt_vapi_jsonl__rec
        self._rpt_vapi_jsonl__audit.append(f"RPT:vapi:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_vapi_jsonl__rec

    def evaluate_jsonl_chunk_cohort(self, rpt_vapi_jsonl__samples: List[float]) -> Dict[str, Any]:
        """Compute JsonlChunk cohort dispersion and z-score outlier count."""
        if not rpt_vapi_jsonl__samples:
            return {"entity": "JsonlChunk", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_vapi_jsonl__scaled = [round((v * self.RPT_JSONL_CHUNK_FACTOR) + 1.4, 4) for v in rpt_vapi_jsonl__samples]
        rpt_vapi_jsonl__n = len(rpt_vapi_jsonl__scaled)
        rpt_vapi_jsonl__mean = sum(rpt_vapi_jsonl__scaled) / float(rpt_vapi_jsonl__n)
        rpt_vapi_jsonl__var = sum((x - rpt_vapi_jsonl__mean) ** 2 for x in rpt_vapi_jsonl__scaled) / float(rpt_vapi_jsonl__n)
        rpt_vapi_jsonl__std = math.sqrt(rpt_vapi_jsonl__var) or 1e-6
        rpt_vapi_jsonl__outliers = sum(1 for x in rpt_vapi_jsonl__scaled if abs(x - rpt_vapi_jsonl__mean) > 2.0 * rpt_vapi_jsonl__std)
        return {
            "entity": "JsonlChunk",
            "metric": "chunk_kb",
            "count": rpt_vapi_jsonl__n,
            "mean": round(rpt_vapi_jsonl__mean, 4),
            "std_dev": round(rpt_vapi_jsonl__std, 4),
            "outliers": rpt_vapi_jsonl__outliers,
        }

    def filter_jsonl_chunk_above_vapi(self, min_chunk_kb: float = 24.5) -> List[ReportingValidationPipelineJsonlChunkRecord]:
        """Return JsonlChunk records in validation_pipeline where chunk_kb_vapi >= threshold."""
        return [r for r in self._rpt_vapi_jsonl__registry.values() if r.chunk_kb_vapi >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_vapi(self) -> str:
        """Serialize JsonlChunk validation_pipeline registry state as JSON snapshot."""
        rpt_vapi_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_vapi_stage,
                "chunk_kb": r.chunk_kb_vapi,
                "score": r.compute_jsonl_chunk_score_vapi(),
            }
            for r in self._rpt_vapi_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "validation_pipeline", "entity": "JsonlChunk", "rows": rpt_vapi_jsonl__rows}, indent=2)

@dataclass
class ReportingValidationPipelineSchemaHeaderRecord:
    """Business Invariant Validator record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_vapi_stage: str = "FLUSHED"
    compress_ratio_vapi: float = 11.1
    rpt_vapi_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "vapi", "schema_header"])
    rpt_vapi_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_vapi(self, weight: float = 1.03) -> float:
        """Evaluate vapi weighted compress_ratio score for SchemaHeader."""
        rpt_vapi_schema_raw = (self.compress_ratio_vapi * weight) + 4.1
        rpt_vapi_schema_clamped = max(7.0, min(117.0, rpt_vapi_schema_raw))
        return round(rpt_vapi_schema_clamped, 4)

    def validate_schema_header_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader validation_pipeline invariants and compress_ratio bounds [7.0, 117.0]."""
        rpt_vapi_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_vapi_schema_issues.append("RPT-vapi-03: missing schema_header_id")
        if self.compress_ratio_vapi < 7.0 or self.compress_ratio_vapi > 117.0:
            rpt_vapi_schema_issues.append(f"RPT-vapi-03: compress_ratio={self.compress_ratio_vapi} outside [7.0, 117.0]")
        if self.reporting_vapi_stage not in RPT_VALIDATION_PIPELINE_STATES:
            rpt_vapi_schema_issues.append(f"RPT-vapi-03: invalid stage {self.reporting_vapi_stage}")
        return len(rpt_vapi_schema_issues) == 0, rpt_vapi_schema_issues


class ReportingValidationPipelineSchemaHeaderProcessor:
    """Business Invariant Validator processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 117
    RPT_SCHEMA_HEADER_FACTOR = 1.03

    def __init__(self):
        self._rpt_vapi_schema_registry: Dict[str, ReportingValidationPipelineSchemaHeaderRecord] = {}
        self._rpt_vapi_schema_audit: List[str] = []

    def upsert_schema_header_vapi(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingValidationPipelineSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in validation_pipeline."""
        rpt_vapi_schema_rec = ReportingValidationPipelineSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_vapi_stage=stage,
            compress_ratio_vapi=float(value),
        )
        self._rpt_vapi_schema_registry[rec_id] = rpt_vapi_schema_rec
        self._rpt_vapi_schema_audit.append(f"RPT:vapi:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_vapi_schema_rec

    def smooth_schema_header_series(self, rpt_vapi_schema_series: List[float], alpha: float = 0.26) -> Dict[str, Any]:
        """Apply exponential smoothing over SchemaHeader compress_ratio time series."""
        if not rpt_vapi_schema_series:
            return {"entity": "SchemaHeader", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        rpt_vapi_schema_ema = rpt_vapi_schema_series[0] * self.RPT_SCHEMA_HEADER_FACTOR
        rpt_vapi_schema_prev = rpt_vapi_schema_ema
        for rpt_vapi_schema_pt in rpt_vapi_schema_series[1:]:
            rpt_vapi_schema_prev = rpt_vapi_schema_ema
            rpt_vapi_schema_adj = (rpt_vapi_schema_pt * self.RPT_SCHEMA_HEADER_FACTOR) + 4.1
            rpt_vapi_schema_ema = (alpha * rpt_vapi_schema_adj) + ((1.0 - alpha) * rpt_vapi_schema_ema)
        return {
            "entity": "SchemaHeader",
            "metric": "compress_ratio",
            "ema": round(rpt_vapi_schema_ema, 4),
            "slope": round(rpt_vapi_schema_ema - rpt_vapi_schema_prev, 4),
        }

    def filter_schema_header_above_vapi(self, min_compress_ratio: float = 14.0) -> List[ReportingValidationPipelineSchemaHeaderRecord]:
        """Return SchemaHeader records in validation_pipeline where compress_ratio_vapi >= threshold."""
        return [r for r in self._rpt_vapi_schema_registry.values() if r.compress_ratio_vapi >= min_compress_ratio]

    def export_schema_header_snapshot_vapi(self) -> str:
        """Serialize SchemaHeader validation_pipeline registry state as JSON snapshot."""
        rpt_vapi_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_vapi_stage,
                "compress_ratio": r.compress_ratio_vapi,
                "score": r.compute_schema_header_score_vapi(),
            }
            for r in self._rpt_vapi_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "validation_pipeline", "entity": "SchemaHeader", "rows": rpt_vapi_schema_rows}, indent=2)

@dataclass
class ReportingValidationPipelineExportCursorRecord:
    """Business Invariant Validator record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_vapi_stage: str = "READY"
    flush_ms_vapi: float = 20.1
    rpt_vapi_export_tags: List[str] = field(default_factory=lambda: ["RPT", "vapi", "export_cursor"])
    rpt_vapi_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_vapi(self, weight: float = 1.2) -> float:
        """Evaluate vapi weighted flush_ms score for ExportCursor."""
        rpt_vapi_export_raw = (self.flush_ms_vapi * weight) + 2.1
        rpt_vapi_export_clamped = max(18.0, min(146.0, rpt_vapi_export_raw))
        return round(rpt_vapi_export_clamped, 4)

    def validate_export_cursor_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor validation_pipeline invariants and flush_ms bounds [18.0, 146.0]."""
        rpt_vapi_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_vapi_export_issues.append("RPT-vapi-04: missing export_cursor_id")
        if self.flush_ms_vapi < 18.0 or self.flush_ms_vapi > 146.0:
            rpt_vapi_export_issues.append(f"RPT-vapi-04: flush_ms={self.flush_ms_vapi} outside [18.0, 146.0]")
        if self.reporting_vapi_stage not in RPT_VALIDATION_PIPELINE_STATES:
            rpt_vapi_export_issues.append(f"RPT-vapi-04: invalid stage {self.reporting_vapi_stage}")
        return len(rpt_vapi_export_issues) == 0, rpt_vapi_export_issues


class ReportingValidationPipelineExportCursorProcessor:
    """Business Invariant Validator processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 146
    RPT_EXPORT_CURSOR_FACTOR = 1.2

    def __init__(self):
        self._rpt_vapi_export_registry: Dict[str, ReportingValidationPipelineExportCursorRecord] = {}
        self._rpt_vapi_export_audit: List[str] = []

    def upsert_export_cursor_vapi(self, rec_id: str, value: float, stage: str = "READY") -> ReportingValidationPipelineExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in validation_pipeline."""
        rpt_vapi_export_rec = ReportingValidationPipelineExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_vapi_stage=stage,
            flush_ms_vapi=float(value),
        )
        self._rpt_vapi_export_registry[rec_id] = rpt_vapi_export_rec
        self._rpt_vapi_export_audit.append(f"RPT:vapi:ExportCursor:{rec_id}={value:.2f}")
        return rpt_vapi_export_rec

    def quantiles_export_cursor_band(self, rpt_vapi_export_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExportCursor flush_ms."""
        if not rpt_vapi_export_values:
            return {"entity": "ExportCursor", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_vapi_export_sorted = sorted(round(v * self.RPT_EXPORT_CURSOR_FACTOR + 2.1, 4) for v in rpt_vapi_export_values)
        rpt_vapi_export_k = len(rpt_vapi_export_sorted) - 1
        rpt_vapi_export_p25 = rpt_vapi_export_sorted[int(0.25 * rpt_vapi_export_k)]
        rpt_vapi_export_p50 = rpt_vapi_export_sorted[int(0.50 * rpt_vapi_export_k)]
        rpt_vapi_export_p90 = rpt_vapi_export_sorted[int(0.90 * rpt_vapi_export_k)]
        return {
            "entity": "ExportCursor",
            "metric": "flush_ms",
            "p25": rpt_vapi_export_p25,
            "p50": rpt_vapi_export_p50,
            "p90": rpt_vapi_export_p90,
        }

    def filter_export_cursor_above_vapi(self, min_flush_ms: float = 28.5) -> List[ReportingValidationPipelineExportCursorRecord]:
        """Return ExportCursor records in validation_pipeline where flush_ms_vapi >= threshold."""
        return [r for r in self._rpt_vapi_export_registry.values() if r.flush_ms_vapi >= min_flush_ms]

    def export_export_cursor_snapshot_vapi(self) -> str:
        """Serialize ExportCursor validation_pipeline registry state as JSON snapshot."""
        rpt_vapi_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_vapi_stage,
                "flush_ms": r.flush_ms_vapi,
                "score": r.compute_export_cursor_score_vapi(),
            }
            for r in self._rpt_vapi_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "validation_pipeline", "entity": "ExportCursor", "rows": rpt_vapi_export_rows}, indent=2)

@dataclass
class ReportingValidationPipelinePivotBucketRecord:
    """Business Invariant Validator record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_vapi_stage: str = "PREPARING"
    rows_per_sec_vapi: float = 4.1
    rpt_vapi_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "vapi", "pivot_bucket"])
    rpt_vapi_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_vapi(self, weight: float = 1.37) -> float:
        """Evaluate vapi weighted rows_per_sec score for PivotBucket."""
        rpt_vapi_pivot__raw = (self.rows_per_sec_vapi * weight) + 0.1
        rpt_vapi_pivot__clamped = max(4.0, min(175.0, rpt_vapi_pivot__raw))
        return round(rpt_vapi_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket validation_pipeline invariants and rows_per_sec bounds [4.0, 175.0]."""
        rpt_vapi_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_vapi_pivot__issues.append("RPT-vapi-05: missing pivot_bucket_id")
        if self.rows_per_sec_vapi < 4.0 or self.rows_per_sec_vapi > 175.0:
            rpt_vapi_pivot__issues.append(f"RPT-vapi-05: rows_per_sec={self.rows_per_sec_vapi} outside [4.0, 175.0]")
        if self.reporting_vapi_stage not in RPT_VALIDATION_PIPELINE_STATES:
            rpt_vapi_pivot__issues.append(f"RPT-vapi-05: invalid stage {self.reporting_vapi_stage}")
        return len(rpt_vapi_pivot__issues) == 0, rpt_vapi_pivot__issues


class ReportingValidationPipelinePivotBucketProcessor:
    """Business Invariant Validator processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 175
    RPT_PIVOT_BUCKET_FACTOR = 1.37

    def __init__(self):
        self._rpt_vapi_pivot__registry: Dict[str, ReportingValidationPipelinePivotBucketRecord] = {}
        self._rpt_vapi_pivot__audit: List[str] = []

    def upsert_pivot_bucket_vapi(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingValidationPipelinePivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in validation_pipeline."""
        rpt_vapi_pivot__rec = ReportingValidationPipelinePivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_vapi_stage=stage,
            rows_per_sec_vapi=float(value),
        )
        self._rpt_vapi_pivot__registry[rec_id] = rpt_vapi_pivot__rec
        self._rpt_vapi_pivot__audit.append(f"RPT:vapi:PivotBucket:{rec_id}={value:.2f}")
        return rpt_vapi_pivot__rec

    def audit_pivot_bucket_drift(self, rpt_vapi_pivot__obs: List[float]) -> Dict[str, Any]:
        """Evaluate PivotBucket threshold drift and integrity digest."""
        rpt_vapi_pivot__breaches = [x for x in rpt_vapi_pivot__obs if x < 4.0 or x > 175.0]
        rpt_vapi_pivot__digest_src = f"RPT:vapi:PivotBucket:{len(rpt_vapi_pivot__obs)}:{len(rpt_vapi_pivot__breaches)}"
        rpt_vapi_pivot__digest = hashlib.sha256(rpt_vapi_pivot__digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_vapi_pivot__ratio = round(len(rpt_vapi_pivot__breaches) / float(len(rpt_vapi_pivot__obs)), 4) if rpt_vapi_pivot__obs else 0.0
        return {
            "entity": "PivotBucket",
            "total": len(rpt_vapi_pivot__obs),
            "breaches": len(rpt_vapi_pivot__breaches),
            "breach_ratio": rpt_vapi_pivot__ratio,
            "digest": rpt_vapi_pivot__digest,
        }

    def filter_pivot_bucket_above_vapi(self, min_rows_per_sec: float = 18.0) -> List[ReportingValidationPipelinePivotBucketRecord]:
        """Return PivotBucket records in validation_pipeline where rows_per_sec_vapi >= threshold."""
        return [r for r in self._rpt_vapi_pivot__registry.values() if r.rows_per_sec_vapi >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_vapi(self) -> str:
        """Serialize PivotBucket validation_pipeline registry state as JSON snapshot."""
        rpt_vapi_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_vapi_stage,
                "rows_per_sec": r.rows_per_sec_vapi,
                "score": r.compute_pivot_bucket_score_vapi(),
            }
            for r in self._rpt_vapi_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "validation_pipeline", "entity": "PivotBucket", "rows": rpt_vapi_pivot__rows}, indent=2)

@dataclass
class ReportingValidationPipelineScheduleCronRecord:
    """Business Invariant Validator record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_vapi_stage: str = "STREAMING"
    chunk_kb_vapi: float = 17.8
    rpt_vapi_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "vapi", "schedule_cron"])
    rpt_vapi_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_vapi(self, weight: float = 1.54) -> float:
        """Evaluate vapi weighted chunk_kb score for ScheduleCron."""
        rpt_vapi_schedu_raw = (self.chunk_kb_vapi * weight) + 2.8
        rpt_vapi_schedu_clamped = max(15.0, min(54.0, rpt_vapi_schedu_raw))
        return round(rpt_vapi_schedu_clamped, 4)

    def validate_schedule_cron_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron validation_pipeline invariants and chunk_kb bounds [15.0, 54.0]."""
        rpt_vapi_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_vapi_schedu_issues.append("RPT-vapi-06: missing schedule_cron_id")
        if self.chunk_kb_vapi < 15.0 or self.chunk_kb_vapi > 54.0:
            rpt_vapi_schedu_issues.append(f"RPT-vapi-06: chunk_kb={self.chunk_kb_vapi} outside [15.0, 54.0]")
        if self.reporting_vapi_stage not in RPT_VALIDATION_PIPELINE_STATES:
            rpt_vapi_schedu_issues.append(f"RPT-vapi-06: invalid stage {self.reporting_vapi_stage}")
        return len(rpt_vapi_schedu_issues) == 0, rpt_vapi_schedu_issues


class ReportingValidationPipelineScheduleCronProcessor:
    """Business Invariant Validator processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 54
    RPT_SCHEDULE_CRON_FACTOR = 1.54

    def __init__(self):
        self._rpt_vapi_schedu_registry: Dict[str, ReportingValidationPipelineScheduleCronRecord] = {}
        self._rpt_vapi_schedu_audit: List[str] = []

    def upsert_schedule_cron_vapi(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingValidationPipelineScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in validation_pipeline."""
        rpt_vapi_schedu_rec = ReportingValidationPipelineScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_vapi_stage=stage,
            chunk_kb_vapi=float(value),
        )
        self._rpt_vapi_schedu_registry[rec_id] = rpt_vapi_schedu_rec
        self._rpt_vapi_schedu_audit.append(f"RPT:vapi:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_vapi_schedu_rec

    def entropy_schedule_cron_buckets(self, rpt_vapi_schedu_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ScheduleCron."""
        if not rpt_vapi_schedu_points:
            return {"entity": "ScheduleCron", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        rpt_vapi_schedu_lo, rpt_vapi_schedu_hi = min(rpt_vapi_schedu_points), max(rpt_vapi_schedu_points)
        rpt_vapi_schedu_span = (rpt_vapi_schedu_hi - rpt_vapi_schedu_lo) or 1.0
        rpt_vapi_schedu_hist = [0] * bins
        for rpt_vapi_schedu_p in rpt_vapi_schedu_points:
            rpt_vapi_schedu_bi = min(bins - 1, int(((rpt_vapi_schedu_p - rpt_vapi_schedu_lo) / rpt_vapi_schedu_span) * bins))
            rpt_vapi_schedu_hist[rpt_vapi_schedu_bi] += 1
        rpt_vapi_schedu_tot = float(len(rpt_vapi_schedu_points))
        rpt_vapi_schedu_ent = -sum((c / rpt_vapi_schedu_tot) * math.log2(c / rpt_vapi_schedu_tot) for c in rpt_vapi_schedu_hist if c > 0)
        return {
            "entity": "ScheduleCron",
            "bins": rpt_vapi_schedu_hist,
            "entropy": round(rpt_vapi_schedu_ent, 4),
        }

    def filter_schedule_cron_above_vapi(self, min_chunk_kb: float = 32.5) -> List[ReportingValidationPipelineScheduleCronRecord]:
        """Return ScheduleCron records in validation_pipeline where chunk_kb_vapi >= threshold."""
        return [r for r in self._rpt_vapi_schedu_registry.values() if r.chunk_kb_vapi >= min_chunk_kb]

    def export_schedule_cron_snapshot_vapi(self) -> str:
        """Serialize ScheduleCron validation_pipeline registry state as JSON snapshot."""
        rpt_vapi_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_vapi_stage,
                "chunk_kb": r.chunk_kb_vapi,
                "score": r.compute_schedule_cron_score_vapi(),
            }
            for r in self._rpt_vapi_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "validation_pipeline", "entity": "ScheduleCron", "rows": rpt_vapi_schedu_rows}, indent=2)
