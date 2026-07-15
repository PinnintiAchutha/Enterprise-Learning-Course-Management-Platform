"""Enterprise LMS Reporting: Business Intelligence Data Connector.

Domain Code: RPT | Module: reporting.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_BI_CONNECTOR_VERSION = "2.6.7"
RPT_BI_CONNECTOR_SEED = 407
RPT_BI_CONNECTOR_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_BI_CONNECTOR_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingBiConnectorDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.32
    chunk_kb: float = 1.85
    compress_ratio: float = 57.0
    flush_ms: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_bi_connector_407"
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

class ReportingBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Reporting (RPT)."""

    def __init__(self, capacity: int = 107):
        self.capacity = capacity
        self._reporting_bi_connector_items: Dict[str, ReportingBiConnectorDescriptor] = {}
        self._reporting_bi_connector_events: List[str] = []

    def register_csv_streamer_rpt(self, item: ReportingBiConnectorDescriptor) -> ReportingBiConnectorDescriptor:
        """Register CsvStreamer descriptor inside Reporting bi_connector."""
        uid = item.reporting_uid
        self._reporting_bi_connector_items[uid] = item
        self._reporting_bi_connector_events.append(f"RPT:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_jsonl_chunk_rpt(self) -> Dict[str, Any]:
        """Summarize rows_per_sec and chunk_kb across registered JsonlChunk records."""
        items = list(self._reporting_bi_connector_items.values())
        if not items:
            return {"domain": "reporting", "archetype": "bi_connector", "count": 0, "rows_per_sec_avg": 0.0}
        avg_m0 = sum(getattr(it, "rows_per_sec", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "chunk_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "reporting",
            "archetype": "bi_connector",
            "count": len(items),
            "rows_per_sec_avg": round(avg_m0, 4),
            "chunk_kb_avg": round(avg_m1, 4),
        }

@dataclass
class ReportingBiConnectorCsvStreamerRecord:
    """Business Intelligence Data Connector record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_bico_stage: str = "PREPARING"
    rows_per_sec_bico: float = 12.6
    rpt_bico_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "bico", "csv_streamer"])
    rpt_bico_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_bico(self, weight: float = 1.67) -> float:
        """Evaluate bico weighted rows_per_sec score for CsvStreamer."""
        rpt_bico_csv_st_raw = (self.rows_per_sec_bico * weight) + 4.6
        rpt_bico_csv_st_clamped = max(8.0, min(157.0, rpt_bico_csv_st_raw))
        return round(rpt_bico_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer bi_connector invariants and rows_per_sec bounds [8.0, 157.0]."""
        rpt_bico_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_bico_csv_st_issues.append("RPT-bico-01: missing csv_streamer_id")
        if self.rows_per_sec_bico < 8.0 or self.rows_per_sec_bico > 157.0:
            rpt_bico_csv_st_issues.append(f"RPT-bico-01: rows_per_sec={self.rows_per_sec_bico} outside [8.0, 157.0]")
        if self.reporting_bico_stage not in RPT_BI_CONNECTOR_STATES:
            rpt_bico_csv_st_issues.append(f"RPT-bico-01: invalid stage {self.reporting_bico_stage}")
        return len(rpt_bico_csv_st_issues) == 0, rpt_bico_csv_st_issues


class ReportingBiConnectorCsvStreamerProcessor:
    """Business Intelligence Data Connector processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 157
    RPT_CSV_STREAMER_FACTOR = 1.67

    def __init__(self):
        self._rpt_bico_csv_st_registry: Dict[str, ReportingBiConnectorCsvStreamerRecord] = {}
        self._rpt_bico_csv_st_audit: List[str] = []

    def upsert_csv_streamer_bico(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingBiConnectorCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in bi_connector."""
        rpt_bico_csv_st_rec = ReportingBiConnectorCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_bico_stage=stage,
            rows_per_sec_bico=float(value),
        )
        self._rpt_bico_csv_st_registry[rec_id] = rpt_bico_csv_st_rec
        self._rpt_bico_csv_st_audit.append(f"RPT:bico:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_bico_csv_st_rec

    def audit_csv_streamer_drift(self, rpt_bico_csv_st_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CsvStreamer threshold drift and integrity digest."""
        rpt_bico_csv_st_breaches = [x for x in rpt_bico_csv_st_obs if x < 8.0 or x > 157.0]
        rpt_bico_csv_st_digest_src = f"RPT:bico:CsvStreamer:{len(rpt_bico_csv_st_obs)}:{len(rpt_bico_csv_st_breaches)}"
        rpt_bico_csv_st_digest = hashlib.sha256(rpt_bico_csv_st_digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_bico_csv_st_ratio = round(len(rpt_bico_csv_st_breaches) / float(len(rpt_bico_csv_st_obs)), 4) if rpt_bico_csv_st_obs else 0.0
        return {
            "entity": "CsvStreamer",
            "total": len(rpt_bico_csv_st_obs),
            "breaches": len(rpt_bico_csv_st_breaches),
            "breach_ratio": rpt_bico_csv_st_ratio,
            "digest": rpt_bico_csv_st_digest,
        }

    def filter_csv_streamer_above_bico(self, min_rows_per_sec: float = 8.0) -> List[ReportingBiConnectorCsvStreamerRecord]:
        """Return CsvStreamer records in bi_connector where rows_per_sec_bico >= threshold."""
        return [r for r in self._rpt_bico_csv_st_registry.values() if r.rows_per_sec_bico >= min_rows_per_sec]

    def export_csv_streamer_snapshot_bico(self) -> str:
        """Serialize CsvStreamer bi_connector registry state as JSON snapshot."""
        rpt_bico_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_bico_stage,
                "rows_per_sec": r.rows_per_sec_bico,
                "score": r.compute_csv_streamer_score_bico(),
            }
            for r in self._rpt_bico_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "bi_connector", "entity": "CsvStreamer", "rows": rpt_bico_csv_st_rows}, indent=2)

@dataclass
class ReportingBiConnectorJsonlChunkRecord:
    """Business Intelligence Data Connector record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_bico_stage: str = "STREAMING"
    chunk_kb_bico: float = 22.0
    rpt_bico_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "bico", "jsonl_chunk"])
    rpt_bico_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_bico(self, weight: float = 1.84) -> float:
        """Evaluate bico weighted chunk_kb score for JsonlChunk."""
        rpt_bico_jsonl__raw = (self.chunk_kb_bico * weight) + 3.0
        rpt_bico_jsonl__clamped = max(19.0, min(186.0, rpt_bico_jsonl__raw))
        return round(rpt_bico_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk bi_connector invariants and chunk_kb bounds [19.0, 186.0]."""
        rpt_bico_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_bico_jsonl__issues.append("RPT-bico-02: missing jsonl_chunk_id")
        if self.chunk_kb_bico < 19.0 or self.chunk_kb_bico > 186.0:
            rpt_bico_jsonl__issues.append(f"RPT-bico-02: chunk_kb={self.chunk_kb_bico} outside [19.0, 186.0]")
        if self.reporting_bico_stage not in RPT_BI_CONNECTOR_STATES:
            rpt_bico_jsonl__issues.append(f"RPT-bico-02: invalid stage {self.reporting_bico_stage}")
        return len(rpt_bico_jsonl__issues) == 0, rpt_bico_jsonl__issues


class ReportingBiConnectorJsonlChunkProcessor:
    """Business Intelligence Data Connector processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 186
    RPT_JSONL_CHUNK_FACTOR = 1.84

    def __init__(self):
        self._rpt_bico_jsonl__registry: Dict[str, ReportingBiConnectorJsonlChunkRecord] = {}
        self._rpt_bico_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_bico(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingBiConnectorJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in bi_connector."""
        rpt_bico_jsonl__rec = ReportingBiConnectorJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_bico_stage=stage,
            chunk_kb_bico=float(value),
        )
        self._rpt_bico_jsonl__registry[rec_id] = rpt_bico_jsonl__rec
        self._rpt_bico_jsonl__audit.append(f"RPT:bico:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_bico_jsonl__rec

    def entropy_jsonl_chunk_buckets(self, rpt_bico_jsonl__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for JsonlChunk."""
        if not rpt_bico_jsonl__points:
            return {"entity": "JsonlChunk", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        rpt_bico_jsonl__lo, rpt_bico_jsonl__hi = min(rpt_bico_jsonl__points), max(rpt_bico_jsonl__points)
        rpt_bico_jsonl__span = (rpt_bico_jsonl__hi - rpt_bico_jsonl__lo) or 1.0
        rpt_bico_jsonl__hist = [0] * bins
        for rpt_bico_jsonl__p in rpt_bico_jsonl__points:
            rpt_bico_jsonl__bi = min(bins - 1, int(((rpt_bico_jsonl__p - rpt_bico_jsonl__lo) / rpt_bico_jsonl__span) * bins))
            rpt_bico_jsonl__hist[rpt_bico_jsonl__bi] += 1
        rpt_bico_jsonl__tot = float(len(rpt_bico_jsonl__points))
        rpt_bico_jsonl__ent = -sum((c / rpt_bico_jsonl__tot) * math.log2(c / rpt_bico_jsonl__tot) for c in rpt_bico_jsonl__hist if c > 0)
        return {
            "entity": "JsonlChunk",
            "bins": rpt_bico_jsonl__hist,
            "entropy": round(rpt_bico_jsonl__ent, 4),
        }

    def filter_jsonl_chunk_above_bico(self, min_chunk_kb: float = 22.5) -> List[ReportingBiConnectorJsonlChunkRecord]:
        """Return JsonlChunk records in bi_connector where chunk_kb_bico >= threshold."""
        return [r for r in self._rpt_bico_jsonl__registry.values() if r.chunk_kb_bico >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_bico(self) -> str:
        """Serialize JsonlChunk bi_connector registry state as JSON snapshot."""
        rpt_bico_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_bico_stage,
                "chunk_kb": r.chunk_kb_bico,
                "score": r.compute_jsonl_chunk_score_bico(),
            }
            for r in self._rpt_bico_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "bi_connector", "entity": "JsonlChunk", "rows": rpt_bico_jsonl__rows}, indent=2)

@dataclass
class ReportingBiConnectorSchemaHeaderRecord:
    """Business Intelligence Data Connector record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_bico_stage: str = "FLUSHED"
    compress_ratio_bico: float = 6.4
    rpt_bico_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "bico", "schema_header"])
    rpt_bico_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_bico(self, weight: float = 1.16) -> float:
        """Evaluate bico weighted compress_ratio score for SchemaHeader."""
        rpt_bico_schema_raw = (self.compress_ratio_bico * weight) + 1.4
        rpt_bico_schema_clamped = max(5.0, min(65.0, rpt_bico_schema_raw))
        return round(rpt_bico_schema_clamped, 4)

    def validate_schema_header_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader bi_connector invariants and compress_ratio bounds [5.0, 65.0]."""
        rpt_bico_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_bico_schema_issues.append("RPT-bico-03: missing schema_header_id")
        if self.compress_ratio_bico < 5.0 or self.compress_ratio_bico > 65.0:
            rpt_bico_schema_issues.append(f"RPT-bico-03: compress_ratio={self.compress_ratio_bico} outside [5.0, 65.0]")
        if self.reporting_bico_stage not in RPT_BI_CONNECTOR_STATES:
            rpt_bico_schema_issues.append(f"RPT-bico-03: invalid stage {self.reporting_bico_stage}")
        return len(rpt_bico_schema_issues) == 0, rpt_bico_schema_issues


class ReportingBiConnectorSchemaHeaderProcessor:
    """Business Intelligence Data Connector processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 65
    RPT_SCHEMA_HEADER_FACTOR = 1.16

    def __init__(self):
        self._rpt_bico_schema_registry: Dict[str, ReportingBiConnectorSchemaHeaderRecord] = {}
        self._rpt_bico_schema_audit: List[str] = []

    def upsert_schema_header_bico(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingBiConnectorSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in bi_connector."""
        rpt_bico_schema_rec = ReportingBiConnectorSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_bico_stage=stage,
            compress_ratio_bico=float(value),
        )
        self._rpt_bico_schema_registry[rec_id] = rpt_bico_schema_rec
        self._rpt_bico_schema_audit.append(f"RPT:bico:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_bico_schema_rec

    def evaluate_schema_header_cohort(self, rpt_bico_schema_samples: List[float]) -> Dict[str, Any]:
        """Compute SchemaHeader cohort dispersion and z-score outlier count."""
        if not rpt_bico_schema_samples:
            return {"entity": "SchemaHeader", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_bico_schema_scaled = [round((v * self.RPT_SCHEMA_HEADER_FACTOR) + 1.4, 4) for v in rpt_bico_schema_samples]
        rpt_bico_schema_n = len(rpt_bico_schema_scaled)
        rpt_bico_schema_mean = sum(rpt_bico_schema_scaled) / float(rpt_bico_schema_n)
        rpt_bico_schema_var = sum((x - rpt_bico_schema_mean) ** 2 for x in rpt_bico_schema_scaled) / float(rpt_bico_schema_n)
        rpt_bico_schema_std = math.sqrt(rpt_bico_schema_var) or 1e-6
        rpt_bico_schema_outliers = sum(1 for x in rpt_bico_schema_scaled if abs(x - rpt_bico_schema_mean) > 2.0 * rpt_bico_schema_std)
        return {
            "entity": "SchemaHeader",
            "metric": "compress_ratio",
            "count": rpt_bico_schema_n,
            "mean": round(rpt_bico_schema_mean, 4),
            "std_dev": round(rpt_bico_schema_std, 4),
            "outliers": rpt_bico_schema_outliers,
        }

    def filter_schema_header_above_bico(self, min_compress_ratio: float = 12.0) -> List[ReportingBiConnectorSchemaHeaderRecord]:
        """Return SchemaHeader records in bi_connector where compress_ratio_bico >= threshold."""
        return [r for r in self._rpt_bico_schema_registry.values() if r.compress_ratio_bico >= min_compress_ratio]

    def export_schema_header_snapshot_bico(self) -> str:
        """Serialize SchemaHeader bi_connector registry state as JSON snapshot."""
        rpt_bico_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_bico_stage,
                "compress_ratio": r.compress_ratio_bico,
                "score": r.compute_schema_header_score_bico(),
            }
            for r in self._rpt_bico_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "bi_connector", "entity": "SchemaHeader", "rows": rpt_bico_schema_rows}, indent=2)

@dataclass
class ReportingBiConnectorExportCursorRecord:
    """Business Intelligence Data Connector record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_bico_stage: str = "READY"
    flush_ms_bico: float = 20.5
    rpt_bico_export_tags: List[str] = field(default_factory=lambda: ["RPT", "bico", "export_cursor"])
    rpt_bico_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_bico(self, weight: float = 1.33) -> float:
        """Evaluate bico weighted flush_ms score for ExportCursor."""
        rpt_bico_export_raw = (self.flush_ms_bico * weight) + 4.5
        rpt_bico_export_clamped = max(16.0, min(94.0, rpt_bico_export_raw))
        return round(rpt_bico_export_clamped, 4)

    def validate_export_cursor_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor bi_connector invariants and flush_ms bounds [16.0, 94.0]."""
        rpt_bico_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_bico_export_issues.append("RPT-bico-04: missing export_cursor_id")
        if self.flush_ms_bico < 16.0 or self.flush_ms_bico > 94.0:
            rpt_bico_export_issues.append(f"RPT-bico-04: flush_ms={self.flush_ms_bico} outside [16.0, 94.0]")
        if self.reporting_bico_stage not in RPT_BI_CONNECTOR_STATES:
            rpt_bico_export_issues.append(f"RPT-bico-04: invalid stage {self.reporting_bico_stage}")
        return len(rpt_bico_export_issues) == 0, rpt_bico_export_issues


class ReportingBiConnectorExportCursorProcessor:
    """Business Intelligence Data Connector processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 94
    RPT_EXPORT_CURSOR_FACTOR = 1.33

    def __init__(self):
        self._rpt_bico_export_registry: Dict[str, ReportingBiConnectorExportCursorRecord] = {}
        self._rpt_bico_export_audit: List[str] = []

    def upsert_export_cursor_bico(self, rec_id: str, value: float, stage: str = "READY") -> ReportingBiConnectorExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in bi_connector."""
        rpt_bico_export_rec = ReportingBiConnectorExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_bico_stage=stage,
            flush_ms_bico=float(value),
        )
        self._rpt_bico_export_registry[rec_id] = rpt_bico_export_rec
        self._rpt_bico_export_audit.append(f"RPT:bico:ExportCursor:{rec_id}={value:.2f}")
        return rpt_bico_export_rec

    def smooth_export_cursor_series(self, rpt_bico_export_series: List[float], alpha: float = 0.65) -> Dict[str, Any]:
        """Apply exponential smoothing over ExportCursor flush_ms time series."""
        if not rpt_bico_export_series:
            return {"entity": "ExportCursor", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        rpt_bico_export_ema = rpt_bico_export_series[0] * self.RPT_EXPORT_CURSOR_FACTOR
        rpt_bico_export_prev = rpt_bico_export_ema
        for rpt_bico_export_pt in rpt_bico_export_series[1:]:
            rpt_bico_export_prev = rpt_bico_export_ema
            rpt_bico_export_adj = (rpt_bico_export_pt * self.RPT_EXPORT_CURSOR_FACTOR) + 4.5
            rpt_bico_export_ema = (alpha * rpt_bico_export_adj) + ((1.0 - alpha) * rpt_bico_export_ema)
        return {
            "entity": "ExportCursor",
            "metric": "flush_ms",
            "ema": round(rpt_bico_export_ema, 4),
            "slope": round(rpt_bico_export_ema - rpt_bico_export_prev, 4),
        }

    def filter_export_cursor_above_bico(self, min_flush_ms: float = 26.5) -> List[ReportingBiConnectorExportCursorRecord]:
        """Return ExportCursor records in bi_connector where flush_ms_bico >= threshold."""
        return [r for r in self._rpt_bico_export_registry.values() if r.flush_ms_bico >= min_flush_ms]

    def export_export_cursor_snapshot_bico(self) -> str:
        """Serialize ExportCursor bi_connector registry state as JSON snapshot."""
        rpt_bico_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_bico_stage,
                "flush_ms": r.flush_ms_bico,
                "score": r.compute_export_cursor_score_bico(),
            }
            for r in self._rpt_bico_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "bi_connector", "entity": "ExportCursor", "rows": rpt_bico_export_rows}, indent=2)

@dataclass
class ReportingBiConnectorPivotBucketRecord:
    """Business Intelligence Data Connector record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_bico_stage: str = "PREPARING"
    rows_per_sec_bico: float = 4.9
    rpt_bico_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "bico", "pivot_bucket"])
    rpt_bico_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_bico(self, weight: float = 1.5) -> float:
        """Evaluate bico weighted rows_per_sec score for PivotBucket."""
        rpt_bico_pivot__raw = (self.rows_per_sec_bico * weight) + 2.9
        rpt_bico_pivot__clamped = max(2.0, min(123.0, rpt_bico_pivot__raw))
        return round(rpt_bico_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket bi_connector invariants and rows_per_sec bounds [2.0, 123.0]."""
        rpt_bico_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_bico_pivot__issues.append("RPT-bico-05: missing pivot_bucket_id")
        if self.rows_per_sec_bico < 2.0 or self.rows_per_sec_bico > 123.0:
            rpt_bico_pivot__issues.append(f"RPT-bico-05: rows_per_sec={self.rows_per_sec_bico} outside [2.0, 123.0]")
        if self.reporting_bico_stage not in RPT_BI_CONNECTOR_STATES:
            rpt_bico_pivot__issues.append(f"RPT-bico-05: invalid stage {self.reporting_bico_stage}")
        return len(rpt_bico_pivot__issues) == 0, rpt_bico_pivot__issues


class ReportingBiConnectorPivotBucketProcessor:
    """Business Intelligence Data Connector processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 123
    RPT_PIVOT_BUCKET_FACTOR = 1.5

    def __init__(self):
        self._rpt_bico_pivot__registry: Dict[str, ReportingBiConnectorPivotBucketRecord] = {}
        self._rpt_bico_pivot__audit: List[str] = []

    def upsert_pivot_bucket_bico(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingBiConnectorPivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in bi_connector."""
        rpt_bico_pivot__rec = ReportingBiConnectorPivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_bico_stage=stage,
            rows_per_sec_bico=float(value),
        )
        self._rpt_bico_pivot__registry[rec_id] = rpt_bico_pivot__rec
        self._rpt_bico_pivot__audit.append(f"RPT:bico:PivotBucket:{rec_id}={value:.2f}")
        return rpt_bico_pivot__rec

    def quantiles_pivot_bucket_band(self, rpt_bico_pivot__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PivotBucket rows_per_sec."""
        if not rpt_bico_pivot__values:
            return {"entity": "PivotBucket", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_bico_pivot__sorted = sorted(round(v * self.RPT_PIVOT_BUCKET_FACTOR + 2.9, 4) for v in rpt_bico_pivot__values)
        rpt_bico_pivot__k = len(rpt_bico_pivot__sorted) - 1
        rpt_bico_pivot__p25 = rpt_bico_pivot__sorted[int(0.25 * rpt_bico_pivot__k)]
        rpt_bico_pivot__p50 = rpt_bico_pivot__sorted[int(0.50 * rpt_bico_pivot__k)]
        rpt_bico_pivot__p90 = rpt_bico_pivot__sorted[int(0.90 * rpt_bico_pivot__k)]
        return {
            "entity": "PivotBucket",
            "metric": "rows_per_sec",
            "p25": rpt_bico_pivot__p25,
            "p50": rpt_bico_pivot__p50,
            "p90": rpt_bico_pivot__p90,
        }

    def filter_pivot_bucket_above_bico(self, min_rows_per_sec: float = 16.0) -> List[ReportingBiConnectorPivotBucketRecord]:
        """Return PivotBucket records in bi_connector where rows_per_sec_bico >= threshold."""
        return [r for r in self._rpt_bico_pivot__registry.values() if r.rows_per_sec_bico >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_bico(self) -> str:
        """Serialize PivotBucket bi_connector registry state as JSON snapshot."""
        rpt_bico_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_bico_stage,
                "rows_per_sec": r.rows_per_sec_bico,
                "score": r.compute_pivot_bucket_score_bico(),
            }
            for r in self._rpt_bico_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "bi_connector", "entity": "PivotBucket", "rows": rpt_bico_pivot__rows}, indent=2)

@dataclass
class ReportingBiConnectorScheduleCronRecord:
    """Business Intelligence Data Connector record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_bico_stage: str = "STREAMING"
    chunk_kb_bico: float = 14.3
    rpt_bico_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "bico", "schedule_cron"])
    rpt_bico_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_bico(self, weight: float = 1.67) -> float:
        """Evaluate bico weighted chunk_kb score for ScheduleCron."""
        rpt_bico_schedu_raw = (self.chunk_kb_bico * weight) + 1.3
        rpt_bico_schedu_clamped = max(13.0, min(152.0, rpt_bico_schedu_raw))
        return round(rpt_bico_schedu_clamped, 4)

    def validate_schedule_cron_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron bi_connector invariants and chunk_kb bounds [13.0, 152.0]."""
        rpt_bico_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_bico_schedu_issues.append("RPT-bico-06: missing schedule_cron_id")
        if self.chunk_kb_bico < 13.0 or self.chunk_kb_bico > 152.0:
            rpt_bico_schedu_issues.append(f"RPT-bico-06: chunk_kb={self.chunk_kb_bico} outside [13.0, 152.0]")
        if self.reporting_bico_stage not in RPT_BI_CONNECTOR_STATES:
            rpt_bico_schedu_issues.append(f"RPT-bico-06: invalid stage {self.reporting_bico_stage}")
        return len(rpt_bico_schedu_issues) == 0, rpt_bico_schedu_issues


class ReportingBiConnectorScheduleCronProcessor:
    """Business Intelligence Data Connector processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 152
    RPT_SCHEDULE_CRON_FACTOR = 1.67

    def __init__(self):
        self._rpt_bico_schedu_registry: Dict[str, ReportingBiConnectorScheduleCronRecord] = {}
        self._rpt_bico_schedu_audit: List[str] = []

    def upsert_schedule_cron_bico(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingBiConnectorScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in bi_connector."""
        rpt_bico_schedu_rec = ReportingBiConnectorScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_bico_stage=stage,
            chunk_kb_bico=float(value),
        )
        self._rpt_bico_schedu_registry[rec_id] = rpt_bico_schedu_rec
        self._rpt_bico_schedu_audit.append(f"RPT:bico:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_bico_schedu_rec

    def audit_schedule_cron_drift(self, rpt_bico_schedu_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScheduleCron threshold drift and integrity digest."""
        rpt_bico_schedu_breaches = [x for x in rpt_bico_schedu_obs if x < 13.0 or x > 152.0]
        rpt_bico_schedu_digest_src = f"RPT:bico:ScheduleCron:{len(rpt_bico_schedu_obs)}:{len(rpt_bico_schedu_breaches)}"
        rpt_bico_schedu_digest = hashlib.sha256(rpt_bico_schedu_digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_bico_schedu_ratio = round(len(rpt_bico_schedu_breaches) / float(len(rpt_bico_schedu_obs)), 4) if rpt_bico_schedu_obs else 0.0
        return {
            "entity": "ScheduleCron",
            "total": len(rpt_bico_schedu_obs),
            "breaches": len(rpt_bico_schedu_breaches),
            "breach_ratio": rpt_bico_schedu_ratio,
            "digest": rpt_bico_schedu_digest,
        }

    def filter_schedule_cron_above_bico(self, min_chunk_kb: float = 30.5) -> List[ReportingBiConnectorScheduleCronRecord]:
        """Return ScheduleCron records in bi_connector where chunk_kb_bico >= threshold."""
        return [r for r in self._rpt_bico_schedu_registry.values() if r.chunk_kb_bico >= min_chunk_kb]

    def export_schedule_cron_snapshot_bico(self) -> str:
        """Serialize ScheduleCron bi_connector registry state as JSON snapshot."""
        rpt_bico_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_bico_stage,
                "chunk_kb": r.chunk_kb_bico,
                "score": r.compute_schedule_cron_score_bico(),
            }
            for r in self._rpt_bico_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "bi_connector", "entity": "ScheduleCron", "rows": rpt_bico_schedu_rows}, indent=2)
