"""Enterprise LMS Reporting: Alert & Notification Dispatcher.

Domain Code: RPT | Module: reporting.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_NOTIFICATION_DISPATCHER_VERSION = "2.6.0"
RPT_NOTIFICATION_DISPATCHER_SEED = 400
RPT_NOTIFICATION_DISPATCHER_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_NOTIFICATION_DISPATCHER_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingNotificationDispatcherDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.25
    chunk_kb: float = 1.5
    compress_ratio: float = 50.0
    flush_ms: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_notification_dispatcher_400"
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

class ReportingNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Reporting (RPT)."""

    def __init__(self, capacity: int = 100):
        self.capacity = capacity
        self._reporting_notification_dispatcher_items: Dict[str, ReportingNotificationDispatcherDescriptor] = {}
        self._reporting_notification_dispatcher_events: List[str] = []

    def register_csv_streamer_rpt(self, item: ReportingNotificationDispatcherDescriptor) -> ReportingNotificationDispatcherDescriptor:
        """Register CsvStreamer descriptor inside Reporting notification_dispatcher."""
        uid = item.reporting_uid
        self._reporting_notification_dispatcher_items[uid] = item
        self._reporting_notification_dispatcher_events.append(f"RPT:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_jsonl_chunk_rpt(self) -> Dict[str, Any]:
        """Summarize rows_per_sec and chunk_kb across registered JsonlChunk records."""
        items = list(self._reporting_notification_dispatcher_items.values())
        if not items:
            return {"domain": "reporting", "archetype": "notification_dispatcher", "count": 0, "rows_per_sec_avg": 0.0}
        avg_m0 = sum(getattr(it, "rows_per_sec", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "chunk_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "reporting",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "rows_per_sec_avg": round(avg_m0, 4),
            "chunk_kb_avg": round(avg_m1, 4),
        }

@dataclass
class ReportingNotificationDispatcherCsvStreamerRecord:
    """Alert & Notification Dispatcher record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_nodi_stage: str = "PREPARING"
    rows_per_sec_nodi: float = 3.5
    rpt_nodi_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "nodi", "csv_streamer"])
    rpt_nodi_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_nodi(self, weight: float = 1.6) -> float:
        """Evaluate nodi weighted rows_per_sec score for CsvStreamer."""
        rpt_nodi_csv_st_raw = (self.rows_per_sec_nodi * weight) + 2.5
        rpt_nodi_csv_st_clamped = max(1.0, min(150.0, rpt_nodi_csv_st_raw))
        return round(rpt_nodi_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer notification_dispatcher invariants and rows_per_sec bounds [1.0, 150.0]."""
        rpt_nodi_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_nodi_csv_st_issues.append("RPT-nodi-01: missing csv_streamer_id")
        if self.rows_per_sec_nodi < 1.0 or self.rows_per_sec_nodi > 150.0:
            rpt_nodi_csv_st_issues.append(f"RPT-nodi-01: rows_per_sec={self.rows_per_sec_nodi} outside [1.0, 150.0]")
        if self.reporting_nodi_stage not in RPT_NOTIFICATION_DISPATCHER_STATES:
            rpt_nodi_csv_st_issues.append(f"RPT-nodi-01: invalid stage {self.reporting_nodi_stage}")
        return len(rpt_nodi_csv_st_issues) == 0, rpt_nodi_csv_st_issues


class ReportingNotificationDispatcherCsvStreamerProcessor:
    """Alert & Notification Dispatcher processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 150
    RPT_CSV_STREAMER_FACTOR = 1.6

    def __init__(self):
        self._rpt_nodi_csv_st_registry: Dict[str, ReportingNotificationDispatcherCsvStreamerRecord] = {}
        self._rpt_nodi_csv_st_audit: List[str] = []

    def upsert_csv_streamer_nodi(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingNotificationDispatcherCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in notification_dispatcher."""
        rpt_nodi_csv_st_rec = ReportingNotificationDispatcherCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_nodi_stage=stage,
            rows_per_sec_nodi=float(value),
        )
        self._rpt_nodi_csv_st_registry[rec_id] = rpt_nodi_csv_st_rec
        self._rpt_nodi_csv_st_audit.append(f"RPT:nodi:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_nodi_csv_st_rec

    def quantiles_csv_streamer_band(self, rpt_nodi_csv_st_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CsvStreamer rows_per_sec."""
        if not rpt_nodi_csv_st_values:
            return {"entity": "CsvStreamer", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_nodi_csv_st_sorted = sorted(round(v * self.RPT_CSV_STREAMER_FACTOR + 2.5, 4) for v in rpt_nodi_csv_st_values)
        rpt_nodi_csv_st_k = len(rpt_nodi_csv_st_sorted) - 1
        rpt_nodi_csv_st_p25 = rpt_nodi_csv_st_sorted[int(0.25 * rpt_nodi_csv_st_k)]
        rpt_nodi_csv_st_p50 = rpt_nodi_csv_st_sorted[int(0.50 * rpt_nodi_csv_st_k)]
        rpt_nodi_csv_st_p90 = rpt_nodi_csv_st_sorted[int(0.90 * rpt_nodi_csv_st_k)]
        return {
            "entity": "CsvStreamer",
            "metric": "rows_per_sec",
            "p25": rpt_nodi_csv_st_p25,
            "p50": rpt_nodi_csv_st_p50,
            "p90": rpt_nodi_csv_st_p90,
        }

    def filter_csv_streamer_above_nodi(self, min_rows_per_sec: float = 1.0) -> List[ReportingNotificationDispatcherCsvStreamerRecord]:
        """Return CsvStreamer records in notification_dispatcher where rows_per_sec_nodi >= threshold."""
        return [r for r in self._rpt_nodi_csv_st_registry.values() if r.rows_per_sec_nodi >= min_rows_per_sec]

    def export_csv_streamer_snapshot_nodi(self) -> str:
        """Serialize CsvStreamer notification_dispatcher registry state as JSON snapshot."""
        rpt_nodi_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_nodi_stage,
                "rows_per_sec": r.rows_per_sec_nodi,
                "score": r.compute_csv_streamer_score_nodi(),
            }
            for r in self._rpt_nodi_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "notification_dispatcher", "entity": "CsvStreamer", "rows": rpt_nodi_csv_st_rows}, indent=2)

@dataclass
class ReportingNotificationDispatcherJsonlChunkRecord:
    """Alert & Notification Dispatcher record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_nodi_stage: str = "STREAMING"
    chunk_kb_nodi: float = 12.2
    rpt_nodi_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "nodi", "jsonl_chunk"])
    rpt_nodi_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_nodi(self, weight: float = 1.77) -> float:
        """Evaluate nodi weighted chunk_kb score for JsonlChunk."""
        rpt_nodi_jsonl__raw = (self.chunk_kb_nodi * weight) + 0.2
        rpt_nodi_jsonl__clamped = max(12.0, min(179.0, rpt_nodi_jsonl__raw))
        return round(rpt_nodi_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk notification_dispatcher invariants and chunk_kb bounds [12.0, 179.0]."""
        rpt_nodi_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_nodi_jsonl__issues.append("RPT-nodi-02: missing jsonl_chunk_id")
        if self.chunk_kb_nodi < 12.0 or self.chunk_kb_nodi > 179.0:
            rpt_nodi_jsonl__issues.append(f"RPT-nodi-02: chunk_kb={self.chunk_kb_nodi} outside [12.0, 179.0]")
        if self.reporting_nodi_stage not in RPT_NOTIFICATION_DISPATCHER_STATES:
            rpt_nodi_jsonl__issues.append(f"RPT-nodi-02: invalid stage {self.reporting_nodi_stage}")
        return len(rpt_nodi_jsonl__issues) == 0, rpt_nodi_jsonl__issues


class ReportingNotificationDispatcherJsonlChunkProcessor:
    """Alert & Notification Dispatcher processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 179
    RPT_JSONL_CHUNK_FACTOR = 1.77

    def __init__(self):
        self._rpt_nodi_jsonl__registry: Dict[str, ReportingNotificationDispatcherJsonlChunkRecord] = {}
        self._rpt_nodi_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_nodi(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingNotificationDispatcherJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in notification_dispatcher."""
        rpt_nodi_jsonl__rec = ReportingNotificationDispatcherJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_nodi_stage=stage,
            chunk_kb_nodi=float(value),
        )
        self._rpt_nodi_jsonl__registry[rec_id] = rpt_nodi_jsonl__rec
        self._rpt_nodi_jsonl__audit.append(f"RPT:nodi:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_nodi_jsonl__rec

    def audit_jsonl_chunk_drift(self, rpt_nodi_jsonl__obs: List[float]) -> Dict[str, Any]:
        """Evaluate JsonlChunk threshold drift and integrity digest."""
        rpt_nodi_jsonl__breaches = [x for x in rpt_nodi_jsonl__obs if x < 12.0 or x > 179.0]
        rpt_nodi_jsonl__digest_src = f"RPT:nodi:JsonlChunk:{len(rpt_nodi_jsonl__obs)}:{len(rpt_nodi_jsonl__breaches)}"
        rpt_nodi_jsonl__digest = hashlib.sha256(rpt_nodi_jsonl__digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_nodi_jsonl__ratio = round(len(rpt_nodi_jsonl__breaches) / float(len(rpt_nodi_jsonl__obs)), 4) if rpt_nodi_jsonl__obs else 0.0
        return {
            "entity": "JsonlChunk",
            "total": len(rpt_nodi_jsonl__obs),
            "breaches": len(rpt_nodi_jsonl__breaches),
            "breach_ratio": rpt_nodi_jsonl__ratio,
            "digest": rpt_nodi_jsonl__digest,
        }

    def filter_jsonl_chunk_above_nodi(self, min_chunk_kb: float = 15.5) -> List[ReportingNotificationDispatcherJsonlChunkRecord]:
        """Return JsonlChunk records in notification_dispatcher where chunk_kb_nodi >= threshold."""
        return [r for r in self._rpt_nodi_jsonl__registry.values() if r.chunk_kb_nodi >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_nodi(self) -> str:
        """Serialize JsonlChunk notification_dispatcher registry state as JSON snapshot."""
        rpt_nodi_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_nodi_stage,
                "chunk_kb": r.chunk_kb_nodi,
                "score": r.compute_jsonl_chunk_score_nodi(),
            }
            for r in self._rpt_nodi_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "notification_dispatcher", "entity": "JsonlChunk", "rows": rpt_nodi_jsonl__rows}, indent=2)

@dataclass
class ReportingNotificationDispatcherSchemaHeaderRecord:
    """Alert & Notification Dispatcher record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_nodi_stage: str = "FLUSHED"
    compress_ratio_nodi: float = 25.6
    rpt_nodi_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "nodi", "schema_header"])
    rpt_nodi_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_nodi(self, weight: float = 1.09) -> float:
        """Evaluate nodi weighted compress_ratio score for SchemaHeader."""
        rpt_nodi_schema_raw = (self.compress_ratio_nodi * weight) + 2.6
        rpt_nodi_schema_clamped = max(23.0, min(58.0, rpt_nodi_schema_raw))
        return round(rpt_nodi_schema_clamped, 4)

    def validate_schema_header_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader notification_dispatcher invariants and compress_ratio bounds [23.0, 58.0]."""
        rpt_nodi_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_nodi_schema_issues.append("RPT-nodi-03: missing schema_header_id")
        if self.compress_ratio_nodi < 23.0 or self.compress_ratio_nodi > 58.0:
            rpt_nodi_schema_issues.append(f"RPT-nodi-03: compress_ratio={self.compress_ratio_nodi} outside [23.0, 58.0]")
        if self.reporting_nodi_stage not in RPT_NOTIFICATION_DISPATCHER_STATES:
            rpt_nodi_schema_issues.append(f"RPT-nodi-03: invalid stage {self.reporting_nodi_stage}")
        return len(rpt_nodi_schema_issues) == 0, rpt_nodi_schema_issues


class ReportingNotificationDispatcherSchemaHeaderProcessor:
    """Alert & Notification Dispatcher processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 58
    RPT_SCHEMA_HEADER_FACTOR = 1.09

    def __init__(self):
        self._rpt_nodi_schema_registry: Dict[str, ReportingNotificationDispatcherSchemaHeaderRecord] = {}
        self._rpt_nodi_schema_audit: List[str] = []

    def upsert_schema_header_nodi(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingNotificationDispatcherSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in notification_dispatcher."""
        rpt_nodi_schema_rec = ReportingNotificationDispatcherSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_nodi_stage=stage,
            compress_ratio_nodi=float(value),
        )
        self._rpt_nodi_schema_registry[rec_id] = rpt_nodi_schema_rec
        self._rpt_nodi_schema_audit.append(f"RPT:nodi:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_nodi_schema_rec

    def entropy_schema_header_buckets(self, rpt_nodi_schema_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SchemaHeader."""
        if not rpt_nodi_schema_points:
            return {"entity": "SchemaHeader", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        rpt_nodi_schema_lo, rpt_nodi_schema_hi = min(rpt_nodi_schema_points), max(rpt_nodi_schema_points)
        rpt_nodi_schema_span = (rpt_nodi_schema_hi - rpt_nodi_schema_lo) or 1.0
        rpt_nodi_schema_hist = [0] * bins
        for rpt_nodi_schema_p in rpt_nodi_schema_points:
            rpt_nodi_schema_bi = min(bins - 1, int(((rpt_nodi_schema_p - rpt_nodi_schema_lo) / rpt_nodi_schema_span) * bins))
            rpt_nodi_schema_hist[rpt_nodi_schema_bi] += 1
        rpt_nodi_schema_tot = float(len(rpt_nodi_schema_points))
        rpt_nodi_schema_ent = -sum((c / rpt_nodi_schema_tot) * math.log2(c / rpt_nodi_schema_tot) for c in rpt_nodi_schema_hist if c > 0)
        return {
            "entity": "SchemaHeader",
            "bins": rpt_nodi_schema_hist,
            "entropy": round(rpt_nodi_schema_ent, 4),
        }

    def filter_schema_header_above_nodi(self, min_compress_ratio: float = 30.0) -> List[ReportingNotificationDispatcherSchemaHeaderRecord]:
        """Return SchemaHeader records in notification_dispatcher where compress_ratio_nodi >= threshold."""
        return [r for r in self._rpt_nodi_schema_registry.values() if r.compress_ratio_nodi >= min_compress_ratio]

    def export_schema_header_snapshot_nodi(self) -> str:
        """Serialize SchemaHeader notification_dispatcher registry state as JSON snapshot."""
        rpt_nodi_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_nodi_stage,
                "compress_ratio": r.compress_ratio_nodi,
                "score": r.compute_schema_header_score_nodi(),
            }
            for r in self._rpt_nodi_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "notification_dispatcher", "entity": "SchemaHeader", "rows": rpt_nodi_schema_rows}, indent=2)

@dataclass
class ReportingNotificationDispatcherExportCursorRecord:
    """Alert & Notification Dispatcher record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_nodi_stage: str = "READY"
    flush_ms_nodi: float = 9.3
    rpt_nodi_export_tags: List[str] = field(default_factory=lambda: ["RPT", "nodi", "export_cursor"])
    rpt_nodi_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_nodi(self, weight: float = 1.26) -> float:
        """Evaluate nodi weighted flush_ms score for ExportCursor."""
        rpt_nodi_export_raw = (self.flush_ms_nodi * weight) + 0.3
        rpt_nodi_export_clamped = max(9.0, min(87.0, rpt_nodi_export_raw))
        return round(rpt_nodi_export_clamped, 4)

    def validate_export_cursor_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor notification_dispatcher invariants and flush_ms bounds [9.0, 87.0]."""
        rpt_nodi_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_nodi_export_issues.append("RPT-nodi-04: missing export_cursor_id")
        if self.flush_ms_nodi < 9.0 or self.flush_ms_nodi > 87.0:
            rpt_nodi_export_issues.append(f"RPT-nodi-04: flush_ms={self.flush_ms_nodi} outside [9.0, 87.0]")
        if self.reporting_nodi_stage not in RPT_NOTIFICATION_DISPATCHER_STATES:
            rpt_nodi_export_issues.append(f"RPT-nodi-04: invalid stage {self.reporting_nodi_stage}")
        return len(rpt_nodi_export_issues) == 0, rpt_nodi_export_issues


class ReportingNotificationDispatcherExportCursorProcessor:
    """Alert & Notification Dispatcher processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 87
    RPT_EXPORT_CURSOR_FACTOR = 1.26

    def __init__(self):
        self._rpt_nodi_export_registry: Dict[str, ReportingNotificationDispatcherExportCursorRecord] = {}
        self._rpt_nodi_export_audit: List[str] = []

    def upsert_export_cursor_nodi(self, rec_id: str, value: float, stage: str = "READY") -> ReportingNotificationDispatcherExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in notification_dispatcher."""
        rpt_nodi_export_rec = ReportingNotificationDispatcherExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_nodi_stage=stage,
            flush_ms_nodi=float(value),
        )
        self._rpt_nodi_export_registry[rec_id] = rpt_nodi_export_rec
        self._rpt_nodi_export_audit.append(f"RPT:nodi:ExportCursor:{rec_id}={value:.2f}")
        return rpt_nodi_export_rec

    def evaluate_export_cursor_cohort(self, rpt_nodi_export_samples: List[float]) -> Dict[str, Any]:
        """Compute ExportCursor cohort dispersion and z-score outlier count."""
        if not rpt_nodi_export_samples:
            return {"entity": "ExportCursor", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_nodi_export_scaled = [round((v * self.RPT_EXPORT_CURSOR_FACTOR) + 0.3, 4) for v in rpt_nodi_export_samples]
        rpt_nodi_export_n = len(rpt_nodi_export_scaled)
        rpt_nodi_export_mean = sum(rpt_nodi_export_scaled) / float(rpt_nodi_export_n)
        rpt_nodi_export_var = sum((x - rpt_nodi_export_mean) ** 2 for x in rpt_nodi_export_scaled) / float(rpt_nodi_export_n)
        rpt_nodi_export_std = math.sqrt(rpt_nodi_export_var) or 1e-6
        rpt_nodi_export_outliers = sum(1 for x in rpt_nodi_export_scaled if abs(x - rpt_nodi_export_mean) > 2.0 * rpt_nodi_export_std)
        return {
            "entity": "ExportCursor",
            "metric": "flush_ms",
            "count": rpt_nodi_export_n,
            "mean": round(rpt_nodi_export_mean, 4),
            "std_dev": round(rpt_nodi_export_std, 4),
            "outliers": rpt_nodi_export_outliers,
        }

    def filter_export_cursor_above_nodi(self, min_flush_ms: float = 19.5) -> List[ReportingNotificationDispatcherExportCursorRecord]:
        """Return ExportCursor records in notification_dispatcher where flush_ms_nodi >= threshold."""
        return [r for r in self._rpt_nodi_export_registry.values() if r.flush_ms_nodi >= min_flush_ms]

    def export_export_cursor_snapshot_nodi(self) -> str:
        """Serialize ExportCursor notification_dispatcher registry state as JSON snapshot."""
        rpt_nodi_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_nodi_stage,
                "flush_ms": r.flush_ms_nodi,
                "score": r.compute_export_cursor_score_nodi(),
            }
            for r in self._rpt_nodi_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "notification_dispatcher", "entity": "ExportCursor", "rows": rpt_nodi_export_rows}, indent=2)

@dataclass
class ReportingNotificationDispatcherPivotBucketRecord:
    """Alert & Notification Dispatcher record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_nodi_stage: str = "PREPARING"
    rows_per_sec_nodi: float = 22.7
    rpt_nodi_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "nodi", "pivot_bucket"])
    rpt_nodi_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_nodi(self, weight: float = 1.43) -> float:
        """Evaluate nodi weighted rows_per_sec score for PivotBucket."""
        rpt_nodi_pivot__raw = (self.rows_per_sec_nodi * weight) + 2.7
        rpt_nodi_pivot__clamped = max(20.0, min(116.0, rpt_nodi_pivot__raw))
        return round(rpt_nodi_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket notification_dispatcher invariants and rows_per_sec bounds [20.0, 116.0]."""
        rpt_nodi_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_nodi_pivot__issues.append("RPT-nodi-05: missing pivot_bucket_id")
        if self.rows_per_sec_nodi < 20.0 or self.rows_per_sec_nodi > 116.0:
            rpt_nodi_pivot__issues.append(f"RPT-nodi-05: rows_per_sec={self.rows_per_sec_nodi} outside [20.0, 116.0]")
        if self.reporting_nodi_stage not in RPT_NOTIFICATION_DISPATCHER_STATES:
            rpt_nodi_pivot__issues.append(f"RPT-nodi-05: invalid stage {self.reporting_nodi_stage}")
        return len(rpt_nodi_pivot__issues) == 0, rpt_nodi_pivot__issues


class ReportingNotificationDispatcherPivotBucketProcessor:
    """Alert & Notification Dispatcher processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 116
    RPT_PIVOT_BUCKET_FACTOR = 1.43

    def __init__(self):
        self._rpt_nodi_pivot__registry: Dict[str, ReportingNotificationDispatcherPivotBucketRecord] = {}
        self._rpt_nodi_pivot__audit: List[str] = []

    def upsert_pivot_bucket_nodi(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingNotificationDispatcherPivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in notification_dispatcher."""
        rpt_nodi_pivot__rec = ReportingNotificationDispatcherPivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_nodi_stage=stage,
            rows_per_sec_nodi=float(value),
        )
        self._rpt_nodi_pivot__registry[rec_id] = rpt_nodi_pivot__rec
        self._rpt_nodi_pivot__audit.append(f"RPT:nodi:PivotBucket:{rec_id}={value:.2f}")
        return rpt_nodi_pivot__rec

    def smooth_pivot_bucket_series(self, rpt_nodi_pivot__series: List[float], alpha: float = 0.59) -> Dict[str, Any]:
        """Apply exponential smoothing over PivotBucket rows_per_sec time series."""
        if not rpt_nodi_pivot__series:
            return {"entity": "PivotBucket", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        rpt_nodi_pivot__ema = rpt_nodi_pivot__series[0] * self.RPT_PIVOT_BUCKET_FACTOR
        rpt_nodi_pivot__prev = rpt_nodi_pivot__ema
        for rpt_nodi_pivot__pt in rpt_nodi_pivot__series[1:]:
            rpt_nodi_pivot__prev = rpt_nodi_pivot__ema
            rpt_nodi_pivot__adj = (rpt_nodi_pivot__pt * self.RPT_PIVOT_BUCKET_FACTOR) + 2.7
            rpt_nodi_pivot__ema = (alpha * rpt_nodi_pivot__adj) + ((1.0 - alpha) * rpt_nodi_pivot__ema)
        return {
            "entity": "PivotBucket",
            "metric": "rows_per_sec",
            "ema": round(rpt_nodi_pivot__ema, 4),
            "slope": round(rpt_nodi_pivot__ema - rpt_nodi_pivot__prev, 4),
        }

    def filter_pivot_bucket_above_nodi(self, min_rows_per_sec: float = 34.0) -> List[ReportingNotificationDispatcherPivotBucketRecord]:
        """Return PivotBucket records in notification_dispatcher where rows_per_sec_nodi >= threshold."""
        return [r for r in self._rpt_nodi_pivot__registry.values() if r.rows_per_sec_nodi >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_nodi(self) -> str:
        """Serialize PivotBucket notification_dispatcher registry state as JSON snapshot."""
        rpt_nodi_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_nodi_stage,
                "rows_per_sec": r.rows_per_sec_nodi,
                "score": r.compute_pivot_bucket_score_nodi(),
            }
            for r in self._rpt_nodi_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "notification_dispatcher", "entity": "PivotBucket", "rows": rpt_nodi_pivot__rows}, indent=2)

@dataclass
class ReportingNotificationDispatcherScheduleCronRecord:
    """Alert & Notification Dispatcher record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_nodi_stage: str = "STREAMING"
    chunk_kb_nodi: float = 6.4
    rpt_nodi_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "nodi", "schedule_cron"])
    rpt_nodi_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_nodi(self, weight: float = 1.6) -> float:
        """Evaluate nodi weighted chunk_kb score for ScheduleCron."""
        rpt_nodi_schedu_raw = (self.chunk_kb_nodi * weight) + 0.4
        rpt_nodi_schedu_clamped = max(6.0, min(145.0, rpt_nodi_schedu_raw))
        return round(rpt_nodi_schedu_clamped, 4)

    def validate_schedule_cron_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron notification_dispatcher invariants and chunk_kb bounds [6.0, 145.0]."""
        rpt_nodi_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_nodi_schedu_issues.append("RPT-nodi-06: missing schedule_cron_id")
        if self.chunk_kb_nodi < 6.0 or self.chunk_kb_nodi > 145.0:
            rpt_nodi_schedu_issues.append(f"RPT-nodi-06: chunk_kb={self.chunk_kb_nodi} outside [6.0, 145.0]")
        if self.reporting_nodi_stage not in RPT_NOTIFICATION_DISPATCHER_STATES:
            rpt_nodi_schedu_issues.append(f"RPT-nodi-06: invalid stage {self.reporting_nodi_stage}")
        return len(rpt_nodi_schedu_issues) == 0, rpt_nodi_schedu_issues


class ReportingNotificationDispatcherScheduleCronProcessor:
    """Alert & Notification Dispatcher processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 145
    RPT_SCHEDULE_CRON_FACTOR = 1.6

    def __init__(self):
        self._rpt_nodi_schedu_registry: Dict[str, ReportingNotificationDispatcherScheduleCronRecord] = {}
        self._rpt_nodi_schedu_audit: List[str] = []

    def upsert_schedule_cron_nodi(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingNotificationDispatcherScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in notification_dispatcher."""
        rpt_nodi_schedu_rec = ReportingNotificationDispatcherScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_nodi_stage=stage,
            chunk_kb_nodi=float(value),
        )
        self._rpt_nodi_schedu_registry[rec_id] = rpt_nodi_schedu_rec
        self._rpt_nodi_schedu_audit.append(f"RPT:nodi:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_nodi_schedu_rec

    def quantiles_schedule_cron_band(self, rpt_nodi_schedu_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScheduleCron chunk_kb."""
        if not rpt_nodi_schedu_values:
            return {"entity": "ScheduleCron", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_nodi_schedu_sorted = sorted(round(v * self.RPT_SCHEDULE_CRON_FACTOR + 0.4, 4) for v in rpt_nodi_schedu_values)
        rpt_nodi_schedu_k = len(rpt_nodi_schedu_sorted) - 1
        rpt_nodi_schedu_p25 = rpt_nodi_schedu_sorted[int(0.25 * rpt_nodi_schedu_k)]
        rpt_nodi_schedu_p50 = rpt_nodi_schedu_sorted[int(0.50 * rpt_nodi_schedu_k)]
        rpt_nodi_schedu_p90 = rpt_nodi_schedu_sorted[int(0.90 * rpt_nodi_schedu_k)]
        return {
            "entity": "ScheduleCron",
            "metric": "chunk_kb",
            "p25": rpt_nodi_schedu_p25,
            "p50": rpt_nodi_schedu_p50,
            "p90": rpt_nodi_schedu_p90,
        }

    def filter_schedule_cron_above_nodi(self, min_chunk_kb: float = 23.5) -> List[ReportingNotificationDispatcherScheduleCronRecord]:
        """Return ScheduleCron records in notification_dispatcher where chunk_kb_nodi >= threshold."""
        return [r for r in self._rpt_nodi_schedu_registry.values() if r.chunk_kb_nodi >= min_chunk_kb]

    def export_schedule_cron_snapshot_nodi(self) -> str:
        """Serialize ScheduleCron notification_dispatcher registry state as JSON snapshot."""
        rpt_nodi_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_nodi_stage,
                "chunk_kb": r.chunk_kb_nodi,
                "score": r.compute_schedule_cron_score_nodi(),
            }
            for r in self._rpt_nodi_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "notification_dispatcher", "entity": "ScheduleCron", "rows": rpt_nodi_schedu_rows}, indent=2)
