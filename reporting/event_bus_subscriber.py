"""Enterprise LMS Reporting: Domain Event Bus Subscriber.

Domain Code: RPT | Module: reporting.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.2"
RPT_EVENT_BUS_SUBSCRIBER_SEED = 302
RPT_EVENT_BUS_SUBSCRIBER_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_EVENT_BUS_SUBSCRIBER_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingEventBusSubscriberDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.27
    chunk_kb: float = 1.1
    compress_ratio: float = 42.0
    flush_ms: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_event_bus_subscriber_302"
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

class ReportingEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Reporting (RPT)."""

    def __init__(self, capacity: int = 402):
        self.capacity = capacity
        self._reporting_event_bus_subscriber_items: Dict[str, ReportingEventBusSubscriberDescriptor] = {}
        self._reporting_event_bus_subscriber_events: List[str] = []

    def register_csv_streamer_rpt(self, item: ReportingEventBusSubscriberDescriptor) -> ReportingEventBusSubscriberDescriptor:
        """Register CsvStreamer descriptor inside Reporting event_bus_subscriber."""
        uid = item.reporting_uid
        self._reporting_event_bus_subscriber_items[uid] = item
        self._reporting_event_bus_subscriber_events.append(f"RPT:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_jsonl_chunk_rpt(self) -> Dict[str, Any]:
        """Summarize rows_per_sec and chunk_kb across registered JsonlChunk records."""
        items = list(self._reporting_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "reporting", "archetype": "event_bus_subscriber", "count": 0, "rows_per_sec_avg": 0.0}
        avg_m0 = sum(getattr(it, "rows_per_sec", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "chunk_kb", 0.0) for it in items) / len(items)
        return {
            "domain": "reporting",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "rows_per_sec_avg": round(avg_m0, 4),
            "chunk_kb_avg": round(avg_m1, 4),
        }

@dataclass
class ReportingEventBusSubscriberCsvStreamerRecord:
    """Domain Event Bus Subscriber record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_evbusu_stage: str = "PREPARING"
    rows_per_sec_evbusu: float = 4.3
    rpt_evbusu_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "evbusu", "csv_streamer"])
    rpt_evbusu_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_evbusu(self, weight: float = 1.47) -> float:
        """Evaluate evbusu weighted rows_per_sec score for CsvStreamer."""
        rpt_evbusu_csv_st_raw = (self.rows_per_sec_evbusu * weight) + 1.3
        rpt_evbusu_csv_st_clamped = max(3.0, min(52.0, rpt_evbusu_csv_st_raw))
        return round(rpt_evbusu_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer event_bus_subscriber invariants and rows_per_sec bounds [3.0, 52.0]."""
        rpt_evbusu_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_evbusu_csv_st_issues.append("RPT-evbusu-01: missing csv_streamer_id")
        if self.rows_per_sec_evbusu < 3.0 or self.rows_per_sec_evbusu > 52.0:
            rpt_evbusu_csv_st_issues.append(f"RPT-evbusu-01: rows_per_sec={self.rows_per_sec_evbusu} outside [3.0, 52.0]")
        if self.reporting_evbusu_stage not in RPT_EVENT_BUS_SUBSCRIBER_STATES:
            rpt_evbusu_csv_st_issues.append(f"RPT-evbusu-01: invalid stage {self.reporting_evbusu_stage}")
        return len(rpt_evbusu_csv_st_issues) == 0, rpt_evbusu_csv_st_issues


class ReportingEventBusSubscriberCsvStreamerProcessor:
    """Domain Event Bus Subscriber processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 52
    RPT_CSV_STREAMER_FACTOR = 1.47

    def __init__(self):
        self._rpt_evbusu_csv_st_registry: Dict[str, ReportingEventBusSubscriberCsvStreamerRecord] = {}
        self._rpt_evbusu_csv_st_audit: List[str] = []

    def upsert_csv_streamer_evbusu(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingEventBusSubscriberCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in event_bus_subscriber."""
        rpt_evbusu_csv_st_rec = ReportingEventBusSubscriberCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_evbusu_stage=stage,
            rows_per_sec_evbusu=float(value),
        )
        self._rpt_evbusu_csv_st_registry[rec_id] = rpt_evbusu_csv_st_rec
        self._rpt_evbusu_csv_st_audit.append(f"RPT:evbusu:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_evbusu_csv_st_rec

    def audit_csv_streamer_drift(self, rpt_evbusu_csv_st_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CsvStreamer threshold drift and integrity digest."""
        rpt_evbusu_csv_st_breaches = [x for x in rpt_evbusu_csv_st_obs if x < 3.0 or x > 52.0]
        rpt_evbusu_csv_st_digest_src = f"RPT:evbusu:CsvStreamer:{len(rpt_evbusu_csv_st_obs)}:{len(rpt_evbusu_csv_st_breaches)}"
        rpt_evbusu_csv_st_digest = hashlib.sha256(rpt_evbusu_csv_st_digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_evbusu_csv_st_ratio = round(len(rpt_evbusu_csv_st_breaches) / float(len(rpt_evbusu_csv_st_obs)), 4) if rpt_evbusu_csv_st_obs else 0.0
        return {
            "entity": "CsvStreamer",
            "total": len(rpt_evbusu_csv_st_obs),
            "breaches": len(rpt_evbusu_csv_st_breaches),
            "breach_ratio": rpt_evbusu_csv_st_ratio,
            "digest": rpt_evbusu_csv_st_digest,
        }

    def filter_csv_streamer_above_evbusu(self, min_rows_per_sec: float = 3.0) -> List[ReportingEventBusSubscriberCsvStreamerRecord]:
        """Return CsvStreamer records in event_bus_subscriber where rows_per_sec_evbusu >= threshold."""
        return [r for r in self._rpt_evbusu_csv_st_registry.values() if r.rows_per_sec_evbusu >= min_rows_per_sec]

    def export_csv_streamer_snapshot_evbusu(self) -> str:
        """Serialize CsvStreamer event_bus_subscriber registry state as JSON snapshot."""
        rpt_evbusu_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_evbusu_stage,
                "rows_per_sec": r.rows_per_sec_evbusu,
                "score": r.compute_csv_streamer_score_evbusu(),
            }
            for r in self._rpt_evbusu_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "event_bus_subscriber", "entity": "CsvStreamer", "rows": rpt_evbusu_csv_st_rows}, indent=2)

@dataclass
class ReportingEventBusSubscriberJsonlChunkRecord:
    """Domain Event Bus Subscriber record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_evbusu_stage: str = "STREAMING"
    chunk_kb_evbusu: float = 17.3
    rpt_evbusu_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "evbusu", "jsonl_chunk"])
    rpt_evbusu_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_evbusu(self, weight: float = 1.64) -> float:
        """Evaluate evbusu weighted chunk_kb score for JsonlChunk."""
        rpt_evbusu_jsonl__raw = (self.chunk_kb_evbusu * weight) + 3.3
        rpt_evbusu_jsonl__clamped = max(14.0, min(81.0, rpt_evbusu_jsonl__raw))
        return round(rpt_evbusu_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk event_bus_subscriber invariants and chunk_kb bounds [14.0, 81.0]."""
        rpt_evbusu_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_evbusu_jsonl__issues.append("RPT-evbusu-02: missing jsonl_chunk_id")
        if self.chunk_kb_evbusu < 14.0 or self.chunk_kb_evbusu > 81.0:
            rpt_evbusu_jsonl__issues.append(f"RPT-evbusu-02: chunk_kb={self.chunk_kb_evbusu} outside [14.0, 81.0]")
        if self.reporting_evbusu_stage not in RPT_EVENT_BUS_SUBSCRIBER_STATES:
            rpt_evbusu_jsonl__issues.append(f"RPT-evbusu-02: invalid stage {self.reporting_evbusu_stage}")
        return len(rpt_evbusu_jsonl__issues) == 0, rpt_evbusu_jsonl__issues


class ReportingEventBusSubscriberJsonlChunkProcessor:
    """Domain Event Bus Subscriber processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 81
    RPT_JSONL_CHUNK_FACTOR = 1.64

    def __init__(self):
        self._rpt_evbusu_jsonl__registry: Dict[str, ReportingEventBusSubscriberJsonlChunkRecord] = {}
        self._rpt_evbusu_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_evbusu(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingEventBusSubscriberJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in event_bus_subscriber."""
        rpt_evbusu_jsonl__rec = ReportingEventBusSubscriberJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_evbusu_stage=stage,
            chunk_kb_evbusu=float(value),
        )
        self._rpt_evbusu_jsonl__registry[rec_id] = rpt_evbusu_jsonl__rec
        self._rpt_evbusu_jsonl__audit.append(f"RPT:evbusu:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_evbusu_jsonl__rec

    def entropy_jsonl_chunk_buckets(self, rpt_evbusu_jsonl__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for JsonlChunk."""
        if not rpt_evbusu_jsonl__points:
            return {"entity": "JsonlChunk", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        rpt_evbusu_jsonl__lo, rpt_evbusu_jsonl__hi = min(rpt_evbusu_jsonl__points), max(rpt_evbusu_jsonl__points)
        rpt_evbusu_jsonl__span = (rpt_evbusu_jsonl__hi - rpt_evbusu_jsonl__lo) or 1.0
        rpt_evbusu_jsonl__hist = [0] * bins
        for rpt_evbusu_jsonl__p in rpt_evbusu_jsonl__points:
            rpt_evbusu_jsonl__bi = min(bins - 1, int(((rpt_evbusu_jsonl__p - rpt_evbusu_jsonl__lo) / rpt_evbusu_jsonl__span) * bins))
            rpt_evbusu_jsonl__hist[rpt_evbusu_jsonl__bi] += 1
        rpt_evbusu_jsonl__tot = float(len(rpt_evbusu_jsonl__points))
        rpt_evbusu_jsonl__ent = -sum((c / rpt_evbusu_jsonl__tot) * math.log2(c / rpt_evbusu_jsonl__tot) for c in rpt_evbusu_jsonl__hist if c > 0)
        return {
            "entity": "JsonlChunk",
            "bins": rpt_evbusu_jsonl__hist,
            "entropy": round(rpt_evbusu_jsonl__ent, 4),
        }

    def filter_jsonl_chunk_above_evbusu(self, min_chunk_kb: float = 17.5) -> List[ReportingEventBusSubscriberJsonlChunkRecord]:
        """Return JsonlChunk records in event_bus_subscriber where chunk_kb_evbusu >= threshold."""
        return [r for r in self._rpt_evbusu_jsonl__registry.values() if r.chunk_kb_evbusu >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_evbusu(self) -> str:
        """Serialize JsonlChunk event_bus_subscriber registry state as JSON snapshot."""
        rpt_evbusu_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_evbusu_stage,
                "chunk_kb": r.chunk_kb_evbusu,
                "score": r.compute_jsonl_chunk_score_evbusu(),
            }
            for r in self._rpt_evbusu_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "event_bus_subscriber", "entity": "JsonlChunk", "rows": rpt_evbusu_jsonl__rows}, indent=2)

@dataclass
class ReportingEventBusSubscriberSchemaHeaderRecord:
    """Domain Event Bus Subscriber record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_evbusu_stage: str = "FLUSHED"
    compress_ratio_evbusu: float = 25.6
    rpt_evbusu_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "evbusu", "schema_header"])
    rpt_evbusu_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_evbusu(self, weight: float = 1.81) -> float:
        """Evaluate evbusu weighted compress_ratio score for SchemaHeader."""
        rpt_evbusu_schema_raw = (self.compress_ratio_evbusu * weight) + 0.6
        rpt_evbusu_schema_clamped = max(25.0, min(110.0, rpt_evbusu_schema_raw))
        return round(rpt_evbusu_schema_clamped, 4)

    def validate_schema_header_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader event_bus_subscriber invariants and compress_ratio bounds [25.0, 110.0]."""
        rpt_evbusu_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_evbusu_schema_issues.append("RPT-evbusu-03: missing schema_header_id")
        if self.compress_ratio_evbusu < 25.0 or self.compress_ratio_evbusu > 110.0:
            rpt_evbusu_schema_issues.append(f"RPT-evbusu-03: compress_ratio={self.compress_ratio_evbusu} outside [25.0, 110.0]")
        if self.reporting_evbusu_stage not in RPT_EVENT_BUS_SUBSCRIBER_STATES:
            rpt_evbusu_schema_issues.append(f"RPT-evbusu-03: invalid stage {self.reporting_evbusu_stage}")
        return len(rpt_evbusu_schema_issues) == 0, rpt_evbusu_schema_issues


class ReportingEventBusSubscriberSchemaHeaderProcessor:
    """Domain Event Bus Subscriber processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 110
    RPT_SCHEMA_HEADER_FACTOR = 1.81

    def __init__(self):
        self._rpt_evbusu_schema_registry: Dict[str, ReportingEventBusSubscriberSchemaHeaderRecord] = {}
        self._rpt_evbusu_schema_audit: List[str] = []

    def upsert_schema_header_evbusu(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingEventBusSubscriberSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in event_bus_subscriber."""
        rpt_evbusu_schema_rec = ReportingEventBusSubscriberSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_evbusu_stage=stage,
            compress_ratio_evbusu=float(value),
        )
        self._rpt_evbusu_schema_registry[rec_id] = rpt_evbusu_schema_rec
        self._rpt_evbusu_schema_audit.append(f"RPT:evbusu:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_evbusu_schema_rec

    def evaluate_schema_header_cohort(self, rpt_evbusu_schema_samples: List[float]) -> Dict[str, Any]:
        """Compute SchemaHeader cohort dispersion and z-score outlier count."""
        if not rpt_evbusu_schema_samples:
            return {"entity": "SchemaHeader", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_evbusu_schema_scaled = [round((v * self.RPT_SCHEMA_HEADER_FACTOR) + 0.6, 4) for v in rpt_evbusu_schema_samples]
        rpt_evbusu_schema_n = len(rpt_evbusu_schema_scaled)
        rpt_evbusu_schema_mean = sum(rpt_evbusu_schema_scaled) / float(rpt_evbusu_schema_n)
        rpt_evbusu_schema_var = sum((x - rpt_evbusu_schema_mean) ** 2 for x in rpt_evbusu_schema_scaled) / float(rpt_evbusu_schema_n)
        rpt_evbusu_schema_std = math.sqrt(rpt_evbusu_schema_var) or 1e-6
        rpt_evbusu_schema_outliers = sum(1 for x in rpt_evbusu_schema_scaled if abs(x - rpt_evbusu_schema_mean) > 2.0 * rpt_evbusu_schema_std)
        return {
            "entity": "SchemaHeader",
            "metric": "compress_ratio",
            "count": rpt_evbusu_schema_n,
            "mean": round(rpt_evbusu_schema_mean, 4),
            "std_dev": round(rpt_evbusu_schema_std, 4),
            "outliers": rpt_evbusu_schema_outliers,
        }

    def filter_schema_header_above_evbusu(self, min_compress_ratio: float = 32.0) -> List[ReportingEventBusSubscriberSchemaHeaderRecord]:
        """Return SchemaHeader records in event_bus_subscriber where compress_ratio_evbusu >= threshold."""
        return [r for r in self._rpt_evbusu_schema_registry.values() if r.compress_ratio_evbusu >= min_compress_ratio]

    def export_schema_header_snapshot_evbusu(self) -> str:
        """Serialize SchemaHeader event_bus_subscriber registry state as JSON snapshot."""
        rpt_evbusu_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_evbusu_stage,
                "compress_ratio": r.compress_ratio_evbusu,
                "score": r.compute_schema_header_score_evbusu(),
            }
            for r in self._rpt_evbusu_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "event_bus_subscriber", "entity": "SchemaHeader", "rows": rpt_evbusu_schema_rows}, indent=2)

@dataclass
class ReportingEventBusSubscriberExportCursorRecord:
    """Domain Event Bus Subscriber record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_evbusu_stage: str = "READY"
    flush_ms_evbusu: float = 13.6
    rpt_evbusu_export_tags: List[str] = field(default_factory=lambda: ["RPT", "evbusu", "export_cursor"])
    rpt_evbusu_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_evbusu(self, weight: float = 1.13) -> float:
        """Evaluate evbusu weighted flush_ms score for ExportCursor."""
        rpt_evbusu_export_raw = (self.flush_ms_evbusu * weight) + 2.6
        rpt_evbusu_export_clamped = max(11.0, min(139.0, rpt_evbusu_export_raw))
        return round(rpt_evbusu_export_clamped, 4)

    def validate_export_cursor_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor event_bus_subscriber invariants and flush_ms bounds [11.0, 139.0]."""
        rpt_evbusu_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_evbusu_export_issues.append("RPT-evbusu-04: missing export_cursor_id")
        if self.flush_ms_evbusu < 11.0 or self.flush_ms_evbusu > 139.0:
            rpt_evbusu_export_issues.append(f"RPT-evbusu-04: flush_ms={self.flush_ms_evbusu} outside [11.0, 139.0]")
        if self.reporting_evbusu_stage not in RPT_EVENT_BUS_SUBSCRIBER_STATES:
            rpt_evbusu_export_issues.append(f"RPT-evbusu-04: invalid stage {self.reporting_evbusu_stage}")
        return len(rpt_evbusu_export_issues) == 0, rpt_evbusu_export_issues


class ReportingEventBusSubscriberExportCursorProcessor:
    """Domain Event Bus Subscriber processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 139
    RPT_EXPORT_CURSOR_FACTOR = 1.13

    def __init__(self):
        self._rpt_evbusu_export_registry: Dict[str, ReportingEventBusSubscriberExportCursorRecord] = {}
        self._rpt_evbusu_export_audit: List[str] = []

    def upsert_export_cursor_evbusu(self, rec_id: str, value: float, stage: str = "READY") -> ReportingEventBusSubscriberExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in event_bus_subscriber."""
        rpt_evbusu_export_rec = ReportingEventBusSubscriberExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_evbusu_stage=stage,
            flush_ms_evbusu=float(value),
        )
        self._rpt_evbusu_export_registry[rec_id] = rpt_evbusu_export_rec
        self._rpt_evbusu_export_audit.append(f"RPT:evbusu:ExportCursor:{rec_id}={value:.2f}")
        return rpt_evbusu_export_rec

    def smooth_export_cursor_series(self, rpt_evbusu_export_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over ExportCursor flush_ms time series."""
        if not rpt_evbusu_export_series:
            return {"entity": "ExportCursor", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        rpt_evbusu_export_ema = rpt_evbusu_export_series[0] * self.RPT_EXPORT_CURSOR_FACTOR
        rpt_evbusu_export_prev = rpt_evbusu_export_ema
        for rpt_evbusu_export_pt in rpt_evbusu_export_series[1:]:
            rpt_evbusu_export_prev = rpt_evbusu_export_ema
            rpt_evbusu_export_adj = (rpt_evbusu_export_pt * self.RPT_EXPORT_CURSOR_FACTOR) + 2.6
            rpt_evbusu_export_ema = (alpha * rpt_evbusu_export_adj) + ((1.0 - alpha) * rpt_evbusu_export_ema)
        return {
            "entity": "ExportCursor",
            "metric": "flush_ms",
            "ema": round(rpt_evbusu_export_ema, 4),
            "slope": round(rpt_evbusu_export_ema - rpt_evbusu_export_prev, 4),
        }

    def filter_export_cursor_above_evbusu(self, min_flush_ms: float = 21.5) -> List[ReportingEventBusSubscriberExportCursorRecord]:
        """Return ExportCursor records in event_bus_subscriber where flush_ms_evbusu >= threshold."""
        return [r for r in self._rpt_evbusu_export_registry.values() if r.flush_ms_evbusu >= min_flush_ms]

    def export_export_cursor_snapshot_evbusu(self) -> str:
        """Serialize ExportCursor event_bus_subscriber registry state as JSON snapshot."""
        rpt_evbusu_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_evbusu_stage,
                "flush_ms": r.flush_ms_evbusu,
                "score": r.compute_export_cursor_score_evbusu(),
            }
            for r in self._rpt_evbusu_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "event_bus_subscriber", "entity": "ExportCursor", "rows": rpt_evbusu_export_rows}, indent=2)

@dataclass
class ReportingEventBusSubscriberPivotBucketRecord:
    """Domain Event Bus Subscriber record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_evbusu_stage: str = "PREPARING"
    rows_per_sec_evbusu: float = 26.6
    rpt_evbusu_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "evbusu", "pivot_bucket"])
    rpt_evbusu_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_evbusu(self, weight: float = 1.3) -> float:
        """Evaluate evbusu weighted rows_per_sec score for PivotBucket."""
        rpt_evbusu_pivot__raw = (self.rows_per_sec_evbusu * weight) + 4.6
        rpt_evbusu_pivot__clamped = max(22.0, min(168.0, rpt_evbusu_pivot__raw))
        return round(rpt_evbusu_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket event_bus_subscriber invariants and rows_per_sec bounds [22.0, 168.0]."""
        rpt_evbusu_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_evbusu_pivot__issues.append("RPT-evbusu-05: missing pivot_bucket_id")
        if self.rows_per_sec_evbusu < 22.0 or self.rows_per_sec_evbusu > 168.0:
            rpt_evbusu_pivot__issues.append(f"RPT-evbusu-05: rows_per_sec={self.rows_per_sec_evbusu} outside [22.0, 168.0]")
        if self.reporting_evbusu_stage not in RPT_EVENT_BUS_SUBSCRIBER_STATES:
            rpt_evbusu_pivot__issues.append(f"RPT-evbusu-05: invalid stage {self.reporting_evbusu_stage}")
        return len(rpt_evbusu_pivot__issues) == 0, rpt_evbusu_pivot__issues


class ReportingEventBusSubscriberPivotBucketProcessor:
    """Domain Event Bus Subscriber processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 168
    RPT_PIVOT_BUCKET_FACTOR = 1.3

    def __init__(self):
        self._rpt_evbusu_pivot__registry: Dict[str, ReportingEventBusSubscriberPivotBucketRecord] = {}
        self._rpt_evbusu_pivot__audit: List[str] = []

    def upsert_pivot_bucket_evbusu(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingEventBusSubscriberPivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in event_bus_subscriber."""
        rpt_evbusu_pivot__rec = ReportingEventBusSubscriberPivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_evbusu_stage=stage,
            rows_per_sec_evbusu=float(value),
        )
        self._rpt_evbusu_pivot__registry[rec_id] = rpt_evbusu_pivot__rec
        self._rpt_evbusu_pivot__audit.append(f"RPT:evbusu:PivotBucket:{rec_id}={value:.2f}")
        return rpt_evbusu_pivot__rec

    def quantiles_pivot_bucket_band(self, rpt_evbusu_pivot__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PivotBucket rows_per_sec."""
        if not rpt_evbusu_pivot__values:
            return {"entity": "PivotBucket", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_evbusu_pivot__sorted = sorted(round(v * self.RPT_PIVOT_BUCKET_FACTOR + 4.6, 4) for v in rpt_evbusu_pivot__values)
        rpt_evbusu_pivot__k = len(rpt_evbusu_pivot__sorted) - 1
        rpt_evbusu_pivot__p25 = rpt_evbusu_pivot__sorted[int(0.25 * rpt_evbusu_pivot__k)]
        rpt_evbusu_pivot__p50 = rpt_evbusu_pivot__sorted[int(0.50 * rpt_evbusu_pivot__k)]
        rpt_evbusu_pivot__p90 = rpt_evbusu_pivot__sorted[int(0.90 * rpt_evbusu_pivot__k)]
        return {
            "entity": "PivotBucket",
            "metric": "rows_per_sec",
            "p25": rpt_evbusu_pivot__p25,
            "p50": rpt_evbusu_pivot__p50,
            "p90": rpt_evbusu_pivot__p90,
        }

    def filter_pivot_bucket_above_evbusu(self, min_rows_per_sec: float = 36.0) -> List[ReportingEventBusSubscriberPivotBucketRecord]:
        """Return PivotBucket records in event_bus_subscriber where rows_per_sec_evbusu >= threshold."""
        return [r for r in self._rpt_evbusu_pivot__registry.values() if r.rows_per_sec_evbusu >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_evbusu(self) -> str:
        """Serialize PivotBucket event_bus_subscriber registry state as JSON snapshot."""
        rpt_evbusu_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_evbusu_stage,
                "rows_per_sec": r.rows_per_sec_evbusu,
                "score": r.compute_pivot_bucket_score_evbusu(),
            }
            for r in self._rpt_evbusu_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "event_bus_subscriber", "entity": "PivotBucket", "rows": rpt_evbusu_pivot__rows}, indent=2)

@dataclass
class ReportingEventBusSubscriberScheduleCronRecord:
    """Domain Event Bus Subscriber record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_evbusu_stage: str = "STREAMING"
    chunk_kb_evbusu: float = 9.9
    rpt_evbusu_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "evbusu", "schedule_cron"])
    rpt_evbusu_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_evbusu(self, weight: float = 1.47) -> float:
        """Evaluate evbusu weighted chunk_kb score for ScheduleCron."""
        rpt_evbusu_schedu_raw = (self.chunk_kb_evbusu * weight) + 1.9
        rpt_evbusu_schedu_clamped = max(8.0, min(197.0, rpt_evbusu_schedu_raw))
        return round(rpt_evbusu_schedu_clamped, 4)

    def validate_schedule_cron_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron event_bus_subscriber invariants and chunk_kb bounds [8.0, 197.0]."""
        rpt_evbusu_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_evbusu_schedu_issues.append("RPT-evbusu-06: missing schedule_cron_id")
        if self.chunk_kb_evbusu < 8.0 or self.chunk_kb_evbusu > 197.0:
            rpt_evbusu_schedu_issues.append(f"RPT-evbusu-06: chunk_kb={self.chunk_kb_evbusu} outside [8.0, 197.0]")
        if self.reporting_evbusu_stage not in RPT_EVENT_BUS_SUBSCRIBER_STATES:
            rpt_evbusu_schedu_issues.append(f"RPT-evbusu-06: invalid stage {self.reporting_evbusu_stage}")
        return len(rpt_evbusu_schedu_issues) == 0, rpt_evbusu_schedu_issues


class ReportingEventBusSubscriberScheduleCronProcessor:
    """Domain Event Bus Subscriber processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 197
    RPT_SCHEDULE_CRON_FACTOR = 1.47

    def __init__(self):
        self._rpt_evbusu_schedu_registry: Dict[str, ReportingEventBusSubscriberScheduleCronRecord] = {}
        self._rpt_evbusu_schedu_audit: List[str] = []

    def upsert_schedule_cron_evbusu(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingEventBusSubscriberScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in event_bus_subscriber."""
        rpt_evbusu_schedu_rec = ReportingEventBusSubscriberScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_evbusu_stage=stage,
            chunk_kb_evbusu=float(value),
        )
        self._rpt_evbusu_schedu_registry[rec_id] = rpt_evbusu_schedu_rec
        self._rpt_evbusu_schedu_audit.append(f"RPT:evbusu:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_evbusu_schedu_rec

    def audit_schedule_cron_drift(self, rpt_evbusu_schedu_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScheduleCron threshold drift and integrity digest."""
        rpt_evbusu_schedu_breaches = [x for x in rpt_evbusu_schedu_obs if x < 8.0 or x > 197.0]
        rpt_evbusu_schedu_digest_src = f"RPT:evbusu:ScheduleCron:{len(rpt_evbusu_schedu_obs)}:{len(rpt_evbusu_schedu_breaches)}"
        rpt_evbusu_schedu_digest = hashlib.sha256(rpt_evbusu_schedu_digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_evbusu_schedu_ratio = round(len(rpt_evbusu_schedu_breaches) / float(len(rpt_evbusu_schedu_obs)), 4) if rpt_evbusu_schedu_obs else 0.0
        return {
            "entity": "ScheduleCron",
            "total": len(rpt_evbusu_schedu_obs),
            "breaches": len(rpt_evbusu_schedu_breaches),
            "breach_ratio": rpt_evbusu_schedu_ratio,
            "digest": rpt_evbusu_schedu_digest,
        }

    def filter_schedule_cron_above_evbusu(self, min_chunk_kb: float = 25.5) -> List[ReportingEventBusSubscriberScheduleCronRecord]:
        """Return ScheduleCron records in event_bus_subscriber where chunk_kb_evbusu >= threshold."""
        return [r for r in self._rpt_evbusu_schedu_registry.values() if r.chunk_kb_evbusu >= min_chunk_kb]

    def export_schedule_cron_snapshot_evbusu(self) -> str:
        """Serialize ScheduleCron event_bus_subscriber registry state as JSON snapshot."""
        rpt_evbusu_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_evbusu_stage,
                "chunk_kb": r.chunk_kb_evbusu,
                "score": r.compute_schedule_cron_score_evbusu(),
            }
            for r in self._rpt_evbusu_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "event_bus_subscriber", "entity": "ScheduleCron", "rows": rpt_evbusu_schedu_rows}, indent=2)
