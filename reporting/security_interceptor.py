"""Enterprise LMS Reporting: Security Boundary Interceptor.

Domain Code: RPT | Module: reporting.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_SECURITY_INTERCEPTOR_VERSION = "2.6.9"
RPT_SECURITY_INTERCEPTOR_SEED = 379
RPT_SECURITY_INTERCEPTOR_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_SECURITY_INTERCEPTOR_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingSecurityInterceptorDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.54
    chunk_kb: float = 1.95
    compress_ratio: float = 29.0
    flush_ms: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_security_interceptor_379"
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

class ReportingSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Reporting (RPT)."""

    def __init__(self, capacity: float = 39.0, refill_per_sec: float = 6.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._reporting_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_csv_streamer_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for CsvStreamer actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._reporting_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._reporting_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._reporting_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_jsonl_chunk_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from JsonlChunk input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class ReportingSecurityInterceptorCsvStreamerRecord:
    """Security Boundary Interceptor record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_sein_stage: str = "PREPARING"
    rows_per_sec_sein: float = 5.9
    rpt_sein_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "csv_streamer"])
    rpt_sein_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_sein(self, weight: float = 1.39) -> float:
        """Evaluate sein weighted rows_per_sec score for CsvStreamer."""
        rpt_sein_csv_st_raw = (self.rows_per_sec_sein * weight) + 0.9
        rpt_sein_csv_st_clamped = max(5.0, min(129.0, rpt_sein_csv_st_raw))
        return round(rpt_sein_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer security_interceptor invariants and rows_per_sec bounds [5.0, 129.0]."""
        rpt_sein_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_sein_csv_st_issues.append("RPT-sein-01: missing csv_streamer_id")
        if self.rows_per_sec_sein < 5.0 or self.rows_per_sec_sein > 129.0:
            rpt_sein_csv_st_issues.append(f"RPT-sein-01: rows_per_sec={self.rows_per_sec_sein} outside [5.0, 129.0]")
        if self.reporting_sein_stage not in RPT_SECURITY_INTERCEPTOR_STATES:
            rpt_sein_csv_st_issues.append(f"RPT-sein-01: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_csv_st_issues) == 0, rpt_sein_csv_st_issues


class ReportingSecurityInterceptorCsvStreamerProcessor:
    """Security Boundary Interceptor processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 129
    RPT_CSV_STREAMER_FACTOR = 1.39

    def __init__(self):
        self._rpt_sein_csv_st_registry: Dict[str, ReportingSecurityInterceptorCsvStreamerRecord] = {}
        self._rpt_sein_csv_st_audit: List[str] = []

    def upsert_csv_streamer_sein(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingSecurityInterceptorCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in security_interceptor."""
        rpt_sein_csv_st_rec = ReportingSecurityInterceptorCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_sein_stage=stage,
            rows_per_sec_sein=float(value),
        )
        self._rpt_sein_csv_st_registry[rec_id] = rpt_sein_csv_st_rec
        self._rpt_sein_csv_st_audit.append(f"RPT:sein:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_sein_csv_st_rec

    def entropy_csv_streamer_buckets(self, rpt_sein_csv_st_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for CsvStreamer."""
        if not rpt_sein_csv_st_points:
            return {"entity": "CsvStreamer", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        rpt_sein_csv_st_lo, rpt_sein_csv_st_hi = min(rpt_sein_csv_st_points), max(rpt_sein_csv_st_points)
        rpt_sein_csv_st_span = (rpt_sein_csv_st_hi - rpt_sein_csv_st_lo) or 1.0
        rpt_sein_csv_st_hist = [0] * bins
        for rpt_sein_csv_st_p in rpt_sein_csv_st_points:
            rpt_sein_csv_st_bi = min(bins - 1, int(((rpt_sein_csv_st_p - rpt_sein_csv_st_lo) / rpt_sein_csv_st_span) * bins))
            rpt_sein_csv_st_hist[rpt_sein_csv_st_bi] += 1
        rpt_sein_csv_st_tot = float(len(rpt_sein_csv_st_points))
        rpt_sein_csv_st_ent = -sum((c / rpt_sein_csv_st_tot) * math.log2(c / rpt_sein_csv_st_tot) for c in rpt_sein_csv_st_hist if c > 0)
        return {
            "entity": "CsvStreamer",
            "bins": rpt_sein_csv_st_hist,
            "entropy": round(rpt_sein_csv_st_ent, 4),
        }

    def filter_csv_streamer_above_sein(self, min_rows_per_sec: float = 5.0) -> List[ReportingSecurityInterceptorCsvStreamerRecord]:
        """Return CsvStreamer records in security_interceptor where rows_per_sec_sein >= threshold."""
        return [r for r in self._rpt_sein_csv_st_registry.values() if r.rows_per_sec_sein >= min_rows_per_sec]

    def export_csv_streamer_snapshot_sein(self) -> str:
        """Serialize CsvStreamer security_interceptor registry state as JSON snapshot."""
        rpt_sein_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_sein_stage,
                "rows_per_sec": r.rows_per_sec_sein,
                "score": r.compute_csv_streamer_score_sein(),
            }
            for r in self._rpt_sein_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "security_interceptor", "entity": "CsvStreamer", "rows": rpt_sein_csv_st_rows}, indent=2)

@dataclass
class ReportingSecurityInterceptorJsonlChunkRecord:
    """Security Boundary Interceptor record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_sein_stage: str = "STREAMING"
    chunk_kb_sein: float = 17.2
    rpt_sein_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "jsonl_chunk"])
    rpt_sein_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_sein(self, weight: float = 1.56) -> float:
        """Evaluate sein weighted chunk_kb score for JsonlChunk."""
        rpt_sein_jsonl__raw = (self.chunk_kb_sein * weight) + 1.2
        rpt_sein_jsonl__clamped = max(16.0, min(158.0, rpt_sein_jsonl__raw))
        return round(rpt_sein_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk security_interceptor invariants and chunk_kb bounds [16.0, 158.0]."""
        rpt_sein_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_sein_jsonl__issues.append("RPT-sein-02: missing jsonl_chunk_id")
        if self.chunk_kb_sein < 16.0 or self.chunk_kb_sein > 158.0:
            rpt_sein_jsonl__issues.append(f"RPT-sein-02: chunk_kb={self.chunk_kb_sein} outside [16.0, 158.0]")
        if self.reporting_sein_stage not in RPT_SECURITY_INTERCEPTOR_STATES:
            rpt_sein_jsonl__issues.append(f"RPT-sein-02: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_jsonl__issues) == 0, rpt_sein_jsonl__issues


class ReportingSecurityInterceptorJsonlChunkProcessor:
    """Security Boundary Interceptor processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 158
    RPT_JSONL_CHUNK_FACTOR = 1.56

    def __init__(self):
        self._rpt_sein_jsonl__registry: Dict[str, ReportingSecurityInterceptorJsonlChunkRecord] = {}
        self._rpt_sein_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_sein(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingSecurityInterceptorJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in security_interceptor."""
        rpt_sein_jsonl__rec = ReportingSecurityInterceptorJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_sein_stage=stage,
            chunk_kb_sein=float(value),
        )
        self._rpt_sein_jsonl__registry[rec_id] = rpt_sein_jsonl__rec
        self._rpt_sein_jsonl__audit.append(f"RPT:sein:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_sein_jsonl__rec

    def evaluate_jsonl_chunk_cohort(self, rpt_sein_jsonl__samples: List[float]) -> Dict[str, Any]:
        """Compute JsonlChunk cohort dispersion and z-score outlier count."""
        if not rpt_sein_jsonl__samples:
            return {"entity": "JsonlChunk", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_sein_jsonl__scaled = [round((v * self.RPT_JSONL_CHUNK_FACTOR) + 1.2, 4) for v in rpt_sein_jsonl__samples]
        rpt_sein_jsonl__n = len(rpt_sein_jsonl__scaled)
        rpt_sein_jsonl__mean = sum(rpt_sein_jsonl__scaled) / float(rpt_sein_jsonl__n)
        rpt_sein_jsonl__var = sum((x - rpt_sein_jsonl__mean) ** 2 for x in rpt_sein_jsonl__scaled) / float(rpt_sein_jsonl__n)
        rpt_sein_jsonl__std = math.sqrt(rpt_sein_jsonl__var) or 1e-6
        rpt_sein_jsonl__outliers = sum(1 for x in rpt_sein_jsonl__scaled if abs(x - rpt_sein_jsonl__mean) > 2.0 * rpt_sein_jsonl__std)
        return {
            "entity": "JsonlChunk",
            "metric": "chunk_kb",
            "count": rpt_sein_jsonl__n,
            "mean": round(rpt_sein_jsonl__mean, 4),
            "std_dev": round(rpt_sein_jsonl__std, 4),
            "outliers": rpt_sein_jsonl__outliers,
        }

    def filter_jsonl_chunk_above_sein(self, min_chunk_kb: float = 19.5) -> List[ReportingSecurityInterceptorJsonlChunkRecord]:
        """Return JsonlChunk records in security_interceptor where chunk_kb_sein >= threshold."""
        return [r for r in self._rpt_sein_jsonl__registry.values() if r.chunk_kb_sein >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_sein(self) -> str:
        """Serialize JsonlChunk security_interceptor registry state as JSON snapshot."""
        rpt_sein_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_sein_stage,
                "chunk_kb": r.chunk_kb_sein,
                "score": r.compute_jsonl_chunk_score_sein(),
            }
            for r in self._rpt_sein_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "security_interceptor", "entity": "JsonlChunk", "rows": rpt_sein_jsonl__rows}, indent=2)

@dataclass
class ReportingSecurityInterceptorSchemaHeaderRecord:
    """Security Boundary Interceptor record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_sein_stage: str = "FLUSHED"
    compress_ratio_sein: float = 3.5
    rpt_sein_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "schema_header"])
    rpt_sein_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_sein(self, weight: float = 1.73) -> float:
        """Evaluate sein weighted compress_ratio score for SchemaHeader."""
        rpt_sein_schema_raw = (self.compress_ratio_sein * weight) + 1.5
        rpt_sein_schema_clamped = max(2.0, min(187.0, rpt_sein_schema_raw))
        return round(rpt_sein_schema_clamped, 4)

    def validate_schema_header_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader security_interceptor invariants and compress_ratio bounds [2.0, 187.0]."""
        rpt_sein_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_sein_schema_issues.append("RPT-sein-03: missing schema_header_id")
        if self.compress_ratio_sein < 2.0 or self.compress_ratio_sein > 187.0:
            rpt_sein_schema_issues.append(f"RPT-sein-03: compress_ratio={self.compress_ratio_sein} outside [2.0, 187.0]")
        if self.reporting_sein_stage not in RPT_SECURITY_INTERCEPTOR_STATES:
            rpt_sein_schema_issues.append(f"RPT-sein-03: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_schema_issues) == 0, rpt_sein_schema_issues


class ReportingSecurityInterceptorSchemaHeaderProcessor:
    """Security Boundary Interceptor processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 187
    RPT_SCHEMA_HEADER_FACTOR = 1.73

    def __init__(self):
        self._rpt_sein_schema_registry: Dict[str, ReportingSecurityInterceptorSchemaHeaderRecord] = {}
        self._rpt_sein_schema_audit: List[str] = []

    def upsert_schema_header_sein(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingSecurityInterceptorSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in security_interceptor."""
        rpt_sein_schema_rec = ReportingSecurityInterceptorSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_sein_stage=stage,
            compress_ratio_sein=float(value),
        )
        self._rpt_sein_schema_registry[rec_id] = rpt_sein_schema_rec
        self._rpt_sein_schema_audit.append(f"RPT:sein:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_sein_schema_rec

    def smooth_schema_header_series(self, rpt_sein_schema_series: List[float], alpha: float = 0.36) -> Dict[str, Any]:
        """Apply exponential smoothing over SchemaHeader compress_ratio time series."""
        if not rpt_sein_schema_series:
            return {"entity": "SchemaHeader", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        rpt_sein_schema_ema = rpt_sein_schema_series[0] * self.RPT_SCHEMA_HEADER_FACTOR
        rpt_sein_schema_prev = rpt_sein_schema_ema
        for rpt_sein_schema_pt in rpt_sein_schema_series[1:]:
            rpt_sein_schema_prev = rpt_sein_schema_ema
            rpt_sein_schema_adj = (rpt_sein_schema_pt * self.RPT_SCHEMA_HEADER_FACTOR) + 1.5
            rpt_sein_schema_ema = (alpha * rpt_sein_schema_adj) + ((1.0 - alpha) * rpt_sein_schema_ema)
        return {
            "entity": "SchemaHeader",
            "metric": "compress_ratio",
            "ema": round(rpt_sein_schema_ema, 4),
            "slope": round(rpt_sein_schema_ema - rpt_sein_schema_prev, 4),
        }

    def filter_schema_header_above_sein(self, min_compress_ratio: float = 9.0) -> List[ReportingSecurityInterceptorSchemaHeaderRecord]:
        """Return SchemaHeader records in security_interceptor where compress_ratio_sein >= threshold."""
        return [r for r in self._rpt_sein_schema_registry.values() if r.compress_ratio_sein >= min_compress_ratio]

    def export_schema_header_snapshot_sein(self) -> str:
        """Serialize SchemaHeader security_interceptor registry state as JSON snapshot."""
        rpt_sein_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_sein_stage,
                "compress_ratio": r.compress_ratio_sein,
                "score": r.compute_schema_header_score_sein(),
            }
            for r in self._rpt_sein_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "security_interceptor", "entity": "SchemaHeader", "rows": rpt_sein_schema_rows}, indent=2)

@dataclass
class ReportingSecurityInterceptorExportCursorRecord:
    """Security Boundary Interceptor record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_sein_stage: str = "READY"
    flush_ms_sein: float = 14.8
    rpt_sein_export_tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "export_cursor"])
    rpt_sein_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_sein(self, weight: float = 1.05) -> float:
        """Evaluate sein weighted flush_ms score for ExportCursor."""
        rpt_sein_export_raw = (self.flush_ms_sein * weight) + 1.8
        rpt_sein_export_clamped = max(13.0, min(66.0, rpt_sein_export_raw))
        return round(rpt_sein_export_clamped, 4)

    def validate_export_cursor_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor security_interceptor invariants and flush_ms bounds [13.0, 66.0]."""
        rpt_sein_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_sein_export_issues.append("RPT-sein-04: missing export_cursor_id")
        if self.flush_ms_sein < 13.0 or self.flush_ms_sein > 66.0:
            rpt_sein_export_issues.append(f"RPT-sein-04: flush_ms={self.flush_ms_sein} outside [13.0, 66.0]")
        if self.reporting_sein_stage not in RPT_SECURITY_INTERCEPTOR_STATES:
            rpt_sein_export_issues.append(f"RPT-sein-04: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_export_issues) == 0, rpt_sein_export_issues


class ReportingSecurityInterceptorExportCursorProcessor:
    """Security Boundary Interceptor processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 66
    RPT_EXPORT_CURSOR_FACTOR = 1.05

    def __init__(self):
        self._rpt_sein_export_registry: Dict[str, ReportingSecurityInterceptorExportCursorRecord] = {}
        self._rpt_sein_export_audit: List[str] = []

    def upsert_export_cursor_sein(self, rec_id: str, value: float, stage: str = "READY") -> ReportingSecurityInterceptorExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in security_interceptor."""
        rpt_sein_export_rec = ReportingSecurityInterceptorExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_sein_stage=stage,
            flush_ms_sein=float(value),
        )
        self._rpt_sein_export_registry[rec_id] = rpt_sein_export_rec
        self._rpt_sein_export_audit.append(f"RPT:sein:ExportCursor:{rec_id}={value:.2f}")
        return rpt_sein_export_rec

    def quantiles_export_cursor_band(self, rpt_sein_export_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ExportCursor flush_ms."""
        if not rpt_sein_export_values:
            return {"entity": "ExportCursor", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_sein_export_sorted = sorted(round(v * self.RPT_EXPORT_CURSOR_FACTOR + 1.8, 4) for v in rpt_sein_export_values)
        rpt_sein_export_k = len(rpt_sein_export_sorted) - 1
        rpt_sein_export_p25 = rpt_sein_export_sorted[int(0.25 * rpt_sein_export_k)]
        rpt_sein_export_p50 = rpt_sein_export_sorted[int(0.50 * rpt_sein_export_k)]
        rpt_sein_export_p90 = rpt_sein_export_sorted[int(0.90 * rpt_sein_export_k)]
        return {
            "entity": "ExportCursor",
            "metric": "flush_ms",
            "p25": rpt_sein_export_p25,
            "p50": rpt_sein_export_p50,
            "p90": rpt_sein_export_p90,
        }

    def filter_export_cursor_above_sein(self, min_flush_ms: float = 23.5) -> List[ReportingSecurityInterceptorExportCursorRecord]:
        """Return ExportCursor records in security_interceptor where flush_ms_sein >= threshold."""
        return [r for r in self._rpt_sein_export_registry.values() if r.flush_ms_sein >= min_flush_ms]

    def export_export_cursor_snapshot_sein(self) -> str:
        """Serialize ExportCursor security_interceptor registry state as JSON snapshot."""
        rpt_sein_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_sein_stage,
                "flush_ms": r.flush_ms_sein,
                "score": r.compute_export_cursor_score_sein(),
            }
            for r in self._rpt_sein_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "security_interceptor", "entity": "ExportCursor", "rows": rpt_sein_export_rows}, indent=2)

@dataclass
class ReportingSecurityInterceptorPivotBucketRecord:
    """Security Boundary Interceptor record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_sein_stage: str = "PREPARING"
    rows_per_sec_sein: float = 26.1
    rpt_sein_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "pivot_bucket"])
    rpt_sein_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_sein(self, weight: float = 1.22) -> float:
        """Evaluate sein weighted rows_per_sec score for PivotBucket."""
        rpt_sein_pivot__raw = (self.rows_per_sec_sein * weight) + 2.1
        rpt_sein_pivot__clamped = max(24.0, min(95.0, rpt_sein_pivot__raw))
        return round(rpt_sein_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket security_interceptor invariants and rows_per_sec bounds [24.0, 95.0]."""
        rpt_sein_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_sein_pivot__issues.append("RPT-sein-05: missing pivot_bucket_id")
        if self.rows_per_sec_sein < 24.0 or self.rows_per_sec_sein > 95.0:
            rpt_sein_pivot__issues.append(f"RPT-sein-05: rows_per_sec={self.rows_per_sec_sein} outside [24.0, 95.0]")
        if self.reporting_sein_stage not in RPT_SECURITY_INTERCEPTOR_STATES:
            rpt_sein_pivot__issues.append(f"RPT-sein-05: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_pivot__issues) == 0, rpt_sein_pivot__issues


class ReportingSecurityInterceptorPivotBucketProcessor:
    """Security Boundary Interceptor processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 95
    RPT_PIVOT_BUCKET_FACTOR = 1.22

    def __init__(self):
        self._rpt_sein_pivot__registry: Dict[str, ReportingSecurityInterceptorPivotBucketRecord] = {}
        self._rpt_sein_pivot__audit: List[str] = []

    def upsert_pivot_bucket_sein(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingSecurityInterceptorPivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in security_interceptor."""
        rpt_sein_pivot__rec = ReportingSecurityInterceptorPivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_sein_stage=stage,
            rows_per_sec_sein=float(value),
        )
        self._rpt_sein_pivot__registry[rec_id] = rpt_sein_pivot__rec
        self._rpt_sein_pivot__audit.append(f"RPT:sein:PivotBucket:{rec_id}={value:.2f}")
        return rpt_sein_pivot__rec

    def audit_pivot_bucket_drift(self, rpt_sein_pivot__obs: List[float]) -> Dict[str, Any]:
        """Evaluate PivotBucket threshold drift and integrity digest."""
        rpt_sein_pivot__breaches = [x for x in rpt_sein_pivot__obs if x < 24.0 or x > 95.0]
        rpt_sein_pivot__digest_src = f"RPT:sein:PivotBucket:{len(rpt_sein_pivot__obs)}:{len(rpt_sein_pivot__breaches)}"
        rpt_sein_pivot__digest = hashlib.sha256(rpt_sein_pivot__digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_sein_pivot__ratio = round(len(rpt_sein_pivot__breaches) / float(len(rpt_sein_pivot__obs)), 4) if rpt_sein_pivot__obs else 0.0
        return {
            "entity": "PivotBucket",
            "total": len(rpt_sein_pivot__obs),
            "breaches": len(rpt_sein_pivot__breaches),
            "breach_ratio": rpt_sein_pivot__ratio,
            "digest": rpt_sein_pivot__digest,
        }

    def filter_pivot_bucket_above_sein(self, min_rows_per_sec: float = 38.0) -> List[ReportingSecurityInterceptorPivotBucketRecord]:
        """Return PivotBucket records in security_interceptor where rows_per_sec_sein >= threshold."""
        return [r for r in self._rpt_sein_pivot__registry.values() if r.rows_per_sec_sein >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_sein(self) -> str:
        """Serialize PivotBucket security_interceptor registry state as JSON snapshot."""
        rpt_sein_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_sein_stage,
                "rows_per_sec": r.rows_per_sec_sein,
                "score": r.compute_pivot_bucket_score_sein(),
            }
            for r in self._rpt_sein_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "security_interceptor", "entity": "PivotBucket", "rows": rpt_sein_pivot__rows}, indent=2)

@dataclass
class ReportingSecurityInterceptorScheduleCronRecord:
    """Security Boundary Interceptor record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_sein_stage: str = "STREAMING"
    chunk_kb_sein: float = 12.4
    rpt_sein_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "schedule_cron"])
    rpt_sein_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_sein(self, weight: float = 1.39) -> float:
        """Evaluate sein weighted chunk_kb score for ScheduleCron."""
        rpt_sein_schedu_raw = (self.chunk_kb_sein * weight) + 2.4
        rpt_sein_schedu_clamped = max(10.0, min(124.0, rpt_sein_schedu_raw))
        return round(rpt_sein_schedu_clamped, 4)

    def validate_schedule_cron_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron security_interceptor invariants and chunk_kb bounds [10.0, 124.0]."""
        rpt_sein_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_sein_schedu_issues.append("RPT-sein-06: missing schedule_cron_id")
        if self.chunk_kb_sein < 10.0 or self.chunk_kb_sein > 124.0:
            rpt_sein_schedu_issues.append(f"RPT-sein-06: chunk_kb={self.chunk_kb_sein} outside [10.0, 124.0]")
        if self.reporting_sein_stage not in RPT_SECURITY_INTERCEPTOR_STATES:
            rpt_sein_schedu_issues.append(f"RPT-sein-06: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_schedu_issues) == 0, rpt_sein_schedu_issues


class ReportingSecurityInterceptorScheduleCronProcessor:
    """Security Boundary Interceptor processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 124
    RPT_SCHEDULE_CRON_FACTOR = 1.39

    def __init__(self):
        self._rpt_sein_schedu_registry: Dict[str, ReportingSecurityInterceptorScheduleCronRecord] = {}
        self._rpt_sein_schedu_audit: List[str] = []

    def upsert_schedule_cron_sein(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingSecurityInterceptorScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in security_interceptor."""
        rpt_sein_schedu_rec = ReportingSecurityInterceptorScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_sein_stage=stage,
            chunk_kb_sein=float(value),
        )
        self._rpt_sein_schedu_registry[rec_id] = rpt_sein_schedu_rec
        self._rpt_sein_schedu_audit.append(f"RPT:sein:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_sein_schedu_rec

    def entropy_schedule_cron_buckets(self, rpt_sein_schedu_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for ScheduleCron."""
        if not rpt_sein_schedu_points:
            return {"entity": "ScheduleCron", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        rpt_sein_schedu_lo, rpt_sein_schedu_hi = min(rpt_sein_schedu_points), max(rpt_sein_schedu_points)
        rpt_sein_schedu_span = (rpt_sein_schedu_hi - rpt_sein_schedu_lo) or 1.0
        rpt_sein_schedu_hist = [0] * bins
        for rpt_sein_schedu_p in rpt_sein_schedu_points:
            rpt_sein_schedu_bi = min(bins - 1, int(((rpt_sein_schedu_p - rpt_sein_schedu_lo) / rpt_sein_schedu_span) * bins))
            rpt_sein_schedu_hist[rpt_sein_schedu_bi] += 1
        rpt_sein_schedu_tot = float(len(rpt_sein_schedu_points))
        rpt_sein_schedu_ent = -sum((c / rpt_sein_schedu_tot) * math.log2(c / rpt_sein_schedu_tot) for c in rpt_sein_schedu_hist if c > 0)
        return {
            "entity": "ScheduleCron",
            "bins": rpt_sein_schedu_hist,
            "entropy": round(rpt_sein_schedu_ent, 4),
        }

    def filter_schedule_cron_above_sein(self, min_chunk_kb: float = 27.5) -> List[ReportingSecurityInterceptorScheduleCronRecord]:
        """Return ScheduleCron records in security_interceptor where chunk_kb_sein >= threshold."""
        return [r for r in self._rpt_sein_schedu_registry.values() if r.chunk_kb_sein >= min_chunk_kb]

    def export_schedule_cron_snapshot_sein(self) -> str:
        """Serialize ScheduleCron security_interceptor registry state as JSON snapshot."""
        rpt_sein_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_sein_stage,
                "chunk_kb": r.chunk_kb_sein,
                "score": r.compute_schedule_cron_score_sein(),
            }
            for r in self._rpt_sein_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "security_interceptor", "entity": "ScheduleCron", "rows": rpt_sein_schedu_rows}, indent=2)
