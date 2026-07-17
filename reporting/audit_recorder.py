"""Enterprise LMS Reporting: Cryptographic Audit Recorder.

Domain Code: RPT | Module: reporting.audit_recorder
Implements SHA-256 hash-chained entries and tamper-evidence verification for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_AUDIT_RECORDER_VERSION = "2.6.7"
RPT_AUDIT_RECORDER_SEED = 337
RPT_AUDIT_RECORDER_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_AUDIT_RECORDER_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingAuditRecorderDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.62
    chunk_kb: float = 1.35
    compress_ratio: float = 77.0
    flush_ms: float = 1.9
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "audit_recorder"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_audit_recorder_337"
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

class ReportingAuditRecorderChain:
    """Tamper-evident cryptographic hash chain for Reporting (RPT)."""

    def __init__(self):
        self._genesis = hashlib.sha256(b"rpt_audit_recorder_337_genesis").hexdigest()
        self._reporting_blocks: List[Dict[str, Any]] = []

    def append_csv_streamer_event(self, actor: str, action: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Append immutable CsvStreamer audit block linked to previous SHA-256 digest."""
        prev = self._reporting_blocks[-1]["block_hash"] if self._reporting_blocks else self._genesis
        seq = len(self._reporting_blocks) + 1
        body = {
            "seq": seq,
            "domain": "reporting",
            "actor": actor,
            "action": action,
            "payload": payload,
            "prev_hash": prev,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
        body["block_hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        self._reporting_blocks.append(body)
        return body

    def verify_jsonl_chunk_integrity(self) -> Tuple[bool, Optional[int]]:
        """Walk full JsonlChunk ledger and verify every SHA-256 link."""
        expected_prev = self._genesis
        for idx, blk in enumerate(self._reporting_blocks):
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
class ReportingAuditRecorderCsvStreamerRecord:
    """Cryptographic Audit Recorder record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_aure_stage: str = "PREPARING"
    rows_per_sec_aure: float = 15.4
    rpt_aure_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "aure", "csv_streamer"])
    rpt_aure_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_aure(self, weight: float = 1.82) -> float:
        """Evaluate aure weighted rows_per_sec score for CsvStreamer."""
        rpt_aure_csv_st_raw = (self.rows_per_sec_aure * weight) + 2.4
        rpt_aure_csv_st_clamped = max(13.0, min(87.0, rpt_aure_csv_st_raw))
        return round(rpt_aure_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer audit_recorder invariants and rows_per_sec bounds [13.0, 87.0]."""
        rpt_aure_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_aure_csv_st_issues.append("RPT-aure-01: missing csv_streamer_id")
        if self.rows_per_sec_aure < 13.0 or self.rows_per_sec_aure > 87.0:
            rpt_aure_csv_st_issues.append(f"RPT-aure-01: rows_per_sec={self.rows_per_sec_aure} outside [13.0, 87.0]")
        if self.reporting_aure_stage not in RPT_AUDIT_RECORDER_STATES:
            rpt_aure_csv_st_issues.append(f"RPT-aure-01: invalid stage {self.reporting_aure_stage}")
        return len(rpt_aure_csv_st_issues) == 0, rpt_aure_csv_st_issues


class ReportingAuditRecorderCsvStreamerProcessor:
    """Cryptographic Audit Recorder processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 87
    RPT_CSV_STREAMER_FACTOR = 1.82

    def __init__(self):
        self._rpt_aure_csv_st_registry: Dict[str, ReportingAuditRecorderCsvStreamerRecord] = {}
        self._rpt_aure_csv_st_audit: List[str] = []

    def upsert_csv_streamer_aure(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingAuditRecorderCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in audit_recorder."""
        rpt_aure_csv_st_rec = ReportingAuditRecorderCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_aure_stage=stage,
            rows_per_sec_aure=float(value),
        )
        self._rpt_aure_csv_st_registry[rec_id] = rpt_aure_csv_st_rec
        self._rpt_aure_csv_st_audit.append(f"RPT:aure:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_aure_csv_st_rec

    def audit_csv_streamer_drift(self, rpt_aure_csv_st_obs: List[float]) -> Dict[str, Any]:
        """Evaluate CsvStreamer threshold drift and integrity digest."""
        rpt_aure_csv_st_breaches = [x for x in rpt_aure_csv_st_obs if x < 13.0 or x > 87.0]
        rpt_aure_csv_st_digest_src = f"RPT:aure:CsvStreamer:{len(rpt_aure_csv_st_obs)}:{len(rpt_aure_csv_st_breaches)}"
        rpt_aure_csv_st_digest = hashlib.sha256(rpt_aure_csv_st_digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_aure_csv_st_ratio = round(len(rpt_aure_csv_st_breaches) / float(len(rpt_aure_csv_st_obs)), 4) if rpt_aure_csv_st_obs else 0.0
        return {
            "entity": "CsvStreamer",
            "total": len(rpt_aure_csv_st_obs),
            "breaches": len(rpt_aure_csv_st_breaches),
            "breach_ratio": rpt_aure_csv_st_ratio,
            "digest": rpt_aure_csv_st_digest,
        }

    def filter_csv_streamer_above_aure(self, min_rows_per_sec: float = 13.0) -> List[ReportingAuditRecorderCsvStreamerRecord]:
        """Return CsvStreamer records in audit_recorder where rows_per_sec_aure >= threshold."""
        return [r for r in self._rpt_aure_csv_st_registry.values() if r.rows_per_sec_aure >= min_rows_per_sec]

    def export_csv_streamer_snapshot_aure(self) -> str:
        """Serialize CsvStreamer audit_recorder registry state as JSON snapshot."""
        rpt_aure_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_aure_stage,
                "rows_per_sec": r.rows_per_sec_aure,
                "score": r.compute_csv_streamer_score_aure(),
            }
            for r in self._rpt_aure_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "audit_recorder", "entity": "CsvStreamer", "rows": rpt_aure_csv_st_rows}, indent=2)

@dataclass
class ReportingAuditRecorderJsonlChunkRecord:
    """Cryptographic Audit Recorder record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_aure_stage: str = "STREAMING"
    chunk_kb_aure: float = 27.2
    rpt_aure_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "aure", "jsonl_chunk"])
    rpt_aure_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_aure(self, weight: float = 1.14) -> float:
        """Evaluate aure weighted chunk_kb score for JsonlChunk."""
        rpt_aure_jsonl__raw = (self.chunk_kb_aure * weight) + 3.2
        rpt_aure_jsonl__clamped = max(24.0, min(116.0, rpt_aure_jsonl__raw))
        return round(rpt_aure_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk audit_recorder invariants and chunk_kb bounds [24.0, 116.0]."""
        rpt_aure_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_aure_jsonl__issues.append("RPT-aure-02: missing jsonl_chunk_id")
        if self.chunk_kb_aure < 24.0 or self.chunk_kb_aure > 116.0:
            rpt_aure_jsonl__issues.append(f"RPT-aure-02: chunk_kb={self.chunk_kb_aure} outside [24.0, 116.0]")
        if self.reporting_aure_stage not in RPT_AUDIT_RECORDER_STATES:
            rpt_aure_jsonl__issues.append(f"RPT-aure-02: invalid stage {self.reporting_aure_stage}")
        return len(rpt_aure_jsonl__issues) == 0, rpt_aure_jsonl__issues


class ReportingAuditRecorderJsonlChunkProcessor:
    """Cryptographic Audit Recorder processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 116
    RPT_JSONL_CHUNK_FACTOR = 1.14

    def __init__(self):
        self._rpt_aure_jsonl__registry: Dict[str, ReportingAuditRecorderJsonlChunkRecord] = {}
        self._rpt_aure_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_aure(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingAuditRecorderJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in audit_recorder."""
        rpt_aure_jsonl__rec = ReportingAuditRecorderJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_aure_stage=stage,
            chunk_kb_aure=float(value),
        )
        self._rpt_aure_jsonl__registry[rec_id] = rpt_aure_jsonl__rec
        self._rpt_aure_jsonl__audit.append(f"RPT:aure:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_aure_jsonl__rec

    def entropy_jsonl_chunk_buckets(self, rpt_aure_jsonl__points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for JsonlChunk."""
        if not rpt_aure_jsonl__points:
            return {"entity": "JsonlChunk", "mode": "entropy_aure", "entropy": 0.0, "bins": bins}
        rpt_aure_jsonl__lo, rpt_aure_jsonl__hi = min(rpt_aure_jsonl__points), max(rpt_aure_jsonl__points)
        rpt_aure_jsonl__span = (rpt_aure_jsonl__hi - rpt_aure_jsonl__lo) or 1.0
        rpt_aure_jsonl__hist = [0] * bins
        for rpt_aure_jsonl__p in rpt_aure_jsonl__points:
            rpt_aure_jsonl__bi = min(bins - 1, int(((rpt_aure_jsonl__p - rpt_aure_jsonl__lo) / rpt_aure_jsonl__span) * bins))
            rpt_aure_jsonl__hist[rpt_aure_jsonl__bi] += 1
        rpt_aure_jsonl__tot = float(len(rpt_aure_jsonl__points))
        rpt_aure_jsonl__ent = -sum((c / rpt_aure_jsonl__tot) * math.log2(c / rpt_aure_jsonl__tot) for c in rpt_aure_jsonl__hist if c > 0)
        return {
            "entity": "JsonlChunk",
            "bins": rpt_aure_jsonl__hist,
            "entropy": round(rpt_aure_jsonl__ent, 4),
        }

    def filter_jsonl_chunk_above_aure(self, min_chunk_kb: float = 27.5) -> List[ReportingAuditRecorderJsonlChunkRecord]:
        """Return JsonlChunk records in audit_recorder where chunk_kb_aure >= threshold."""
        return [r for r in self._rpt_aure_jsonl__registry.values() if r.chunk_kb_aure >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_aure(self) -> str:
        """Serialize JsonlChunk audit_recorder registry state as JSON snapshot."""
        rpt_aure_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_aure_stage,
                "chunk_kb": r.chunk_kb_aure,
                "score": r.compute_jsonl_chunk_score_aure(),
            }
            for r in self._rpt_aure_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "audit_recorder", "entity": "JsonlChunk", "rows": rpt_aure_jsonl__rows}, indent=2)

@dataclass
class ReportingAuditRecorderSchemaHeaderRecord:
    """Cryptographic Audit Recorder record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_aure_stage: str = "FLUSHED"
    compress_ratio_aure: float = 14.0
    rpt_aure_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "aure", "schema_header"])
    rpt_aure_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_aure(self, weight: float = 1.31) -> float:
        """Evaluate aure weighted compress_ratio score for SchemaHeader."""
        rpt_aure_schema_raw = (self.compress_ratio_aure * weight) + 4.0
        rpt_aure_schema_clamped = max(10.0, min(145.0, rpt_aure_schema_raw))
        return round(rpt_aure_schema_clamped, 4)

    def validate_schema_header_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader audit_recorder invariants and compress_ratio bounds [10.0, 145.0]."""
        rpt_aure_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_aure_schema_issues.append("RPT-aure-03: missing schema_header_id")
        if self.compress_ratio_aure < 10.0 or self.compress_ratio_aure > 145.0:
            rpt_aure_schema_issues.append(f"RPT-aure-03: compress_ratio={self.compress_ratio_aure} outside [10.0, 145.0]")
        if self.reporting_aure_stage not in RPT_AUDIT_RECORDER_STATES:
            rpt_aure_schema_issues.append(f"RPT-aure-03: invalid stage {self.reporting_aure_stage}")
        return len(rpt_aure_schema_issues) == 0, rpt_aure_schema_issues


class ReportingAuditRecorderSchemaHeaderProcessor:
    """Cryptographic Audit Recorder processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 145
    RPT_SCHEMA_HEADER_FACTOR = 1.31

    def __init__(self):
        self._rpt_aure_schema_registry: Dict[str, ReportingAuditRecorderSchemaHeaderRecord] = {}
        self._rpt_aure_schema_audit: List[str] = []

    def upsert_schema_header_aure(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingAuditRecorderSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in audit_recorder."""
        rpt_aure_schema_rec = ReportingAuditRecorderSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_aure_stage=stage,
            compress_ratio_aure=float(value),
        )
        self._rpt_aure_schema_registry[rec_id] = rpt_aure_schema_rec
        self._rpt_aure_schema_audit.append(f"RPT:aure:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_aure_schema_rec

    def evaluate_schema_header_cohort(self, rpt_aure_schema_samples: List[float]) -> Dict[str, Any]:
        """Compute SchemaHeader cohort dispersion and z-score outlier count."""
        if not rpt_aure_schema_samples:
            return {"entity": "SchemaHeader", "mode": "zscore_aure", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_aure_schema_scaled = [round((v * self.RPT_SCHEMA_HEADER_FACTOR) + 4.0, 4) for v in rpt_aure_schema_samples]
        rpt_aure_schema_n = len(rpt_aure_schema_scaled)
        rpt_aure_schema_mean = sum(rpt_aure_schema_scaled) / float(rpt_aure_schema_n)
        rpt_aure_schema_var = sum((x - rpt_aure_schema_mean) ** 2 for x in rpt_aure_schema_scaled) / float(rpt_aure_schema_n)
        rpt_aure_schema_std = math.sqrt(rpt_aure_schema_var) or 1e-6
        rpt_aure_schema_outliers = sum(1 for x in rpt_aure_schema_scaled if abs(x - rpt_aure_schema_mean) > 2.0 * rpt_aure_schema_std)
        return {
            "entity": "SchemaHeader",
            "metric": "compress_ratio",
            "count": rpt_aure_schema_n,
            "mean": round(rpt_aure_schema_mean, 4),
            "std_dev": round(rpt_aure_schema_std, 4),
            "outliers": rpt_aure_schema_outliers,
        }

    def filter_schema_header_above_aure(self, min_compress_ratio: float = 17.0) -> List[ReportingAuditRecorderSchemaHeaderRecord]:
        """Return SchemaHeader records in audit_recorder where compress_ratio_aure >= threshold."""
        return [r for r in self._rpt_aure_schema_registry.values() if r.compress_ratio_aure >= min_compress_ratio]

    def export_schema_header_snapshot_aure(self) -> str:
        """Serialize SchemaHeader audit_recorder registry state as JSON snapshot."""
        rpt_aure_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_aure_stage,
                "compress_ratio": r.compress_ratio_aure,
                "score": r.compute_schema_header_score_aure(),
            }
            for r in self._rpt_aure_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "audit_recorder", "entity": "SchemaHeader", "rows": rpt_aure_schema_rows}, indent=2)

@dataclass
class ReportingAuditRecorderExportCursorRecord:
    """Cryptographic Audit Recorder record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_aure_stage: str = "READY"
    flush_ms_aure: float = 21.1
    rpt_aure_export_tags: List[str] = field(default_factory=lambda: ["RPT", "aure", "export_cursor"])
    rpt_aure_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_aure(self, weight: float = 1.48) -> float:
        """Evaluate aure weighted flush_ms score for ExportCursor."""
        rpt_aure_export_raw = (self.flush_ms_aure * weight) + 0.1
        rpt_aure_export_clamped = max(21.0, min(174.0, rpt_aure_export_raw))
        return round(rpt_aure_export_clamped, 4)

    def validate_export_cursor_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor audit_recorder invariants and flush_ms bounds [21.0, 174.0]."""
        rpt_aure_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_aure_export_issues.append("RPT-aure-04: missing export_cursor_id")
        if self.flush_ms_aure < 21.0 or self.flush_ms_aure > 174.0:
            rpt_aure_export_issues.append(f"RPT-aure-04: flush_ms={self.flush_ms_aure} outside [21.0, 174.0]")
        if self.reporting_aure_stage not in RPT_AUDIT_RECORDER_STATES:
            rpt_aure_export_issues.append(f"RPT-aure-04: invalid stage {self.reporting_aure_stage}")
        return len(rpt_aure_export_issues) == 0, rpt_aure_export_issues


class ReportingAuditRecorderExportCursorProcessor:
    """Cryptographic Audit Recorder processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 174
    RPT_EXPORT_CURSOR_FACTOR = 1.48

    def __init__(self):
        self._rpt_aure_export_registry: Dict[str, ReportingAuditRecorderExportCursorRecord] = {}
        self._rpt_aure_export_audit: List[str] = []

    def upsert_export_cursor_aure(self, rec_id: str, value: float, stage: str = "READY") -> ReportingAuditRecorderExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in audit_recorder."""
        rpt_aure_export_rec = ReportingAuditRecorderExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_aure_stage=stage,
            flush_ms_aure=float(value),
        )
        self._rpt_aure_export_registry[rec_id] = rpt_aure_export_rec
        self._rpt_aure_export_audit.append(f"RPT:aure:ExportCursor:{rec_id}={value:.2f}")
        return rpt_aure_export_rec

    def smooth_export_cursor_series(self, rpt_aure_export_series: List[float], alpha: float = 0.55) -> Dict[str, Any]:
        """Apply exponential smoothing over ExportCursor flush_ms time series."""
        if not rpt_aure_export_series:
            return {"entity": "ExportCursor", "mode": "ema_aure", "ema": 0.0, "slope": 0.0}
        rpt_aure_export_ema = rpt_aure_export_series[0] * self.RPT_EXPORT_CURSOR_FACTOR
        rpt_aure_export_prev = rpt_aure_export_ema
        for rpt_aure_export_pt in rpt_aure_export_series[1:]:
            rpt_aure_export_prev = rpt_aure_export_ema
            rpt_aure_export_adj = (rpt_aure_export_pt * self.RPT_EXPORT_CURSOR_FACTOR) + 0.1
            rpt_aure_export_ema = (alpha * rpt_aure_export_adj) + ((1.0 - alpha) * rpt_aure_export_ema)
        return {
            "entity": "ExportCursor",
            "metric": "flush_ms",
            "ema": round(rpt_aure_export_ema, 4),
            "slope": round(rpt_aure_export_ema - rpt_aure_export_prev, 4),
        }

    def filter_export_cursor_above_aure(self, min_flush_ms: float = 31.5) -> List[ReportingAuditRecorderExportCursorRecord]:
        """Return ExportCursor records in audit_recorder where flush_ms_aure >= threshold."""
        return [r for r in self._rpt_aure_export_registry.values() if r.flush_ms_aure >= min_flush_ms]

    def export_export_cursor_snapshot_aure(self) -> str:
        """Serialize ExportCursor audit_recorder registry state as JSON snapshot."""
        rpt_aure_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_aure_stage,
                "flush_ms": r.flush_ms_aure,
                "score": r.compute_export_cursor_score_aure(),
            }
            for r in self._rpt_aure_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "audit_recorder", "entity": "ExportCursor", "rows": rpt_aure_export_rows}, indent=2)

@dataclass
class ReportingAuditRecorderPivotBucketRecord:
    """Cryptographic Audit Recorder record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_aure_stage: str = "PREPARING"
    rows_per_sec_aure: float = 7.9
    rpt_aure_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "aure", "pivot_bucket"])
    rpt_aure_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_aure(self, weight: float = 1.65) -> float:
        """Evaluate aure weighted rows_per_sec score for PivotBucket."""
        rpt_aure_pivot__raw = (self.rows_per_sec_aure * weight) + 0.9
        rpt_aure_pivot__clamped = max(7.0, min(53.0, rpt_aure_pivot__raw))
        return round(rpt_aure_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket audit_recorder invariants and rows_per_sec bounds [7.0, 53.0]."""
        rpt_aure_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_aure_pivot__issues.append("RPT-aure-05: missing pivot_bucket_id")
        if self.rows_per_sec_aure < 7.0 or self.rows_per_sec_aure > 53.0:
            rpt_aure_pivot__issues.append(f"RPT-aure-05: rows_per_sec={self.rows_per_sec_aure} outside [7.0, 53.0]")
        if self.reporting_aure_stage not in RPT_AUDIT_RECORDER_STATES:
            rpt_aure_pivot__issues.append(f"RPT-aure-05: invalid stage {self.reporting_aure_stage}")
        return len(rpt_aure_pivot__issues) == 0, rpt_aure_pivot__issues


class ReportingAuditRecorderPivotBucketProcessor:
    """Cryptographic Audit Recorder processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 53
    RPT_PIVOT_BUCKET_FACTOR = 1.65

    def __init__(self):
        self._rpt_aure_pivot__registry: Dict[str, ReportingAuditRecorderPivotBucketRecord] = {}
        self._rpt_aure_pivot__audit: List[str] = []

    def upsert_pivot_bucket_aure(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingAuditRecorderPivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in audit_recorder."""
        rpt_aure_pivot__rec = ReportingAuditRecorderPivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_aure_stage=stage,
            rows_per_sec_aure=float(value),
        )
        self._rpt_aure_pivot__registry[rec_id] = rpt_aure_pivot__rec
        self._rpt_aure_pivot__audit.append(f"RPT:aure:PivotBucket:{rec_id}={value:.2f}")
        return rpt_aure_pivot__rec

    def quantiles_pivot_bucket_band(self, rpt_aure_pivot__values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PivotBucket rows_per_sec."""
        if not rpt_aure_pivot__values:
            return {"entity": "PivotBucket", "mode": "quantile_aure", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_aure_pivot__sorted = sorted(round(v * self.RPT_PIVOT_BUCKET_FACTOR + 0.9, 4) for v in rpt_aure_pivot__values)
        rpt_aure_pivot__k = len(rpt_aure_pivot__sorted) - 1
        rpt_aure_pivot__p25 = rpt_aure_pivot__sorted[int(0.25 * rpt_aure_pivot__k)]
        rpt_aure_pivot__p50 = rpt_aure_pivot__sorted[int(0.50 * rpt_aure_pivot__k)]
        rpt_aure_pivot__p90 = rpt_aure_pivot__sorted[int(0.90 * rpt_aure_pivot__k)]
        return {
            "entity": "PivotBucket",
            "metric": "rows_per_sec",
            "p25": rpt_aure_pivot__p25,
            "p50": rpt_aure_pivot__p50,
            "p90": rpt_aure_pivot__p90,
        }

    def filter_pivot_bucket_above_aure(self, min_rows_per_sec: float = 21.0) -> List[ReportingAuditRecorderPivotBucketRecord]:
        """Return PivotBucket records in audit_recorder where rows_per_sec_aure >= threshold."""
        return [r for r in self._rpt_aure_pivot__registry.values() if r.rows_per_sec_aure >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_aure(self) -> str:
        """Serialize PivotBucket audit_recorder registry state as JSON snapshot."""
        rpt_aure_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_aure_stage,
                "rows_per_sec": r.rows_per_sec_aure,
                "score": r.compute_pivot_bucket_score_aure(),
            }
            for r in self._rpt_aure_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "audit_recorder", "entity": "PivotBucket", "rows": rpt_aure_pivot__rows}, indent=2)

@dataclass
class ReportingAuditRecorderScheduleCronRecord:
    """Cryptographic Audit Recorder record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_aure_stage: str = "STREAMING"
    chunk_kb_aure: float = 19.7
    rpt_aure_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "aure", "schedule_cron"])
    rpt_aure_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_aure(self, weight: float = 1.82) -> float:
        """Evaluate aure weighted chunk_kb score for ScheduleCron."""
        rpt_aure_schedu_raw = (self.chunk_kb_aure * weight) + 1.7
        rpt_aure_schedu_clamped = max(18.0, min(82.0, rpt_aure_schedu_raw))
        return round(rpt_aure_schedu_clamped, 4)

    def validate_schedule_cron_bounds_aure(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron audit_recorder invariants and chunk_kb bounds [18.0, 82.0]."""
        rpt_aure_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_aure_schedu_issues.append("RPT-aure-06: missing schedule_cron_id")
        if self.chunk_kb_aure < 18.0 or self.chunk_kb_aure > 82.0:
            rpt_aure_schedu_issues.append(f"RPT-aure-06: chunk_kb={self.chunk_kb_aure} outside [18.0, 82.0]")
        if self.reporting_aure_stage not in RPT_AUDIT_RECORDER_STATES:
            rpt_aure_schedu_issues.append(f"RPT-aure-06: invalid stage {self.reporting_aure_stage}")
        return len(rpt_aure_schedu_issues) == 0, rpt_aure_schedu_issues


class ReportingAuditRecorderScheduleCronProcessor:
    """Cryptographic Audit Recorder processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 82
    RPT_SCHEDULE_CRON_FACTOR = 1.82

    def __init__(self):
        self._rpt_aure_schedu_registry: Dict[str, ReportingAuditRecorderScheduleCronRecord] = {}
        self._rpt_aure_schedu_audit: List[str] = []

    def upsert_schedule_cron_aure(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingAuditRecorderScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in audit_recorder."""
        rpt_aure_schedu_rec = ReportingAuditRecorderScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_aure_stage=stage,
            chunk_kb_aure=float(value),
        )
        self._rpt_aure_schedu_registry[rec_id] = rpt_aure_schedu_rec
        self._rpt_aure_schedu_audit.append(f"RPT:aure:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_aure_schedu_rec

    def audit_schedule_cron_drift(self, rpt_aure_schedu_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ScheduleCron threshold drift and integrity digest."""
        rpt_aure_schedu_breaches = [x for x in rpt_aure_schedu_obs if x < 18.0 or x > 82.0]
        rpt_aure_schedu_digest_src = f"RPT:aure:ScheduleCron:{len(rpt_aure_schedu_obs)}:{len(rpt_aure_schedu_breaches)}"
        rpt_aure_schedu_digest = hashlib.sha256(rpt_aure_schedu_digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_aure_schedu_ratio = round(len(rpt_aure_schedu_breaches) / float(len(rpt_aure_schedu_obs)), 4) if rpt_aure_schedu_obs else 0.0
        return {
            "entity": "ScheduleCron",
            "total": len(rpt_aure_schedu_obs),
            "breaches": len(rpt_aure_schedu_breaches),
            "breach_ratio": rpt_aure_schedu_ratio,
            "digest": rpt_aure_schedu_digest,
        }

    def filter_schedule_cron_above_aure(self, min_chunk_kb: float = 35.5) -> List[ReportingAuditRecorderScheduleCronRecord]:
        """Return ScheduleCron records in audit_recorder where chunk_kb_aure >= threshold."""
        return [r for r in self._rpt_aure_schedu_registry.values() if r.chunk_kb_aure >= min_chunk_kb]

    def export_schedule_cron_snapshot_aure(self) -> str:
        """Serialize ScheduleCron audit_recorder registry state as JSON snapshot."""
        rpt_aure_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_aure_stage,
                "chunk_kb": r.chunk_kb_aure,
                "score": r.compute_schedule_cron_score_aure(),
            }
            for r in self._rpt_aure_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "audit_recorder", "entity": "ScheduleCron", "rows": rpt_aure_schedu_rows}, indent=2)
