"""Enterprise LMS Reporting: Transaction & Rollback Manager.

Domain Code: RPT | Module: reporting.transaction_manager
Implements savepoint journaling, lock acquisition, and two-phase commit control for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_TRANSACTION_MANAGER_VERSION = "2.6.5"
RPT_TRANSACTION_MANAGER_SEED = 295
RPT_TRANSACTION_MANAGER_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_TRANSACTION_MANAGER_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingTransactionManagerDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.7
    chunk_kb: float = 2.25
    compress_ratio: float = 35.0
    flush_ms: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "transaction_manager"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_transaction_manager_295"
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

class ReportingTransactionManagerCoordinator:
    """Savepoint and lock coordinator for Reporting (RPT)."""

    def __init__(self):
        self._reporting_locks: Dict[str, str] = {}
        self._reporting_journal: List[Tuple[str, str, Dict[str, Any]]] = []
        self._savepoints: Dict[str, int] = {}

    def begin_csv_streamer_tx(self, tx_id: str, resource_key: str) -> bool:
        """Acquire exclusive lock on CsvStreamer resource_key for tx_id."""
        holder = self._reporting_locks.get(resource_key)
        if holder is not None and holder != tx_id:
            return False
        self._reporting_locks[resource_key] = tx_id
        self._savepoints[tx_id] = len(self._reporting_journal)
        return True

    def record_jsonl_chunk_mutation(self, tx_id: str, key: str, previous_state: Dict[str, Any]) -> None:
        self._reporting_journal.append((tx_id, key, dict(previous_state)))

    def rollback_jsonl_chunk(self, tx_id: str) -> List[Tuple[str, Dict[str, Any]]]:
        """Undo JsonlChunk mutations back to savepoint and release locks."""
        mark = self._savepoints.pop(tx_id, 0)
        reverted = []
        while len(self._reporting_journal) > mark:
            j_tx, j_key, prev = self._reporting_journal.pop()
            if j_tx == tx_id:
                reverted.append((j_key, prev))
        for rk in [k for k, v in self._reporting_locks.items() if v == tx_id]:
            del self._reporting_locks[rk]
        return reverted

@dataclass
class ReportingTransactionManagerCsvStreamerRecord:
    """Transaction & Rollback Manager record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_trma_stage: str = "PREPARING"
    rows_per_sec_trma: float = 24.9
    rpt_trma_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "trma", "csv_streamer"])
    rpt_trma_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_trma(self, weight: float = 1.4) -> float:
        """Evaluate trma weighted rows_per_sec score for CsvStreamer."""
        rpt_trma_csv_st_raw = (self.rows_per_sec_trma * weight) + 3.9
        rpt_trma_csv_st_clamped = max(21.0, min(195.0, rpt_trma_csv_st_raw))
        return round(rpt_trma_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer transaction_manager invariants and rows_per_sec bounds [21.0, 195.0]."""
        rpt_trma_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_trma_csv_st_issues.append("RPT-trma-01: missing csv_streamer_id")
        if self.rows_per_sec_trma < 21.0 or self.rows_per_sec_trma > 195.0:
            rpt_trma_csv_st_issues.append(f"RPT-trma-01: rows_per_sec={self.rows_per_sec_trma} outside [21.0, 195.0]")
        if self.reporting_trma_stage not in RPT_TRANSACTION_MANAGER_STATES:
            rpt_trma_csv_st_issues.append(f"RPT-trma-01: invalid stage {self.reporting_trma_stage}")
        return len(rpt_trma_csv_st_issues) == 0, rpt_trma_csv_st_issues


class ReportingTransactionManagerCsvStreamerProcessor:
    """Transaction & Rollback Manager processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 195
    RPT_CSV_STREAMER_FACTOR = 1.4

    def __init__(self):
        self._rpt_trma_csv_st_registry: Dict[str, ReportingTransactionManagerCsvStreamerRecord] = {}
        self._rpt_trma_csv_st_audit: List[str] = []

    def upsert_csv_streamer_trma(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingTransactionManagerCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in transaction_manager."""
        rpt_trma_csv_st_rec = ReportingTransactionManagerCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_trma_stage=stage,
            rows_per_sec_trma=float(value),
        )
        self._rpt_trma_csv_st_registry[rec_id] = rpt_trma_csv_st_rec
        self._rpt_trma_csv_st_audit.append(f"RPT:trma:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_trma_csv_st_rec

    def quantiles_csv_streamer_band(self, rpt_trma_csv_st_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for CsvStreamer rows_per_sec."""
        if not rpt_trma_csv_st_values:
            return {"entity": "CsvStreamer", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_trma_csv_st_sorted = sorted(round(v * self.RPT_CSV_STREAMER_FACTOR + 3.9, 4) for v in rpt_trma_csv_st_values)
        rpt_trma_csv_st_k = len(rpt_trma_csv_st_sorted) - 1
        rpt_trma_csv_st_p25 = rpt_trma_csv_st_sorted[int(0.25 * rpt_trma_csv_st_k)]
        rpt_trma_csv_st_p50 = rpt_trma_csv_st_sorted[int(0.50 * rpt_trma_csv_st_k)]
        rpt_trma_csv_st_p90 = rpt_trma_csv_st_sorted[int(0.90 * rpt_trma_csv_st_k)]
        return {
            "entity": "CsvStreamer",
            "metric": "rows_per_sec",
            "p25": rpt_trma_csv_st_p25,
            "p50": rpt_trma_csv_st_p50,
            "p90": rpt_trma_csv_st_p90,
        }

    def filter_csv_streamer_above_trma(self, min_rows_per_sec: float = 21.0) -> List[ReportingTransactionManagerCsvStreamerRecord]:
        """Return CsvStreamer records in transaction_manager where rows_per_sec_trma >= threshold."""
        return [r for r in self._rpt_trma_csv_st_registry.values() if r.rows_per_sec_trma >= min_rows_per_sec]

    def export_csv_streamer_snapshot_trma(self) -> str:
        """Serialize CsvStreamer transaction_manager registry state as JSON snapshot."""
        rpt_trma_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_trma_stage,
                "rows_per_sec": r.rows_per_sec_trma,
                "score": r.compute_csv_streamer_score_trma(),
            }
            for r in self._rpt_trma_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "transaction_manager", "entity": "CsvStreamer", "rows": rpt_trma_csv_st_rows}, indent=2)

@dataclass
class ReportingTransactionManagerJsonlChunkRecord:
    """Transaction & Rollback Manager record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_trma_stage: str = "STREAMING"
    chunk_kb_trma: float = 7.5
    rpt_trma_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "trma", "jsonl_chunk"])
    rpt_trma_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_trma(self, weight: float = 1.57) -> float:
        """Evaluate trma weighted chunk_kb score for JsonlChunk."""
        rpt_trma_jsonl__raw = (self.chunk_kb_trma * weight) + 0.5
        rpt_trma_jsonl__clamped = max(7.0, min(74.0, rpt_trma_jsonl__raw))
        return round(rpt_trma_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk transaction_manager invariants and chunk_kb bounds [7.0, 74.0]."""
        rpt_trma_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_trma_jsonl__issues.append("RPT-trma-02: missing jsonl_chunk_id")
        if self.chunk_kb_trma < 7.0 or self.chunk_kb_trma > 74.0:
            rpt_trma_jsonl__issues.append(f"RPT-trma-02: chunk_kb={self.chunk_kb_trma} outside [7.0, 74.0]")
        if self.reporting_trma_stage not in RPT_TRANSACTION_MANAGER_STATES:
            rpt_trma_jsonl__issues.append(f"RPT-trma-02: invalid stage {self.reporting_trma_stage}")
        return len(rpt_trma_jsonl__issues) == 0, rpt_trma_jsonl__issues


class ReportingTransactionManagerJsonlChunkProcessor:
    """Transaction & Rollback Manager processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 74
    RPT_JSONL_CHUNK_FACTOR = 1.57

    def __init__(self):
        self._rpt_trma_jsonl__registry: Dict[str, ReportingTransactionManagerJsonlChunkRecord] = {}
        self._rpt_trma_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_trma(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingTransactionManagerJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in transaction_manager."""
        rpt_trma_jsonl__rec = ReportingTransactionManagerJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_trma_stage=stage,
            chunk_kb_trma=float(value),
        )
        self._rpt_trma_jsonl__registry[rec_id] = rpt_trma_jsonl__rec
        self._rpt_trma_jsonl__audit.append(f"RPT:trma:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_trma_jsonl__rec

    def audit_jsonl_chunk_drift(self, rpt_trma_jsonl__obs: List[float]) -> Dict[str, Any]:
        """Evaluate JsonlChunk threshold drift and integrity digest."""
        rpt_trma_jsonl__breaches = [x for x in rpt_trma_jsonl__obs if x < 7.0 or x > 74.0]
        rpt_trma_jsonl__digest_src = f"RPT:trma:JsonlChunk:{len(rpt_trma_jsonl__obs)}:{len(rpt_trma_jsonl__breaches)}"
        rpt_trma_jsonl__digest = hashlib.sha256(rpt_trma_jsonl__digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_trma_jsonl__ratio = round(len(rpt_trma_jsonl__breaches) / float(len(rpt_trma_jsonl__obs)), 4) if rpt_trma_jsonl__obs else 0.0
        return {
            "entity": "JsonlChunk",
            "total": len(rpt_trma_jsonl__obs),
            "breaches": len(rpt_trma_jsonl__breaches),
            "breach_ratio": rpt_trma_jsonl__ratio,
            "digest": rpt_trma_jsonl__digest,
        }

    def filter_jsonl_chunk_above_trma(self, min_chunk_kb: float = 10.5) -> List[ReportingTransactionManagerJsonlChunkRecord]:
        """Return JsonlChunk records in transaction_manager where chunk_kb_trma >= threshold."""
        return [r for r in self._rpt_trma_jsonl__registry.values() if r.chunk_kb_trma >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_trma(self) -> str:
        """Serialize JsonlChunk transaction_manager registry state as JSON snapshot."""
        rpt_trma_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_trma_stage,
                "chunk_kb": r.chunk_kb_trma,
                "score": r.compute_jsonl_chunk_score_trma(),
            }
            for r in self._rpt_trma_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "transaction_manager", "entity": "JsonlChunk", "rows": rpt_trma_jsonl__rows}, indent=2)

@dataclass
class ReportingTransactionManagerSchemaHeaderRecord:
    """Transaction & Rollback Manager record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_trma_stage: str = "FLUSHED"
    compress_ratio_trma: float = 19.8
    rpt_trma_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "trma", "schema_header"])
    rpt_trma_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_trma(self, weight: float = 1.74) -> float:
        """Evaluate trma weighted compress_ratio score for SchemaHeader."""
        rpt_trma_schema_raw = (self.compress_ratio_trma * weight) + 1.8
        rpt_trma_schema_clamped = max(18.0, min(103.0, rpt_trma_schema_raw))
        return round(rpt_trma_schema_clamped, 4)

    def validate_schema_header_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader transaction_manager invariants and compress_ratio bounds [18.0, 103.0]."""
        rpt_trma_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_trma_schema_issues.append("RPT-trma-03: missing schema_header_id")
        if self.compress_ratio_trma < 18.0 or self.compress_ratio_trma > 103.0:
            rpt_trma_schema_issues.append(f"RPT-trma-03: compress_ratio={self.compress_ratio_trma} outside [18.0, 103.0]")
        if self.reporting_trma_stage not in RPT_TRANSACTION_MANAGER_STATES:
            rpt_trma_schema_issues.append(f"RPT-trma-03: invalid stage {self.reporting_trma_stage}")
        return len(rpt_trma_schema_issues) == 0, rpt_trma_schema_issues


class ReportingTransactionManagerSchemaHeaderProcessor:
    """Transaction & Rollback Manager processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 103
    RPT_SCHEMA_HEADER_FACTOR = 1.74

    def __init__(self):
        self._rpt_trma_schema_registry: Dict[str, ReportingTransactionManagerSchemaHeaderRecord] = {}
        self._rpt_trma_schema_audit: List[str] = []

    def upsert_schema_header_trma(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingTransactionManagerSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in transaction_manager."""
        rpt_trma_schema_rec = ReportingTransactionManagerSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_trma_stage=stage,
            compress_ratio_trma=float(value),
        )
        self._rpt_trma_schema_registry[rec_id] = rpt_trma_schema_rec
        self._rpt_trma_schema_audit.append(f"RPT:trma:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_trma_schema_rec

    def entropy_schema_header_buckets(self, rpt_trma_schema_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for SchemaHeader."""
        if not rpt_trma_schema_points:
            return {"entity": "SchemaHeader", "mode": "entropy_trma", "entropy": 0.0, "bins": bins}
        rpt_trma_schema_lo, rpt_trma_schema_hi = min(rpt_trma_schema_points), max(rpt_trma_schema_points)
        rpt_trma_schema_span = (rpt_trma_schema_hi - rpt_trma_schema_lo) or 1.0
        rpt_trma_schema_hist = [0] * bins
        for rpt_trma_schema_p in rpt_trma_schema_points:
            rpt_trma_schema_bi = min(bins - 1, int(((rpt_trma_schema_p - rpt_trma_schema_lo) / rpt_trma_schema_span) * bins))
            rpt_trma_schema_hist[rpt_trma_schema_bi] += 1
        rpt_trma_schema_tot = float(len(rpt_trma_schema_points))
        rpt_trma_schema_ent = -sum((c / rpt_trma_schema_tot) * math.log2(c / rpt_trma_schema_tot) for c in rpt_trma_schema_hist if c > 0)
        return {
            "entity": "SchemaHeader",
            "bins": rpt_trma_schema_hist,
            "entropy": round(rpt_trma_schema_ent, 4),
        }

    def filter_schema_header_above_trma(self, min_compress_ratio: float = 25.0) -> List[ReportingTransactionManagerSchemaHeaderRecord]:
        """Return SchemaHeader records in transaction_manager where compress_ratio_trma >= threshold."""
        return [r for r in self._rpt_trma_schema_registry.values() if r.compress_ratio_trma >= min_compress_ratio]

    def export_schema_header_snapshot_trma(self) -> str:
        """Serialize SchemaHeader transaction_manager registry state as JSON snapshot."""
        rpt_trma_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_trma_stage,
                "compress_ratio": r.compress_ratio_trma,
                "score": r.compute_schema_header_score_trma(),
            }
            for r in self._rpt_trma_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "transaction_manager", "entity": "SchemaHeader", "rows": rpt_trma_schema_rows}, indent=2)

@dataclass
class ReportingTransactionManagerExportCursorRecord:
    """Transaction & Rollback Manager record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_trma_stage: str = "READY"
    flush_ms_trma: float = 7.1
    rpt_trma_export_tags: List[str] = field(default_factory=lambda: ["RPT", "trma", "export_cursor"])
    rpt_trma_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_trma(self, weight: float = 1.06) -> float:
        """Evaluate trma weighted flush_ms score for ExportCursor."""
        rpt_trma_export_raw = (self.flush_ms_trma * weight) + 3.1
        rpt_trma_export_clamped = max(4.0, min(132.0, rpt_trma_export_raw))
        return round(rpt_trma_export_clamped, 4)

    def validate_export_cursor_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor transaction_manager invariants and flush_ms bounds [4.0, 132.0]."""
        rpt_trma_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_trma_export_issues.append("RPT-trma-04: missing export_cursor_id")
        if self.flush_ms_trma < 4.0 or self.flush_ms_trma > 132.0:
            rpt_trma_export_issues.append(f"RPT-trma-04: flush_ms={self.flush_ms_trma} outside [4.0, 132.0]")
        if self.reporting_trma_stage not in RPT_TRANSACTION_MANAGER_STATES:
            rpt_trma_export_issues.append(f"RPT-trma-04: invalid stage {self.reporting_trma_stage}")
        return len(rpt_trma_export_issues) == 0, rpt_trma_export_issues


class ReportingTransactionManagerExportCursorProcessor:
    """Transaction & Rollback Manager processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 132
    RPT_EXPORT_CURSOR_FACTOR = 1.06

    def __init__(self):
        self._rpt_trma_export_registry: Dict[str, ReportingTransactionManagerExportCursorRecord] = {}
        self._rpt_trma_export_audit: List[str] = []

    def upsert_export_cursor_trma(self, rec_id: str, value: float, stage: str = "READY") -> ReportingTransactionManagerExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in transaction_manager."""
        rpt_trma_export_rec = ReportingTransactionManagerExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_trma_stage=stage,
            flush_ms_trma=float(value),
        )
        self._rpt_trma_export_registry[rec_id] = rpt_trma_export_rec
        self._rpt_trma_export_audit.append(f"RPT:trma:ExportCursor:{rec_id}={value:.2f}")
        return rpt_trma_export_rec

    def evaluate_export_cursor_cohort(self, rpt_trma_export_samples: List[float]) -> Dict[str, Any]:
        """Compute ExportCursor cohort dispersion and z-score outlier count."""
        if not rpt_trma_export_samples:
            return {"entity": "ExportCursor", "mode": "zscore_trma", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_trma_export_scaled = [round((v * self.RPT_EXPORT_CURSOR_FACTOR) + 3.1, 4) for v in rpt_trma_export_samples]
        rpt_trma_export_n = len(rpt_trma_export_scaled)
        rpt_trma_export_mean = sum(rpt_trma_export_scaled) / float(rpt_trma_export_n)
        rpt_trma_export_var = sum((x - rpt_trma_export_mean) ** 2 for x in rpt_trma_export_scaled) / float(rpt_trma_export_n)
        rpt_trma_export_std = math.sqrt(rpt_trma_export_var) or 1e-6
        rpt_trma_export_outliers = sum(1 for x in rpt_trma_export_scaled if abs(x - rpt_trma_export_mean) > 2.0 * rpt_trma_export_std)
        return {
            "entity": "ExportCursor",
            "metric": "flush_ms",
            "count": rpt_trma_export_n,
            "mean": round(rpt_trma_export_mean, 4),
            "std_dev": round(rpt_trma_export_std, 4),
            "outliers": rpt_trma_export_outliers,
        }

    def filter_export_cursor_above_trma(self, min_flush_ms: float = 14.5) -> List[ReportingTransactionManagerExportCursorRecord]:
        """Return ExportCursor records in transaction_manager where flush_ms_trma >= threshold."""
        return [r for r in self._rpt_trma_export_registry.values() if r.flush_ms_trma >= min_flush_ms]

    def export_export_cursor_snapshot_trma(self) -> str:
        """Serialize ExportCursor transaction_manager registry state as JSON snapshot."""
        rpt_trma_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_trma_stage,
                "flush_ms": r.flush_ms_trma,
                "score": r.compute_export_cursor_score_trma(),
            }
            for r in self._rpt_trma_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "transaction_manager", "entity": "ExportCursor", "rows": rpt_trma_export_rows}, indent=2)

@dataclass
class ReportingTransactionManagerPivotBucketRecord:
    """Transaction & Rollback Manager record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_trma_stage: str = "PREPARING"
    rows_per_sec_trma: float = 19.4
    rpt_trma_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "trma", "pivot_bucket"])
    rpt_trma_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_trma(self, weight: float = 1.23) -> float:
        """Evaluate trma weighted rows_per_sec score for PivotBucket."""
        rpt_trma_pivot__raw = (self.rows_per_sec_trma * weight) + 4.4
        rpt_trma_pivot__clamped = max(15.0, min(161.0, rpt_trma_pivot__raw))
        return round(rpt_trma_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket transaction_manager invariants and rows_per_sec bounds [15.0, 161.0]."""
        rpt_trma_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_trma_pivot__issues.append("RPT-trma-05: missing pivot_bucket_id")
        if self.rows_per_sec_trma < 15.0 or self.rows_per_sec_trma > 161.0:
            rpt_trma_pivot__issues.append(f"RPT-trma-05: rows_per_sec={self.rows_per_sec_trma} outside [15.0, 161.0]")
        if self.reporting_trma_stage not in RPT_TRANSACTION_MANAGER_STATES:
            rpt_trma_pivot__issues.append(f"RPT-trma-05: invalid stage {self.reporting_trma_stage}")
        return len(rpt_trma_pivot__issues) == 0, rpt_trma_pivot__issues


class ReportingTransactionManagerPivotBucketProcessor:
    """Transaction & Rollback Manager processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 161
    RPT_PIVOT_BUCKET_FACTOR = 1.23

    def __init__(self):
        self._rpt_trma_pivot__registry: Dict[str, ReportingTransactionManagerPivotBucketRecord] = {}
        self._rpt_trma_pivot__audit: List[str] = []

    def upsert_pivot_bucket_trma(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingTransactionManagerPivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in transaction_manager."""
        rpt_trma_pivot__rec = ReportingTransactionManagerPivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_trma_stage=stage,
            rows_per_sec_trma=float(value),
        )
        self._rpt_trma_pivot__registry[rec_id] = rpt_trma_pivot__rec
        self._rpt_trma_pivot__audit.append(f"RPT:trma:PivotBucket:{rec_id}={value:.2f}")
        return rpt_trma_pivot__rec

    def smooth_pivot_bucket_series(self, rpt_trma_pivot__series: List[float], alpha: float = 0.74) -> Dict[str, Any]:
        """Apply exponential smoothing over PivotBucket rows_per_sec time series."""
        if not rpt_trma_pivot__series:
            return {"entity": "PivotBucket", "mode": "ema_trma", "ema": 0.0, "slope": 0.0}
        rpt_trma_pivot__ema = rpt_trma_pivot__series[0] * self.RPT_PIVOT_BUCKET_FACTOR
        rpt_trma_pivot__prev = rpt_trma_pivot__ema
        for rpt_trma_pivot__pt in rpt_trma_pivot__series[1:]:
            rpt_trma_pivot__prev = rpt_trma_pivot__ema
            rpt_trma_pivot__adj = (rpt_trma_pivot__pt * self.RPT_PIVOT_BUCKET_FACTOR) + 4.4
            rpt_trma_pivot__ema = (alpha * rpt_trma_pivot__adj) + ((1.0 - alpha) * rpt_trma_pivot__ema)
        return {
            "entity": "PivotBucket",
            "metric": "rows_per_sec",
            "ema": round(rpt_trma_pivot__ema, 4),
            "slope": round(rpt_trma_pivot__ema - rpt_trma_pivot__prev, 4),
        }

    def filter_pivot_bucket_above_trma(self, min_rows_per_sec: float = 29.0) -> List[ReportingTransactionManagerPivotBucketRecord]:
        """Return PivotBucket records in transaction_manager where rows_per_sec_trma >= threshold."""
        return [r for r in self._rpt_trma_pivot__registry.values() if r.rows_per_sec_trma >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_trma(self) -> str:
        """Serialize PivotBucket transaction_manager registry state as JSON snapshot."""
        rpt_trma_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_trma_stage,
                "rows_per_sec": r.rows_per_sec_trma,
                "score": r.compute_pivot_bucket_score_trma(),
            }
            for r in self._rpt_trma_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "transaction_manager", "entity": "PivotBucket", "rows": rpt_trma_pivot__rows}, indent=2)

@dataclass
class ReportingTransactionManagerScheduleCronRecord:
    """Transaction & Rollback Manager record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_trma_stage: str = "STREAMING"
    chunk_kb_trma: float = 2.0
    rpt_trma_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "trma", "schedule_cron"])
    rpt_trma_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_trma(self, weight: float = 1.4) -> float:
        """Evaluate trma weighted chunk_kb score for ScheduleCron."""
        rpt_trma_schedu_raw = (self.chunk_kb_trma * weight) + 1.0
        rpt_trma_schedu_clamped = max(1.0, min(190.0, rpt_trma_schedu_raw))
        return round(rpt_trma_schedu_clamped, 4)

    def validate_schedule_cron_bounds_trma(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron transaction_manager invariants and chunk_kb bounds [1.0, 190.0]."""
        rpt_trma_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_trma_schedu_issues.append("RPT-trma-06: missing schedule_cron_id")
        if self.chunk_kb_trma < 1.0 or self.chunk_kb_trma > 190.0:
            rpt_trma_schedu_issues.append(f"RPT-trma-06: chunk_kb={self.chunk_kb_trma} outside [1.0, 190.0]")
        if self.reporting_trma_stage not in RPT_TRANSACTION_MANAGER_STATES:
            rpt_trma_schedu_issues.append(f"RPT-trma-06: invalid stage {self.reporting_trma_stage}")
        return len(rpt_trma_schedu_issues) == 0, rpt_trma_schedu_issues


class ReportingTransactionManagerScheduleCronProcessor:
    """Transaction & Rollback Manager processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 190
    RPT_SCHEDULE_CRON_FACTOR = 1.4

    def __init__(self):
        self._rpt_trma_schedu_registry: Dict[str, ReportingTransactionManagerScheduleCronRecord] = {}
        self._rpt_trma_schedu_audit: List[str] = []

    def upsert_schedule_cron_trma(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingTransactionManagerScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in transaction_manager."""
        rpt_trma_schedu_rec = ReportingTransactionManagerScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_trma_stage=stage,
            chunk_kb_trma=float(value),
        )
        self._rpt_trma_schedu_registry[rec_id] = rpt_trma_schedu_rec
        self._rpt_trma_schedu_audit.append(f"RPT:trma:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_trma_schedu_rec

    def quantiles_schedule_cron_band(self, rpt_trma_schedu_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for ScheduleCron chunk_kb."""
        if not rpt_trma_schedu_values:
            return {"entity": "ScheduleCron", "mode": "quantile_trma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_trma_schedu_sorted = sorted(round(v * self.RPT_SCHEDULE_CRON_FACTOR + 1.0, 4) for v in rpt_trma_schedu_values)
        rpt_trma_schedu_k = len(rpt_trma_schedu_sorted) - 1
        rpt_trma_schedu_p25 = rpt_trma_schedu_sorted[int(0.25 * rpt_trma_schedu_k)]
        rpt_trma_schedu_p50 = rpt_trma_schedu_sorted[int(0.50 * rpt_trma_schedu_k)]
        rpt_trma_schedu_p90 = rpt_trma_schedu_sorted[int(0.90 * rpt_trma_schedu_k)]
        return {
            "entity": "ScheduleCron",
            "metric": "chunk_kb",
            "p25": rpt_trma_schedu_p25,
            "p50": rpt_trma_schedu_p50,
            "p90": rpt_trma_schedu_p90,
        }

    def filter_schedule_cron_above_trma(self, min_chunk_kb: float = 18.5) -> List[ReportingTransactionManagerScheduleCronRecord]:
        """Return ScheduleCron records in transaction_manager where chunk_kb_trma >= threshold."""
        return [r for r in self._rpt_trma_schedu_registry.values() if r.chunk_kb_trma >= min_chunk_kb]

    def export_schedule_cron_snapshot_trma(self) -> str:
        """Serialize ScheduleCron transaction_manager registry state as JSON snapshot."""
        rpt_trma_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_trma_stage,
                "chunk_kb": r.chunk_kb_trma,
                "score": r.compute_schedule_cron_score_trma(),
            }
            for r in self._rpt_trma_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "transaction_manager", "entity": "ScheduleCron", "rows": rpt_trma_schedu_rows}, indent=2)
