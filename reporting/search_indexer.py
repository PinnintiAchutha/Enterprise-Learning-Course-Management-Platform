"""Enterprise LMS Reporting: Full-Text Search Indexer.

Domain Code: RPT | Module: reporting.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for CsvStreamer, JsonlChunk, and SchemaHeader.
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

RPT_SEARCH_INDEXER_VERSION = "2.6.6"
RPT_SEARCH_INDEXER_SEED = 386
RPT_SEARCH_INDEXER_STATES = ('PREPARING', 'STREAMING', 'FLUSHED', 'READY')
RPT_SEARCH_INDEXER_METRICS = ('rows_per_sec', 'chunk_kb', 'compress_ratio', 'flush_ms')


@dataclass
class ReportingSearchIndexerDescriptor:
    """Typed descriptor for Reporting CsvStreamer (RPT)."""
    reporting_uid: str = field(default_factory=lambda: f"RPT-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "CsvStreamer"
    lifecycle_state: str = "PREPARING"
    rows_per_sec: float = 0.61
    chunk_kb: float = 2.3
    compress_ratio: float = 36.0
    flush_ms: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["reporting", "rpt", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_rpt(self) -> str:
        """Generate deterministic SHA-256 signature for CsvStreamer."""
        raw_str = f"{self.reporting_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.rows_per_sec:.4f}|rpt_search_indexer_386"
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

class ReportingSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Reporting (RPT)."""

    def __init__(self):
        self._reporting_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_rpt(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_csv_streamer(self, doc_id: str, text: str) -> int:
        """Index CsvStreamer document text into inverted postings."""
        tokens = self._tokenize_rpt(text)
        self._reporting_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_jsonl_chunk(self, query: str, limit: int = 21) -> List[Tuple[str, float]]:
        """Rank matching JsonlChunk documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_rpt(query)
        n_docs = len(self._reporting_docs)
        if not q_tokens or n_docs == 0:
            return []
        avg_dl = sum(self._doc_len.values()) / float(n_docs) or 1.0
        scores: Dict[str, float] = defaultdict(float)
        k1, b = 1.5, 0.75
        for tok in q_tokens:
            posting = self._postings.get(tok, {})
            df = len(posting)
            if df == 0:
                continue
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in posting.items():
                dl = self._doc_len[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                scores[doc_id] += idf * ((tf * (k1 + 1.0)) / denom)
        return sorted(scores.items(), key=lambda x: x[1], reverse=True)[:limit]

@dataclass
class ReportingSearchIndexerCsvStreamerRecord:
    """Full-Text Search Indexer record for CsvStreamer in Reporting (RPT)."""
    csv_streamer_id: str
    reporting_sein_stage: str = "PREPARING"
    rows_per_sec_sein: float = 15.0
    rpt_sein_csv_st_tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "csv_streamer"])
    rpt_sein_csv_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_csv_streamer_score_sein(self, weight: float = 1.46) -> float:
        """Evaluate sein weighted rows_per_sec score for CsvStreamer."""
        rpt_sein_csv_st_raw = (self.rows_per_sec_sein * weight) + 3.0
        rpt_sein_csv_st_clamped = max(12.0, min(136.0, rpt_sein_csv_st_raw))
        return round(rpt_sein_csv_st_clamped, 4)

    def validate_csv_streamer_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify CsvStreamer search_indexer invariants and rows_per_sec bounds [12.0, 136.0]."""
        rpt_sein_csv_st_issues: List[str] = []
        if not self.csv_streamer_id:
            rpt_sein_csv_st_issues.append("RPT-sein-01: missing csv_streamer_id")
        if self.rows_per_sec_sein < 12.0 or self.rows_per_sec_sein > 136.0:
            rpt_sein_csv_st_issues.append(f"RPT-sein-01: rows_per_sec={self.rows_per_sec_sein} outside [12.0, 136.0]")
        if self.reporting_sein_stage not in RPT_SEARCH_INDEXER_STATES:
            rpt_sein_csv_st_issues.append(f"RPT-sein-01: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_csv_st_issues) == 0, rpt_sein_csv_st_issues


class ReportingSearchIndexerCsvStreamerProcessor:
    """Full-Text Search Indexer processor for CsvStreamer within Reporting (RPT)."""

    RPT_CSV_STREAMER_LIMIT = 136
    RPT_CSV_STREAMER_FACTOR = 1.46

    def __init__(self):
        self._rpt_sein_csv_st_registry: Dict[str, ReportingSearchIndexerCsvStreamerRecord] = {}
        self._rpt_sein_csv_st_audit: List[str] = []

    def upsert_csv_streamer_sein(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingSearchIndexerCsvStreamerRecord:
        """Create or update CsvStreamer record with rows_per_sec in search_indexer."""
        rpt_sein_csv_st_rec = ReportingSearchIndexerCsvStreamerRecord(
            csv_streamer_id=rec_id,
            reporting_sein_stage=stage,
            rows_per_sec_sein=float(value),
        )
        self._rpt_sein_csv_st_registry[rec_id] = rpt_sein_csv_st_rec
        self._rpt_sein_csv_st_audit.append(f"RPT:sein:CsvStreamer:{rec_id}={value:.2f}")
        return rpt_sein_csv_st_rec

    def evaluate_csv_streamer_cohort(self, rpt_sein_csv_st_samples: List[float]) -> Dict[str, Any]:
        """Compute CsvStreamer cohort dispersion and z-score outlier count."""
        if not rpt_sein_csv_st_samples:
            return {"entity": "CsvStreamer", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_sein_csv_st_scaled = [round((v * self.RPT_CSV_STREAMER_FACTOR) + 3.0, 4) for v in rpt_sein_csv_st_samples]
        rpt_sein_csv_st_n = len(rpt_sein_csv_st_scaled)
        rpt_sein_csv_st_mean = sum(rpt_sein_csv_st_scaled) / float(rpt_sein_csv_st_n)
        rpt_sein_csv_st_var = sum((x - rpt_sein_csv_st_mean) ** 2 for x in rpt_sein_csv_st_scaled) / float(rpt_sein_csv_st_n)
        rpt_sein_csv_st_std = math.sqrt(rpt_sein_csv_st_var) or 1e-6
        rpt_sein_csv_st_outliers = sum(1 for x in rpt_sein_csv_st_scaled if abs(x - rpt_sein_csv_st_mean) > 2.0 * rpt_sein_csv_st_std)
        return {
            "entity": "CsvStreamer",
            "metric": "rows_per_sec",
            "count": rpt_sein_csv_st_n,
            "mean": round(rpt_sein_csv_st_mean, 4),
            "std_dev": round(rpt_sein_csv_st_std, 4),
            "outliers": rpt_sein_csv_st_outliers,
        }

    def filter_csv_streamer_above_sein(self, min_rows_per_sec: float = 12.0) -> List[ReportingSearchIndexerCsvStreamerRecord]:
        """Return CsvStreamer records in search_indexer where rows_per_sec_sein >= threshold."""
        return [r for r in self._rpt_sein_csv_st_registry.values() if r.rows_per_sec_sein >= min_rows_per_sec]

    def export_csv_streamer_snapshot_sein(self) -> str:
        """Serialize CsvStreamer search_indexer registry state as JSON snapshot."""
        rpt_sein_csv_st_rows = [
            {
                "id": r.csv_streamer_id,
                "stage": r.reporting_sein_stage,
                "rows_per_sec": r.rows_per_sec_sein,
                "score": r.compute_csv_streamer_score_sein(),
            }
            for r in self._rpt_sein_csv_st_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "search_indexer", "entity": "CsvStreamer", "rows": rpt_sein_csv_st_rows}, indent=2)

@dataclass
class ReportingSearchIndexerJsonlChunkRecord:
    """Full-Text Search Indexer record for JsonlChunk in Reporting (RPT)."""
    jsonl_chunk_id: str
    reporting_sein_stage: str = "STREAMING"
    chunk_kb_sein: float = 27.0
    rpt_sein_jsonl__tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "jsonl_chunk"])
    rpt_sein_jsonl__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_jsonl_chunk_score_sein(self, weight: float = 1.63) -> float:
        """Evaluate sein weighted chunk_kb score for JsonlChunk."""
        rpt_sein_jsonl__raw = (self.chunk_kb_sein * weight) + 4.0
        rpt_sein_jsonl__clamped = max(23.0, min(165.0, rpt_sein_jsonl__raw))
        return round(rpt_sein_jsonl__clamped, 4)

    def validate_jsonl_chunk_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify JsonlChunk search_indexer invariants and chunk_kb bounds [23.0, 165.0]."""
        rpt_sein_jsonl__issues: List[str] = []
        if not self.jsonl_chunk_id:
            rpt_sein_jsonl__issues.append("RPT-sein-02: missing jsonl_chunk_id")
        if self.chunk_kb_sein < 23.0 or self.chunk_kb_sein > 165.0:
            rpt_sein_jsonl__issues.append(f"RPT-sein-02: chunk_kb={self.chunk_kb_sein} outside [23.0, 165.0]")
        if self.reporting_sein_stage not in RPT_SEARCH_INDEXER_STATES:
            rpt_sein_jsonl__issues.append(f"RPT-sein-02: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_jsonl__issues) == 0, rpt_sein_jsonl__issues


class ReportingSearchIndexerJsonlChunkProcessor:
    """Full-Text Search Indexer processor for JsonlChunk within Reporting (RPT)."""

    RPT_JSONL_CHUNK_LIMIT = 165
    RPT_JSONL_CHUNK_FACTOR = 1.63

    def __init__(self):
        self._rpt_sein_jsonl__registry: Dict[str, ReportingSearchIndexerJsonlChunkRecord] = {}
        self._rpt_sein_jsonl__audit: List[str] = []

    def upsert_jsonl_chunk_sein(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingSearchIndexerJsonlChunkRecord:
        """Create or update JsonlChunk record with chunk_kb in search_indexer."""
        rpt_sein_jsonl__rec = ReportingSearchIndexerJsonlChunkRecord(
            jsonl_chunk_id=rec_id,
            reporting_sein_stage=stage,
            chunk_kb_sein=float(value),
        )
        self._rpt_sein_jsonl__registry[rec_id] = rpt_sein_jsonl__rec
        self._rpt_sein_jsonl__audit.append(f"RPT:sein:JsonlChunk:{rec_id}={value:.2f}")
        return rpt_sein_jsonl__rec

    def smooth_jsonl_chunk_series(self, rpt_sein_jsonl__series: List[float], alpha: float = 0.42) -> Dict[str, Any]:
        """Apply exponential smoothing over JsonlChunk chunk_kb time series."""
        if not rpt_sein_jsonl__series:
            return {"entity": "JsonlChunk", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        rpt_sein_jsonl__ema = rpt_sein_jsonl__series[0] * self.RPT_JSONL_CHUNK_FACTOR
        rpt_sein_jsonl__prev = rpt_sein_jsonl__ema
        for rpt_sein_jsonl__pt in rpt_sein_jsonl__series[1:]:
            rpt_sein_jsonl__prev = rpt_sein_jsonl__ema
            rpt_sein_jsonl__adj = (rpt_sein_jsonl__pt * self.RPT_JSONL_CHUNK_FACTOR) + 4.0
            rpt_sein_jsonl__ema = (alpha * rpt_sein_jsonl__adj) + ((1.0 - alpha) * rpt_sein_jsonl__ema)
        return {
            "entity": "JsonlChunk",
            "metric": "chunk_kb",
            "ema": round(rpt_sein_jsonl__ema, 4),
            "slope": round(rpt_sein_jsonl__ema - rpt_sein_jsonl__prev, 4),
        }

    def filter_jsonl_chunk_above_sein(self, min_chunk_kb: float = 26.5) -> List[ReportingSearchIndexerJsonlChunkRecord]:
        """Return JsonlChunk records in search_indexer where chunk_kb_sein >= threshold."""
        return [r for r in self._rpt_sein_jsonl__registry.values() if r.chunk_kb_sein >= min_chunk_kb]

    def export_jsonl_chunk_snapshot_sein(self) -> str:
        """Serialize JsonlChunk search_indexer registry state as JSON snapshot."""
        rpt_sein_jsonl__rows = [
            {
                "id": r.jsonl_chunk_id,
                "stage": r.reporting_sein_stage,
                "chunk_kb": r.chunk_kb_sein,
                "score": r.compute_jsonl_chunk_score_sein(),
            }
            for r in self._rpt_sein_jsonl__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "search_indexer", "entity": "JsonlChunk", "rows": rpt_sein_jsonl__rows}, indent=2)

@dataclass
class ReportingSearchIndexerSchemaHeaderRecord:
    """Full-Text Search Indexer record for SchemaHeader in Reporting (RPT)."""
    schema_header_id: str
    reporting_sein_stage: str = "FLUSHED"
    compress_ratio_sein: float = 9.3
    rpt_sein_schema_tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "schema_header"])
    rpt_sein_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_header_score_sein(self, weight: float = 1.8) -> float:
        """Evaluate sein weighted compress_ratio score for SchemaHeader."""
        rpt_sein_schema_raw = (self.compress_ratio_sein * weight) + 0.3
        rpt_sein_schema_clamped = max(9.0, min(194.0, rpt_sein_schema_raw))
        return round(rpt_sein_schema_clamped, 4)

    def validate_schema_header_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SchemaHeader search_indexer invariants and compress_ratio bounds [9.0, 194.0]."""
        rpt_sein_schema_issues: List[str] = []
        if not self.schema_header_id:
            rpt_sein_schema_issues.append("RPT-sein-03: missing schema_header_id")
        if self.compress_ratio_sein < 9.0 or self.compress_ratio_sein > 194.0:
            rpt_sein_schema_issues.append(f"RPT-sein-03: compress_ratio={self.compress_ratio_sein} outside [9.0, 194.0]")
        if self.reporting_sein_stage not in RPT_SEARCH_INDEXER_STATES:
            rpt_sein_schema_issues.append(f"RPT-sein-03: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_schema_issues) == 0, rpt_sein_schema_issues


class ReportingSearchIndexerSchemaHeaderProcessor:
    """Full-Text Search Indexer processor for SchemaHeader within Reporting (RPT)."""

    RPT_SCHEMA_HEADER_LIMIT = 194
    RPT_SCHEMA_HEADER_FACTOR = 1.8

    def __init__(self):
        self._rpt_sein_schema_registry: Dict[str, ReportingSearchIndexerSchemaHeaderRecord] = {}
        self._rpt_sein_schema_audit: List[str] = []

    def upsert_schema_header_sein(self, rec_id: str, value: float, stage: str = "FLUSHED") -> ReportingSearchIndexerSchemaHeaderRecord:
        """Create or update SchemaHeader record with compress_ratio in search_indexer."""
        rpt_sein_schema_rec = ReportingSearchIndexerSchemaHeaderRecord(
            schema_header_id=rec_id,
            reporting_sein_stage=stage,
            compress_ratio_sein=float(value),
        )
        self._rpt_sein_schema_registry[rec_id] = rpt_sein_schema_rec
        self._rpt_sein_schema_audit.append(f"RPT:sein:SchemaHeader:{rec_id}={value:.2f}")
        return rpt_sein_schema_rec

    def quantiles_schema_header_band(self, rpt_sein_schema_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SchemaHeader compress_ratio."""
        if not rpt_sein_schema_values:
            return {"entity": "SchemaHeader", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        rpt_sein_schema_sorted = sorted(round(v * self.RPT_SCHEMA_HEADER_FACTOR + 0.3, 4) for v in rpt_sein_schema_values)
        rpt_sein_schema_k = len(rpt_sein_schema_sorted) - 1
        rpt_sein_schema_p25 = rpt_sein_schema_sorted[int(0.25 * rpt_sein_schema_k)]
        rpt_sein_schema_p50 = rpt_sein_schema_sorted[int(0.50 * rpt_sein_schema_k)]
        rpt_sein_schema_p90 = rpt_sein_schema_sorted[int(0.90 * rpt_sein_schema_k)]
        return {
            "entity": "SchemaHeader",
            "metric": "compress_ratio",
            "p25": rpt_sein_schema_p25,
            "p50": rpt_sein_schema_p50,
            "p90": rpt_sein_schema_p90,
        }

    def filter_schema_header_above_sein(self, min_compress_ratio: float = 16.0) -> List[ReportingSearchIndexerSchemaHeaderRecord]:
        """Return SchemaHeader records in search_indexer where compress_ratio_sein >= threshold."""
        return [r for r in self._rpt_sein_schema_registry.values() if r.compress_ratio_sein >= min_compress_ratio]

    def export_schema_header_snapshot_sein(self) -> str:
        """Serialize SchemaHeader search_indexer registry state as JSON snapshot."""
        rpt_sein_schema_rows = [
            {
                "id": r.schema_header_id,
                "stage": r.reporting_sein_stage,
                "compress_ratio": r.compress_ratio_sein,
                "score": r.compute_schema_header_score_sein(),
            }
            for r in self._rpt_sein_schema_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "search_indexer", "entity": "SchemaHeader", "rows": rpt_sein_schema_rows}, indent=2)

@dataclass
class ReportingSearchIndexerExportCursorRecord:
    """Full-Text Search Indexer record for ExportCursor in Reporting (RPT)."""
    export_cursor_id: str
    reporting_sein_stage: str = "READY"
    flush_ms_sein: float = 21.3
    rpt_sein_export_tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "export_cursor"])
    rpt_sein_export_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_export_cursor_score_sein(self, weight: float = 1.12) -> float:
        """Evaluate sein weighted flush_ms score for ExportCursor."""
        rpt_sein_export_raw = (self.flush_ms_sein * weight) + 1.3
        rpt_sein_export_clamped = max(20.0, min(73.0, rpt_sein_export_raw))
        return round(rpt_sein_export_clamped, 4)

    def validate_export_cursor_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ExportCursor search_indexer invariants and flush_ms bounds [20.0, 73.0]."""
        rpt_sein_export_issues: List[str] = []
        if not self.export_cursor_id:
            rpt_sein_export_issues.append("RPT-sein-04: missing export_cursor_id")
        if self.flush_ms_sein < 20.0 or self.flush_ms_sein > 73.0:
            rpt_sein_export_issues.append(f"RPT-sein-04: flush_ms={self.flush_ms_sein} outside [20.0, 73.0]")
        if self.reporting_sein_stage not in RPT_SEARCH_INDEXER_STATES:
            rpt_sein_export_issues.append(f"RPT-sein-04: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_export_issues) == 0, rpt_sein_export_issues


class ReportingSearchIndexerExportCursorProcessor:
    """Full-Text Search Indexer processor for ExportCursor within Reporting (RPT)."""

    RPT_EXPORT_CURSOR_LIMIT = 73
    RPT_EXPORT_CURSOR_FACTOR = 1.12

    def __init__(self):
        self._rpt_sein_export_registry: Dict[str, ReportingSearchIndexerExportCursorRecord] = {}
        self._rpt_sein_export_audit: List[str] = []

    def upsert_export_cursor_sein(self, rec_id: str, value: float, stage: str = "READY") -> ReportingSearchIndexerExportCursorRecord:
        """Create or update ExportCursor record with flush_ms in search_indexer."""
        rpt_sein_export_rec = ReportingSearchIndexerExportCursorRecord(
            export_cursor_id=rec_id,
            reporting_sein_stage=stage,
            flush_ms_sein=float(value),
        )
        self._rpt_sein_export_registry[rec_id] = rpt_sein_export_rec
        self._rpt_sein_export_audit.append(f"RPT:sein:ExportCursor:{rec_id}={value:.2f}")
        return rpt_sein_export_rec

    def audit_export_cursor_drift(self, rpt_sein_export_obs: List[float]) -> Dict[str, Any]:
        """Evaluate ExportCursor threshold drift and integrity digest."""
        rpt_sein_export_breaches = [x for x in rpt_sein_export_obs if x < 20.0 or x > 73.0]
        rpt_sein_export_digest_src = f"RPT:sein:ExportCursor:{len(rpt_sein_export_obs)}:{len(rpt_sein_export_breaches)}"
        rpt_sein_export_digest = hashlib.sha256(rpt_sein_export_digest_src.encode("utf-8")).hexdigest()[:16]
        rpt_sein_export_ratio = round(len(rpt_sein_export_breaches) / float(len(rpt_sein_export_obs)), 4) if rpt_sein_export_obs else 0.0
        return {
            "entity": "ExportCursor",
            "total": len(rpt_sein_export_obs),
            "breaches": len(rpt_sein_export_breaches),
            "breach_ratio": rpt_sein_export_ratio,
            "digest": rpt_sein_export_digest,
        }

    def filter_export_cursor_above_sein(self, min_flush_ms: float = 30.5) -> List[ReportingSearchIndexerExportCursorRecord]:
        """Return ExportCursor records in search_indexer where flush_ms_sein >= threshold."""
        return [r for r in self._rpt_sein_export_registry.values() if r.flush_ms_sein >= min_flush_ms]

    def export_export_cursor_snapshot_sein(self) -> str:
        """Serialize ExportCursor search_indexer registry state as JSON snapshot."""
        rpt_sein_export_rows = [
            {
                "id": r.export_cursor_id,
                "stage": r.reporting_sein_stage,
                "flush_ms": r.flush_ms_sein,
                "score": r.compute_export_cursor_score_sein(),
            }
            for r in self._rpt_sein_export_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "search_indexer", "entity": "ExportCursor", "rows": rpt_sein_export_rows}, indent=2)

@dataclass
class ReportingSearchIndexerPivotBucketRecord:
    """Full-Text Search Indexer record for PivotBucket in Reporting (RPT)."""
    pivot_bucket_id: str
    reporting_sein_stage: str = "PREPARING"
    rows_per_sec_sein: float = 8.3
    rpt_sein_pivot__tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "pivot_bucket"])
    rpt_sein_pivot__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_pivot_bucket_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted rows_per_sec score for PivotBucket."""
        rpt_sein_pivot__raw = (self.rows_per_sec_sein * weight) + 2.3
        rpt_sein_pivot__clamped = max(6.0, min(102.0, rpt_sein_pivot__raw))
        return round(rpt_sein_pivot__clamped, 4)

    def validate_pivot_bucket_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PivotBucket search_indexer invariants and rows_per_sec bounds [6.0, 102.0]."""
        rpt_sein_pivot__issues: List[str] = []
        if not self.pivot_bucket_id:
            rpt_sein_pivot__issues.append("RPT-sein-05: missing pivot_bucket_id")
        if self.rows_per_sec_sein < 6.0 or self.rows_per_sec_sein > 102.0:
            rpt_sein_pivot__issues.append(f"RPT-sein-05: rows_per_sec={self.rows_per_sec_sein} outside [6.0, 102.0]")
        if self.reporting_sein_stage not in RPT_SEARCH_INDEXER_STATES:
            rpt_sein_pivot__issues.append(f"RPT-sein-05: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_pivot__issues) == 0, rpt_sein_pivot__issues


class ReportingSearchIndexerPivotBucketProcessor:
    """Full-Text Search Indexer processor for PivotBucket within Reporting (RPT)."""

    RPT_PIVOT_BUCKET_LIMIT = 102
    RPT_PIVOT_BUCKET_FACTOR = 1.29

    def __init__(self):
        self._rpt_sein_pivot__registry: Dict[str, ReportingSearchIndexerPivotBucketRecord] = {}
        self._rpt_sein_pivot__audit: List[str] = []

    def upsert_pivot_bucket_sein(self, rec_id: str, value: float, stage: str = "PREPARING") -> ReportingSearchIndexerPivotBucketRecord:
        """Create or update PivotBucket record with rows_per_sec in search_indexer."""
        rpt_sein_pivot__rec = ReportingSearchIndexerPivotBucketRecord(
            pivot_bucket_id=rec_id,
            reporting_sein_stage=stage,
            rows_per_sec_sein=float(value),
        )
        self._rpt_sein_pivot__registry[rec_id] = rpt_sein_pivot__rec
        self._rpt_sein_pivot__audit.append(f"RPT:sein:PivotBucket:{rec_id}={value:.2f}")
        return rpt_sein_pivot__rec

    def entropy_pivot_bucket_buckets(self, rpt_sein_pivot__points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for PivotBucket."""
        if not rpt_sein_pivot__points:
            return {"entity": "PivotBucket", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        rpt_sein_pivot__lo, rpt_sein_pivot__hi = min(rpt_sein_pivot__points), max(rpt_sein_pivot__points)
        rpt_sein_pivot__span = (rpt_sein_pivot__hi - rpt_sein_pivot__lo) or 1.0
        rpt_sein_pivot__hist = [0] * bins
        for rpt_sein_pivot__p in rpt_sein_pivot__points:
            rpt_sein_pivot__bi = min(bins - 1, int(((rpt_sein_pivot__p - rpt_sein_pivot__lo) / rpt_sein_pivot__span) * bins))
            rpt_sein_pivot__hist[rpt_sein_pivot__bi] += 1
        rpt_sein_pivot__tot = float(len(rpt_sein_pivot__points))
        rpt_sein_pivot__ent = -sum((c / rpt_sein_pivot__tot) * math.log2(c / rpt_sein_pivot__tot) for c in rpt_sein_pivot__hist if c > 0)
        return {
            "entity": "PivotBucket",
            "bins": rpt_sein_pivot__hist,
            "entropy": round(rpt_sein_pivot__ent, 4),
        }

    def filter_pivot_bucket_above_sein(self, min_rows_per_sec: float = 20.0) -> List[ReportingSearchIndexerPivotBucketRecord]:
        """Return PivotBucket records in search_indexer where rows_per_sec_sein >= threshold."""
        return [r for r in self._rpt_sein_pivot__registry.values() if r.rows_per_sec_sein >= min_rows_per_sec]

    def export_pivot_bucket_snapshot_sein(self) -> str:
        """Serialize PivotBucket search_indexer registry state as JSON snapshot."""
        rpt_sein_pivot__rows = [
            {
                "id": r.pivot_bucket_id,
                "stage": r.reporting_sein_stage,
                "rows_per_sec": r.rows_per_sec_sein,
                "score": r.compute_pivot_bucket_score_sein(),
            }
            for r in self._rpt_sein_pivot__registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "search_indexer", "entity": "PivotBucket", "rows": rpt_sein_pivot__rows}, indent=2)

@dataclass
class ReportingSearchIndexerScheduleCronRecord:
    """Full-Text Search Indexer record for ScheduleCron in Reporting (RPT)."""
    schedule_cron_id: str
    reporting_sein_stage: str = "STREAMING"
    chunk_kb_sein: float = 20.3
    rpt_sein_schedu_tags: List[str] = field(default_factory=lambda: ["RPT", "sein", "schedule_cron"])
    rpt_sein_schedu_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schedule_cron_score_sein(self, weight: float = 1.46) -> float:
        """Evaluate sein weighted chunk_kb score for ScheduleCron."""
        rpt_sein_schedu_raw = (self.chunk_kb_sein * weight) + 3.3
        rpt_sein_schedu_clamped = max(17.0, min(131.0, rpt_sein_schedu_raw))
        return round(rpt_sein_schedu_clamped, 4)

    def validate_schedule_cron_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ScheduleCron search_indexer invariants and chunk_kb bounds [17.0, 131.0]."""
        rpt_sein_schedu_issues: List[str] = []
        if not self.schedule_cron_id:
            rpt_sein_schedu_issues.append("RPT-sein-06: missing schedule_cron_id")
        if self.chunk_kb_sein < 17.0 or self.chunk_kb_sein > 131.0:
            rpt_sein_schedu_issues.append(f"RPT-sein-06: chunk_kb={self.chunk_kb_sein} outside [17.0, 131.0]")
        if self.reporting_sein_stage not in RPT_SEARCH_INDEXER_STATES:
            rpt_sein_schedu_issues.append(f"RPT-sein-06: invalid stage {self.reporting_sein_stage}")
        return len(rpt_sein_schedu_issues) == 0, rpt_sein_schedu_issues


class ReportingSearchIndexerScheduleCronProcessor:
    """Full-Text Search Indexer processor for ScheduleCron within Reporting (RPT)."""

    RPT_SCHEDULE_CRON_LIMIT = 131
    RPT_SCHEDULE_CRON_FACTOR = 1.46

    def __init__(self):
        self._rpt_sein_schedu_registry: Dict[str, ReportingSearchIndexerScheduleCronRecord] = {}
        self._rpt_sein_schedu_audit: List[str] = []

    def upsert_schedule_cron_sein(self, rec_id: str, value: float, stage: str = "STREAMING") -> ReportingSearchIndexerScheduleCronRecord:
        """Create or update ScheduleCron record with chunk_kb in search_indexer."""
        rpt_sein_schedu_rec = ReportingSearchIndexerScheduleCronRecord(
            schedule_cron_id=rec_id,
            reporting_sein_stage=stage,
            chunk_kb_sein=float(value),
        )
        self._rpt_sein_schedu_registry[rec_id] = rpt_sein_schedu_rec
        self._rpt_sein_schedu_audit.append(f"RPT:sein:ScheduleCron:{rec_id}={value:.2f}")
        return rpt_sein_schedu_rec

    def evaluate_schedule_cron_cohort(self, rpt_sein_schedu_samples: List[float]) -> Dict[str, Any]:
        """Compute ScheduleCron cohort dispersion and z-score outlier count."""
        if not rpt_sein_schedu_samples:
            return {"entity": "ScheduleCron", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        rpt_sein_schedu_scaled = [round((v * self.RPT_SCHEDULE_CRON_FACTOR) + 3.3, 4) for v in rpt_sein_schedu_samples]
        rpt_sein_schedu_n = len(rpt_sein_schedu_scaled)
        rpt_sein_schedu_mean = sum(rpt_sein_schedu_scaled) / float(rpt_sein_schedu_n)
        rpt_sein_schedu_var = sum((x - rpt_sein_schedu_mean) ** 2 for x in rpt_sein_schedu_scaled) / float(rpt_sein_schedu_n)
        rpt_sein_schedu_std = math.sqrt(rpt_sein_schedu_var) or 1e-6
        rpt_sein_schedu_outliers = sum(1 for x in rpt_sein_schedu_scaled if abs(x - rpt_sein_schedu_mean) > 2.0 * rpt_sein_schedu_std)
        return {
            "entity": "ScheduleCron",
            "metric": "chunk_kb",
            "count": rpt_sein_schedu_n,
            "mean": round(rpt_sein_schedu_mean, 4),
            "std_dev": round(rpt_sein_schedu_std, 4),
            "outliers": rpt_sein_schedu_outliers,
        }

    def filter_schedule_cron_above_sein(self, min_chunk_kb: float = 34.5) -> List[ReportingSearchIndexerScheduleCronRecord]:
        """Return ScheduleCron records in search_indexer where chunk_kb_sein >= threshold."""
        return [r for r in self._rpt_sein_schedu_registry.values() if r.chunk_kb_sein >= min_chunk_kb]

    def export_schedule_cron_snapshot_sein(self) -> str:
        """Serialize ScheduleCron search_indexer registry state as JSON snapshot."""
        rpt_sein_schedu_rows = [
            {
                "id": r.schedule_cron_id,
                "stage": r.reporting_sein_stage,
                "chunk_kb": r.chunk_kb_sein,
                "score": r.compute_schedule_cron_score_sein(),
            }
            for r in self._rpt_sein_schedu_registry.values()
        ]
        return json.dumps({"domain": "reporting", "module": "search_indexer", "entity": "ScheduleCron", "rows": rpt_sein_schedu_rows}, indent=2)
