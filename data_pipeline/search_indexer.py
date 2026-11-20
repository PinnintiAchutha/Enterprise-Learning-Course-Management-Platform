"""Enterprise LMS Data Pipeline: Full-Text Search Indexer.

Domain Code: DPL | Module: data_pipeline.search_indexer
Implements inverted token index, BM25-style scoring, and prefix lookup for EtlStage, StreamPartition, and WatermarkTick.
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

DPL_SEARCH_INDEXER_VERSION = "2.6.8"
DPL_SEARCH_INDEXER_SEED = 488
DPL_SEARCH_INDEXER_STATES = ('INGESTED', 'TRANSFORMED', 'PARTITIONED', 'COMMITTED')
DPL_SEARCH_INDEXER_METRICS = ('batch_rows', 'lag_seconds', 'skew_ratio', 'throughput')


@dataclass
class DataPipelineSearchIndexerDescriptor:
    """Typed descriptor for Data Pipeline EtlStage (DPL)."""
    data_pipeline_uid: str = field(default_factory=lambda: f"DPL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "EtlStage"
    lifecycle_state: str = "INGESTED"
    batch_rows: float = 0.63
    lag_seconds: float = 1.4
    skew_ratio: float = 48.0
    throughput: float = 1.7
    labels: List[str] = field(default_factory=lambda: ["data_pipeline", "dpl", "search_indexer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dpl(self) -> str:
        """Generate deterministic SHA-256 signature for EtlStage."""
        raw_str = f"{self.data_pipeline_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.batch_rows:.4f}|dpl_search_indexer_488"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_dpl_map(self) -> Dict[str, Any]:
        """Convert EtlStage descriptor to canonical dictionary."""
        return {
            "data_pipeline_uid": self.data_pipeline_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "batch_rows": self.batch_rows,
            "lag_seconds": self.lag_seconds,
            "skew_ratio": self.skew_ratio,
            "throughput": self.throughput,
            "signature": self.signature_dpl(),
        }

class DataPipelineSearchIndexerIndex:
    """Inverted token index with BM25-inspired ranking for Data Pipeline (DPL)."""

    def __init__(self):
        self._data_pipeline_docs: Dict[str, str] = {}
        self._doc_len: Dict[str, int] = {}
        self._postings: Dict[str, Dict[str, int]] = defaultdict(dict)

    def _tokenize_dpl(self, text: str) -> List[str]:
        return re.findall(r"[a-z0-9_]{2,}", text.lower())

    def index_etl_stage(self, doc_id: str, text: str) -> int:
        """Index EtlStage document text into inverted postings."""
        tokens = self._tokenize_dpl(text)
        self._data_pipeline_docs[doc_id] = text
        self._doc_len[doc_id] = len(tokens)
        for tok in tokens:
            self._postings[tok][doc_id] = self._postings[tok].get(doc_id, 0) + 1
        return len(tokens)

    def search_stream_partition(self, query: str, limit: int = 18) -> List[Tuple[str, float]]:
        """Rank matching StreamPartition documents by BM25-weighted relevance."""
        q_tokens = self._tokenize_dpl(query)
        n_docs = len(self._data_pipeline_docs)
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
class DataPipelineSearchIndexerEtlStageRecord:
    """Full-Text Search Indexer record for EtlStage in Data Pipeline (DPL)."""
    etl_stage_id: str
    data_pipeline_sein_stage: str = "INGESTED"
    batch_rows_sein: float = 14.7
    dpl_sein_etl_st_tags: List[str] = field(default_factory=lambda: ["DPL", "sein", "etl_stage"])
    dpl_sein_etl_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_etl_stage_score_sein(self, weight: float = 1.63) -> float:
        """Evaluate sein weighted batch_rows score for EtlStage."""
        dpl_sein_etl_st_raw = (self.batch_rows_sein * weight) + 0.7
        dpl_sein_etl_st_clamped = max(14.0, min(88.0, dpl_sein_etl_st_raw))
        return round(dpl_sein_etl_st_clamped, 4)

    def validate_etl_stage_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify EtlStage search_indexer invariants and batch_rows bounds [14.0, 88.0]."""
        dpl_sein_etl_st_issues: List[str] = []
        if not self.etl_stage_id:
            dpl_sein_etl_st_issues.append("DPL-sein-01: missing etl_stage_id")
        if self.batch_rows_sein < 14.0 or self.batch_rows_sein > 88.0:
            dpl_sein_etl_st_issues.append(f"DPL-sein-01: batch_rows={self.batch_rows_sein} outside [14.0, 88.0]")
        if self.data_pipeline_sein_stage not in DPL_SEARCH_INDEXER_STATES:
            dpl_sein_etl_st_issues.append(f"DPL-sein-01: invalid stage {self.data_pipeline_sein_stage}")
        return len(dpl_sein_etl_st_issues) == 0, dpl_sein_etl_st_issues


class DataPipelineSearchIndexerEtlStageProcessor:
    """Full-Text Search Indexer processor for EtlStage within Data Pipeline (DPL)."""

    DPL_ETL_STAGE_LIMIT = 88
    DPL_ETL_STAGE_FACTOR = 1.63

    def __init__(self):
        self._dpl_sein_etl_st_registry: Dict[str, DataPipelineSearchIndexerEtlStageRecord] = {}
        self._dpl_sein_etl_st_audit: List[str] = []

    def upsert_etl_stage_sein(self, rec_id: str, value: float, stage: str = "INGESTED") -> DataPipelineSearchIndexerEtlStageRecord:
        """Create or update EtlStage record with batch_rows in search_indexer."""
        dpl_sein_etl_st_rec = DataPipelineSearchIndexerEtlStageRecord(
            etl_stage_id=rec_id,
            data_pipeline_sein_stage=stage,
            batch_rows_sein=float(value),
        )
        self._dpl_sein_etl_st_registry[rec_id] = dpl_sein_etl_st_rec
        self._dpl_sein_etl_st_audit.append(f"DPL:sein:EtlStage:{rec_id}={value:.2f}")
        return dpl_sein_etl_st_rec

    def evaluate_etl_stage_cohort(self, dpl_sein_etl_st_samples: List[float]) -> Dict[str, Any]:
        """Compute EtlStage cohort dispersion and z-score outlier count."""
        if not dpl_sein_etl_st_samples:
            return {"entity": "EtlStage", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        dpl_sein_etl_st_scaled = [round((v * self.DPL_ETL_STAGE_FACTOR) + 0.7, 4) for v in dpl_sein_etl_st_samples]
        dpl_sein_etl_st_n = len(dpl_sein_etl_st_scaled)
        dpl_sein_etl_st_mean = sum(dpl_sein_etl_st_scaled) / float(dpl_sein_etl_st_n)
        dpl_sein_etl_st_var = sum((x - dpl_sein_etl_st_mean) ** 2 for x in dpl_sein_etl_st_scaled) / float(dpl_sein_etl_st_n)
        dpl_sein_etl_st_std = math.sqrt(dpl_sein_etl_st_var) or 1e-6
        dpl_sein_etl_st_outliers = sum(1 for x in dpl_sein_etl_st_scaled if abs(x - dpl_sein_etl_st_mean) > 2.0 * dpl_sein_etl_st_std)
        return {
            "entity": "EtlStage",
            "metric": "batch_rows",
            "count": dpl_sein_etl_st_n,
            "mean": round(dpl_sein_etl_st_mean, 4),
            "std_dev": round(dpl_sein_etl_st_std, 4),
            "outliers": dpl_sein_etl_st_outliers,
        }

    def filter_etl_stage_above_sein(self, min_batch_rows: float = 14.0) -> List[DataPipelineSearchIndexerEtlStageRecord]:
        """Return EtlStage records in search_indexer where batch_rows_sein >= threshold."""
        return [r for r in self._dpl_sein_etl_st_registry.values() if r.batch_rows_sein >= min_batch_rows]

    def export_etl_stage_snapshot_sein(self) -> str:
        """Serialize EtlStage search_indexer registry state as JSON snapshot."""
        dpl_sein_etl_st_rows = [
            {
                "id": r.etl_stage_id,
                "stage": r.data_pipeline_sein_stage,
                "batch_rows": r.batch_rows_sein,
                "score": r.compute_etl_stage_score_sein(),
            }
            for r in self._dpl_sein_etl_st_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "search_indexer", "entity": "EtlStage", "rows": dpl_sein_etl_st_rows}, indent=2)

@dataclass
class DataPipelineSearchIndexerStreamPartitionRecord:
    """Full-Text Search Indexer record for StreamPartition in Data Pipeline (DPL)."""
    stream_partition_id: str
    data_pipeline_sein_stage: str = "TRANSFORMED"
    lag_seconds_sein: float = 27.5
    dpl_sein_stream_tags: List[str] = field(default_factory=lambda: ["DPL", "sein", "stream_partition"])
    dpl_sein_stream_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stream_partition_score_sein(self, weight: float = 1.8) -> float:
        """Evaluate sein weighted lag_seconds score for StreamPartition."""
        dpl_sein_stream_raw = (self.lag_seconds_sein * weight) + 2.5
        dpl_sein_stream_clamped = max(25.0, min(117.0, dpl_sein_stream_raw))
        return round(dpl_sein_stream_clamped, 4)

    def validate_stream_partition_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify StreamPartition search_indexer invariants and lag_seconds bounds [25.0, 117.0]."""
        dpl_sein_stream_issues: List[str] = []
        if not self.stream_partition_id:
            dpl_sein_stream_issues.append("DPL-sein-02: missing stream_partition_id")
        if self.lag_seconds_sein < 25.0 or self.lag_seconds_sein > 117.0:
            dpl_sein_stream_issues.append(f"DPL-sein-02: lag_seconds={self.lag_seconds_sein} outside [25.0, 117.0]")
        if self.data_pipeline_sein_stage not in DPL_SEARCH_INDEXER_STATES:
            dpl_sein_stream_issues.append(f"DPL-sein-02: invalid stage {self.data_pipeline_sein_stage}")
        return len(dpl_sein_stream_issues) == 0, dpl_sein_stream_issues


class DataPipelineSearchIndexerStreamPartitionProcessor:
    """Full-Text Search Indexer processor for StreamPartition within Data Pipeline (DPL)."""

    DPL_STREAM_PARTITION_LIMIT = 117
    DPL_STREAM_PARTITION_FACTOR = 1.8

    def __init__(self):
        self._dpl_sein_stream_registry: Dict[str, DataPipelineSearchIndexerStreamPartitionRecord] = {}
        self._dpl_sein_stream_audit: List[str] = []

    def upsert_stream_partition_sein(self, rec_id: str, value: float, stage: str = "TRANSFORMED") -> DataPipelineSearchIndexerStreamPartitionRecord:
        """Create or update StreamPartition record with lag_seconds in search_indexer."""
        dpl_sein_stream_rec = DataPipelineSearchIndexerStreamPartitionRecord(
            stream_partition_id=rec_id,
            data_pipeline_sein_stage=stage,
            lag_seconds_sein=float(value),
        )
        self._dpl_sein_stream_registry[rec_id] = dpl_sein_stream_rec
        self._dpl_sein_stream_audit.append(f"DPL:sein:StreamPartition:{rec_id}={value:.2f}")
        return dpl_sein_stream_rec

    def smooth_stream_partition_series(self, dpl_sein_stream_series: List[float], alpha: float = 0.24) -> Dict[str, Any]:
        """Apply exponential smoothing over StreamPartition lag_seconds time series."""
        if not dpl_sein_stream_series:
            return {"entity": "StreamPartition", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        dpl_sein_stream_ema = dpl_sein_stream_series[0] * self.DPL_STREAM_PARTITION_FACTOR
        dpl_sein_stream_prev = dpl_sein_stream_ema
        for dpl_sein_stream_pt in dpl_sein_stream_series[1:]:
            dpl_sein_stream_prev = dpl_sein_stream_ema
            dpl_sein_stream_adj = (dpl_sein_stream_pt * self.DPL_STREAM_PARTITION_FACTOR) + 2.5
            dpl_sein_stream_ema = (alpha * dpl_sein_stream_adj) + ((1.0 - alpha) * dpl_sein_stream_ema)
        return {
            "entity": "StreamPartition",
            "metric": "lag_seconds",
            "ema": round(dpl_sein_stream_ema, 4),
            "slope": round(dpl_sein_stream_ema - dpl_sein_stream_prev, 4),
        }

    def filter_stream_partition_above_sein(self, min_lag_seconds: float = 28.5) -> List[DataPipelineSearchIndexerStreamPartitionRecord]:
        """Return StreamPartition records in search_indexer where lag_seconds_sein >= threshold."""
        return [r for r in self._dpl_sein_stream_registry.values() if r.lag_seconds_sein >= min_lag_seconds]

    def export_stream_partition_snapshot_sein(self) -> str:
        """Serialize StreamPartition search_indexer registry state as JSON snapshot."""
        dpl_sein_stream_rows = [
            {
                "id": r.stream_partition_id,
                "stage": r.data_pipeline_sein_stage,
                "lag_seconds": r.lag_seconds_sein,
                "score": r.compute_stream_partition_score_sein(),
            }
            for r in self._dpl_sein_stream_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "search_indexer", "entity": "StreamPartition", "rows": dpl_sein_stream_rows}, indent=2)

@dataclass
class DataPipelineSearchIndexerWatermarkTickRecord:
    """Full-Text Search Indexer record for WatermarkTick in Data Pipeline (DPL)."""
    watermark_tick_id: str
    data_pipeline_sein_stage: str = "PARTITIONED"
    skew_ratio_sein: float = 15.3
    dpl_sein_waterm_tags: List[str] = field(default_factory=lambda: ["DPL", "sein", "watermark_tick"])
    dpl_sein_waterm_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_watermark_tick_score_sein(self, weight: float = 1.12) -> float:
        """Evaluate sein weighted skew_ratio score for WatermarkTick."""
        dpl_sein_waterm_raw = (self.skew_ratio_sein * weight) + 4.3
        dpl_sein_waterm_clamped = max(11.0, min(146.0, dpl_sein_waterm_raw))
        return round(dpl_sein_waterm_clamped, 4)

    def validate_watermark_tick_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify WatermarkTick search_indexer invariants and skew_ratio bounds [11.0, 146.0]."""
        dpl_sein_waterm_issues: List[str] = []
        if not self.watermark_tick_id:
            dpl_sein_waterm_issues.append("DPL-sein-03: missing watermark_tick_id")
        if self.skew_ratio_sein < 11.0 or self.skew_ratio_sein > 146.0:
            dpl_sein_waterm_issues.append(f"DPL-sein-03: skew_ratio={self.skew_ratio_sein} outside [11.0, 146.0]")
        if self.data_pipeline_sein_stage not in DPL_SEARCH_INDEXER_STATES:
            dpl_sein_waterm_issues.append(f"DPL-sein-03: invalid stage {self.data_pipeline_sein_stage}")
        return len(dpl_sein_waterm_issues) == 0, dpl_sein_waterm_issues


class DataPipelineSearchIndexerWatermarkTickProcessor:
    """Full-Text Search Indexer processor for WatermarkTick within Data Pipeline (DPL)."""

    DPL_WATERMARK_TICK_LIMIT = 146
    DPL_WATERMARK_TICK_FACTOR = 1.12

    def __init__(self):
        self._dpl_sein_waterm_registry: Dict[str, DataPipelineSearchIndexerWatermarkTickRecord] = {}
        self._dpl_sein_waterm_audit: List[str] = []

    def upsert_watermark_tick_sein(self, rec_id: str, value: float, stage: str = "PARTITIONED") -> DataPipelineSearchIndexerWatermarkTickRecord:
        """Create or update WatermarkTick record with skew_ratio in search_indexer."""
        dpl_sein_waterm_rec = DataPipelineSearchIndexerWatermarkTickRecord(
            watermark_tick_id=rec_id,
            data_pipeline_sein_stage=stage,
            skew_ratio_sein=float(value),
        )
        self._dpl_sein_waterm_registry[rec_id] = dpl_sein_waterm_rec
        self._dpl_sein_waterm_audit.append(f"DPL:sein:WatermarkTick:{rec_id}={value:.2f}")
        return dpl_sein_waterm_rec

    def quantiles_watermark_tick_band(self, dpl_sein_waterm_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for WatermarkTick skew_ratio."""
        if not dpl_sein_waterm_values:
            return {"entity": "WatermarkTick", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dpl_sein_waterm_sorted = sorted(round(v * self.DPL_WATERMARK_TICK_FACTOR + 4.3, 4) for v in dpl_sein_waterm_values)
        dpl_sein_waterm_k = len(dpl_sein_waterm_sorted) - 1
        dpl_sein_waterm_p25 = dpl_sein_waterm_sorted[int(0.25 * dpl_sein_waterm_k)]
        dpl_sein_waterm_p50 = dpl_sein_waterm_sorted[int(0.50 * dpl_sein_waterm_k)]
        dpl_sein_waterm_p90 = dpl_sein_waterm_sorted[int(0.90 * dpl_sein_waterm_k)]
        return {
            "entity": "WatermarkTick",
            "metric": "skew_ratio",
            "p25": dpl_sein_waterm_p25,
            "p50": dpl_sein_waterm_p50,
            "p90": dpl_sein_waterm_p90,
        }

    def filter_watermark_tick_above_sein(self, min_skew_ratio: float = 18.0) -> List[DataPipelineSearchIndexerWatermarkTickRecord]:
        """Return WatermarkTick records in search_indexer where skew_ratio_sein >= threshold."""
        return [r for r in self._dpl_sein_waterm_registry.values() if r.skew_ratio_sein >= min_skew_ratio]

    def export_watermark_tick_snapshot_sein(self) -> str:
        """Serialize WatermarkTick search_indexer registry state as JSON snapshot."""
        dpl_sein_waterm_rows = [
            {
                "id": r.watermark_tick_id,
                "stage": r.data_pipeline_sein_stage,
                "skew_ratio": r.skew_ratio_sein,
                "score": r.compute_watermark_tick_score_sein(),
            }
            for r in self._dpl_sein_waterm_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "search_indexer", "entity": "WatermarkTick", "rows": dpl_sein_waterm_rows}, indent=2)

@dataclass
class DataPipelineSearchIndexerSchemaMapperRecord:
    """Full-Text Search Indexer record for SchemaMapper in Data Pipeline (DPL)."""
    schema_mapper_id: str
    data_pipeline_sein_stage: str = "COMMITTED"
    throughput_sein: float = 23.4
    dpl_sein_schema_tags: List[str] = field(default_factory=lambda: ["DPL", "sein", "schema_mapper"])
    dpl_sein_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_mapper_score_sein(self, weight: float = 1.29) -> float:
        """Evaluate sein weighted throughput score for SchemaMapper."""
        dpl_sein_schema_raw = (self.throughput_sein * weight) + 1.4
        dpl_sein_schema_clamped = max(22.0, min(175.0, dpl_sein_schema_raw))
        return round(dpl_sein_schema_clamped, 4)

    def validate_schema_mapper_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SchemaMapper search_indexer invariants and throughput bounds [22.0, 175.0]."""
        dpl_sein_schema_issues: List[str] = []
        if not self.schema_mapper_id:
            dpl_sein_schema_issues.append("DPL-sein-04: missing schema_mapper_id")
        if self.throughput_sein < 22.0 or self.throughput_sein > 175.0:
            dpl_sein_schema_issues.append(f"DPL-sein-04: throughput={self.throughput_sein} outside [22.0, 175.0]")
        if self.data_pipeline_sein_stage not in DPL_SEARCH_INDEXER_STATES:
            dpl_sein_schema_issues.append(f"DPL-sein-04: invalid stage {self.data_pipeline_sein_stage}")
        return len(dpl_sein_schema_issues) == 0, dpl_sein_schema_issues


class DataPipelineSearchIndexerSchemaMapperProcessor:
    """Full-Text Search Indexer processor for SchemaMapper within Data Pipeline (DPL)."""

    DPL_SCHEMA_MAPPER_LIMIT = 175
    DPL_SCHEMA_MAPPER_FACTOR = 1.29

    def __init__(self):
        self._dpl_sein_schema_registry: Dict[str, DataPipelineSearchIndexerSchemaMapperRecord] = {}
        self._dpl_sein_schema_audit: List[str] = []

    def upsert_schema_mapper_sein(self, rec_id: str, value: float, stage: str = "COMMITTED") -> DataPipelineSearchIndexerSchemaMapperRecord:
        """Create or update SchemaMapper record with throughput in search_indexer."""
        dpl_sein_schema_rec = DataPipelineSearchIndexerSchemaMapperRecord(
            schema_mapper_id=rec_id,
            data_pipeline_sein_stage=stage,
            throughput_sein=float(value),
        )
        self._dpl_sein_schema_registry[rec_id] = dpl_sein_schema_rec
        self._dpl_sein_schema_audit.append(f"DPL:sein:SchemaMapper:{rec_id}={value:.2f}")
        return dpl_sein_schema_rec

    def audit_schema_mapper_drift(self, dpl_sein_schema_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SchemaMapper threshold drift and integrity digest."""
        dpl_sein_schema_breaches = [x for x in dpl_sein_schema_obs if x < 22.0 or x > 175.0]
        dpl_sein_schema_digest_src = f"DPL:sein:SchemaMapper:{len(dpl_sein_schema_obs)}:{len(dpl_sein_schema_breaches)}"
        dpl_sein_schema_digest = hashlib.sha256(dpl_sein_schema_digest_src.encode("utf-8")).hexdigest()[:16]
        dpl_sein_schema_ratio = round(len(dpl_sein_schema_breaches) / float(len(dpl_sein_schema_obs)), 4) if dpl_sein_schema_obs else 0.0
        return {
            "entity": "SchemaMapper",
            "total": len(dpl_sein_schema_obs),
            "breaches": len(dpl_sein_schema_breaches),
            "breach_ratio": dpl_sein_schema_ratio,
            "digest": dpl_sein_schema_digest,
        }

    def filter_schema_mapper_above_sein(self, min_throughput: float = 32.5) -> List[DataPipelineSearchIndexerSchemaMapperRecord]:
        """Return SchemaMapper records in search_indexer where throughput_sein >= threshold."""
        return [r for r in self._dpl_sein_schema_registry.values() if r.throughput_sein >= min_throughput]

    def export_schema_mapper_snapshot_sein(self) -> str:
        """Serialize SchemaMapper search_indexer registry state as JSON snapshot."""
        dpl_sein_schema_rows = [
            {
                "id": r.schema_mapper_id,
                "stage": r.data_pipeline_sein_stage,
                "throughput": r.throughput_sein,
                "score": r.compute_schema_mapper_score_sein(),
            }
            for r in self._dpl_sein_schema_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "search_indexer", "entity": "SchemaMapper", "rows": dpl_sein_schema_rows}, indent=2)

@dataclass
class DataPipelineSearchIndexerSinkCommitRecord:
    """Full-Text Search Indexer record for SinkCommit in Data Pipeline (DPL)."""
    sink_commit_id: str
    data_pipeline_sein_stage: str = "INGESTED"
    batch_rows_sein: float = 11.2
    dpl_sein_sink_c_tags: List[str] = field(default_factory=lambda: ["DPL", "sein", "sink_commit"])
    dpl_sein_sink_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sink_commit_score_sein(self, weight: float = 1.46) -> float:
        """Evaluate sein weighted batch_rows score for SinkCommit."""
        dpl_sein_sink_c_raw = (self.batch_rows_sein * weight) + 3.2
        dpl_sein_sink_c_clamped = max(8.0, min(54.0, dpl_sein_sink_c_raw))
        return round(dpl_sein_sink_c_clamped, 4)

    def validate_sink_commit_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify SinkCommit search_indexer invariants and batch_rows bounds [8.0, 54.0]."""
        dpl_sein_sink_c_issues: List[str] = []
        if not self.sink_commit_id:
            dpl_sein_sink_c_issues.append("DPL-sein-05: missing sink_commit_id")
        if self.batch_rows_sein < 8.0 or self.batch_rows_sein > 54.0:
            dpl_sein_sink_c_issues.append(f"DPL-sein-05: batch_rows={self.batch_rows_sein} outside [8.0, 54.0]")
        if self.data_pipeline_sein_stage not in DPL_SEARCH_INDEXER_STATES:
            dpl_sein_sink_c_issues.append(f"DPL-sein-05: invalid stage {self.data_pipeline_sein_stage}")
        return len(dpl_sein_sink_c_issues) == 0, dpl_sein_sink_c_issues


class DataPipelineSearchIndexerSinkCommitProcessor:
    """Full-Text Search Indexer processor for SinkCommit within Data Pipeline (DPL)."""

    DPL_SINK_COMMIT_LIMIT = 54
    DPL_SINK_COMMIT_FACTOR = 1.46

    def __init__(self):
        self._dpl_sein_sink_c_registry: Dict[str, DataPipelineSearchIndexerSinkCommitRecord] = {}
        self._dpl_sein_sink_c_audit: List[str] = []

    def upsert_sink_commit_sein(self, rec_id: str, value: float, stage: str = "INGESTED") -> DataPipelineSearchIndexerSinkCommitRecord:
        """Create or update SinkCommit record with batch_rows in search_indexer."""
        dpl_sein_sink_c_rec = DataPipelineSearchIndexerSinkCommitRecord(
            sink_commit_id=rec_id,
            data_pipeline_sein_stage=stage,
            batch_rows_sein=float(value),
        )
        self._dpl_sein_sink_c_registry[rec_id] = dpl_sein_sink_c_rec
        self._dpl_sein_sink_c_audit.append(f"DPL:sein:SinkCommit:{rec_id}={value:.2f}")
        return dpl_sein_sink_c_rec

    def entropy_sink_commit_buckets(self, dpl_sein_sink_c_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for SinkCommit."""
        if not dpl_sein_sink_c_points:
            return {"entity": "SinkCommit", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        dpl_sein_sink_c_lo, dpl_sein_sink_c_hi = min(dpl_sein_sink_c_points), max(dpl_sein_sink_c_points)
        dpl_sein_sink_c_span = (dpl_sein_sink_c_hi - dpl_sein_sink_c_lo) or 1.0
        dpl_sein_sink_c_hist = [0] * bins
        for dpl_sein_sink_c_p in dpl_sein_sink_c_points:
            dpl_sein_sink_c_bi = min(bins - 1, int(((dpl_sein_sink_c_p - dpl_sein_sink_c_lo) / dpl_sein_sink_c_span) * bins))
            dpl_sein_sink_c_hist[dpl_sein_sink_c_bi] += 1
        dpl_sein_sink_c_tot = float(len(dpl_sein_sink_c_points))
        dpl_sein_sink_c_ent = -sum((c / dpl_sein_sink_c_tot) * math.log2(c / dpl_sein_sink_c_tot) for c in dpl_sein_sink_c_hist if c > 0)
        return {
            "entity": "SinkCommit",
            "bins": dpl_sein_sink_c_hist,
            "entropy": round(dpl_sein_sink_c_ent, 4),
        }

    def filter_sink_commit_above_sein(self, min_batch_rows: float = 22.0) -> List[DataPipelineSearchIndexerSinkCommitRecord]:
        """Return SinkCommit records in search_indexer where batch_rows_sein >= threshold."""
        return [r for r in self._dpl_sein_sink_c_registry.values() if r.batch_rows_sein >= min_batch_rows]

    def export_sink_commit_snapshot_sein(self) -> str:
        """Serialize SinkCommit search_indexer registry state as JSON snapshot."""
        dpl_sein_sink_c_rows = [
            {
                "id": r.sink_commit_id,
                "stage": r.data_pipeline_sein_stage,
                "batch_rows": r.batch_rows_sein,
                "score": r.compute_sink_commit_score_sein(),
            }
            for r in self._dpl_sein_sink_c_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "search_indexer", "entity": "SinkCommit", "rows": dpl_sein_sink_c_rows}, indent=2)

@dataclass
class DataPipelineSearchIndexerBackpressureRecord:
    """Full-Text Search Indexer record for Backpressure in Data Pipeline (DPL)."""
    backpressure_id: str
    data_pipeline_sein_stage: str = "TRANSFORMED"
    lag_seconds_sein: float = 19.3
    dpl_sein_backpr_tags: List[str] = field(default_factory=lambda: ["DPL", "sein", "backpressure"])
    dpl_sein_backpr_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_backpressure_score_sein(self, weight: float = 1.63) -> float:
        """Evaluate sein weighted lag_seconds score for Backpressure."""
        dpl_sein_backpr_raw = (self.lag_seconds_sein * weight) + 0.3
        dpl_sein_backpr_clamped = max(19.0, min(83.0, dpl_sein_backpr_raw))
        return round(dpl_sein_backpr_clamped, 4)

    def validate_backpressure_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify Backpressure search_indexer invariants and lag_seconds bounds [19.0, 83.0]."""
        dpl_sein_backpr_issues: List[str] = []
        if not self.backpressure_id:
            dpl_sein_backpr_issues.append("DPL-sein-06: missing backpressure_id")
        if self.lag_seconds_sein < 19.0 or self.lag_seconds_sein > 83.0:
            dpl_sein_backpr_issues.append(f"DPL-sein-06: lag_seconds={self.lag_seconds_sein} outside [19.0, 83.0]")
        if self.data_pipeline_sein_stage not in DPL_SEARCH_INDEXER_STATES:
            dpl_sein_backpr_issues.append(f"DPL-sein-06: invalid stage {self.data_pipeline_sein_stage}")
        return len(dpl_sein_backpr_issues) == 0, dpl_sein_backpr_issues


class DataPipelineSearchIndexerBackpressureProcessor:
    """Full-Text Search Indexer processor for Backpressure within Data Pipeline (DPL)."""

    DPL_BACKPRESSURE_LIMIT = 83
    DPL_BACKPRESSURE_FACTOR = 1.63

    def __init__(self):
        self._dpl_sein_backpr_registry: Dict[str, DataPipelineSearchIndexerBackpressureRecord] = {}
        self._dpl_sein_backpr_audit: List[str] = []

    def upsert_backpressure_sein(self, rec_id: str, value: float, stage: str = "TRANSFORMED") -> DataPipelineSearchIndexerBackpressureRecord:
        """Create or update Backpressure record with lag_seconds in search_indexer."""
        dpl_sein_backpr_rec = DataPipelineSearchIndexerBackpressureRecord(
            backpressure_id=rec_id,
            data_pipeline_sein_stage=stage,
            lag_seconds_sein=float(value),
        )
        self._dpl_sein_backpr_registry[rec_id] = dpl_sein_backpr_rec
        self._dpl_sein_backpr_audit.append(f"DPL:sein:Backpressure:{rec_id}={value:.2f}")
        return dpl_sein_backpr_rec

    def evaluate_backpressure_cohort(self, dpl_sein_backpr_samples: List[float]) -> Dict[str, Any]:
        """Compute Backpressure cohort dispersion and z-score outlier count."""
        if not dpl_sein_backpr_samples:
            return {"entity": "Backpressure", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        dpl_sein_backpr_scaled = [round((v * self.DPL_BACKPRESSURE_FACTOR) + 0.3, 4) for v in dpl_sein_backpr_samples]
        dpl_sein_backpr_n = len(dpl_sein_backpr_scaled)
        dpl_sein_backpr_mean = sum(dpl_sein_backpr_scaled) / float(dpl_sein_backpr_n)
        dpl_sein_backpr_var = sum((x - dpl_sein_backpr_mean) ** 2 for x in dpl_sein_backpr_scaled) / float(dpl_sein_backpr_n)
        dpl_sein_backpr_std = math.sqrt(dpl_sein_backpr_var) or 1e-6
        dpl_sein_backpr_outliers = sum(1 for x in dpl_sein_backpr_scaled if abs(x - dpl_sein_backpr_mean) > 2.0 * dpl_sein_backpr_std)
        return {
            "entity": "Backpressure",
            "metric": "lag_seconds",
            "count": dpl_sein_backpr_n,
            "mean": round(dpl_sein_backpr_mean, 4),
            "std_dev": round(dpl_sein_backpr_std, 4),
            "outliers": dpl_sein_backpr_outliers,
        }

    def filter_backpressure_above_sein(self, min_lag_seconds: float = 36.5) -> List[DataPipelineSearchIndexerBackpressureRecord]:
        """Return Backpressure records in search_indexer where lag_seconds_sein >= threshold."""
        return [r for r in self._dpl_sein_backpr_registry.values() if r.lag_seconds_sein >= min_lag_seconds]

    def export_backpressure_snapshot_sein(self) -> str:
        """Serialize Backpressure search_indexer registry state as JSON snapshot."""
        dpl_sein_backpr_rows = [
            {
                "id": r.backpressure_id,
                "stage": r.data_pipeline_sein_stage,
                "lag_seconds": r.lag_seconds_sein,
                "score": r.compute_backpressure_score_sein(),
            }
            for r in self._dpl_sein_backpr_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "search_indexer", "entity": "Backpressure", "rows": dpl_sein_backpr_rows}, indent=2)
