"""Enterprise LMS Data Pipeline: Analytical Report Aggregator.

Domain Code: DPL | Module: data_pipeline.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for EtlStage, StreamPartition, and WatermarkTick.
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

DPL_REPORT_AGGREGATOR_VERSION = "2.6.5"
DPL_REPORT_AGGREGATOR_SEED = 425
DPL_REPORT_AGGREGATOR_STATES = ('INGESTED', 'TRANSFORMED', 'PARTITIONED', 'COMMITTED')
DPL_REPORT_AGGREGATOR_METRICS = ('batch_rows', 'lag_seconds', 'skew_ratio', 'throughput')


@dataclass
class DataPipelineReportAggregatorDescriptor:
    """Typed descriptor for Data Pipeline EtlStage (DPL)."""
    data_pipeline_uid: str = field(default_factory=lambda: f"DPL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "EtlStage"
    lifecycle_state: str = "INGESTED"
    batch_rows: float = 0.5
    lag_seconds: float = 1.25
    skew_ratio: float = 75.0
    throughput: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["data_pipeline", "dpl", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dpl(self) -> str:
        """Generate deterministic SHA-256 signature for EtlStage."""
        raw_str = f"{self.data_pipeline_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.batch_rows:.4f}|dpl_report_aggregator_425"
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

class DataPipelineReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Data Pipeline (DPL)."""

    def __init__(self, capacity: int = 125):
        self.capacity = capacity
        self._data_pipeline_report_aggregator_items: Dict[str, DataPipelineReportAggregatorDescriptor] = {}
        self._data_pipeline_report_aggregator_events: List[str] = []

    def register_etl_stage_dpl(self, item: DataPipelineReportAggregatorDescriptor) -> DataPipelineReportAggregatorDescriptor:
        """Register EtlStage descriptor inside Data Pipeline report_aggregator."""
        uid = item.data_pipeline_uid
        self._data_pipeline_report_aggregator_items[uid] = item
        self._data_pipeline_report_aggregator_events.append(f"DPL:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_stream_partition_dpl(self) -> Dict[str, Any]:
        """Summarize batch_rows and lag_seconds across registered StreamPartition records."""
        items = list(self._data_pipeline_report_aggregator_items.values())
        if not items:
            return {"domain": "data_pipeline", "archetype": "report_aggregator", "count": 0, "batch_rows_avg": 0.0}
        avg_m0 = sum(getattr(it, "batch_rows", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "lag_seconds", 0.0) for it in items) / len(items)
        return {
            "domain": "data_pipeline",
            "archetype": "report_aggregator",
            "count": len(items),
            "batch_rows_avg": round(avg_m0, 4),
            "lag_seconds_avg": round(avg_m1, 4),
        }

@dataclass
class DataPipelineReportAggregatorEtlStageRecord:
    """Analytical Report Aggregator record for EtlStage in Data Pipeline (DPL)."""
    etl_stage_id: str
    data_pipeline_reag_stage: str = "INGESTED"
    batch_rows_reag: float = 1.6
    dpl_reag_etl_st_tags: List[str] = field(default_factory=lambda: ["DPL", "reag", "etl_stage"])
    dpl_reag_etl_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_etl_stage_score_reag(self, weight: float = 1.0) -> float:
        """Evaluate reag weighted batch_rows score for EtlStage."""
        dpl_reag_etl_st_raw = (self.batch_rows_reag * weight) + 0.6
        dpl_reag_etl_st_clamped = max(1.0, min(175.0, dpl_reag_etl_st_raw))
        return round(dpl_reag_etl_st_clamped, 4)

    def validate_etl_stage_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify EtlStage report_aggregator invariants and batch_rows bounds [1.0, 175.0]."""
        dpl_reag_etl_st_issues: List[str] = []
        if not self.etl_stage_id:
            dpl_reag_etl_st_issues.append("DPL-reag-01: missing etl_stage_id")
        if self.batch_rows_reag < 1.0 or self.batch_rows_reag > 175.0:
            dpl_reag_etl_st_issues.append(f"DPL-reag-01: batch_rows={self.batch_rows_reag} outside [1.0, 175.0]")
        if self.data_pipeline_reag_stage not in DPL_REPORT_AGGREGATOR_STATES:
            dpl_reag_etl_st_issues.append(f"DPL-reag-01: invalid stage {self.data_pipeline_reag_stage}")
        return len(dpl_reag_etl_st_issues) == 0, dpl_reag_etl_st_issues


class DataPipelineReportAggregatorEtlStageProcessor:
    """Analytical Report Aggregator processor for EtlStage within Data Pipeline (DPL)."""

    DPL_ETL_STAGE_LIMIT = 175
    DPL_ETL_STAGE_FACTOR = 1.0

    def __init__(self):
        self._dpl_reag_etl_st_registry: Dict[str, DataPipelineReportAggregatorEtlStageRecord] = {}
        self._dpl_reag_etl_st_audit: List[str] = []

    def upsert_etl_stage_reag(self, rec_id: str, value: float, stage: str = "INGESTED") -> DataPipelineReportAggregatorEtlStageRecord:
        """Create or update EtlStage record with batch_rows in report_aggregator."""
        dpl_reag_etl_st_rec = DataPipelineReportAggregatorEtlStageRecord(
            etl_stage_id=rec_id,
            data_pipeline_reag_stage=stage,
            batch_rows_reag=float(value),
        )
        self._dpl_reag_etl_st_registry[rec_id] = dpl_reag_etl_st_rec
        self._dpl_reag_etl_st_audit.append(f"DPL:reag:EtlStage:{rec_id}={value:.2f}")
        return dpl_reag_etl_st_rec

    def smooth_etl_stage_series(self, dpl_reag_etl_st_series: List[float], alpha: float = 0.2) -> Dict[str, Any]:
        """Apply exponential smoothing over EtlStage batch_rows time series."""
        if not dpl_reag_etl_st_series:
            return {"entity": "EtlStage", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        dpl_reag_etl_st_ema = dpl_reag_etl_st_series[0] * self.DPL_ETL_STAGE_FACTOR
        dpl_reag_etl_st_prev = dpl_reag_etl_st_ema
        for dpl_reag_etl_st_pt in dpl_reag_etl_st_series[1:]:
            dpl_reag_etl_st_prev = dpl_reag_etl_st_ema
            dpl_reag_etl_st_adj = (dpl_reag_etl_st_pt * self.DPL_ETL_STAGE_FACTOR) + 0.6
            dpl_reag_etl_st_ema = (alpha * dpl_reag_etl_st_adj) + ((1.0 - alpha) * dpl_reag_etl_st_ema)
        return {
            "entity": "EtlStage",
            "metric": "batch_rows",
            "ema": round(dpl_reag_etl_st_ema, 4),
            "slope": round(dpl_reag_etl_st_ema - dpl_reag_etl_st_prev, 4),
        }

    def filter_etl_stage_above_reag(self, min_batch_rows: float = 1.0) -> List[DataPipelineReportAggregatorEtlStageRecord]:
        """Return EtlStage records in report_aggregator where batch_rows_reag >= threshold."""
        return [r for r in self._dpl_reag_etl_st_registry.values() if r.batch_rows_reag >= min_batch_rows]

    def export_etl_stage_snapshot_reag(self) -> str:
        """Serialize EtlStage report_aggregator registry state as JSON snapshot."""
        dpl_reag_etl_st_rows = [
            {
                "id": r.etl_stage_id,
                "stage": r.data_pipeline_reag_stage,
                "batch_rows": r.batch_rows_reag,
                "score": r.compute_etl_stage_score_reag(),
            }
            for r in self._dpl_reag_etl_st_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "report_aggregator", "entity": "EtlStage", "rows": dpl_reag_etl_st_rows}, indent=2)

@dataclass
class DataPipelineReportAggregatorStreamPartitionRecord:
    """Analytical Report Aggregator record for StreamPartition in Data Pipeline (DPL)."""
    stream_partition_id: str
    data_pipeline_reag_stage: str = "TRANSFORMED"
    lag_seconds_reag: float = 12.8
    dpl_reag_stream_tags: List[str] = field(default_factory=lambda: ["DPL", "reag", "stream_partition"])
    dpl_reag_stream_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stream_partition_score_reag(self, weight: float = 1.17) -> float:
        """Evaluate reag weighted lag_seconds score for StreamPartition."""
        dpl_reag_stream_raw = (self.lag_seconds_reag * weight) + 0.8
        dpl_reag_stream_clamped = max(12.0, min(54.0, dpl_reag_stream_raw))
        return round(dpl_reag_stream_clamped, 4)

    def validate_stream_partition_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify StreamPartition report_aggregator invariants and lag_seconds bounds [12.0, 54.0]."""
        dpl_reag_stream_issues: List[str] = []
        if not self.stream_partition_id:
            dpl_reag_stream_issues.append("DPL-reag-02: missing stream_partition_id")
        if self.lag_seconds_reag < 12.0 or self.lag_seconds_reag > 54.0:
            dpl_reag_stream_issues.append(f"DPL-reag-02: lag_seconds={self.lag_seconds_reag} outside [12.0, 54.0]")
        if self.data_pipeline_reag_stage not in DPL_REPORT_AGGREGATOR_STATES:
            dpl_reag_stream_issues.append(f"DPL-reag-02: invalid stage {self.data_pipeline_reag_stage}")
        return len(dpl_reag_stream_issues) == 0, dpl_reag_stream_issues


class DataPipelineReportAggregatorStreamPartitionProcessor:
    """Analytical Report Aggregator processor for StreamPartition within Data Pipeline (DPL)."""

    DPL_STREAM_PARTITION_LIMIT = 54
    DPL_STREAM_PARTITION_FACTOR = 1.17

    def __init__(self):
        self._dpl_reag_stream_registry: Dict[str, DataPipelineReportAggregatorStreamPartitionRecord] = {}
        self._dpl_reag_stream_audit: List[str] = []

    def upsert_stream_partition_reag(self, rec_id: str, value: float, stage: str = "TRANSFORMED") -> DataPipelineReportAggregatorStreamPartitionRecord:
        """Create or update StreamPartition record with lag_seconds in report_aggregator."""
        dpl_reag_stream_rec = DataPipelineReportAggregatorStreamPartitionRecord(
            stream_partition_id=rec_id,
            data_pipeline_reag_stage=stage,
            lag_seconds_reag=float(value),
        )
        self._dpl_reag_stream_registry[rec_id] = dpl_reag_stream_rec
        self._dpl_reag_stream_audit.append(f"DPL:reag:StreamPartition:{rec_id}={value:.2f}")
        return dpl_reag_stream_rec

    def quantiles_stream_partition_band(self, dpl_reag_stream_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StreamPartition lag_seconds."""
        if not dpl_reag_stream_values:
            return {"entity": "StreamPartition", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dpl_reag_stream_sorted = sorted(round(v * self.DPL_STREAM_PARTITION_FACTOR + 0.8, 4) for v in dpl_reag_stream_values)
        dpl_reag_stream_k = len(dpl_reag_stream_sorted) - 1
        dpl_reag_stream_p25 = dpl_reag_stream_sorted[int(0.25 * dpl_reag_stream_k)]
        dpl_reag_stream_p50 = dpl_reag_stream_sorted[int(0.50 * dpl_reag_stream_k)]
        dpl_reag_stream_p90 = dpl_reag_stream_sorted[int(0.90 * dpl_reag_stream_k)]
        return {
            "entity": "StreamPartition",
            "metric": "lag_seconds",
            "p25": dpl_reag_stream_p25,
            "p50": dpl_reag_stream_p50,
            "p90": dpl_reag_stream_p90,
        }

    def filter_stream_partition_above_reag(self, min_lag_seconds: float = 15.5) -> List[DataPipelineReportAggregatorStreamPartitionRecord]:
        """Return StreamPartition records in report_aggregator where lag_seconds_reag >= threshold."""
        return [r for r in self._dpl_reag_stream_registry.values() if r.lag_seconds_reag >= min_lag_seconds]

    def export_stream_partition_snapshot_reag(self) -> str:
        """Serialize StreamPartition report_aggregator registry state as JSON snapshot."""
        dpl_reag_stream_rows = [
            {
                "id": r.stream_partition_id,
                "stage": r.data_pipeline_reag_stage,
                "lag_seconds": r.lag_seconds_reag,
                "score": r.compute_stream_partition_score_reag(),
            }
            for r in self._dpl_reag_stream_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "report_aggregator", "entity": "StreamPartition", "rows": dpl_reag_stream_rows}, indent=2)

@dataclass
class DataPipelineReportAggregatorWatermarkTickRecord:
    """Analytical Report Aggregator record for WatermarkTick in Data Pipeline (DPL)."""
    watermark_tick_id: str
    data_pipeline_reag_stage: str = "PARTITIONED"
    skew_ratio_reag: float = 24.0
    dpl_reag_waterm_tags: List[str] = field(default_factory=lambda: ["DPL", "reag", "watermark_tick"])
    dpl_reag_waterm_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_watermark_tick_score_reag(self, weight: float = 1.34) -> float:
        """Evaluate reag weighted skew_ratio score for WatermarkTick."""
        dpl_reag_waterm_raw = (self.skew_ratio_reag * weight) + 1.0
        dpl_reag_waterm_clamped = max(23.0, min(83.0, dpl_reag_waterm_raw))
        return round(dpl_reag_waterm_clamped, 4)

    def validate_watermark_tick_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify WatermarkTick report_aggregator invariants and skew_ratio bounds [23.0, 83.0]."""
        dpl_reag_waterm_issues: List[str] = []
        if not self.watermark_tick_id:
            dpl_reag_waterm_issues.append("DPL-reag-03: missing watermark_tick_id")
        if self.skew_ratio_reag < 23.0 or self.skew_ratio_reag > 83.0:
            dpl_reag_waterm_issues.append(f"DPL-reag-03: skew_ratio={self.skew_ratio_reag} outside [23.0, 83.0]")
        if self.data_pipeline_reag_stage not in DPL_REPORT_AGGREGATOR_STATES:
            dpl_reag_waterm_issues.append(f"DPL-reag-03: invalid stage {self.data_pipeline_reag_stage}")
        return len(dpl_reag_waterm_issues) == 0, dpl_reag_waterm_issues


class DataPipelineReportAggregatorWatermarkTickProcessor:
    """Analytical Report Aggregator processor for WatermarkTick within Data Pipeline (DPL)."""

    DPL_WATERMARK_TICK_LIMIT = 83
    DPL_WATERMARK_TICK_FACTOR = 1.34

    def __init__(self):
        self._dpl_reag_waterm_registry: Dict[str, DataPipelineReportAggregatorWatermarkTickRecord] = {}
        self._dpl_reag_waterm_audit: List[str] = []

    def upsert_watermark_tick_reag(self, rec_id: str, value: float, stage: str = "PARTITIONED") -> DataPipelineReportAggregatorWatermarkTickRecord:
        """Create or update WatermarkTick record with skew_ratio in report_aggregator."""
        dpl_reag_waterm_rec = DataPipelineReportAggregatorWatermarkTickRecord(
            watermark_tick_id=rec_id,
            data_pipeline_reag_stage=stage,
            skew_ratio_reag=float(value),
        )
        self._dpl_reag_waterm_registry[rec_id] = dpl_reag_waterm_rec
        self._dpl_reag_waterm_audit.append(f"DPL:reag:WatermarkTick:{rec_id}={value:.2f}")
        return dpl_reag_waterm_rec

    def audit_watermark_tick_drift(self, dpl_reag_waterm_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WatermarkTick threshold drift and integrity digest."""
        dpl_reag_waterm_breaches = [x for x in dpl_reag_waterm_obs if x < 23.0 or x > 83.0]
        dpl_reag_waterm_digest_src = f"DPL:reag:WatermarkTick:{len(dpl_reag_waterm_obs)}:{len(dpl_reag_waterm_breaches)}"
        dpl_reag_waterm_digest = hashlib.sha256(dpl_reag_waterm_digest_src.encode("utf-8")).hexdigest()[:16]
        dpl_reag_waterm_ratio = round(len(dpl_reag_waterm_breaches) / float(len(dpl_reag_waterm_obs)), 4) if dpl_reag_waterm_obs else 0.0
        return {
            "entity": "WatermarkTick",
            "total": len(dpl_reag_waterm_obs),
            "breaches": len(dpl_reag_waterm_breaches),
            "breach_ratio": dpl_reag_waterm_ratio,
            "digest": dpl_reag_waterm_digest,
        }

    def filter_watermark_tick_above_reag(self, min_skew_ratio: float = 30.0) -> List[DataPipelineReportAggregatorWatermarkTickRecord]:
        """Return WatermarkTick records in report_aggregator where skew_ratio_reag >= threshold."""
        return [r for r in self._dpl_reag_waterm_registry.values() if r.skew_ratio_reag >= min_skew_ratio]

    def export_watermark_tick_snapshot_reag(self) -> str:
        """Serialize WatermarkTick report_aggregator registry state as JSON snapshot."""
        dpl_reag_waterm_rows = [
            {
                "id": r.watermark_tick_id,
                "stage": r.data_pipeline_reag_stage,
                "skew_ratio": r.skew_ratio_reag,
                "score": r.compute_watermark_tick_score_reag(),
            }
            for r in self._dpl_reag_waterm_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "report_aggregator", "entity": "WatermarkTick", "rows": dpl_reag_waterm_rows}, indent=2)

@dataclass
class DataPipelineReportAggregatorSchemaMapperRecord:
    """Analytical Report Aggregator record for SchemaMapper in Data Pipeline (DPL)."""
    schema_mapper_id: str
    data_pipeline_reag_stage: str = "COMMITTED"
    throughput_reag: float = 10.2
    dpl_reag_schema_tags: List[str] = field(default_factory=lambda: ["DPL", "reag", "schema_mapper"])
    dpl_reag_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_mapper_score_reag(self, weight: float = 1.51) -> float:
        """Evaluate reag weighted throughput score for SchemaMapper."""
        dpl_reag_schema_raw = (self.throughput_reag * weight) + 1.2
        dpl_reag_schema_clamped = max(9.0, min(112.0, dpl_reag_schema_raw))
        return round(dpl_reag_schema_clamped, 4)

    def validate_schema_mapper_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SchemaMapper report_aggregator invariants and throughput bounds [9.0, 112.0]."""
        dpl_reag_schema_issues: List[str] = []
        if not self.schema_mapper_id:
            dpl_reag_schema_issues.append("DPL-reag-04: missing schema_mapper_id")
        if self.throughput_reag < 9.0 or self.throughput_reag > 112.0:
            dpl_reag_schema_issues.append(f"DPL-reag-04: throughput={self.throughput_reag} outside [9.0, 112.0]")
        if self.data_pipeline_reag_stage not in DPL_REPORT_AGGREGATOR_STATES:
            dpl_reag_schema_issues.append(f"DPL-reag-04: invalid stage {self.data_pipeline_reag_stage}")
        return len(dpl_reag_schema_issues) == 0, dpl_reag_schema_issues


class DataPipelineReportAggregatorSchemaMapperProcessor:
    """Analytical Report Aggregator processor for SchemaMapper within Data Pipeline (DPL)."""

    DPL_SCHEMA_MAPPER_LIMIT = 112
    DPL_SCHEMA_MAPPER_FACTOR = 1.51

    def __init__(self):
        self._dpl_reag_schema_registry: Dict[str, DataPipelineReportAggregatorSchemaMapperRecord] = {}
        self._dpl_reag_schema_audit: List[str] = []

    def upsert_schema_mapper_reag(self, rec_id: str, value: float, stage: str = "COMMITTED") -> DataPipelineReportAggregatorSchemaMapperRecord:
        """Create or update SchemaMapper record with throughput in report_aggregator."""
        dpl_reag_schema_rec = DataPipelineReportAggregatorSchemaMapperRecord(
            schema_mapper_id=rec_id,
            data_pipeline_reag_stage=stage,
            throughput_reag=float(value),
        )
        self._dpl_reag_schema_registry[rec_id] = dpl_reag_schema_rec
        self._dpl_reag_schema_audit.append(f"DPL:reag:SchemaMapper:{rec_id}={value:.2f}")
        return dpl_reag_schema_rec

    def entropy_schema_mapper_buckets(self, dpl_reag_schema_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SchemaMapper."""
        if not dpl_reag_schema_points:
            return {"entity": "SchemaMapper", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        dpl_reag_schema_lo, dpl_reag_schema_hi = min(dpl_reag_schema_points), max(dpl_reag_schema_points)
        dpl_reag_schema_span = (dpl_reag_schema_hi - dpl_reag_schema_lo) or 1.0
        dpl_reag_schema_hist = [0] * bins
        for dpl_reag_schema_p in dpl_reag_schema_points:
            dpl_reag_schema_bi = min(bins - 1, int(((dpl_reag_schema_p - dpl_reag_schema_lo) / dpl_reag_schema_span) * bins))
            dpl_reag_schema_hist[dpl_reag_schema_bi] += 1
        dpl_reag_schema_tot = float(len(dpl_reag_schema_points))
        dpl_reag_schema_ent = -sum((c / dpl_reag_schema_tot) * math.log2(c / dpl_reag_schema_tot) for c in dpl_reag_schema_hist if c > 0)
        return {
            "entity": "SchemaMapper",
            "bins": dpl_reag_schema_hist,
            "entropy": round(dpl_reag_schema_ent, 4),
        }

    def filter_schema_mapper_above_reag(self, min_throughput: float = 19.5) -> List[DataPipelineReportAggregatorSchemaMapperRecord]:
        """Return SchemaMapper records in report_aggregator where throughput_reag >= threshold."""
        return [r for r in self._dpl_reag_schema_registry.values() if r.throughput_reag >= min_throughput]

    def export_schema_mapper_snapshot_reag(self) -> str:
        """Serialize SchemaMapper report_aggregator registry state as JSON snapshot."""
        dpl_reag_schema_rows = [
            {
                "id": r.schema_mapper_id,
                "stage": r.data_pipeline_reag_stage,
                "throughput": r.throughput_reag,
                "score": r.compute_schema_mapper_score_reag(),
            }
            for r in self._dpl_reag_schema_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "report_aggregator", "entity": "SchemaMapper", "rows": dpl_reag_schema_rows}, indent=2)

@dataclass
class DataPipelineReportAggregatorSinkCommitRecord:
    """Analytical Report Aggregator record for SinkCommit in Data Pipeline (DPL)."""
    sink_commit_id: str
    data_pipeline_reag_stage: str = "INGESTED"
    batch_rows_reag: float = 21.4
    dpl_reag_sink_c_tags: List[str] = field(default_factory=lambda: ["DPL", "reag", "sink_commit"])
    dpl_reag_sink_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sink_commit_score_reag(self, weight: float = 1.68) -> float:
        """Evaluate reag weighted batch_rows score for SinkCommit."""
        dpl_reag_sink_c_raw = (self.batch_rows_reag * weight) + 1.4
        dpl_reag_sink_c_clamped = max(20.0, min(141.0, dpl_reag_sink_c_raw))
        return round(dpl_reag_sink_c_clamped, 4)

    def validate_sink_commit_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify SinkCommit report_aggregator invariants and batch_rows bounds [20.0, 141.0]."""
        dpl_reag_sink_c_issues: List[str] = []
        if not self.sink_commit_id:
            dpl_reag_sink_c_issues.append("DPL-reag-05: missing sink_commit_id")
        if self.batch_rows_reag < 20.0 or self.batch_rows_reag > 141.0:
            dpl_reag_sink_c_issues.append(f"DPL-reag-05: batch_rows={self.batch_rows_reag} outside [20.0, 141.0]")
        if self.data_pipeline_reag_stage not in DPL_REPORT_AGGREGATOR_STATES:
            dpl_reag_sink_c_issues.append(f"DPL-reag-05: invalid stage {self.data_pipeline_reag_stage}")
        return len(dpl_reag_sink_c_issues) == 0, dpl_reag_sink_c_issues


class DataPipelineReportAggregatorSinkCommitProcessor:
    """Analytical Report Aggregator processor for SinkCommit within Data Pipeline (DPL)."""

    DPL_SINK_COMMIT_LIMIT = 141
    DPL_SINK_COMMIT_FACTOR = 1.68

    def __init__(self):
        self._dpl_reag_sink_c_registry: Dict[str, DataPipelineReportAggregatorSinkCommitRecord] = {}
        self._dpl_reag_sink_c_audit: List[str] = []

    def upsert_sink_commit_reag(self, rec_id: str, value: float, stage: str = "INGESTED") -> DataPipelineReportAggregatorSinkCommitRecord:
        """Create or update SinkCommit record with batch_rows in report_aggregator."""
        dpl_reag_sink_c_rec = DataPipelineReportAggregatorSinkCommitRecord(
            sink_commit_id=rec_id,
            data_pipeline_reag_stage=stage,
            batch_rows_reag=float(value),
        )
        self._dpl_reag_sink_c_registry[rec_id] = dpl_reag_sink_c_rec
        self._dpl_reag_sink_c_audit.append(f"DPL:reag:SinkCommit:{rec_id}={value:.2f}")
        return dpl_reag_sink_c_rec

    def evaluate_sink_commit_cohort(self, dpl_reag_sink_c_samples: List[float]) -> Dict[str, Any]:
        """Compute SinkCommit cohort dispersion and z-score outlier count."""
        if not dpl_reag_sink_c_samples:
            return {"entity": "SinkCommit", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        dpl_reag_sink_c_scaled = [round((v * self.DPL_SINK_COMMIT_FACTOR) + 1.4, 4) for v in dpl_reag_sink_c_samples]
        dpl_reag_sink_c_n = len(dpl_reag_sink_c_scaled)
        dpl_reag_sink_c_mean = sum(dpl_reag_sink_c_scaled) / float(dpl_reag_sink_c_n)
        dpl_reag_sink_c_var = sum((x - dpl_reag_sink_c_mean) ** 2 for x in dpl_reag_sink_c_scaled) / float(dpl_reag_sink_c_n)
        dpl_reag_sink_c_std = math.sqrt(dpl_reag_sink_c_var) or 1e-6
        dpl_reag_sink_c_outliers = sum(1 for x in dpl_reag_sink_c_scaled if abs(x - dpl_reag_sink_c_mean) > 2.0 * dpl_reag_sink_c_std)
        return {
            "entity": "SinkCommit",
            "metric": "batch_rows",
            "count": dpl_reag_sink_c_n,
            "mean": round(dpl_reag_sink_c_mean, 4),
            "std_dev": round(dpl_reag_sink_c_std, 4),
            "outliers": dpl_reag_sink_c_outliers,
        }

    def filter_sink_commit_above_reag(self, min_batch_rows: float = 34.0) -> List[DataPipelineReportAggregatorSinkCommitRecord]:
        """Return SinkCommit records in report_aggregator where batch_rows_reag >= threshold."""
        return [r for r in self._dpl_reag_sink_c_registry.values() if r.batch_rows_reag >= min_batch_rows]

    def export_sink_commit_snapshot_reag(self) -> str:
        """Serialize SinkCommit report_aggregator registry state as JSON snapshot."""
        dpl_reag_sink_c_rows = [
            {
                "id": r.sink_commit_id,
                "stage": r.data_pipeline_reag_stage,
                "batch_rows": r.batch_rows_reag,
                "score": r.compute_sink_commit_score_reag(),
            }
            for r in self._dpl_reag_sink_c_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "report_aggregator", "entity": "SinkCommit", "rows": dpl_reag_sink_c_rows}, indent=2)

@dataclass
class DataPipelineReportAggregatorBackpressureRecord:
    """Analytical Report Aggregator record for Backpressure in Data Pipeline (DPL)."""
    backpressure_id: str
    data_pipeline_reag_stage: str = "TRANSFORMED"
    lag_seconds_reag: float = 7.6
    dpl_reag_backpr_tags: List[str] = field(default_factory=lambda: ["DPL", "reag", "backpressure"])
    dpl_reag_backpr_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_backpressure_score_reag(self, weight: float = 1.0) -> float:
        """Evaluate reag weighted lag_seconds score for Backpressure."""
        dpl_reag_backpr_raw = (self.lag_seconds_reag * weight) + 1.6
        dpl_reag_backpr_clamped = max(6.0, min(170.0, dpl_reag_backpr_raw))
        return round(dpl_reag_backpr_clamped, 4)

    def validate_backpressure_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify Backpressure report_aggregator invariants and lag_seconds bounds [6.0, 170.0]."""
        dpl_reag_backpr_issues: List[str] = []
        if not self.backpressure_id:
            dpl_reag_backpr_issues.append("DPL-reag-06: missing backpressure_id")
        if self.lag_seconds_reag < 6.0 or self.lag_seconds_reag > 170.0:
            dpl_reag_backpr_issues.append(f"DPL-reag-06: lag_seconds={self.lag_seconds_reag} outside [6.0, 170.0]")
        if self.data_pipeline_reag_stage not in DPL_REPORT_AGGREGATOR_STATES:
            dpl_reag_backpr_issues.append(f"DPL-reag-06: invalid stage {self.data_pipeline_reag_stage}")
        return len(dpl_reag_backpr_issues) == 0, dpl_reag_backpr_issues


class DataPipelineReportAggregatorBackpressureProcessor:
    """Analytical Report Aggregator processor for Backpressure within Data Pipeline (DPL)."""

    DPL_BACKPRESSURE_LIMIT = 170
    DPL_BACKPRESSURE_FACTOR = 1.0

    def __init__(self):
        self._dpl_reag_backpr_registry: Dict[str, DataPipelineReportAggregatorBackpressureRecord] = {}
        self._dpl_reag_backpr_audit: List[str] = []

    def upsert_backpressure_reag(self, rec_id: str, value: float, stage: str = "TRANSFORMED") -> DataPipelineReportAggregatorBackpressureRecord:
        """Create or update Backpressure record with lag_seconds in report_aggregator."""
        dpl_reag_backpr_rec = DataPipelineReportAggregatorBackpressureRecord(
            backpressure_id=rec_id,
            data_pipeline_reag_stage=stage,
            lag_seconds_reag=float(value),
        )
        self._dpl_reag_backpr_registry[rec_id] = dpl_reag_backpr_rec
        self._dpl_reag_backpr_audit.append(f"DPL:reag:Backpressure:{rec_id}={value:.2f}")
        return dpl_reag_backpr_rec

    def smooth_backpressure_series(self, dpl_reag_backpr_series: List[float], alpha: float = 0.25) -> Dict[str, Any]:
        """Apply exponential smoothing over Backpressure lag_seconds time series."""
        if not dpl_reag_backpr_series:
            return {"entity": "Backpressure", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        dpl_reag_backpr_ema = dpl_reag_backpr_series[0] * self.DPL_BACKPRESSURE_FACTOR
        dpl_reag_backpr_prev = dpl_reag_backpr_ema
        for dpl_reag_backpr_pt in dpl_reag_backpr_series[1:]:
            dpl_reag_backpr_prev = dpl_reag_backpr_ema
            dpl_reag_backpr_adj = (dpl_reag_backpr_pt * self.DPL_BACKPRESSURE_FACTOR) + 1.6
            dpl_reag_backpr_ema = (alpha * dpl_reag_backpr_adj) + ((1.0 - alpha) * dpl_reag_backpr_ema)
        return {
            "entity": "Backpressure",
            "metric": "lag_seconds",
            "ema": round(dpl_reag_backpr_ema, 4),
            "slope": round(dpl_reag_backpr_ema - dpl_reag_backpr_prev, 4),
        }

    def filter_backpressure_above_reag(self, min_lag_seconds: float = 23.5) -> List[DataPipelineReportAggregatorBackpressureRecord]:
        """Return Backpressure records in report_aggregator where lag_seconds_reag >= threshold."""
        return [r for r in self._dpl_reag_backpr_registry.values() if r.lag_seconds_reag >= min_lag_seconds]

    def export_backpressure_snapshot_reag(self) -> str:
        """Serialize Backpressure report_aggregator registry state as JSON snapshot."""
        dpl_reag_backpr_rows = [
            {
                "id": r.backpressure_id,
                "stage": r.data_pipeline_reag_stage,
                "lag_seconds": r.lag_seconds_reag,
                "score": r.compute_backpressure_score_reag(),
            }
            for r in self._dpl_reag_backpr_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "report_aggregator", "entity": "Backpressure", "rows": dpl_reag_backpr_rows}, indent=2)
