"""Enterprise LMS Data Pipeline: REST API Endpoint Controller.

Domain Code: DPL | Module: data_pipeline.rest_controller
Implements request validation, route dispatch, and structured response envelopes for EtlStage, StreamPartition, and WatermarkTick.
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

DPL_REST_CONTROLLER_VERSION = "2.6.6"
DPL_REST_CONTROLLER_SEED = 446
DPL_REST_CONTROLLER_STATES = ('INGESTED', 'TRANSFORMED', 'PARTITIONED', 'COMMITTED')
DPL_REST_CONTROLLER_METRICS = ('batch_rows', 'lag_seconds', 'skew_ratio', 'throughput')


@dataclass
class DataPipelineRestControllerDescriptor:
    """Typed descriptor for Data Pipeline EtlStage (DPL)."""
    data_pipeline_uid: str = field(default_factory=lambda: f"DPL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "EtlStage"
    lifecycle_state: str = "INGESTED"
    batch_rows: float = 0.71
    lag_seconds: float = 2.3
    skew_ratio: float = 96.0
    throughput: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["data_pipeline", "dpl", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dpl(self) -> str:
        """Generate deterministic SHA-256 signature for EtlStage."""
        raw_str = f"{self.data_pipeline_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.batch_rows:.4f}|dpl_rest_controller_446"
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

class DataPipelineRestControllerService:
    """Specialized REST API Endpoint Controller controller for Data Pipeline (DPL)."""

    def __init__(self, capacity: int = 146):
        self.capacity = capacity
        self._data_pipeline_rest_controller_items: Dict[str, DataPipelineRestControllerDescriptor] = {}
        self._data_pipeline_rest_controller_events: List[str] = []

    def register_etl_stage_dpl(self, item: DataPipelineRestControllerDescriptor) -> DataPipelineRestControllerDescriptor:
        """Register EtlStage descriptor inside Data Pipeline rest_controller."""
        uid = item.data_pipeline_uid
        self._data_pipeline_rest_controller_items[uid] = item
        self._data_pipeline_rest_controller_events.append(f"DPL:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_stream_partition_dpl(self) -> Dict[str, Any]:
        """Summarize batch_rows and lag_seconds across registered StreamPartition records."""
        items = list(self._data_pipeline_rest_controller_items.values())
        if not items:
            return {"domain": "data_pipeline", "archetype": "rest_controller", "count": 0, "batch_rows_avg": 0.0}
        avg_m0 = sum(getattr(it, "batch_rows", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "lag_seconds", 0.0) for it in items) / len(items)
        return {
            "domain": "data_pipeline",
            "archetype": "rest_controller",
            "count": len(items),
            "batch_rows_avg": round(avg_m0, 4),
            "lag_seconds_avg": round(avg_m1, 4),
        }

@dataclass
class DataPipelineRestControllerEtlStageRecord:
    """REST API Endpoint Controller record for EtlStage in Data Pipeline (DPL)."""
    etl_stage_id: str
    data_pipeline_reco_stage: str = "INGESTED"
    batch_rows_reco: float = 24.2
    dpl_reco_etl_st_tags: List[str] = field(default_factory=lambda: ["DPL", "reco", "etl_stage"])
    dpl_reco_etl_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_etl_stage_score_reco(self, weight: float = 1.21) -> float:
        """Evaluate reco weighted batch_rows score for EtlStage."""
        dpl_reco_etl_st_raw = (self.batch_rows_reco * weight) + 2.2
        dpl_reco_etl_st_clamped = max(22.0, min(196.0, dpl_reco_etl_st_raw))
        return round(dpl_reco_etl_st_clamped, 4)

    def validate_etl_stage_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify EtlStage rest_controller invariants and batch_rows bounds [22.0, 196.0]."""
        dpl_reco_etl_st_issues: List[str] = []
        if not self.etl_stage_id:
            dpl_reco_etl_st_issues.append("DPL-reco-01: missing etl_stage_id")
        if self.batch_rows_reco < 22.0 or self.batch_rows_reco > 196.0:
            dpl_reco_etl_st_issues.append(f"DPL-reco-01: batch_rows={self.batch_rows_reco} outside [22.0, 196.0]")
        if self.data_pipeline_reco_stage not in DPL_REST_CONTROLLER_STATES:
            dpl_reco_etl_st_issues.append(f"DPL-reco-01: invalid stage {self.data_pipeline_reco_stage}")
        return len(dpl_reco_etl_st_issues) == 0, dpl_reco_etl_st_issues


class DataPipelineRestControllerEtlStageProcessor:
    """REST API Endpoint Controller processor for EtlStage within Data Pipeline (DPL)."""

    DPL_ETL_STAGE_LIMIT = 196
    DPL_ETL_STAGE_FACTOR = 1.21

    def __init__(self):
        self._dpl_reco_etl_st_registry: Dict[str, DataPipelineRestControllerEtlStageRecord] = {}
        self._dpl_reco_etl_st_audit: List[str] = []

    def upsert_etl_stage_reco(self, rec_id: str, value: float, stage: str = "INGESTED") -> DataPipelineRestControllerEtlStageRecord:
        """Create or update EtlStage record with batch_rows in rest_controller."""
        dpl_reco_etl_st_rec = DataPipelineRestControllerEtlStageRecord(
            etl_stage_id=rec_id,
            data_pipeline_reco_stage=stage,
            batch_rows_reco=float(value),
        )
        self._dpl_reco_etl_st_registry[rec_id] = dpl_reco_etl_st_rec
        self._dpl_reco_etl_st_audit.append(f"DPL:reco:EtlStage:{rec_id}={value:.2f}")
        return dpl_reco_etl_st_rec

    def entropy_etl_stage_buckets(self, dpl_reco_etl_st_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for EtlStage."""
        if not dpl_reco_etl_st_points:
            return {"entity": "EtlStage", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        dpl_reco_etl_st_lo, dpl_reco_etl_st_hi = min(dpl_reco_etl_st_points), max(dpl_reco_etl_st_points)
        dpl_reco_etl_st_span = (dpl_reco_etl_st_hi - dpl_reco_etl_st_lo) or 1.0
        dpl_reco_etl_st_hist = [0] * bins
        for dpl_reco_etl_st_p in dpl_reco_etl_st_points:
            dpl_reco_etl_st_bi = min(bins - 1, int(((dpl_reco_etl_st_p - dpl_reco_etl_st_lo) / dpl_reco_etl_st_span) * bins))
            dpl_reco_etl_st_hist[dpl_reco_etl_st_bi] += 1
        dpl_reco_etl_st_tot = float(len(dpl_reco_etl_st_points))
        dpl_reco_etl_st_ent = -sum((c / dpl_reco_etl_st_tot) * math.log2(c / dpl_reco_etl_st_tot) for c in dpl_reco_etl_st_hist if c > 0)
        return {
            "entity": "EtlStage",
            "bins": dpl_reco_etl_st_hist,
            "entropy": round(dpl_reco_etl_st_ent, 4),
        }

    def filter_etl_stage_above_reco(self, min_batch_rows: float = 22.0) -> List[DataPipelineRestControllerEtlStageRecord]:
        """Return EtlStage records in rest_controller where batch_rows_reco >= threshold."""
        return [r for r in self._dpl_reco_etl_st_registry.values() if r.batch_rows_reco >= min_batch_rows]

    def export_etl_stage_snapshot_reco(self) -> str:
        """Serialize EtlStage rest_controller registry state as JSON snapshot."""
        dpl_reco_etl_st_rows = [
            {
                "id": r.etl_stage_id,
                "stage": r.data_pipeline_reco_stage,
                "batch_rows": r.batch_rows_reco,
                "score": r.compute_etl_stage_score_reco(),
            }
            for r in self._dpl_reco_etl_st_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "rest_controller", "entity": "EtlStage", "rows": dpl_reco_etl_st_rows}, indent=2)

@dataclass
class DataPipelineRestControllerStreamPartitionRecord:
    """REST API Endpoint Controller record for StreamPartition in Data Pipeline (DPL)."""
    stream_partition_id: str
    data_pipeline_reco_stage: str = "TRANSFORMED"
    lag_seconds_reco: float = 12.5
    dpl_reco_stream_tags: List[str] = field(default_factory=lambda: ["DPL", "reco", "stream_partition"])
    dpl_reco_stream_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stream_partition_score_reco(self, weight: float = 1.38) -> float:
        """Evaluate reco weighted lag_seconds score for StreamPartition."""
        dpl_reco_stream_raw = (self.lag_seconds_reco * weight) + 4.5
        dpl_reco_stream_clamped = max(8.0, min(75.0, dpl_reco_stream_raw))
        return round(dpl_reco_stream_clamped, 4)

    def validate_stream_partition_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify StreamPartition rest_controller invariants and lag_seconds bounds [8.0, 75.0]."""
        dpl_reco_stream_issues: List[str] = []
        if not self.stream_partition_id:
            dpl_reco_stream_issues.append("DPL-reco-02: missing stream_partition_id")
        if self.lag_seconds_reco < 8.0 or self.lag_seconds_reco > 75.0:
            dpl_reco_stream_issues.append(f"DPL-reco-02: lag_seconds={self.lag_seconds_reco} outside [8.0, 75.0]")
        if self.data_pipeline_reco_stage not in DPL_REST_CONTROLLER_STATES:
            dpl_reco_stream_issues.append(f"DPL-reco-02: invalid stage {self.data_pipeline_reco_stage}")
        return len(dpl_reco_stream_issues) == 0, dpl_reco_stream_issues


class DataPipelineRestControllerStreamPartitionProcessor:
    """REST API Endpoint Controller processor for StreamPartition within Data Pipeline (DPL)."""

    DPL_STREAM_PARTITION_LIMIT = 75
    DPL_STREAM_PARTITION_FACTOR = 1.38

    def __init__(self):
        self._dpl_reco_stream_registry: Dict[str, DataPipelineRestControllerStreamPartitionRecord] = {}
        self._dpl_reco_stream_audit: List[str] = []

    def upsert_stream_partition_reco(self, rec_id: str, value: float, stage: str = "TRANSFORMED") -> DataPipelineRestControllerStreamPartitionRecord:
        """Create or update StreamPartition record with lag_seconds in rest_controller."""
        dpl_reco_stream_rec = DataPipelineRestControllerStreamPartitionRecord(
            stream_partition_id=rec_id,
            data_pipeline_reco_stage=stage,
            lag_seconds_reco=float(value),
        )
        self._dpl_reco_stream_registry[rec_id] = dpl_reco_stream_rec
        self._dpl_reco_stream_audit.append(f"DPL:reco:StreamPartition:{rec_id}={value:.2f}")
        return dpl_reco_stream_rec

    def evaluate_stream_partition_cohort(self, dpl_reco_stream_samples: List[float]) -> Dict[str, Any]:
        """Compute StreamPartition cohort dispersion and z-score outlier count."""
        if not dpl_reco_stream_samples:
            return {"entity": "StreamPartition", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        dpl_reco_stream_scaled = [round((v * self.DPL_STREAM_PARTITION_FACTOR) + 4.5, 4) for v in dpl_reco_stream_samples]
        dpl_reco_stream_n = len(dpl_reco_stream_scaled)
        dpl_reco_stream_mean = sum(dpl_reco_stream_scaled) / float(dpl_reco_stream_n)
        dpl_reco_stream_var = sum((x - dpl_reco_stream_mean) ** 2 for x in dpl_reco_stream_scaled) / float(dpl_reco_stream_n)
        dpl_reco_stream_std = math.sqrt(dpl_reco_stream_var) or 1e-6
        dpl_reco_stream_outliers = sum(1 for x in dpl_reco_stream_scaled if abs(x - dpl_reco_stream_mean) > 2.0 * dpl_reco_stream_std)
        return {
            "entity": "StreamPartition",
            "metric": "lag_seconds",
            "count": dpl_reco_stream_n,
            "mean": round(dpl_reco_stream_mean, 4),
            "std_dev": round(dpl_reco_stream_std, 4),
            "outliers": dpl_reco_stream_outliers,
        }

    def filter_stream_partition_above_reco(self, min_lag_seconds: float = 11.5) -> List[DataPipelineRestControllerStreamPartitionRecord]:
        """Return StreamPartition records in rest_controller where lag_seconds_reco >= threshold."""
        return [r for r in self._dpl_reco_stream_registry.values() if r.lag_seconds_reco >= min_lag_seconds]

    def export_stream_partition_snapshot_reco(self) -> str:
        """Serialize StreamPartition rest_controller registry state as JSON snapshot."""
        dpl_reco_stream_rows = [
            {
                "id": r.stream_partition_id,
                "stage": r.data_pipeline_reco_stage,
                "lag_seconds": r.lag_seconds_reco,
                "score": r.compute_stream_partition_score_reco(),
            }
            for r in self._dpl_reco_stream_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "rest_controller", "entity": "StreamPartition", "rows": dpl_reco_stream_rows}, indent=2)

@dataclass
class DataPipelineRestControllerWatermarkTickRecord:
    """REST API Endpoint Controller record for WatermarkTick in Data Pipeline (DPL)."""
    watermark_tick_id: str
    data_pipeline_reco_stage: str = "PARTITIONED"
    skew_ratio_reco: float = 21.1
    dpl_reco_waterm_tags: List[str] = field(default_factory=lambda: ["DPL", "reco", "watermark_tick"])
    dpl_reco_waterm_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_watermark_tick_score_reco(self, weight: float = 1.55) -> float:
        """Evaluate reco weighted skew_ratio score for WatermarkTick."""
        dpl_reco_waterm_raw = (self.skew_ratio_reco * weight) + 2.1
        dpl_reco_waterm_clamped = max(19.0, min(104.0, dpl_reco_waterm_raw))
        return round(dpl_reco_waterm_clamped, 4)

    def validate_watermark_tick_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify WatermarkTick rest_controller invariants and skew_ratio bounds [19.0, 104.0]."""
        dpl_reco_waterm_issues: List[str] = []
        if not self.watermark_tick_id:
            dpl_reco_waterm_issues.append("DPL-reco-03: missing watermark_tick_id")
        if self.skew_ratio_reco < 19.0 or self.skew_ratio_reco > 104.0:
            dpl_reco_waterm_issues.append(f"DPL-reco-03: skew_ratio={self.skew_ratio_reco} outside [19.0, 104.0]")
        if self.data_pipeline_reco_stage not in DPL_REST_CONTROLLER_STATES:
            dpl_reco_waterm_issues.append(f"DPL-reco-03: invalid stage {self.data_pipeline_reco_stage}")
        return len(dpl_reco_waterm_issues) == 0, dpl_reco_waterm_issues


class DataPipelineRestControllerWatermarkTickProcessor:
    """REST API Endpoint Controller processor for WatermarkTick within Data Pipeline (DPL)."""

    DPL_WATERMARK_TICK_LIMIT = 104
    DPL_WATERMARK_TICK_FACTOR = 1.55

    def __init__(self):
        self._dpl_reco_waterm_registry: Dict[str, DataPipelineRestControllerWatermarkTickRecord] = {}
        self._dpl_reco_waterm_audit: List[str] = []

    def upsert_watermark_tick_reco(self, rec_id: str, value: float, stage: str = "PARTITIONED") -> DataPipelineRestControllerWatermarkTickRecord:
        """Create or update WatermarkTick record with skew_ratio in rest_controller."""
        dpl_reco_waterm_rec = DataPipelineRestControllerWatermarkTickRecord(
            watermark_tick_id=rec_id,
            data_pipeline_reco_stage=stage,
            skew_ratio_reco=float(value),
        )
        self._dpl_reco_waterm_registry[rec_id] = dpl_reco_waterm_rec
        self._dpl_reco_waterm_audit.append(f"DPL:reco:WatermarkTick:{rec_id}={value:.2f}")
        return dpl_reco_waterm_rec

    def smooth_watermark_tick_series(self, dpl_reco_waterm_series: List[float], alpha: float = 0.43) -> Dict[str, Any]:
        """Apply exponential smoothing over WatermarkTick skew_ratio time series."""
        if not dpl_reco_waterm_series:
            return {"entity": "WatermarkTick", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        dpl_reco_waterm_ema = dpl_reco_waterm_series[0] * self.DPL_WATERMARK_TICK_FACTOR
        dpl_reco_waterm_prev = dpl_reco_waterm_ema
        for dpl_reco_waterm_pt in dpl_reco_waterm_series[1:]:
            dpl_reco_waterm_prev = dpl_reco_waterm_ema
            dpl_reco_waterm_adj = (dpl_reco_waterm_pt * self.DPL_WATERMARK_TICK_FACTOR) + 2.1
            dpl_reco_waterm_ema = (alpha * dpl_reco_waterm_adj) + ((1.0 - alpha) * dpl_reco_waterm_ema)
        return {
            "entity": "WatermarkTick",
            "metric": "skew_ratio",
            "ema": round(dpl_reco_waterm_ema, 4),
            "slope": round(dpl_reco_waterm_ema - dpl_reco_waterm_prev, 4),
        }

    def filter_watermark_tick_above_reco(self, min_skew_ratio: float = 26.0) -> List[DataPipelineRestControllerWatermarkTickRecord]:
        """Return WatermarkTick records in rest_controller where skew_ratio_reco >= threshold."""
        return [r for r in self._dpl_reco_waterm_registry.values() if r.skew_ratio_reco >= min_skew_ratio]

    def export_watermark_tick_snapshot_reco(self) -> str:
        """Serialize WatermarkTick rest_controller registry state as JSON snapshot."""
        dpl_reco_waterm_rows = [
            {
                "id": r.watermark_tick_id,
                "stage": r.data_pipeline_reco_stage,
                "skew_ratio": r.skew_ratio_reco,
                "score": r.compute_watermark_tick_score_reco(),
            }
            for r in self._dpl_reco_waterm_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "rest_controller", "entity": "WatermarkTick", "rows": dpl_reco_waterm_rows}, indent=2)

@dataclass
class DataPipelineRestControllerSchemaMapperRecord:
    """REST API Endpoint Controller record for SchemaMapper in Data Pipeline (DPL)."""
    schema_mapper_id: str
    data_pipeline_reco_stage: str = "COMMITTED"
    throughput_reco: float = 9.4
    dpl_reco_schema_tags: List[str] = field(default_factory=lambda: ["DPL", "reco", "schema_mapper"])
    dpl_reco_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_mapper_score_reco(self, weight: float = 1.72) -> float:
        """Evaluate reco weighted throughput score for SchemaMapper."""
        dpl_reco_schema_raw = (self.throughput_reco * weight) + 4.4
        dpl_reco_schema_clamped = max(5.0, min(133.0, dpl_reco_schema_raw))
        return round(dpl_reco_schema_clamped, 4)

    def validate_schema_mapper_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SchemaMapper rest_controller invariants and throughput bounds [5.0, 133.0]."""
        dpl_reco_schema_issues: List[str] = []
        if not self.schema_mapper_id:
            dpl_reco_schema_issues.append("DPL-reco-04: missing schema_mapper_id")
        if self.throughput_reco < 5.0 or self.throughput_reco > 133.0:
            dpl_reco_schema_issues.append(f"DPL-reco-04: throughput={self.throughput_reco} outside [5.0, 133.0]")
        if self.data_pipeline_reco_stage not in DPL_REST_CONTROLLER_STATES:
            dpl_reco_schema_issues.append(f"DPL-reco-04: invalid stage {self.data_pipeline_reco_stage}")
        return len(dpl_reco_schema_issues) == 0, dpl_reco_schema_issues


class DataPipelineRestControllerSchemaMapperProcessor:
    """REST API Endpoint Controller processor for SchemaMapper within Data Pipeline (DPL)."""

    DPL_SCHEMA_MAPPER_LIMIT = 133
    DPL_SCHEMA_MAPPER_FACTOR = 1.72

    def __init__(self):
        self._dpl_reco_schema_registry: Dict[str, DataPipelineRestControllerSchemaMapperRecord] = {}
        self._dpl_reco_schema_audit: List[str] = []

    def upsert_schema_mapper_reco(self, rec_id: str, value: float, stage: str = "COMMITTED") -> DataPipelineRestControllerSchemaMapperRecord:
        """Create or update SchemaMapper record with throughput in rest_controller."""
        dpl_reco_schema_rec = DataPipelineRestControllerSchemaMapperRecord(
            schema_mapper_id=rec_id,
            data_pipeline_reco_stage=stage,
            throughput_reco=float(value),
        )
        self._dpl_reco_schema_registry[rec_id] = dpl_reco_schema_rec
        self._dpl_reco_schema_audit.append(f"DPL:reco:SchemaMapper:{rec_id}={value:.2f}")
        return dpl_reco_schema_rec

    def quantiles_schema_mapper_band(self, dpl_reco_schema_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for SchemaMapper throughput."""
        if not dpl_reco_schema_values:
            return {"entity": "SchemaMapper", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dpl_reco_schema_sorted = sorted(round(v * self.DPL_SCHEMA_MAPPER_FACTOR + 4.4, 4) for v in dpl_reco_schema_values)
        dpl_reco_schema_k = len(dpl_reco_schema_sorted) - 1
        dpl_reco_schema_p25 = dpl_reco_schema_sorted[int(0.25 * dpl_reco_schema_k)]
        dpl_reco_schema_p50 = dpl_reco_schema_sorted[int(0.50 * dpl_reco_schema_k)]
        dpl_reco_schema_p90 = dpl_reco_schema_sorted[int(0.90 * dpl_reco_schema_k)]
        return {
            "entity": "SchemaMapper",
            "metric": "throughput",
            "p25": dpl_reco_schema_p25,
            "p50": dpl_reco_schema_p50,
            "p90": dpl_reco_schema_p90,
        }

    def filter_schema_mapper_above_reco(self, min_throughput: float = 15.5) -> List[DataPipelineRestControllerSchemaMapperRecord]:
        """Return SchemaMapper records in rest_controller where throughput_reco >= threshold."""
        return [r for r in self._dpl_reco_schema_registry.values() if r.throughput_reco >= min_throughput]

    def export_schema_mapper_snapshot_reco(self) -> str:
        """Serialize SchemaMapper rest_controller registry state as JSON snapshot."""
        dpl_reco_schema_rows = [
            {
                "id": r.schema_mapper_id,
                "stage": r.data_pipeline_reco_stage,
                "throughput": r.throughput_reco,
                "score": r.compute_schema_mapper_score_reco(),
            }
            for r in self._dpl_reco_schema_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "rest_controller", "entity": "SchemaMapper", "rows": dpl_reco_schema_rows}, indent=2)

@dataclass
class DataPipelineRestControllerSinkCommitRecord:
    """REST API Endpoint Controller record for SinkCommit in Data Pipeline (DPL)."""
    sink_commit_id: str
    data_pipeline_reco_stage: str = "INGESTED"
    batch_rows_reco: float = 18.0
    dpl_reco_sink_c_tags: List[str] = field(default_factory=lambda: ["DPL", "reco", "sink_commit"])
    dpl_reco_sink_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sink_commit_score_reco(self, weight: float = 1.04) -> float:
        """Evaluate reco weighted batch_rows score for SinkCommit."""
        dpl_reco_sink_c_raw = (self.batch_rows_reco * weight) + 2.0
        dpl_reco_sink_c_clamped = max(16.0, min(162.0, dpl_reco_sink_c_raw))
        return round(dpl_reco_sink_c_clamped, 4)

    def validate_sink_commit_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify SinkCommit rest_controller invariants and batch_rows bounds [16.0, 162.0]."""
        dpl_reco_sink_c_issues: List[str] = []
        if not self.sink_commit_id:
            dpl_reco_sink_c_issues.append("DPL-reco-05: missing sink_commit_id")
        if self.batch_rows_reco < 16.0 or self.batch_rows_reco > 162.0:
            dpl_reco_sink_c_issues.append(f"DPL-reco-05: batch_rows={self.batch_rows_reco} outside [16.0, 162.0]")
        if self.data_pipeline_reco_stage not in DPL_REST_CONTROLLER_STATES:
            dpl_reco_sink_c_issues.append(f"DPL-reco-05: invalid stage {self.data_pipeline_reco_stage}")
        return len(dpl_reco_sink_c_issues) == 0, dpl_reco_sink_c_issues


class DataPipelineRestControllerSinkCommitProcessor:
    """REST API Endpoint Controller processor for SinkCommit within Data Pipeline (DPL)."""

    DPL_SINK_COMMIT_LIMIT = 162
    DPL_SINK_COMMIT_FACTOR = 1.04

    def __init__(self):
        self._dpl_reco_sink_c_registry: Dict[str, DataPipelineRestControllerSinkCommitRecord] = {}
        self._dpl_reco_sink_c_audit: List[str] = []

    def upsert_sink_commit_reco(self, rec_id: str, value: float, stage: str = "INGESTED") -> DataPipelineRestControllerSinkCommitRecord:
        """Create or update SinkCommit record with batch_rows in rest_controller."""
        dpl_reco_sink_c_rec = DataPipelineRestControllerSinkCommitRecord(
            sink_commit_id=rec_id,
            data_pipeline_reco_stage=stage,
            batch_rows_reco=float(value),
        )
        self._dpl_reco_sink_c_registry[rec_id] = dpl_reco_sink_c_rec
        self._dpl_reco_sink_c_audit.append(f"DPL:reco:SinkCommit:{rec_id}={value:.2f}")
        return dpl_reco_sink_c_rec

    def audit_sink_commit_drift(self, dpl_reco_sink_c_obs: List[float]) -> Dict[str, Any]:
        """Evaluate SinkCommit threshold drift and integrity digest."""
        dpl_reco_sink_c_breaches = [x for x in dpl_reco_sink_c_obs if x < 16.0 or x > 162.0]
        dpl_reco_sink_c_digest_src = f"DPL:reco:SinkCommit:{len(dpl_reco_sink_c_obs)}:{len(dpl_reco_sink_c_breaches)}"
        dpl_reco_sink_c_digest = hashlib.sha256(dpl_reco_sink_c_digest_src.encode("utf-8")).hexdigest()[:16]
        dpl_reco_sink_c_ratio = round(len(dpl_reco_sink_c_breaches) / float(len(dpl_reco_sink_c_obs)), 4) if dpl_reco_sink_c_obs else 0.0
        return {
            "entity": "SinkCommit",
            "total": len(dpl_reco_sink_c_obs),
            "breaches": len(dpl_reco_sink_c_breaches),
            "breach_ratio": dpl_reco_sink_c_ratio,
            "digest": dpl_reco_sink_c_digest,
        }

    def filter_sink_commit_above_reco(self, min_batch_rows: float = 30.0) -> List[DataPipelineRestControllerSinkCommitRecord]:
        """Return SinkCommit records in rest_controller where batch_rows_reco >= threshold."""
        return [r for r in self._dpl_reco_sink_c_registry.values() if r.batch_rows_reco >= min_batch_rows]

    def export_sink_commit_snapshot_reco(self) -> str:
        """Serialize SinkCommit rest_controller registry state as JSON snapshot."""
        dpl_reco_sink_c_rows = [
            {
                "id": r.sink_commit_id,
                "stage": r.data_pipeline_reco_stage,
                "batch_rows": r.batch_rows_reco,
                "score": r.compute_sink_commit_score_reco(),
            }
            for r in self._dpl_reco_sink_c_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "rest_controller", "entity": "SinkCommit", "rows": dpl_reco_sink_c_rows}, indent=2)

@dataclass
class DataPipelineRestControllerBackpressureRecord:
    """REST API Endpoint Controller record for Backpressure in Data Pipeline (DPL)."""
    backpressure_id: str
    data_pipeline_reco_stage: str = "TRANSFORMED"
    lag_seconds_reco: float = 6.3
    dpl_reco_backpr_tags: List[str] = field(default_factory=lambda: ["DPL", "reco", "backpressure"])
    dpl_reco_backpr_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_backpressure_score_reco(self, weight: float = 1.21) -> float:
        """Evaluate reco weighted lag_seconds score for Backpressure."""
        dpl_reco_backpr_raw = (self.lag_seconds_reco * weight) + 4.3
        dpl_reco_backpr_clamped = max(2.0, min(191.0, dpl_reco_backpr_raw))
        return round(dpl_reco_backpr_clamped, 4)

    def validate_backpressure_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify Backpressure rest_controller invariants and lag_seconds bounds [2.0, 191.0]."""
        dpl_reco_backpr_issues: List[str] = []
        if not self.backpressure_id:
            dpl_reco_backpr_issues.append("DPL-reco-06: missing backpressure_id")
        if self.lag_seconds_reco < 2.0 or self.lag_seconds_reco > 191.0:
            dpl_reco_backpr_issues.append(f"DPL-reco-06: lag_seconds={self.lag_seconds_reco} outside [2.0, 191.0]")
        if self.data_pipeline_reco_stage not in DPL_REST_CONTROLLER_STATES:
            dpl_reco_backpr_issues.append(f"DPL-reco-06: invalid stage {self.data_pipeline_reco_stage}")
        return len(dpl_reco_backpr_issues) == 0, dpl_reco_backpr_issues


class DataPipelineRestControllerBackpressureProcessor:
    """REST API Endpoint Controller processor for Backpressure within Data Pipeline (DPL)."""

    DPL_BACKPRESSURE_LIMIT = 191
    DPL_BACKPRESSURE_FACTOR = 1.21

    def __init__(self):
        self._dpl_reco_backpr_registry: Dict[str, DataPipelineRestControllerBackpressureRecord] = {}
        self._dpl_reco_backpr_audit: List[str] = []

    def upsert_backpressure_reco(self, rec_id: str, value: float, stage: str = "TRANSFORMED") -> DataPipelineRestControllerBackpressureRecord:
        """Create or update Backpressure record with lag_seconds in rest_controller."""
        dpl_reco_backpr_rec = DataPipelineRestControllerBackpressureRecord(
            backpressure_id=rec_id,
            data_pipeline_reco_stage=stage,
            lag_seconds_reco=float(value),
        )
        self._dpl_reco_backpr_registry[rec_id] = dpl_reco_backpr_rec
        self._dpl_reco_backpr_audit.append(f"DPL:reco:Backpressure:{rec_id}={value:.2f}")
        return dpl_reco_backpr_rec

    def entropy_backpressure_buckets(self, dpl_reco_backpr_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for Backpressure."""
        if not dpl_reco_backpr_points:
            return {"entity": "Backpressure", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        dpl_reco_backpr_lo, dpl_reco_backpr_hi = min(dpl_reco_backpr_points), max(dpl_reco_backpr_points)
        dpl_reco_backpr_span = (dpl_reco_backpr_hi - dpl_reco_backpr_lo) or 1.0
        dpl_reco_backpr_hist = [0] * bins
        for dpl_reco_backpr_p in dpl_reco_backpr_points:
            dpl_reco_backpr_bi = min(bins - 1, int(((dpl_reco_backpr_p - dpl_reco_backpr_lo) / dpl_reco_backpr_span) * bins))
            dpl_reco_backpr_hist[dpl_reco_backpr_bi] += 1
        dpl_reco_backpr_tot = float(len(dpl_reco_backpr_points))
        dpl_reco_backpr_ent = -sum((c / dpl_reco_backpr_tot) * math.log2(c / dpl_reco_backpr_tot) for c in dpl_reco_backpr_hist if c > 0)
        return {
            "entity": "Backpressure",
            "bins": dpl_reco_backpr_hist,
            "entropy": round(dpl_reco_backpr_ent, 4),
        }

    def filter_backpressure_above_reco(self, min_lag_seconds: float = 19.5) -> List[DataPipelineRestControllerBackpressureRecord]:
        """Return Backpressure records in rest_controller where lag_seconds_reco >= threshold."""
        return [r for r in self._dpl_reco_backpr_registry.values() if r.lag_seconds_reco >= min_lag_seconds]

    def export_backpressure_snapshot_reco(self) -> str:
        """Serialize Backpressure rest_controller registry state as JSON snapshot."""
        dpl_reco_backpr_rows = [
            {
                "id": r.backpressure_id,
                "stage": r.data_pipeline_reco_stage,
                "lag_seconds": r.lag_seconds_reco,
                "score": r.compute_backpressure_score_reco(),
            }
            for r in self._dpl_reco_backpr_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "rest_controller", "entity": "Backpressure", "rows": dpl_reco_backpr_rows}, indent=2)
