"""Enterprise LMS Data Pipeline: Alert & Notification Dispatcher.

Domain Code: DPL | Module: data_pipeline.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for EtlStage, StreamPartition, and WatermarkTick.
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

DPL_NOTIFICATION_DISPATCHER_VERSION = "2.6.2"
DPL_NOTIFICATION_DISPATCHER_SEED = 502
DPL_NOTIFICATION_DISPATCHER_STATES = ('INGESTED', 'TRANSFORMED', 'PARTITIONED', 'COMMITTED')
DPL_NOTIFICATION_DISPATCHER_METRICS = ('batch_rows', 'lag_seconds', 'skew_ratio', 'throughput')


@dataclass
class DataPipelineNotificationDispatcherDescriptor:
    """Typed descriptor for Data Pipeline EtlStage (DPL)."""
    data_pipeline_uid: str = field(default_factory=lambda: f"DPL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "EtlStage"
    lifecycle_state: str = "INGESTED"
    batch_rows: float = 0.27
    lag_seconds: float = 2.1
    skew_ratio: float = 62.0
    throughput: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["data_pipeline", "dpl", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dpl(self) -> str:
        """Generate deterministic SHA-256 signature for EtlStage."""
        raw_str = f"{self.data_pipeline_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.batch_rows:.4f}|dpl_notification_dispatcher_502"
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

class DataPipelineNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Data Pipeline (DPL)."""

    def __init__(self, capacity: int = 202):
        self.capacity = capacity
        self._data_pipeline_notification_dispatcher_items: Dict[str, DataPipelineNotificationDispatcherDescriptor] = {}
        self._data_pipeline_notification_dispatcher_events: List[str] = []

    def register_etl_stage_dpl(self, item: DataPipelineNotificationDispatcherDescriptor) -> DataPipelineNotificationDispatcherDescriptor:
        """Register EtlStage descriptor inside Data Pipeline notification_dispatcher."""
        uid = item.data_pipeline_uid
        self._data_pipeline_notification_dispatcher_items[uid] = item
        self._data_pipeline_notification_dispatcher_events.append(f"DPL:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_stream_partition_dpl(self) -> Dict[str, Any]:
        """Summarize batch_rows and lag_seconds across registered StreamPartition records."""
        items = list(self._data_pipeline_notification_dispatcher_items.values())
        if not items:
            return {"domain": "data_pipeline", "archetype": "notification_dispatcher", "count": 0, "batch_rows_avg": 0.0}
        avg_m0 = sum(getattr(it, "batch_rows", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "lag_seconds", 0.0) for it in items) / len(items)
        return {
            "domain": "data_pipeline",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "batch_rows_avg": round(avg_m0, 4),
            "lag_seconds_avg": round(avg_m1, 4),
        }

@dataclass
class DataPipelineNotificationDispatcherEtlStageRecord:
    """Alert & Notification Dispatcher record for EtlStage in Data Pipeline (DPL)."""
    etl_stage_id: str
    data_pipeline_nodi_stage: str = "INGESTED"
    batch_rows_nodi: float = 3.2
    dpl_nodi_etl_st_tags: List[str] = field(default_factory=lambda: ["DPL", "nodi", "etl_stage"])
    dpl_nodi_etl_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_etl_stage_score_nodi(self, weight: float = 1.77) -> float:
        """Evaluate nodi weighted batch_rows score for EtlStage."""
        dpl_nodi_etl_st_raw = (self.batch_rows_nodi * weight) + 0.2
        dpl_nodi_etl_st_clamped = max(3.0, min(102.0, dpl_nodi_etl_st_raw))
        return round(dpl_nodi_etl_st_clamped, 4)

    def validate_etl_stage_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify EtlStage notification_dispatcher invariants and batch_rows bounds [3.0, 102.0]."""
        dpl_nodi_etl_st_issues: List[str] = []
        if not self.etl_stage_id:
            dpl_nodi_etl_st_issues.append("DPL-nodi-01: missing etl_stage_id")
        if self.batch_rows_nodi < 3.0 or self.batch_rows_nodi > 102.0:
            dpl_nodi_etl_st_issues.append(f"DPL-nodi-01: batch_rows={self.batch_rows_nodi} outside [3.0, 102.0]")
        if self.data_pipeline_nodi_stage not in DPL_NOTIFICATION_DISPATCHER_STATES:
            dpl_nodi_etl_st_issues.append(f"DPL-nodi-01: invalid stage {self.data_pipeline_nodi_stage}")
        return len(dpl_nodi_etl_st_issues) == 0, dpl_nodi_etl_st_issues


class DataPipelineNotificationDispatcherEtlStageProcessor:
    """Alert & Notification Dispatcher processor for EtlStage within Data Pipeline (DPL)."""

    DPL_ETL_STAGE_LIMIT = 102
    DPL_ETL_STAGE_FACTOR = 1.77

    def __init__(self):
        self._dpl_nodi_etl_st_registry: Dict[str, DataPipelineNotificationDispatcherEtlStageRecord] = {}
        self._dpl_nodi_etl_st_audit: List[str] = []

    def upsert_etl_stage_nodi(self, rec_id: str, value: float, stage: str = "INGESTED") -> DataPipelineNotificationDispatcherEtlStageRecord:
        """Create or update EtlStage record with batch_rows in notification_dispatcher."""
        dpl_nodi_etl_st_rec = DataPipelineNotificationDispatcherEtlStageRecord(
            etl_stage_id=rec_id,
            data_pipeline_nodi_stage=stage,
            batch_rows_nodi=float(value),
        )
        self._dpl_nodi_etl_st_registry[rec_id] = dpl_nodi_etl_st_rec
        self._dpl_nodi_etl_st_audit.append(f"DPL:nodi:EtlStage:{rec_id}={value:.2f}")
        return dpl_nodi_etl_st_rec

    def quantiles_etl_stage_band(self, dpl_nodi_etl_st_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for EtlStage batch_rows."""
        if not dpl_nodi_etl_st_values:
            return {"entity": "EtlStage", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dpl_nodi_etl_st_sorted = sorted(round(v * self.DPL_ETL_STAGE_FACTOR + 0.2, 4) for v in dpl_nodi_etl_st_values)
        dpl_nodi_etl_st_k = len(dpl_nodi_etl_st_sorted) - 1
        dpl_nodi_etl_st_p25 = dpl_nodi_etl_st_sorted[int(0.25 * dpl_nodi_etl_st_k)]
        dpl_nodi_etl_st_p50 = dpl_nodi_etl_st_sorted[int(0.50 * dpl_nodi_etl_st_k)]
        dpl_nodi_etl_st_p90 = dpl_nodi_etl_st_sorted[int(0.90 * dpl_nodi_etl_st_k)]
        return {
            "entity": "EtlStage",
            "metric": "batch_rows",
            "p25": dpl_nodi_etl_st_p25,
            "p50": dpl_nodi_etl_st_p50,
            "p90": dpl_nodi_etl_st_p90,
        }

    def filter_etl_stage_above_nodi(self, min_batch_rows: float = 3.0) -> List[DataPipelineNotificationDispatcherEtlStageRecord]:
        """Return EtlStage records in notification_dispatcher where batch_rows_nodi >= threshold."""
        return [r for r in self._dpl_nodi_etl_st_registry.values() if r.batch_rows_nodi >= min_batch_rows]

    def export_etl_stage_snapshot_nodi(self) -> str:
        """Serialize EtlStage notification_dispatcher registry state as JSON snapshot."""
        dpl_nodi_etl_st_rows = [
            {
                "id": r.etl_stage_id,
                "stage": r.data_pipeline_nodi_stage,
                "batch_rows": r.batch_rows_nodi,
                "score": r.compute_etl_stage_score_nodi(),
            }
            for r in self._dpl_nodi_etl_st_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "notification_dispatcher", "entity": "EtlStage", "rows": dpl_nodi_etl_st_rows}, indent=2)

@dataclass
class DataPipelineNotificationDispatcherStreamPartitionRecord:
    """Alert & Notification Dispatcher record for StreamPartition in Data Pipeline (DPL)."""
    stream_partition_id: str
    data_pipeline_nodi_stage: str = "TRANSFORMED"
    lag_seconds_nodi: float = 17.4
    dpl_nodi_stream_tags: List[str] = field(default_factory=lambda: ["DPL", "nodi", "stream_partition"])
    dpl_nodi_stream_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stream_partition_score_nodi(self, weight: float = 1.09) -> float:
        """Evaluate nodi weighted lag_seconds score for StreamPartition."""
        dpl_nodi_stream_raw = (self.lag_seconds_nodi * weight) + 3.4
        dpl_nodi_stream_clamped = max(14.0, min(131.0, dpl_nodi_stream_raw))
        return round(dpl_nodi_stream_clamped, 4)

    def validate_stream_partition_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify StreamPartition notification_dispatcher invariants and lag_seconds bounds [14.0, 131.0]."""
        dpl_nodi_stream_issues: List[str] = []
        if not self.stream_partition_id:
            dpl_nodi_stream_issues.append("DPL-nodi-02: missing stream_partition_id")
        if self.lag_seconds_nodi < 14.0 or self.lag_seconds_nodi > 131.0:
            dpl_nodi_stream_issues.append(f"DPL-nodi-02: lag_seconds={self.lag_seconds_nodi} outside [14.0, 131.0]")
        if self.data_pipeline_nodi_stage not in DPL_NOTIFICATION_DISPATCHER_STATES:
            dpl_nodi_stream_issues.append(f"DPL-nodi-02: invalid stage {self.data_pipeline_nodi_stage}")
        return len(dpl_nodi_stream_issues) == 0, dpl_nodi_stream_issues


class DataPipelineNotificationDispatcherStreamPartitionProcessor:
    """Alert & Notification Dispatcher processor for StreamPartition within Data Pipeline (DPL)."""

    DPL_STREAM_PARTITION_LIMIT = 131
    DPL_STREAM_PARTITION_FACTOR = 1.09

    def __init__(self):
        self._dpl_nodi_stream_registry: Dict[str, DataPipelineNotificationDispatcherStreamPartitionRecord] = {}
        self._dpl_nodi_stream_audit: List[str] = []

    def upsert_stream_partition_nodi(self, rec_id: str, value: float, stage: str = "TRANSFORMED") -> DataPipelineNotificationDispatcherStreamPartitionRecord:
        """Create or update StreamPartition record with lag_seconds in notification_dispatcher."""
        dpl_nodi_stream_rec = DataPipelineNotificationDispatcherStreamPartitionRecord(
            stream_partition_id=rec_id,
            data_pipeline_nodi_stage=stage,
            lag_seconds_nodi=float(value),
        )
        self._dpl_nodi_stream_registry[rec_id] = dpl_nodi_stream_rec
        self._dpl_nodi_stream_audit.append(f"DPL:nodi:StreamPartition:{rec_id}={value:.2f}")
        return dpl_nodi_stream_rec

    def audit_stream_partition_drift(self, dpl_nodi_stream_obs: List[float]) -> Dict[str, Any]:
        """Evaluate StreamPartition threshold drift and integrity digest."""
        dpl_nodi_stream_breaches = [x for x in dpl_nodi_stream_obs if x < 14.0 or x > 131.0]
        dpl_nodi_stream_digest_src = f"DPL:nodi:StreamPartition:{len(dpl_nodi_stream_obs)}:{len(dpl_nodi_stream_breaches)}"
        dpl_nodi_stream_digest = hashlib.sha256(dpl_nodi_stream_digest_src.encode("utf-8")).hexdigest()[:16]
        dpl_nodi_stream_ratio = round(len(dpl_nodi_stream_breaches) / float(len(dpl_nodi_stream_obs)), 4) if dpl_nodi_stream_obs else 0.0
        return {
            "entity": "StreamPartition",
            "total": len(dpl_nodi_stream_obs),
            "breaches": len(dpl_nodi_stream_breaches),
            "breach_ratio": dpl_nodi_stream_ratio,
            "digest": dpl_nodi_stream_digest,
        }

    def filter_stream_partition_above_nodi(self, min_lag_seconds: float = 17.5) -> List[DataPipelineNotificationDispatcherStreamPartitionRecord]:
        """Return StreamPartition records in notification_dispatcher where lag_seconds_nodi >= threshold."""
        return [r for r in self._dpl_nodi_stream_registry.values() if r.lag_seconds_nodi >= min_lag_seconds]

    def export_stream_partition_snapshot_nodi(self) -> str:
        """Serialize StreamPartition notification_dispatcher registry state as JSON snapshot."""
        dpl_nodi_stream_rows = [
            {
                "id": r.stream_partition_id,
                "stage": r.data_pipeline_nodi_stage,
                "lag_seconds": r.lag_seconds_nodi,
                "score": r.compute_stream_partition_score_nodi(),
            }
            for r in self._dpl_nodi_stream_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "notification_dispatcher", "entity": "StreamPartition", "rows": dpl_nodi_stream_rows}, indent=2)

@dataclass
class DataPipelineNotificationDispatcherWatermarkTickRecord:
    """Alert & Notification Dispatcher record for WatermarkTick in Data Pipeline (DPL)."""
    watermark_tick_id: str
    data_pipeline_nodi_stage: str = "PARTITIONED"
    skew_ratio_nodi: float = 26.9
    dpl_nodi_waterm_tags: List[str] = field(default_factory=lambda: ["DPL", "nodi", "watermark_tick"])
    dpl_nodi_waterm_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_watermark_tick_score_nodi(self, weight: float = 1.26) -> float:
        """Evaluate nodi weighted skew_ratio score for WatermarkTick."""
        dpl_nodi_waterm_raw = (self.skew_ratio_nodi * weight) + 1.9
        dpl_nodi_waterm_clamped = max(25.0, min(160.0, dpl_nodi_waterm_raw))
        return round(dpl_nodi_waterm_clamped, 4)

    def validate_watermark_tick_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify WatermarkTick notification_dispatcher invariants and skew_ratio bounds [25.0, 160.0]."""
        dpl_nodi_waterm_issues: List[str] = []
        if not self.watermark_tick_id:
            dpl_nodi_waterm_issues.append("DPL-nodi-03: missing watermark_tick_id")
        if self.skew_ratio_nodi < 25.0 or self.skew_ratio_nodi > 160.0:
            dpl_nodi_waterm_issues.append(f"DPL-nodi-03: skew_ratio={self.skew_ratio_nodi} outside [25.0, 160.0]")
        if self.data_pipeline_nodi_stage not in DPL_NOTIFICATION_DISPATCHER_STATES:
            dpl_nodi_waterm_issues.append(f"DPL-nodi-03: invalid stage {self.data_pipeline_nodi_stage}")
        return len(dpl_nodi_waterm_issues) == 0, dpl_nodi_waterm_issues


class DataPipelineNotificationDispatcherWatermarkTickProcessor:
    """Alert & Notification Dispatcher processor for WatermarkTick within Data Pipeline (DPL)."""

    DPL_WATERMARK_TICK_LIMIT = 160
    DPL_WATERMARK_TICK_FACTOR = 1.26

    def __init__(self):
        self._dpl_nodi_waterm_registry: Dict[str, DataPipelineNotificationDispatcherWatermarkTickRecord] = {}
        self._dpl_nodi_waterm_audit: List[str] = []

    def upsert_watermark_tick_nodi(self, rec_id: str, value: float, stage: str = "PARTITIONED") -> DataPipelineNotificationDispatcherWatermarkTickRecord:
        """Create or update WatermarkTick record with skew_ratio in notification_dispatcher."""
        dpl_nodi_waterm_rec = DataPipelineNotificationDispatcherWatermarkTickRecord(
            watermark_tick_id=rec_id,
            data_pipeline_nodi_stage=stage,
            skew_ratio_nodi=float(value),
        )
        self._dpl_nodi_waterm_registry[rec_id] = dpl_nodi_waterm_rec
        self._dpl_nodi_waterm_audit.append(f"DPL:nodi:WatermarkTick:{rec_id}={value:.2f}")
        return dpl_nodi_waterm_rec

    def entropy_watermark_tick_buckets(self, dpl_nodi_waterm_points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for WatermarkTick."""
        if not dpl_nodi_waterm_points:
            return {"entity": "WatermarkTick", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        dpl_nodi_waterm_lo, dpl_nodi_waterm_hi = min(dpl_nodi_waterm_points), max(dpl_nodi_waterm_points)
        dpl_nodi_waterm_span = (dpl_nodi_waterm_hi - dpl_nodi_waterm_lo) or 1.0
        dpl_nodi_waterm_hist = [0] * bins
        for dpl_nodi_waterm_p in dpl_nodi_waterm_points:
            dpl_nodi_waterm_bi = min(bins - 1, int(((dpl_nodi_waterm_p - dpl_nodi_waterm_lo) / dpl_nodi_waterm_span) * bins))
            dpl_nodi_waterm_hist[dpl_nodi_waterm_bi] += 1
        dpl_nodi_waterm_tot = float(len(dpl_nodi_waterm_points))
        dpl_nodi_waterm_ent = -sum((c / dpl_nodi_waterm_tot) * math.log2(c / dpl_nodi_waterm_tot) for c in dpl_nodi_waterm_hist if c > 0)
        return {
            "entity": "WatermarkTick",
            "bins": dpl_nodi_waterm_hist,
            "entropy": round(dpl_nodi_waterm_ent, 4),
        }

    def filter_watermark_tick_above_nodi(self, min_skew_ratio: float = 32.0) -> List[DataPipelineNotificationDispatcherWatermarkTickRecord]:
        """Return WatermarkTick records in notification_dispatcher where skew_ratio_nodi >= threshold."""
        return [r for r in self._dpl_nodi_waterm_registry.values() if r.skew_ratio_nodi >= min_skew_ratio]

    def export_watermark_tick_snapshot_nodi(self) -> str:
        """Serialize WatermarkTick notification_dispatcher registry state as JSON snapshot."""
        dpl_nodi_waterm_rows = [
            {
                "id": r.watermark_tick_id,
                "stage": r.data_pipeline_nodi_stage,
                "skew_ratio": r.skew_ratio_nodi,
                "score": r.compute_watermark_tick_score_nodi(),
            }
            for r in self._dpl_nodi_waterm_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "notification_dispatcher", "entity": "WatermarkTick", "rows": dpl_nodi_waterm_rows}, indent=2)

@dataclass
class DataPipelineNotificationDispatcherSchemaMapperRecord:
    """Alert & Notification Dispatcher record for SchemaMapper in Data Pipeline (DPL)."""
    schema_mapper_id: str
    data_pipeline_nodi_stage: str = "COMMITTED"
    throughput_nodi: float = 11.4
    dpl_nodi_schema_tags: List[str] = field(default_factory=lambda: ["DPL", "nodi", "schema_mapper"])
    dpl_nodi_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_mapper_score_nodi(self, weight: float = 1.43) -> float:
        """Evaluate nodi weighted throughput score for SchemaMapper."""
        dpl_nodi_schema_raw = (self.throughput_nodi * weight) + 0.4
        dpl_nodi_schema_clamped = max(11.0, min(189.0, dpl_nodi_schema_raw))
        return round(dpl_nodi_schema_clamped, 4)

    def validate_schema_mapper_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SchemaMapper notification_dispatcher invariants and throughput bounds [11.0, 189.0]."""
        dpl_nodi_schema_issues: List[str] = []
        if not self.schema_mapper_id:
            dpl_nodi_schema_issues.append("DPL-nodi-04: missing schema_mapper_id")
        if self.throughput_nodi < 11.0 or self.throughput_nodi > 189.0:
            dpl_nodi_schema_issues.append(f"DPL-nodi-04: throughput={self.throughput_nodi} outside [11.0, 189.0]")
        if self.data_pipeline_nodi_stage not in DPL_NOTIFICATION_DISPATCHER_STATES:
            dpl_nodi_schema_issues.append(f"DPL-nodi-04: invalid stage {self.data_pipeline_nodi_stage}")
        return len(dpl_nodi_schema_issues) == 0, dpl_nodi_schema_issues


class DataPipelineNotificationDispatcherSchemaMapperProcessor:
    """Alert & Notification Dispatcher processor for SchemaMapper within Data Pipeline (DPL)."""

    DPL_SCHEMA_MAPPER_LIMIT = 189
    DPL_SCHEMA_MAPPER_FACTOR = 1.43

    def __init__(self):
        self._dpl_nodi_schema_registry: Dict[str, DataPipelineNotificationDispatcherSchemaMapperRecord] = {}
        self._dpl_nodi_schema_audit: List[str] = []

    def upsert_schema_mapper_nodi(self, rec_id: str, value: float, stage: str = "COMMITTED") -> DataPipelineNotificationDispatcherSchemaMapperRecord:
        """Create or update SchemaMapper record with throughput in notification_dispatcher."""
        dpl_nodi_schema_rec = DataPipelineNotificationDispatcherSchemaMapperRecord(
            schema_mapper_id=rec_id,
            data_pipeline_nodi_stage=stage,
            throughput_nodi=float(value),
        )
        self._dpl_nodi_schema_registry[rec_id] = dpl_nodi_schema_rec
        self._dpl_nodi_schema_audit.append(f"DPL:nodi:SchemaMapper:{rec_id}={value:.2f}")
        return dpl_nodi_schema_rec

    def evaluate_schema_mapper_cohort(self, dpl_nodi_schema_samples: List[float]) -> Dict[str, Any]:
        """Compute SchemaMapper cohort dispersion and z-score outlier count."""
        if not dpl_nodi_schema_samples:
            return {"entity": "SchemaMapper", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        dpl_nodi_schema_scaled = [round((v * self.DPL_SCHEMA_MAPPER_FACTOR) + 0.4, 4) for v in dpl_nodi_schema_samples]
        dpl_nodi_schema_n = len(dpl_nodi_schema_scaled)
        dpl_nodi_schema_mean = sum(dpl_nodi_schema_scaled) / float(dpl_nodi_schema_n)
        dpl_nodi_schema_var = sum((x - dpl_nodi_schema_mean) ** 2 for x in dpl_nodi_schema_scaled) / float(dpl_nodi_schema_n)
        dpl_nodi_schema_std = math.sqrt(dpl_nodi_schema_var) or 1e-6
        dpl_nodi_schema_outliers = sum(1 for x in dpl_nodi_schema_scaled if abs(x - dpl_nodi_schema_mean) > 2.0 * dpl_nodi_schema_std)
        return {
            "entity": "SchemaMapper",
            "metric": "throughput",
            "count": dpl_nodi_schema_n,
            "mean": round(dpl_nodi_schema_mean, 4),
            "std_dev": round(dpl_nodi_schema_std, 4),
            "outliers": dpl_nodi_schema_outliers,
        }

    def filter_schema_mapper_above_nodi(self, min_throughput: float = 21.5) -> List[DataPipelineNotificationDispatcherSchemaMapperRecord]:
        """Return SchemaMapper records in notification_dispatcher where throughput_nodi >= threshold."""
        return [r for r in self._dpl_nodi_schema_registry.values() if r.throughput_nodi >= min_throughput]

    def export_schema_mapper_snapshot_nodi(self) -> str:
        """Serialize SchemaMapper notification_dispatcher registry state as JSON snapshot."""
        dpl_nodi_schema_rows = [
            {
                "id": r.schema_mapper_id,
                "stage": r.data_pipeline_nodi_stage,
                "throughput": r.throughput_nodi,
                "score": r.compute_schema_mapper_score_nodi(),
            }
            for r in self._dpl_nodi_schema_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "notification_dispatcher", "entity": "SchemaMapper", "rows": dpl_nodi_schema_rows}, indent=2)

@dataclass
class DataPipelineNotificationDispatcherSinkCommitRecord:
    """Alert & Notification Dispatcher record for SinkCommit in Data Pipeline (DPL)."""
    sink_commit_id: str
    data_pipeline_nodi_stage: str = "INGESTED"
    batch_rows_nodi: float = 25.6
    dpl_nodi_sink_c_tags: List[str] = field(default_factory=lambda: ["DPL", "nodi", "sink_commit"])
    dpl_nodi_sink_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sink_commit_score_nodi(self, weight: float = 1.6) -> float:
        """Evaluate nodi weighted batch_rows score for SinkCommit."""
        dpl_nodi_sink_c_raw = (self.batch_rows_nodi * weight) + 3.6
        dpl_nodi_sink_c_clamped = max(22.0, min(68.0, dpl_nodi_sink_c_raw))
        return round(dpl_nodi_sink_c_clamped, 4)

    def validate_sink_commit_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify SinkCommit notification_dispatcher invariants and batch_rows bounds [22.0, 68.0]."""
        dpl_nodi_sink_c_issues: List[str] = []
        if not self.sink_commit_id:
            dpl_nodi_sink_c_issues.append("DPL-nodi-05: missing sink_commit_id")
        if self.batch_rows_nodi < 22.0 or self.batch_rows_nodi > 68.0:
            dpl_nodi_sink_c_issues.append(f"DPL-nodi-05: batch_rows={self.batch_rows_nodi} outside [22.0, 68.0]")
        if self.data_pipeline_nodi_stage not in DPL_NOTIFICATION_DISPATCHER_STATES:
            dpl_nodi_sink_c_issues.append(f"DPL-nodi-05: invalid stage {self.data_pipeline_nodi_stage}")
        return len(dpl_nodi_sink_c_issues) == 0, dpl_nodi_sink_c_issues


class DataPipelineNotificationDispatcherSinkCommitProcessor:
    """Alert & Notification Dispatcher processor for SinkCommit within Data Pipeline (DPL)."""

    DPL_SINK_COMMIT_LIMIT = 68
    DPL_SINK_COMMIT_FACTOR = 1.6

    def __init__(self):
        self._dpl_nodi_sink_c_registry: Dict[str, DataPipelineNotificationDispatcherSinkCommitRecord] = {}
        self._dpl_nodi_sink_c_audit: List[str] = []

    def upsert_sink_commit_nodi(self, rec_id: str, value: float, stage: str = "INGESTED") -> DataPipelineNotificationDispatcherSinkCommitRecord:
        """Create or update SinkCommit record with batch_rows in notification_dispatcher."""
        dpl_nodi_sink_c_rec = DataPipelineNotificationDispatcherSinkCommitRecord(
            sink_commit_id=rec_id,
            data_pipeline_nodi_stage=stage,
            batch_rows_nodi=float(value),
        )
        self._dpl_nodi_sink_c_registry[rec_id] = dpl_nodi_sink_c_rec
        self._dpl_nodi_sink_c_audit.append(f"DPL:nodi:SinkCommit:{rec_id}={value:.2f}")
        return dpl_nodi_sink_c_rec

    def smooth_sink_commit_series(self, dpl_nodi_sink_c_series: List[float], alpha: float = 0.41) -> Dict[str, Any]:
        """Apply exponential smoothing over SinkCommit batch_rows time series."""
        if not dpl_nodi_sink_c_series:
            return {"entity": "SinkCommit", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        dpl_nodi_sink_c_ema = dpl_nodi_sink_c_series[0] * self.DPL_SINK_COMMIT_FACTOR
        dpl_nodi_sink_c_prev = dpl_nodi_sink_c_ema
        for dpl_nodi_sink_c_pt in dpl_nodi_sink_c_series[1:]:
            dpl_nodi_sink_c_prev = dpl_nodi_sink_c_ema
            dpl_nodi_sink_c_adj = (dpl_nodi_sink_c_pt * self.DPL_SINK_COMMIT_FACTOR) + 3.6
            dpl_nodi_sink_c_ema = (alpha * dpl_nodi_sink_c_adj) + ((1.0 - alpha) * dpl_nodi_sink_c_ema)
        return {
            "entity": "SinkCommit",
            "metric": "batch_rows",
            "ema": round(dpl_nodi_sink_c_ema, 4),
            "slope": round(dpl_nodi_sink_c_ema - dpl_nodi_sink_c_prev, 4),
        }

    def filter_sink_commit_above_nodi(self, min_batch_rows: float = 36.0) -> List[DataPipelineNotificationDispatcherSinkCommitRecord]:
        """Return SinkCommit records in notification_dispatcher where batch_rows_nodi >= threshold."""
        return [r for r in self._dpl_nodi_sink_c_registry.values() if r.batch_rows_nodi >= min_batch_rows]

    def export_sink_commit_snapshot_nodi(self) -> str:
        """Serialize SinkCommit notification_dispatcher registry state as JSON snapshot."""
        dpl_nodi_sink_c_rows = [
            {
                "id": r.sink_commit_id,
                "stage": r.data_pipeline_nodi_stage,
                "batch_rows": r.batch_rows_nodi,
                "score": r.compute_sink_commit_score_nodi(),
            }
            for r in self._dpl_nodi_sink_c_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "notification_dispatcher", "entity": "SinkCommit", "rows": dpl_nodi_sink_c_rows}, indent=2)

@dataclass
class DataPipelineNotificationDispatcherBackpressureRecord:
    """Alert & Notification Dispatcher record for Backpressure in Data Pipeline (DPL)."""
    backpressure_id: str
    data_pipeline_nodi_stage: str = "TRANSFORMED"
    lag_seconds_nodi: float = 10.1
    dpl_nodi_backpr_tags: List[str] = field(default_factory=lambda: ["DPL", "nodi", "backpressure"])
    dpl_nodi_backpr_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_backpressure_score_nodi(self, weight: float = 1.77) -> float:
        """Evaluate nodi weighted lag_seconds score for Backpressure."""
        dpl_nodi_backpr_raw = (self.lag_seconds_nodi * weight) + 2.1
        dpl_nodi_backpr_clamped = max(8.0, min(97.0, dpl_nodi_backpr_raw))
        return round(dpl_nodi_backpr_clamped, 4)

    def validate_backpressure_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify Backpressure notification_dispatcher invariants and lag_seconds bounds [8.0, 97.0]."""
        dpl_nodi_backpr_issues: List[str] = []
        if not self.backpressure_id:
            dpl_nodi_backpr_issues.append("DPL-nodi-06: missing backpressure_id")
        if self.lag_seconds_nodi < 8.0 or self.lag_seconds_nodi > 97.0:
            dpl_nodi_backpr_issues.append(f"DPL-nodi-06: lag_seconds={self.lag_seconds_nodi} outside [8.0, 97.0]")
        if self.data_pipeline_nodi_stage not in DPL_NOTIFICATION_DISPATCHER_STATES:
            dpl_nodi_backpr_issues.append(f"DPL-nodi-06: invalid stage {self.data_pipeline_nodi_stage}")
        return len(dpl_nodi_backpr_issues) == 0, dpl_nodi_backpr_issues


class DataPipelineNotificationDispatcherBackpressureProcessor:
    """Alert & Notification Dispatcher processor for Backpressure within Data Pipeline (DPL)."""

    DPL_BACKPRESSURE_LIMIT = 97
    DPL_BACKPRESSURE_FACTOR = 1.77

    def __init__(self):
        self._dpl_nodi_backpr_registry: Dict[str, DataPipelineNotificationDispatcherBackpressureRecord] = {}
        self._dpl_nodi_backpr_audit: List[str] = []

    def upsert_backpressure_nodi(self, rec_id: str, value: float, stage: str = "TRANSFORMED") -> DataPipelineNotificationDispatcherBackpressureRecord:
        """Create or update Backpressure record with lag_seconds in notification_dispatcher."""
        dpl_nodi_backpr_rec = DataPipelineNotificationDispatcherBackpressureRecord(
            backpressure_id=rec_id,
            data_pipeline_nodi_stage=stage,
            lag_seconds_nodi=float(value),
        )
        self._dpl_nodi_backpr_registry[rec_id] = dpl_nodi_backpr_rec
        self._dpl_nodi_backpr_audit.append(f"DPL:nodi:Backpressure:{rec_id}={value:.2f}")
        return dpl_nodi_backpr_rec

    def quantiles_backpressure_band(self, dpl_nodi_backpr_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for Backpressure lag_seconds."""
        if not dpl_nodi_backpr_values:
            return {"entity": "Backpressure", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dpl_nodi_backpr_sorted = sorted(round(v * self.DPL_BACKPRESSURE_FACTOR + 2.1, 4) for v in dpl_nodi_backpr_values)
        dpl_nodi_backpr_k = len(dpl_nodi_backpr_sorted) - 1
        dpl_nodi_backpr_p25 = dpl_nodi_backpr_sorted[int(0.25 * dpl_nodi_backpr_k)]
        dpl_nodi_backpr_p50 = dpl_nodi_backpr_sorted[int(0.50 * dpl_nodi_backpr_k)]
        dpl_nodi_backpr_p90 = dpl_nodi_backpr_sorted[int(0.90 * dpl_nodi_backpr_k)]
        return {
            "entity": "Backpressure",
            "metric": "lag_seconds",
            "p25": dpl_nodi_backpr_p25,
            "p50": dpl_nodi_backpr_p50,
            "p90": dpl_nodi_backpr_p90,
        }

    def filter_backpressure_above_nodi(self, min_lag_seconds: float = 25.5) -> List[DataPipelineNotificationDispatcherBackpressureRecord]:
        """Return Backpressure records in notification_dispatcher where lag_seconds_nodi >= threshold."""
        return [r for r in self._dpl_nodi_backpr_registry.values() if r.lag_seconds_nodi >= min_lag_seconds]

    def export_backpressure_snapshot_nodi(self) -> str:
        """Serialize Backpressure notification_dispatcher registry state as JSON snapshot."""
        dpl_nodi_backpr_rows = [
            {
                "id": r.backpressure_id,
                "stage": r.data_pipeline_nodi_stage,
                "lag_seconds": r.lag_seconds_nodi,
                "score": r.compute_backpressure_score_nodi(),
            }
            for r in self._dpl_nodi_backpr_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "notification_dispatcher", "entity": "Backpressure", "rows": dpl_nodi_backpr_rows}, indent=2)
