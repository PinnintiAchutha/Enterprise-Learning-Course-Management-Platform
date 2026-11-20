"""Enterprise LMS Data Pipeline: Finite State Machine Engine.

Domain Code: DPL | Module: data_pipeline.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for EtlStage, StreamPartition, and WatermarkTick.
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

DPL_WORKFLOW_STATE_MACHINE_VERSION = "2.6.5"
DPL_WORKFLOW_STATE_MACHINE_SEED = 495
DPL_WORKFLOW_STATE_MACHINE_STATES = ('INGESTED', 'TRANSFORMED', 'PARTITIONED', 'COMMITTED')
DPL_WORKFLOW_STATE_MACHINE_METRICS = ('batch_rows', 'lag_seconds', 'skew_ratio', 'throughput')


@dataclass
class DataPipelineWorkflowStateMachineDescriptor:
    """Typed descriptor for Data Pipeline EtlStage (DPL)."""
    data_pipeline_uid: str = field(default_factory=lambda: f"DPL-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "EtlStage"
    lifecycle_state: str = "INGESTED"
    batch_rows: float = 0.7
    lag_seconds: float = 1.75
    skew_ratio: float = 55.0
    throughput: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["data_pipeline", "dpl", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dpl(self) -> str:
        """Generate deterministic SHA-256 signature for EtlStage."""
        raw_str = f"{self.data_pipeline_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.batch_rows:.4f}|dpl_workflow_state_machine_495"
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

class DataPipelineWorkflowStateMachineMachine:
    """Deterministic finite state machine for Data Pipeline (DPL)."""

    TRANSITIONS_DPL: Dict[str, Set[str]] = {
        "INGESTED": {"TRANSFORMED", "COMMITTED"},
        "TRANSFORMED": {"PARTITIONED", "COMMITTED"},
        "PARTITIONED": {"COMMITTED", "TRANSFORMED"},
        "COMMITTED": set(),
    }

    def __init__(self):
        self._data_pipeline_states: Dict[str, str] = {}
        self._data_pipeline_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_etl_stage_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_stream_partition(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for StreamPartition to target_state."""
        current = self._data_pipeline_states.get(entity_id, "INGESTED")
        allowed = self.TRANSITIONS_DPL.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed data_pipeline transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked data_pipeline transition {current} -> {target_state}"
        self._data_pipeline_states[entity_id] = target_state
        self._data_pipeline_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class DataPipelineWorkflowStateMachineEtlStageRecord:
    """Finite State Machine Engine record for EtlStage in Data Pipeline (DPL)."""
    etl_stage_id: str
    data_pipeline_wostma_stage: str = "INGESTED"
    batch_rows_wostma: float = 23.8
    dpl_wostma_etl_st_tags: List[str] = field(default_factory=lambda: ["DPL", "wostma", "etl_stage"])
    dpl_wostma_etl_st_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_etl_stage_score_wostma(self, weight: float = 1.7) -> float:
        """Evaluate wostma weighted batch_rows score for EtlStage."""
        dpl_wostma_etl_st_raw = (self.batch_rows_wostma * weight) + 2.8
        dpl_wostma_etl_st_clamped = max(21.0, min(95.0, dpl_wostma_etl_st_raw))
        return round(dpl_wostma_etl_st_clamped, 4)

    def validate_etl_stage_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify EtlStage workflow_state_machine invariants and batch_rows bounds [21.0, 95.0]."""
        dpl_wostma_etl_st_issues: List[str] = []
        if not self.etl_stage_id:
            dpl_wostma_etl_st_issues.append("DPL-wostma-01: missing etl_stage_id")
        if self.batch_rows_wostma < 21.0 or self.batch_rows_wostma > 95.0:
            dpl_wostma_etl_st_issues.append(f"DPL-wostma-01: batch_rows={self.batch_rows_wostma} outside [21.0, 95.0]")
        if self.data_pipeline_wostma_stage not in DPL_WORKFLOW_STATE_MACHINE_STATES:
            dpl_wostma_etl_st_issues.append(f"DPL-wostma-01: invalid stage {self.data_pipeline_wostma_stage}")
        return len(dpl_wostma_etl_st_issues) == 0, dpl_wostma_etl_st_issues


class DataPipelineWorkflowStateMachineEtlStageProcessor:
    """Finite State Machine Engine processor for EtlStage within Data Pipeline (DPL)."""

    DPL_ETL_STAGE_LIMIT = 95
    DPL_ETL_STAGE_FACTOR = 1.7

    def __init__(self):
        self._dpl_wostma_etl_st_registry: Dict[str, DataPipelineWorkflowStateMachineEtlStageRecord] = {}
        self._dpl_wostma_etl_st_audit: List[str] = []

    def upsert_etl_stage_wostma(self, rec_id: str, value: float, stage: str = "INGESTED") -> DataPipelineWorkflowStateMachineEtlStageRecord:
        """Create or update EtlStage record with batch_rows in workflow_state_machine."""
        dpl_wostma_etl_st_rec = DataPipelineWorkflowStateMachineEtlStageRecord(
            etl_stage_id=rec_id,
            data_pipeline_wostma_stage=stage,
            batch_rows_wostma=float(value),
        )
        self._dpl_wostma_etl_st_registry[rec_id] = dpl_wostma_etl_st_rec
        self._dpl_wostma_etl_st_audit.append(f"DPL:wostma:EtlStage:{rec_id}={value:.2f}")
        return dpl_wostma_etl_st_rec

    def smooth_etl_stage_series(self, dpl_wostma_etl_st_series: List[float], alpha: float = 0.3) -> Dict[str, Any]:
        """Apply exponential smoothing over EtlStage batch_rows time series."""
        if not dpl_wostma_etl_st_series:
            return {"entity": "EtlStage", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        dpl_wostma_etl_st_ema = dpl_wostma_etl_st_series[0] * self.DPL_ETL_STAGE_FACTOR
        dpl_wostma_etl_st_prev = dpl_wostma_etl_st_ema
        for dpl_wostma_etl_st_pt in dpl_wostma_etl_st_series[1:]:
            dpl_wostma_etl_st_prev = dpl_wostma_etl_st_ema
            dpl_wostma_etl_st_adj = (dpl_wostma_etl_st_pt * self.DPL_ETL_STAGE_FACTOR) + 2.8
            dpl_wostma_etl_st_ema = (alpha * dpl_wostma_etl_st_adj) + ((1.0 - alpha) * dpl_wostma_etl_st_ema)
        return {
            "entity": "EtlStage",
            "metric": "batch_rows",
            "ema": round(dpl_wostma_etl_st_ema, 4),
            "slope": round(dpl_wostma_etl_st_ema - dpl_wostma_etl_st_prev, 4),
        }

    def filter_etl_stage_above_wostma(self, min_batch_rows: float = 21.0) -> List[DataPipelineWorkflowStateMachineEtlStageRecord]:
        """Return EtlStage records in workflow_state_machine where batch_rows_wostma >= threshold."""
        return [r for r in self._dpl_wostma_etl_st_registry.values() if r.batch_rows_wostma >= min_batch_rows]

    def export_etl_stage_snapshot_wostma(self) -> str:
        """Serialize EtlStage workflow_state_machine registry state as JSON snapshot."""
        dpl_wostma_etl_st_rows = [
            {
                "id": r.etl_stage_id,
                "stage": r.data_pipeline_wostma_stage,
                "batch_rows": r.batch_rows_wostma,
                "score": r.compute_etl_stage_score_wostma(),
            }
            for r in self._dpl_wostma_etl_st_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "workflow_state_machine", "entity": "EtlStage", "rows": dpl_wostma_etl_st_rows}, indent=2)

@dataclass
class DataPipelineWorkflowStateMachineStreamPartitionRecord:
    """Finite State Machine Engine record for StreamPartition in Data Pipeline (DPL)."""
    stream_partition_id: str
    data_pipeline_wostma_stage: str = "TRANSFORMED"
    lag_seconds_wostma: float = 7.6
    dpl_wostma_stream_tags: List[str] = field(default_factory=lambda: ["DPL", "wostma", "stream_partition"])
    dpl_wostma_stream_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_stream_partition_score_wostma(self, weight: float = 1.02) -> float:
        """Evaluate wostma weighted lag_seconds score for StreamPartition."""
        dpl_wostma_stream_raw = (self.lag_seconds_wostma * weight) + 0.6
        dpl_wostma_stream_clamped = max(7.0, min(124.0, dpl_wostma_stream_raw))
        return round(dpl_wostma_stream_clamped, 4)

    def validate_stream_partition_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify StreamPartition workflow_state_machine invariants and lag_seconds bounds [7.0, 124.0]."""
        dpl_wostma_stream_issues: List[str] = []
        if not self.stream_partition_id:
            dpl_wostma_stream_issues.append("DPL-wostma-02: missing stream_partition_id")
        if self.lag_seconds_wostma < 7.0 or self.lag_seconds_wostma > 124.0:
            dpl_wostma_stream_issues.append(f"DPL-wostma-02: lag_seconds={self.lag_seconds_wostma} outside [7.0, 124.0]")
        if self.data_pipeline_wostma_stage not in DPL_WORKFLOW_STATE_MACHINE_STATES:
            dpl_wostma_stream_issues.append(f"DPL-wostma-02: invalid stage {self.data_pipeline_wostma_stage}")
        return len(dpl_wostma_stream_issues) == 0, dpl_wostma_stream_issues


class DataPipelineWorkflowStateMachineStreamPartitionProcessor:
    """Finite State Machine Engine processor for StreamPartition within Data Pipeline (DPL)."""

    DPL_STREAM_PARTITION_LIMIT = 124
    DPL_STREAM_PARTITION_FACTOR = 1.02

    def __init__(self):
        self._dpl_wostma_stream_registry: Dict[str, DataPipelineWorkflowStateMachineStreamPartitionRecord] = {}
        self._dpl_wostma_stream_audit: List[str] = []

    def upsert_stream_partition_wostma(self, rec_id: str, value: float, stage: str = "TRANSFORMED") -> DataPipelineWorkflowStateMachineStreamPartitionRecord:
        """Create or update StreamPartition record with lag_seconds in workflow_state_machine."""
        dpl_wostma_stream_rec = DataPipelineWorkflowStateMachineStreamPartitionRecord(
            stream_partition_id=rec_id,
            data_pipeline_wostma_stage=stage,
            lag_seconds_wostma=float(value),
        )
        self._dpl_wostma_stream_registry[rec_id] = dpl_wostma_stream_rec
        self._dpl_wostma_stream_audit.append(f"DPL:wostma:StreamPartition:{rec_id}={value:.2f}")
        return dpl_wostma_stream_rec

    def quantiles_stream_partition_band(self, dpl_wostma_stream_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for StreamPartition lag_seconds."""
        if not dpl_wostma_stream_values:
            return {"entity": "StreamPartition", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dpl_wostma_stream_sorted = sorted(round(v * self.DPL_STREAM_PARTITION_FACTOR + 0.6, 4) for v in dpl_wostma_stream_values)
        dpl_wostma_stream_k = len(dpl_wostma_stream_sorted) - 1
        dpl_wostma_stream_p25 = dpl_wostma_stream_sorted[int(0.25 * dpl_wostma_stream_k)]
        dpl_wostma_stream_p50 = dpl_wostma_stream_sorted[int(0.50 * dpl_wostma_stream_k)]
        dpl_wostma_stream_p90 = dpl_wostma_stream_sorted[int(0.90 * dpl_wostma_stream_k)]
        return {
            "entity": "StreamPartition",
            "metric": "lag_seconds",
            "p25": dpl_wostma_stream_p25,
            "p50": dpl_wostma_stream_p50,
            "p90": dpl_wostma_stream_p90,
        }

    def filter_stream_partition_above_wostma(self, min_lag_seconds: float = 10.5) -> List[DataPipelineWorkflowStateMachineStreamPartitionRecord]:
        """Return StreamPartition records in workflow_state_machine where lag_seconds_wostma >= threshold."""
        return [r for r in self._dpl_wostma_stream_registry.values() if r.lag_seconds_wostma >= min_lag_seconds]

    def export_stream_partition_snapshot_wostma(self) -> str:
        """Serialize StreamPartition workflow_state_machine registry state as JSON snapshot."""
        dpl_wostma_stream_rows = [
            {
                "id": r.stream_partition_id,
                "stage": r.data_pipeline_wostma_stage,
                "lag_seconds": r.lag_seconds_wostma,
                "score": r.compute_stream_partition_score_wostma(),
            }
            for r in self._dpl_wostma_stream_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "workflow_state_machine", "entity": "StreamPartition", "rows": dpl_wostma_stream_rows}, indent=2)

@dataclass
class DataPipelineWorkflowStateMachineWatermarkTickRecord:
    """Finite State Machine Engine record for WatermarkTick in Data Pipeline (DPL)."""
    watermark_tick_id: str
    data_pipeline_wostma_stage: str = "PARTITIONED"
    skew_ratio_wostma: float = 21.1
    dpl_wostma_waterm_tags: List[str] = field(default_factory=lambda: ["DPL", "wostma", "watermark_tick"])
    dpl_wostma_waterm_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_watermark_tick_score_wostma(self, weight: float = 1.19) -> float:
        """Evaluate wostma weighted skew_ratio score for WatermarkTick."""
        dpl_wostma_waterm_raw = (self.skew_ratio_wostma * weight) + 3.1
        dpl_wostma_waterm_clamped = max(18.0, min(153.0, dpl_wostma_waterm_raw))
        return round(dpl_wostma_waterm_clamped, 4)

    def validate_watermark_tick_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify WatermarkTick workflow_state_machine invariants and skew_ratio bounds [18.0, 153.0]."""
        dpl_wostma_waterm_issues: List[str] = []
        if not self.watermark_tick_id:
            dpl_wostma_waterm_issues.append("DPL-wostma-03: missing watermark_tick_id")
        if self.skew_ratio_wostma < 18.0 or self.skew_ratio_wostma > 153.0:
            dpl_wostma_waterm_issues.append(f"DPL-wostma-03: skew_ratio={self.skew_ratio_wostma} outside [18.0, 153.0]")
        if self.data_pipeline_wostma_stage not in DPL_WORKFLOW_STATE_MACHINE_STATES:
            dpl_wostma_waterm_issues.append(f"DPL-wostma-03: invalid stage {self.data_pipeline_wostma_stage}")
        return len(dpl_wostma_waterm_issues) == 0, dpl_wostma_waterm_issues


class DataPipelineWorkflowStateMachineWatermarkTickProcessor:
    """Finite State Machine Engine processor for WatermarkTick within Data Pipeline (DPL)."""

    DPL_WATERMARK_TICK_LIMIT = 153
    DPL_WATERMARK_TICK_FACTOR = 1.19

    def __init__(self):
        self._dpl_wostma_waterm_registry: Dict[str, DataPipelineWorkflowStateMachineWatermarkTickRecord] = {}
        self._dpl_wostma_waterm_audit: List[str] = []

    def upsert_watermark_tick_wostma(self, rec_id: str, value: float, stage: str = "PARTITIONED") -> DataPipelineWorkflowStateMachineWatermarkTickRecord:
        """Create or update WatermarkTick record with skew_ratio in workflow_state_machine."""
        dpl_wostma_waterm_rec = DataPipelineWorkflowStateMachineWatermarkTickRecord(
            watermark_tick_id=rec_id,
            data_pipeline_wostma_stage=stage,
            skew_ratio_wostma=float(value),
        )
        self._dpl_wostma_waterm_registry[rec_id] = dpl_wostma_waterm_rec
        self._dpl_wostma_waterm_audit.append(f"DPL:wostma:WatermarkTick:{rec_id}={value:.2f}")
        return dpl_wostma_waterm_rec

    def audit_watermark_tick_drift(self, dpl_wostma_waterm_obs: List[float]) -> Dict[str, Any]:
        """Evaluate WatermarkTick threshold drift and integrity digest."""
        dpl_wostma_waterm_breaches = [x for x in dpl_wostma_waterm_obs if x < 18.0 or x > 153.0]
        dpl_wostma_waterm_digest_src = f"DPL:wostma:WatermarkTick:{len(dpl_wostma_waterm_obs)}:{len(dpl_wostma_waterm_breaches)}"
        dpl_wostma_waterm_digest = hashlib.sha256(dpl_wostma_waterm_digest_src.encode("utf-8")).hexdigest()[:16]
        dpl_wostma_waterm_ratio = round(len(dpl_wostma_waterm_breaches) / float(len(dpl_wostma_waterm_obs)), 4) if dpl_wostma_waterm_obs else 0.0
        return {
            "entity": "WatermarkTick",
            "total": len(dpl_wostma_waterm_obs),
            "breaches": len(dpl_wostma_waterm_breaches),
            "breach_ratio": dpl_wostma_waterm_ratio,
            "digest": dpl_wostma_waterm_digest,
        }

    def filter_watermark_tick_above_wostma(self, min_skew_ratio: float = 25.0) -> List[DataPipelineWorkflowStateMachineWatermarkTickRecord]:
        """Return WatermarkTick records in workflow_state_machine where skew_ratio_wostma >= threshold."""
        return [r for r in self._dpl_wostma_waterm_registry.values() if r.skew_ratio_wostma >= min_skew_ratio]

    def export_watermark_tick_snapshot_wostma(self) -> str:
        """Serialize WatermarkTick workflow_state_machine registry state as JSON snapshot."""
        dpl_wostma_waterm_rows = [
            {
                "id": r.watermark_tick_id,
                "stage": r.data_pipeline_wostma_stage,
                "skew_ratio": r.skew_ratio_wostma,
                "score": r.compute_watermark_tick_score_wostma(),
            }
            for r in self._dpl_wostma_waterm_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "workflow_state_machine", "entity": "WatermarkTick", "rows": dpl_wostma_waterm_rows}, indent=2)

@dataclass
class DataPipelineWorkflowStateMachineSchemaMapperRecord:
    """Finite State Machine Engine record for SchemaMapper in Data Pipeline (DPL)."""
    schema_mapper_id: str
    data_pipeline_wostma_stage: str = "COMMITTED"
    throughput_wostma: float = 4.9
    dpl_wostma_schema_tags: List[str] = field(default_factory=lambda: ["DPL", "wostma", "schema_mapper"])
    dpl_wostma_schema_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_schema_mapper_score_wostma(self, weight: float = 1.36) -> float:
        """Evaluate wostma weighted throughput score for SchemaMapper."""
        dpl_wostma_schema_raw = (self.throughput_wostma * weight) + 0.9
        dpl_wostma_schema_clamped = max(4.0, min(182.0, dpl_wostma_schema_raw))
        return round(dpl_wostma_schema_clamped, 4)

    def validate_schema_mapper_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SchemaMapper workflow_state_machine invariants and throughput bounds [4.0, 182.0]."""
        dpl_wostma_schema_issues: List[str] = []
        if not self.schema_mapper_id:
            dpl_wostma_schema_issues.append("DPL-wostma-04: missing schema_mapper_id")
        if self.throughput_wostma < 4.0 or self.throughput_wostma > 182.0:
            dpl_wostma_schema_issues.append(f"DPL-wostma-04: throughput={self.throughput_wostma} outside [4.0, 182.0]")
        if self.data_pipeline_wostma_stage not in DPL_WORKFLOW_STATE_MACHINE_STATES:
            dpl_wostma_schema_issues.append(f"DPL-wostma-04: invalid stage {self.data_pipeline_wostma_stage}")
        return len(dpl_wostma_schema_issues) == 0, dpl_wostma_schema_issues


class DataPipelineWorkflowStateMachineSchemaMapperProcessor:
    """Finite State Machine Engine processor for SchemaMapper within Data Pipeline (DPL)."""

    DPL_SCHEMA_MAPPER_LIMIT = 182
    DPL_SCHEMA_MAPPER_FACTOR = 1.36

    def __init__(self):
        self._dpl_wostma_schema_registry: Dict[str, DataPipelineWorkflowStateMachineSchemaMapperRecord] = {}
        self._dpl_wostma_schema_audit: List[str] = []

    def upsert_schema_mapper_wostma(self, rec_id: str, value: float, stage: str = "COMMITTED") -> DataPipelineWorkflowStateMachineSchemaMapperRecord:
        """Create or update SchemaMapper record with throughput in workflow_state_machine."""
        dpl_wostma_schema_rec = DataPipelineWorkflowStateMachineSchemaMapperRecord(
            schema_mapper_id=rec_id,
            data_pipeline_wostma_stage=stage,
            throughput_wostma=float(value),
        )
        self._dpl_wostma_schema_registry[rec_id] = dpl_wostma_schema_rec
        self._dpl_wostma_schema_audit.append(f"DPL:wostma:SchemaMapper:{rec_id}={value:.2f}")
        return dpl_wostma_schema_rec

    def entropy_schema_mapper_buckets(self, dpl_wostma_schema_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for SchemaMapper."""
        if not dpl_wostma_schema_points:
            return {"entity": "SchemaMapper", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        dpl_wostma_schema_lo, dpl_wostma_schema_hi = min(dpl_wostma_schema_points), max(dpl_wostma_schema_points)
        dpl_wostma_schema_span = (dpl_wostma_schema_hi - dpl_wostma_schema_lo) or 1.0
        dpl_wostma_schema_hist = [0] * bins
        for dpl_wostma_schema_p in dpl_wostma_schema_points:
            dpl_wostma_schema_bi = min(bins - 1, int(((dpl_wostma_schema_p - dpl_wostma_schema_lo) / dpl_wostma_schema_span) * bins))
            dpl_wostma_schema_hist[dpl_wostma_schema_bi] += 1
        dpl_wostma_schema_tot = float(len(dpl_wostma_schema_points))
        dpl_wostma_schema_ent = -sum((c / dpl_wostma_schema_tot) * math.log2(c / dpl_wostma_schema_tot) for c in dpl_wostma_schema_hist if c > 0)
        return {
            "entity": "SchemaMapper",
            "bins": dpl_wostma_schema_hist,
            "entropy": round(dpl_wostma_schema_ent, 4),
        }

    def filter_schema_mapper_above_wostma(self, min_throughput: float = 14.5) -> List[DataPipelineWorkflowStateMachineSchemaMapperRecord]:
        """Return SchemaMapper records in workflow_state_machine where throughput_wostma >= threshold."""
        return [r for r in self._dpl_wostma_schema_registry.values() if r.throughput_wostma >= min_throughput]

    def export_schema_mapper_snapshot_wostma(self) -> str:
        """Serialize SchemaMapper workflow_state_machine registry state as JSON snapshot."""
        dpl_wostma_schema_rows = [
            {
                "id": r.schema_mapper_id,
                "stage": r.data_pipeline_wostma_stage,
                "throughput": r.throughput_wostma,
                "score": r.compute_schema_mapper_score_wostma(),
            }
            for r in self._dpl_wostma_schema_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "workflow_state_machine", "entity": "SchemaMapper", "rows": dpl_wostma_schema_rows}, indent=2)

@dataclass
class DataPipelineWorkflowStateMachineSinkCommitRecord:
    """Finite State Machine Engine record for SinkCommit in Data Pipeline (DPL)."""
    sink_commit_id: str
    data_pipeline_wostma_stage: str = "INGESTED"
    batch_rows_wostma: float = 18.4
    dpl_wostma_sink_c_tags: List[str] = field(default_factory=lambda: ["DPL", "wostma", "sink_commit"])
    dpl_wostma_sink_c_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_sink_commit_score_wostma(self, weight: float = 1.53) -> float:
        """Evaluate wostma weighted batch_rows score for SinkCommit."""
        dpl_wostma_sink_c_raw = (self.batch_rows_wostma * weight) + 3.4
        dpl_wostma_sink_c_clamped = max(15.0, min(61.0, dpl_wostma_sink_c_raw))
        return round(dpl_wostma_sink_c_clamped, 4)

    def validate_sink_commit_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify SinkCommit workflow_state_machine invariants and batch_rows bounds [15.0, 61.0]."""
        dpl_wostma_sink_c_issues: List[str] = []
        if not self.sink_commit_id:
            dpl_wostma_sink_c_issues.append("DPL-wostma-05: missing sink_commit_id")
        if self.batch_rows_wostma < 15.0 or self.batch_rows_wostma > 61.0:
            dpl_wostma_sink_c_issues.append(f"DPL-wostma-05: batch_rows={self.batch_rows_wostma} outside [15.0, 61.0]")
        if self.data_pipeline_wostma_stage not in DPL_WORKFLOW_STATE_MACHINE_STATES:
            dpl_wostma_sink_c_issues.append(f"DPL-wostma-05: invalid stage {self.data_pipeline_wostma_stage}")
        return len(dpl_wostma_sink_c_issues) == 0, dpl_wostma_sink_c_issues


class DataPipelineWorkflowStateMachineSinkCommitProcessor:
    """Finite State Machine Engine processor for SinkCommit within Data Pipeline (DPL)."""

    DPL_SINK_COMMIT_LIMIT = 61
    DPL_SINK_COMMIT_FACTOR = 1.53

    def __init__(self):
        self._dpl_wostma_sink_c_registry: Dict[str, DataPipelineWorkflowStateMachineSinkCommitRecord] = {}
        self._dpl_wostma_sink_c_audit: List[str] = []

    def upsert_sink_commit_wostma(self, rec_id: str, value: float, stage: str = "INGESTED") -> DataPipelineWorkflowStateMachineSinkCommitRecord:
        """Create or update SinkCommit record with batch_rows in workflow_state_machine."""
        dpl_wostma_sink_c_rec = DataPipelineWorkflowStateMachineSinkCommitRecord(
            sink_commit_id=rec_id,
            data_pipeline_wostma_stage=stage,
            batch_rows_wostma=float(value),
        )
        self._dpl_wostma_sink_c_registry[rec_id] = dpl_wostma_sink_c_rec
        self._dpl_wostma_sink_c_audit.append(f"DPL:wostma:SinkCommit:{rec_id}={value:.2f}")
        return dpl_wostma_sink_c_rec

    def evaluate_sink_commit_cohort(self, dpl_wostma_sink_c_samples: List[float]) -> Dict[str, Any]:
        """Compute SinkCommit cohort dispersion and z-score outlier count."""
        if not dpl_wostma_sink_c_samples:
            return {"entity": "SinkCommit", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        dpl_wostma_sink_c_scaled = [round((v * self.DPL_SINK_COMMIT_FACTOR) + 3.4, 4) for v in dpl_wostma_sink_c_samples]
        dpl_wostma_sink_c_n = len(dpl_wostma_sink_c_scaled)
        dpl_wostma_sink_c_mean = sum(dpl_wostma_sink_c_scaled) / float(dpl_wostma_sink_c_n)
        dpl_wostma_sink_c_var = sum((x - dpl_wostma_sink_c_mean) ** 2 for x in dpl_wostma_sink_c_scaled) / float(dpl_wostma_sink_c_n)
        dpl_wostma_sink_c_std = math.sqrt(dpl_wostma_sink_c_var) or 1e-6
        dpl_wostma_sink_c_outliers = sum(1 for x in dpl_wostma_sink_c_scaled if abs(x - dpl_wostma_sink_c_mean) > 2.0 * dpl_wostma_sink_c_std)
        return {
            "entity": "SinkCommit",
            "metric": "batch_rows",
            "count": dpl_wostma_sink_c_n,
            "mean": round(dpl_wostma_sink_c_mean, 4),
            "std_dev": round(dpl_wostma_sink_c_std, 4),
            "outliers": dpl_wostma_sink_c_outliers,
        }

    def filter_sink_commit_above_wostma(self, min_batch_rows: float = 29.0) -> List[DataPipelineWorkflowStateMachineSinkCommitRecord]:
        """Return SinkCommit records in workflow_state_machine where batch_rows_wostma >= threshold."""
        return [r for r in self._dpl_wostma_sink_c_registry.values() if r.batch_rows_wostma >= min_batch_rows]

    def export_sink_commit_snapshot_wostma(self) -> str:
        """Serialize SinkCommit workflow_state_machine registry state as JSON snapshot."""
        dpl_wostma_sink_c_rows = [
            {
                "id": r.sink_commit_id,
                "stage": r.data_pipeline_wostma_stage,
                "batch_rows": r.batch_rows_wostma,
                "score": r.compute_sink_commit_score_wostma(),
            }
            for r in self._dpl_wostma_sink_c_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "workflow_state_machine", "entity": "SinkCommit", "rows": dpl_wostma_sink_c_rows}, indent=2)

@dataclass
class DataPipelineWorkflowStateMachineBackpressureRecord:
    """Finite State Machine Engine record for Backpressure in Data Pipeline (DPL)."""
    backpressure_id: str
    data_pipeline_wostma_stage: str = "TRANSFORMED"
    lag_seconds_wostma: float = 2.2
    dpl_wostma_backpr_tags: List[str] = field(default_factory=lambda: ["DPL", "wostma", "backpressure"])
    dpl_wostma_backpr_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_backpressure_score_wostma(self, weight: float = 1.7) -> float:
        """Evaluate wostma weighted lag_seconds score for Backpressure."""
        dpl_wostma_backpr_raw = (self.lag_seconds_wostma * weight) + 1.2
        dpl_wostma_backpr_clamped = max(1.0, min(90.0, dpl_wostma_backpr_raw))
        return round(dpl_wostma_backpr_clamped, 4)

    def validate_backpressure_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify Backpressure workflow_state_machine invariants and lag_seconds bounds [1.0, 90.0]."""
        dpl_wostma_backpr_issues: List[str] = []
        if not self.backpressure_id:
            dpl_wostma_backpr_issues.append("DPL-wostma-06: missing backpressure_id")
        if self.lag_seconds_wostma < 1.0 or self.lag_seconds_wostma > 90.0:
            dpl_wostma_backpr_issues.append(f"DPL-wostma-06: lag_seconds={self.lag_seconds_wostma} outside [1.0, 90.0]")
        if self.data_pipeline_wostma_stage not in DPL_WORKFLOW_STATE_MACHINE_STATES:
            dpl_wostma_backpr_issues.append(f"DPL-wostma-06: invalid stage {self.data_pipeline_wostma_stage}")
        return len(dpl_wostma_backpr_issues) == 0, dpl_wostma_backpr_issues


class DataPipelineWorkflowStateMachineBackpressureProcessor:
    """Finite State Machine Engine processor for Backpressure within Data Pipeline (DPL)."""

    DPL_BACKPRESSURE_LIMIT = 90
    DPL_BACKPRESSURE_FACTOR = 1.7

    def __init__(self):
        self._dpl_wostma_backpr_registry: Dict[str, DataPipelineWorkflowStateMachineBackpressureRecord] = {}
        self._dpl_wostma_backpr_audit: List[str] = []

    def upsert_backpressure_wostma(self, rec_id: str, value: float, stage: str = "TRANSFORMED") -> DataPipelineWorkflowStateMachineBackpressureRecord:
        """Create or update Backpressure record with lag_seconds in workflow_state_machine."""
        dpl_wostma_backpr_rec = DataPipelineWorkflowStateMachineBackpressureRecord(
            backpressure_id=rec_id,
            data_pipeline_wostma_stage=stage,
            lag_seconds_wostma=float(value),
        )
        self._dpl_wostma_backpr_registry[rec_id] = dpl_wostma_backpr_rec
        self._dpl_wostma_backpr_audit.append(f"DPL:wostma:Backpressure:{rec_id}={value:.2f}")
        return dpl_wostma_backpr_rec

    def smooth_backpressure_series(self, dpl_wostma_backpr_series: List[float], alpha: float = 0.35) -> Dict[str, Any]:
        """Apply exponential smoothing over Backpressure lag_seconds time series."""
        if not dpl_wostma_backpr_series:
            return {"entity": "Backpressure", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        dpl_wostma_backpr_ema = dpl_wostma_backpr_series[0] * self.DPL_BACKPRESSURE_FACTOR
        dpl_wostma_backpr_prev = dpl_wostma_backpr_ema
        for dpl_wostma_backpr_pt in dpl_wostma_backpr_series[1:]:
            dpl_wostma_backpr_prev = dpl_wostma_backpr_ema
            dpl_wostma_backpr_adj = (dpl_wostma_backpr_pt * self.DPL_BACKPRESSURE_FACTOR) + 1.2
            dpl_wostma_backpr_ema = (alpha * dpl_wostma_backpr_adj) + ((1.0 - alpha) * dpl_wostma_backpr_ema)
        return {
            "entity": "Backpressure",
            "metric": "lag_seconds",
            "ema": round(dpl_wostma_backpr_ema, 4),
            "slope": round(dpl_wostma_backpr_ema - dpl_wostma_backpr_prev, 4),
        }

    def filter_backpressure_above_wostma(self, min_lag_seconds: float = 18.5) -> List[DataPipelineWorkflowStateMachineBackpressureRecord]:
        """Return Backpressure records in workflow_state_machine where lag_seconds_wostma >= threshold."""
        return [r for r in self._dpl_wostma_backpr_registry.values() if r.lag_seconds_wostma >= min_lag_seconds]

    def export_backpressure_snapshot_wostma(self) -> str:
        """Serialize Backpressure workflow_state_machine registry state as JSON snapshot."""
        dpl_wostma_backpr_rows = [
            {
                "id": r.backpressure_id,
                "stage": r.data_pipeline_wostma_stage,
                "lag_seconds": r.lag_seconds_wostma,
                "score": r.compute_backpressure_score_wostma(),
            }
            for r in self._dpl_wostma_backpr_registry.values()
        ]
        return json.dumps({"domain": "data_pipeline", "module": "workflow_state_machine", "entity": "Backpressure", "rows": dpl_wostma_backpr_rows}, indent=2)
