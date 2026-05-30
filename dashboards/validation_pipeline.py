"""Enterprise LMS Dashboards: Business Invariant Validator.

Domain Code: DSH | Module: dashboards.validation_pipeline
Implements field range rules, cross-field invariants, and sanitization checks for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_VALIDATION_PIPELINE_VERSION = "2.6.7"
DSH_VALIDATION_PIPELINE_SEED = 207
DSH_VALIDATION_PIPELINE_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_VALIDATION_PIPELINE_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsValidationPipelineDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.32
    series_points: float = 2.35
    cache_hit_pct: float = 37.0
    render_fps: float = 0.8
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "validation_pipeline"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_validation_pipeline_207"
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()

    def export_dsh_map(self) -> Dict[str, Any]:
        """Convert KpiWidget descriptor to canonical dictionary."""
        return {
            "dashboards_uid": self.dashboards_uid,
            "entity_kind": self.entity_kind,
            "lifecycle_state": self.lifecycle_state,
            "refresh_ms": self.refresh_ms,
            "series_points": self.series_points,
            "cache_hit_pct": self.cache_hit_pct,
            "render_fps": self.render_fps,
            "signature": self.signature_dsh(),
        }

class DashboardsValidationPipelineService:
    """Specialized Business Invariant Validator controller for Dashboards (DSH)."""

    def __init__(self, capacity: int = 307):
        self.capacity = capacity
        self._dashboards_validation_pipeline_items: Dict[str, DashboardsValidationPipelineDescriptor] = {}
        self._dashboards_validation_pipeline_events: List[str] = []

    def register_kpi_widget_dsh(self, item: DashboardsValidationPipelineDescriptor) -> DashboardsValidationPipelineDescriptor:
        """Register KpiWidget descriptor inside Dashboards validation_pipeline."""
        uid = item.dashboards_uid
        self._dashboards_validation_pipeline_items[uid] = item
        self._dashboards_validation_pipeline_events.append(f"DSH:VALIDATION_PIPELINE:REG:{uid}")
        return item

    def summarize_telemetry_tile_dsh(self) -> Dict[str, Any]:
        """Summarize refresh_ms and series_points across registered TelemetryTile records."""
        items = list(self._dashboards_validation_pipeline_items.values())
        if not items:
            return {"domain": "dashboards", "archetype": "validation_pipeline", "count": 0, "refresh_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "refresh_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "series_points", 0.0) for it in items) / len(items)
        return {
            "domain": "dashboards",
            "archetype": "validation_pipeline",
            "count": len(items),
            "refresh_ms_avg": round(avg_m0, 4),
            "series_points_avg": round(avg_m1, 4),
        }

@dataclass
class DashboardsValidationPipelineKpiWidgetRecord:
    """Business Invariant Validator record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_vapi_stage: str = "BOUND"
    refresh_ms_vapi: float = 9.0
    dsh_vapi_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "vapi", "kpi_widget"])
    dsh_vapi_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_vapi(self, weight: float = 1.37) -> float:
        """Evaluate vapi weighted refresh_ms score for KpiWidget."""
        dsh_vapi_kpi_wi_raw = (self.refresh_ms_vapi * weight) + 1.0
        dsh_vapi_kpi_wi_clamped = max(8.0, min(107.0, dsh_vapi_kpi_wi_raw))
        return round(dsh_vapi_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget validation_pipeline invariants and refresh_ms bounds [8.0, 107.0]."""
        dsh_vapi_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_vapi_kpi_wi_issues.append("DSH-vapi-01: missing kpi_widget_id")
        if self.refresh_ms_vapi < 8.0 or self.refresh_ms_vapi > 107.0:
            dsh_vapi_kpi_wi_issues.append(f"DSH-vapi-01: refresh_ms={self.refresh_ms_vapi} outside [8.0, 107.0]")
        if self.dashboards_vapi_stage not in DSH_VALIDATION_PIPELINE_STATES:
            dsh_vapi_kpi_wi_issues.append(f"DSH-vapi-01: invalid stage {self.dashboards_vapi_stage}")
        return len(dsh_vapi_kpi_wi_issues) == 0, dsh_vapi_kpi_wi_issues


class DashboardsValidationPipelineKpiWidgetProcessor:
    """Business Invariant Validator processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 107
    DSH_KPI_WIDGET_FACTOR = 1.37

    def __init__(self):
        self._dsh_vapi_kpi_wi_registry: Dict[str, DashboardsValidationPipelineKpiWidgetRecord] = {}
        self._dsh_vapi_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_vapi(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsValidationPipelineKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in validation_pipeline."""
        dsh_vapi_kpi_wi_rec = DashboardsValidationPipelineKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_vapi_stage=stage,
            refresh_ms_vapi=float(value),
        )
        self._dsh_vapi_kpi_wi_registry[rec_id] = dsh_vapi_kpi_wi_rec
        self._dsh_vapi_kpi_wi_audit.append(f"DSH:vapi:KpiWidget:{rec_id}={value:.2f}")
        return dsh_vapi_kpi_wi_rec

    def entropy_kpi_widget_buckets(self, dsh_vapi_kpi_wi_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for KpiWidget."""
        if not dsh_vapi_kpi_wi_points:
            return {"entity": "KpiWidget", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        dsh_vapi_kpi_wi_lo, dsh_vapi_kpi_wi_hi = min(dsh_vapi_kpi_wi_points), max(dsh_vapi_kpi_wi_points)
        dsh_vapi_kpi_wi_span = (dsh_vapi_kpi_wi_hi - dsh_vapi_kpi_wi_lo) or 1.0
        dsh_vapi_kpi_wi_hist = [0] * bins
        for dsh_vapi_kpi_wi_p in dsh_vapi_kpi_wi_points:
            dsh_vapi_kpi_wi_bi = min(bins - 1, int(((dsh_vapi_kpi_wi_p - dsh_vapi_kpi_wi_lo) / dsh_vapi_kpi_wi_span) * bins))
            dsh_vapi_kpi_wi_hist[dsh_vapi_kpi_wi_bi] += 1
        dsh_vapi_kpi_wi_tot = float(len(dsh_vapi_kpi_wi_points))
        dsh_vapi_kpi_wi_ent = -sum((c / dsh_vapi_kpi_wi_tot) * math.log2(c / dsh_vapi_kpi_wi_tot) for c in dsh_vapi_kpi_wi_hist if c > 0)
        return {
            "entity": "KpiWidget",
            "bins": dsh_vapi_kpi_wi_hist,
            "entropy": round(dsh_vapi_kpi_wi_ent, 4),
        }

    def filter_kpi_widget_above_vapi(self, min_refresh_ms: float = 8.0) -> List[DashboardsValidationPipelineKpiWidgetRecord]:
        """Return KpiWidget records in validation_pipeline where refresh_ms_vapi >= threshold."""
        return [r for r in self._dsh_vapi_kpi_wi_registry.values() if r.refresh_ms_vapi >= min_refresh_ms]

    def export_kpi_widget_snapshot_vapi(self) -> str:
        """Serialize KpiWidget validation_pipeline registry state as JSON snapshot."""
        dsh_vapi_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_vapi_stage,
                "refresh_ms": r.refresh_ms_vapi,
                "score": r.compute_kpi_widget_score_vapi(),
            }
            for r in self._dsh_vapi_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "validation_pipeline", "entity": "KpiWidget", "rows": dsh_vapi_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsValidationPipelineTelemetryTileRecord:
    """Business Invariant Validator record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_vapi_stage: str = "STREAMING"
    series_points_vapi: float = 21.9
    dsh_vapi_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "vapi", "telemetry_tile"])
    dsh_vapi_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_vapi(self, weight: float = 1.54) -> float:
        """Evaluate vapi weighted series_points score for TelemetryTile."""
        dsh_vapi_teleme_raw = (self.series_points_vapi * weight) + 2.9
        dsh_vapi_teleme_clamped = max(19.0, min(136.0, dsh_vapi_teleme_raw))
        return round(dsh_vapi_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile validation_pipeline invariants and series_points bounds [19.0, 136.0]."""
        dsh_vapi_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_vapi_teleme_issues.append("DSH-vapi-02: missing telemetry_tile_id")
        if self.series_points_vapi < 19.0 or self.series_points_vapi > 136.0:
            dsh_vapi_teleme_issues.append(f"DSH-vapi-02: series_points={self.series_points_vapi} outside [19.0, 136.0]")
        if self.dashboards_vapi_stage not in DSH_VALIDATION_PIPELINE_STATES:
            dsh_vapi_teleme_issues.append(f"DSH-vapi-02: invalid stage {self.dashboards_vapi_stage}")
        return len(dsh_vapi_teleme_issues) == 0, dsh_vapi_teleme_issues


class DashboardsValidationPipelineTelemetryTileProcessor:
    """Business Invariant Validator processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 136
    DSH_TELEMETRY_TILE_FACTOR = 1.54

    def __init__(self):
        self._dsh_vapi_teleme_registry: Dict[str, DashboardsValidationPipelineTelemetryTileRecord] = {}
        self._dsh_vapi_teleme_audit: List[str] = []

    def upsert_telemetry_tile_vapi(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsValidationPipelineTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in validation_pipeline."""
        dsh_vapi_teleme_rec = DashboardsValidationPipelineTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_vapi_stage=stage,
            series_points_vapi=float(value),
        )
        self._dsh_vapi_teleme_registry[rec_id] = dsh_vapi_teleme_rec
        self._dsh_vapi_teleme_audit.append(f"DSH:vapi:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_vapi_teleme_rec

    def evaluate_telemetry_tile_cohort(self, dsh_vapi_teleme_samples: List[float]) -> Dict[str, Any]:
        """Compute TelemetryTile cohort dispersion and z-score outlier count."""
        if not dsh_vapi_teleme_samples:
            return {"entity": "TelemetryTile", "mode": "zscore_vapi", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_vapi_teleme_scaled = [round((v * self.DSH_TELEMETRY_TILE_FACTOR) + 2.9, 4) for v in dsh_vapi_teleme_samples]
        dsh_vapi_teleme_n = len(dsh_vapi_teleme_scaled)
        dsh_vapi_teleme_mean = sum(dsh_vapi_teleme_scaled) / float(dsh_vapi_teleme_n)
        dsh_vapi_teleme_var = sum((x - dsh_vapi_teleme_mean) ** 2 for x in dsh_vapi_teleme_scaled) / float(dsh_vapi_teleme_n)
        dsh_vapi_teleme_std = math.sqrt(dsh_vapi_teleme_var) or 1e-6
        dsh_vapi_teleme_outliers = sum(1 for x in dsh_vapi_teleme_scaled if abs(x - dsh_vapi_teleme_mean) > 2.0 * dsh_vapi_teleme_std)
        return {
            "entity": "TelemetryTile",
            "metric": "series_points",
            "count": dsh_vapi_teleme_n,
            "mean": round(dsh_vapi_teleme_mean, 4),
            "std_dev": round(dsh_vapi_teleme_std, 4),
            "outliers": dsh_vapi_teleme_outliers,
        }

    def filter_telemetry_tile_above_vapi(self, min_series_points: float = 22.5) -> List[DashboardsValidationPipelineTelemetryTileRecord]:
        """Return TelemetryTile records in validation_pipeline where series_points_vapi >= threshold."""
        return [r for r in self._dsh_vapi_teleme_registry.values() if r.series_points_vapi >= min_series_points]

    def export_telemetry_tile_snapshot_vapi(self) -> str:
        """Serialize TelemetryTile validation_pipeline registry state as JSON snapshot."""
        dsh_vapi_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_vapi_stage,
                "series_points": r.series_points_vapi,
                "score": r.compute_telemetry_tile_score_vapi(),
            }
            for r in self._dsh_vapi_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "validation_pipeline", "entity": "TelemetryTile", "rows": dsh_vapi_teleme_rows}, indent=2)

@dataclass
class DashboardsValidationPipelineChartSeriesRecord:
    """Business Invariant Validator record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_vapi_stage: str = "CACHED"
    cache_hit_pct_vapi: float = 5.1
    dsh_vapi_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "vapi", "chart_series"])
    dsh_vapi_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_vapi(self, weight: float = 1.71) -> float:
        """Evaluate vapi weighted cache_hit_pct score for ChartSeries."""
        dsh_vapi_chart__raw = (self.cache_hit_pct_vapi * weight) + 0.1
        dsh_vapi_chart__clamped = max(5.0, min(165.0, dsh_vapi_chart__raw))
        return round(dsh_vapi_chart__clamped, 4)

    def validate_chart_series_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries validation_pipeline invariants and cache_hit_pct bounds [5.0, 165.0]."""
        dsh_vapi_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_vapi_chart__issues.append("DSH-vapi-03: missing chart_series_id")
        if self.cache_hit_pct_vapi < 5.0 or self.cache_hit_pct_vapi > 165.0:
            dsh_vapi_chart__issues.append(f"DSH-vapi-03: cache_hit_pct={self.cache_hit_pct_vapi} outside [5.0, 165.0]")
        if self.dashboards_vapi_stage not in DSH_VALIDATION_PIPELINE_STATES:
            dsh_vapi_chart__issues.append(f"DSH-vapi-03: invalid stage {self.dashboards_vapi_stage}")
        return len(dsh_vapi_chart__issues) == 0, dsh_vapi_chart__issues


class DashboardsValidationPipelineChartSeriesProcessor:
    """Business Invariant Validator processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 165
    DSH_CHART_SERIES_FACTOR = 1.71

    def __init__(self):
        self._dsh_vapi_chart__registry: Dict[str, DashboardsValidationPipelineChartSeriesRecord] = {}
        self._dsh_vapi_chart__audit: List[str] = []

    def upsert_chart_series_vapi(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsValidationPipelineChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in validation_pipeline."""
        dsh_vapi_chart__rec = DashboardsValidationPipelineChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_vapi_stage=stage,
            cache_hit_pct_vapi=float(value),
        )
        self._dsh_vapi_chart__registry[rec_id] = dsh_vapi_chart__rec
        self._dsh_vapi_chart__audit.append(f"DSH:vapi:ChartSeries:{rec_id}={value:.2f}")
        return dsh_vapi_chart__rec

    def smooth_chart_series_series(self, dsh_vapi_chart__series: List[float], alpha: float = 0.44) -> Dict[str, Any]:
        """Apply exponential smoothing over ChartSeries cache_hit_pct time series."""
        if not dsh_vapi_chart__series:
            return {"entity": "ChartSeries", "mode": "ema_vapi", "ema": 0.0, "slope": 0.0}
        dsh_vapi_chart__ema = dsh_vapi_chart__series[0] * self.DSH_CHART_SERIES_FACTOR
        dsh_vapi_chart__prev = dsh_vapi_chart__ema
        for dsh_vapi_chart__pt in dsh_vapi_chart__series[1:]:
            dsh_vapi_chart__prev = dsh_vapi_chart__ema
            dsh_vapi_chart__adj = (dsh_vapi_chart__pt * self.DSH_CHART_SERIES_FACTOR) + 0.1
            dsh_vapi_chart__ema = (alpha * dsh_vapi_chart__adj) + ((1.0 - alpha) * dsh_vapi_chart__ema)
        return {
            "entity": "ChartSeries",
            "metric": "cache_hit_pct",
            "ema": round(dsh_vapi_chart__ema, 4),
            "slope": round(dsh_vapi_chart__ema - dsh_vapi_chart__prev, 4),
        }

    def filter_chart_series_above_vapi(self, min_cache_hit_pct: float = 12.0) -> List[DashboardsValidationPipelineChartSeriesRecord]:
        """Return ChartSeries records in validation_pipeline where cache_hit_pct_vapi >= threshold."""
        return [r for r in self._dsh_vapi_chart__registry.values() if r.cache_hit_pct_vapi >= min_cache_hit_pct]

    def export_chart_series_snapshot_vapi(self) -> str:
        """Serialize ChartSeries validation_pipeline registry state as JSON snapshot."""
        dsh_vapi_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_vapi_stage,
                "cache_hit_pct": r.cache_hit_pct_vapi,
                "score": r.compute_chart_series_score_vapi(),
            }
            for r in self._dsh_vapi_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "validation_pipeline", "entity": "ChartSeries", "rows": dsh_vapi_chart__rows}, indent=2)

@dataclass
class DashboardsValidationPipelinePortalLayoutRecord:
    """Business Invariant Validator record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_vapi_stage: str = "STALE"
    render_fps_vapi: float = 18.0
    dsh_vapi_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "vapi", "portal_layout"])
    dsh_vapi_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_vapi(self, weight: float = 1.03) -> float:
        """Evaluate vapi weighted render_fps score for PortalLayout."""
        dsh_vapi_portal_raw = (self.render_fps_vapi * weight) + 2.0
        dsh_vapi_portal_clamped = max(16.0, min(194.0, dsh_vapi_portal_raw))
        return round(dsh_vapi_portal_clamped, 4)

    def validate_portal_layout_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout validation_pipeline invariants and render_fps bounds [16.0, 194.0]."""
        dsh_vapi_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_vapi_portal_issues.append("DSH-vapi-04: missing portal_layout_id")
        if self.render_fps_vapi < 16.0 or self.render_fps_vapi > 194.0:
            dsh_vapi_portal_issues.append(f"DSH-vapi-04: render_fps={self.render_fps_vapi} outside [16.0, 194.0]")
        if self.dashboards_vapi_stage not in DSH_VALIDATION_PIPELINE_STATES:
            dsh_vapi_portal_issues.append(f"DSH-vapi-04: invalid stage {self.dashboards_vapi_stage}")
        return len(dsh_vapi_portal_issues) == 0, dsh_vapi_portal_issues


class DashboardsValidationPipelinePortalLayoutProcessor:
    """Business Invariant Validator processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 194
    DSH_PORTAL_LAYOUT_FACTOR = 1.03

    def __init__(self):
        self._dsh_vapi_portal_registry: Dict[str, DashboardsValidationPipelinePortalLayoutRecord] = {}
        self._dsh_vapi_portal_audit: List[str] = []

    def upsert_portal_layout_vapi(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsValidationPipelinePortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in validation_pipeline."""
        dsh_vapi_portal_rec = DashboardsValidationPipelinePortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_vapi_stage=stage,
            render_fps_vapi=float(value),
        )
        self._dsh_vapi_portal_registry[rec_id] = dsh_vapi_portal_rec
        self._dsh_vapi_portal_audit.append(f"DSH:vapi:PortalLayout:{rec_id}={value:.2f}")
        return dsh_vapi_portal_rec

    def quantiles_portal_layout_band(self, dsh_vapi_portal_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PortalLayout render_fps."""
        if not dsh_vapi_portal_values:
            return {"entity": "PortalLayout", "mode": "quantile_vapi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_vapi_portal_sorted = sorted(round(v * self.DSH_PORTAL_LAYOUT_FACTOR + 2.0, 4) for v in dsh_vapi_portal_values)
        dsh_vapi_portal_k = len(dsh_vapi_portal_sorted) - 1
        dsh_vapi_portal_p25 = dsh_vapi_portal_sorted[int(0.25 * dsh_vapi_portal_k)]
        dsh_vapi_portal_p50 = dsh_vapi_portal_sorted[int(0.50 * dsh_vapi_portal_k)]
        dsh_vapi_portal_p90 = dsh_vapi_portal_sorted[int(0.90 * dsh_vapi_portal_k)]
        return {
            "entity": "PortalLayout",
            "metric": "render_fps",
            "p25": dsh_vapi_portal_p25,
            "p50": dsh_vapi_portal_p50,
            "p90": dsh_vapi_portal_p90,
        }

    def filter_portal_layout_above_vapi(self, min_render_fps: float = 26.5) -> List[DashboardsValidationPipelinePortalLayoutRecord]:
        """Return PortalLayout records in validation_pipeline where render_fps_vapi >= threshold."""
        return [r for r in self._dsh_vapi_portal_registry.values() if r.render_fps_vapi >= min_render_fps]

    def export_portal_layout_snapshot_vapi(self) -> str:
        """Serialize PortalLayout validation_pipeline registry state as JSON snapshot."""
        dsh_vapi_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_vapi_stage,
                "render_fps": r.render_fps_vapi,
                "score": r.compute_portal_layout_score_vapi(),
            }
            for r in self._dsh_vapi_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "validation_pipeline", "entity": "PortalLayout", "rows": dsh_vapi_portal_rows}, indent=2)

@dataclass
class DashboardsValidationPipelineFilterPresetRecord:
    """Business Invariant Validator record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_vapi_stage: str = "BOUND"
    refresh_ms_vapi: float = 5.9
    dsh_vapi_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "vapi", "filter_preset"])
    dsh_vapi_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_vapi(self, weight: float = 1.2) -> float:
        """Evaluate vapi weighted refresh_ms score for FilterPreset."""
        dsh_vapi_filter_raw = (self.refresh_ms_vapi * weight) + 3.9
        dsh_vapi_filter_clamped = max(2.0, min(73.0, dsh_vapi_filter_raw))
        return round(dsh_vapi_filter_clamped, 4)

    def validate_filter_preset_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset validation_pipeline invariants and refresh_ms bounds [2.0, 73.0]."""
        dsh_vapi_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_vapi_filter_issues.append("DSH-vapi-05: missing filter_preset_id")
        if self.refresh_ms_vapi < 2.0 or self.refresh_ms_vapi > 73.0:
            dsh_vapi_filter_issues.append(f"DSH-vapi-05: refresh_ms={self.refresh_ms_vapi} outside [2.0, 73.0]")
        if self.dashboards_vapi_stage not in DSH_VALIDATION_PIPELINE_STATES:
            dsh_vapi_filter_issues.append(f"DSH-vapi-05: invalid stage {self.dashboards_vapi_stage}")
        return len(dsh_vapi_filter_issues) == 0, dsh_vapi_filter_issues


class DashboardsValidationPipelineFilterPresetProcessor:
    """Business Invariant Validator processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 73
    DSH_FILTER_PRESET_FACTOR = 1.2

    def __init__(self):
        self._dsh_vapi_filter_registry: Dict[str, DashboardsValidationPipelineFilterPresetRecord] = {}
        self._dsh_vapi_filter_audit: List[str] = []

    def upsert_filter_preset_vapi(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsValidationPipelineFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in validation_pipeline."""
        dsh_vapi_filter_rec = DashboardsValidationPipelineFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_vapi_stage=stage,
            refresh_ms_vapi=float(value),
        )
        self._dsh_vapi_filter_registry[rec_id] = dsh_vapi_filter_rec
        self._dsh_vapi_filter_audit.append(f"DSH:vapi:FilterPreset:{rec_id}={value:.2f}")
        return dsh_vapi_filter_rec

    def audit_filter_preset_drift(self, dsh_vapi_filter_obs: List[float]) -> Dict[str, Any]:
        """Evaluate FilterPreset threshold drift and integrity digest."""
        dsh_vapi_filter_breaches = [x for x in dsh_vapi_filter_obs if x < 2.0 or x > 73.0]
        dsh_vapi_filter_digest_src = f"DSH:vapi:FilterPreset:{len(dsh_vapi_filter_obs)}:{len(dsh_vapi_filter_breaches)}"
        dsh_vapi_filter_digest = hashlib.sha256(dsh_vapi_filter_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_vapi_filter_ratio = round(len(dsh_vapi_filter_breaches) / float(len(dsh_vapi_filter_obs)), 4) if dsh_vapi_filter_obs else 0.0
        return {
            "entity": "FilterPreset",
            "total": len(dsh_vapi_filter_obs),
            "breaches": len(dsh_vapi_filter_breaches),
            "breach_ratio": dsh_vapi_filter_ratio,
            "digest": dsh_vapi_filter_digest,
        }

    def filter_filter_preset_above_vapi(self, min_refresh_ms: float = 16.0) -> List[DashboardsValidationPipelineFilterPresetRecord]:
        """Return FilterPreset records in validation_pipeline where refresh_ms_vapi >= threshold."""
        return [r for r in self._dsh_vapi_filter_registry.values() if r.refresh_ms_vapi >= min_refresh_ms]

    def export_filter_preset_snapshot_vapi(self) -> str:
        """Serialize FilterPreset validation_pipeline registry state as JSON snapshot."""
        dsh_vapi_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_vapi_stage,
                "refresh_ms": r.refresh_ms_vapi,
                "score": r.compute_filter_preset_score_vapi(),
            }
            for r in self._dsh_vapi_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "validation_pipeline", "entity": "FilterPreset", "rows": dsh_vapi_filter_rows}, indent=2)

@dataclass
class DashboardsValidationPipelineRefreshCursorRecord:
    """Business Invariant Validator record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_vapi_stage: str = "STREAMING"
    series_points_vapi: float = 14.1
    dsh_vapi_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "vapi", "refresh_cursor"])
    dsh_vapi_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_vapi(self, weight: float = 1.37) -> float:
        """Evaluate vapi weighted series_points score for RefreshCursor."""
        dsh_vapi_refres_raw = (self.series_points_vapi * weight) + 1.1
        dsh_vapi_refres_clamped = max(13.0, min(102.0, dsh_vapi_refres_raw))
        return round(dsh_vapi_refres_clamped, 4)

    def validate_refresh_cursor_bounds_vapi(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor validation_pipeline invariants and series_points bounds [13.0, 102.0]."""
        dsh_vapi_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_vapi_refres_issues.append("DSH-vapi-06: missing refresh_cursor_id")
        if self.series_points_vapi < 13.0 or self.series_points_vapi > 102.0:
            dsh_vapi_refres_issues.append(f"DSH-vapi-06: series_points={self.series_points_vapi} outside [13.0, 102.0]")
        if self.dashboards_vapi_stage not in DSH_VALIDATION_PIPELINE_STATES:
            dsh_vapi_refres_issues.append(f"DSH-vapi-06: invalid stage {self.dashboards_vapi_stage}")
        return len(dsh_vapi_refres_issues) == 0, dsh_vapi_refres_issues


class DashboardsValidationPipelineRefreshCursorProcessor:
    """Business Invariant Validator processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 102
    DSH_REFRESH_CURSOR_FACTOR = 1.37

    def __init__(self):
        self._dsh_vapi_refres_registry: Dict[str, DashboardsValidationPipelineRefreshCursorRecord] = {}
        self._dsh_vapi_refres_audit: List[str] = []

    def upsert_refresh_cursor_vapi(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsValidationPipelineRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in validation_pipeline."""
        dsh_vapi_refres_rec = DashboardsValidationPipelineRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_vapi_stage=stage,
            series_points_vapi=float(value),
        )
        self._dsh_vapi_refres_registry[rec_id] = dsh_vapi_refres_rec
        self._dsh_vapi_refres_audit.append(f"DSH:vapi:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_vapi_refres_rec

    def entropy_refresh_cursor_buckets(self, dsh_vapi_refres_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RefreshCursor."""
        if not dsh_vapi_refres_points:
            return {"entity": "RefreshCursor", "mode": "entropy_vapi", "entropy": 0.0, "bins": bins}
        dsh_vapi_refres_lo, dsh_vapi_refres_hi = min(dsh_vapi_refres_points), max(dsh_vapi_refres_points)
        dsh_vapi_refres_span = (dsh_vapi_refres_hi - dsh_vapi_refres_lo) or 1.0
        dsh_vapi_refres_hist = [0] * bins
        for dsh_vapi_refres_p in dsh_vapi_refres_points:
            dsh_vapi_refres_bi = min(bins - 1, int(((dsh_vapi_refres_p - dsh_vapi_refres_lo) / dsh_vapi_refres_span) * bins))
            dsh_vapi_refres_hist[dsh_vapi_refres_bi] += 1
        dsh_vapi_refres_tot = float(len(dsh_vapi_refres_points))
        dsh_vapi_refres_ent = -sum((c / dsh_vapi_refres_tot) * math.log2(c / dsh_vapi_refres_tot) for c in dsh_vapi_refres_hist if c > 0)
        return {
            "entity": "RefreshCursor",
            "bins": dsh_vapi_refres_hist,
            "entropy": round(dsh_vapi_refres_ent, 4),
        }

    def filter_refresh_cursor_above_vapi(self, min_series_points: float = 30.5) -> List[DashboardsValidationPipelineRefreshCursorRecord]:
        """Return RefreshCursor records in validation_pipeline where series_points_vapi >= threshold."""
        return [r for r in self._dsh_vapi_refres_registry.values() if r.series_points_vapi >= min_series_points]

    def export_refresh_cursor_snapshot_vapi(self) -> str:
        """Serialize RefreshCursor validation_pipeline registry state as JSON snapshot."""
        dsh_vapi_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_vapi_stage,
                "series_points": r.series_points_vapi,
                "score": r.compute_refresh_cursor_score_vapi(),
            }
            for r in self._dsh_vapi_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "validation_pipeline", "entity": "RefreshCursor", "rows": dsh_vapi_refres_rows}, indent=2)
