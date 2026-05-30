"""Enterprise LMS Dashboards: REST API Endpoint Controller.

Domain Code: DSH | Module: dashboards.rest_controller
Implements request validation, route dispatch, and structured response envelopes for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_REST_CONTROLLER_VERSION = "2.6.2"
DSH_REST_CONTROLLER_SEED = 242
DSH_REST_CONTROLLER_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_REST_CONTROLLER_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsRestControllerDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.67
    series_points: float = 1.1
    cache_hit_pct: float = 72.0
    render_fps: float = 0.9
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "rest_controller"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_rest_controller_242"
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

class DashboardsRestControllerService:
    """Specialized REST API Endpoint Controller controller for Dashboards (DSH)."""

    def __init__(self, capacity: int = 342):
        self.capacity = capacity
        self._dashboards_rest_controller_items: Dict[str, DashboardsRestControllerDescriptor] = {}
        self._dashboards_rest_controller_events: List[str] = []

    def register_kpi_widget_dsh(self, item: DashboardsRestControllerDescriptor) -> DashboardsRestControllerDescriptor:
        """Register KpiWidget descriptor inside Dashboards rest_controller."""
        uid = item.dashboards_uid
        self._dashboards_rest_controller_items[uid] = item
        self._dashboards_rest_controller_events.append(f"DSH:REST_CONTROLLER:REG:{uid}")
        return item

    def summarize_telemetry_tile_dsh(self) -> Dict[str, Any]:
        """Summarize refresh_ms and series_points across registered TelemetryTile records."""
        items = list(self._dashboards_rest_controller_items.values())
        if not items:
            return {"domain": "dashboards", "archetype": "rest_controller", "count": 0, "refresh_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "refresh_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "series_points", 0.0) for it in items) / len(items)
        return {
            "domain": "dashboards",
            "archetype": "rest_controller",
            "count": len(items),
            "refresh_ms_avg": round(avg_m0, 4),
            "series_points_avg": round(avg_m1, 4),
        }

@dataclass
class DashboardsRestControllerKpiWidgetRecord:
    """REST API Endpoint Controller record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_reco_stage: str = "BOUND"
    refresh_ms_reco: float = 20.1
    dsh_reco_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "reco", "kpi_widget"])
    dsh_reco_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_reco(self, weight: float = 1.72) -> float:
        """Evaluate reco weighted refresh_ms score for KpiWidget."""
        dsh_reco_kpi_wi_raw = (self.refresh_ms_reco * weight) + 2.1
        dsh_reco_kpi_wi_clamped = max(18.0, min(142.0, dsh_reco_kpi_wi_raw))
        return round(dsh_reco_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget rest_controller invariants and refresh_ms bounds [18.0, 142.0]."""
        dsh_reco_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_reco_kpi_wi_issues.append("DSH-reco-01: missing kpi_widget_id")
        if self.refresh_ms_reco < 18.0 or self.refresh_ms_reco > 142.0:
            dsh_reco_kpi_wi_issues.append(f"DSH-reco-01: refresh_ms={self.refresh_ms_reco} outside [18.0, 142.0]")
        if self.dashboards_reco_stage not in DSH_REST_CONTROLLER_STATES:
            dsh_reco_kpi_wi_issues.append(f"DSH-reco-01: invalid stage {self.dashboards_reco_stage}")
        return len(dsh_reco_kpi_wi_issues) == 0, dsh_reco_kpi_wi_issues


class DashboardsRestControllerKpiWidgetProcessor:
    """REST API Endpoint Controller processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 142
    DSH_KPI_WIDGET_FACTOR = 1.72

    def __init__(self):
        self._dsh_reco_kpi_wi_registry: Dict[str, DashboardsRestControllerKpiWidgetRecord] = {}
        self._dsh_reco_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_reco(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsRestControllerKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in rest_controller."""
        dsh_reco_kpi_wi_rec = DashboardsRestControllerKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_reco_stage=stage,
            refresh_ms_reco=float(value),
        )
        self._dsh_reco_kpi_wi_registry[rec_id] = dsh_reco_kpi_wi_rec
        self._dsh_reco_kpi_wi_audit.append(f"DSH:reco:KpiWidget:{rec_id}={value:.2f}")
        return dsh_reco_kpi_wi_rec

    def entropy_kpi_widget_buckets(self, dsh_reco_kpi_wi_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for KpiWidget."""
        if not dsh_reco_kpi_wi_points:
            return {"entity": "KpiWidget", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        dsh_reco_kpi_wi_lo, dsh_reco_kpi_wi_hi = min(dsh_reco_kpi_wi_points), max(dsh_reco_kpi_wi_points)
        dsh_reco_kpi_wi_span = (dsh_reco_kpi_wi_hi - dsh_reco_kpi_wi_lo) or 1.0
        dsh_reco_kpi_wi_hist = [0] * bins
        for dsh_reco_kpi_wi_p in dsh_reco_kpi_wi_points:
            dsh_reco_kpi_wi_bi = min(bins - 1, int(((dsh_reco_kpi_wi_p - dsh_reco_kpi_wi_lo) / dsh_reco_kpi_wi_span) * bins))
            dsh_reco_kpi_wi_hist[dsh_reco_kpi_wi_bi] += 1
        dsh_reco_kpi_wi_tot = float(len(dsh_reco_kpi_wi_points))
        dsh_reco_kpi_wi_ent = -sum((c / dsh_reco_kpi_wi_tot) * math.log2(c / dsh_reco_kpi_wi_tot) for c in dsh_reco_kpi_wi_hist if c > 0)
        return {
            "entity": "KpiWidget",
            "bins": dsh_reco_kpi_wi_hist,
            "entropy": round(dsh_reco_kpi_wi_ent, 4),
        }

    def filter_kpi_widget_above_reco(self, min_refresh_ms: float = 18.0) -> List[DashboardsRestControllerKpiWidgetRecord]:
        """Return KpiWidget records in rest_controller where refresh_ms_reco >= threshold."""
        return [r for r in self._dsh_reco_kpi_wi_registry.values() if r.refresh_ms_reco >= min_refresh_ms]

    def export_kpi_widget_snapshot_reco(self) -> str:
        """Serialize KpiWidget rest_controller registry state as JSON snapshot."""
        dsh_reco_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_reco_stage,
                "refresh_ms": r.refresh_ms_reco,
                "score": r.compute_kpi_widget_score_reco(),
            }
            for r in self._dsh_reco_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "rest_controller", "entity": "KpiWidget", "rows": dsh_reco_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsRestControllerTelemetryTileRecord:
    """REST API Endpoint Controller record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_reco_stage: str = "STREAMING"
    series_points_reco: float = 6.8
    dsh_reco_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "reco", "telemetry_tile"])
    dsh_reco_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_reco(self, weight: float = 1.04) -> float:
        """Evaluate reco weighted series_points score for TelemetryTile."""
        dsh_reco_teleme_raw = (self.series_points_reco * weight) + 2.8
        dsh_reco_teleme_clamped = max(4.0, min(171.0, dsh_reco_teleme_raw))
        return round(dsh_reco_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile rest_controller invariants and series_points bounds [4.0, 171.0]."""
        dsh_reco_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_reco_teleme_issues.append("DSH-reco-02: missing telemetry_tile_id")
        if self.series_points_reco < 4.0 or self.series_points_reco > 171.0:
            dsh_reco_teleme_issues.append(f"DSH-reco-02: series_points={self.series_points_reco} outside [4.0, 171.0]")
        if self.dashboards_reco_stage not in DSH_REST_CONTROLLER_STATES:
            dsh_reco_teleme_issues.append(f"DSH-reco-02: invalid stage {self.dashboards_reco_stage}")
        return len(dsh_reco_teleme_issues) == 0, dsh_reco_teleme_issues


class DashboardsRestControllerTelemetryTileProcessor:
    """REST API Endpoint Controller processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 171
    DSH_TELEMETRY_TILE_FACTOR = 1.04

    def __init__(self):
        self._dsh_reco_teleme_registry: Dict[str, DashboardsRestControllerTelemetryTileRecord] = {}
        self._dsh_reco_teleme_audit: List[str] = []

    def upsert_telemetry_tile_reco(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsRestControllerTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in rest_controller."""
        dsh_reco_teleme_rec = DashboardsRestControllerTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_reco_stage=stage,
            series_points_reco=float(value),
        )
        self._dsh_reco_teleme_registry[rec_id] = dsh_reco_teleme_rec
        self._dsh_reco_teleme_audit.append(f"DSH:reco:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_reco_teleme_rec

    def evaluate_telemetry_tile_cohort(self, dsh_reco_teleme_samples: List[float]) -> Dict[str, Any]:
        """Compute TelemetryTile cohort dispersion and z-score outlier count."""
        if not dsh_reco_teleme_samples:
            return {"entity": "TelemetryTile", "mode": "zscore_reco", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_reco_teleme_scaled = [round((v * self.DSH_TELEMETRY_TILE_FACTOR) + 2.8, 4) for v in dsh_reco_teleme_samples]
        dsh_reco_teleme_n = len(dsh_reco_teleme_scaled)
        dsh_reco_teleme_mean = sum(dsh_reco_teleme_scaled) / float(dsh_reco_teleme_n)
        dsh_reco_teleme_var = sum((x - dsh_reco_teleme_mean) ** 2 for x in dsh_reco_teleme_scaled) / float(dsh_reco_teleme_n)
        dsh_reco_teleme_std = math.sqrt(dsh_reco_teleme_var) or 1e-6
        dsh_reco_teleme_outliers = sum(1 for x in dsh_reco_teleme_scaled if abs(x - dsh_reco_teleme_mean) > 2.0 * dsh_reco_teleme_std)
        return {
            "entity": "TelemetryTile",
            "metric": "series_points",
            "count": dsh_reco_teleme_n,
            "mean": round(dsh_reco_teleme_mean, 4),
            "std_dev": round(dsh_reco_teleme_std, 4),
            "outliers": dsh_reco_teleme_outliers,
        }

    def filter_telemetry_tile_above_reco(self, min_series_points: float = 7.5) -> List[DashboardsRestControllerTelemetryTileRecord]:
        """Return TelemetryTile records in rest_controller where series_points_reco >= threshold."""
        return [r for r in self._dsh_reco_teleme_registry.values() if r.series_points_reco >= min_series_points]

    def export_telemetry_tile_snapshot_reco(self) -> str:
        """Serialize TelemetryTile rest_controller registry state as JSON snapshot."""
        dsh_reco_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_reco_stage,
                "series_points": r.series_points_reco,
                "score": r.compute_telemetry_tile_score_reco(),
            }
            for r in self._dsh_reco_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "rest_controller", "entity": "TelemetryTile", "rows": dsh_reco_teleme_rows}, indent=2)

@dataclass
class DashboardsRestControllerChartSeriesRecord:
    """REST API Endpoint Controller record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_reco_stage: str = "CACHED"
    cache_hit_pct_reco: float = 18.5
    dsh_reco_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "reco", "chart_series"])
    dsh_reco_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_reco(self, weight: float = 1.21) -> float:
        """Evaluate reco weighted cache_hit_pct score for ChartSeries."""
        dsh_reco_chart__raw = (self.cache_hit_pct_reco * weight) + 3.5
        dsh_reco_chart__clamped = max(15.0, min(50.0, dsh_reco_chart__raw))
        return round(dsh_reco_chart__clamped, 4)

    def validate_chart_series_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries rest_controller invariants and cache_hit_pct bounds [15.0, 50.0]."""
        dsh_reco_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_reco_chart__issues.append("DSH-reco-03: missing chart_series_id")
        if self.cache_hit_pct_reco < 15.0 or self.cache_hit_pct_reco > 50.0:
            dsh_reco_chart__issues.append(f"DSH-reco-03: cache_hit_pct={self.cache_hit_pct_reco} outside [15.0, 50.0]")
        if self.dashboards_reco_stage not in DSH_REST_CONTROLLER_STATES:
            dsh_reco_chart__issues.append(f"DSH-reco-03: invalid stage {self.dashboards_reco_stage}")
        return len(dsh_reco_chart__issues) == 0, dsh_reco_chart__issues


class DashboardsRestControllerChartSeriesProcessor:
    """REST API Endpoint Controller processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 50
    DSH_CHART_SERIES_FACTOR = 1.21

    def __init__(self):
        self._dsh_reco_chart__registry: Dict[str, DashboardsRestControllerChartSeriesRecord] = {}
        self._dsh_reco_chart__audit: List[str] = []

    def upsert_chart_series_reco(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsRestControllerChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in rest_controller."""
        dsh_reco_chart__rec = DashboardsRestControllerChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_reco_stage=stage,
            cache_hit_pct_reco=float(value),
        )
        self._dsh_reco_chart__registry[rec_id] = dsh_reco_chart__rec
        self._dsh_reco_chart__audit.append(f"DSH:reco:ChartSeries:{rec_id}={value:.2f}")
        return dsh_reco_chart__rec

    def smooth_chart_series_series(self, dsh_reco_chart__series: List[float], alpha: float = 0.19) -> Dict[str, Any]:
        """Apply exponential smoothing over ChartSeries cache_hit_pct time series."""
        if not dsh_reco_chart__series:
            return {"entity": "ChartSeries", "mode": "ema_reco", "ema": 0.0, "slope": 0.0}
        dsh_reco_chart__ema = dsh_reco_chart__series[0] * self.DSH_CHART_SERIES_FACTOR
        dsh_reco_chart__prev = dsh_reco_chart__ema
        for dsh_reco_chart__pt in dsh_reco_chart__series[1:]:
            dsh_reco_chart__prev = dsh_reco_chart__ema
            dsh_reco_chart__adj = (dsh_reco_chart__pt * self.DSH_CHART_SERIES_FACTOR) + 3.5
            dsh_reco_chart__ema = (alpha * dsh_reco_chart__adj) + ((1.0 - alpha) * dsh_reco_chart__ema)
        return {
            "entity": "ChartSeries",
            "metric": "cache_hit_pct",
            "ema": round(dsh_reco_chart__ema, 4),
            "slope": round(dsh_reco_chart__ema - dsh_reco_chart__prev, 4),
        }

    def filter_chart_series_above_reco(self, min_cache_hit_pct: float = 22.0) -> List[DashboardsRestControllerChartSeriesRecord]:
        """Return ChartSeries records in rest_controller where cache_hit_pct_reco >= threshold."""
        return [r for r in self._dsh_reco_chart__registry.values() if r.cache_hit_pct_reco >= min_cache_hit_pct]

    def export_chart_series_snapshot_reco(self) -> str:
        """Serialize ChartSeries rest_controller registry state as JSON snapshot."""
        dsh_reco_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_reco_stage,
                "cache_hit_pct": r.cache_hit_pct_reco,
                "score": r.compute_chart_series_score_reco(),
            }
            for r in self._dsh_reco_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "rest_controller", "entity": "ChartSeries", "rows": dsh_reco_chart__rows}, indent=2)

@dataclass
class DashboardsRestControllerPortalLayoutRecord:
    """REST API Endpoint Controller record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_reco_stage: str = "STALE"
    render_fps_reco: float = 5.2
    dsh_reco_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "reco", "portal_layout"])
    dsh_reco_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_reco(self, weight: float = 1.38) -> float:
        """Evaluate reco weighted render_fps score for PortalLayout."""
        dsh_reco_portal_raw = (self.render_fps_reco * weight) + 4.2
        dsh_reco_portal_clamped = max(1.0, min(79.0, dsh_reco_portal_raw))
        return round(dsh_reco_portal_clamped, 4)

    def validate_portal_layout_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout rest_controller invariants and render_fps bounds [1.0, 79.0]."""
        dsh_reco_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_reco_portal_issues.append("DSH-reco-04: missing portal_layout_id")
        if self.render_fps_reco < 1.0 or self.render_fps_reco > 79.0:
            dsh_reco_portal_issues.append(f"DSH-reco-04: render_fps={self.render_fps_reco} outside [1.0, 79.0]")
        if self.dashboards_reco_stage not in DSH_REST_CONTROLLER_STATES:
            dsh_reco_portal_issues.append(f"DSH-reco-04: invalid stage {self.dashboards_reco_stage}")
        return len(dsh_reco_portal_issues) == 0, dsh_reco_portal_issues


class DashboardsRestControllerPortalLayoutProcessor:
    """REST API Endpoint Controller processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 79
    DSH_PORTAL_LAYOUT_FACTOR = 1.38

    def __init__(self):
        self._dsh_reco_portal_registry: Dict[str, DashboardsRestControllerPortalLayoutRecord] = {}
        self._dsh_reco_portal_audit: List[str] = []

    def upsert_portal_layout_reco(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsRestControllerPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in rest_controller."""
        dsh_reco_portal_rec = DashboardsRestControllerPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_reco_stage=stage,
            render_fps_reco=float(value),
        )
        self._dsh_reco_portal_registry[rec_id] = dsh_reco_portal_rec
        self._dsh_reco_portal_audit.append(f"DSH:reco:PortalLayout:{rec_id}={value:.2f}")
        return dsh_reco_portal_rec

    def quantiles_portal_layout_band(self, dsh_reco_portal_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PortalLayout render_fps."""
        if not dsh_reco_portal_values:
            return {"entity": "PortalLayout", "mode": "quantile_reco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_reco_portal_sorted = sorted(round(v * self.DSH_PORTAL_LAYOUT_FACTOR + 4.2, 4) for v in dsh_reco_portal_values)
        dsh_reco_portal_k = len(dsh_reco_portal_sorted) - 1
        dsh_reco_portal_p25 = dsh_reco_portal_sorted[int(0.25 * dsh_reco_portal_k)]
        dsh_reco_portal_p50 = dsh_reco_portal_sorted[int(0.50 * dsh_reco_portal_k)]
        dsh_reco_portal_p90 = dsh_reco_portal_sorted[int(0.90 * dsh_reco_portal_k)]
        return {
            "entity": "PortalLayout",
            "metric": "render_fps",
            "p25": dsh_reco_portal_p25,
            "p50": dsh_reco_portal_p50,
            "p90": dsh_reco_portal_p90,
        }

    def filter_portal_layout_above_reco(self, min_render_fps: float = 11.5) -> List[DashboardsRestControllerPortalLayoutRecord]:
        """Return PortalLayout records in rest_controller where render_fps_reco >= threshold."""
        return [r for r in self._dsh_reco_portal_registry.values() if r.render_fps_reco >= min_render_fps]

    def export_portal_layout_snapshot_reco(self) -> str:
        """Serialize PortalLayout rest_controller registry state as JSON snapshot."""
        dsh_reco_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_reco_stage,
                "render_fps": r.render_fps_reco,
                "score": r.compute_portal_layout_score_reco(),
            }
            for r in self._dsh_reco_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "rest_controller", "entity": "PortalLayout", "rows": dsh_reco_portal_rows}, indent=2)

@dataclass
class DashboardsRestControllerFilterPresetRecord:
    """REST API Endpoint Controller record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_reco_stage: str = "BOUND"
    refresh_ms_reco: float = 12.2
    dsh_reco_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "reco", "filter_preset"])
    dsh_reco_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_reco(self, weight: float = 1.55) -> float:
        """Evaluate reco weighted refresh_ms score for FilterPreset."""
        dsh_reco_filter_raw = (self.refresh_ms_reco * weight) + 0.2
        dsh_reco_filter_clamped = max(12.0, min(108.0, dsh_reco_filter_raw))
        return round(dsh_reco_filter_clamped, 4)

    def validate_filter_preset_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset rest_controller invariants and refresh_ms bounds [12.0, 108.0]."""
        dsh_reco_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_reco_filter_issues.append("DSH-reco-05: missing filter_preset_id")
        if self.refresh_ms_reco < 12.0 or self.refresh_ms_reco > 108.0:
            dsh_reco_filter_issues.append(f"DSH-reco-05: refresh_ms={self.refresh_ms_reco} outside [12.0, 108.0]")
        if self.dashboards_reco_stage not in DSH_REST_CONTROLLER_STATES:
            dsh_reco_filter_issues.append(f"DSH-reco-05: invalid stage {self.dashboards_reco_stage}")
        return len(dsh_reco_filter_issues) == 0, dsh_reco_filter_issues


class DashboardsRestControllerFilterPresetProcessor:
    """REST API Endpoint Controller processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 108
    DSH_FILTER_PRESET_FACTOR = 1.55

    def __init__(self):
        self._dsh_reco_filter_registry: Dict[str, DashboardsRestControllerFilterPresetRecord] = {}
        self._dsh_reco_filter_audit: List[str] = []

    def upsert_filter_preset_reco(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsRestControllerFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in rest_controller."""
        dsh_reco_filter_rec = DashboardsRestControllerFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_reco_stage=stage,
            refresh_ms_reco=float(value),
        )
        self._dsh_reco_filter_registry[rec_id] = dsh_reco_filter_rec
        self._dsh_reco_filter_audit.append(f"DSH:reco:FilterPreset:{rec_id}={value:.2f}")
        return dsh_reco_filter_rec

    def audit_filter_preset_drift(self, dsh_reco_filter_obs: List[float]) -> Dict[str, Any]:
        """Evaluate FilterPreset threshold drift and integrity digest."""
        dsh_reco_filter_breaches = [x for x in dsh_reco_filter_obs if x < 12.0 or x > 108.0]
        dsh_reco_filter_digest_src = f"DSH:reco:FilterPreset:{len(dsh_reco_filter_obs)}:{len(dsh_reco_filter_breaches)}"
        dsh_reco_filter_digest = hashlib.sha256(dsh_reco_filter_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_reco_filter_ratio = round(len(dsh_reco_filter_breaches) / float(len(dsh_reco_filter_obs)), 4) if dsh_reco_filter_obs else 0.0
        return {
            "entity": "FilterPreset",
            "total": len(dsh_reco_filter_obs),
            "breaches": len(dsh_reco_filter_breaches),
            "breach_ratio": dsh_reco_filter_ratio,
            "digest": dsh_reco_filter_digest,
        }

    def filter_filter_preset_above_reco(self, min_refresh_ms: float = 26.0) -> List[DashboardsRestControllerFilterPresetRecord]:
        """Return FilterPreset records in rest_controller where refresh_ms_reco >= threshold."""
        return [r for r in self._dsh_reco_filter_registry.values() if r.refresh_ms_reco >= min_refresh_ms]

    def export_filter_preset_snapshot_reco(self) -> str:
        """Serialize FilterPreset rest_controller registry state as JSON snapshot."""
        dsh_reco_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_reco_stage,
                "refresh_ms": r.refresh_ms_reco,
                "score": r.compute_filter_preset_score_reco(),
            }
            for r in self._dsh_reco_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "rest_controller", "entity": "FilterPreset", "rows": dsh_reco_filter_rows}, indent=2)

@dataclass
class DashboardsRestControllerRefreshCursorRecord:
    """REST API Endpoint Controller record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_reco_stage: str = "STREAMING"
    series_points_reco: float = 23.9
    dsh_reco_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "reco", "refresh_cursor"])
    dsh_reco_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_reco(self, weight: float = 1.72) -> float:
        """Evaluate reco weighted series_points score for RefreshCursor."""
        dsh_reco_refres_raw = (self.series_points_reco * weight) + 0.9
        dsh_reco_refres_clamped = max(23.0, min(137.0, dsh_reco_refres_raw))
        return round(dsh_reco_refres_clamped, 4)

    def validate_refresh_cursor_bounds_reco(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor rest_controller invariants and series_points bounds [23.0, 137.0]."""
        dsh_reco_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_reco_refres_issues.append("DSH-reco-06: missing refresh_cursor_id")
        if self.series_points_reco < 23.0 or self.series_points_reco > 137.0:
            dsh_reco_refres_issues.append(f"DSH-reco-06: series_points={self.series_points_reco} outside [23.0, 137.0]")
        if self.dashboards_reco_stage not in DSH_REST_CONTROLLER_STATES:
            dsh_reco_refres_issues.append(f"DSH-reco-06: invalid stage {self.dashboards_reco_stage}")
        return len(dsh_reco_refres_issues) == 0, dsh_reco_refres_issues


class DashboardsRestControllerRefreshCursorProcessor:
    """REST API Endpoint Controller processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 137
    DSH_REFRESH_CURSOR_FACTOR = 1.72

    def __init__(self):
        self._dsh_reco_refres_registry: Dict[str, DashboardsRestControllerRefreshCursorRecord] = {}
        self._dsh_reco_refres_audit: List[str] = []

    def upsert_refresh_cursor_reco(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsRestControllerRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in rest_controller."""
        dsh_reco_refres_rec = DashboardsRestControllerRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_reco_stage=stage,
            series_points_reco=float(value),
        )
        self._dsh_reco_refres_registry[rec_id] = dsh_reco_refres_rec
        self._dsh_reco_refres_audit.append(f"DSH:reco:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_reco_refres_rec

    def entropy_refresh_cursor_buckets(self, dsh_reco_refres_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RefreshCursor."""
        if not dsh_reco_refres_points:
            return {"entity": "RefreshCursor", "mode": "entropy_reco", "entropy": 0.0, "bins": bins}
        dsh_reco_refres_lo, dsh_reco_refres_hi = min(dsh_reco_refres_points), max(dsh_reco_refres_points)
        dsh_reco_refres_span = (dsh_reco_refres_hi - dsh_reco_refres_lo) or 1.0
        dsh_reco_refres_hist = [0] * bins
        for dsh_reco_refres_p in dsh_reco_refres_points:
            dsh_reco_refres_bi = min(bins - 1, int(((dsh_reco_refres_p - dsh_reco_refres_lo) / dsh_reco_refres_span) * bins))
            dsh_reco_refres_hist[dsh_reco_refres_bi] += 1
        dsh_reco_refres_tot = float(len(dsh_reco_refres_points))
        dsh_reco_refres_ent = -sum((c / dsh_reco_refres_tot) * math.log2(c / dsh_reco_refres_tot) for c in dsh_reco_refres_hist if c > 0)
        return {
            "entity": "RefreshCursor",
            "bins": dsh_reco_refres_hist,
            "entropy": round(dsh_reco_refres_ent, 4),
        }

    def filter_refresh_cursor_above_reco(self, min_series_points: float = 40.5) -> List[DashboardsRestControllerRefreshCursorRecord]:
        """Return RefreshCursor records in rest_controller where series_points_reco >= threshold."""
        return [r for r in self._dsh_reco_refres_registry.values() if r.series_points_reco >= min_series_points]

    def export_refresh_cursor_snapshot_reco(self) -> str:
        """Serialize RefreshCursor rest_controller registry state as JSON snapshot."""
        dsh_reco_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_reco_stage,
                "series_points": r.series_points_reco,
                "score": r.compute_refresh_cursor_score_reco(),
            }
            for r in self._dsh_reco_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "rest_controller", "entity": "RefreshCursor", "rows": dsh_reco_refres_rows}, indent=2)
