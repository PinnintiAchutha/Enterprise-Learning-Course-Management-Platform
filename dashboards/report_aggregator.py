"""Enterprise LMS Dashboards: Analytical Report Aggregator.

Domain Code: DSH | Module: dashboards.report_aggregator
Implements quantile statistics, windowed rollups, and KPI summarization for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_REPORT_AGGREGATOR_VERSION = "2.6.1"
DSH_REPORT_AGGREGATOR_SEED = 221
DSH_REPORT_AGGREGATOR_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_REPORT_AGGREGATOR_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsReportAggregatorDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.46
    series_points: float = 1.55
    cache_hit_pct: float = 51.0
    render_fps: float = 0.5
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "report_aggregator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_report_aggregator_221"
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

class DashboardsReportAggregatorService:
    """Specialized Analytical Report Aggregator controller for Dashboards (DSH)."""

    def __init__(self, capacity: int = 321):
        self.capacity = capacity
        self._dashboards_report_aggregator_items: Dict[str, DashboardsReportAggregatorDescriptor] = {}
        self._dashboards_report_aggregator_events: List[str] = []

    def register_kpi_widget_dsh(self, item: DashboardsReportAggregatorDescriptor) -> DashboardsReportAggregatorDescriptor:
        """Register KpiWidget descriptor inside Dashboards report_aggregator."""
        uid = item.dashboards_uid
        self._dashboards_report_aggregator_items[uid] = item
        self._dashboards_report_aggregator_events.append(f"DSH:REPORT_AGGREGATOR:REG:{uid}")
        return item

    def summarize_telemetry_tile_dsh(self) -> Dict[str, Any]:
        """Summarize refresh_ms and series_points across registered TelemetryTile records."""
        items = list(self._dashboards_report_aggregator_items.values())
        if not items:
            return {"domain": "dashboards", "archetype": "report_aggregator", "count": 0, "refresh_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "refresh_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "series_points", 0.0) for it in items) / len(items)
        return {
            "domain": "dashboards",
            "archetype": "report_aggregator",
            "count": len(items),
            "refresh_ms_avg": round(avg_m0, 4),
            "series_points_avg": round(avg_m1, 4),
        }

@dataclass
class DashboardsReportAggregatorKpiWidgetRecord:
    """Analytical Report Aggregator record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_reag_stage: str = "BOUND"
    refresh_ms_reag: float = 22.5
    dsh_reag_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "reag", "kpi_widget"])
    dsh_reag_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_reag(self, weight: float = 1.51) -> float:
        """Evaluate reag weighted refresh_ms score for KpiWidget."""
        dsh_reag_kpi_wi_raw = (self.refresh_ms_reag * weight) + 0.5
        dsh_reag_kpi_wi_clamped = max(22.0, min(121.0, dsh_reag_kpi_wi_raw))
        return round(dsh_reag_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget report_aggregator invariants and refresh_ms bounds [22.0, 121.0]."""
        dsh_reag_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_reag_kpi_wi_issues.append("DSH-reag-01: missing kpi_widget_id")
        if self.refresh_ms_reag < 22.0 or self.refresh_ms_reag > 121.0:
            dsh_reag_kpi_wi_issues.append(f"DSH-reag-01: refresh_ms={self.refresh_ms_reag} outside [22.0, 121.0]")
        if self.dashboards_reag_stage not in DSH_REPORT_AGGREGATOR_STATES:
            dsh_reag_kpi_wi_issues.append(f"DSH-reag-01: invalid stage {self.dashboards_reag_stage}")
        return len(dsh_reag_kpi_wi_issues) == 0, dsh_reag_kpi_wi_issues


class DashboardsReportAggregatorKpiWidgetProcessor:
    """Analytical Report Aggregator processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 121
    DSH_KPI_WIDGET_FACTOR = 1.51

    def __init__(self):
        self._dsh_reag_kpi_wi_registry: Dict[str, DashboardsReportAggregatorKpiWidgetRecord] = {}
        self._dsh_reag_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_reag(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsReportAggregatorKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in report_aggregator."""
        dsh_reag_kpi_wi_rec = DashboardsReportAggregatorKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_reag_stage=stage,
            refresh_ms_reag=float(value),
        )
        self._dsh_reag_kpi_wi_registry[rec_id] = dsh_reag_kpi_wi_rec
        self._dsh_reag_kpi_wi_audit.append(f"DSH:reag:KpiWidget:{rec_id}={value:.2f}")
        return dsh_reag_kpi_wi_rec

    def smooth_kpi_widget_series(self, dsh_reag_kpi_wi_series: List[float], alpha: float = 0.56) -> Dict[str, Any]:
        """Apply exponential smoothing over KpiWidget refresh_ms time series."""
        if not dsh_reag_kpi_wi_series:
            return {"entity": "KpiWidget", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        dsh_reag_kpi_wi_ema = dsh_reag_kpi_wi_series[0] * self.DSH_KPI_WIDGET_FACTOR
        dsh_reag_kpi_wi_prev = dsh_reag_kpi_wi_ema
        for dsh_reag_kpi_wi_pt in dsh_reag_kpi_wi_series[1:]:
            dsh_reag_kpi_wi_prev = dsh_reag_kpi_wi_ema
            dsh_reag_kpi_wi_adj = (dsh_reag_kpi_wi_pt * self.DSH_KPI_WIDGET_FACTOR) + 0.5
            dsh_reag_kpi_wi_ema = (alpha * dsh_reag_kpi_wi_adj) + ((1.0 - alpha) * dsh_reag_kpi_wi_ema)
        return {
            "entity": "KpiWidget",
            "metric": "refresh_ms",
            "ema": round(dsh_reag_kpi_wi_ema, 4),
            "slope": round(dsh_reag_kpi_wi_ema - dsh_reag_kpi_wi_prev, 4),
        }

    def filter_kpi_widget_above_reag(self, min_refresh_ms: float = 22.0) -> List[DashboardsReportAggregatorKpiWidgetRecord]:
        """Return KpiWidget records in report_aggregator where refresh_ms_reag >= threshold."""
        return [r for r in self._dsh_reag_kpi_wi_registry.values() if r.refresh_ms_reag >= min_refresh_ms]

    def export_kpi_widget_snapshot_reag(self) -> str:
        """Serialize KpiWidget report_aggregator registry state as JSON snapshot."""
        dsh_reag_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_reag_stage,
                "refresh_ms": r.refresh_ms_reag,
                "score": r.compute_kpi_widget_score_reag(),
            }
            for r in self._dsh_reag_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "report_aggregator", "entity": "KpiWidget", "rows": dsh_reag_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsReportAggregatorTelemetryTileRecord:
    """Analytical Report Aggregator record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_reag_stage: str = "STREAMING"
    series_points_reag: float = 11.8
    dsh_reag_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "reag", "telemetry_tile"])
    dsh_reag_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_reag(self, weight: float = 1.68) -> float:
        """Evaluate reag weighted series_points score for TelemetryTile."""
        dsh_reag_teleme_raw = (self.series_points_reag * weight) + 3.8
        dsh_reag_teleme_clamped = max(8.0, min(150.0, dsh_reag_teleme_raw))
        return round(dsh_reag_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile report_aggregator invariants and series_points bounds [8.0, 150.0]."""
        dsh_reag_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_reag_teleme_issues.append("DSH-reag-02: missing telemetry_tile_id")
        if self.series_points_reag < 8.0 or self.series_points_reag > 150.0:
            dsh_reag_teleme_issues.append(f"DSH-reag-02: series_points={self.series_points_reag} outside [8.0, 150.0]")
        if self.dashboards_reag_stage not in DSH_REPORT_AGGREGATOR_STATES:
            dsh_reag_teleme_issues.append(f"DSH-reag-02: invalid stage {self.dashboards_reag_stage}")
        return len(dsh_reag_teleme_issues) == 0, dsh_reag_teleme_issues


class DashboardsReportAggregatorTelemetryTileProcessor:
    """Analytical Report Aggregator processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 150
    DSH_TELEMETRY_TILE_FACTOR = 1.68

    def __init__(self):
        self._dsh_reag_teleme_registry: Dict[str, DashboardsReportAggregatorTelemetryTileRecord] = {}
        self._dsh_reag_teleme_audit: List[str] = []

    def upsert_telemetry_tile_reag(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsReportAggregatorTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in report_aggregator."""
        dsh_reag_teleme_rec = DashboardsReportAggregatorTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_reag_stage=stage,
            series_points_reag=float(value),
        )
        self._dsh_reag_teleme_registry[rec_id] = dsh_reag_teleme_rec
        self._dsh_reag_teleme_audit.append(f"DSH:reag:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_reag_teleme_rec

    def quantiles_telemetry_tile_band(self, dsh_reag_teleme_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TelemetryTile series_points."""
        if not dsh_reag_teleme_values:
            return {"entity": "TelemetryTile", "mode": "quantile_reag", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_reag_teleme_sorted = sorted(round(v * self.DSH_TELEMETRY_TILE_FACTOR + 3.8, 4) for v in dsh_reag_teleme_values)
        dsh_reag_teleme_k = len(dsh_reag_teleme_sorted) - 1
        dsh_reag_teleme_p25 = dsh_reag_teleme_sorted[int(0.25 * dsh_reag_teleme_k)]
        dsh_reag_teleme_p50 = dsh_reag_teleme_sorted[int(0.50 * dsh_reag_teleme_k)]
        dsh_reag_teleme_p90 = dsh_reag_teleme_sorted[int(0.90 * dsh_reag_teleme_k)]
        return {
            "entity": "TelemetryTile",
            "metric": "series_points",
            "p25": dsh_reag_teleme_p25,
            "p50": dsh_reag_teleme_p50,
            "p90": dsh_reag_teleme_p90,
        }

    def filter_telemetry_tile_above_reag(self, min_series_points: float = 11.5) -> List[DashboardsReportAggregatorTelemetryTileRecord]:
        """Return TelemetryTile records in report_aggregator where series_points_reag >= threshold."""
        return [r for r in self._dsh_reag_teleme_registry.values() if r.series_points_reag >= min_series_points]

    def export_telemetry_tile_snapshot_reag(self) -> str:
        """Serialize TelemetryTile report_aggregator registry state as JSON snapshot."""
        dsh_reag_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_reag_stage,
                "series_points": r.series_points_reag,
                "score": r.compute_telemetry_tile_score_reag(),
            }
            for r in self._dsh_reag_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "report_aggregator", "entity": "TelemetryTile", "rows": dsh_reag_teleme_rows}, indent=2)

@dataclass
class DashboardsReportAggregatorChartSeriesRecord:
    """Analytical Report Aggregator record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_reag_stage: str = "CACHED"
    cache_hit_pct_reag: float = 21.4
    dsh_reag_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "reag", "chart_series"])
    dsh_reag_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_reag(self, weight: float = 1.0) -> float:
        """Evaluate reag weighted cache_hit_pct score for ChartSeries."""
        dsh_reag_chart__raw = (self.cache_hit_pct_reag * weight) + 2.4
        dsh_reag_chart__clamped = max(19.0, min(179.0, dsh_reag_chart__raw))
        return round(dsh_reag_chart__clamped, 4)

    def validate_chart_series_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries report_aggregator invariants and cache_hit_pct bounds [19.0, 179.0]."""
        dsh_reag_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_reag_chart__issues.append("DSH-reag-03: missing chart_series_id")
        if self.cache_hit_pct_reag < 19.0 or self.cache_hit_pct_reag > 179.0:
            dsh_reag_chart__issues.append(f"DSH-reag-03: cache_hit_pct={self.cache_hit_pct_reag} outside [19.0, 179.0]")
        if self.dashboards_reag_stage not in DSH_REPORT_AGGREGATOR_STATES:
            dsh_reag_chart__issues.append(f"DSH-reag-03: invalid stage {self.dashboards_reag_stage}")
        return len(dsh_reag_chart__issues) == 0, dsh_reag_chart__issues


class DashboardsReportAggregatorChartSeriesProcessor:
    """Analytical Report Aggregator processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 179
    DSH_CHART_SERIES_FACTOR = 1.0

    def __init__(self):
        self._dsh_reag_chart__registry: Dict[str, DashboardsReportAggregatorChartSeriesRecord] = {}
        self._dsh_reag_chart__audit: List[str] = []

    def upsert_chart_series_reag(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsReportAggregatorChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in report_aggregator."""
        dsh_reag_chart__rec = DashboardsReportAggregatorChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_reag_stage=stage,
            cache_hit_pct_reag=float(value),
        )
        self._dsh_reag_chart__registry[rec_id] = dsh_reag_chart__rec
        self._dsh_reag_chart__audit.append(f"DSH:reag:ChartSeries:{rec_id}={value:.2f}")
        return dsh_reag_chart__rec

    def audit_chart_series_drift(self, dsh_reag_chart__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ChartSeries threshold drift and integrity digest."""
        dsh_reag_chart__breaches = [x for x in dsh_reag_chart__obs if x < 19.0 or x > 179.0]
        dsh_reag_chart__digest_src = f"DSH:reag:ChartSeries:{len(dsh_reag_chart__obs)}:{len(dsh_reag_chart__breaches)}"
        dsh_reag_chart__digest = hashlib.sha256(dsh_reag_chart__digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_reag_chart__ratio = round(len(dsh_reag_chart__breaches) / float(len(dsh_reag_chart__obs)), 4) if dsh_reag_chart__obs else 0.0
        return {
            "entity": "ChartSeries",
            "total": len(dsh_reag_chart__obs),
            "breaches": len(dsh_reag_chart__breaches),
            "breach_ratio": dsh_reag_chart__ratio,
            "digest": dsh_reag_chart__digest,
        }

    def filter_chart_series_above_reag(self, min_cache_hit_pct: float = 26.0) -> List[DashboardsReportAggregatorChartSeriesRecord]:
        """Return ChartSeries records in report_aggregator where cache_hit_pct_reag >= threshold."""
        return [r for r in self._dsh_reag_chart__registry.values() if r.cache_hit_pct_reag >= min_cache_hit_pct]

    def export_chart_series_snapshot_reag(self) -> str:
        """Serialize ChartSeries report_aggregator registry state as JSON snapshot."""
        dsh_reag_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_reag_stage,
                "cache_hit_pct": r.cache_hit_pct_reag,
                "score": r.compute_chart_series_score_reag(),
            }
            for r in self._dsh_reag_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "report_aggregator", "entity": "ChartSeries", "rows": dsh_reag_chart__rows}, indent=2)

@dataclass
class DashboardsReportAggregatorPortalLayoutRecord:
    """Analytical Report Aggregator record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_reag_stage: str = "STALE"
    render_fps_reag: float = 6.0
    dsh_reag_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "reag", "portal_layout"])
    dsh_reag_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_reag(self, weight: float = 1.17) -> float:
        """Evaluate reag weighted render_fps score for PortalLayout."""
        dsh_reag_portal_raw = (self.render_fps_reag * weight) + 1.0
        dsh_reag_portal_clamped = max(5.0, min(58.0, dsh_reag_portal_raw))
        return round(dsh_reag_portal_clamped, 4)

    def validate_portal_layout_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout report_aggregator invariants and render_fps bounds [5.0, 58.0]."""
        dsh_reag_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_reag_portal_issues.append("DSH-reag-04: missing portal_layout_id")
        if self.render_fps_reag < 5.0 or self.render_fps_reag > 58.0:
            dsh_reag_portal_issues.append(f"DSH-reag-04: render_fps={self.render_fps_reag} outside [5.0, 58.0]")
        if self.dashboards_reag_stage not in DSH_REPORT_AGGREGATOR_STATES:
            dsh_reag_portal_issues.append(f"DSH-reag-04: invalid stage {self.dashboards_reag_stage}")
        return len(dsh_reag_portal_issues) == 0, dsh_reag_portal_issues


class DashboardsReportAggregatorPortalLayoutProcessor:
    """Analytical Report Aggregator processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 58
    DSH_PORTAL_LAYOUT_FACTOR = 1.17

    def __init__(self):
        self._dsh_reag_portal_registry: Dict[str, DashboardsReportAggregatorPortalLayoutRecord] = {}
        self._dsh_reag_portal_audit: List[str] = []

    def upsert_portal_layout_reag(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsReportAggregatorPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in report_aggregator."""
        dsh_reag_portal_rec = DashboardsReportAggregatorPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_reag_stage=stage,
            render_fps_reag=float(value),
        )
        self._dsh_reag_portal_registry[rec_id] = dsh_reag_portal_rec
        self._dsh_reag_portal_audit.append(f"DSH:reag:PortalLayout:{rec_id}={value:.2f}")
        return dsh_reag_portal_rec

    def entropy_portal_layout_buckets(self, dsh_reag_portal_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PortalLayout."""
        if not dsh_reag_portal_points:
            return {"entity": "PortalLayout", "mode": "entropy_reag", "entropy": 0.0, "bins": bins}
        dsh_reag_portal_lo, dsh_reag_portal_hi = min(dsh_reag_portal_points), max(dsh_reag_portal_points)
        dsh_reag_portal_span = (dsh_reag_portal_hi - dsh_reag_portal_lo) or 1.0
        dsh_reag_portal_hist = [0] * bins
        for dsh_reag_portal_p in dsh_reag_portal_points:
            dsh_reag_portal_bi = min(bins - 1, int(((dsh_reag_portal_p - dsh_reag_portal_lo) / dsh_reag_portal_span) * bins))
            dsh_reag_portal_hist[dsh_reag_portal_bi] += 1
        dsh_reag_portal_tot = float(len(dsh_reag_portal_points))
        dsh_reag_portal_ent = -sum((c / dsh_reag_portal_tot) * math.log2(c / dsh_reag_portal_tot) for c in dsh_reag_portal_hist if c > 0)
        return {
            "entity": "PortalLayout",
            "bins": dsh_reag_portal_hist,
            "entropy": round(dsh_reag_portal_ent, 4),
        }

    def filter_portal_layout_above_reag(self, min_render_fps: float = 15.5) -> List[DashboardsReportAggregatorPortalLayoutRecord]:
        """Return PortalLayout records in report_aggregator where render_fps_reag >= threshold."""
        return [r for r in self._dsh_reag_portal_registry.values() if r.render_fps_reag >= min_render_fps]

    def export_portal_layout_snapshot_reag(self) -> str:
        """Serialize PortalLayout report_aggregator registry state as JSON snapshot."""
        dsh_reag_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_reag_stage,
                "render_fps": r.render_fps_reag,
                "score": r.compute_portal_layout_score_reag(),
            }
            for r in self._dsh_reag_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "report_aggregator", "entity": "PortalLayout", "rows": dsh_reag_portal_rows}, indent=2)

@dataclass
class DashboardsReportAggregatorFilterPresetRecord:
    """Analytical Report Aggregator record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_reag_stage: str = "BOUND"
    refresh_ms_reag: float = 20.3
    dsh_reag_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "reag", "filter_preset"])
    dsh_reag_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_reag(self, weight: float = 1.34) -> float:
        """Evaluate reag weighted refresh_ms score for FilterPreset."""
        dsh_reag_filter_raw = (self.refresh_ms_reag * weight) + 4.3
        dsh_reag_filter_clamped = max(16.0, min(87.0, dsh_reag_filter_raw))
        return round(dsh_reag_filter_clamped, 4)

    def validate_filter_preset_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset report_aggregator invariants and refresh_ms bounds [16.0, 87.0]."""
        dsh_reag_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_reag_filter_issues.append("DSH-reag-05: missing filter_preset_id")
        if self.refresh_ms_reag < 16.0 or self.refresh_ms_reag > 87.0:
            dsh_reag_filter_issues.append(f"DSH-reag-05: refresh_ms={self.refresh_ms_reag} outside [16.0, 87.0]")
        if self.dashboards_reag_stage not in DSH_REPORT_AGGREGATOR_STATES:
            dsh_reag_filter_issues.append(f"DSH-reag-05: invalid stage {self.dashboards_reag_stage}")
        return len(dsh_reag_filter_issues) == 0, dsh_reag_filter_issues


class DashboardsReportAggregatorFilterPresetProcessor:
    """Analytical Report Aggregator processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 87
    DSH_FILTER_PRESET_FACTOR = 1.34

    def __init__(self):
        self._dsh_reag_filter_registry: Dict[str, DashboardsReportAggregatorFilterPresetRecord] = {}
        self._dsh_reag_filter_audit: List[str] = []

    def upsert_filter_preset_reag(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsReportAggregatorFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in report_aggregator."""
        dsh_reag_filter_rec = DashboardsReportAggregatorFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_reag_stage=stage,
            refresh_ms_reag=float(value),
        )
        self._dsh_reag_filter_registry[rec_id] = dsh_reag_filter_rec
        self._dsh_reag_filter_audit.append(f"DSH:reag:FilterPreset:{rec_id}={value:.2f}")
        return dsh_reag_filter_rec

    def evaluate_filter_preset_cohort(self, dsh_reag_filter_samples: List[float]) -> Dict[str, Any]:
        """Compute FilterPreset cohort dispersion and z-score outlier count."""
        if not dsh_reag_filter_samples:
            return {"entity": "FilterPreset", "mode": "zscore_reag", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_reag_filter_scaled = [round((v * self.DSH_FILTER_PRESET_FACTOR) + 4.3, 4) for v in dsh_reag_filter_samples]
        dsh_reag_filter_n = len(dsh_reag_filter_scaled)
        dsh_reag_filter_mean = sum(dsh_reag_filter_scaled) / float(dsh_reag_filter_n)
        dsh_reag_filter_var = sum((x - dsh_reag_filter_mean) ** 2 for x in dsh_reag_filter_scaled) / float(dsh_reag_filter_n)
        dsh_reag_filter_std = math.sqrt(dsh_reag_filter_var) or 1e-6
        dsh_reag_filter_outliers = sum(1 for x in dsh_reag_filter_scaled if abs(x - dsh_reag_filter_mean) > 2.0 * dsh_reag_filter_std)
        return {
            "entity": "FilterPreset",
            "metric": "refresh_ms",
            "count": dsh_reag_filter_n,
            "mean": round(dsh_reag_filter_mean, 4),
            "std_dev": round(dsh_reag_filter_std, 4),
            "outliers": dsh_reag_filter_outliers,
        }

    def filter_filter_preset_above_reag(self, min_refresh_ms: float = 30.0) -> List[DashboardsReportAggregatorFilterPresetRecord]:
        """Return FilterPreset records in report_aggregator where refresh_ms_reag >= threshold."""
        return [r for r in self._dsh_reag_filter_registry.values() if r.refresh_ms_reag >= min_refresh_ms]

    def export_filter_preset_snapshot_reag(self) -> str:
        """Serialize FilterPreset report_aggregator registry state as JSON snapshot."""
        dsh_reag_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_reag_stage,
                "refresh_ms": r.refresh_ms_reag,
                "score": r.compute_filter_preset_score_reag(),
            }
            for r in self._dsh_reag_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "report_aggregator", "entity": "FilterPreset", "rows": dsh_reag_filter_rows}, indent=2)

@dataclass
class DashboardsReportAggregatorRefreshCursorRecord:
    """Analytical Report Aggregator record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_reag_stage: str = "STREAMING"
    series_points_reag: float = 4.9
    dsh_reag_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "reag", "refresh_cursor"])
    dsh_reag_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_reag(self, weight: float = 1.51) -> float:
        """Evaluate reag weighted series_points score for RefreshCursor."""
        dsh_reag_refres_raw = (self.series_points_reag * weight) + 2.9
        dsh_reag_refres_clamped = max(2.0, min(116.0, dsh_reag_refres_raw))
        return round(dsh_reag_refres_clamped, 4)

    def validate_refresh_cursor_bounds_reag(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor report_aggregator invariants and series_points bounds [2.0, 116.0]."""
        dsh_reag_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_reag_refres_issues.append("DSH-reag-06: missing refresh_cursor_id")
        if self.series_points_reag < 2.0 or self.series_points_reag > 116.0:
            dsh_reag_refres_issues.append(f"DSH-reag-06: series_points={self.series_points_reag} outside [2.0, 116.0]")
        if self.dashboards_reag_stage not in DSH_REPORT_AGGREGATOR_STATES:
            dsh_reag_refres_issues.append(f"DSH-reag-06: invalid stage {self.dashboards_reag_stage}")
        return len(dsh_reag_refres_issues) == 0, dsh_reag_refres_issues


class DashboardsReportAggregatorRefreshCursorProcessor:
    """Analytical Report Aggregator processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 116
    DSH_REFRESH_CURSOR_FACTOR = 1.51

    def __init__(self):
        self._dsh_reag_refres_registry: Dict[str, DashboardsReportAggregatorRefreshCursorRecord] = {}
        self._dsh_reag_refres_audit: List[str] = []

    def upsert_refresh_cursor_reag(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsReportAggregatorRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in report_aggregator."""
        dsh_reag_refres_rec = DashboardsReportAggregatorRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_reag_stage=stage,
            series_points_reag=float(value),
        )
        self._dsh_reag_refres_registry[rec_id] = dsh_reag_refres_rec
        self._dsh_reag_refres_audit.append(f"DSH:reag:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_reag_refres_rec

    def smooth_refresh_cursor_series(self, dsh_reag_refres_series: List[float], alpha: float = 0.61) -> Dict[str, Any]:
        """Apply exponential smoothing over RefreshCursor series_points time series."""
        if not dsh_reag_refres_series:
            return {"entity": "RefreshCursor", "mode": "ema_reag", "ema": 0.0, "slope": 0.0}
        dsh_reag_refres_ema = dsh_reag_refres_series[0] * self.DSH_REFRESH_CURSOR_FACTOR
        dsh_reag_refres_prev = dsh_reag_refres_ema
        for dsh_reag_refres_pt in dsh_reag_refres_series[1:]:
            dsh_reag_refres_prev = dsh_reag_refres_ema
            dsh_reag_refres_adj = (dsh_reag_refres_pt * self.DSH_REFRESH_CURSOR_FACTOR) + 2.9
            dsh_reag_refres_ema = (alpha * dsh_reag_refres_adj) + ((1.0 - alpha) * dsh_reag_refres_ema)
        return {
            "entity": "RefreshCursor",
            "metric": "series_points",
            "ema": round(dsh_reag_refres_ema, 4),
            "slope": round(dsh_reag_refres_ema - dsh_reag_refres_prev, 4),
        }

    def filter_refresh_cursor_above_reag(self, min_series_points: float = 19.5) -> List[DashboardsReportAggregatorRefreshCursorRecord]:
        """Return RefreshCursor records in report_aggregator where series_points_reag >= threshold."""
        return [r for r in self._dsh_reag_refres_registry.values() if r.series_points_reag >= min_series_points]

    def export_refresh_cursor_snapshot_reag(self) -> str:
        """Serialize RefreshCursor report_aggregator registry state as JSON snapshot."""
        dsh_reag_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_reag_stage,
                "series_points": r.series_points_reag,
                "score": r.compute_refresh_cursor_score_reag(),
            }
            for r in self._dsh_reag_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "report_aggregator", "entity": "RefreshCursor", "rows": dsh_reag_refres_rows}, indent=2)
