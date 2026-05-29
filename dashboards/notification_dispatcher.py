"""Enterprise LMS Dashboards: Alert & Notification Dispatcher.

Domain Code: DSH | Module: dashboards.notification_dispatcher
Implements channel routing, quiet-hour deferral, and digest batching for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_NOTIFICATION_DISPATCHER_VERSION = "2.6.8"
DSH_NOTIFICATION_DISPATCHER_SEED = 298
DSH_NOTIFICATION_DISPATCHER_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_NOTIFICATION_DISPATCHER_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsNotificationDispatcherDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.73
    series_points: float = 2.4
    cache_hit_pct: float = 38.0
    render_fps: float = 1.4
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "notification_dispatcher"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_notification_dispatcher_298"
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

class DashboardsNotificationDispatcherService:
    """Specialized Alert & Notification Dispatcher controller for Dashboards (DSH)."""

    def __init__(self, capacity: int = 398):
        self.capacity = capacity
        self._dashboards_notification_dispatcher_items: Dict[str, DashboardsNotificationDispatcherDescriptor] = {}
        self._dashboards_notification_dispatcher_events: List[str] = []

    def register_kpi_widget_dsh(self, item: DashboardsNotificationDispatcherDescriptor) -> DashboardsNotificationDispatcherDescriptor:
        """Register KpiWidget descriptor inside Dashboards notification_dispatcher."""
        uid = item.dashboards_uid
        self._dashboards_notification_dispatcher_items[uid] = item
        self._dashboards_notification_dispatcher_events.append(f"DSH:NOTIFICATION_DISPATCHER:REG:{uid}")
        return item

    def summarize_telemetry_tile_dsh(self) -> Dict[str, Any]:
        """Summarize refresh_ms and series_points across registered TelemetryTile records."""
        items = list(self._dashboards_notification_dispatcher_items.values())
        if not items:
            return {"domain": "dashboards", "archetype": "notification_dispatcher", "count": 0, "refresh_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "refresh_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "series_points", 0.0) for it in items) / len(items)
        return {
            "domain": "dashboards",
            "archetype": "notification_dispatcher",
            "count": len(items),
            "refresh_ms_avg": round(avg_m0, 4),
            "series_points_avg": round(avg_m1, 4),
        }

@dataclass
class DashboardsNotificationDispatcherKpiWidgetRecord:
    """Alert & Notification Dispatcher record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_nodi_stage: str = "BOUND"
    refresh_ms_nodi: float = 24.1
    dsh_nodi_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "nodi", "kpi_widget"])
    dsh_nodi_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_nodi(self, weight: float = 1.43) -> float:
        """Evaluate nodi weighted refresh_ms score for KpiWidget."""
        dsh_nodi_kpi_wi_raw = (self.refresh_ms_nodi * weight) + 0.1
        dsh_nodi_kpi_wi_clamped = max(24.0, min(198.0, dsh_nodi_kpi_wi_raw))
        return round(dsh_nodi_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget notification_dispatcher invariants and refresh_ms bounds [24.0, 198.0]."""
        dsh_nodi_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_nodi_kpi_wi_issues.append("DSH-nodi-01: missing kpi_widget_id")
        if self.refresh_ms_nodi < 24.0 or self.refresh_ms_nodi > 198.0:
            dsh_nodi_kpi_wi_issues.append(f"DSH-nodi-01: refresh_ms={self.refresh_ms_nodi} outside [24.0, 198.0]")
        if self.dashboards_nodi_stage not in DSH_NOTIFICATION_DISPATCHER_STATES:
            dsh_nodi_kpi_wi_issues.append(f"DSH-nodi-01: invalid stage {self.dashboards_nodi_stage}")
        return len(dsh_nodi_kpi_wi_issues) == 0, dsh_nodi_kpi_wi_issues


class DashboardsNotificationDispatcherKpiWidgetProcessor:
    """Alert & Notification Dispatcher processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 198
    DSH_KPI_WIDGET_FACTOR = 1.43

    def __init__(self):
        self._dsh_nodi_kpi_wi_registry: Dict[str, DashboardsNotificationDispatcherKpiWidgetRecord] = {}
        self._dsh_nodi_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_nodi(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsNotificationDispatcherKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in notification_dispatcher."""
        dsh_nodi_kpi_wi_rec = DashboardsNotificationDispatcherKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_nodi_stage=stage,
            refresh_ms_nodi=float(value),
        )
        self._dsh_nodi_kpi_wi_registry[rec_id] = dsh_nodi_kpi_wi_rec
        self._dsh_nodi_kpi_wi_audit.append(f"DSH:nodi:KpiWidget:{rec_id}={value:.2f}")
        return dsh_nodi_kpi_wi_rec

    def quantiles_kpi_widget_band(self, dsh_nodi_kpi_wi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for KpiWidget refresh_ms."""
        if not dsh_nodi_kpi_wi_values:
            return {"entity": "KpiWidget", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_nodi_kpi_wi_sorted = sorted(round(v * self.DSH_KPI_WIDGET_FACTOR + 0.1, 4) for v in dsh_nodi_kpi_wi_values)
        dsh_nodi_kpi_wi_k = len(dsh_nodi_kpi_wi_sorted) - 1
        dsh_nodi_kpi_wi_p25 = dsh_nodi_kpi_wi_sorted[int(0.25 * dsh_nodi_kpi_wi_k)]
        dsh_nodi_kpi_wi_p50 = dsh_nodi_kpi_wi_sorted[int(0.50 * dsh_nodi_kpi_wi_k)]
        dsh_nodi_kpi_wi_p90 = dsh_nodi_kpi_wi_sorted[int(0.90 * dsh_nodi_kpi_wi_k)]
        return {
            "entity": "KpiWidget",
            "metric": "refresh_ms",
            "p25": dsh_nodi_kpi_wi_p25,
            "p50": dsh_nodi_kpi_wi_p50,
            "p90": dsh_nodi_kpi_wi_p90,
        }

    def filter_kpi_widget_above_nodi(self, min_refresh_ms: float = 24.0) -> List[DashboardsNotificationDispatcherKpiWidgetRecord]:
        """Return KpiWidget records in notification_dispatcher where refresh_ms_nodi >= threshold."""
        return [r for r in self._dsh_nodi_kpi_wi_registry.values() if r.refresh_ms_nodi >= min_refresh_ms]

    def export_kpi_widget_snapshot_nodi(self) -> str:
        """Serialize KpiWidget notification_dispatcher registry state as JSON snapshot."""
        dsh_nodi_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_nodi_stage,
                "refresh_ms": r.refresh_ms_nodi,
                "score": r.compute_kpi_widget_score_nodi(),
            }
            for r in self._dsh_nodi_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "notification_dispatcher", "entity": "KpiWidget", "rows": dsh_nodi_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsNotificationDispatcherTelemetryTileRecord:
    """Alert & Notification Dispatcher record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_nodi_stage: str = "STREAMING"
    series_points_nodi: float = 11.7
    dsh_nodi_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "nodi", "telemetry_tile"])
    dsh_nodi_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_nodi(self, weight: float = 1.6) -> float:
        """Evaluate nodi weighted series_points score for TelemetryTile."""
        dsh_nodi_teleme_raw = (self.series_points_nodi * weight) + 1.7
        dsh_nodi_teleme_clamped = max(10.0, min(77.0, dsh_nodi_teleme_raw))
        return round(dsh_nodi_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile notification_dispatcher invariants and series_points bounds [10.0, 77.0]."""
        dsh_nodi_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_nodi_teleme_issues.append("DSH-nodi-02: missing telemetry_tile_id")
        if self.series_points_nodi < 10.0 or self.series_points_nodi > 77.0:
            dsh_nodi_teleme_issues.append(f"DSH-nodi-02: series_points={self.series_points_nodi} outside [10.0, 77.0]")
        if self.dashboards_nodi_stage not in DSH_NOTIFICATION_DISPATCHER_STATES:
            dsh_nodi_teleme_issues.append(f"DSH-nodi-02: invalid stage {self.dashboards_nodi_stage}")
        return len(dsh_nodi_teleme_issues) == 0, dsh_nodi_teleme_issues


class DashboardsNotificationDispatcherTelemetryTileProcessor:
    """Alert & Notification Dispatcher processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 77
    DSH_TELEMETRY_TILE_FACTOR = 1.6

    def __init__(self):
        self._dsh_nodi_teleme_registry: Dict[str, DashboardsNotificationDispatcherTelemetryTileRecord] = {}
        self._dsh_nodi_teleme_audit: List[str] = []

    def upsert_telemetry_tile_nodi(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsNotificationDispatcherTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in notification_dispatcher."""
        dsh_nodi_teleme_rec = DashboardsNotificationDispatcherTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_nodi_stage=stage,
            series_points_nodi=float(value),
        )
        self._dsh_nodi_teleme_registry[rec_id] = dsh_nodi_teleme_rec
        self._dsh_nodi_teleme_audit.append(f"DSH:nodi:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_nodi_teleme_rec

    def audit_telemetry_tile_drift(self, dsh_nodi_teleme_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TelemetryTile threshold drift and integrity digest."""
        dsh_nodi_teleme_breaches = [x for x in dsh_nodi_teleme_obs if x < 10.0 or x > 77.0]
        dsh_nodi_teleme_digest_src = f"DSH:nodi:TelemetryTile:{len(dsh_nodi_teleme_obs)}:{len(dsh_nodi_teleme_breaches)}"
        dsh_nodi_teleme_digest = hashlib.sha256(dsh_nodi_teleme_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_nodi_teleme_ratio = round(len(dsh_nodi_teleme_breaches) / float(len(dsh_nodi_teleme_obs)), 4) if dsh_nodi_teleme_obs else 0.0
        return {
            "entity": "TelemetryTile",
            "total": len(dsh_nodi_teleme_obs),
            "breaches": len(dsh_nodi_teleme_breaches),
            "breach_ratio": dsh_nodi_teleme_ratio,
            "digest": dsh_nodi_teleme_digest,
        }

    def filter_telemetry_tile_above_nodi(self, min_series_points: float = 13.5) -> List[DashboardsNotificationDispatcherTelemetryTileRecord]:
        """Return TelemetryTile records in notification_dispatcher where series_points_nodi >= threshold."""
        return [r for r in self._dsh_nodi_teleme_registry.values() if r.series_points_nodi >= min_series_points]

    def export_telemetry_tile_snapshot_nodi(self) -> str:
        """Serialize TelemetryTile notification_dispatcher registry state as JSON snapshot."""
        dsh_nodi_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_nodi_stage,
                "series_points": r.series_points_nodi,
                "score": r.compute_telemetry_tile_score_nodi(),
            }
            for r in self._dsh_nodi_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "notification_dispatcher", "entity": "TelemetryTile", "rows": dsh_nodi_teleme_rows}, indent=2)

@dataclass
class DashboardsNotificationDispatcherChartSeriesRecord:
    """Alert & Notification Dispatcher record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_nodi_stage: str = "CACHED"
    cache_hit_pct_nodi: float = 24.3
    dsh_nodi_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "nodi", "chart_series"])
    dsh_nodi_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_nodi(self, weight: float = 1.77) -> float:
        """Evaluate nodi weighted cache_hit_pct score for ChartSeries."""
        dsh_nodi_chart__raw = (self.cache_hit_pct_nodi * weight) + 3.3
        dsh_nodi_chart__clamped = max(21.0, min(106.0, dsh_nodi_chart__raw))
        return round(dsh_nodi_chart__clamped, 4)

    def validate_chart_series_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries notification_dispatcher invariants and cache_hit_pct bounds [21.0, 106.0]."""
        dsh_nodi_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_nodi_chart__issues.append("DSH-nodi-03: missing chart_series_id")
        if self.cache_hit_pct_nodi < 21.0 or self.cache_hit_pct_nodi > 106.0:
            dsh_nodi_chart__issues.append(f"DSH-nodi-03: cache_hit_pct={self.cache_hit_pct_nodi} outside [21.0, 106.0]")
        if self.dashboards_nodi_stage not in DSH_NOTIFICATION_DISPATCHER_STATES:
            dsh_nodi_chart__issues.append(f"DSH-nodi-03: invalid stage {self.dashboards_nodi_stage}")
        return len(dsh_nodi_chart__issues) == 0, dsh_nodi_chart__issues


class DashboardsNotificationDispatcherChartSeriesProcessor:
    """Alert & Notification Dispatcher processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 106
    DSH_CHART_SERIES_FACTOR = 1.77

    def __init__(self):
        self._dsh_nodi_chart__registry: Dict[str, DashboardsNotificationDispatcherChartSeriesRecord] = {}
        self._dsh_nodi_chart__audit: List[str] = []

    def upsert_chart_series_nodi(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsNotificationDispatcherChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in notification_dispatcher."""
        dsh_nodi_chart__rec = DashboardsNotificationDispatcherChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_nodi_stage=stage,
            cache_hit_pct_nodi=float(value),
        )
        self._dsh_nodi_chart__registry[rec_id] = dsh_nodi_chart__rec
        self._dsh_nodi_chart__audit.append(f"DSH:nodi:ChartSeries:{rec_id}={value:.2f}")
        return dsh_nodi_chart__rec

    def entropy_chart_series_buckets(self, dsh_nodi_chart__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ChartSeries."""
        if not dsh_nodi_chart__points:
            return {"entity": "ChartSeries", "mode": "entropy_nodi", "entropy": 0.0, "bins": bins}
        dsh_nodi_chart__lo, dsh_nodi_chart__hi = min(dsh_nodi_chart__points), max(dsh_nodi_chart__points)
        dsh_nodi_chart__span = (dsh_nodi_chart__hi - dsh_nodi_chart__lo) or 1.0
        dsh_nodi_chart__hist = [0] * bins
        for dsh_nodi_chart__p in dsh_nodi_chart__points:
            dsh_nodi_chart__bi = min(bins - 1, int(((dsh_nodi_chart__p - dsh_nodi_chart__lo) / dsh_nodi_chart__span) * bins))
            dsh_nodi_chart__hist[dsh_nodi_chart__bi] += 1
        dsh_nodi_chart__tot = float(len(dsh_nodi_chart__points))
        dsh_nodi_chart__ent = -sum((c / dsh_nodi_chart__tot) * math.log2(c / dsh_nodi_chart__tot) for c in dsh_nodi_chart__hist if c > 0)
        return {
            "entity": "ChartSeries",
            "bins": dsh_nodi_chart__hist,
            "entropy": round(dsh_nodi_chart__ent, 4),
        }

    def filter_chart_series_above_nodi(self, min_cache_hit_pct: float = 28.0) -> List[DashboardsNotificationDispatcherChartSeriesRecord]:
        """Return ChartSeries records in notification_dispatcher where cache_hit_pct_nodi >= threshold."""
        return [r for r in self._dsh_nodi_chart__registry.values() if r.cache_hit_pct_nodi >= min_cache_hit_pct]

    def export_chart_series_snapshot_nodi(self) -> str:
        """Serialize ChartSeries notification_dispatcher registry state as JSON snapshot."""
        dsh_nodi_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_nodi_stage,
                "cache_hit_pct": r.cache_hit_pct_nodi,
                "score": r.compute_chart_series_score_nodi(),
            }
            for r in self._dsh_nodi_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "notification_dispatcher", "entity": "ChartSeries", "rows": dsh_nodi_chart__rows}, indent=2)

@dataclass
class DashboardsNotificationDispatcherPortalLayoutRecord:
    """Alert & Notification Dispatcher record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_nodi_stage: str = "STALE"
    render_fps_nodi: float = 7.2
    dsh_nodi_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "nodi", "portal_layout"])
    dsh_nodi_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_nodi(self, weight: float = 1.09) -> float:
        """Evaluate nodi weighted render_fps score for PortalLayout."""
        dsh_nodi_portal_raw = (self.render_fps_nodi * weight) + 0.2
        dsh_nodi_portal_clamped = max(7.0, min(135.0, dsh_nodi_portal_raw))
        return round(dsh_nodi_portal_clamped, 4)

    def validate_portal_layout_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout notification_dispatcher invariants and render_fps bounds [7.0, 135.0]."""
        dsh_nodi_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_nodi_portal_issues.append("DSH-nodi-04: missing portal_layout_id")
        if self.render_fps_nodi < 7.0 or self.render_fps_nodi > 135.0:
            dsh_nodi_portal_issues.append(f"DSH-nodi-04: render_fps={self.render_fps_nodi} outside [7.0, 135.0]")
        if self.dashboards_nodi_stage not in DSH_NOTIFICATION_DISPATCHER_STATES:
            dsh_nodi_portal_issues.append(f"DSH-nodi-04: invalid stage {self.dashboards_nodi_stage}")
        return len(dsh_nodi_portal_issues) == 0, dsh_nodi_portal_issues


class DashboardsNotificationDispatcherPortalLayoutProcessor:
    """Alert & Notification Dispatcher processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 135
    DSH_PORTAL_LAYOUT_FACTOR = 1.09

    def __init__(self):
        self._dsh_nodi_portal_registry: Dict[str, DashboardsNotificationDispatcherPortalLayoutRecord] = {}
        self._dsh_nodi_portal_audit: List[str] = []

    def upsert_portal_layout_nodi(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsNotificationDispatcherPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in notification_dispatcher."""
        dsh_nodi_portal_rec = DashboardsNotificationDispatcherPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_nodi_stage=stage,
            render_fps_nodi=float(value),
        )
        self._dsh_nodi_portal_registry[rec_id] = dsh_nodi_portal_rec
        self._dsh_nodi_portal_audit.append(f"DSH:nodi:PortalLayout:{rec_id}={value:.2f}")
        return dsh_nodi_portal_rec

    def evaluate_portal_layout_cohort(self, dsh_nodi_portal_samples: List[float]) -> Dict[str, Any]:
        """Compute PortalLayout cohort dispersion and z-score outlier count."""
        if not dsh_nodi_portal_samples:
            return {"entity": "PortalLayout", "mode": "zscore_nodi", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_nodi_portal_scaled = [round((v * self.DSH_PORTAL_LAYOUT_FACTOR) + 0.2, 4) for v in dsh_nodi_portal_samples]
        dsh_nodi_portal_n = len(dsh_nodi_portal_scaled)
        dsh_nodi_portal_mean = sum(dsh_nodi_portal_scaled) / float(dsh_nodi_portal_n)
        dsh_nodi_portal_var = sum((x - dsh_nodi_portal_mean) ** 2 for x in dsh_nodi_portal_scaled) / float(dsh_nodi_portal_n)
        dsh_nodi_portal_std = math.sqrt(dsh_nodi_portal_var) or 1e-6
        dsh_nodi_portal_outliers = sum(1 for x in dsh_nodi_portal_scaled if abs(x - dsh_nodi_portal_mean) > 2.0 * dsh_nodi_portal_std)
        return {
            "entity": "PortalLayout",
            "metric": "render_fps",
            "count": dsh_nodi_portal_n,
            "mean": round(dsh_nodi_portal_mean, 4),
            "std_dev": round(dsh_nodi_portal_std, 4),
            "outliers": dsh_nodi_portal_outliers,
        }

    def filter_portal_layout_above_nodi(self, min_render_fps: float = 17.5) -> List[DashboardsNotificationDispatcherPortalLayoutRecord]:
        """Return PortalLayout records in notification_dispatcher where render_fps_nodi >= threshold."""
        return [r for r in self._dsh_nodi_portal_registry.values() if r.render_fps_nodi >= min_render_fps]

    def export_portal_layout_snapshot_nodi(self) -> str:
        """Serialize PortalLayout notification_dispatcher registry state as JSON snapshot."""
        dsh_nodi_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_nodi_stage,
                "render_fps": r.render_fps_nodi,
                "score": r.compute_portal_layout_score_nodi(),
            }
            for r in self._dsh_nodi_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "notification_dispatcher", "entity": "PortalLayout", "rows": dsh_nodi_portal_rows}, indent=2)

@dataclass
class DashboardsNotificationDispatcherFilterPresetRecord:
    """Alert & Notification Dispatcher record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_nodi_stage: str = "BOUND"
    refresh_ms_nodi: float = 19.8
    dsh_nodi_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "nodi", "filter_preset"])
    dsh_nodi_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_nodi(self, weight: float = 1.26) -> float:
        """Evaluate nodi weighted refresh_ms score for FilterPreset."""
        dsh_nodi_filter_raw = (self.refresh_ms_nodi * weight) + 1.8
        dsh_nodi_filter_clamped = max(18.0, min(164.0, dsh_nodi_filter_raw))
        return round(dsh_nodi_filter_clamped, 4)

    def validate_filter_preset_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset notification_dispatcher invariants and refresh_ms bounds [18.0, 164.0]."""
        dsh_nodi_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_nodi_filter_issues.append("DSH-nodi-05: missing filter_preset_id")
        if self.refresh_ms_nodi < 18.0 or self.refresh_ms_nodi > 164.0:
            dsh_nodi_filter_issues.append(f"DSH-nodi-05: refresh_ms={self.refresh_ms_nodi} outside [18.0, 164.0]")
        if self.dashboards_nodi_stage not in DSH_NOTIFICATION_DISPATCHER_STATES:
            dsh_nodi_filter_issues.append(f"DSH-nodi-05: invalid stage {self.dashboards_nodi_stage}")
        return len(dsh_nodi_filter_issues) == 0, dsh_nodi_filter_issues


class DashboardsNotificationDispatcherFilterPresetProcessor:
    """Alert & Notification Dispatcher processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 164
    DSH_FILTER_PRESET_FACTOR = 1.26

    def __init__(self):
        self._dsh_nodi_filter_registry: Dict[str, DashboardsNotificationDispatcherFilterPresetRecord] = {}
        self._dsh_nodi_filter_audit: List[str] = []

    def upsert_filter_preset_nodi(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsNotificationDispatcherFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in notification_dispatcher."""
        dsh_nodi_filter_rec = DashboardsNotificationDispatcherFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_nodi_stage=stage,
            refresh_ms_nodi=float(value),
        )
        self._dsh_nodi_filter_registry[rec_id] = dsh_nodi_filter_rec
        self._dsh_nodi_filter_audit.append(f"DSH:nodi:FilterPreset:{rec_id}={value:.2f}")
        return dsh_nodi_filter_rec

    def smooth_filter_preset_series(self, dsh_nodi_filter_series: List[float], alpha: float = 0.17) -> Dict[str, Any]:
        """Apply exponential smoothing over FilterPreset refresh_ms time series."""
        if not dsh_nodi_filter_series:
            return {"entity": "FilterPreset", "mode": "ema_nodi", "ema": 0.0, "slope": 0.0}
        dsh_nodi_filter_ema = dsh_nodi_filter_series[0] * self.DSH_FILTER_PRESET_FACTOR
        dsh_nodi_filter_prev = dsh_nodi_filter_ema
        for dsh_nodi_filter_pt in dsh_nodi_filter_series[1:]:
            dsh_nodi_filter_prev = dsh_nodi_filter_ema
            dsh_nodi_filter_adj = (dsh_nodi_filter_pt * self.DSH_FILTER_PRESET_FACTOR) + 1.8
            dsh_nodi_filter_ema = (alpha * dsh_nodi_filter_adj) + ((1.0 - alpha) * dsh_nodi_filter_ema)
        return {
            "entity": "FilterPreset",
            "metric": "refresh_ms",
            "ema": round(dsh_nodi_filter_ema, 4),
            "slope": round(dsh_nodi_filter_ema - dsh_nodi_filter_prev, 4),
        }

    def filter_filter_preset_above_nodi(self, min_refresh_ms: float = 32.0) -> List[DashboardsNotificationDispatcherFilterPresetRecord]:
        """Return FilterPreset records in notification_dispatcher where refresh_ms_nodi >= threshold."""
        return [r for r in self._dsh_nodi_filter_registry.values() if r.refresh_ms_nodi >= min_refresh_ms]

    def export_filter_preset_snapshot_nodi(self) -> str:
        """Serialize FilterPreset notification_dispatcher registry state as JSON snapshot."""
        dsh_nodi_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_nodi_stage,
                "refresh_ms": r.refresh_ms_nodi,
                "score": r.compute_filter_preset_score_nodi(),
            }
            for r in self._dsh_nodi_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "notification_dispatcher", "entity": "FilterPreset", "rows": dsh_nodi_filter_rows}, indent=2)

@dataclass
class DashboardsNotificationDispatcherRefreshCursorRecord:
    """Alert & Notification Dispatcher record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_nodi_stage: str = "STREAMING"
    series_points_nodi: float = 7.4
    dsh_nodi_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "nodi", "refresh_cursor"])
    dsh_nodi_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_nodi(self, weight: float = 1.43) -> float:
        """Evaluate nodi weighted series_points score for RefreshCursor."""
        dsh_nodi_refres_raw = (self.series_points_nodi * weight) + 3.4
        dsh_nodi_refres_clamped = max(4.0, min(193.0, dsh_nodi_refres_raw))
        return round(dsh_nodi_refres_clamped, 4)

    def validate_refresh_cursor_bounds_nodi(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor notification_dispatcher invariants and series_points bounds [4.0, 193.0]."""
        dsh_nodi_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_nodi_refres_issues.append("DSH-nodi-06: missing refresh_cursor_id")
        if self.series_points_nodi < 4.0 or self.series_points_nodi > 193.0:
            dsh_nodi_refres_issues.append(f"DSH-nodi-06: series_points={self.series_points_nodi} outside [4.0, 193.0]")
        if self.dashboards_nodi_stage not in DSH_NOTIFICATION_DISPATCHER_STATES:
            dsh_nodi_refres_issues.append(f"DSH-nodi-06: invalid stage {self.dashboards_nodi_stage}")
        return len(dsh_nodi_refres_issues) == 0, dsh_nodi_refres_issues


class DashboardsNotificationDispatcherRefreshCursorProcessor:
    """Alert & Notification Dispatcher processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 193
    DSH_REFRESH_CURSOR_FACTOR = 1.43

    def __init__(self):
        self._dsh_nodi_refres_registry: Dict[str, DashboardsNotificationDispatcherRefreshCursorRecord] = {}
        self._dsh_nodi_refres_audit: List[str] = []

    def upsert_refresh_cursor_nodi(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsNotificationDispatcherRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in notification_dispatcher."""
        dsh_nodi_refres_rec = DashboardsNotificationDispatcherRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_nodi_stage=stage,
            series_points_nodi=float(value),
        )
        self._dsh_nodi_refres_registry[rec_id] = dsh_nodi_refres_rec
        self._dsh_nodi_refres_audit.append(f"DSH:nodi:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_nodi_refres_rec

    def quantiles_refresh_cursor_band(self, dsh_nodi_refres_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RefreshCursor series_points."""
        if not dsh_nodi_refres_values:
            return {"entity": "RefreshCursor", "mode": "quantile_nodi", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_nodi_refres_sorted = sorted(round(v * self.DSH_REFRESH_CURSOR_FACTOR + 3.4, 4) for v in dsh_nodi_refres_values)
        dsh_nodi_refres_k = len(dsh_nodi_refres_sorted) - 1
        dsh_nodi_refres_p25 = dsh_nodi_refres_sorted[int(0.25 * dsh_nodi_refres_k)]
        dsh_nodi_refres_p50 = dsh_nodi_refres_sorted[int(0.50 * dsh_nodi_refres_k)]
        dsh_nodi_refres_p90 = dsh_nodi_refres_sorted[int(0.90 * dsh_nodi_refres_k)]
        return {
            "entity": "RefreshCursor",
            "metric": "series_points",
            "p25": dsh_nodi_refres_p25,
            "p50": dsh_nodi_refres_p50,
            "p90": dsh_nodi_refres_p90,
        }

    def filter_refresh_cursor_above_nodi(self, min_series_points: float = 21.5) -> List[DashboardsNotificationDispatcherRefreshCursorRecord]:
        """Return RefreshCursor records in notification_dispatcher where series_points_nodi >= threshold."""
        return [r for r in self._dsh_nodi_refres_registry.values() if r.series_points_nodi >= min_series_points]

    def export_refresh_cursor_snapshot_nodi(self) -> str:
        """Serialize RefreshCursor notification_dispatcher registry state as JSON snapshot."""
        dsh_nodi_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_nodi_stage,
                "series_points": r.series_points_nodi,
                "score": r.compute_refresh_cursor_score_nodi(),
            }
            for r in self._dsh_nodi_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "notification_dispatcher", "entity": "RefreshCursor", "rows": dsh_nodi_refres_rows}, indent=2)
