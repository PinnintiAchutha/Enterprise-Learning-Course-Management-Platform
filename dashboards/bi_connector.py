"""Enterprise LMS Dashboards: Business Intelligence Data Connector.

Domain Code: DSH | Module: dashboards.bi_connector
Implements flat warehouse projection, incremental watermarks, and cube feeds for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_BI_CONNECTOR_VERSION = "2.6.5"
DSH_BI_CONNECTOR_SEED = 305
DSH_BI_CONNECTOR_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_BI_CONNECTOR_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsBiConnectorDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.3
    series_points: float = 1.25
    cache_hit_pct: float = 45.0
    render_fps: float = 2.1
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "bi_connector"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_bi_connector_305"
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

class DashboardsBiConnectorService:
    """Specialized Business Intelligence Data Connector controller for Dashboards (DSH)."""

    def __init__(self, capacity: int = 405):
        self.capacity = capacity
        self._dashboards_bi_connector_items: Dict[str, DashboardsBiConnectorDescriptor] = {}
        self._dashboards_bi_connector_events: List[str] = []

    def register_kpi_widget_dsh(self, item: DashboardsBiConnectorDescriptor) -> DashboardsBiConnectorDescriptor:
        """Register KpiWidget descriptor inside Dashboards bi_connector."""
        uid = item.dashboards_uid
        self._dashboards_bi_connector_items[uid] = item
        self._dashboards_bi_connector_events.append(f"DSH:BI_CONNECTOR:REG:{uid}")
        return item

    def summarize_telemetry_tile_dsh(self) -> Dict[str, Any]:
        """Summarize refresh_ms and series_points across registered TelemetryTile records."""
        items = list(self._dashboards_bi_connector_items.values())
        if not items:
            return {"domain": "dashboards", "archetype": "bi_connector", "count": 0, "refresh_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "refresh_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "series_points", 0.0) for it in items) / len(items)
        return {
            "domain": "dashboards",
            "archetype": "bi_connector",
            "count": len(items),
            "refresh_ms_avg": round(avg_m0, 4),
            "series_points_avg": round(avg_m1, 4),
        }

@dataclass
class DashboardsBiConnectorKpiWidgetRecord:
    """Business Intelligence Data Connector record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_bico_stage: str = "BOUND"
    refresh_ms_bico: float = 8.2
    dsh_bico_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "bico", "kpi_widget"])
    dsh_bico_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_bico(self, weight: float = 1.5) -> float:
        """Evaluate bico weighted refresh_ms score for KpiWidget."""
        dsh_bico_kpi_wi_raw = (self.refresh_ms_bico * weight) + 2.2
        dsh_bico_kpi_wi_clamped = max(6.0, min(55.0, dsh_bico_kpi_wi_raw))
        return round(dsh_bico_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget bi_connector invariants and refresh_ms bounds [6.0, 55.0]."""
        dsh_bico_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_bico_kpi_wi_issues.append("DSH-bico-01: missing kpi_widget_id")
        if self.refresh_ms_bico < 6.0 or self.refresh_ms_bico > 55.0:
            dsh_bico_kpi_wi_issues.append(f"DSH-bico-01: refresh_ms={self.refresh_ms_bico} outside [6.0, 55.0]")
        if self.dashboards_bico_stage not in DSH_BI_CONNECTOR_STATES:
            dsh_bico_kpi_wi_issues.append(f"DSH-bico-01: invalid stage {self.dashboards_bico_stage}")
        return len(dsh_bico_kpi_wi_issues) == 0, dsh_bico_kpi_wi_issues


class DashboardsBiConnectorKpiWidgetProcessor:
    """Business Intelligence Data Connector processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 55
    DSH_KPI_WIDGET_FACTOR = 1.5

    def __init__(self):
        self._dsh_bico_kpi_wi_registry: Dict[str, DashboardsBiConnectorKpiWidgetRecord] = {}
        self._dsh_bico_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_bico(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsBiConnectorKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in bi_connector."""
        dsh_bico_kpi_wi_rec = DashboardsBiConnectorKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_bico_stage=stage,
            refresh_ms_bico=float(value),
        )
        self._dsh_bico_kpi_wi_registry[rec_id] = dsh_bico_kpi_wi_rec
        self._dsh_bico_kpi_wi_audit.append(f"DSH:bico:KpiWidget:{rec_id}={value:.2f}")
        return dsh_bico_kpi_wi_rec

    def audit_kpi_widget_drift(self, dsh_bico_kpi_wi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate KpiWidget threshold drift and integrity digest."""
        dsh_bico_kpi_wi_breaches = [x for x in dsh_bico_kpi_wi_obs if x < 6.0 or x > 55.0]
        dsh_bico_kpi_wi_digest_src = f"DSH:bico:KpiWidget:{len(dsh_bico_kpi_wi_obs)}:{len(dsh_bico_kpi_wi_breaches)}"
        dsh_bico_kpi_wi_digest = hashlib.sha256(dsh_bico_kpi_wi_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_bico_kpi_wi_ratio = round(len(dsh_bico_kpi_wi_breaches) / float(len(dsh_bico_kpi_wi_obs)), 4) if dsh_bico_kpi_wi_obs else 0.0
        return {
            "entity": "KpiWidget",
            "total": len(dsh_bico_kpi_wi_obs),
            "breaches": len(dsh_bico_kpi_wi_breaches),
            "breach_ratio": dsh_bico_kpi_wi_ratio,
            "digest": dsh_bico_kpi_wi_digest,
        }

    def filter_kpi_widget_above_bico(self, min_refresh_ms: float = 6.0) -> List[DashboardsBiConnectorKpiWidgetRecord]:
        """Return KpiWidget records in bi_connector where refresh_ms_bico >= threshold."""
        return [r for r in self._dsh_bico_kpi_wi_registry.values() if r.refresh_ms_bico >= min_refresh_ms]

    def export_kpi_widget_snapshot_bico(self) -> str:
        """Serialize KpiWidget bi_connector registry state as JSON snapshot."""
        dsh_bico_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_bico_stage,
                "refresh_ms": r.refresh_ms_bico,
                "score": r.compute_kpi_widget_score_bico(),
            }
            for r in self._dsh_bico_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "bi_connector", "entity": "KpiWidget", "rows": dsh_bico_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsBiConnectorTelemetryTileRecord:
    """Business Intelligence Data Connector record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_bico_stage: str = "STREAMING"
    series_points_bico: float = 21.5
    dsh_bico_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "bico", "telemetry_tile"])
    dsh_bico_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_bico(self, weight: float = 1.67) -> float:
        """Evaluate bico weighted series_points score for TelemetryTile."""
        dsh_bico_teleme_raw = (self.series_points_bico * weight) + 4.5
        dsh_bico_teleme_clamped = max(17.0, min(84.0, dsh_bico_teleme_raw))
        return round(dsh_bico_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile bi_connector invariants and series_points bounds [17.0, 84.0]."""
        dsh_bico_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_bico_teleme_issues.append("DSH-bico-02: missing telemetry_tile_id")
        if self.series_points_bico < 17.0 or self.series_points_bico > 84.0:
            dsh_bico_teleme_issues.append(f"DSH-bico-02: series_points={self.series_points_bico} outside [17.0, 84.0]")
        if self.dashboards_bico_stage not in DSH_BI_CONNECTOR_STATES:
            dsh_bico_teleme_issues.append(f"DSH-bico-02: invalid stage {self.dashboards_bico_stage}")
        return len(dsh_bico_teleme_issues) == 0, dsh_bico_teleme_issues


class DashboardsBiConnectorTelemetryTileProcessor:
    """Business Intelligence Data Connector processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 84
    DSH_TELEMETRY_TILE_FACTOR = 1.67

    def __init__(self):
        self._dsh_bico_teleme_registry: Dict[str, DashboardsBiConnectorTelemetryTileRecord] = {}
        self._dsh_bico_teleme_audit: List[str] = []

    def upsert_telemetry_tile_bico(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsBiConnectorTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in bi_connector."""
        dsh_bico_teleme_rec = DashboardsBiConnectorTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_bico_stage=stage,
            series_points_bico=float(value),
        )
        self._dsh_bico_teleme_registry[rec_id] = dsh_bico_teleme_rec
        self._dsh_bico_teleme_audit.append(f"DSH:bico:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_bico_teleme_rec

    def entropy_telemetry_tile_buckets(self, dsh_bico_teleme_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TelemetryTile."""
        if not dsh_bico_teleme_points:
            return {"entity": "TelemetryTile", "mode": "entropy_bico", "entropy": 0.0, "bins": bins}
        dsh_bico_teleme_lo, dsh_bico_teleme_hi = min(dsh_bico_teleme_points), max(dsh_bico_teleme_points)
        dsh_bico_teleme_span = (dsh_bico_teleme_hi - dsh_bico_teleme_lo) or 1.0
        dsh_bico_teleme_hist = [0] * bins
        for dsh_bico_teleme_p in dsh_bico_teleme_points:
            dsh_bico_teleme_bi = min(bins - 1, int(((dsh_bico_teleme_p - dsh_bico_teleme_lo) / dsh_bico_teleme_span) * bins))
            dsh_bico_teleme_hist[dsh_bico_teleme_bi] += 1
        dsh_bico_teleme_tot = float(len(dsh_bico_teleme_points))
        dsh_bico_teleme_ent = -sum((c / dsh_bico_teleme_tot) * math.log2(c / dsh_bico_teleme_tot) for c in dsh_bico_teleme_hist if c > 0)
        return {
            "entity": "TelemetryTile",
            "bins": dsh_bico_teleme_hist,
            "entropy": round(dsh_bico_teleme_ent, 4),
        }

    def filter_telemetry_tile_above_bico(self, min_series_points: float = 20.5) -> List[DashboardsBiConnectorTelemetryTileRecord]:
        """Return TelemetryTile records in bi_connector where series_points_bico >= threshold."""
        return [r for r in self._dsh_bico_teleme_registry.values() if r.series_points_bico >= min_series_points]

    def export_telemetry_tile_snapshot_bico(self) -> str:
        """Serialize TelemetryTile bi_connector registry state as JSON snapshot."""
        dsh_bico_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_bico_stage,
                "series_points": r.series_points_bico,
                "score": r.compute_telemetry_tile_score_bico(),
            }
            for r in self._dsh_bico_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "bi_connector", "entity": "TelemetryTile", "rows": dsh_bico_teleme_rows}, indent=2)

@dataclass
class DashboardsBiConnectorChartSeriesRecord:
    """Business Intelligence Data Connector record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_bico_stage: str = "CACHED"
    cache_hit_pct_bico: float = 5.1
    dsh_bico_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "bico", "chart_series"])
    dsh_bico_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_bico(self, weight: float = 1.84) -> float:
        """Evaluate bico weighted cache_hit_pct score for ChartSeries."""
        dsh_bico_chart__raw = (self.cache_hit_pct_bico * weight) + 2.1
        dsh_bico_chart__clamped = max(3.0, min(113.0, dsh_bico_chart__raw))
        return round(dsh_bico_chart__clamped, 4)

    def validate_chart_series_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries bi_connector invariants and cache_hit_pct bounds [3.0, 113.0]."""
        dsh_bico_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_bico_chart__issues.append("DSH-bico-03: missing chart_series_id")
        if self.cache_hit_pct_bico < 3.0 or self.cache_hit_pct_bico > 113.0:
            dsh_bico_chart__issues.append(f"DSH-bico-03: cache_hit_pct={self.cache_hit_pct_bico} outside [3.0, 113.0]")
        if self.dashboards_bico_stage not in DSH_BI_CONNECTOR_STATES:
            dsh_bico_chart__issues.append(f"DSH-bico-03: invalid stage {self.dashboards_bico_stage}")
        return len(dsh_bico_chart__issues) == 0, dsh_bico_chart__issues


class DashboardsBiConnectorChartSeriesProcessor:
    """Business Intelligence Data Connector processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 113
    DSH_CHART_SERIES_FACTOR = 1.84

    def __init__(self):
        self._dsh_bico_chart__registry: Dict[str, DashboardsBiConnectorChartSeriesRecord] = {}
        self._dsh_bico_chart__audit: List[str] = []

    def upsert_chart_series_bico(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsBiConnectorChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in bi_connector."""
        dsh_bico_chart__rec = DashboardsBiConnectorChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_bico_stage=stage,
            cache_hit_pct_bico=float(value),
        )
        self._dsh_bico_chart__registry[rec_id] = dsh_bico_chart__rec
        self._dsh_bico_chart__audit.append(f"DSH:bico:ChartSeries:{rec_id}={value:.2f}")
        return dsh_bico_chart__rec

    def evaluate_chart_series_cohort(self, dsh_bico_chart__samples: List[float]) -> Dict[str, Any]:
        """Compute ChartSeries cohort dispersion and z-score outlier count."""
        if not dsh_bico_chart__samples:
            return {"entity": "ChartSeries", "mode": "zscore_bico", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_bico_chart__scaled = [round((v * self.DSH_CHART_SERIES_FACTOR) + 2.1, 4) for v in dsh_bico_chart__samples]
        dsh_bico_chart__n = len(dsh_bico_chart__scaled)
        dsh_bico_chart__mean = sum(dsh_bico_chart__scaled) / float(dsh_bico_chart__n)
        dsh_bico_chart__var = sum((x - dsh_bico_chart__mean) ** 2 for x in dsh_bico_chart__scaled) / float(dsh_bico_chart__n)
        dsh_bico_chart__std = math.sqrt(dsh_bico_chart__var) or 1e-6
        dsh_bico_chart__outliers = sum(1 for x in dsh_bico_chart__scaled if abs(x - dsh_bico_chart__mean) > 2.0 * dsh_bico_chart__std)
        return {
            "entity": "ChartSeries",
            "metric": "cache_hit_pct",
            "count": dsh_bico_chart__n,
            "mean": round(dsh_bico_chart__mean, 4),
            "std_dev": round(dsh_bico_chart__std, 4),
            "outliers": dsh_bico_chart__outliers,
        }

    def filter_chart_series_above_bico(self, min_cache_hit_pct: float = 10.0) -> List[DashboardsBiConnectorChartSeriesRecord]:
        """Return ChartSeries records in bi_connector where cache_hit_pct_bico >= threshold."""
        return [r for r in self._dsh_bico_chart__registry.values() if r.cache_hit_pct_bico >= min_cache_hit_pct]

    def export_chart_series_snapshot_bico(self) -> str:
        """Serialize ChartSeries bi_connector registry state as JSON snapshot."""
        dsh_bico_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_bico_stage,
                "cache_hit_pct": r.cache_hit_pct_bico,
                "score": r.compute_chart_series_score_bico(),
            }
            for r in self._dsh_bico_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "bi_connector", "entity": "ChartSeries", "rows": dsh_bico_chart__rows}, indent=2)

@dataclass
class DashboardsBiConnectorPortalLayoutRecord:
    """Business Intelligence Data Connector record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_bico_stage: str = "STALE"
    render_fps_bico: float = 18.4
    dsh_bico_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "bico", "portal_layout"])
    dsh_bico_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_bico(self, weight: float = 1.16) -> float:
        """Evaluate bico weighted render_fps score for PortalLayout."""
        dsh_bico_portal_raw = (self.render_fps_bico * weight) + 4.4
        dsh_bico_portal_clamped = max(14.0, min(142.0, dsh_bico_portal_raw))
        return round(dsh_bico_portal_clamped, 4)

    def validate_portal_layout_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout bi_connector invariants and render_fps bounds [14.0, 142.0]."""
        dsh_bico_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_bico_portal_issues.append("DSH-bico-04: missing portal_layout_id")
        if self.render_fps_bico < 14.0 or self.render_fps_bico > 142.0:
            dsh_bico_portal_issues.append(f"DSH-bico-04: render_fps={self.render_fps_bico} outside [14.0, 142.0]")
        if self.dashboards_bico_stage not in DSH_BI_CONNECTOR_STATES:
            dsh_bico_portal_issues.append(f"DSH-bico-04: invalid stage {self.dashboards_bico_stage}")
        return len(dsh_bico_portal_issues) == 0, dsh_bico_portal_issues


class DashboardsBiConnectorPortalLayoutProcessor:
    """Business Intelligence Data Connector processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 142
    DSH_PORTAL_LAYOUT_FACTOR = 1.16

    def __init__(self):
        self._dsh_bico_portal_registry: Dict[str, DashboardsBiConnectorPortalLayoutRecord] = {}
        self._dsh_bico_portal_audit: List[str] = []

    def upsert_portal_layout_bico(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsBiConnectorPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in bi_connector."""
        dsh_bico_portal_rec = DashboardsBiConnectorPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_bico_stage=stage,
            render_fps_bico=float(value),
        )
        self._dsh_bico_portal_registry[rec_id] = dsh_bico_portal_rec
        self._dsh_bico_portal_audit.append(f"DSH:bico:PortalLayout:{rec_id}={value:.2f}")
        return dsh_bico_portal_rec

    def smooth_portal_layout_series(self, dsh_bico_portal_series: List[float], alpha: float = 0.23) -> Dict[str, Any]:
        """Apply exponential smoothing over PortalLayout render_fps time series."""
        if not dsh_bico_portal_series:
            return {"entity": "PortalLayout", "mode": "ema_bico", "ema": 0.0, "slope": 0.0}
        dsh_bico_portal_ema = dsh_bico_portal_series[0] * self.DSH_PORTAL_LAYOUT_FACTOR
        dsh_bico_portal_prev = dsh_bico_portal_ema
        for dsh_bico_portal_pt in dsh_bico_portal_series[1:]:
            dsh_bico_portal_prev = dsh_bico_portal_ema
            dsh_bico_portal_adj = (dsh_bico_portal_pt * self.DSH_PORTAL_LAYOUT_FACTOR) + 4.4
            dsh_bico_portal_ema = (alpha * dsh_bico_portal_adj) + ((1.0 - alpha) * dsh_bico_portal_ema)
        return {
            "entity": "PortalLayout",
            "metric": "render_fps",
            "ema": round(dsh_bico_portal_ema, 4),
            "slope": round(dsh_bico_portal_ema - dsh_bico_portal_prev, 4),
        }

    def filter_portal_layout_above_bico(self, min_render_fps: float = 24.5) -> List[DashboardsBiConnectorPortalLayoutRecord]:
        """Return PortalLayout records in bi_connector where render_fps_bico >= threshold."""
        return [r for r in self._dsh_bico_portal_registry.values() if r.render_fps_bico >= min_render_fps]

    def export_portal_layout_snapshot_bico(self) -> str:
        """Serialize PortalLayout bi_connector registry state as JSON snapshot."""
        dsh_bico_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_bico_stage,
                "render_fps": r.render_fps_bico,
                "score": r.compute_portal_layout_score_bico(),
            }
            for r in self._dsh_bico_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "bi_connector", "entity": "PortalLayout", "rows": dsh_bico_portal_rows}, indent=2)

@dataclass
class DashboardsBiConnectorFilterPresetRecord:
    """Business Intelligence Data Connector record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_bico_stage: str = "BOUND"
    refresh_ms_bico: float = 27.0
    dsh_bico_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "bico", "filter_preset"])
    dsh_bico_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_bico(self, weight: float = 1.33) -> float:
        """Evaluate bico weighted refresh_ms score for FilterPreset."""
        dsh_bico_filter_raw = (self.refresh_ms_bico * weight) + 2.0
        dsh_bico_filter_clamped = max(25.0, min(171.0, dsh_bico_filter_raw))
        return round(dsh_bico_filter_clamped, 4)

    def validate_filter_preset_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset bi_connector invariants and refresh_ms bounds [25.0, 171.0]."""
        dsh_bico_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_bico_filter_issues.append("DSH-bico-05: missing filter_preset_id")
        if self.refresh_ms_bico < 25.0 or self.refresh_ms_bico > 171.0:
            dsh_bico_filter_issues.append(f"DSH-bico-05: refresh_ms={self.refresh_ms_bico} outside [25.0, 171.0]")
        if self.dashboards_bico_stage not in DSH_BI_CONNECTOR_STATES:
            dsh_bico_filter_issues.append(f"DSH-bico-05: invalid stage {self.dashboards_bico_stage}")
        return len(dsh_bico_filter_issues) == 0, dsh_bico_filter_issues


class DashboardsBiConnectorFilterPresetProcessor:
    """Business Intelligence Data Connector processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 171
    DSH_FILTER_PRESET_FACTOR = 1.33

    def __init__(self):
        self._dsh_bico_filter_registry: Dict[str, DashboardsBiConnectorFilterPresetRecord] = {}
        self._dsh_bico_filter_audit: List[str] = []

    def upsert_filter_preset_bico(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsBiConnectorFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in bi_connector."""
        dsh_bico_filter_rec = DashboardsBiConnectorFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_bico_stage=stage,
            refresh_ms_bico=float(value),
        )
        self._dsh_bico_filter_registry[rec_id] = dsh_bico_filter_rec
        self._dsh_bico_filter_audit.append(f"DSH:bico:FilterPreset:{rec_id}={value:.2f}")
        return dsh_bico_filter_rec

    def quantiles_filter_preset_band(self, dsh_bico_filter_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FilterPreset refresh_ms."""
        if not dsh_bico_filter_values:
            return {"entity": "FilterPreset", "mode": "quantile_bico", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_bico_filter_sorted = sorted(round(v * self.DSH_FILTER_PRESET_FACTOR + 2.0, 4) for v in dsh_bico_filter_values)
        dsh_bico_filter_k = len(dsh_bico_filter_sorted) - 1
        dsh_bico_filter_p25 = dsh_bico_filter_sorted[int(0.25 * dsh_bico_filter_k)]
        dsh_bico_filter_p50 = dsh_bico_filter_sorted[int(0.50 * dsh_bico_filter_k)]
        dsh_bico_filter_p90 = dsh_bico_filter_sorted[int(0.90 * dsh_bico_filter_k)]
        return {
            "entity": "FilterPreset",
            "metric": "refresh_ms",
            "p25": dsh_bico_filter_p25,
            "p50": dsh_bico_filter_p50,
            "p90": dsh_bico_filter_p90,
        }

    def filter_filter_preset_above_bico(self, min_refresh_ms: float = 39.0) -> List[DashboardsBiConnectorFilterPresetRecord]:
        """Return FilterPreset records in bi_connector where refresh_ms_bico >= threshold."""
        return [r for r in self._dsh_bico_filter_registry.values() if r.refresh_ms_bico >= min_refresh_ms]

    def export_filter_preset_snapshot_bico(self) -> str:
        """Serialize FilterPreset bi_connector registry state as JSON snapshot."""
        dsh_bico_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_bico_stage,
                "refresh_ms": r.refresh_ms_bico,
                "score": r.compute_filter_preset_score_bico(),
            }
            for r in self._dsh_bico_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "bi_connector", "entity": "FilterPreset", "rows": dsh_bico_filter_rows}, indent=2)

@dataclass
class DashboardsBiConnectorRefreshCursorRecord:
    """Business Intelligence Data Connector record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_bico_stage: str = "STREAMING"
    series_points_bico: float = 15.3
    dsh_bico_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "bico", "refresh_cursor"])
    dsh_bico_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_bico(self, weight: float = 1.5) -> float:
        """Evaluate bico weighted series_points score for RefreshCursor."""
        dsh_bico_refres_raw = (self.series_points_bico * weight) + 4.3
        dsh_bico_refres_clamped = max(11.0, min(50.0, dsh_bico_refres_raw))
        return round(dsh_bico_refres_clamped, 4)

    def validate_refresh_cursor_bounds_bico(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor bi_connector invariants and series_points bounds [11.0, 50.0]."""
        dsh_bico_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_bico_refres_issues.append("DSH-bico-06: missing refresh_cursor_id")
        if self.series_points_bico < 11.0 or self.series_points_bico > 50.0:
            dsh_bico_refres_issues.append(f"DSH-bico-06: series_points={self.series_points_bico} outside [11.0, 50.0]")
        if self.dashboards_bico_stage not in DSH_BI_CONNECTOR_STATES:
            dsh_bico_refres_issues.append(f"DSH-bico-06: invalid stage {self.dashboards_bico_stage}")
        return len(dsh_bico_refres_issues) == 0, dsh_bico_refres_issues


class DashboardsBiConnectorRefreshCursorProcessor:
    """Business Intelligence Data Connector processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 50
    DSH_REFRESH_CURSOR_FACTOR = 1.5

    def __init__(self):
        self._dsh_bico_refres_registry: Dict[str, DashboardsBiConnectorRefreshCursorRecord] = {}
        self._dsh_bico_refres_audit: List[str] = []

    def upsert_refresh_cursor_bico(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsBiConnectorRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in bi_connector."""
        dsh_bico_refres_rec = DashboardsBiConnectorRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_bico_stage=stage,
            series_points_bico=float(value),
        )
        self._dsh_bico_refres_registry[rec_id] = dsh_bico_refres_rec
        self._dsh_bico_refres_audit.append(f"DSH:bico:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_bico_refres_rec

    def audit_refresh_cursor_drift(self, dsh_bico_refres_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RefreshCursor threshold drift and integrity digest."""
        dsh_bico_refres_breaches = [x for x in dsh_bico_refres_obs if x < 11.0 or x > 50.0]
        dsh_bico_refres_digest_src = f"DSH:bico:RefreshCursor:{len(dsh_bico_refres_obs)}:{len(dsh_bico_refres_breaches)}"
        dsh_bico_refres_digest = hashlib.sha256(dsh_bico_refres_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_bico_refres_ratio = round(len(dsh_bico_refres_breaches) / float(len(dsh_bico_refres_obs)), 4) if dsh_bico_refres_obs else 0.0
        return {
            "entity": "RefreshCursor",
            "total": len(dsh_bico_refres_obs),
            "breaches": len(dsh_bico_refres_breaches),
            "breach_ratio": dsh_bico_refres_ratio,
            "digest": dsh_bico_refres_digest,
        }

    def filter_refresh_cursor_above_bico(self, min_series_points: float = 28.5) -> List[DashboardsBiConnectorRefreshCursorRecord]:
        """Return RefreshCursor records in bi_connector where series_points_bico >= threshold."""
        return [r for r in self._dsh_bico_refres_registry.values() if r.series_points_bico >= min_series_points]

    def export_refresh_cursor_snapshot_bico(self) -> str:
        """Serialize RefreshCursor bi_connector registry state as JSON snapshot."""
        dsh_bico_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_bico_stage,
                "series_points": r.series_points_bico,
                "score": r.compute_refresh_cursor_score_bico(),
            }
            for r in self._dsh_bico_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "bi_connector", "entity": "RefreshCursor", "rows": dsh_bico_refres_rows}, indent=2)
