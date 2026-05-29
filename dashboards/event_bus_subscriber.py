"""Enterprise LMS Dashboards: Domain Event Bus Subscriber.

Domain Code: DSH | Module: dashboards.event_bus_subscriber
Implements topic subscriptions, priority dispatch, and dead-letter handling for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_EVENT_BUS_SUBSCRIBER_VERSION = "2.6.0"
DSH_EVENT_BUS_SUBSCRIBER_SEED = 200
DSH_EVENT_BUS_SUBSCRIBER_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_EVENT_BUS_SUBSCRIBER_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsEventBusSubscriberDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.25
    series_points: float = 2.0
    cache_hit_pct: float = 30.0
    render_fps: float = 1.8
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "event_bus_subscriber"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_event_bus_subscriber_200"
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

class DashboardsEventBusSubscriberService:
    """Specialized Domain Event Bus Subscriber controller for Dashboards (DSH)."""

    def __init__(self, capacity: int = 300):
        self.capacity = capacity
        self._dashboards_event_bus_subscriber_items: Dict[str, DashboardsEventBusSubscriberDescriptor] = {}
        self._dashboards_event_bus_subscriber_events: List[str] = []

    def register_kpi_widget_dsh(self, item: DashboardsEventBusSubscriberDescriptor) -> DashboardsEventBusSubscriberDescriptor:
        """Register KpiWidget descriptor inside Dashboards event_bus_subscriber."""
        uid = item.dashboards_uid
        self._dashboards_event_bus_subscriber_items[uid] = item
        self._dashboards_event_bus_subscriber_events.append(f"DSH:EVENT_BUS_SUBSCRIBER:REG:{uid}")
        return item

    def summarize_telemetry_tile_dsh(self) -> Dict[str, Any]:
        """Summarize refresh_ms and series_points across registered TelemetryTile records."""
        items = list(self._dashboards_event_bus_subscriber_items.values())
        if not items:
            return {"domain": "dashboards", "archetype": "event_bus_subscriber", "count": 0, "refresh_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "refresh_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "series_points", 0.0) for it in items) / len(items)
        return {
            "domain": "dashboards",
            "archetype": "event_bus_subscriber",
            "count": len(items),
            "refresh_ms_avg": round(avg_m0, 4),
            "series_points_avg": round(avg_m1, 4),
        }

@dataclass
class DashboardsEventBusSubscriberKpiWidgetRecord:
    """Domain Event Bus Subscriber record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_evbusu_stage: str = "BOUND"
    refresh_ms_evbusu: float = 4.6
    dsh_evbusu_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "evbusu", "kpi_widget"])
    dsh_evbusu_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_evbusu(self, weight: float = 1.3) -> float:
        """Evaluate evbusu weighted refresh_ms score for KpiWidget."""
        dsh_evbusu_kpi_wi_raw = (self.refresh_ms_evbusu * weight) + 3.6
        dsh_evbusu_kpi_wi_clamped = max(1.0, min(100.0, dsh_evbusu_kpi_wi_raw))
        return round(dsh_evbusu_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget event_bus_subscriber invariants and refresh_ms bounds [1.0, 100.0]."""
        dsh_evbusu_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_evbusu_kpi_wi_issues.append("DSH-evbusu-01: missing kpi_widget_id")
        if self.refresh_ms_evbusu < 1.0 or self.refresh_ms_evbusu > 100.0:
            dsh_evbusu_kpi_wi_issues.append(f"DSH-evbusu-01: refresh_ms={self.refresh_ms_evbusu} outside [1.0, 100.0]")
        if self.dashboards_evbusu_stage not in DSH_EVENT_BUS_SUBSCRIBER_STATES:
            dsh_evbusu_kpi_wi_issues.append(f"DSH-evbusu-01: invalid stage {self.dashboards_evbusu_stage}")
        return len(dsh_evbusu_kpi_wi_issues) == 0, dsh_evbusu_kpi_wi_issues


class DashboardsEventBusSubscriberKpiWidgetProcessor:
    """Domain Event Bus Subscriber processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 100
    DSH_KPI_WIDGET_FACTOR = 1.3

    def __init__(self):
        self._dsh_evbusu_kpi_wi_registry: Dict[str, DashboardsEventBusSubscriberKpiWidgetRecord] = {}
        self._dsh_evbusu_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_evbusu(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsEventBusSubscriberKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in event_bus_subscriber."""
        dsh_evbusu_kpi_wi_rec = DashboardsEventBusSubscriberKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_evbusu_stage=stage,
            refresh_ms_evbusu=float(value),
        )
        self._dsh_evbusu_kpi_wi_registry[rec_id] = dsh_evbusu_kpi_wi_rec
        self._dsh_evbusu_kpi_wi_audit.append(f"DSH:evbusu:KpiWidget:{rec_id}={value:.2f}")
        return dsh_evbusu_kpi_wi_rec

    def audit_kpi_widget_drift(self, dsh_evbusu_kpi_wi_obs: List[float]) -> Dict[str, Any]:
        """Evaluate KpiWidget threshold drift and integrity digest."""
        dsh_evbusu_kpi_wi_breaches = [x for x in dsh_evbusu_kpi_wi_obs if x < 1.0 or x > 100.0]
        dsh_evbusu_kpi_wi_digest_src = f"DSH:evbusu:KpiWidget:{len(dsh_evbusu_kpi_wi_obs)}:{len(dsh_evbusu_kpi_wi_breaches)}"
        dsh_evbusu_kpi_wi_digest = hashlib.sha256(dsh_evbusu_kpi_wi_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_evbusu_kpi_wi_ratio = round(len(dsh_evbusu_kpi_wi_breaches) / float(len(dsh_evbusu_kpi_wi_obs)), 4) if dsh_evbusu_kpi_wi_obs else 0.0
        return {
            "entity": "KpiWidget",
            "total": len(dsh_evbusu_kpi_wi_obs),
            "breaches": len(dsh_evbusu_kpi_wi_breaches),
            "breach_ratio": dsh_evbusu_kpi_wi_ratio,
            "digest": dsh_evbusu_kpi_wi_digest,
        }

    def filter_kpi_widget_above_evbusu(self, min_refresh_ms: float = 1.0) -> List[DashboardsEventBusSubscriberKpiWidgetRecord]:
        """Return KpiWidget records in event_bus_subscriber where refresh_ms_evbusu >= threshold."""
        return [r for r in self._dsh_evbusu_kpi_wi_registry.values() if r.refresh_ms_evbusu >= min_refresh_ms]

    def export_kpi_widget_snapshot_evbusu(self) -> str:
        """Serialize KpiWidget event_bus_subscriber registry state as JSON snapshot."""
        dsh_evbusu_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_evbusu_stage,
                "refresh_ms": r.refresh_ms_evbusu,
                "score": r.compute_kpi_widget_score_evbusu(),
            }
            for r in self._dsh_evbusu_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "event_bus_subscriber", "entity": "KpiWidget", "rows": dsh_evbusu_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsEventBusSubscriberTelemetryTileRecord:
    """Domain Event Bus Subscriber record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_evbusu_stage: str = "STREAMING"
    series_points_evbusu: float = 12.1
    dsh_evbusu_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "evbusu", "telemetry_tile"])
    dsh_evbusu_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_evbusu(self, weight: float = 1.47) -> float:
        """Evaluate evbusu weighted series_points score for TelemetryTile."""
        dsh_evbusu_teleme_raw = (self.series_points_evbusu * weight) + 0.1
        dsh_evbusu_teleme_clamped = max(12.0, min(129.0, dsh_evbusu_teleme_raw))
        return round(dsh_evbusu_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile event_bus_subscriber invariants and series_points bounds [12.0, 129.0]."""
        dsh_evbusu_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_evbusu_teleme_issues.append("DSH-evbusu-02: missing telemetry_tile_id")
        if self.series_points_evbusu < 12.0 or self.series_points_evbusu > 129.0:
            dsh_evbusu_teleme_issues.append(f"DSH-evbusu-02: series_points={self.series_points_evbusu} outside [12.0, 129.0]")
        if self.dashboards_evbusu_stage not in DSH_EVENT_BUS_SUBSCRIBER_STATES:
            dsh_evbusu_teleme_issues.append(f"DSH-evbusu-02: invalid stage {self.dashboards_evbusu_stage}")
        return len(dsh_evbusu_teleme_issues) == 0, dsh_evbusu_teleme_issues


class DashboardsEventBusSubscriberTelemetryTileProcessor:
    """Domain Event Bus Subscriber processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 129
    DSH_TELEMETRY_TILE_FACTOR = 1.47

    def __init__(self):
        self._dsh_evbusu_teleme_registry: Dict[str, DashboardsEventBusSubscriberTelemetryTileRecord] = {}
        self._dsh_evbusu_teleme_audit: List[str] = []

    def upsert_telemetry_tile_evbusu(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsEventBusSubscriberTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in event_bus_subscriber."""
        dsh_evbusu_teleme_rec = DashboardsEventBusSubscriberTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_evbusu_stage=stage,
            series_points_evbusu=float(value),
        )
        self._dsh_evbusu_teleme_registry[rec_id] = dsh_evbusu_teleme_rec
        self._dsh_evbusu_teleme_audit.append(f"DSH:evbusu:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_evbusu_teleme_rec

    def entropy_telemetry_tile_buckets(self, dsh_evbusu_teleme_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for TelemetryTile."""
        if not dsh_evbusu_teleme_points:
            return {"entity": "TelemetryTile", "mode": "entropy_evbusu", "entropy": 0.0, "bins": bins}
        dsh_evbusu_teleme_lo, dsh_evbusu_teleme_hi = min(dsh_evbusu_teleme_points), max(dsh_evbusu_teleme_points)
        dsh_evbusu_teleme_span = (dsh_evbusu_teleme_hi - dsh_evbusu_teleme_lo) or 1.0
        dsh_evbusu_teleme_hist = [0] * bins
        for dsh_evbusu_teleme_p in dsh_evbusu_teleme_points:
            dsh_evbusu_teleme_bi = min(bins - 1, int(((dsh_evbusu_teleme_p - dsh_evbusu_teleme_lo) / dsh_evbusu_teleme_span) * bins))
            dsh_evbusu_teleme_hist[dsh_evbusu_teleme_bi] += 1
        dsh_evbusu_teleme_tot = float(len(dsh_evbusu_teleme_points))
        dsh_evbusu_teleme_ent = -sum((c / dsh_evbusu_teleme_tot) * math.log2(c / dsh_evbusu_teleme_tot) for c in dsh_evbusu_teleme_hist if c > 0)
        return {
            "entity": "TelemetryTile",
            "bins": dsh_evbusu_teleme_hist,
            "entropy": round(dsh_evbusu_teleme_ent, 4),
        }

    def filter_telemetry_tile_above_evbusu(self, min_series_points: float = 15.5) -> List[DashboardsEventBusSubscriberTelemetryTileRecord]:
        """Return TelemetryTile records in event_bus_subscriber where series_points_evbusu >= threshold."""
        return [r for r in self._dsh_evbusu_teleme_registry.values() if r.series_points_evbusu >= min_series_points]

    def export_telemetry_tile_snapshot_evbusu(self) -> str:
        """Serialize TelemetryTile event_bus_subscriber registry state as JSON snapshot."""
        dsh_evbusu_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_evbusu_stage,
                "series_points": r.series_points_evbusu,
                "score": r.compute_telemetry_tile_score_evbusu(),
            }
            for r in self._dsh_evbusu_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "event_bus_subscriber", "entity": "TelemetryTile", "rows": dsh_evbusu_teleme_rows}, indent=2)

@dataclass
class DashboardsEventBusSubscriberChartSeriesRecord:
    """Domain Event Bus Subscriber record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_evbusu_stage: str = "CACHED"
    cache_hit_pct_evbusu: float = 24.3
    dsh_evbusu_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "evbusu", "chart_series"])
    dsh_evbusu_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_evbusu(self, weight: float = 1.64) -> float:
        """Evaluate evbusu weighted cache_hit_pct score for ChartSeries."""
        dsh_evbusu_chart__raw = (self.cache_hit_pct_evbusu * weight) + 1.3
        dsh_evbusu_chart__clamped = max(23.0, min(158.0, dsh_evbusu_chart__raw))
        return round(dsh_evbusu_chart__clamped, 4)

    def validate_chart_series_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries event_bus_subscriber invariants and cache_hit_pct bounds [23.0, 158.0]."""
        dsh_evbusu_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_evbusu_chart__issues.append("DSH-evbusu-03: missing chart_series_id")
        if self.cache_hit_pct_evbusu < 23.0 or self.cache_hit_pct_evbusu > 158.0:
            dsh_evbusu_chart__issues.append(f"DSH-evbusu-03: cache_hit_pct={self.cache_hit_pct_evbusu} outside [23.0, 158.0]")
        if self.dashboards_evbusu_stage not in DSH_EVENT_BUS_SUBSCRIBER_STATES:
            dsh_evbusu_chart__issues.append(f"DSH-evbusu-03: invalid stage {self.dashboards_evbusu_stage}")
        return len(dsh_evbusu_chart__issues) == 0, dsh_evbusu_chart__issues


class DashboardsEventBusSubscriberChartSeriesProcessor:
    """Domain Event Bus Subscriber processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 158
    DSH_CHART_SERIES_FACTOR = 1.64

    def __init__(self):
        self._dsh_evbusu_chart__registry: Dict[str, DashboardsEventBusSubscriberChartSeriesRecord] = {}
        self._dsh_evbusu_chart__audit: List[str] = []

    def upsert_chart_series_evbusu(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsEventBusSubscriberChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in event_bus_subscriber."""
        dsh_evbusu_chart__rec = DashboardsEventBusSubscriberChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_evbusu_stage=stage,
            cache_hit_pct_evbusu=float(value),
        )
        self._dsh_evbusu_chart__registry[rec_id] = dsh_evbusu_chart__rec
        self._dsh_evbusu_chart__audit.append(f"DSH:evbusu:ChartSeries:{rec_id}={value:.2f}")
        return dsh_evbusu_chart__rec

    def evaluate_chart_series_cohort(self, dsh_evbusu_chart__samples: List[float]) -> Dict[str, Any]:
        """Compute ChartSeries cohort dispersion and z-score outlier count."""
        if not dsh_evbusu_chart__samples:
            return {"entity": "ChartSeries", "mode": "zscore_evbusu", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_evbusu_chart__scaled = [round((v * self.DSH_CHART_SERIES_FACTOR) + 1.3, 4) for v in dsh_evbusu_chart__samples]
        dsh_evbusu_chart__n = len(dsh_evbusu_chart__scaled)
        dsh_evbusu_chart__mean = sum(dsh_evbusu_chart__scaled) / float(dsh_evbusu_chart__n)
        dsh_evbusu_chart__var = sum((x - dsh_evbusu_chart__mean) ** 2 for x in dsh_evbusu_chart__scaled) / float(dsh_evbusu_chart__n)
        dsh_evbusu_chart__std = math.sqrt(dsh_evbusu_chart__var) or 1e-6
        dsh_evbusu_chart__outliers = sum(1 for x in dsh_evbusu_chart__scaled if abs(x - dsh_evbusu_chart__mean) > 2.0 * dsh_evbusu_chart__std)
        return {
            "entity": "ChartSeries",
            "metric": "cache_hit_pct",
            "count": dsh_evbusu_chart__n,
            "mean": round(dsh_evbusu_chart__mean, 4),
            "std_dev": round(dsh_evbusu_chart__std, 4),
            "outliers": dsh_evbusu_chart__outliers,
        }

    def filter_chart_series_above_evbusu(self, min_cache_hit_pct: float = 30.0) -> List[DashboardsEventBusSubscriberChartSeriesRecord]:
        """Return ChartSeries records in event_bus_subscriber where cache_hit_pct_evbusu >= threshold."""
        return [r for r in self._dsh_evbusu_chart__registry.values() if r.cache_hit_pct_evbusu >= min_cache_hit_pct]

    def export_chart_series_snapshot_evbusu(self) -> str:
        """Serialize ChartSeries event_bus_subscriber registry state as JSON snapshot."""
        dsh_evbusu_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_evbusu_stage,
                "cache_hit_pct": r.cache_hit_pct_evbusu,
                "score": r.compute_chart_series_score_evbusu(),
            }
            for r in self._dsh_evbusu_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "event_bus_subscriber", "entity": "ChartSeries", "rows": dsh_evbusu_chart__rows}, indent=2)

@dataclass
class DashboardsEventBusSubscriberPortalLayoutRecord:
    """Domain Event Bus Subscriber record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_evbusu_stage: str = "STALE"
    render_fps_evbusu: float = 11.5
    dsh_evbusu_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "evbusu", "portal_layout"])
    dsh_evbusu_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_evbusu(self, weight: float = 1.81) -> float:
        """Evaluate evbusu weighted render_fps score for PortalLayout."""
        dsh_evbusu_portal_raw = (self.render_fps_evbusu * weight) + 2.5
        dsh_evbusu_portal_clamped = max(9.0, min(187.0, dsh_evbusu_portal_raw))
        return round(dsh_evbusu_portal_clamped, 4)

    def validate_portal_layout_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout event_bus_subscriber invariants and render_fps bounds [9.0, 187.0]."""
        dsh_evbusu_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_evbusu_portal_issues.append("DSH-evbusu-04: missing portal_layout_id")
        if self.render_fps_evbusu < 9.0 or self.render_fps_evbusu > 187.0:
            dsh_evbusu_portal_issues.append(f"DSH-evbusu-04: render_fps={self.render_fps_evbusu} outside [9.0, 187.0]")
        if self.dashboards_evbusu_stage not in DSH_EVENT_BUS_SUBSCRIBER_STATES:
            dsh_evbusu_portal_issues.append(f"DSH-evbusu-04: invalid stage {self.dashboards_evbusu_stage}")
        return len(dsh_evbusu_portal_issues) == 0, dsh_evbusu_portal_issues


class DashboardsEventBusSubscriberPortalLayoutProcessor:
    """Domain Event Bus Subscriber processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 187
    DSH_PORTAL_LAYOUT_FACTOR = 1.81

    def __init__(self):
        self._dsh_evbusu_portal_registry: Dict[str, DashboardsEventBusSubscriberPortalLayoutRecord] = {}
        self._dsh_evbusu_portal_audit: List[str] = []

    def upsert_portal_layout_evbusu(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsEventBusSubscriberPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in event_bus_subscriber."""
        dsh_evbusu_portal_rec = DashboardsEventBusSubscriberPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_evbusu_stage=stage,
            render_fps_evbusu=float(value),
        )
        self._dsh_evbusu_portal_registry[rec_id] = dsh_evbusu_portal_rec
        self._dsh_evbusu_portal_audit.append(f"DSH:evbusu:PortalLayout:{rec_id}={value:.2f}")
        return dsh_evbusu_portal_rec

    def smooth_portal_layout_series(self, dsh_evbusu_portal_series: List[float], alpha: float = 0.38) -> Dict[str, Any]:
        """Apply exponential smoothing over PortalLayout render_fps time series."""
        if not dsh_evbusu_portal_series:
            return {"entity": "PortalLayout", "mode": "ema_evbusu", "ema": 0.0, "slope": 0.0}
        dsh_evbusu_portal_ema = dsh_evbusu_portal_series[0] * self.DSH_PORTAL_LAYOUT_FACTOR
        dsh_evbusu_portal_prev = dsh_evbusu_portal_ema
        for dsh_evbusu_portal_pt in dsh_evbusu_portal_series[1:]:
            dsh_evbusu_portal_prev = dsh_evbusu_portal_ema
            dsh_evbusu_portal_adj = (dsh_evbusu_portal_pt * self.DSH_PORTAL_LAYOUT_FACTOR) + 2.5
            dsh_evbusu_portal_ema = (alpha * dsh_evbusu_portal_adj) + ((1.0 - alpha) * dsh_evbusu_portal_ema)
        return {
            "entity": "PortalLayout",
            "metric": "render_fps",
            "ema": round(dsh_evbusu_portal_ema, 4),
            "slope": round(dsh_evbusu_portal_ema - dsh_evbusu_portal_prev, 4),
        }

    def filter_portal_layout_above_evbusu(self, min_render_fps: float = 19.5) -> List[DashboardsEventBusSubscriberPortalLayoutRecord]:
        """Return PortalLayout records in event_bus_subscriber where render_fps_evbusu >= threshold."""
        return [r for r in self._dsh_evbusu_portal_registry.values() if r.render_fps_evbusu >= min_render_fps]

    def export_portal_layout_snapshot_evbusu(self) -> str:
        """Serialize PortalLayout event_bus_subscriber registry state as JSON snapshot."""
        dsh_evbusu_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_evbusu_stage,
                "render_fps": r.render_fps_evbusu,
                "score": r.compute_portal_layout_score_evbusu(),
            }
            for r in self._dsh_evbusu_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "event_bus_subscriber", "entity": "PortalLayout", "rows": dsh_evbusu_portal_rows}, indent=2)

@dataclass
class DashboardsEventBusSubscriberFilterPresetRecord:
    """Domain Event Bus Subscriber record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_evbusu_stage: str = "BOUND"
    refresh_ms_evbusu: float = 23.7
    dsh_evbusu_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "evbusu", "filter_preset"])
    dsh_evbusu_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_evbusu(self, weight: float = 1.13) -> float:
        """Evaluate evbusu weighted refresh_ms score for FilterPreset."""
        dsh_evbusu_filter_raw = (self.refresh_ms_evbusu * weight) + 3.7
        dsh_evbusu_filter_clamped = max(20.0, min(66.0, dsh_evbusu_filter_raw))
        return round(dsh_evbusu_filter_clamped, 4)

    def validate_filter_preset_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset event_bus_subscriber invariants and refresh_ms bounds [20.0, 66.0]."""
        dsh_evbusu_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_evbusu_filter_issues.append("DSH-evbusu-05: missing filter_preset_id")
        if self.refresh_ms_evbusu < 20.0 or self.refresh_ms_evbusu > 66.0:
            dsh_evbusu_filter_issues.append(f"DSH-evbusu-05: refresh_ms={self.refresh_ms_evbusu} outside [20.0, 66.0]")
        if self.dashboards_evbusu_stage not in DSH_EVENT_BUS_SUBSCRIBER_STATES:
            dsh_evbusu_filter_issues.append(f"DSH-evbusu-05: invalid stage {self.dashboards_evbusu_stage}")
        return len(dsh_evbusu_filter_issues) == 0, dsh_evbusu_filter_issues


class DashboardsEventBusSubscriberFilterPresetProcessor:
    """Domain Event Bus Subscriber processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 66
    DSH_FILTER_PRESET_FACTOR = 1.13

    def __init__(self):
        self._dsh_evbusu_filter_registry: Dict[str, DashboardsEventBusSubscriberFilterPresetRecord] = {}
        self._dsh_evbusu_filter_audit: List[str] = []

    def upsert_filter_preset_evbusu(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsEventBusSubscriberFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in event_bus_subscriber."""
        dsh_evbusu_filter_rec = DashboardsEventBusSubscriberFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_evbusu_stage=stage,
            refresh_ms_evbusu=float(value),
        )
        self._dsh_evbusu_filter_registry[rec_id] = dsh_evbusu_filter_rec
        self._dsh_evbusu_filter_audit.append(f"DSH:evbusu:FilterPreset:{rec_id}={value:.2f}")
        return dsh_evbusu_filter_rec

    def quantiles_filter_preset_band(self, dsh_evbusu_filter_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for FilterPreset refresh_ms."""
        if not dsh_evbusu_filter_values:
            return {"entity": "FilterPreset", "mode": "quantile_evbusu", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_evbusu_filter_sorted = sorted(round(v * self.DSH_FILTER_PRESET_FACTOR + 3.7, 4) for v in dsh_evbusu_filter_values)
        dsh_evbusu_filter_k = len(dsh_evbusu_filter_sorted) - 1
        dsh_evbusu_filter_p25 = dsh_evbusu_filter_sorted[int(0.25 * dsh_evbusu_filter_k)]
        dsh_evbusu_filter_p50 = dsh_evbusu_filter_sorted[int(0.50 * dsh_evbusu_filter_k)]
        dsh_evbusu_filter_p90 = dsh_evbusu_filter_sorted[int(0.90 * dsh_evbusu_filter_k)]
        return {
            "entity": "FilterPreset",
            "metric": "refresh_ms",
            "p25": dsh_evbusu_filter_p25,
            "p50": dsh_evbusu_filter_p50,
            "p90": dsh_evbusu_filter_p90,
        }

    def filter_filter_preset_above_evbusu(self, min_refresh_ms: float = 34.0) -> List[DashboardsEventBusSubscriberFilterPresetRecord]:
        """Return FilterPreset records in event_bus_subscriber where refresh_ms_evbusu >= threshold."""
        return [r for r in self._dsh_evbusu_filter_registry.values() if r.refresh_ms_evbusu >= min_refresh_ms]

    def export_filter_preset_snapshot_evbusu(self) -> str:
        """Serialize FilterPreset event_bus_subscriber registry state as JSON snapshot."""
        dsh_evbusu_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_evbusu_stage,
                "refresh_ms": r.refresh_ms_evbusu,
                "score": r.compute_filter_preset_score_evbusu(),
            }
            for r in self._dsh_evbusu_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "event_bus_subscriber", "entity": "FilterPreset", "rows": dsh_evbusu_filter_rows}, indent=2)

@dataclass
class DashboardsEventBusSubscriberRefreshCursorRecord:
    """Domain Event Bus Subscriber record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_evbusu_stage: str = "STREAMING"
    series_points_evbusu: float = 6.2
    dsh_evbusu_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "evbusu", "refresh_cursor"])
    dsh_evbusu_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_evbusu(self, weight: float = 1.3) -> float:
        """Evaluate evbusu weighted series_points score for RefreshCursor."""
        dsh_evbusu_refres_raw = (self.series_points_evbusu * weight) + 0.2
        dsh_evbusu_refres_clamped = max(6.0, min(95.0, dsh_evbusu_refres_raw))
        return round(dsh_evbusu_refres_clamped, 4)

    def validate_refresh_cursor_bounds_evbusu(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor event_bus_subscriber invariants and series_points bounds [6.0, 95.0]."""
        dsh_evbusu_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_evbusu_refres_issues.append("DSH-evbusu-06: missing refresh_cursor_id")
        if self.series_points_evbusu < 6.0 or self.series_points_evbusu > 95.0:
            dsh_evbusu_refres_issues.append(f"DSH-evbusu-06: series_points={self.series_points_evbusu} outside [6.0, 95.0]")
        if self.dashboards_evbusu_stage not in DSH_EVENT_BUS_SUBSCRIBER_STATES:
            dsh_evbusu_refres_issues.append(f"DSH-evbusu-06: invalid stage {self.dashboards_evbusu_stage}")
        return len(dsh_evbusu_refres_issues) == 0, dsh_evbusu_refres_issues


class DashboardsEventBusSubscriberRefreshCursorProcessor:
    """Domain Event Bus Subscriber processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 95
    DSH_REFRESH_CURSOR_FACTOR = 1.3

    def __init__(self):
        self._dsh_evbusu_refres_registry: Dict[str, DashboardsEventBusSubscriberRefreshCursorRecord] = {}
        self._dsh_evbusu_refres_audit: List[str] = []

    def upsert_refresh_cursor_evbusu(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsEventBusSubscriberRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in event_bus_subscriber."""
        dsh_evbusu_refres_rec = DashboardsEventBusSubscriberRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_evbusu_stage=stage,
            series_points_evbusu=float(value),
        )
        self._dsh_evbusu_refres_registry[rec_id] = dsh_evbusu_refres_rec
        self._dsh_evbusu_refres_audit.append(f"DSH:evbusu:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_evbusu_refres_rec

    def audit_refresh_cursor_drift(self, dsh_evbusu_refres_obs: List[float]) -> Dict[str, Any]:
        """Evaluate RefreshCursor threshold drift and integrity digest."""
        dsh_evbusu_refres_breaches = [x for x in dsh_evbusu_refres_obs if x < 6.0 or x > 95.0]
        dsh_evbusu_refres_digest_src = f"DSH:evbusu:RefreshCursor:{len(dsh_evbusu_refres_obs)}:{len(dsh_evbusu_refres_breaches)}"
        dsh_evbusu_refres_digest = hashlib.sha256(dsh_evbusu_refres_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_evbusu_refres_ratio = round(len(dsh_evbusu_refres_breaches) / float(len(dsh_evbusu_refres_obs)), 4) if dsh_evbusu_refres_obs else 0.0
        return {
            "entity": "RefreshCursor",
            "total": len(dsh_evbusu_refres_obs),
            "breaches": len(dsh_evbusu_refres_breaches),
            "breach_ratio": dsh_evbusu_refres_ratio,
            "digest": dsh_evbusu_refres_digest,
        }

    def filter_refresh_cursor_above_evbusu(self, min_series_points: float = 23.5) -> List[DashboardsEventBusSubscriberRefreshCursorRecord]:
        """Return RefreshCursor records in event_bus_subscriber where series_points_evbusu >= threshold."""
        return [r for r in self._dsh_evbusu_refres_registry.values() if r.series_points_evbusu >= min_series_points]

    def export_refresh_cursor_snapshot_evbusu(self) -> str:
        """Serialize RefreshCursor event_bus_subscriber registry state as JSON snapshot."""
        dsh_evbusu_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_evbusu_stage,
                "series_points": r.series_points_evbusu,
                "score": r.compute_refresh_cursor_score_evbusu(),
            }
            for r in self._dsh_evbusu_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "event_bus_subscriber", "entity": "RefreshCursor", "rows": dsh_evbusu_refres_rows}, indent=2)
