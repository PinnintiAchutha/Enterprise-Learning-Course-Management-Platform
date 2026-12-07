"""Enterprise LMS Dashboards: Distributed Cache Adapter.

Domain Code: DSH | Module: dashboards.cache_layer
Implements OrderedDict LRU eviction, TTL expiration, and tag-based invalidation for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_CACHE_LAYER_VERSION = "2.6.8"
DSH_CACHE_LAYER_SEED = 228
DSH_CACHE_LAYER_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_CACHE_LAYER_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsCacheLayerDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.53
    series_points: float = 1.9
    cache_hit_pct: float = 58.0
    render_fps: float = 1.2
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "cache_layer"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_cache_layer_228"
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

class DashboardsCacheLayerAdapter:
    """LRU + TTL distributed cache adapter for Dashboards (DSH)."""

    def __init__(self, max_entries: int = 484, default_ttl: float = 168.0):
        self.max_entries = max(16, max_entries)
        self.default_ttl = max(1.0, default_ttl)
        self._dashboards_store: OrderedDict[str, Tuple[Any, float, Set[str]]] = OrderedDict()
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)
        self._hits = 0
        self._misses = 0
        self._evictions = 0

    def put_kpi_widget(self, key: str, value: Any, ttl: Optional[float] = None, tags: Optional[Iterable[str]] = None) -> None:
        """Store KpiWidget payload under key with TTL and optional invalidation tags."""
        expires_at = time.monotonic() + (ttl if ttl is not None else self.default_ttl)
        tag_set = set(tags or ())
        if key in self._dashboards_store:
            self._dashboards_store.move_to_end(key)
        self._dashboards_store[key] = (value, expires_at, tag_set)
        for tag in tag_set:
            self._tag_index[tag].add(key)
        while len(self._dashboards_store) > self.max_entries:
            evicted_key, (_, _, ev_tags) = self._dashboards_store.popitem(last=False)
            for t in ev_tags:
                self._tag_index[t].discard(evicted_key)
            self._evictions += 1

    def get_kpi_widget(self, key: str, default: Any = None) -> Any:
        """Fetch cached KpiWidget entry if present and unexpired."""
        entry = self._dashboards_store.get(key)
        if entry is None:
            self._misses += 1
            return default
        val, exp, tags = entry
        if time.monotonic() > exp:
            self._dashboards_store.pop(key, None)
            for t in tags:
                self._tag_index[t].discard(key)
            self._misses += 1
            return default
        self._dashboards_store.move_to_end(key)
        self._hits += 1
        return val

    def invalidate_telemetry_tile_tag(self, tag: str) -> int:
        """Invalidate all TelemetryTile keys associated with tag."""
        keys = list(self._tag_index.pop(tag, ()))
        removed = 0
        for k in keys:
            if self._dashboards_store.pop(k, None) is not None:
                removed += 1
        return removed

    def cache_efficiency_dsh(self) -> Dict[str, Any]:
        total = self._hits + self._misses
        return {
            "domain": "dashboards",
            "entries": len(self._dashboards_store),
            "hits": self._hits,
            "misses": self._misses,
            "evictions": self._evictions,
            "hit_ratio": round(self._hits / total, 4) if total else 0.0,
        }

@dataclass
class DashboardsCacheLayerKpiWidgetRecord:
    """Distributed Cache Adapter record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_cala_stage: str = "BOUND"
    refresh_ms_cala: float = 6.6
    dsh_cala_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "cala", "kpi_widget"])
    dsh_cala_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_cala(self, weight: float = 1.58) -> float:
        """Evaluate cala weighted refresh_ms score for KpiWidget."""
        dsh_cala_kpi_wi_raw = (self.refresh_ms_cala * weight) + 2.6
        dsh_cala_kpi_wi_clamped = max(4.0, min(128.0, dsh_cala_kpi_wi_raw))
        return round(dsh_cala_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget cache_layer invariants and refresh_ms bounds [4.0, 128.0]."""
        dsh_cala_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_cala_kpi_wi_issues.append("DSH-cala-01: missing kpi_widget_id")
        if self.refresh_ms_cala < 4.0 or self.refresh_ms_cala > 128.0:
            dsh_cala_kpi_wi_issues.append(f"DSH-cala-01: refresh_ms={self.refresh_ms_cala} outside [4.0, 128.0]")
        if self.dashboards_cala_stage not in DSH_CACHE_LAYER_STATES:
            dsh_cala_kpi_wi_issues.append(f"DSH-cala-01: invalid stage {self.dashboards_cala_stage}")
        return len(dsh_cala_kpi_wi_issues) == 0, dsh_cala_kpi_wi_issues


class DashboardsCacheLayerKpiWidgetProcessor:
    """Distributed Cache Adapter processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 128
    DSH_KPI_WIDGET_FACTOR = 1.58

    def __init__(self):
        self._dsh_cala_kpi_wi_registry: Dict[str, DashboardsCacheLayerKpiWidgetRecord] = {}
        self._dsh_cala_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_cala(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsCacheLayerKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in cache_layer."""
        dsh_cala_kpi_wi_rec = DashboardsCacheLayerKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_cala_stage=stage,
            refresh_ms_cala=float(value),
        )
        self._dsh_cala_kpi_wi_registry[rec_id] = dsh_cala_kpi_wi_rec
        self._dsh_cala_kpi_wi_audit.append(f"DSH:cala:KpiWidget:{rec_id}={value:.2f}")
        return dsh_cala_kpi_wi_rec

    def quantiles_kpi_widget_band(self, dsh_cala_kpi_wi_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for KpiWidget refresh_ms."""
        if not dsh_cala_kpi_wi_values:
            return {"entity": "KpiWidget", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_cala_kpi_wi_sorted = sorted(round(v * self.DSH_KPI_WIDGET_FACTOR + 2.6, 4) for v in dsh_cala_kpi_wi_values)
        dsh_cala_kpi_wi_k = len(dsh_cala_kpi_wi_sorted) - 1
        dsh_cala_kpi_wi_p25 = dsh_cala_kpi_wi_sorted[int(0.25 * dsh_cala_kpi_wi_k)]
        dsh_cala_kpi_wi_p50 = dsh_cala_kpi_wi_sorted[int(0.50 * dsh_cala_kpi_wi_k)]
        dsh_cala_kpi_wi_p90 = dsh_cala_kpi_wi_sorted[int(0.90 * dsh_cala_kpi_wi_k)]
        return {
            "entity": "KpiWidget",
            "metric": "refresh_ms",
            "p25": dsh_cala_kpi_wi_p25,
            "p50": dsh_cala_kpi_wi_p50,
            "p90": dsh_cala_kpi_wi_p90,
        }

    def filter_kpi_widget_above_cala(self, min_refresh_ms: float = 4.0) -> List[DashboardsCacheLayerKpiWidgetRecord]:
        """Return KpiWidget records in cache_layer where refresh_ms_cala >= threshold."""
        return [r for r in self._dsh_cala_kpi_wi_registry.values() if r.refresh_ms_cala >= min_refresh_ms]

    def export_kpi_widget_snapshot_cala(self) -> str:
        """Serialize KpiWidget cache_layer registry state as JSON snapshot."""
        dsh_cala_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_cala_stage,
                "refresh_ms": r.refresh_ms_cala,
                "score": r.compute_kpi_widget_score_cala(),
            }
            for r in self._dsh_cala_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "cache_layer", "entity": "KpiWidget", "rows": dsh_cala_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsCacheLayerTelemetryTileRecord:
    """Distributed Cache Adapter record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_cala_stage: str = "STREAMING"
    series_points_cala: float = 16.9
    dsh_cala_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "cala", "telemetry_tile"])
    dsh_cala_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_cala(self, weight: float = 1.75) -> float:
        """Evaluate cala weighted series_points score for TelemetryTile."""
        dsh_cala_teleme_raw = (self.series_points_cala * weight) + 1.9
        dsh_cala_teleme_clamped = max(15.0, min(157.0, dsh_cala_teleme_raw))
        return round(dsh_cala_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile cache_layer invariants and series_points bounds [15.0, 157.0]."""
        dsh_cala_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_cala_teleme_issues.append("DSH-cala-02: missing telemetry_tile_id")
        if self.series_points_cala < 15.0 or self.series_points_cala > 157.0:
            dsh_cala_teleme_issues.append(f"DSH-cala-02: series_points={self.series_points_cala} outside [15.0, 157.0]")
        if self.dashboards_cala_stage not in DSH_CACHE_LAYER_STATES:
            dsh_cala_teleme_issues.append(f"DSH-cala-02: invalid stage {self.dashboards_cala_stage}")
        return len(dsh_cala_teleme_issues) == 0, dsh_cala_teleme_issues


class DashboardsCacheLayerTelemetryTileProcessor:
    """Distributed Cache Adapter processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 157
    DSH_TELEMETRY_TILE_FACTOR = 1.75

    def __init__(self):
        self._dsh_cala_teleme_registry: Dict[str, DashboardsCacheLayerTelemetryTileRecord] = {}
        self._dsh_cala_teleme_audit: List[str] = []

    def upsert_telemetry_tile_cala(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsCacheLayerTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in cache_layer."""
        dsh_cala_teleme_rec = DashboardsCacheLayerTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_cala_stage=stage,
            series_points_cala=float(value),
        )
        self._dsh_cala_teleme_registry[rec_id] = dsh_cala_teleme_rec
        self._dsh_cala_teleme_audit.append(f"DSH:cala:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_cala_teleme_rec

    def audit_telemetry_tile_drift(self, dsh_cala_teleme_obs: List[float]) -> Dict[str, Any]:
        """Evaluate TelemetryTile threshold drift and integrity digest."""
        dsh_cala_teleme_breaches = [x for x in dsh_cala_teleme_obs if x < 15.0 or x > 157.0]
        dsh_cala_teleme_digest_src = f"DSH:cala:TelemetryTile:{len(dsh_cala_teleme_obs)}:{len(dsh_cala_teleme_breaches)}"
        dsh_cala_teleme_digest = hashlib.sha256(dsh_cala_teleme_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_cala_teleme_ratio = round(len(dsh_cala_teleme_breaches) / float(len(dsh_cala_teleme_obs)), 4) if dsh_cala_teleme_obs else 0.0
        return {
            "entity": "TelemetryTile",
            "total": len(dsh_cala_teleme_obs),
            "breaches": len(dsh_cala_teleme_breaches),
            "breach_ratio": dsh_cala_teleme_ratio,
            "digest": dsh_cala_teleme_digest,
        }

    def filter_telemetry_tile_above_cala(self, min_series_points: float = 18.5) -> List[DashboardsCacheLayerTelemetryTileRecord]:
        """Return TelemetryTile records in cache_layer where series_points_cala >= threshold."""
        return [r for r in self._dsh_cala_teleme_registry.values() if r.series_points_cala >= min_series_points]

    def export_telemetry_tile_snapshot_cala(self) -> str:
        """Serialize TelemetryTile cache_layer registry state as JSON snapshot."""
        dsh_cala_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_cala_stage,
                "series_points": r.series_points_cala,
                "score": r.compute_telemetry_tile_score_cala(),
            }
            for r in self._dsh_cala_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "cache_layer", "entity": "TelemetryTile", "rows": dsh_cala_teleme_rows}, indent=2)

@dataclass
class DashboardsCacheLayerChartSeriesRecord:
    """Distributed Cache Adapter record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_cala_stage: str = "CACHED"
    cache_hit_pct_cala: float = 2.2
    dsh_cala_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "cala", "chart_series"])
    dsh_cala_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_cala(self, weight: float = 1.07) -> float:
        """Evaluate cala weighted cache_hit_pct score for ChartSeries."""
        dsh_cala_chart__raw = (self.cache_hit_pct_cala * weight) + 1.2
        dsh_cala_chart__clamped = max(1.0, min(186.0, dsh_cala_chart__raw))
        return round(dsh_cala_chart__clamped, 4)

    def validate_chart_series_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries cache_layer invariants and cache_hit_pct bounds [1.0, 186.0]."""
        dsh_cala_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_cala_chart__issues.append("DSH-cala-03: missing chart_series_id")
        if self.cache_hit_pct_cala < 1.0 or self.cache_hit_pct_cala > 186.0:
            dsh_cala_chart__issues.append(f"DSH-cala-03: cache_hit_pct={self.cache_hit_pct_cala} outside [1.0, 186.0]")
        if self.dashboards_cala_stage not in DSH_CACHE_LAYER_STATES:
            dsh_cala_chart__issues.append(f"DSH-cala-03: invalid stage {self.dashboards_cala_stage}")
        return len(dsh_cala_chart__issues) == 0, dsh_cala_chart__issues


class DashboardsCacheLayerChartSeriesProcessor:
    """Distributed Cache Adapter processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 186
    DSH_CHART_SERIES_FACTOR = 1.07

    def __init__(self):
        self._dsh_cala_chart__registry: Dict[str, DashboardsCacheLayerChartSeriesRecord] = {}
        self._dsh_cala_chart__audit: List[str] = []

    def upsert_chart_series_cala(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsCacheLayerChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in cache_layer."""
        dsh_cala_chart__rec = DashboardsCacheLayerChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_cala_stage=stage,
            cache_hit_pct_cala=float(value),
        )
        self._dsh_cala_chart__registry[rec_id] = dsh_cala_chart__rec
        self._dsh_cala_chart__audit.append(f"DSH:cala:ChartSeries:{rec_id}={value:.2f}")
        return dsh_cala_chart__rec

    def entropy_chart_series_buckets(self, dsh_cala_chart__points: List[float], bins: int = 6) -> Dict[str, Any]:
        """Compute Shannon entropy across 6 histogram buckets for ChartSeries."""
        if not dsh_cala_chart__points:
            return {"entity": "ChartSeries", "mode": "entropy_cala", "entropy": 0.0, "bins": bins}
        dsh_cala_chart__lo, dsh_cala_chart__hi = min(dsh_cala_chart__points), max(dsh_cala_chart__points)
        dsh_cala_chart__span = (dsh_cala_chart__hi - dsh_cala_chart__lo) or 1.0
        dsh_cala_chart__hist = [0] * bins
        for dsh_cala_chart__p in dsh_cala_chart__points:
            dsh_cala_chart__bi = min(bins - 1, int(((dsh_cala_chart__p - dsh_cala_chart__lo) / dsh_cala_chart__span) * bins))
            dsh_cala_chart__hist[dsh_cala_chart__bi] += 1
        dsh_cala_chart__tot = float(len(dsh_cala_chart__points))
        dsh_cala_chart__ent = -sum((c / dsh_cala_chart__tot) * math.log2(c / dsh_cala_chart__tot) for c in dsh_cala_chart__hist if c > 0)
        return {
            "entity": "ChartSeries",
            "bins": dsh_cala_chart__hist,
            "entropy": round(dsh_cala_chart__ent, 4),
        }

    def filter_chart_series_above_cala(self, min_cache_hit_pct: float = 8.0) -> List[DashboardsCacheLayerChartSeriesRecord]:
        """Return ChartSeries records in cache_layer where cache_hit_pct_cala >= threshold."""
        return [r for r in self._dsh_cala_chart__registry.values() if r.cache_hit_pct_cala >= min_cache_hit_pct]

    def export_chart_series_snapshot_cala(self) -> str:
        """Serialize ChartSeries cache_layer registry state as JSON snapshot."""
        dsh_cala_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_cala_stage,
                "cache_hit_pct": r.cache_hit_pct_cala,
                "score": r.compute_chart_series_score_cala(),
            }
            for r in self._dsh_cala_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "cache_layer", "entity": "ChartSeries", "rows": dsh_cala_chart__rows}, indent=2)

@dataclass
class DashboardsCacheLayerPortalLayoutRecord:
    """Distributed Cache Adapter record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_cala_stage: str = "STALE"
    render_fps_cala: float = 12.5
    dsh_cala_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "cala", "portal_layout"])
    dsh_cala_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_cala(self, weight: float = 1.24) -> float:
        """Evaluate cala weighted render_fps score for PortalLayout."""
        dsh_cala_portal_raw = (self.render_fps_cala * weight) + 0.5
        dsh_cala_portal_clamped = max(12.0, min(65.0, dsh_cala_portal_raw))
        return round(dsh_cala_portal_clamped, 4)

    def validate_portal_layout_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout cache_layer invariants and render_fps bounds [12.0, 65.0]."""
        dsh_cala_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_cala_portal_issues.append("DSH-cala-04: missing portal_layout_id")
        if self.render_fps_cala < 12.0 or self.render_fps_cala > 65.0:
            dsh_cala_portal_issues.append(f"DSH-cala-04: render_fps={self.render_fps_cala} outside [12.0, 65.0]")
        if self.dashboards_cala_stage not in DSH_CACHE_LAYER_STATES:
            dsh_cala_portal_issues.append(f"DSH-cala-04: invalid stage {self.dashboards_cala_stage}")
        return len(dsh_cala_portal_issues) == 0, dsh_cala_portal_issues


class DashboardsCacheLayerPortalLayoutProcessor:
    """Distributed Cache Adapter processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 65
    DSH_PORTAL_LAYOUT_FACTOR = 1.24

    def __init__(self):
        self._dsh_cala_portal_registry: Dict[str, DashboardsCacheLayerPortalLayoutRecord] = {}
        self._dsh_cala_portal_audit: List[str] = []

    def upsert_portal_layout_cala(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsCacheLayerPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in cache_layer."""
        dsh_cala_portal_rec = DashboardsCacheLayerPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_cala_stage=stage,
            render_fps_cala=float(value),
        )
        self._dsh_cala_portal_registry[rec_id] = dsh_cala_portal_rec
        self._dsh_cala_portal_audit.append(f"DSH:cala:PortalLayout:{rec_id}={value:.2f}")
        return dsh_cala_portal_rec

    def evaluate_portal_layout_cohort(self, dsh_cala_portal_samples: List[float]) -> Dict[str, Any]:
        """Compute PortalLayout cohort dispersion and z-score outlier count."""
        if not dsh_cala_portal_samples:
            return {"entity": "PortalLayout", "mode": "zscore_cala", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_cala_portal_scaled = [round((v * self.DSH_PORTAL_LAYOUT_FACTOR) + 0.5, 4) for v in dsh_cala_portal_samples]
        dsh_cala_portal_n = len(dsh_cala_portal_scaled)
        dsh_cala_portal_mean = sum(dsh_cala_portal_scaled) / float(dsh_cala_portal_n)
        dsh_cala_portal_var = sum((x - dsh_cala_portal_mean) ** 2 for x in dsh_cala_portal_scaled) / float(dsh_cala_portal_n)
        dsh_cala_portal_std = math.sqrt(dsh_cala_portal_var) or 1e-6
        dsh_cala_portal_outliers = sum(1 for x in dsh_cala_portal_scaled if abs(x - dsh_cala_portal_mean) > 2.0 * dsh_cala_portal_std)
        return {
            "entity": "PortalLayout",
            "metric": "render_fps",
            "count": dsh_cala_portal_n,
            "mean": round(dsh_cala_portal_mean, 4),
            "std_dev": round(dsh_cala_portal_std, 4),
            "outliers": dsh_cala_portal_outliers,
        }

    def filter_portal_layout_above_cala(self, min_render_fps: float = 22.5) -> List[DashboardsCacheLayerPortalLayoutRecord]:
        """Return PortalLayout records in cache_layer where render_fps_cala >= threshold."""
        return [r for r in self._dsh_cala_portal_registry.values() if r.render_fps_cala >= min_render_fps]

    def export_portal_layout_snapshot_cala(self) -> str:
        """Serialize PortalLayout cache_layer registry state as JSON snapshot."""
        dsh_cala_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_cala_stage,
                "render_fps": r.render_fps_cala,
                "score": r.compute_portal_layout_score_cala(),
            }
            for r in self._dsh_cala_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "cache_layer", "entity": "PortalLayout", "rows": dsh_cala_portal_rows}, indent=2)

@dataclass
class DashboardsCacheLayerFilterPresetRecord:
    """Distributed Cache Adapter record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_cala_stage: str = "BOUND"
    refresh_ms_cala: float = 27.5
    dsh_cala_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "cala", "filter_preset"])
    dsh_cala_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_cala(self, weight: float = 1.41) -> float:
        """Evaluate cala weighted refresh_ms score for FilterPreset."""
        dsh_cala_filter_raw = (self.refresh_ms_cala * weight) + 4.5
        dsh_cala_filter_clamped = max(23.0, min(94.0, dsh_cala_filter_raw))
        return round(dsh_cala_filter_clamped, 4)

    def validate_filter_preset_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset cache_layer invariants and refresh_ms bounds [23.0, 94.0]."""
        dsh_cala_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_cala_filter_issues.append("DSH-cala-05: missing filter_preset_id")
        if self.refresh_ms_cala < 23.0 or self.refresh_ms_cala > 94.0:
            dsh_cala_filter_issues.append(f"DSH-cala-05: refresh_ms={self.refresh_ms_cala} outside [23.0, 94.0]")
        if self.dashboards_cala_stage not in DSH_CACHE_LAYER_STATES:
            dsh_cala_filter_issues.append(f"DSH-cala-05: invalid stage {self.dashboards_cala_stage}")
        return len(dsh_cala_filter_issues) == 0, dsh_cala_filter_issues


class DashboardsCacheLayerFilterPresetProcessor:
    """Distributed Cache Adapter processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 94
    DSH_FILTER_PRESET_FACTOR = 1.41

    def __init__(self):
        self._dsh_cala_filter_registry: Dict[str, DashboardsCacheLayerFilterPresetRecord] = {}
        self._dsh_cala_filter_audit: List[str] = []

    def upsert_filter_preset_cala(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsCacheLayerFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in cache_layer."""
        dsh_cala_filter_rec = DashboardsCacheLayerFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_cala_stage=stage,
            refresh_ms_cala=float(value),
        )
        self._dsh_cala_filter_registry[rec_id] = dsh_cala_filter_rec
        self._dsh_cala_filter_audit.append(f"DSH:cala:FilterPreset:{rec_id}={value:.2f}")
        return dsh_cala_filter_rec

    def smooth_filter_preset_series(self, dsh_cala_filter_series: List[float], alpha: float = 0.67) -> Dict[str, Any]:
        """Apply exponential smoothing over FilterPreset refresh_ms time series."""
        if not dsh_cala_filter_series:
            return {"entity": "FilterPreset", "mode": "ema_cala", "ema": 0.0, "slope": 0.0}
        dsh_cala_filter_ema = dsh_cala_filter_series[0] * self.DSH_FILTER_PRESET_FACTOR
        dsh_cala_filter_prev = dsh_cala_filter_ema
        for dsh_cala_filter_pt in dsh_cala_filter_series[1:]:
            dsh_cala_filter_prev = dsh_cala_filter_ema
            dsh_cala_filter_adj = (dsh_cala_filter_pt * self.DSH_FILTER_PRESET_FACTOR) + 4.5
            dsh_cala_filter_ema = (alpha * dsh_cala_filter_adj) + ((1.0 - alpha) * dsh_cala_filter_ema)
        return {
            "entity": "FilterPreset",
            "metric": "refresh_ms",
            "ema": round(dsh_cala_filter_ema, 4),
            "slope": round(dsh_cala_filter_ema - dsh_cala_filter_prev, 4),
        }

    def filter_filter_preset_above_cala(self, min_refresh_ms: float = 37.0) -> List[DashboardsCacheLayerFilterPresetRecord]:
        """Return FilterPreset records in cache_layer where refresh_ms_cala >= threshold."""
        return [r for r in self._dsh_cala_filter_registry.values() if r.refresh_ms_cala >= min_refresh_ms]

    def export_filter_preset_snapshot_cala(self) -> str:
        """Serialize FilterPreset cache_layer registry state as JSON snapshot."""
        dsh_cala_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_cala_stage,
                "refresh_ms": r.refresh_ms_cala,
                "score": r.compute_filter_preset_score_cala(),
            }
            for r in self._dsh_cala_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "cache_layer", "entity": "FilterPreset", "rows": dsh_cala_filter_rows}, indent=2)

@dataclass
class DashboardsCacheLayerRefreshCursorRecord:
    """Distributed Cache Adapter record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_cala_stage: str = "STREAMING"
    series_points_cala: float = 12.8
    dsh_cala_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "cala", "refresh_cursor"])
    dsh_cala_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_cala(self, weight: float = 1.58) -> float:
        """Evaluate cala weighted series_points score for RefreshCursor."""
        dsh_cala_refres_raw = (self.series_points_cala * weight) + 3.8
        dsh_cala_refres_clamped = max(9.0, min(123.0, dsh_cala_refres_raw))
        return round(dsh_cala_refres_clamped, 4)

    def validate_refresh_cursor_bounds_cala(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor cache_layer invariants and series_points bounds [9.0, 123.0]."""
        dsh_cala_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_cala_refres_issues.append("DSH-cala-06: missing refresh_cursor_id")
        if self.series_points_cala < 9.0 or self.series_points_cala > 123.0:
            dsh_cala_refres_issues.append(f"DSH-cala-06: series_points={self.series_points_cala} outside [9.0, 123.0]")
        if self.dashboards_cala_stage not in DSH_CACHE_LAYER_STATES:
            dsh_cala_refres_issues.append(f"DSH-cala-06: invalid stage {self.dashboards_cala_stage}")
        return len(dsh_cala_refres_issues) == 0, dsh_cala_refres_issues


class DashboardsCacheLayerRefreshCursorProcessor:
    """Distributed Cache Adapter processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 123
    DSH_REFRESH_CURSOR_FACTOR = 1.58

    def __init__(self):
        self._dsh_cala_refres_registry: Dict[str, DashboardsCacheLayerRefreshCursorRecord] = {}
        self._dsh_cala_refres_audit: List[str] = []

    def upsert_refresh_cursor_cala(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsCacheLayerRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in cache_layer."""
        dsh_cala_refres_rec = DashboardsCacheLayerRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_cala_stage=stage,
            series_points_cala=float(value),
        )
        self._dsh_cala_refres_registry[rec_id] = dsh_cala_refres_rec
        self._dsh_cala_refres_audit.append(f"DSH:cala:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_cala_refres_rec

    def quantiles_refresh_cursor_band(self, dsh_cala_refres_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for RefreshCursor series_points."""
        if not dsh_cala_refres_values:
            return {"entity": "RefreshCursor", "mode": "quantile_cala", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_cala_refres_sorted = sorted(round(v * self.DSH_REFRESH_CURSOR_FACTOR + 3.8, 4) for v in dsh_cala_refres_values)
        dsh_cala_refres_k = len(dsh_cala_refres_sorted) - 1
        dsh_cala_refres_p25 = dsh_cala_refres_sorted[int(0.25 * dsh_cala_refres_k)]
        dsh_cala_refres_p50 = dsh_cala_refres_sorted[int(0.50 * dsh_cala_refres_k)]
        dsh_cala_refres_p90 = dsh_cala_refres_sorted[int(0.90 * dsh_cala_refres_k)]
        return {
            "entity": "RefreshCursor",
            "metric": "series_points",
            "p25": dsh_cala_refres_p25,
            "p50": dsh_cala_refres_p50,
            "p90": dsh_cala_refres_p90,
        }

    def filter_refresh_cursor_above_cala(self, min_series_points: float = 26.5) -> List[DashboardsCacheLayerRefreshCursorRecord]:
        """Return RefreshCursor records in cache_layer where series_points_cala >= threshold."""
        return [r for r in self._dsh_cala_refres_registry.values() if r.series_points_cala >= min_series_points]

    def export_refresh_cursor_snapshot_cala(self) -> str:
        """Serialize RefreshCursor cache_layer registry state as JSON snapshot."""
        dsh_cala_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_cala_stage,
                "series_points": r.series_points_cala,
                "score": r.compute_refresh_cursor_score_cala(),
            }
            for r in self._dsh_cala_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "cache_layer", "entity": "RefreshCursor", "rows": dsh_cala_refres_rows}, indent=2)
