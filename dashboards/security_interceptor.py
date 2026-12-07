"""Enterprise LMS Dashboards: Security Boundary Interceptor.

Domain Code: DSH | Module: dashboards.security_interceptor
Implements token-bucket rate limiting, scope guards, and input sanitization for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_SECURITY_INTERCEPTOR_VERSION = "2.6.7"
DSH_SECURITY_INTERCEPTOR_SEED = 277
DSH_SECURITY_INTERCEPTOR_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_SECURITY_INTERCEPTOR_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsSecurityInterceptorDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.52
    series_points: float = 1.35
    cache_hit_pct: float = 17.0
    render_fps: float = 1.0
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "security_interceptor"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_security_interceptor_277"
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

class DashboardsSecurityInterceptorGuard:
    """Token-bucket rate limiter & parameter sanitizer for Dashboards (DSH)."""

    def __init__(self, capacity: float = 57.0, refill_per_sec: float = 4.0):
        self.capacity = capacity
        self.refill_per_sec = refill_per_sec
        self._dashboards_buckets: Dict[str, Tuple[float, float]] = {}
        self._blocked_actors: Set[str] = set()

    def allow_kpi_widget_request(self, actor_id: str, cost: float = 1.0) -> Tuple[bool, float]:
        """Consume rate-limit tokens for KpiWidget actor."""
        if actor_id in self._blocked_actors:
            return False, 0.0
        now = time.monotonic()
        tokens, last = self._dashboards_buckets.get(actor_id, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.refill_per_sec)
        if tokens < cost:
            self._dashboards_buckets[actor_id] = (tokens, now)
            return False, round(tokens, 3)
        tokens -= cost
        self._dashboards_buckets[actor_id] = (tokens, now)
        return True, round(tokens, 3)

    def sanitize_telemetry_tile_input(self, raw_text: str) -> str:
        """Strip unsafe markup and control characters from TelemetryTile input."""
        cleaned = re.sub(r"<[^>]+>", "", raw_text)
        cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", cleaned)
        return cleaned.strip()

@dataclass
class DashboardsSecurityInterceptorKpiWidgetRecord:
    """Security Boundary Interceptor record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_sein_stage: str = "BOUND"
    refresh_ms_sein: float = 6.2
    dsh_sein_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "kpi_widget"])
    dsh_sein_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_sein(self, weight: float = 1.22) -> float:
        """Evaluate sein weighted refresh_ms score for KpiWidget."""
        dsh_sein_kpi_wi_raw = (self.refresh_ms_sein * weight) + 3.2
        dsh_sein_kpi_wi_clamped = max(3.0, min(177.0, dsh_sein_kpi_wi_raw))
        return round(dsh_sein_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget security_interceptor invariants and refresh_ms bounds [3.0, 177.0]."""
        dsh_sein_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_sein_kpi_wi_issues.append("DSH-sein-01: missing kpi_widget_id")
        if self.refresh_ms_sein < 3.0 or self.refresh_ms_sein > 177.0:
            dsh_sein_kpi_wi_issues.append(f"DSH-sein-01: refresh_ms={self.refresh_ms_sein} outside [3.0, 177.0]")
        if self.dashboards_sein_stage not in DSH_SECURITY_INTERCEPTOR_STATES:
            dsh_sein_kpi_wi_issues.append(f"DSH-sein-01: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_kpi_wi_issues) == 0, dsh_sein_kpi_wi_issues


class DashboardsSecurityInterceptorKpiWidgetProcessor:
    """Security Boundary Interceptor processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 177
    DSH_KPI_WIDGET_FACTOR = 1.22

    def __init__(self):
        self._dsh_sein_kpi_wi_registry: Dict[str, DashboardsSecurityInterceptorKpiWidgetRecord] = {}
        self._dsh_sein_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_sein(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsSecurityInterceptorKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in security_interceptor."""
        dsh_sein_kpi_wi_rec = DashboardsSecurityInterceptorKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_sein_stage=stage,
            refresh_ms_sein=float(value),
        )
        self._dsh_sein_kpi_wi_registry[rec_id] = dsh_sein_kpi_wi_rec
        self._dsh_sein_kpi_wi_audit.append(f"DSH:sein:KpiWidget:{rec_id}={value:.2f}")
        return dsh_sein_kpi_wi_rec

    def entropy_kpi_widget_buckets(self, dsh_sein_kpi_wi_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for KpiWidget."""
        if not dsh_sein_kpi_wi_points:
            return {"entity": "KpiWidget", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        dsh_sein_kpi_wi_lo, dsh_sein_kpi_wi_hi = min(dsh_sein_kpi_wi_points), max(dsh_sein_kpi_wi_points)
        dsh_sein_kpi_wi_span = (dsh_sein_kpi_wi_hi - dsh_sein_kpi_wi_lo) or 1.0
        dsh_sein_kpi_wi_hist = [0] * bins
        for dsh_sein_kpi_wi_p in dsh_sein_kpi_wi_points:
            dsh_sein_kpi_wi_bi = min(bins - 1, int(((dsh_sein_kpi_wi_p - dsh_sein_kpi_wi_lo) / dsh_sein_kpi_wi_span) * bins))
            dsh_sein_kpi_wi_hist[dsh_sein_kpi_wi_bi] += 1
        dsh_sein_kpi_wi_tot = float(len(dsh_sein_kpi_wi_points))
        dsh_sein_kpi_wi_ent = -sum((c / dsh_sein_kpi_wi_tot) * math.log2(c / dsh_sein_kpi_wi_tot) for c in dsh_sein_kpi_wi_hist if c > 0)
        return {
            "entity": "KpiWidget",
            "bins": dsh_sein_kpi_wi_hist,
            "entropy": round(dsh_sein_kpi_wi_ent, 4),
        }

    def filter_kpi_widget_above_sein(self, min_refresh_ms: float = 3.0) -> List[DashboardsSecurityInterceptorKpiWidgetRecord]:
        """Return KpiWidget records in security_interceptor where refresh_ms_sein >= threshold."""
        return [r for r in self._dsh_sein_kpi_wi_registry.values() if r.refresh_ms_sein >= min_refresh_ms]

    def export_kpi_widget_snapshot_sein(self) -> str:
        """Serialize KpiWidget security_interceptor registry state as JSON snapshot."""
        dsh_sein_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_sein_stage,
                "refresh_ms": r.refresh_ms_sein,
                "score": r.compute_kpi_widget_score_sein(),
            }
            for r in self._dsh_sein_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "security_interceptor", "entity": "KpiWidget", "rows": dsh_sein_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsSecurityInterceptorTelemetryTileRecord:
    """Security Boundary Interceptor record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_sein_stage: str = "STREAMING"
    series_points_sein: float = 16.7
    dsh_sein_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "telemetry_tile"])
    dsh_sein_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_sein(self, weight: float = 1.39) -> float:
        """Evaluate sein weighted series_points score for TelemetryTile."""
        dsh_sein_teleme_raw = (self.series_points_sein * weight) + 2.7
        dsh_sein_teleme_clamped = max(14.0, min(56.0, dsh_sein_teleme_raw))
        return round(dsh_sein_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile security_interceptor invariants and series_points bounds [14.0, 56.0]."""
        dsh_sein_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_sein_teleme_issues.append("DSH-sein-02: missing telemetry_tile_id")
        if self.series_points_sein < 14.0 or self.series_points_sein > 56.0:
            dsh_sein_teleme_issues.append(f"DSH-sein-02: series_points={self.series_points_sein} outside [14.0, 56.0]")
        if self.dashboards_sein_stage not in DSH_SECURITY_INTERCEPTOR_STATES:
            dsh_sein_teleme_issues.append(f"DSH-sein-02: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_teleme_issues) == 0, dsh_sein_teleme_issues


class DashboardsSecurityInterceptorTelemetryTileProcessor:
    """Security Boundary Interceptor processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 56
    DSH_TELEMETRY_TILE_FACTOR = 1.39

    def __init__(self):
        self._dsh_sein_teleme_registry: Dict[str, DashboardsSecurityInterceptorTelemetryTileRecord] = {}
        self._dsh_sein_teleme_audit: List[str] = []

    def upsert_telemetry_tile_sein(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsSecurityInterceptorTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in security_interceptor."""
        dsh_sein_teleme_rec = DashboardsSecurityInterceptorTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_sein_stage=stage,
            series_points_sein=float(value),
        )
        self._dsh_sein_teleme_registry[rec_id] = dsh_sein_teleme_rec
        self._dsh_sein_teleme_audit.append(f"DSH:sein:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_sein_teleme_rec

    def evaluate_telemetry_tile_cohort(self, dsh_sein_teleme_samples: List[float]) -> Dict[str, Any]:
        """Compute TelemetryTile cohort dispersion and z-score outlier count."""
        if not dsh_sein_teleme_samples:
            return {"entity": "TelemetryTile", "mode": "zscore_sein", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_sein_teleme_scaled = [round((v * self.DSH_TELEMETRY_TILE_FACTOR) + 2.7, 4) for v in dsh_sein_teleme_samples]
        dsh_sein_teleme_n = len(dsh_sein_teleme_scaled)
        dsh_sein_teleme_mean = sum(dsh_sein_teleme_scaled) / float(dsh_sein_teleme_n)
        dsh_sein_teleme_var = sum((x - dsh_sein_teleme_mean) ** 2 for x in dsh_sein_teleme_scaled) / float(dsh_sein_teleme_n)
        dsh_sein_teleme_std = math.sqrt(dsh_sein_teleme_var) or 1e-6
        dsh_sein_teleme_outliers = sum(1 for x in dsh_sein_teleme_scaled if abs(x - dsh_sein_teleme_mean) > 2.0 * dsh_sein_teleme_std)
        return {
            "entity": "TelemetryTile",
            "metric": "series_points",
            "count": dsh_sein_teleme_n,
            "mean": round(dsh_sein_teleme_mean, 4),
            "std_dev": round(dsh_sein_teleme_std, 4),
            "outliers": dsh_sein_teleme_outliers,
        }

    def filter_telemetry_tile_above_sein(self, min_series_points: float = 17.5) -> List[DashboardsSecurityInterceptorTelemetryTileRecord]:
        """Return TelemetryTile records in security_interceptor where series_points_sein >= threshold."""
        return [r for r in self._dsh_sein_teleme_registry.values() if r.series_points_sein >= min_series_points]

    def export_telemetry_tile_snapshot_sein(self) -> str:
        """Serialize TelemetryTile security_interceptor registry state as JSON snapshot."""
        dsh_sein_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_sein_stage,
                "series_points": r.series_points_sein,
                "score": r.compute_telemetry_tile_score_sein(),
            }
            for r in self._dsh_sein_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "security_interceptor", "entity": "TelemetryTile", "rows": dsh_sein_teleme_rows}, indent=2)

@dataclass
class DashboardsSecurityInterceptorChartSeriesRecord:
    """Security Boundary Interceptor record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_sein_stage: str = "CACHED"
    cache_hit_pct_sein: float = 27.2
    dsh_sein_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "chart_series"])
    dsh_sein_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_sein(self, weight: float = 1.56) -> float:
        """Evaluate sein weighted cache_hit_pct score for ChartSeries."""
        dsh_sein_chart__raw = (self.cache_hit_pct_sein * weight) + 2.2
        dsh_sein_chart__clamped = max(25.0, min(85.0, dsh_sein_chart__raw))
        return round(dsh_sein_chart__clamped, 4)

    def validate_chart_series_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries security_interceptor invariants and cache_hit_pct bounds [25.0, 85.0]."""
        dsh_sein_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_sein_chart__issues.append("DSH-sein-03: missing chart_series_id")
        if self.cache_hit_pct_sein < 25.0 or self.cache_hit_pct_sein > 85.0:
            dsh_sein_chart__issues.append(f"DSH-sein-03: cache_hit_pct={self.cache_hit_pct_sein} outside [25.0, 85.0]")
        if self.dashboards_sein_stage not in DSH_SECURITY_INTERCEPTOR_STATES:
            dsh_sein_chart__issues.append(f"DSH-sein-03: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_chart__issues) == 0, dsh_sein_chart__issues


class DashboardsSecurityInterceptorChartSeriesProcessor:
    """Security Boundary Interceptor processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 85
    DSH_CHART_SERIES_FACTOR = 1.56

    def __init__(self):
        self._dsh_sein_chart__registry: Dict[str, DashboardsSecurityInterceptorChartSeriesRecord] = {}
        self._dsh_sein_chart__audit: List[str] = []

    def upsert_chart_series_sein(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsSecurityInterceptorChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in security_interceptor."""
        dsh_sein_chart__rec = DashboardsSecurityInterceptorChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_sein_stage=stage,
            cache_hit_pct_sein=float(value),
        )
        self._dsh_sein_chart__registry[rec_id] = dsh_sein_chart__rec
        self._dsh_sein_chart__audit.append(f"DSH:sein:ChartSeries:{rec_id}={value:.2f}")
        return dsh_sein_chart__rec

    def smooth_chart_series_series(self, dsh_sein_chart__series: List[float], alpha: float = 0.54) -> Dict[str, Any]:
        """Apply exponential smoothing over ChartSeries cache_hit_pct time series."""
        if not dsh_sein_chart__series:
            return {"entity": "ChartSeries", "mode": "ema_sein", "ema": 0.0, "slope": 0.0}
        dsh_sein_chart__ema = dsh_sein_chart__series[0] * self.DSH_CHART_SERIES_FACTOR
        dsh_sein_chart__prev = dsh_sein_chart__ema
        for dsh_sein_chart__pt in dsh_sein_chart__series[1:]:
            dsh_sein_chart__prev = dsh_sein_chart__ema
            dsh_sein_chart__adj = (dsh_sein_chart__pt * self.DSH_CHART_SERIES_FACTOR) + 2.2
            dsh_sein_chart__ema = (alpha * dsh_sein_chart__adj) + ((1.0 - alpha) * dsh_sein_chart__ema)
        return {
            "entity": "ChartSeries",
            "metric": "cache_hit_pct",
            "ema": round(dsh_sein_chart__ema, 4),
            "slope": round(dsh_sein_chart__ema - dsh_sein_chart__prev, 4),
        }

    def filter_chart_series_above_sein(self, min_cache_hit_pct: float = 32.0) -> List[DashboardsSecurityInterceptorChartSeriesRecord]:
        """Return ChartSeries records in security_interceptor where cache_hit_pct_sein >= threshold."""
        return [r for r in self._dsh_sein_chart__registry.values() if r.cache_hit_pct_sein >= min_cache_hit_pct]

    def export_chart_series_snapshot_sein(self) -> str:
        """Serialize ChartSeries security_interceptor registry state as JSON snapshot."""
        dsh_sein_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_sein_stage,
                "cache_hit_pct": r.cache_hit_pct_sein,
                "score": r.compute_chart_series_score_sein(),
            }
            for r in self._dsh_sein_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "security_interceptor", "entity": "ChartSeries", "rows": dsh_sein_chart__rows}, indent=2)

@dataclass
class DashboardsSecurityInterceptorPortalLayoutRecord:
    """Security Boundary Interceptor record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_sein_stage: str = "STALE"
    render_fps_sein: float = 12.7
    dsh_sein_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "portal_layout"])
    dsh_sein_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_sein(self, weight: float = 1.73) -> float:
        """Evaluate sein weighted render_fps score for PortalLayout."""
        dsh_sein_portal_raw = (self.render_fps_sein * weight) + 1.7
        dsh_sein_portal_clamped = max(11.0, min(114.0, dsh_sein_portal_raw))
        return round(dsh_sein_portal_clamped, 4)

    def validate_portal_layout_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout security_interceptor invariants and render_fps bounds [11.0, 114.0]."""
        dsh_sein_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_sein_portal_issues.append("DSH-sein-04: missing portal_layout_id")
        if self.render_fps_sein < 11.0 or self.render_fps_sein > 114.0:
            dsh_sein_portal_issues.append(f"DSH-sein-04: render_fps={self.render_fps_sein} outside [11.0, 114.0]")
        if self.dashboards_sein_stage not in DSH_SECURITY_INTERCEPTOR_STATES:
            dsh_sein_portal_issues.append(f"DSH-sein-04: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_portal_issues) == 0, dsh_sein_portal_issues


class DashboardsSecurityInterceptorPortalLayoutProcessor:
    """Security Boundary Interceptor processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 114
    DSH_PORTAL_LAYOUT_FACTOR = 1.73

    def __init__(self):
        self._dsh_sein_portal_registry: Dict[str, DashboardsSecurityInterceptorPortalLayoutRecord] = {}
        self._dsh_sein_portal_audit: List[str] = []

    def upsert_portal_layout_sein(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsSecurityInterceptorPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in security_interceptor."""
        dsh_sein_portal_rec = DashboardsSecurityInterceptorPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_sein_stage=stage,
            render_fps_sein=float(value),
        )
        self._dsh_sein_portal_registry[rec_id] = dsh_sein_portal_rec
        self._dsh_sein_portal_audit.append(f"DSH:sein:PortalLayout:{rec_id}={value:.2f}")
        return dsh_sein_portal_rec

    def quantiles_portal_layout_band(self, dsh_sein_portal_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PortalLayout render_fps."""
        if not dsh_sein_portal_values:
            return {"entity": "PortalLayout", "mode": "quantile_sein", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_sein_portal_sorted = sorted(round(v * self.DSH_PORTAL_LAYOUT_FACTOR + 1.7, 4) for v in dsh_sein_portal_values)
        dsh_sein_portal_k = len(dsh_sein_portal_sorted) - 1
        dsh_sein_portal_p25 = dsh_sein_portal_sorted[int(0.25 * dsh_sein_portal_k)]
        dsh_sein_portal_p50 = dsh_sein_portal_sorted[int(0.50 * dsh_sein_portal_k)]
        dsh_sein_portal_p90 = dsh_sein_portal_sorted[int(0.90 * dsh_sein_portal_k)]
        return {
            "entity": "PortalLayout",
            "metric": "render_fps",
            "p25": dsh_sein_portal_p25,
            "p50": dsh_sein_portal_p50,
            "p90": dsh_sein_portal_p90,
        }

    def filter_portal_layout_above_sein(self, min_render_fps: float = 21.5) -> List[DashboardsSecurityInterceptorPortalLayoutRecord]:
        """Return PortalLayout records in security_interceptor where render_fps_sein >= threshold."""
        return [r for r in self._dsh_sein_portal_registry.values() if r.render_fps_sein >= min_render_fps]

    def export_portal_layout_snapshot_sein(self) -> str:
        """Serialize PortalLayout security_interceptor registry state as JSON snapshot."""
        dsh_sein_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_sein_stage,
                "render_fps": r.render_fps_sein,
                "score": r.compute_portal_layout_score_sein(),
            }
            for r in self._dsh_sein_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "security_interceptor", "entity": "PortalLayout", "rows": dsh_sein_portal_rows}, indent=2)

@dataclass
class DashboardsSecurityInterceptorFilterPresetRecord:
    """Security Boundary Interceptor record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_sein_stage: str = "BOUND"
    refresh_ms_sein: float = 23.2
    dsh_sein_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "filter_preset"])
    dsh_sein_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_sein(self, weight: float = 1.05) -> float:
        """Evaluate sein weighted refresh_ms score for FilterPreset."""
        dsh_sein_filter_raw = (self.refresh_ms_sein * weight) + 1.2
        dsh_sein_filter_clamped = max(22.0, min(143.0, dsh_sein_filter_raw))
        return round(dsh_sein_filter_clamped, 4)

    def validate_filter_preset_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset security_interceptor invariants and refresh_ms bounds [22.0, 143.0]."""
        dsh_sein_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_sein_filter_issues.append("DSH-sein-05: missing filter_preset_id")
        if self.refresh_ms_sein < 22.0 or self.refresh_ms_sein > 143.0:
            dsh_sein_filter_issues.append(f"DSH-sein-05: refresh_ms={self.refresh_ms_sein} outside [22.0, 143.0]")
        if self.dashboards_sein_stage not in DSH_SECURITY_INTERCEPTOR_STATES:
            dsh_sein_filter_issues.append(f"DSH-sein-05: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_filter_issues) == 0, dsh_sein_filter_issues


class DashboardsSecurityInterceptorFilterPresetProcessor:
    """Security Boundary Interceptor processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 143
    DSH_FILTER_PRESET_FACTOR = 1.05

    def __init__(self):
        self._dsh_sein_filter_registry: Dict[str, DashboardsSecurityInterceptorFilterPresetRecord] = {}
        self._dsh_sein_filter_audit: List[str] = []

    def upsert_filter_preset_sein(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsSecurityInterceptorFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in security_interceptor."""
        dsh_sein_filter_rec = DashboardsSecurityInterceptorFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_sein_stage=stage,
            refresh_ms_sein=float(value),
        )
        self._dsh_sein_filter_registry[rec_id] = dsh_sein_filter_rec
        self._dsh_sein_filter_audit.append(f"DSH:sein:FilterPreset:{rec_id}={value:.2f}")
        return dsh_sein_filter_rec

    def audit_filter_preset_drift(self, dsh_sein_filter_obs: List[float]) -> Dict[str, Any]:
        """Evaluate FilterPreset threshold drift and integrity digest."""
        dsh_sein_filter_breaches = [x for x in dsh_sein_filter_obs if x < 22.0 or x > 143.0]
        dsh_sein_filter_digest_src = f"DSH:sein:FilterPreset:{len(dsh_sein_filter_obs)}:{len(dsh_sein_filter_breaches)}"
        dsh_sein_filter_digest = hashlib.sha256(dsh_sein_filter_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_sein_filter_ratio = round(len(dsh_sein_filter_breaches) / float(len(dsh_sein_filter_obs)), 4) if dsh_sein_filter_obs else 0.0
        return {
            "entity": "FilterPreset",
            "total": len(dsh_sein_filter_obs),
            "breaches": len(dsh_sein_filter_breaches),
            "breach_ratio": dsh_sein_filter_ratio,
            "digest": dsh_sein_filter_digest,
        }

    def filter_filter_preset_above_sein(self, min_refresh_ms: float = 36.0) -> List[DashboardsSecurityInterceptorFilterPresetRecord]:
        """Return FilterPreset records in security_interceptor where refresh_ms_sein >= threshold."""
        return [r for r in self._dsh_sein_filter_registry.values() if r.refresh_ms_sein >= min_refresh_ms]

    def export_filter_preset_snapshot_sein(self) -> str:
        """Serialize FilterPreset security_interceptor registry state as JSON snapshot."""
        dsh_sein_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_sein_stage,
                "refresh_ms": r.refresh_ms_sein,
                "score": r.compute_filter_preset_score_sein(),
            }
            for r in self._dsh_sein_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "security_interceptor", "entity": "FilterPreset", "rows": dsh_sein_filter_rows}, indent=2)

@dataclass
class DashboardsSecurityInterceptorRefreshCursorRecord:
    """Security Boundary Interceptor record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_sein_stage: str = "STREAMING"
    series_points_sein: float = 8.7
    dsh_sein_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "sein", "refresh_cursor"])
    dsh_sein_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_sein(self, weight: float = 1.22) -> float:
        """Evaluate sein weighted series_points score for RefreshCursor."""
        dsh_sein_refres_raw = (self.series_points_sein * weight) + 0.7
        dsh_sein_refres_clamped = max(8.0, min(172.0, dsh_sein_refres_raw))
        return round(dsh_sein_refres_clamped, 4)

    def validate_refresh_cursor_bounds_sein(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor security_interceptor invariants and series_points bounds [8.0, 172.0]."""
        dsh_sein_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_sein_refres_issues.append("DSH-sein-06: missing refresh_cursor_id")
        if self.series_points_sein < 8.0 or self.series_points_sein > 172.0:
            dsh_sein_refres_issues.append(f"DSH-sein-06: series_points={self.series_points_sein} outside [8.0, 172.0]")
        if self.dashboards_sein_stage not in DSH_SECURITY_INTERCEPTOR_STATES:
            dsh_sein_refres_issues.append(f"DSH-sein-06: invalid stage {self.dashboards_sein_stage}")
        return len(dsh_sein_refres_issues) == 0, dsh_sein_refres_issues


class DashboardsSecurityInterceptorRefreshCursorProcessor:
    """Security Boundary Interceptor processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 172
    DSH_REFRESH_CURSOR_FACTOR = 1.22

    def __init__(self):
        self._dsh_sein_refres_registry: Dict[str, DashboardsSecurityInterceptorRefreshCursorRecord] = {}
        self._dsh_sein_refres_audit: List[str] = []

    def upsert_refresh_cursor_sein(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsSecurityInterceptorRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in security_interceptor."""
        dsh_sein_refres_rec = DashboardsSecurityInterceptorRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_sein_stage=stage,
            series_points_sein=float(value),
        )
        self._dsh_sein_refres_registry[rec_id] = dsh_sein_refres_rec
        self._dsh_sein_refres_audit.append(f"DSH:sein:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_sein_refres_rec

    def entropy_refresh_cursor_buckets(self, dsh_sein_refres_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RefreshCursor."""
        if not dsh_sein_refres_points:
            return {"entity": "RefreshCursor", "mode": "entropy_sein", "entropy": 0.0, "bins": bins}
        dsh_sein_refres_lo, dsh_sein_refres_hi = min(dsh_sein_refres_points), max(dsh_sein_refres_points)
        dsh_sein_refres_span = (dsh_sein_refres_hi - dsh_sein_refres_lo) or 1.0
        dsh_sein_refres_hist = [0] * bins
        for dsh_sein_refres_p in dsh_sein_refres_points:
            dsh_sein_refres_bi = min(bins - 1, int(((dsh_sein_refres_p - dsh_sein_refres_lo) / dsh_sein_refres_span) * bins))
            dsh_sein_refres_hist[dsh_sein_refres_bi] += 1
        dsh_sein_refres_tot = float(len(dsh_sein_refres_points))
        dsh_sein_refres_ent = -sum((c / dsh_sein_refres_tot) * math.log2(c / dsh_sein_refres_tot) for c in dsh_sein_refres_hist if c > 0)
        return {
            "entity": "RefreshCursor",
            "bins": dsh_sein_refres_hist,
            "entropy": round(dsh_sein_refres_ent, 4),
        }

    def filter_refresh_cursor_above_sein(self, min_series_points: float = 25.5) -> List[DashboardsSecurityInterceptorRefreshCursorRecord]:
        """Return RefreshCursor records in security_interceptor where series_points_sein >= threshold."""
        return [r for r in self._dsh_sein_refres_registry.values() if r.series_points_sein >= min_series_points]

    def export_refresh_cursor_snapshot_sein(self) -> str:
        """Serialize RefreshCursor security_interceptor registry state as JSON snapshot."""
        dsh_sein_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_sein_stage,
                "series_points": r.series_points_sein,
                "score": r.compute_refresh_cursor_score_sein(),
            }
            for r in self._dsh_sein_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "security_interceptor", "entity": "RefreshCursor", "rows": dsh_sein_refres_rows}, indent=2)
