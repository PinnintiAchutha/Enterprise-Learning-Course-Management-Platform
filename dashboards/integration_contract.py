"""Enterprise LMS Dashboards: API Integration Contract.

Domain Code: DSH | Module: dashboards.integration_contract
Implements versioned contract schemas, compatibility checks, and SLA bounds for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_INTEGRATION_CONTRACT_VERSION = "2.6.2"
DSH_INTEGRATION_CONTRACT_SEED = 312
DSH_INTEGRATION_CONTRACT_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_INTEGRATION_CONTRACT_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsIntegrationContractDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.37
    series_points: float = 1.6
    cache_hit_pct: float = 52.0
    render_fps: float = 1.1
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "integration_contract"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_integration_contract_312"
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

class DashboardsIntegrationContractService:
    """Specialized API Integration Contract controller for Dashboards (DSH)."""

    def __init__(self, capacity: int = 412):
        self.capacity = capacity
        self._dashboards_integration_contract_items: Dict[str, DashboardsIntegrationContractDescriptor] = {}
        self._dashboards_integration_contract_events: List[str] = []

    def register_kpi_widget_dsh(self, item: DashboardsIntegrationContractDescriptor) -> DashboardsIntegrationContractDescriptor:
        """Register KpiWidget descriptor inside Dashboards integration_contract."""
        uid = item.dashboards_uid
        self._dashboards_integration_contract_items[uid] = item
        self._dashboards_integration_contract_events.append(f"DSH:INTEGRATION_CONTRACT:REG:{uid}")
        return item

    def summarize_telemetry_tile_dsh(self) -> Dict[str, Any]:
        """Summarize refresh_ms and series_points across registered TelemetryTile records."""
        items = list(self._dashboards_integration_contract_items.values())
        if not items:
            return {"domain": "dashboards", "archetype": "integration_contract", "count": 0, "refresh_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "refresh_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "series_points", 0.0) for it in items) / len(items)
        return {
            "domain": "dashboards",
            "archetype": "integration_contract",
            "count": len(items),
            "refresh_ms_avg": round(avg_m0, 4),
            "series_points_avg": round(avg_m1, 4),
        }

@dataclass
class DashboardsIntegrationContractKpiWidgetRecord:
    """API Integration Contract record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_inco_stage: str = "BOUND"
    refresh_ms_inco: float = 17.3
    dsh_inco_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "inco", "kpi_widget"])
    dsh_inco_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_inco(self, weight: float = 1.57) -> float:
        """Evaluate inco weighted refresh_ms score for KpiWidget."""
        dsh_inco_kpi_wi_raw = (self.refresh_ms_inco * weight) + 4.3
        dsh_inco_kpi_wi_clamped = max(13.0, min(62.0, dsh_inco_kpi_wi_raw))
        return round(dsh_inco_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget integration_contract invariants and refresh_ms bounds [13.0, 62.0]."""
        dsh_inco_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_inco_kpi_wi_issues.append("DSH-inco-01: missing kpi_widget_id")
        if self.refresh_ms_inco < 13.0 or self.refresh_ms_inco > 62.0:
            dsh_inco_kpi_wi_issues.append(f"DSH-inco-01: refresh_ms={self.refresh_ms_inco} outside [13.0, 62.0]")
        if self.dashboards_inco_stage not in DSH_INTEGRATION_CONTRACT_STATES:
            dsh_inco_kpi_wi_issues.append(f"DSH-inco-01: invalid stage {self.dashboards_inco_stage}")
        return len(dsh_inco_kpi_wi_issues) == 0, dsh_inco_kpi_wi_issues


class DashboardsIntegrationContractKpiWidgetProcessor:
    """API Integration Contract processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 62
    DSH_KPI_WIDGET_FACTOR = 1.57

    def __init__(self):
        self._dsh_inco_kpi_wi_registry: Dict[str, DashboardsIntegrationContractKpiWidgetRecord] = {}
        self._dsh_inco_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_inco(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsIntegrationContractKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in integration_contract."""
        dsh_inco_kpi_wi_rec = DashboardsIntegrationContractKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_inco_stage=stage,
            refresh_ms_inco=float(value),
        )
        self._dsh_inco_kpi_wi_registry[rec_id] = dsh_inco_kpi_wi_rec
        self._dsh_inco_kpi_wi_audit.append(f"DSH:inco:KpiWidget:{rec_id}={value:.2f}")
        return dsh_inco_kpi_wi_rec

    def entropy_kpi_widget_buckets(self, dsh_inco_kpi_wi_points: List[float], bins: int = 4) -> Dict[str, Any]:
        """Compute Shannon entropy across 4 histogram buckets for KpiWidget."""
        if not dsh_inco_kpi_wi_points:
            return {"entity": "KpiWidget", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        dsh_inco_kpi_wi_lo, dsh_inco_kpi_wi_hi = min(dsh_inco_kpi_wi_points), max(dsh_inco_kpi_wi_points)
        dsh_inco_kpi_wi_span = (dsh_inco_kpi_wi_hi - dsh_inco_kpi_wi_lo) or 1.0
        dsh_inco_kpi_wi_hist = [0] * bins
        for dsh_inco_kpi_wi_p in dsh_inco_kpi_wi_points:
            dsh_inco_kpi_wi_bi = min(bins - 1, int(((dsh_inco_kpi_wi_p - dsh_inco_kpi_wi_lo) / dsh_inco_kpi_wi_span) * bins))
            dsh_inco_kpi_wi_hist[dsh_inco_kpi_wi_bi] += 1
        dsh_inco_kpi_wi_tot = float(len(dsh_inco_kpi_wi_points))
        dsh_inco_kpi_wi_ent = -sum((c / dsh_inco_kpi_wi_tot) * math.log2(c / dsh_inco_kpi_wi_tot) for c in dsh_inco_kpi_wi_hist if c > 0)
        return {
            "entity": "KpiWidget",
            "bins": dsh_inco_kpi_wi_hist,
            "entropy": round(dsh_inco_kpi_wi_ent, 4),
        }

    def filter_kpi_widget_above_inco(self, min_refresh_ms: float = 13.0) -> List[DashboardsIntegrationContractKpiWidgetRecord]:
        """Return KpiWidget records in integration_contract where refresh_ms_inco >= threshold."""
        return [r for r in self._dsh_inco_kpi_wi_registry.values() if r.refresh_ms_inco >= min_refresh_ms]

    def export_kpi_widget_snapshot_inco(self) -> str:
        """Serialize KpiWidget integration_contract registry state as JSON snapshot."""
        dsh_inco_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_inco_stage,
                "refresh_ms": r.refresh_ms_inco,
                "score": r.compute_kpi_widget_score_inco(),
            }
            for r in self._dsh_inco_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "integration_contract", "entity": "KpiWidget", "rows": dsh_inco_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsIntegrationContractTelemetryTileRecord:
    """API Integration Contract record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_inco_stage: str = "STREAMING"
    series_points_inco: float = 26.6
    dsh_inco_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "inco", "telemetry_tile"])
    dsh_inco_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_inco(self, weight: float = 1.74) -> float:
        """Evaluate inco weighted series_points score for TelemetryTile."""
        dsh_inco_teleme_raw = (self.series_points_inco * weight) + 2.6
        dsh_inco_teleme_clamped = max(24.0, min(91.0, dsh_inco_teleme_raw))
        return round(dsh_inco_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile integration_contract invariants and series_points bounds [24.0, 91.0]."""
        dsh_inco_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_inco_teleme_issues.append("DSH-inco-02: missing telemetry_tile_id")
        if self.series_points_inco < 24.0 or self.series_points_inco > 91.0:
            dsh_inco_teleme_issues.append(f"DSH-inco-02: series_points={self.series_points_inco} outside [24.0, 91.0]")
        if self.dashboards_inco_stage not in DSH_INTEGRATION_CONTRACT_STATES:
            dsh_inco_teleme_issues.append(f"DSH-inco-02: invalid stage {self.dashboards_inco_stage}")
        return len(dsh_inco_teleme_issues) == 0, dsh_inco_teleme_issues


class DashboardsIntegrationContractTelemetryTileProcessor:
    """API Integration Contract processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 91
    DSH_TELEMETRY_TILE_FACTOR = 1.74

    def __init__(self):
        self._dsh_inco_teleme_registry: Dict[str, DashboardsIntegrationContractTelemetryTileRecord] = {}
        self._dsh_inco_teleme_audit: List[str] = []

    def upsert_telemetry_tile_inco(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsIntegrationContractTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in integration_contract."""
        dsh_inco_teleme_rec = DashboardsIntegrationContractTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_inco_stage=stage,
            series_points_inco=float(value),
        )
        self._dsh_inco_teleme_registry[rec_id] = dsh_inco_teleme_rec
        self._dsh_inco_teleme_audit.append(f"DSH:inco:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_inco_teleme_rec

    def evaluate_telemetry_tile_cohort(self, dsh_inco_teleme_samples: List[float]) -> Dict[str, Any]:
        """Compute TelemetryTile cohort dispersion and z-score outlier count."""
        if not dsh_inco_teleme_samples:
            return {"entity": "TelemetryTile", "mode": "zscore_inco", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_inco_teleme_scaled = [round((v * self.DSH_TELEMETRY_TILE_FACTOR) + 2.6, 4) for v in dsh_inco_teleme_samples]
        dsh_inco_teleme_n = len(dsh_inco_teleme_scaled)
        dsh_inco_teleme_mean = sum(dsh_inco_teleme_scaled) / float(dsh_inco_teleme_n)
        dsh_inco_teleme_var = sum((x - dsh_inco_teleme_mean) ** 2 for x in dsh_inco_teleme_scaled) / float(dsh_inco_teleme_n)
        dsh_inco_teleme_std = math.sqrt(dsh_inco_teleme_var) or 1e-6
        dsh_inco_teleme_outliers = sum(1 for x in dsh_inco_teleme_scaled if abs(x - dsh_inco_teleme_mean) > 2.0 * dsh_inco_teleme_std)
        return {
            "entity": "TelemetryTile",
            "metric": "series_points",
            "count": dsh_inco_teleme_n,
            "mean": round(dsh_inco_teleme_mean, 4),
            "std_dev": round(dsh_inco_teleme_std, 4),
            "outliers": dsh_inco_teleme_outliers,
        }

    def filter_telemetry_tile_above_inco(self, min_series_points: float = 27.5) -> List[DashboardsIntegrationContractTelemetryTileRecord]:
        """Return TelemetryTile records in integration_contract where series_points_inco >= threshold."""
        return [r for r in self._dsh_inco_teleme_registry.values() if r.series_points_inco >= min_series_points]

    def export_telemetry_tile_snapshot_inco(self) -> str:
        """Serialize TelemetryTile integration_contract registry state as JSON snapshot."""
        dsh_inco_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_inco_stage,
                "series_points": r.series_points_inco,
                "score": r.compute_telemetry_tile_score_inco(),
            }
            for r in self._dsh_inco_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "integration_contract", "entity": "TelemetryTile", "rows": dsh_inco_teleme_rows}, indent=2)

@dataclass
class DashboardsIntegrationContractChartSeriesRecord:
    """API Integration Contract record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_inco_stage: str = "CACHED"
    cache_hit_pct_inco: float = 10.9
    dsh_inco_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "inco", "chart_series"])
    dsh_inco_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_inco(self, weight: float = 1.06) -> float:
        """Evaluate inco weighted cache_hit_pct score for ChartSeries."""
        dsh_inco_chart__raw = (self.cache_hit_pct_inco * weight) + 0.9
        dsh_inco_chart__clamped = max(10.0, min(120.0, dsh_inco_chart__raw))
        return round(dsh_inco_chart__clamped, 4)

    def validate_chart_series_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries integration_contract invariants and cache_hit_pct bounds [10.0, 120.0]."""
        dsh_inco_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_inco_chart__issues.append("DSH-inco-03: missing chart_series_id")
        if self.cache_hit_pct_inco < 10.0 or self.cache_hit_pct_inco > 120.0:
            dsh_inco_chart__issues.append(f"DSH-inco-03: cache_hit_pct={self.cache_hit_pct_inco} outside [10.0, 120.0]")
        if self.dashboards_inco_stage not in DSH_INTEGRATION_CONTRACT_STATES:
            dsh_inco_chart__issues.append(f"DSH-inco-03: invalid stage {self.dashboards_inco_stage}")
        return len(dsh_inco_chart__issues) == 0, dsh_inco_chart__issues


class DashboardsIntegrationContractChartSeriesProcessor:
    """API Integration Contract processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 120
    DSH_CHART_SERIES_FACTOR = 1.06

    def __init__(self):
        self._dsh_inco_chart__registry: Dict[str, DashboardsIntegrationContractChartSeriesRecord] = {}
        self._dsh_inco_chart__audit: List[str] = []

    def upsert_chart_series_inco(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsIntegrationContractChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in integration_contract."""
        dsh_inco_chart__rec = DashboardsIntegrationContractChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_inco_stage=stage,
            cache_hit_pct_inco=float(value),
        )
        self._dsh_inco_chart__registry[rec_id] = dsh_inco_chart__rec
        self._dsh_inco_chart__audit.append(f"DSH:inco:ChartSeries:{rec_id}={value:.2f}")
        return dsh_inco_chart__rec

    def smooth_chart_series_series(self, dsh_inco_chart__series: List[float], alpha: float = 0.29) -> Dict[str, Any]:
        """Apply exponential smoothing over ChartSeries cache_hit_pct time series."""
        if not dsh_inco_chart__series:
            return {"entity": "ChartSeries", "mode": "ema_inco", "ema": 0.0, "slope": 0.0}
        dsh_inco_chart__ema = dsh_inco_chart__series[0] * self.DSH_CHART_SERIES_FACTOR
        dsh_inco_chart__prev = dsh_inco_chart__ema
        for dsh_inco_chart__pt in dsh_inco_chart__series[1:]:
            dsh_inco_chart__prev = dsh_inco_chart__ema
            dsh_inco_chart__adj = (dsh_inco_chart__pt * self.DSH_CHART_SERIES_FACTOR) + 0.9
            dsh_inco_chart__ema = (alpha * dsh_inco_chart__adj) + ((1.0 - alpha) * dsh_inco_chart__ema)
        return {
            "entity": "ChartSeries",
            "metric": "cache_hit_pct",
            "ema": round(dsh_inco_chart__ema, 4),
            "slope": round(dsh_inco_chart__ema - dsh_inco_chart__prev, 4),
        }

    def filter_chart_series_above_inco(self, min_cache_hit_pct: float = 17.0) -> List[DashboardsIntegrationContractChartSeriesRecord]:
        """Return ChartSeries records in integration_contract where cache_hit_pct_inco >= threshold."""
        return [r for r in self._dsh_inco_chart__registry.values() if r.cache_hit_pct_inco >= min_cache_hit_pct]

    def export_chart_series_snapshot_inco(self) -> str:
        """Serialize ChartSeries integration_contract registry state as JSON snapshot."""
        dsh_inco_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_inco_stage,
                "cache_hit_pct": r.cache_hit_pct_inco,
                "score": r.compute_chart_series_score_inco(),
            }
            for r in self._dsh_inco_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "integration_contract", "entity": "ChartSeries", "rows": dsh_inco_chart__rows}, indent=2)

@dataclass
class DashboardsIntegrationContractPortalLayoutRecord:
    """API Integration Contract record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_inco_stage: str = "STALE"
    render_fps_inco: float = 24.9
    dsh_inco_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "inco", "portal_layout"])
    dsh_inco_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_inco(self, weight: float = 1.23) -> float:
        """Evaluate inco weighted render_fps score for PortalLayout."""
        dsh_inco_portal_raw = (self.render_fps_inco * weight) + 3.9
        dsh_inco_portal_clamped = max(21.0, min(149.0, dsh_inco_portal_raw))
        return round(dsh_inco_portal_clamped, 4)

    def validate_portal_layout_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout integration_contract invariants and render_fps bounds [21.0, 149.0]."""
        dsh_inco_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_inco_portal_issues.append("DSH-inco-04: missing portal_layout_id")
        if self.render_fps_inco < 21.0 or self.render_fps_inco > 149.0:
            dsh_inco_portal_issues.append(f"DSH-inco-04: render_fps={self.render_fps_inco} outside [21.0, 149.0]")
        if self.dashboards_inco_stage not in DSH_INTEGRATION_CONTRACT_STATES:
            dsh_inco_portal_issues.append(f"DSH-inco-04: invalid stage {self.dashboards_inco_stage}")
        return len(dsh_inco_portal_issues) == 0, dsh_inco_portal_issues


class DashboardsIntegrationContractPortalLayoutProcessor:
    """API Integration Contract processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 149
    DSH_PORTAL_LAYOUT_FACTOR = 1.23

    def __init__(self):
        self._dsh_inco_portal_registry: Dict[str, DashboardsIntegrationContractPortalLayoutRecord] = {}
        self._dsh_inco_portal_audit: List[str] = []

    def upsert_portal_layout_inco(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsIntegrationContractPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in integration_contract."""
        dsh_inco_portal_rec = DashboardsIntegrationContractPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_inco_stage=stage,
            render_fps_inco=float(value),
        )
        self._dsh_inco_portal_registry[rec_id] = dsh_inco_portal_rec
        self._dsh_inco_portal_audit.append(f"DSH:inco:PortalLayout:{rec_id}={value:.2f}")
        return dsh_inco_portal_rec

    def quantiles_portal_layout_band(self, dsh_inco_portal_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for PortalLayout render_fps."""
        if not dsh_inco_portal_values:
            return {"entity": "PortalLayout", "mode": "quantile_inco", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_inco_portal_sorted = sorted(round(v * self.DSH_PORTAL_LAYOUT_FACTOR + 3.9, 4) for v in dsh_inco_portal_values)
        dsh_inco_portal_k = len(dsh_inco_portal_sorted) - 1
        dsh_inco_portal_p25 = dsh_inco_portal_sorted[int(0.25 * dsh_inco_portal_k)]
        dsh_inco_portal_p50 = dsh_inco_portal_sorted[int(0.50 * dsh_inco_portal_k)]
        dsh_inco_portal_p90 = dsh_inco_portal_sorted[int(0.90 * dsh_inco_portal_k)]
        return {
            "entity": "PortalLayout",
            "metric": "render_fps",
            "p25": dsh_inco_portal_p25,
            "p50": dsh_inco_portal_p50,
            "p90": dsh_inco_portal_p90,
        }

    def filter_portal_layout_above_inco(self, min_render_fps: float = 31.5) -> List[DashboardsIntegrationContractPortalLayoutRecord]:
        """Return PortalLayout records in integration_contract where render_fps_inco >= threshold."""
        return [r for r in self._dsh_inco_portal_registry.values() if r.render_fps_inco >= min_render_fps]

    def export_portal_layout_snapshot_inco(self) -> str:
        """Serialize PortalLayout integration_contract registry state as JSON snapshot."""
        dsh_inco_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_inco_stage,
                "render_fps": r.render_fps_inco,
                "score": r.compute_portal_layout_score_inco(),
            }
            for r in self._dsh_inco_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "integration_contract", "entity": "PortalLayout", "rows": dsh_inco_portal_rows}, indent=2)

@dataclass
class DashboardsIntegrationContractFilterPresetRecord:
    """API Integration Contract record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_inco_stage: str = "BOUND"
    refresh_ms_inco: float = 9.2
    dsh_inco_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "inco", "filter_preset"])
    dsh_inco_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_inco(self, weight: float = 1.4) -> float:
        """Evaluate inco weighted refresh_ms score for FilterPreset."""
        dsh_inco_filter_raw = (self.refresh_ms_inco * weight) + 2.2
        dsh_inco_filter_clamped = max(7.0, min(178.0, dsh_inco_filter_raw))
        return round(dsh_inco_filter_clamped, 4)

    def validate_filter_preset_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset integration_contract invariants and refresh_ms bounds [7.0, 178.0]."""
        dsh_inco_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_inco_filter_issues.append("DSH-inco-05: missing filter_preset_id")
        if self.refresh_ms_inco < 7.0 or self.refresh_ms_inco > 178.0:
            dsh_inco_filter_issues.append(f"DSH-inco-05: refresh_ms={self.refresh_ms_inco} outside [7.0, 178.0]")
        if self.dashboards_inco_stage not in DSH_INTEGRATION_CONTRACT_STATES:
            dsh_inco_filter_issues.append(f"DSH-inco-05: invalid stage {self.dashboards_inco_stage}")
        return len(dsh_inco_filter_issues) == 0, dsh_inco_filter_issues


class DashboardsIntegrationContractFilterPresetProcessor:
    """API Integration Contract processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 178
    DSH_FILTER_PRESET_FACTOR = 1.4

    def __init__(self):
        self._dsh_inco_filter_registry: Dict[str, DashboardsIntegrationContractFilterPresetRecord] = {}
        self._dsh_inco_filter_audit: List[str] = []

    def upsert_filter_preset_inco(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsIntegrationContractFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in integration_contract."""
        dsh_inco_filter_rec = DashboardsIntegrationContractFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_inco_stage=stage,
            refresh_ms_inco=float(value),
        )
        self._dsh_inco_filter_registry[rec_id] = dsh_inco_filter_rec
        self._dsh_inco_filter_audit.append(f"DSH:inco:FilterPreset:{rec_id}={value:.2f}")
        return dsh_inco_filter_rec

    def audit_filter_preset_drift(self, dsh_inco_filter_obs: List[float]) -> Dict[str, Any]:
        """Evaluate FilterPreset threshold drift and integrity digest."""
        dsh_inco_filter_breaches = [x for x in dsh_inco_filter_obs if x < 7.0 or x > 178.0]
        dsh_inco_filter_digest_src = f"DSH:inco:FilterPreset:{len(dsh_inco_filter_obs)}:{len(dsh_inco_filter_breaches)}"
        dsh_inco_filter_digest = hashlib.sha256(dsh_inco_filter_digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_inco_filter_ratio = round(len(dsh_inco_filter_breaches) / float(len(dsh_inco_filter_obs)), 4) if dsh_inco_filter_obs else 0.0
        return {
            "entity": "FilterPreset",
            "total": len(dsh_inco_filter_obs),
            "breaches": len(dsh_inco_filter_breaches),
            "breach_ratio": dsh_inco_filter_ratio,
            "digest": dsh_inco_filter_digest,
        }

    def filter_filter_preset_above_inco(self, min_refresh_ms: float = 21.0) -> List[DashboardsIntegrationContractFilterPresetRecord]:
        """Return FilterPreset records in integration_contract where refresh_ms_inco >= threshold."""
        return [r for r in self._dsh_inco_filter_registry.values() if r.refresh_ms_inco >= min_refresh_ms]

    def export_filter_preset_snapshot_inco(self) -> str:
        """Serialize FilterPreset integration_contract registry state as JSON snapshot."""
        dsh_inco_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_inco_stage,
                "refresh_ms": r.refresh_ms_inco,
                "score": r.compute_filter_preset_score_inco(),
            }
            for r in self._dsh_inco_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "integration_contract", "entity": "FilterPreset", "rows": dsh_inco_filter_rows}, indent=2)

@dataclass
class DashboardsIntegrationContractRefreshCursorRecord:
    """API Integration Contract record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_inco_stage: str = "STREAMING"
    series_points_inco: float = 18.5
    dsh_inco_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "inco", "refresh_cursor"])
    dsh_inco_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_inco(self, weight: float = 1.57) -> float:
        """Evaluate inco weighted series_points score for RefreshCursor."""
        dsh_inco_refres_raw = (self.series_points_inco * weight) + 0.5
        dsh_inco_refres_clamped = max(18.0, min(57.0, dsh_inco_refres_raw))
        return round(dsh_inco_refres_clamped, 4)

    def validate_refresh_cursor_bounds_inco(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor integration_contract invariants and series_points bounds [18.0, 57.0]."""
        dsh_inco_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_inco_refres_issues.append("DSH-inco-06: missing refresh_cursor_id")
        if self.series_points_inco < 18.0 or self.series_points_inco > 57.0:
            dsh_inco_refres_issues.append(f"DSH-inco-06: series_points={self.series_points_inco} outside [18.0, 57.0]")
        if self.dashboards_inco_stage not in DSH_INTEGRATION_CONTRACT_STATES:
            dsh_inco_refres_issues.append(f"DSH-inco-06: invalid stage {self.dashboards_inco_stage}")
        return len(dsh_inco_refres_issues) == 0, dsh_inco_refres_issues


class DashboardsIntegrationContractRefreshCursorProcessor:
    """API Integration Contract processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 57
    DSH_REFRESH_CURSOR_FACTOR = 1.57

    def __init__(self):
        self._dsh_inco_refres_registry: Dict[str, DashboardsIntegrationContractRefreshCursorRecord] = {}
        self._dsh_inco_refres_audit: List[str] = []

    def upsert_refresh_cursor_inco(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsIntegrationContractRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in integration_contract."""
        dsh_inco_refres_rec = DashboardsIntegrationContractRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_inco_stage=stage,
            series_points_inco=float(value),
        )
        self._dsh_inco_refres_registry[rec_id] = dsh_inco_refres_rec
        self._dsh_inco_refres_audit.append(f"DSH:inco:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_inco_refres_rec

    def entropy_refresh_cursor_buckets(self, dsh_inco_refres_points: List[float], bins: int = 5) -> Dict[str, Any]:
        """Compute Shannon entropy across 5 histogram buckets for RefreshCursor."""
        if not dsh_inco_refres_points:
            return {"entity": "RefreshCursor", "mode": "entropy_inco", "entropy": 0.0, "bins": bins}
        dsh_inco_refres_lo, dsh_inco_refres_hi = min(dsh_inco_refres_points), max(dsh_inco_refres_points)
        dsh_inco_refres_span = (dsh_inco_refres_hi - dsh_inco_refres_lo) or 1.0
        dsh_inco_refres_hist = [0] * bins
        for dsh_inco_refres_p in dsh_inco_refres_points:
            dsh_inco_refres_bi = min(bins - 1, int(((dsh_inco_refres_p - dsh_inco_refres_lo) / dsh_inco_refres_span) * bins))
            dsh_inco_refres_hist[dsh_inco_refres_bi] += 1
        dsh_inco_refres_tot = float(len(dsh_inco_refres_points))
        dsh_inco_refres_ent = -sum((c / dsh_inco_refres_tot) * math.log2(c / dsh_inco_refres_tot) for c in dsh_inco_refres_hist if c > 0)
        return {
            "entity": "RefreshCursor",
            "bins": dsh_inco_refres_hist,
            "entropy": round(dsh_inco_refres_ent, 4),
        }

    def filter_refresh_cursor_above_inco(self, min_series_points: float = 35.5) -> List[DashboardsIntegrationContractRefreshCursorRecord]:
        """Return RefreshCursor records in integration_contract where series_points_inco >= threshold."""
        return [r for r in self._dsh_inco_refres_registry.values() if r.series_points_inco >= min_series_points]

    def export_refresh_cursor_snapshot_inco(self) -> str:
        """Serialize RefreshCursor integration_contract registry state as JSON snapshot."""
        dsh_inco_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_inco_stage,
                "series_points": r.series_points_inco,
                "score": r.compute_refresh_cursor_score_inco(),
            }
            for r in self._dsh_inco_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "integration_contract", "entity": "RefreshCursor", "rows": dsh_inco_refres_rows}, indent=2)
