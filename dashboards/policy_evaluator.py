"""Enterprise LMS Dashboards: Institutional Policy Evaluator.

Domain Code: DSH | Module: dashboards.policy_evaluator
Implements rule-tree evaluation, compliance scoring, and exemption handling for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_POLICY_EVALUATOR_VERSION = "2.6.6"
DSH_POLICY_EVALUATOR_SEED = 256
DSH_POLICY_EVALUATOR_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_POLICY_EVALUATOR_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsPolicyEvaluatorDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.31
    series_points: float = 1.8
    cache_hit_pct: float = 86.0
    render_fps: float = 0.6
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "policy_evaluator"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_policy_evaluator_256"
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

class DashboardsPolicyEvaluatorService:
    """Specialized Institutional Policy Evaluator controller for Dashboards (DSH)."""

    def __init__(self, capacity: int = 356):
        self.capacity = capacity
        self._dashboards_policy_evaluator_items: Dict[str, DashboardsPolicyEvaluatorDescriptor] = {}
        self._dashboards_policy_evaluator_events: List[str] = []

    def register_kpi_widget_dsh(self, item: DashboardsPolicyEvaluatorDescriptor) -> DashboardsPolicyEvaluatorDescriptor:
        """Register KpiWidget descriptor inside Dashboards policy_evaluator."""
        uid = item.dashboards_uid
        self._dashboards_policy_evaluator_items[uid] = item
        self._dashboards_policy_evaluator_events.append(f"DSH:POLICY_EVALUATOR:REG:{uid}")
        return item

    def summarize_telemetry_tile_dsh(self) -> Dict[str, Any]:
        """Summarize refresh_ms and series_points across registered TelemetryTile records."""
        items = list(self._dashboards_policy_evaluator_items.values())
        if not items:
            return {"domain": "dashboards", "archetype": "policy_evaluator", "count": 0, "refresh_ms_avg": 0.0}
        avg_m0 = sum(getattr(it, "refresh_ms", 0.0) for it in items) / len(items)
        avg_m1 = sum(getattr(it, "series_points", 0.0) for it in items) / len(items)
        return {
            "domain": "dashboards",
            "archetype": "policy_evaluator",
            "count": len(items),
            "refresh_ms_avg": round(avg_m0, 4),
            "series_points_avg": round(avg_m1, 4),
        }

@dataclass
class DashboardsPolicyEvaluatorKpiWidgetRecord:
    """Institutional Policy Evaluator record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_poev_stage: str = "BOUND"
    refresh_ms_poev: float = 8.6
    dsh_poev_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "poev", "kpi_widget"])
    dsh_poev_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_poev(self, weight: float = 1.01) -> float:
        """Evaluate poev weighted refresh_ms score for KpiWidget."""
        dsh_poev_kpi_wi_raw = (self.refresh_ms_poev * weight) + 1.6
        dsh_poev_kpi_wi_clamped = max(7.0, min(156.0, dsh_poev_kpi_wi_raw))
        return round(dsh_poev_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget policy_evaluator invariants and refresh_ms bounds [7.0, 156.0]."""
        dsh_poev_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_poev_kpi_wi_issues.append("DSH-poev-01: missing kpi_widget_id")
        if self.refresh_ms_poev < 7.0 or self.refresh_ms_poev > 156.0:
            dsh_poev_kpi_wi_issues.append(f"DSH-poev-01: refresh_ms={self.refresh_ms_poev} outside [7.0, 156.0]")
        if self.dashboards_poev_stage not in DSH_POLICY_EVALUATOR_STATES:
            dsh_poev_kpi_wi_issues.append(f"DSH-poev-01: invalid stage {self.dashboards_poev_stage}")
        return len(dsh_poev_kpi_wi_issues) == 0, dsh_poev_kpi_wi_issues


class DashboardsPolicyEvaluatorKpiWidgetProcessor:
    """Institutional Policy Evaluator processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 156
    DSH_KPI_WIDGET_FACTOR = 1.01

    def __init__(self):
        self._dsh_poev_kpi_wi_registry: Dict[str, DashboardsPolicyEvaluatorKpiWidgetRecord] = {}
        self._dsh_poev_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_poev(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsPolicyEvaluatorKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in policy_evaluator."""
        dsh_poev_kpi_wi_rec = DashboardsPolicyEvaluatorKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_poev_stage=stage,
            refresh_ms_poev=float(value),
        )
        self._dsh_poev_kpi_wi_registry[rec_id] = dsh_poev_kpi_wi_rec
        self._dsh_poev_kpi_wi_audit.append(f"DSH:poev:KpiWidget:{rec_id}={value:.2f}")
        return dsh_poev_kpi_wi_rec

    def smooth_kpi_widget_series(self, dsh_poev_kpi_wi_series: List[float], alpha: float = 0.31) -> Dict[str, Any]:
        """Apply exponential smoothing over KpiWidget refresh_ms time series."""
        if not dsh_poev_kpi_wi_series:
            return {"entity": "KpiWidget", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        dsh_poev_kpi_wi_ema = dsh_poev_kpi_wi_series[0] * self.DSH_KPI_WIDGET_FACTOR
        dsh_poev_kpi_wi_prev = dsh_poev_kpi_wi_ema
        for dsh_poev_kpi_wi_pt in dsh_poev_kpi_wi_series[1:]:
            dsh_poev_kpi_wi_prev = dsh_poev_kpi_wi_ema
            dsh_poev_kpi_wi_adj = (dsh_poev_kpi_wi_pt * self.DSH_KPI_WIDGET_FACTOR) + 1.6
            dsh_poev_kpi_wi_ema = (alpha * dsh_poev_kpi_wi_adj) + ((1.0 - alpha) * dsh_poev_kpi_wi_ema)
        return {
            "entity": "KpiWidget",
            "metric": "refresh_ms",
            "ema": round(dsh_poev_kpi_wi_ema, 4),
            "slope": round(dsh_poev_kpi_wi_ema - dsh_poev_kpi_wi_prev, 4),
        }

    def filter_kpi_widget_above_poev(self, min_refresh_ms: float = 7.0) -> List[DashboardsPolicyEvaluatorKpiWidgetRecord]:
        """Return KpiWidget records in policy_evaluator where refresh_ms_poev >= threshold."""
        return [r for r in self._dsh_poev_kpi_wi_registry.values() if r.refresh_ms_poev >= min_refresh_ms]

    def export_kpi_widget_snapshot_poev(self) -> str:
        """Serialize KpiWidget policy_evaluator registry state as JSON snapshot."""
        dsh_poev_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_poev_stage,
                "refresh_ms": r.refresh_ms_poev,
                "score": r.compute_kpi_widget_score_poev(),
            }
            for r in self._dsh_poev_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "policy_evaluator", "entity": "KpiWidget", "rows": dsh_poev_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsPolicyEvaluatorTelemetryTileRecord:
    """Institutional Policy Evaluator record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_poev_stage: str = "STREAMING"
    series_points_poev: float = 21.7
    dsh_poev_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "poev", "telemetry_tile"])
    dsh_poev_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_poev(self, weight: float = 1.18) -> float:
        """Evaluate poev weighted series_points score for TelemetryTile."""
        dsh_poev_teleme_raw = (self.series_points_poev * weight) + 3.7
        dsh_poev_teleme_clamped = max(18.0, min(185.0, dsh_poev_teleme_raw))
        return round(dsh_poev_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile policy_evaluator invariants and series_points bounds [18.0, 185.0]."""
        dsh_poev_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_poev_teleme_issues.append("DSH-poev-02: missing telemetry_tile_id")
        if self.series_points_poev < 18.0 or self.series_points_poev > 185.0:
            dsh_poev_teleme_issues.append(f"DSH-poev-02: series_points={self.series_points_poev} outside [18.0, 185.0]")
        if self.dashboards_poev_stage not in DSH_POLICY_EVALUATOR_STATES:
            dsh_poev_teleme_issues.append(f"DSH-poev-02: invalid stage {self.dashboards_poev_stage}")
        return len(dsh_poev_teleme_issues) == 0, dsh_poev_teleme_issues


class DashboardsPolicyEvaluatorTelemetryTileProcessor:
    """Institutional Policy Evaluator processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 185
    DSH_TELEMETRY_TILE_FACTOR = 1.18

    def __init__(self):
        self._dsh_poev_teleme_registry: Dict[str, DashboardsPolicyEvaluatorTelemetryTileRecord] = {}
        self._dsh_poev_teleme_audit: List[str] = []

    def upsert_telemetry_tile_poev(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsPolicyEvaluatorTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in policy_evaluator."""
        dsh_poev_teleme_rec = DashboardsPolicyEvaluatorTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_poev_stage=stage,
            series_points_poev=float(value),
        )
        self._dsh_poev_teleme_registry[rec_id] = dsh_poev_teleme_rec
        self._dsh_poev_teleme_audit.append(f"DSH:poev:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_poev_teleme_rec

    def quantiles_telemetry_tile_band(self, dsh_poev_teleme_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TelemetryTile series_points."""
        if not dsh_poev_teleme_values:
            return {"entity": "TelemetryTile", "mode": "quantile_poev", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_poev_teleme_sorted = sorted(round(v * self.DSH_TELEMETRY_TILE_FACTOR + 3.7, 4) for v in dsh_poev_teleme_values)
        dsh_poev_teleme_k = len(dsh_poev_teleme_sorted) - 1
        dsh_poev_teleme_p25 = dsh_poev_teleme_sorted[int(0.25 * dsh_poev_teleme_k)]
        dsh_poev_teleme_p50 = dsh_poev_teleme_sorted[int(0.50 * dsh_poev_teleme_k)]
        dsh_poev_teleme_p90 = dsh_poev_teleme_sorted[int(0.90 * dsh_poev_teleme_k)]
        return {
            "entity": "TelemetryTile",
            "metric": "series_points",
            "p25": dsh_poev_teleme_p25,
            "p50": dsh_poev_teleme_p50,
            "p90": dsh_poev_teleme_p90,
        }

    def filter_telemetry_tile_above_poev(self, min_series_points: float = 21.5) -> List[DashboardsPolicyEvaluatorTelemetryTileRecord]:
        """Return TelemetryTile records in policy_evaluator where series_points_poev >= threshold."""
        return [r for r in self._dsh_poev_teleme_registry.values() if r.series_points_poev >= min_series_points]

    def export_telemetry_tile_snapshot_poev(self) -> str:
        """Serialize TelemetryTile policy_evaluator registry state as JSON snapshot."""
        dsh_poev_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_poev_stage,
                "series_points": r.series_points_poev,
                "score": r.compute_telemetry_tile_score_poev(),
            }
            for r in self._dsh_poev_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "policy_evaluator", "entity": "TelemetryTile", "rows": dsh_poev_teleme_rows}, indent=2)

@dataclass
class DashboardsPolicyEvaluatorChartSeriesRecord:
    """Institutional Policy Evaluator record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_poev_stage: str = "CACHED"
    cache_hit_pct_poev: float = 5.1
    dsh_poev_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "poev", "chart_series"])
    dsh_poev_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_poev(self, weight: float = 1.35) -> float:
        """Evaluate poev weighted cache_hit_pct score for ChartSeries."""
        dsh_poev_chart__raw = (self.cache_hit_pct_poev * weight) + 1.1
        dsh_poev_chart__clamped = max(4.0, min(64.0, dsh_poev_chart__raw))
        return round(dsh_poev_chart__clamped, 4)

    def validate_chart_series_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries policy_evaluator invariants and cache_hit_pct bounds [4.0, 64.0]."""
        dsh_poev_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_poev_chart__issues.append("DSH-poev-03: missing chart_series_id")
        if self.cache_hit_pct_poev < 4.0 or self.cache_hit_pct_poev > 64.0:
            dsh_poev_chart__issues.append(f"DSH-poev-03: cache_hit_pct={self.cache_hit_pct_poev} outside [4.0, 64.0]")
        if self.dashboards_poev_stage not in DSH_POLICY_EVALUATOR_STATES:
            dsh_poev_chart__issues.append(f"DSH-poev-03: invalid stage {self.dashboards_poev_stage}")
        return len(dsh_poev_chart__issues) == 0, dsh_poev_chart__issues


class DashboardsPolicyEvaluatorChartSeriesProcessor:
    """Institutional Policy Evaluator processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 64
    DSH_CHART_SERIES_FACTOR = 1.35

    def __init__(self):
        self._dsh_poev_chart__registry: Dict[str, DashboardsPolicyEvaluatorChartSeriesRecord] = {}
        self._dsh_poev_chart__audit: List[str] = []

    def upsert_chart_series_poev(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsPolicyEvaluatorChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in policy_evaluator."""
        dsh_poev_chart__rec = DashboardsPolicyEvaluatorChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_poev_stage=stage,
            cache_hit_pct_poev=float(value),
        )
        self._dsh_poev_chart__registry[rec_id] = dsh_poev_chart__rec
        self._dsh_poev_chart__audit.append(f"DSH:poev:ChartSeries:{rec_id}={value:.2f}")
        return dsh_poev_chart__rec

    def audit_chart_series_drift(self, dsh_poev_chart__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ChartSeries threshold drift and integrity digest."""
        dsh_poev_chart__breaches = [x for x in dsh_poev_chart__obs if x < 4.0 or x > 64.0]
        dsh_poev_chart__digest_src = f"DSH:poev:ChartSeries:{len(dsh_poev_chart__obs)}:{len(dsh_poev_chart__breaches)}"
        dsh_poev_chart__digest = hashlib.sha256(dsh_poev_chart__digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_poev_chart__ratio = round(len(dsh_poev_chart__breaches) / float(len(dsh_poev_chart__obs)), 4) if dsh_poev_chart__obs else 0.0
        return {
            "entity": "ChartSeries",
            "total": len(dsh_poev_chart__obs),
            "breaches": len(dsh_poev_chart__breaches),
            "breach_ratio": dsh_poev_chart__ratio,
            "digest": dsh_poev_chart__digest,
        }

    def filter_chart_series_above_poev(self, min_cache_hit_pct: float = 11.0) -> List[DashboardsPolicyEvaluatorChartSeriesRecord]:
        """Return ChartSeries records in policy_evaluator where cache_hit_pct_poev >= threshold."""
        return [r for r in self._dsh_poev_chart__registry.values() if r.cache_hit_pct_poev >= min_cache_hit_pct]

    def export_chart_series_snapshot_poev(self) -> str:
        """Serialize ChartSeries policy_evaluator registry state as JSON snapshot."""
        dsh_poev_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_poev_stage,
                "cache_hit_pct": r.cache_hit_pct_poev,
                "score": r.compute_chart_series_score_poev(),
            }
            for r in self._dsh_poev_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "policy_evaluator", "entity": "ChartSeries", "rows": dsh_poev_chart__rows}, indent=2)

@dataclass
class DashboardsPolicyEvaluatorPortalLayoutRecord:
    """Institutional Policy Evaluator record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_poev_stage: str = "STALE"
    render_fps_poev: float = 18.2
    dsh_poev_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "poev", "portal_layout"])
    dsh_poev_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_poev(self, weight: float = 1.52) -> float:
        """Evaluate poev weighted render_fps score for PortalLayout."""
        dsh_poev_portal_raw = (self.render_fps_poev * weight) + 3.2
        dsh_poev_portal_clamped = max(15.0, min(93.0, dsh_poev_portal_raw))
        return round(dsh_poev_portal_clamped, 4)

    def validate_portal_layout_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout policy_evaluator invariants and render_fps bounds [15.0, 93.0]."""
        dsh_poev_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_poev_portal_issues.append("DSH-poev-04: missing portal_layout_id")
        if self.render_fps_poev < 15.0 or self.render_fps_poev > 93.0:
            dsh_poev_portal_issues.append(f"DSH-poev-04: render_fps={self.render_fps_poev} outside [15.0, 93.0]")
        if self.dashboards_poev_stage not in DSH_POLICY_EVALUATOR_STATES:
            dsh_poev_portal_issues.append(f"DSH-poev-04: invalid stage {self.dashboards_poev_stage}")
        return len(dsh_poev_portal_issues) == 0, dsh_poev_portal_issues


class DashboardsPolicyEvaluatorPortalLayoutProcessor:
    """Institutional Policy Evaluator processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 93
    DSH_PORTAL_LAYOUT_FACTOR = 1.52

    def __init__(self):
        self._dsh_poev_portal_registry: Dict[str, DashboardsPolicyEvaluatorPortalLayoutRecord] = {}
        self._dsh_poev_portal_audit: List[str] = []

    def upsert_portal_layout_poev(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsPolicyEvaluatorPortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in policy_evaluator."""
        dsh_poev_portal_rec = DashboardsPolicyEvaluatorPortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_poev_stage=stage,
            render_fps_poev=float(value),
        )
        self._dsh_poev_portal_registry[rec_id] = dsh_poev_portal_rec
        self._dsh_poev_portal_audit.append(f"DSH:poev:PortalLayout:{rec_id}={value:.2f}")
        return dsh_poev_portal_rec

    def entropy_portal_layout_buckets(self, dsh_poev_portal_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PortalLayout."""
        if not dsh_poev_portal_points:
            return {"entity": "PortalLayout", "mode": "entropy_poev", "entropy": 0.0, "bins": bins}
        dsh_poev_portal_lo, dsh_poev_portal_hi = min(dsh_poev_portal_points), max(dsh_poev_portal_points)
        dsh_poev_portal_span = (dsh_poev_portal_hi - dsh_poev_portal_lo) or 1.0
        dsh_poev_portal_hist = [0] * bins
        for dsh_poev_portal_p in dsh_poev_portal_points:
            dsh_poev_portal_bi = min(bins - 1, int(((dsh_poev_portal_p - dsh_poev_portal_lo) / dsh_poev_portal_span) * bins))
            dsh_poev_portal_hist[dsh_poev_portal_bi] += 1
        dsh_poev_portal_tot = float(len(dsh_poev_portal_points))
        dsh_poev_portal_ent = -sum((c / dsh_poev_portal_tot) * math.log2(c / dsh_poev_portal_tot) for c in dsh_poev_portal_hist if c > 0)
        return {
            "entity": "PortalLayout",
            "bins": dsh_poev_portal_hist,
            "entropy": round(dsh_poev_portal_ent, 4),
        }

    def filter_portal_layout_above_poev(self, min_render_fps: float = 25.5) -> List[DashboardsPolicyEvaluatorPortalLayoutRecord]:
        """Return PortalLayout records in policy_evaluator where render_fps_poev >= threshold."""
        return [r for r in self._dsh_poev_portal_registry.values() if r.render_fps_poev >= min_render_fps]

    def export_portal_layout_snapshot_poev(self) -> str:
        """Serialize PortalLayout policy_evaluator registry state as JSON snapshot."""
        dsh_poev_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_poev_stage,
                "render_fps": r.render_fps_poev,
                "score": r.compute_portal_layout_score_poev(),
            }
            for r in self._dsh_poev_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "policy_evaluator", "entity": "PortalLayout", "rows": dsh_poev_portal_rows}, indent=2)

@dataclass
class DashboardsPolicyEvaluatorFilterPresetRecord:
    """Institutional Policy Evaluator record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_poev_stage: str = "BOUND"
    refresh_ms_poev: float = 1.6
    dsh_poev_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "poev", "filter_preset"])
    dsh_poev_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_poev(self, weight: float = 1.69) -> float:
        """Evaluate poev weighted refresh_ms score for FilterPreset."""
        dsh_poev_filter_raw = (self.refresh_ms_poev * weight) + 0.6
        dsh_poev_filter_clamped = max(1.0, min(122.0, dsh_poev_filter_raw))
        return round(dsh_poev_filter_clamped, 4)

    def validate_filter_preset_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset policy_evaluator invariants and refresh_ms bounds [1.0, 122.0]."""
        dsh_poev_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_poev_filter_issues.append("DSH-poev-05: missing filter_preset_id")
        if self.refresh_ms_poev < 1.0 or self.refresh_ms_poev > 122.0:
            dsh_poev_filter_issues.append(f"DSH-poev-05: refresh_ms={self.refresh_ms_poev} outside [1.0, 122.0]")
        if self.dashboards_poev_stage not in DSH_POLICY_EVALUATOR_STATES:
            dsh_poev_filter_issues.append(f"DSH-poev-05: invalid stage {self.dashboards_poev_stage}")
        return len(dsh_poev_filter_issues) == 0, dsh_poev_filter_issues


class DashboardsPolicyEvaluatorFilterPresetProcessor:
    """Institutional Policy Evaluator processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 122
    DSH_FILTER_PRESET_FACTOR = 1.69

    def __init__(self):
        self._dsh_poev_filter_registry: Dict[str, DashboardsPolicyEvaluatorFilterPresetRecord] = {}
        self._dsh_poev_filter_audit: List[str] = []

    def upsert_filter_preset_poev(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsPolicyEvaluatorFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in policy_evaluator."""
        dsh_poev_filter_rec = DashboardsPolicyEvaluatorFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_poev_stage=stage,
            refresh_ms_poev=float(value),
        )
        self._dsh_poev_filter_registry[rec_id] = dsh_poev_filter_rec
        self._dsh_poev_filter_audit.append(f"DSH:poev:FilterPreset:{rec_id}={value:.2f}")
        return dsh_poev_filter_rec

    def evaluate_filter_preset_cohort(self, dsh_poev_filter_samples: List[float]) -> Dict[str, Any]:
        """Compute FilterPreset cohort dispersion and z-score outlier count."""
        if not dsh_poev_filter_samples:
            return {"entity": "FilterPreset", "mode": "zscore_poev", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_poev_filter_scaled = [round((v * self.DSH_FILTER_PRESET_FACTOR) + 0.6, 4) for v in dsh_poev_filter_samples]
        dsh_poev_filter_n = len(dsh_poev_filter_scaled)
        dsh_poev_filter_mean = sum(dsh_poev_filter_scaled) / float(dsh_poev_filter_n)
        dsh_poev_filter_var = sum((x - dsh_poev_filter_mean) ** 2 for x in dsh_poev_filter_scaled) / float(dsh_poev_filter_n)
        dsh_poev_filter_std = math.sqrt(dsh_poev_filter_var) or 1e-6
        dsh_poev_filter_outliers = sum(1 for x in dsh_poev_filter_scaled if abs(x - dsh_poev_filter_mean) > 2.0 * dsh_poev_filter_std)
        return {
            "entity": "FilterPreset",
            "metric": "refresh_ms",
            "count": dsh_poev_filter_n,
            "mean": round(dsh_poev_filter_mean, 4),
            "std_dev": round(dsh_poev_filter_std, 4),
            "outliers": dsh_poev_filter_outliers,
        }

    def filter_filter_preset_above_poev(self, min_refresh_ms: float = 15.0) -> List[DashboardsPolicyEvaluatorFilterPresetRecord]:
        """Return FilterPreset records in policy_evaluator where refresh_ms_poev >= threshold."""
        return [r for r in self._dsh_poev_filter_registry.values() if r.refresh_ms_poev >= min_refresh_ms]

    def export_filter_preset_snapshot_poev(self) -> str:
        """Serialize FilterPreset policy_evaluator registry state as JSON snapshot."""
        dsh_poev_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_poev_stage,
                "refresh_ms": r.refresh_ms_poev,
                "score": r.compute_filter_preset_score_poev(),
            }
            for r in self._dsh_poev_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "policy_evaluator", "entity": "FilterPreset", "rows": dsh_poev_filter_rows}, indent=2)

@dataclass
class DashboardsPolicyEvaluatorRefreshCursorRecord:
    """Institutional Policy Evaluator record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_poev_stage: str = "STREAMING"
    series_points_poev: float = 14.7
    dsh_poev_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "poev", "refresh_cursor"])
    dsh_poev_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_poev(self, weight: float = 1.01) -> float:
        """Evaluate poev weighted series_points score for RefreshCursor."""
        dsh_poev_refres_raw = (self.series_points_poev * weight) + 2.7
        dsh_poev_refres_clamped = max(12.0, min(151.0, dsh_poev_refres_raw))
        return round(dsh_poev_refres_clamped, 4)

    def validate_refresh_cursor_bounds_poev(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor policy_evaluator invariants and series_points bounds [12.0, 151.0]."""
        dsh_poev_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_poev_refres_issues.append("DSH-poev-06: missing refresh_cursor_id")
        if self.series_points_poev < 12.0 or self.series_points_poev > 151.0:
            dsh_poev_refres_issues.append(f"DSH-poev-06: series_points={self.series_points_poev} outside [12.0, 151.0]")
        if self.dashboards_poev_stage not in DSH_POLICY_EVALUATOR_STATES:
            dsh_poev_refres_issues.append(f"DSH-poev-06: invalid stage {self.dashboards_poev_stage}")
        return len(dsh_poev_refres_issues) == 0, dsh_poev_refres_issues


class DashboardsPolicyEvaluatorRefreshCursorProcessor:
    """Institutional Policy Evaluator processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 151
    DSH_REFRESH_CURSOR_FACTOR = 1.01

    def __init__(self):
        self._dsh_poev_refres_registry: Dict[str, DashboardsPolicyEvaluatorRefreshCursorRecord] = {}
        self._dsh_poev_refres_audit: List[str] = []

    def upsert_refresh_cursor_poev(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsPolicyEvaluatorRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in policy_evaluator."""
        dsh_poev_refres_rec = DashboardsPolicyEvaluatorRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_poev_stage=stage,
            series_points_poev=float(value),
        )
        self._dsh_poev_refres_registry[rec_id] = dsh_poev_refres_rec
        self._dsh_poev_refres_audit.append(f"DSH:poev:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_poev_refres_rec

    def smooth_refresh_cursor_series(self, dsh_poev_refres_series: List[float], alpha: float = 0.36) -> Dict[str, Any]:
        """Apply exponential smoothing over RefreshCursor series_points time series."""
        if not dsh_poev_refres_series:
            return {"entity": "RefreshCursor", "mode": "ema_poev", "ema": 0.0, "slope": 0.0}
        dsh_poev_refres_ema = dsh_poev_refres_series[0] * self.DSH_REFRESH_CURSOR_FACTOR
        dsh_poev_refres_prev = dsh_poev_refres_ema
        for dsh_poev_refres_pt in dsh_poev_refres_series[1:]:
            dsh_poev_refres_prev = dsh_poev_refres_ema
            dsh_poev_refres_adj = (dsh_poev_refres_pt * self.DSH_REFRESH_CURSOR_FACTOR) + 2.7
            dsh_poev_refres_ema = (alpha * dsh_poev_refres_adj) + ((1.0 - alpha) * dsh_poev_refres_ema)
        return {
            "entity": "RefreshCursor",
            "metric": "series_points",
            "ema": round(dsh_poev_refres_ema, 4),
            "slope": round(dsh_poev_refres_ema - dsh_poev_refres_prev, 4),
        }

    def filter_refresh_cursor_above_poev(self, min_series_points: float = 29.5) -> List[DashboardsPolicyEvaluatorRefreshCursorRecord]:
        """Return RefreshCursor records in policy_evaluator where series_points_poev >= threshold."""
        return [r for r in self._dsh_poev_refres_registry.values() if r.series_points_poev >= min_series_points]

    def export_refresh_cursor_snapshot_poev(self) -> str:
        """Serialize RefreshCursor policy_evaluator registry state as JSON snapshot."""
        dsh_poev_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_poev_stage,
                "series_points": r.series_points_poev,
                "score": r.compute_refresh_cursor_score_poev(),
            }
            for r in self._dsh_poev_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "policy_evaluator", "entity": "RefreshCursor", "rows": dsh_poev_refres_rows}, indent=2)
