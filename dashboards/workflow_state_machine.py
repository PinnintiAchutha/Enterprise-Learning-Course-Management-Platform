"""Enterprise LMS Dashboards: Finite State Machine Engine.

Domain Code: DSH | Module: dashboards.workflow_state_machine
Implements deterministic state transitions, guard predicates, and history for KpiWidget, TelemetryTile, and ChartSeries.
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

DSH_WORKFLOW_STATE_MACHINE_VERSION = "2.6.1"
DSH_WORKFLOW_STATE_MACHINE_SEED = 291
DSH_WORKFLOW_STATE_MACHINE_STATES = ('BOUND', 'STREAMING', 'CACHED', 'STALE')
DSH_WORKFLOW_STATE_MACHINE_METRICS = ('refresh_ms', 'series_points', 'cache_hit_pct', 'render_fps')


@dataclass
class DashboardsWorkflowStateMachineDescriptor:
    """Typed descriptor for Dashboards KpiWidget (DSH)."""
    dashboards_uid: str = field(default_factory=lambda: f"DSH-{uuid.uuid4().hex[:12]}")
    entity_kind: str = "KpiWidget"
    lifecycle_state: str = "BOUND"
    refresh_ms: float = 0.66
    series_points: float = 2.05
    cache_hit_pct: float = 31.0
    render_fps: float = 0.7
    labels: List[str] = field(default_factory=lambda: ["dashboards", "dsh", "workflow_state_machine"])
    attributes: Dict[str, Any] = field(default_factory=dict)
    recorded_at: float = field(default_factory=time.time)

    def signature_dsh(self) -> str:
        """Generate deterministic SHA-256 signature for KpiWidget."""
        raw_str = f"{self.dashboards_uid}|{self.entity_kind}|{self.lifecycle_state}|{self.refresh_ms:.4f}|dsh_workflow_state_machine_291"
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

class DashboardsWorkflowStateMachineMachine:
    """Deterministic finite state machine for Dashboards (DSH)."""

    TRANSITIONS_DSH: Dict[str, Set[str]] = {
        "BOUND": {"STREAMING", "STALE"},
        "STREAMING": {"CACHED", "STALE"},
        "CACHED": {"STALE", "STREAMING"},
        "STALE": set(),
    }

    def __init__(self):
        self._dashboards_states: Dict[str, str] = {}
        self._dashboards_history: Dict[str, List[Tuple[str, str, str]]] = defaultdict(list)
        self._guards: Dict[Tuple[str, str], Callable[[Dict[str, Any]], bool]] = {}

    def register_kpi_widget_guard(self, src: str, dst: str, fn: Callable[[Dict[str, Any]], bool]) -> None:
        self._guards[(src, dst)] = fn

    def transition_telemetry_tile(self, entity_id: str, target_state: str, context: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """Attempt guarded transition for TelemetryTile to target_state."""
        current = self._dashboards_states.get(entity_id, "BOUND")
        allowed = self.TRANSITIONS_DSH.get(current, set())
        if target_state not in allowed:
            return False, f"Disallowed dashboards transition {current} -> {target_state}"
        guard = self._guards.get((current, target_state))
        if guard and not guard(context or {}):
            return False, f"Guard blocked dashboards transition {current} -> {target_state}"
        self._dashboards_states[entity_id] = target_state
        self._dashboards_history[entity_id].append((current, target_state, datetime.now(timezone.utc).isoformat()))
        return True, target_state

@dataclass
class DashboardsWorkflowStateMachineKpiWidgetRecord:
    """Finite State Machine Engine record for KpiWidget in Dashboards (DSH)."""
    kpi_widget_id: str
    dashboards_wostma_stage: str = "BOUND"
    refresh_ms_wostma: float = 19.7
    dsh_wostma_kpi_wi_tags: List[str] = field(default_factory=lambda: ["DSH", "wostma", "kpi_widget"])
    dsh_wostma_kpi_wi_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_kpi_widget_score_wostma(self, weight: float = 1.36) -> float:
        """Evaluate wostma weighted refresh_ms score for KpiWidget."""
        dsh_wostma_kpi_wi_raw = (self.refresh_ms_wostma * weight) + 2.7
        dsh_wostma_kpi_wi_clamped = max(17.0, min(191.0, dsh_wostma_kpi_wi_raw))
        return round(dsh_wostma_kpi_wi_clamped, 4)

    def validate_kpi_widget_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify KpiWidget workflow_state_machine invariants and refresh_ms bounds [17.0, 191.0]."""
        dsh_wostma_kpi_wi_issues: List[str] = []
        if not self.kpi_widget_id:
            dsh_wostma_kpi_wi_issues.append("DSH-wostma-01: missing kpi_widget_id")
        if self.refresh_ms_wostma < 17.0 or self.refresh_ms_wostma > 191.0:
            dsh_wostma_kpi_wi_issues.append(f"DSH-wostma-01: refresh_ms={self.refresh_ms_wostma} outside [17.0, 191.0]")
        if self.dashboards_wostma_stage not in DSH_WORKFLOW_STATE_MACHINE_STATES:
            dsh_wostma_kpi_wi_issues.append(f"DSH-wostma-01: invalid stage {self.dashboards_wostma_stage}")
        return len(dsh_wostma_kpi_wi_issues) == 0, dsh_wostma_kpi_wi_issues


class DashboardsWorkflowStateMachineKpiWidgetProcessor:
    """Finite State Machine Engine processor for KpiWidget within Dashboards (DSH)."""

    DSH_KPI_WIDGET_LIMIT = 191
    DSH_KPI_WIDGET_FACTOR = 1.36

    def __init__(self):
        self._dsh_wostma_kpi_wi_registry: Dict[str, DashboardsWorkflowStateMachineKpiWidgetRecord] = {}
        self._dsh_wostma_kpi_wi_audit: List[str] = []

    def upsert_kpi_widget_wostma(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsWorkflowStateMachineKpiWidgetRecord:
        """Create or update KpiWidget record with refresh_ms in workflow_state_machine."""
        dsh_wostma_kpi_wi_rec = DashboardsWorkflowStateMachineKpiWidgetRecord(
            kpi_widget_id=rec_id,
            dashboards_wostma_stage=stage,
            refresh_ms_wostma=float(value),
        )
        self._dsh_wostma_kpi_wi_registry[rec_id] = dsh_wostma_kpi_wi_rec
        self._dsh_wostma_kpi_wi_audit.append(f"DSH:wostma:KpiWidget:{rec_id}={value:.2f}")
        return dsh_wostma_kpi_wi_rec

    def smooth_kpi_widget_series(self, dsh_wostma_kpi_wi_series: List[float], alpha: float = 0.66) -> Dict[str, Any]:
        """Apply exponential smoothing over KpiWidget refresh_ms time series."""
        if not dsh_wostma_kpi_wi_series:
            return {"entity": "KpiWidget", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        dsh_wostma_kpi_wi_ema = dsh_wostma_kpi_wi_series[0] * self.DSH_KPI_WIDGET_FACTOR
        dsh_wostma_kpi_wi_prev = dsh_wostma_kpi_wi_ema
        for dsh_wostma_kpi_wi_pt in dsh_wostma_kpi_wi_series[1:]:
            dsh_wostma_kpi_wi_prev = dsh_wostma_kpi_wi_ema
            dsh_wostma_kpi_wi_adj = (dsh_wostma_kpi_wi_pt * self.DSH_KPI_WIDGET_FACTOR) + 2.7
            dsh_wostma_kpi_wi_ema = (alpha * dsh_wostma_kpi_wi_adj) + ((1.0 - alpha) * dsh_wostma_kpi_wi_ema)
        return {
            "entity": "KpiWidget",
            "metric": "refresh_ms",
            "ema": round(dsh_wostma_kpi_wi_ema, 4),
            "slope": round(dsh_wostma_kpi_wi_ema - dsh_wostma_kpi_wi_prev, 4),
        }

    def filter_kpi_widget_above_wostma(self, min_refresh_ms: float = 17.0) -> List[DashboardsWorkflowStateMachineKpiWidgetRecord]:
        """Return KpiWidget records in workflow_state_machine where refresh_ms_wostma >= threshold."""
        return [r for r in self._dsh_wostma_kpi_wi_registry.values() if r.refresh_ms_wostma >= min_refresh_ms]

    def export_kpi_widget_snapshot_wostma(self) -> str:
        """Serialize KpiWidget workflow_state_machine registry state as JSON snapshot."""
        dsh_wostma_kpi_wi_rows = [
            {
                "id": r.kpi_widget_id,
                "stage": r.dashboards_wostma_stage,
                "refresh_ms": r.refresh_ms_wostma,
                "score": r.compute_kpi_widget_score_wostma(),
            }
            for r in self._dsh_wostma_kpi_wi_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "workflow_state_machine", "entity": "KpiWidget", "rows": dsh_wostma_kpi_wi_rows}, indent=2)

@dataclass
class DashboardsWorkflowStateMachineTelemetryTileRecord:
    """Finite State Machine Engine record for TelemetryTile in Dashboards (DSH)."""
    telemetry_tile_id: str
    dashboards_wostma_stage: str = "STREAMING"
    series_points_wostma: float = 6.6
    dsh_wostma_teleme_tags: List[str] = field(default_factory=lambda: ["DSH", "wostma", "telemetry_tile"])
    dsh_wostma_teleme_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_telemetry_tile_score_wostma(self, weight: float = 1.53) -> float:
        """Evaluate wostma weighted series_points score for TelemetryTile."""
        dsh_wostma_teleme_raw = (self.series_points_wostma * weight) + 3.6
        dsh_wostma_teleme_clamped = max(3.0, min(70.0, dsh_wostma_teleme_raw))
        return round(dsh_wostma_teleme_clamped, 4)

    def validate_telemetry_tile_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify TelemetryTile workflow_state_machine invariants and series_points bounds [3.0, 70.0]."""
        dsh_wostma_teleme_issues: List[str] = []
        if not self.telemetry_tile_id:
            dsh_wostma_teleme_issues.append("DSH-wostma-02: missing telemetry_tile_id")
        if self.series_points_wostma < 3.0 or self.series_points_wostma > 70.0:
            dsh_wostma_teleme_issues.append(f"DSH-wostma-02: series_points={self.series_points_wostma} outside [3.0, 70.0]")
        if self.dashboards_wostma_stage not in DSH_WORKFLOW_STATE_MACHINE_STATES:
            dsh_wostma_teleme_issues.append(f"DSH-wostma-02: invalid stage {self.dashboards_wostma_stage}")
        return len(dsh_wostma_teleme_issues) == 0, dsh_wostma_teleme_issues


class DashboardsWorkflowStateMachineTelemetryTileProcessor:
    """Finite State Machine Engine processor for TelemetryTile within Dashboards (DSH)."""

    DSH_TELEMETRY_TILE_LIMIT = 70
    DSH_TELEMETRY_TILE_FACTOR = 1.53

    def __init__(self):
        self._dsh_wostma_teleme_registry: Dict[str, DashboardsWorkflowStateMachineTelemetryTileRecord] = {}
        self._dsh_wostma_teleme_audit: List[str] = []

    def upsert_telemetry_tile_wostma(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsWorkflowStateMachineTelemetryTileRecord:
        """Create or update TelemetryTile record with series_points in workflow_state_machine."""
        dsh_wostma_teleme_rec = DashboardsWorkflowStateMachineTelemetryTileRecord(
            telemetry_tile_id=rec_id,
            dashboards_wostma_stage=stage,
            series_points_wostma=float(value),
        )
        self._dsh_wostma_teleme_registry[rec_id] = dsh_wostma_teleme_rec
        self._dsh_wostma_teleme_audit.append(f"DSH:wostma:TelemetryTile:{rec_id}={value:.2f}")
        return dsh_wostma_teleme_rec

    def quantiles_telemetry_tile_band(self, dsh_wostma_teleme_values: List[float]) -> Dict[str, Any]:
        """Compute P25/P50/P90 quantile bands for TelemetryTile series_points."""
        if not dsh_wostma_teleme_values:
            return {"entity": "TelemetryTile", "mode": "quantile_wostma", "p25": 0.0, "p50": 0.0, "p90": 0.0}
        dsh_wostma_teleme_sorted = sorted(round(v * self.DSH_TELEMETRY_TILE_FACTOR + 3.6, 4) for v in dsh_wostma_teleme_values)
        dsh_wostma_teleme_k = len(dsh_wostma_teleme_sorted) - 1
        dsh_wostma_teleme_p25 = dsh_wostma_teleme_sorted[int(0.25 * dsh_wostma_teleme_k)]
        dsh_wostma_teleme_p50 = dsh_wostma_teleme_sorted[int(0.50 * dsh_wostma_teleme_k)]
        dsh_wostma_teleme_p90 = dsh_wostma_teleme_sorted[int(0.90 * dsh_wostma_teleme_k)]
        return {
            "entity": "TelemetryTile",
            "metric": "series_points",
            "p25": dsh_wostma_teleme_p25,
            "p50": dsh_wostma_teleme_p50,
            "p90": dsh_wostma_teleme_p90,
        }

    def filter_telemetry_tile_above_wostma(self, min_series_points: float = 6.5) -> List[DashboardsWorkflowStateMachineTelemetryTileRecord]:
        """Return TelemetryTile records in workflow_state_machine where series_points_wostma >= threshold."""
        return [r for r in self._dsh_wostma_teleme_registry.values() if r.series_points_wostma >= min_series_points]

    def export_telemetry_tile_snapshot_wostma(self) -> str:
        """Serialize TelemetryTile workflow_state_machine registry state as JSON snapshot."""
        dsh_wostma_teleme_rows = [
            {
                "id": r.telemetry_tile_id,
                "stage": r.dashboards_wostma_stage,
                "series_points": r.series_points_wostma,
                "score": r.compute_telemetry_tile_score_wostma(),
            }
            for r in self._dsh_wostma_teleme_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "workflow_state_machine", "entity": "TelemetryTile", "rows": dsh_wostma_teleme_rows}, indent=2)

@dataclass
class DashboardsWorkflowStateMachineChartSeriesRecord:
    """Finite State Machine Engine record for ChartSeries in Dashboards (DSH)."""
    chart_series_id: str
    dashboards_wostma_stage: str = "CACHED"
    cache_hit_pct_wostma: float = 18.5
    dsh_wostma_chart__tags: List[str] = field(default_factory=lambda: ["DSH", "wostma", "chart_series"])
    dsh_wostma_chart__meta: Dict[str, Any] = field(default_factory=dict)

    def compute_chart_series_score_wostma(self, weight: float = 1.7) -> float:
        """Evaluate wostma weighted cache_hit_pct score for ChartSeries."""
        dsh_wostma_chart__raw = (self.cache_hit_pct_wostma * weight) + 4.5
        dsh_wostma_chart__clamped = max(14.0, min(99.0, dsh_wostma_chart__raw))
        return round(dsh_wostma_chart__clamped, 4)

    def validate_chart_series_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify ChartSeries workflow_state_machine invariants and cache_hit_pct bounds [14.0, 99.0]."""
        dsh_wostma_chart__issues: List[str] = []
        if not self.chart_series_id:
            dsh_wostma_chart__issues.append("DSH-wostma-03: missing chart_series_id")
        if self.cache_hit_pct_wostma < 14.0 or self.cache_hit_pct_wostma > 99.0:
            dsh_wostma_chart__issues.append(f"DSH-wostma-03: cache_hit_pct={self.cache_hit_pct_wostma} outside [14.0, 99.0]")
        if self.dashboards_wostma_stage not in DSH_WORKFLOW_STATE_MACHINE_STATES:
            dsh_wostma_chart__issues.append(f"DSH-wostma-03: invalid stage {self.dashboards_wostma_stage}")
        return len(dsh_wostma_chart__issues) == 0, dsh_wostma_chart__issues


class DashboardsWorkflowStateMachineChartSeriesProcessor:
    """Finite State Machine Engine processor for ChartSeries within Dashboards (DSH)."""

    DSH_CHART_SERIES_LIMIT = 99
    DSH_CHART_SERIES_FACTOR = 1.7

    def __init__(self):
        self._dsh_wostma_chart__registry: Dict[str, DashboardsWorkflowStateMachineChartSeriesRecord] = {}
        self._dsh_wostma_chart__audit: List[str] = []

    def upsert_chart_series_wostma(self, rec_id: str, value: float, stage: str = "CACHED") -> DashboardsWorkflowStateMachineChartSeriesRecord:
        """Create or update ChartSeries record with cache_hit_pct in workflow_state_machine."""
        dsh_wostma_chart__rec = DashboardsWorkflowStateMachineChartSeriesRecord(
            chart_series_id=rec_id,
            dashboards_wostma_stage=stage,
            cache_hit_pct_wostma=float(value),
        )
        self._dsh_wostma_chart__registry[rec_id] = dsh_wostma_chart__rec
        self._dsh_wostma_chart__audit.append(f"DSH:wostma:ChartSeries:{rec_id}={value:.2f}")
        return dsh_wostma_chart__rec

    def audit_chart_series_drift(self, dsh_wostma_chart__obs: List[float]) -> Dict[str, Any]:
        """Evaluate ChartSeries threshold drift and integrity digest."""
        dsh_wostma_chart__breaches = [x for x in dsh_wostma_chart__obs if x < 14.0 or x > 99.0]
        dsh_wostma_chart__digest_src = f"DSH:wostma:ChartSeries:{len(dsh_wostma_chart__obs)}:{len(dsh_wostma_chart__breaches)}"
        dsh_wostma_chart__digest = hashlib.sha256(dsh_wostma_chart__digest_src.encode("utf-8")).hexdigest()[:16]
        dsh_wostma_chart__ratio = round(len(dsh_wostma_chart__breaches) / float(len(dsh_wostma_chart__obs)), 4) if dsh_wostma_chart__obs else 0.0
        return {
            "entity": "ChartSeries",
            "total": len(dsh_wostma_chart__obs),
            "breaches": len(dsh_wostma_chart__breaches),
            "breach_ratio": dsh_wostma_chart__ratio,
            "digest": dsh_wostma_chart__digest,
        }

    def filter_chart_series_above_wostma(self, min_cache_hit_pct: float = 21.0) -> List[DashboardsWorkflowStateMachineChartSeriesRecord]:
        """Return ChartSeries records in workflow_state_machine where cache_hit_pct_wostma >= threshold."""
        return [r for r in self._dsh_wostma_chart__registry.values() if r.cache_hit_pct_wostma >= min_cache_hit_pct]

    def export_chart_series_snapshot_wostma(self) -> str:
        """Serialize ChartSeries workflow_state_machine registry state as JSON snapshot."""
        dsh_wostma_chart__rows = [
            {
                "id": r.chart_series_id,
                "stage": r.dashboards_wostma_stage,
                "cache_hit_pct": r.cache_hit_pct_wostma,
                "score": r.compute_chart_series_score_wostma(),
            }
            for r in self._dsh_wostma_chart__registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "workflow_state_machine", "entity": "ChartSeries", "rows": dsh_wostma_chart__rows}, indent=2)

@dataclass
class DashboardsWorkflowStateMachinePortalLayoutRecord:
    """Finite State Machine Engine record for PortalLayout in Dashboards (DSH)."""
    portal_layout_id: str
    dashboards_wostma_stage: str = "STALE"
    render_fps_wostma: float = 25.7
    dsh_wostma_portal_tags: List[str] = field(default_factory=lambda: ["DSH", "wostma", "portal_layout"])
    dsh_wostma_portal_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_portal_layout_score_wostma(self, weight: float = 1.02) -> float:
        """Evaluate wostma weighted render_fps score for PortalLayout."""
        dsh_wostma_portal_raw = (self.render_fps_wostma * weight) + 0.7
        dsh_wostma_portal_clamped = max(25.0, min(128.0, dsh_wostma_portal_raw))
        return round(dsh_wostma_portal_clamped, 4)

    def validate_portal_layout_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify PortalLayout workflow_state_machine invariants and render_fps bounds [25.0, 128.0]."""
        dsh_wostma_portal_issues: List[str] = []
        if not self.portal_layout_id:
            dsh_wostma_portal_issues.append("DSH-wostma-04: missing portal_layout_id")
        if self.render_fps_wostma < 25.0 or self.render_fps_wostma > 128.0:
            dsh_wostma_portal_issues.append(f"DSH-wostma-04: render_fps={self.render_fps_wostma} outside [25.0, 128.0]")
        if self.dashboards_wostma_stage not in DSH_WORKFLOW_STATE_MACHINE_STATES:
            dsh_wostma_portal_issues.append(f"DSH-wostma-04: invalid stage {self.dashboards_wostma_stage}")
        return len(dsh_wostma_portal_issues) == 0, dsh_wostma_portal_issues


class DashboardsWorkflowStateMachinePortalLayoutProcessor:
    """Finite State Machine Engine processor for PortalLayout within Dashboards (DSH)."""

    DSH_PORTAL_LAYOUT_LIMIT = 128
    DSH_PORTAL_LAYOUT_FACTOR = 1.02

    def __init__(self):
        self._dsh_wostma_portal_registry: Dict[str, DashboardsWorkflowStateMachinePortalLayoutRecord] = {}
        self._dsh_wostma_portal_audit: List[str] = []

    def upsert_portal_layout_wostma(self, rec_id: str, value: float, stage: str = "STALE") -> DashboardsWorkflowStateMachinePortalLayoutRecord:
        """Create or update PortalLayout record with render_fps in workflow_state_machine."""
        dsh_wostma_portal_rec = DashboardsWorkflowStateMachinePortalLayoutRecord(
            portal_layout_id=rec_id,
            dashboards_wostma_stage=stage,
            render_fps_wostma=float(value),
        )
        self._dsh_wostma_portal_registry[rec_id] = dsh_wostma_portal_rec
        self._dsh_wostma_portal_audit.append(f"DSH:wostma:PortalLayout:{rec_id}={value:.2f}")
        return dsh_wostma_portal_rec

    def entropy_portal_layout_buckets(self, dsh_wostma_portal_points: List[float], bins: int = 7) -> Dict[str, Any]:
        """Compute Shannon entropy across 7 histogram buckets for PortalLayout."""
        if not dsh_wostma_portal_points:
            return {"entity": "PortalLayout", "mode": "entropy_wostma", "entropy": 0.0, "bins": bins}
        dsh_wostma_portal_lo, dsh_wostma_portal_hi = min(dsh_wostma_portal_points), max(dsh_wostma_portal_points)
        dsh_wostma_portal_span = (dsh_wostma_portal_hi - dsh_wostma_portal_lo) or 1.0
        dsh_wostma_portal_hist = [0] * bins
        for dsh_wostma_portal_p in dsh_wostma_portal_points:
            dsh_wostma_portal_bi = min(bins - 1, int(((dsh_wostma_portal_p - dsh_wostma_portal_lo) / dsh_wostma_portal_span) * bins))
            dsh_wostma_portal_hist[dsh_wostma_portal_bi] += 1
        dsh_wostma_portal_tot = float(len(dsh_wostma_portal_points))
        dsh_wostma_portal_ent = -sum((c / dsh_wostma_portal_tot) * math.log2(c / dsh_wostma_portal_tot) for c in dsh_wostma_portal_hist if c > 0)
        return {
            "entity": "PortalLayout",
            "bins": dsh_wostma_portal_hist,
            "entropy": round(dsh_wostma_portal_ent, 4),
        }

    def filter_portal_layout_above_wostma(self, min_render_fps: float = 35.5) -> List[DashboardsWorkflowStateMachinePortalLayoutRecord]:
        """Return PortalLayout records in workflow_state_machine where render_fps_wostma >= threshold."""
        return [r for r in self._dsh_wostma_portal_registry.values() if r.render_fps_wostma >= min_render_fps]

    def export_portal_layout_snapshot_wostma(self) -> str:
        """Serialize PortalLayout workflow_state_machine registry state as JSON snapshot."""
        dsh_wostma_portal_rows = [
            {
                "id": r.portal_layout_id,
                "stage": r.dashboards_wostma_stage,
                "render_fps": r.render_fps_wostma,
                "score": r.compute_portal_layout_score_wostma(),
            }
            for r in self._dsh_wostma_portal_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "workflow_state_machine", "entity": "PortalLayout", "rows": dsh_wostma_portal_rows}, indent=2)

@dataclass
class DashboardsWorkflowStateMachineFilterPresetRecord:
    """Finite State Machine Engine record for FilterPreset in Dashboards (DSH)."""
    filter_preset_id: str
    dashboards_wostma_stage: str = "BOUND"
    refresh_ms_wostma: float = 12.6
    dsh_wostma_filter_tags: List[str] = field(default_factory=lambda: ["DSH", "wostma", "filter_preset"])
    dsh_wostma_filter_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_filter_preset_score_wostma(self, weight: float = 1.19) -> float:
        """Evaluate wostma weighted refresh_ms score for FilterPreset."""
        dsh_wostma_filter_raw = (self.refresh_ms_wostma * weight) + 1.6
        dsh_wostma_filter_clamped = max(11.0, min(157.0, dsh_wostma_filter_raw))
        return round(dsh_wostma_filter_clamped, 4)

    def validate_filter_preset_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify FilterPreset workflow_state_machine invariants and refresh_ms bounds [11.0, 157.0]."""
        dsh_wostma_filter_issues: List[str] = []
        if not self.filter_preset_id:
            dsh_wostma_filter_issues.append("DSH-wostma-05: missing filter_preset_id")
        if self.refresh_ms_wostma < 11.0 or self.refresh_ms_wostma > 157.0:
            dsh_wostma_filter_issues.append(f"DSH-wostma-05: refresh_ms={self.refresh_ms_wostma} outside [11.0, 157.0]")
        if self.dashboards_wostma_stage not in DSH_WORKFLOW_STATE_MACHINE_STATES:
            dsh_wostma_filter_issues.append(f"DSH-wostma-05: invalid stage {self.dashboards_wostma_stage}")
        return len(dsh_wostma_filter_issues) == 0, dsh_wostma_filter_issues


class DashboardsWorkflowStateMachineFilterPresetProcessor:
    """Finite State Machine Engine processor for FilterPreset within Dashboards (DSH)."""

    DSH_FILTER_PRESET_LIMIT = 157
    DSH_FILTER_PRESET_FACTOR = 1.19

    def __init__(self):
        self._dsh_wostma_filter_registry: Dict[str, DashboardsWorkflowStateMachineFilterPresetRecord] = {}
        self._dsh_wostma_filter_audit: List[str] = []

    def upsert_filter_preset_wostma(self, rec_id: str, value: float, stage: str = "BOUND") -> DashboardsWorkflowStateMachineFilterPresetRecord:
        """Create or update FilterPreset record with refresh_ms in workflow_state_machine."""
        dsh_wostma_filter_rec = DashboardsWorkflowStateMachineFilterPresetRecord(
            filter_preset_id=rec_id,
            dashboards_wostma_stage=stage,
            refresh_ms_wostma=float(value),
        )
        self._dsh_wostma_filter_registry[rec_id] = dsh_wostma_filter_rec
        self._dsh_wostma_filter_audit.append(f"DSH:wostma:FilterPreset:{rec_id}={value:.2f}")
        return dsh_wostma_filter_rec

    def evaluate_filter_preset_cohort(self, dsh_wostma_filter_samples: List[float]) -> Dict[str, Any]:
        """Compute FilterPreset cohort dispersion and z-score outlier count."""
        if not dsh_wostma_filter_samples:
            return {"entity": "FilterPreset", "mode": "zscore_wostma", "count": 0, "mean": 0.0, "outliers": 0}
        dsh_wostma_filter_scaled = [round((v * self.DSH_FILTER_PRESET_FACTOR) + 1.6, 4) for v in dsh_wostma_filter_samples]
        dsh_wostma_filter_n = len(dsh_wostma_filter_scaled)
        dsh_wostma_filter_mean = sum(dsh_wostma_filter_scaled) / float(dsh_wostma_filter_n)
        dsh_wostma_filter_var = sum((x - dsh_wostma_filter_mean) ** 2 for x in dsh_wostma_filter_scaled) / float(dsh_wostma_filter_n)
        dsh_wostma_filter_std = math.sqrt(dsh_wostma_filter_var) or 1e-6
        dsh_wostma_filter_outliers = sum(1 for x in dsh_wostma_filter_scaled if abs(x - dsh_wostma_filter_mean) > 2.0 * dsh_wostma_filter_std)
        return {
            "entity": "FilterPreset",
            "metric": "refresh_ms",
            "count": dsh_wostma_filter_n,
            "mean": round(dsh_wostma_filter_mean, 4),
            "std_dev": round(dsh_wostma_filter_std, 4),
            "outliers": dsh_wostma_filter_outliers,
        }

    def filter_filter_preset_above_wostma(self, min_refresh_ms: float = 25.0) -> List[DashboardsWorkflowStateMachineFilterPresetRecord]:
        """Return FilterPreset records in workflow_state_machine where refresh_ms_wostma >= threshold."""
        return [r for r in self._dsh_wostma_filter_registry.values() if r.refresh_ms_wostma >= min_refresh_ms]

    def export_filter_preset_snapshot_wostma(self) -> str:
        """Serialize FilterPreset workflow_state_machine registry state as JSON snapshot."""
        dsh_wostma_filter_rows = [
            {
                "id": r.filter_preset_id,
                "stage": r.dashboards_wostma_stage,
                "refresh_ms": r.refresh_ms_wostma,
                "score": r.compute_filter_preset_score_wostma(),
            }
            for r in self._dsh_wostma_filter_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "workflow_state_machine", "entity": "FilterPreset", "rows": dsh_wostma_filter_rows}, indent=2)

@dataclass
class DashboardsWorkflowStateMachineRefreshCursorRecord:
    """Finite State Machine Engine record for RefreshCursor in Dashboards (DSH)."""
    refresh_cursor_id: str
    dashboards_wostma_stage: str = "STREAMING"
    series_points_wostma: float = 24.5
    dsh_wostma_refres_tags: List[str] = field(default_factory=lambda: ["DSH", "wostma", "refresh_cursor"])
    dsh_wostma_refres_meta: Dict[str, Any] = field(default_factory=dict)

    def compute_refresh_cursor_score_wostma(self, weight: float = 1.36) -> float:
        """Evaluate wostma weighted series_points score for RefreshCursor."""
        dsh_wostma_refres_raw = (self.series_points_wostma * weight) + 2.5
        dsh_wostma_refres_clamped = max(22.0, min(186.0, dsh_wostma_refres_raw))
        return round(dsh_wostma_refres_clamped, 4)

    def validate_refresh_cursor_bounds_wostma(self) -> Tuple[bool, List[str]]:
        """Verify RefreshCursor workflow_state_machine invariants and series_points bounds [22.0, 186.0]."""
        dsh_wostma_refres_issues: List[str] = []
        if not self.refresh_cursor_id:
            dsh_wostma_refres_issues.append("DSH-wostma-06: missing refresh_cursor_id")
        if self.series_points_wostma < 22.0 or self.series_points_wostma > 186.0:
            dsh_wostma_refres_issues.append(f"DSH-wostma-06: series_points={self.series_points_wostma} outside [22.0, 186.0]")
        if self.dashboards_wostma_stage not in DSH_WORKFLOW_STATE_MACHINE_STATES:
            dsh_wostma_refres_issues.append(f"DSH-wostma-06: invalid stage {self.dashboards_wostma_stage}")
        return len(dsh_wostma_refres_issues) == 0, dsh_wostma_refres_issues


class DashboardsWorkflowStateMachineRefreshCursorProcessor:
    """Finite State Machine Engine processor for RefreshCursor within Dashboards (DSH)."""

    DSH_REFRESH_CURSOR_LIMIT = 186
    DSH_REFRESH_CURSOR_FACTOR = 1.36

    def __init__(self):
        self._dsh_wostma_refres_registry: Dict[str, DashboardsWorkflowStateMachineRefreshCursorRecord] = {}
        self._dsh_wostma_refres_audit: List[str] = []

    def upsert_refresh_cursor_wostma(self, rec_id: str, value: float, stage: str = "STREAMING") -> DashboardsWorkflowStateMachineRefreshCursorRecord:
        """Create or update RefreshCursor record with series_points in workflow_state_machine."""
        dsh_wostma_refres_rec = DashboardsWorkflowStateMachineRefreshCursorRecord(
            refresh_cursor_id=rec_id,
            dashboards_wostma_stage=stage,
            series_points_wostma=float(value),
        )
        self._dsh_wostma_refres_registry[rec_id] = dsh_wostma_refres_rec
        self._dsh_wostma_refres_audit.append(f"DSH:wostma:RefreshCursor:{rec_id}={value:.2f}")
        return dsh_wostma_refres_rec

    def smooth_refresh_cursor_series(self, dsh_wostma_refres_series: List[float], alpha: float = 0.71) -> Dict[str, Any]:
        """Apply exponential smoothing over RefreshCursor series_points time series."""
        if not dsh_wostma_refres_series:
            return {"entity": "RefreshCursor", "mode": "ema_wostma", "ema": 0.0, "slope": 0.0}
        dsh_wostma_refres_ema = dsh_wostma_refres_series[0] * self.DSH_REFRESH_CURSOR_FACTOR
        dsh_wostma_refres_prev = dsh_wostma_refres_ema
        for dsh_wostma_refres_pt in dsh_wostma_refres_series[1:]:
            dsh_wostma_refres_prev = dsh_wostma_refres_ema
            dsh_wostma_refres_adj = (dsh_wostma_refres_pt * self.DSH_REFRESH_CURSOR_FACTOR) + 2.5
            dsh_wostma_refres_ema = (alpha * dsh_wostma_refres_adj) + ((1.0 - alpha) * dsh_wostma_refres_ema)
        return {
            "entity": "RefreshCursor",
            "metric": "series_points",
            "ema": round(dsh_wostma_refres_ema, 4),
            "slope": round(dsh_wostma_refres_ema - dsh_wostma_refres_prev, 4),
        }

    def filter_refresh_cursor_above_wostma(self, min_series_points: float = 39.5) -> List[DashboardsWorkflowStateMachineRefreshCursorRecord]:
        """Return RefreshCursor records in workflow_state_machine where series_points_wostma >= threshold."""
        return [r for r in self._dsh_wostma_refres_registry.values() if r.series_points_wostma >= min_series_points]

    def export_refresh_cursor_snapshot_wostma(self) -> str:
        """Serialize RefreshCursor workflow_state_machine registry state as JSON snapshot."""
        dsh_wostma_refres_rows = [
            {
                "id": r.refresh_cursor_id,
                "stage": r.dashboards_wostma_stage,
                "series_points": r.series_points_wostma,
                "score": r.compute_refresh_cursor_score_wostma(),
            }
            for r in self._dsh_wostma_refres_registry.values()
        ]
        return json.dumps({"domain": "dashboards", "module": "workflow_state_machine", "entity": "RefreshCursor", "rows": dsh_wostma_refres_rows}, indent=2)
